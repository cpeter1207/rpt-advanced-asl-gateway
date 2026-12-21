//! The optional credential owner receives one registrar and no media rights.
use super::*;
use std::{net::TcpListener, time::Instant};

const ROLE: &[&str] = &["--register-only"];

pub(super) fn registration(grant: &Value, port: u16) -> Value {
    let mut row = prepare(grant, port);
    row["op"] = json!("prepare_registration");
    row["account"]["codecs"] = json!([]);
    row
}

#[test]
fn a_dormant_or_running_registrar_never_binds_its_station_port() {
    let local = UdpSocket::bind("0.0.0.0:0").unwrap();
    let registrar = TcpListener::bind("127.0.0.1:0").unwrap();
    registrar.set_nonblocking(true).unwrap();
    for activate in [false, true] {
        let (worker, mut socket, grant) = negotiate_with_role(ROLE);
        let mut row = registration(&grant, local.local_addr().unwrap().port());
        row["account"]["registrar"]["url"] =
            json!(format!("https://{}/", registrar.local_addr().unwrap()));
        command(&mut socket, row);
        assert_eq!(
            receive(&mut socket),
            json!({"grant":grant,"state":"prepared"})
        );
        assert!(registrar.accept().is_err());
        if activate {
            command(&mut socket, json!({"op":"activate","grant":grant}));
            let active = json!({"grant":grant,"state":"active","registration":"pending"});
            assert_eq!(receive(&mut socket), active);
            let deadline = Instant::now() + Duration::from_secs(4);
            let mut tls = loop {
                if let Ok((connection, source)) = registrar.accept() {
                    assert!(source.ip().is_loopback());
                    break connection;
                }
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(3));
            };
            tls.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
            let mut header = [0; 1];
            tls.read_exact(&mut header).unwrap();
            assert_eq!(header[0], 22);
            command(&mut socket, json!({"op":"observe","grant":grant}));
            assert_eq!(receive(&mut socket), active);
            drop(tls);
            loop {
                command(&mut socket, json!({"op":"observe","grant":grant}));
                let state = receive(&mut socket);
                if state["registration"] == "retry" {
                    assert_eq!(
                        state,
                        json!({"grant":grant,"state":"active","registration":"retry"})
                    );
                    break;
                }
                assert_eq!(state, active);
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        command(&mut socket, json!({"op":"withdraw","grant":grant}));
        assert_eq!(
            receive(&mut socket),
            json!({"grant":grant,"state":"withdrawn"})
        );
        finish(worker, true);
    }
}

#[test]
fn the_registrar_rejects_mismatched_identities_capabilities_and_replaced_workers() {
    let other = if Uid::current().is_root() {
        "nobody"
    } else {
        "root"
    };
    let (worker, _) = launch_with_role(other, ROLE);
    finish(worker, false);
    let (old, mut socket, prior) = negotiate_with_role(ROLE);
    command(&mut socket, registration(&prior, 4569));
    assert_eq!(receive(&mut socket)["state"], "prepared");
    drop(socket);
    finish(old, false);
    for mode in [
        "role",
        "listener",
        "group",
        "old",
        "port",
        "account",
        "codecs",
        "missing",
        "username",
        "credential",
        "stale",
        "dial",
        "listen",
        "activate",
        "lost",
    ] {
        let (worker, mut socket, grant) =
            negotiate_with_role(if mode == "listener" { &[] } else { ROLE });
        assert_ne!(grant["worker"], prior["worker"]);
        let mut row = registration(&grant, 4569);
        match mode {
            "role" => row["op"] = json!("prepare"),
            "listener" => {}
            "group" => {
                row = json!({"op":"prepare_group","grant":{"station":grant["station"],"request_id":grant["request_id"],"worker":grant["worker"],"listener_id":Uuid::new_v4()}})
            }
            "old" => row["grant"] = prior.clone(),
            "port" => row["grant"]["port_id"] = json!(Uuid::nil()),
            "account" => row["grant"]["account_id"] = json!(Uuid::nil()),
            "codecs" => row["account"]["codecs"] = json!(["ulaw"]),
            "missing" => {
                row["account"].as_object_mut().unwrap().remove("registrar");
            }
            "username" => row["account"]["registrar"]["url"] = json!("https://user@127.0.0.1:1"),
            "credential" => row["account"]["registrar"]["credential_b64"] = json!(""),
            _ => {
                command(&mut socket, row);
                assert_eq!(receive(&mut socket)["state"], "prepared");
                command(&mut socket, json!({"op":"activate","grant":grant}));
                assert_eq!(receive(&mut socket)["state"], "active");
                if mode == "lost" {
                    drop(socket);
                    finish(worker, false);
                    continue;
                }
                let mut request = dial::request(&grant, "127.0.0.1:1".parse().unwrap());
                row = match mode {
                    "stale" => json!({"op":"withdraw","grant":prior}),
                    "activate" => json!({"op":"activate","grant":grant}),
                    "listen" => {
                        let mut listen = request["op"]["dial"].clone();
                        listen.as_object_mut().unwrap().remove("address");
                        listen.as_object_mut().unwrap().remove("destination");
                        request["op"] = json!({"listen":listen});
                        request
                    }
                    _ => request,
                };
            }
        }
        command(&mut socket, row);
        finish(worker, false);
        assert!(!matches!(socket.read(&mut [0; 1]), Ok(1)));
    }
}
