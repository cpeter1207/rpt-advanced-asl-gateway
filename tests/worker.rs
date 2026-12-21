//! Run the actual worker as a separate process over one inherited Unix stream.
#[path = "worker/dial.rs"]
mod dial;
#[path = "worker/group.rs"]
mod group;
#[path = "worker/registration.rs"]
mod registration;
#[path = "worker/watchdog.rs"]
mod watchdog;
use base64::{Engine, engine::general_purpose::STANDARD};
use nix::unistd::{Uid, User};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    net::UdpSocket,
    os::{fd::OwnedFd, unix::net::UnixStream},
    process::{Child, Command, Stdio},
    time::Duration,
};
use uuid::Uuid;

fn launch(peer: &str) -> (Child, UnixStream) {
    launch_with_role(peer, &[])
}

fn launch_with_role(peer: &str, role: &[&str]) -> (Child, UnixStream) {
    launch_notifying(peer, role, None)
}

fn launch_notifying(peer: &str, role: &[&str], notify: Option<&str>) -> (Child, UnixStream) {
    let (station, endpoint) = UnixStream::pair().unwrap();
    station
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    let executable = std::env::var_os("ASL_WORKER_UNDER_TEST")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_rpt-advanced-asl-gateway").into());
    let mut cmd = Command::new(executable);
    cmd.env_remove("NOTIFY_SOCKET");
    if let Some(path) = notify {
        cmd.env("NOTIFY_SOCKET", path);
    }
    let child = cmd
        .args([peer, &std::env::var("RPT_ADVANCED_LIBDIR").unwrap()])
        .args(role)
        .stdin(OwnedFd::from(endpoint))
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    (child, station)
}

fn send(station: &mut UnixStream, body: &[u8]) {
    station
        .write_all(&(body.len() as u32).to_be_bytes())
        .unwrap();
    station.write_all(body).unwrap();
}

fn receive(station: &mut UnixStream) -> Value {
    let mut prefix = [0; 4];
    station.read_exact(&mut prefix).unwrap();
    let n = u32::from_be_bytes(prefix);
    assert!((1..=8192).contains(&n));
    let mut bytes = vec![0; n as usize];
    station.read_exact(&mut bytes).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn current_user() -> String {
    User::from_uid(Uid::current()).unwrap().unwrap().name
}

fn negotiate() -> (Child, UnixStream, Value) {
    negotiate_with_role(&[])
}

fn negotiate_with_role(role: &[&str]) -> (Child, UnixStream, Value) {
    negotiate_notifying(role, None)
}

fn negotiate_notifying(role: &[&str], notify: Option<&str>) -> (Child, UnixStream, Value) {
    let (worker, mut station) = launch_notifying(&current_user(), role, notify);
    send(&mut station, br#"{"versions":[1]}"#);
    assert_eq!(receive(&mut station), json!({"version":1}));
    let welcome = receive(&mut station);
    let id: Uuid = serde_json::from_value(welcome["worker"].clone()).unwrap();
    assert!(!id.is_nil());
    let mut expected = json!({"worker":id});
    match role {
        [] => {}
        ["--dial-only"] => expected["role"] = json!("dial"),
        ["--register-only"] => expected["role"] = json!("registration"),
        _ => panic!("unexpected test role"),
    }
    assert_eq!(welcome, expected);
    (
        worker,
        station,
        json!({
            "worker":id, "station":Uuid::new_v4(), "port_id":Uuid::new_v4(),
            "account_id":Uuid::new_v4(), "generation":7, "request_id":Uuid::new_v4()
        }),
    )
}

fn prepare(grant: &Value, port: u16) -> Value {
    json!({"op":"prepare","grant":grant, "account":{
        "node":716701,"port":port, "codecs":["ulaw", "opus"],
        "registrar":{
            "url":"https://127.0.0.1:1/", "interval_s":60,
            "record_version":Uuid::new_v4(),
            "credential_b64":STANDARD.encode("fixture-only")
        }
    }})
}

fn command(station: &mut UnixStream, body: Value) {
    send(station, &serde_json::to_vec(&body).unwrap());
}

fn finish(worker: Child, success: bool) {
    let output = worker.wait_with_output().unwrap();
    assert_eq!(output.status.success(), success);
    assert!(output.stdout.is_empty());
    for secret in [
        String::from("fixture-only"),
        STANDARD.encode("fixture-only"),
    ] {
        assert!(!String::from_utf8_lossy(&output.stderr).contains(&secret));
    }
}

#[test]
fn activation_requires_a_matching_preconnected_station_and_valid_protocol() {
    let other = if Uid::current().is_root() {
        "nobody"
    } else {
        "root"
    };
    let (worker, _peer) = launch(other);
    finish(worker, false);
    for frame in [
        br#"[]"#.as_slice(),
        br#"{"versions":[2]}"#,
        br#"{"versions":[1],"versions":[2]}"#,
        b"",
    ] {
        let (worker, mut station) = launch(&current_user());
        send(&mut station, frame);
        finish(worker, false);
    }
    let (worker, mut station) = launch(&current_user());
    station.write_all(&8193u32.to_be_bytes()).unwrap();
    finish(worker, false);
}

#[test]
fn prepare_is_dormant_and_withdrawal_releases_the_confirmed_listener() {
    for registered in [false, true] {
        let (worker, mut station, grant) = negotiate();
        let reserved = UdpSocket::bind("0.0.0.0:0").unwrap();
        let local = reserved.local_addr().unwrap();
        let mut row = prepare(&grant, local.port());
        if !registered {
            row["account"].as_object_mut().unwrap().remove("registrar");
        }
        command(&mut station, row);
        assert_eq!(
            receive(&mut station),
            json!({"grant":grant,"state":"prepared"})
        );
        drop(reserved);
        for op in ["activate", "observe"] {
            command(&mut station, json!({"op":op,"grant":grant}));
            let state = receive(&mut station);
            assert_eq!(state["grant"], grant);
            assert_eq!(state["state"], "active");
            if registered {
                assert!(matches!(
                    state["registration"].as_str(),
                    Some("pending" | "retry")
                ));
            } else {
                assert_eq!(state["registration"], "off");
            }
            assert!(UdpSocket::bind(local).is_err());
        }
        command(&mut station, json!({"op":"withdraw","grant":grant}));
        assert_eq!(
            receive(&mut station),
            json!({"grant":grant,"state":"withdrawn"})
        );
        let _reclaimed = UdpSocket::bind(local).unwrap();
        finish(worker, true);
    }
}

#[test]
fn stale_or_lost_grants_retire_only_this_owner() {
    let (first, control, prior) = negotiate();
    drop(control);
    finish(first, false);
    for fault in [
        "old-worker",
        "early-observe",
        "busy",
        "withdraw",
        "lost",
        "replay",
        "wrong-station",
    ] {
        let (worker, mut station, grant) = negotiate();
        let reserved = UdpSocket::bind("0.0.0.0:0").unwrap();
        let local = reserved.local_addr().unwrap();
        let selected = if fault == "old-worker" {
            &prior
        } else {
            &grant
        };
        command(&mut station, prepare(selected, local.port()));
        if fault == "old-worker" {
            finish(worker, false);
            continue;
        }
        assert_eq!(receive(&mut station)["state"], "prepared");
        match fault {
            "withdraw" | "early-observe" => {
                let op = if fault == "withdraw" {
                    "withdraw"
                } else {
                    "observe"
                };
                command(&mut station, json!({"op":op,"grant":grant}));
                if fault == "withdraw" {
                    assert_eq!(receive(&mut station)["state"], "withdrawn");
                }
                finish(worker, fault == "withdraw");
            }
            "busy" => {
                command(&mut station, json!({"op":"activate","grant":grant}));
                finish(worker, false);
            }
            _ => {
                drop(reserved);
                command(&mut station, json!({"op":"activate","grant":grant}));
                assert_eq!(receive(&mut station)["state"], "active");
                match fault {
                    "lost" => drop(station),
                    "replay" => command(&mut station, json!({"op":"activate","grant":grant})),
                    _ => {
                        let mut bad = grant.clone();
                        bad["station"] = json!(Uuid::new_v4());
                        command(&mut station, json!({"op":"observe","grant":bad}));
                    }
                }
                finish(worker, false);
                let _reclaimed = UdpSocket::bind(local).unwrap();
            }
        }
    }
}

#[test]
fn segmented_confirmation_cannot_grant_a_call() {
    use rpt_advanced_asl_gateway::iax::IaxClient;
    let client = IaxClient::load(std::path::Path::new("librptadviax2.so.2")).unwrap();
    let (worker, mut station, grant) = negotiate();
    let reserved = UdpSocket::bind("127.0.0.1:0").unwrap();
    let local = reserved.local_addr().unwrap();
    let mut row = prepare(&grant, local.port());
    row["account"].as_object_mut().unwrap().remove("registrar");
    command(&mut station, row);
    assert_eq!(receive(&mut station)["state"], "prepared");
    drop(reserved);
    command(&mut station, json!({"op":"activate","grant":grant}));
    assert_eq!(receive(&mut station)["state"], "active");
    let body = serde_json::to_vec(&json!({"op":"observe","grant":grant})).unwrap();
    station
        .write_all(&(body.len() as u32).to_be_bytes())
        .unwrap();
    station.write_all(&body[..1]).unwrap();
    assert!(client.dial(local, "716799", "716701", "", 1000).is_err());
    station.write_all(&body[1..]).unwrap();
    assert_eq!(receive(&mut station)["state"], "active");
    command(&mut station, json!({"op":"withdraw","grant":grant}));
    assert_eq!(receive(&mut station)["state"], "withdrawn");
    finish(worker, true);
}

#[test]
fn restart_during_selection_or_registrar_drain_cannot_confirm_the_previous_owner() {
    use std::{net::TcpListener, time::Instant};
    for pending in ["prepare", "withdraw"] {
        let registrar = TcpListener::bind("127.0.0.1:0").unwrap();
        registrar.set_nonblocking(true).unwrap();
        let (mut old, mut control, prior) = negotiate();
        let reserved = UdpSocket::bind("0.0.0.0:0").unwrap();
        let address = reserved.local_addr().unwrap();
        let mut settings = prepare(&prior, address.port());
        settings["account"]["registrar"]["url"] =
            json!(format!("https://{}/", registrar.local_addr().unwrap()));
        let inflight = if pending == "prepare" {
            let bytes = serde_json::to_vec(&settings).unwrap();
            control
                .write_all(&(bytes.len() as u32).to_be_bytes())
                .unwrap();
            control.write_all(&bytes[..bytes.len() - 1]).unwrap();
            drop(reserved);
            None
        } else {
            command(&mut control, settings);
            assert_eq!(receive(&mut control)["state"], "prepared");
            drop(reserved);
            command(&mut control, json!({"op":"activate","grant":prior}));
            assert_eq!(receive(&mut control)["state"], "active");
            // Keep the real registrar in TLS setup throughout the withdrawal.
            let until = Instant::now() + Duration::from_secs(4);
            let mut connection = loop {
                if let Ok((stream, _)) = registrar.accept() {
                    break stream;
                }
                assert!(Instant::now() < until);
                std::thread::sleep(Duration::from_millis(5));
            };
            connection
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            connection.read_exact(&mut [0; 1]).unwrap();
            command(&mut control, json!({"op":"withdraw","grant":prior}));
            Some(connection)
        };
        let until = Instant::now() + Duration::from_secs(4);
        let reservation = loop {
            if let Ok(socket) = UdpSocket::bind(address) {
                break socket;
            }
            assert!(Instant::now() < until);
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(old.try_wait().unwrap().is_none());
        old.kill().unwrap();
        assert!(!old.wait().unwrap().success());
        drop(inflight);
        assert!(!matches!(control.read(&mut [0; 1]), Ok(1)));
        let (replacement, mut socket, grant) = negotiate();
        assert_ne!(prior["worker"], grant["worker"]);
        command(&mut socket, prepare(&prior, address.port()));
        finish(replacement, false);

        let (fresh, mut socket, grant) = negotiate();
        let mut settings = prepare(&grant, address.port());
        settings["account"]
            .as_object_mut()
            .unwrap()
            .remove("registrar");
        command(&mut socket, settings);
        assert_eq!(receive(&mut socket)["state"], "prepared");
        drop(reservation);
        command(&mut socket, json!({"op":"activate","grant":grant}));
        assert_eq!(receive(&mut socket)["state"], "active");
        command(&mut socket, json!({"op":"withdraw","grant":grant}));
        assert_eq!(
            receive(&mut socket),
            json!({"grant":grant,"state":"withdrawn"})
        );
        finish(fresh, true);
        let _released = UdpSocket::bind(address).unwrap();
    }
}
