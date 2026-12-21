//! PID 1 should observe prepared service and control progress, never a timer
//! running independently of the authenticated worker.
use super::*;
use std::os::{
    linux::net::SocketAddrExt,
    unix::net::{SocketAddr, UnixDatagram},
};

fn exercise(role: &[&str], socket: UnixDatagram, path: &str) {
    socket.set_nonblocking(true).unwrap();
    let (worker, mut station, grant) = negotiate_notifying(role, Some(path));
    let mut bytes = [0; 64];
    assert_eq!(
        socket.recv(&mut bytes).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let reserved = UdpSocket::bind("0.0.0.0:0").unwrap();
    let port = reserved.local_addr().unwrap().port();
    let mut row = prepare(&grant, port);
    if role == ["--register-only"] {
        row = registration::registration(&grant, port);
    } else {
        row["account"].as_object_mut().unwrap().remove("registrar");
        if role == ["--dial-only"] {
            row["op"] = json!("prepare_dial");
        }
    }
    command(&mut station, row);
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"state":"prepared"})
    );
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let n = socket
        .recv(&mut bytes)
        .expect("missing prepared notification");
    assert_eq!(&bytes[..n], b"READY=1\nWATCHDOG=1");
    drop(reserved);
    for op in ["activate", "observe"] {
        command(&mut station, json!({"op":op,"grant":grant}));
        let reply = receive(&mut station);
        assert_eq!(reply["state"], "active");
        assert_eq!(reply["grant"], grant);
        let n = socket.recv(&mut bytes).expect("missing watchdog progress");
        assert_eq!(&bytes[..n], b"WATCHDOG=1");
        if op == "activate" {
            // Polling the listener or waiting for the registrar is not station progress.
            socket
                .set_read_timeout(Some(Duration::from_millis(1100)))
                .unwrap();
            assert_eq!(
                socket.recv(&mut bytes).unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        }
    }
    command(&mut station, json!({"op":"withdraw","grant":grant}));
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"state":"withdrawn"})
    );
    let n = socket
        .recv(&mut bytes)
        .expect("missing retirement progress");
    assert_eq!(&bytes[..n], b"WATCHDOG=1");
    finish(worker, true);
}

#[test]
fn listener_reports_only_prepared_and_active_progress() {
    let name = format!("asl-{}", Uuid::new_v4());
    let addr = SocketAddr::from_abstract_name(name.as_bytes()).unwrap();
    exercise(
        &[],
        UnixDatagram::bind_addr(&addr).unwrap(),
        &format!("@{name}"),
    );
}

#[test]
fn separate_dial_and_registrar_report_progress() {
    for role in ["--dial-only", "--register-only"] {
        let path = std::env::temp_dir().join(format!("asl-{}.sock", Uuid::new_v4()));
        let socket = UnixDatagram::bind(&path).unwrap();
        exercise(&[role], socket, path.to_str().unwrap());
        std::fs::remove_file(path).unwrap();
    }
}

// The manager losing its notification socket must not turn a completed
// station-side withdrawal into an ambiguous operation.
#[test]
fn a_lost_monitor_does_not_suppress_withdrawal() {
    let name = format!("asl-{}", Uuid::new_v4());
    let addr = SocketAddr::from_abstract_name(name.as_bytes()).unwrap();
    let socket = UnixDatagram::bind_addr(&addr).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (worker, mut station, grant) = negotiate_notifying(&[], Some(&format!("@{name}")));
    let grant = json!({"station":grant["station"],"worker":grant["worker"],
        "request_id":grant["request_id"],"listener_id":Uuid::new_v4()});
    command(&mut station, json!({"op":"prepare_group","grant":grant}));
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"state":"prepared"})
    );
    let mut bytes = [0; 64];
    let n = socket.recv(&mut bytes).unwrap();
    assert_eq!(&bytes[..n], b"READY=1\nWATCHDOG=1");
    command(&mut station, json!({"op":"activate","grant":grant}));
    assert_eq!(receive(&mut station)["state"], "active");
    let n = socket.recv(&mut bytes).unwrap();
    assert_eq!(&bytes[..n], b"WATCHDOG=1");
    drop(socket);
    // A late observation also traverses the normal progress notification path.
    std::thread::sleep(Duration::from_millis(1100));
    command(&mut station, json!({"op":"observe","grant":grant}));
    assert_eq!(receive(&mut station)["state"], "active");
    command(&mut station, json!({"op":"withdraw","grant":grant}));
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"state":"withdrawn"})
    );
    finish(worker, true);
}
