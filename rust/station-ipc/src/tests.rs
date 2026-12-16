//! Kernel credentials are verified before client or server consumes a message.
use super::*;

#[test]
fn peers_must_be_unique_non_root_local_accounts() {
    let users = "station:x:120:123::/:/bin/false\napi:x:121:123::/:/bin/false\n";
    assert_eq!(lookup_uid(users, "api").unwrap(), 121);
    for account in ["", "root", "station2", "ap", "api:x"] {
        assert!(lookup_uid(users, account).is_err());
    }
    for row in [
        "api:x:0:0::/:/bin/false",
        "api:x:4294967295:1::/:/bin/false",
        "api:x:none:1::/:/bin/false",
        "api:x:",
        "api:x:5:1::/:/bin/false\napi:x:6:1::/:/bin/false",
        "api:x:5:1::/:/bin/false\nother:x:5:2::/:/bin/false",
    ] {
        assert!(lookup_uid(row, "api").is_err(), "{row}");
    }
    assert!(local_service_uid("root").is_err());
}

#[tokio::test]
async fn encoded_frames_enforce_both_bounds_without_sending_a_prefix_on_error() {
    let (sender, receiver) = UnixStream::pair().unwrap();
    let mut tx = Channel::<3>(sender);
    let mut rx = Channel::<3>(receiver);
    for bytes in [b"".as_slice(), b"1234"] {
        assert_eq!(
            tx.send_bytes(bytes).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    tx.send_bytes(b"123").await.unwrap();
    assert_eq!(&**rx.receive_bytes().await.unwrap(), b"123");
    drop(tx);
    rx.interrupted().await;
}

#[tokio::test]
async fn station_client_checks_uid_pid_and_confirmed_protocol() {
    let (peer, client) = UnixStream::pair().unwrap();
    let uid = service_uid();
    let pid = client.peer_cred().unwrap().pid().unwrap();
    for (uid, pid) in [(uid ^ 1, None), (uid, Some(pid + 1))] {
        let (_, client) = UnixStream::pair().unwrap();
        assert!(
            matches!(Channel::<1024>::connect(client, uid, pid).await, Err(e) if e.kind() == ErrorKind::PermissionDenied)
        );
    }
    let (server, client) = tokio::join!(
        Channel::<1024>::negotiate(peer, uid),
        Channel::<1024>::connect(client, uid, Some(pid))
    );
    let mut server = server.unwrap();
    let mut client = client.unwrap();
    let socket: &UnixStream = client.as_ref();
    assert_eq!(socket.peer_cred().unwrap().uid(), uid);
    client.send(&json!({"op":"reload"})).await.unwrap();
    let frame = server.receive_bytes().await.unwrap();
    assert_eq!(frame.as_slice(), br#"{"op":"reload"}"#);

    let (peer, client) = UnixStream::pair().unwrap();
    let mut peer = Channel::<1024>(peer);
    let (_, outcome) = tokio::join!(
        async {
            assert_eq!(peer.receive().await.unwrap(), json!({"versions":[1]}));
            peer.send(&json!({"version":2})).await.unwrap();
        },
        Channel::<1024>::connect(client, uid, None)
    );
    assert!(matches!(outcome, Err(error) if error.kind() == ErrorKind::Unsupported));
}
