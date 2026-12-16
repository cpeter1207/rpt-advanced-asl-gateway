use super::*;
use std::num::{NonZeroU16, NonZeroU64};
use tokio::net::UnixStream;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn approval_is_single_use_and_lives_only_for_its_original_datagram() {
    let (station, worker) = UnixStream::pair().unwrap();
    let uid = rptadv_station_ipc::service_uid();
    let (station, worker) = tokio::join!(
        Control::connect(station, uid, None),
        Control::negotiate(worker, uid)
    );
    let mut worker = worker.unwrap();
    let mut station = station.unwrap();
    let local = Authority {
        station: [1; 16],
        account: [2; 16],
        generation: NonZeroU64::MIN,
        wire: NonZeroU64::MIN,
        port: NonZeroU16::MIN,
    };
    let other = Authority {
        account: [3; 16],
        ..local
    };
    let mut admission = Admission {
        control: &mut worker,
        local: Some(local),
        expires: u64::MAX,
        query: json!({}),
        asked: false,
        failed: false,
        approved: None,
        peer: None,
    };
    let source = "127.0.0.1";
    assert!(!admission.authorize(other, "9", source));
    assert!(!admission.authorize(local, &"1".repeat(64), source));
    assert!(!admission.authorize(local, "9", "host.invalid"));
    assert!(!admission.authorize(local, "9", source));
    admission.complete_peer(local, "9", source, |_| {
        panic!("unconfirmed or expired authority")
    });
    for (identity, remote, address) in [
        (other, "9", source),
        (local, "10", source),
        (local, "9", "127.0.0.2"),
    ] {
        admission.approved = Some((local, "9".into(), source.parse().unwrap()));
        admission.complete_peer(identity, remote, address, |_| panic!("mismatched identity"));
        assert!(admission.approved.is_none());
    }
    admission
        .individual(|this| {
            this.approved = Some((local, "9".into(), source.parse().unwrap()));
            Ok(false)
        })
        .unwrap();
    assert!(admission.approved.is_none());
    admission.expires = 0;
    admission.approved = Some((local, "9".into(), source.parse().unwrap()));
    admission.complete_peer(local, "9", source, |_| {
        panic!("unconfirmed or expired authority")
    });
    admission.asked = false;
    let task = tokio::spawn(async move {
        let mut answer = station.receive().await.unwrap();
        assert_eq!(answer["state"], "authorize");
        answer["state"] = json!("allow");
        station.send(&answer).await.unwrap();
    });
    assert!(!admission.authorize(local, "9", source));
    assert!(!admission.failed);
    assert!(admission.approved.is_none());
    task.await.unwrap();
}
