//! Connect an isolated numeric peer using the released IAX and codec providers.
use super::*;
use rpt_advanced_asl_gateway::iax::{
    IaxEvent, IaxPeer, Network,
    managed::{Authority, Incoming, Listeners},
};
use rptadv_gateway_pcm::{Grant, now_ns};
use std::{net::SocketAddr, num::NonZeroU64, path::Path, time::Instant};

pub(super) fn start(codec: &str) -> (Child, UnixStream, Value) {
    let (child, socket, grant, _) = start_account(codec, None, 0);
    (child, socket, grant)
}

fn start_account(
    codec: &str,
    previous: Option<&Value>,
    port: u16,
) -> (Child, UnixStream, Value, u16) {
    let (worker, mut control, mut grant) = negotiate();
    if let Some(parent) = previous {
        for field in ["station", "account_id", "port_id", "generation"] {
            grant[field] = parent[field].clone();
        }
    }
    let reserved = UdpSocket::bind(("0.0.0.0", port)).unwrap();
    let port = reserved.local_addr().unwrap().port();
    let mut request = prepare(&grant, port);
    request["account"]
        .as_object_mut()
        .unwrap()
        .remove("registrar");
    request["account"]["codecs"] = json!([codec]);
    command(&mut control, request);
    assert_eq!(receive(&mut control)["state"], "prepared");
    drop(reserved);
    command(&mut control, json!({"op":"activate","grant":grant}));
    assert_eq!(receive(&mut control)["state"], "active");
    (worker, control, grant, port)
}

pub(super) fn request(grant: &Value, address: SocketAddr) -> Value {
    json!({"grant":grant,"op":{"dial":{
        "endpoint":Uuid::new_v4(),"sequence":1,"destination":"716799","address":address,
        "expires":now_ns()+10_000_000_000u64,"jitter_ms":[20,40,100]
    }}})
}

struct Remote {
    listener: Listeners,
    _network: Network,
    address: SocketAddr,
    authority: Authority,
}

impl Remote {
    fn open(codec: &str) -> Self {
        let path = std::env::var("RPT_ADVANCED_LIBDIR").unwrap();
        let network = unsafe { Network::load(Path::new(&path)) }.unwrap();
        let reserve = UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = reserve.local_addr().unwrap();
        let authority = Authority {
            station: [11; 16],
            account: [12; 16],
            generation: NonZeroU64::MIN,
            wire: NonZeroU64::new(716799).unwrap(),
            port: address.port().try_into().unwrap(),
        };
        let mut listener = Listeners::default();
        listener
            .prepare_with_codecs(
                None,
                authority.generation,
                &[authority],
                [(
                    authority.wire,
                    [(String::new(), std::sync::Arc::from([codec.to_owned()]))].into(),
                )]
                .into(),
            )
            .unwrap();
        drop(reserve);
        listener
            .apply(authority.generation, network.client(), |server| {
                network.enable_listener(server)
            })
            .unwrap();
        listener.publish(authority.generation).unwrap();
        listener.finish(authority.generation).unwrap();
        Self {
            _network: network,
            listener,
            address,
            authority,
        }
    }

    fn accept(&mut self) -> IaxPeer {
        struct Capture(Authority, Option<IaxPeer>);
        impl Incoming for Capture {
            fn authorize(&mut self, local: Authority, remote: &str, source: &str) -> bool {
                local == self.0 && remote == "716701" && source == "127.0.0.1"
            }
            fn accept(&mut self, _: Authority, _: &str, _: &str, peer: IaxPeer) {
                self.1 = Some(peer);
            }
        }
        let mut capture = Capture(self.authority, None);
        let deadline = Instant::now() + Duration::from_secs(5);
        while capture.1.is_none() {
            assert!(Instant::now() < deadline, "no admitted outbound call");
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            self.listener.poll(now as u32, &mut capture).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        capture.1.unwrap()
    }
}

/// One separately supervised endpoint and the existing loopback traffic witness.
struct Link {
    request: Value,
    peer: IaxPeer,
    audio: rptadv_gateway_pcm::Audio,
    events: Option<rptadv_gateway_pcm::Events>,
    scheduled: Option<rptadv_gateway_pcm::ScheduledSender>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    tick: u64,
}

impl Link {
    fn attach(remote: &mut Remote, station: &mut UnixStream, grant: &Value, codec: &str) -> Self {
        Self::open(remote, station, grant, codec, None)
    }

    fn open(
        remote: &mut Remote,
        station: &mut UnixStream,
        grant: &Value,
        codec: &str,
        events: Option<&str>,
    ) -> Self {
        Self::attach_profile(remote, station, grant, codec, events, false)
    }
    fn attach_profile(
        remote: &mut Remote,
        station: &mut UnixStream,
        grant: &Value,
        codec: &str,
        events: Option<&str>,
        supervised: bool,
    ) -> Self {
        let mut dial = request(grant, remote.address);
        if supervised {
            dial["op"]["dial"]["lease"] = json!("supervised");
            dial["op"]["dial"]["expires"] = json!(now_ns() + 1_500_000_000u64);
        }
        if let Some(events) = events {
            dial["op"]["dial"]["events"] = json!(events);
        }
        let endpoint: Uuid =
            serde_json::from_value(dial["op"]["dial"]["endpoint"].clone()).unwrap();
        let expires = dial["op"]["dial"]["expires"].as_u64().unwrap();
        command(station, dial.clone());
        let peer = remote.accept();
        let rate = peer.sample_rate_hz();
        assert_eq!(peer.codec().as_deref(), Some(codec));
        let mut receipt = json!({"grant":grant,"state":"answered","sequence":1,"endpoint":endpoint,"rate":rate,"codec":codec});
        if let Some(events) = events {
            receipt["events"] = json!(events);
        }
        let expires = if supervised {
            receipt["lease"] = json!("supervised");
            u64::MAX
        } else {
            expires
        };
        let answered = receive(station);
        if events == Some("asl-v2") {
            let epoch = answered["origin_ns"].as_u64().unwrap();
            assert!(epoch <= now_ns());
            receipt["origin_ns"] = json!(epoch);
        }
        assert_eq!(answered, receipt);
        let attachment = Grant {
            station: serde_json::from_value(grant["station"].clone()).unwrap(),
            worker: serde_json::from_value(grant["worker"].clone()).unwrap(),
            endpoint,
            generation: 1,
            rate,
            expires,
            downlink: 0,
            uplink: 0,
        };
        let offer = attachment.offer(&*station).unwrap();
        receipt["state"] = json!("attached");
        assert_eq!(receive(station), receipt);
        let (mut pump, audio) = offer.confirm().unwrap();
        Self {
            request: dial,
            events: events.map(|_| pump.events().unwrap()),
            scheduled: (events == Some("asl-v2")).then(|| pump.scheduled_sender().unwrap()),
            peer,
            audio,
            task: tokio::spawn(pump.run()),
            tick: 0,
        }
    }

    async fn traffic(&mut self, frames_each_way: usize) {
        let codec = self.peer.codec().unwrap();
        let frames = usize::try_from(self.peer.sample_rate_hz() / 50).unwrap();
        let samples = vec![0.35; frames];
        let mut station_received = 0;
        let mut remote_received = 0;
        let mut input = [0.; 8192];
        for _ in 0..120 {
            let step = self.tick;
            self.tick += 1;
            let now = now_ns();
            assert!(
                self.audio
                    .publish(now, step * frames as u64, now + 180_000_000, &samples)
            );
            let mut packet = self
                .peer
                .prepare_block(&samples, (step * 20) as u32)
                .unwrap();
            let until = Instant::now() + Duration::from_secs(1);
            while !packet.send(&mut self.peer).unwrap() {
                assert!(Instant::now() < until);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            if let Some(block) = self.audio.receive(now_ns()) {
                station_received += usize::from(block.samples().iter().any(|v| v.abs() > 0.01));
            }
            if let IaxEvent::Audio(n) = self.peer.poll(&mut input, &mut [0; 1024]).unwrap() {
                remote_received += usize::from(input[..n].iter().any(|v| v.abs() > 0.01));
            }
            if station_received >= frames_each_way && remote_received >= frames_each_way {
                break;
            }
        }
        assert!(
            station_received >= frames_each_way,
            "no {codec} from remote"
        );
        assert!(
            remote_received >= frames_each_way,
            "no {codec} from station"
        );
    }

    async fn retired(mut self) {
        assert!(
            tokio::time::timeout(Duration::from_secs(2), self.task)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        let now = now_ns();
        assert!(!self.audio.active(now));
        assert!(self.audio.receive(now).is_none());
        assert!(
            !self
                .audio
                .publish(now, self.tick * 960, now + 30_000_000, &[0.7; 160])
        );
    }
}

#[tokio::test]
async fn a_station_bound_dial_carries_both_pcm_directions_until_control_loss() {
    for codec in ["ulaw", "slin@48000"] {
        let mut remote = Remote::open(codec);
        let (worker, mut station, grant) = start(codec);
        let mut call = Link::attach(&mut remote, &mut station, &grant, codec);
        call.peer.send_text(b"unnegotiated !NEWKEY1!").unwrap();
        call.traffic(2).await;
        command(&mut station, json!({"op":"observe","grant":grant}));
        assert_eq!(receive(&mut station)["state"], "active");
        if codec == "ulaw" {
            command(&mut station, json!({"op":"withdraw","grant":grant}));
            assert_eq!(receive(&mut station)["state"], "withdrawn");
        } else {
            // An old grant cannot replace a live call.
            command(&mut station, call.request.clone());
        }
        call.retired().await;
        finish(worker, codec == "ulaw");
    }
}

#[test]
fn invalid_endpoint_grants_never_open_an_iax_call() {
    let capture = UdpSocket::bind("127.0.0.1:0").unwrap();
    capture.set_nonblocking(true).unwrap();
    for (key, bad) in [
        ("endpoint", json!(Uuid::nil())),
        ("sequence", json!(3)),
        ("events", json!("unsupported")),
        ("text", json!("asl-v1")),
        ("lease", json!("supervised")),
        ("destination", json!("")),
        ("destination", json!("7".repeat(64))),
        ("destination", json!("7167x9")),
        ("address", json!("127.0.0.1:0")),
        ("jitter_ms", json!([40, 20, 100])),
        ("expires", json!(0)),
        ("expires", json!(u64::MAX)),
    ] {
        let (worker, mut control, grant) = start("ulaw");
        let mut invalid = request(&grant, capture.local_addr().unwrap());
        invalid["op"]["dial"][key] = bad;
        command(&mut control, invalid);
        finish(worker, false);
        assert_eq!(
            capture.recv(&mut [0; 1500]).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[test]
fn dial_needs_a_station_descriptor_and_the_same_account_grant() {
    for fault in ["missing", "wrong", "lost"] {
        let mut remote = Remote::open("ulaw");
        let (worker, mut control, grant) = start("ulaw");
        let dial = request(&grant, remote.address);
        command(&mut control, dial);
        if fault == "lost" {
            drop(control);
        } else {
            let _peer = remote.accept();
            assert_eq!(receive(&mut control)["state"], "answered");
            if fault == "wrong" {
                control.write_all(b"x").unwrap();
            } else {
                drop(control);
            }
        }
        finish(worker, false);
    }
}

#[test]
fn refused_call_and_endpoint_close_retain_the_listener_until_withdrawal() {
    use rpt_advanced_asl_gateway::iax::managed::NoEndpoint;
    let mut remote = Remote::open("ulaw");
    let (worker, mut control, grant) = start("ulaw");
    control
        .set_read_timeout(Some(Duration::from_secs(7)))
        .unwrap();
    let request1 = request(&grant, remote.address);
    command(&mut control, request1.clone());
    for _ in 0..40 {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        remote.listener.poll(now as u32, &mut NoEndpoint).unwrap();
        std::thread::sleep(Duration::from_millis(3));
    }
    assert_eq!(
        receive(&mut control),
        json!({"grant":grant,"state":"refused","endpoint":request1["op"]["dial"]["endpoint"],"sequence":1})
    );
    let mut next = request(&grant, remote.address);
    next["op"]["dial"]["sequence"] = json!(2);
    command(&mut control, next.clone());
    let _peer = remote.accept();
    let mut receipt = receive(&mut control);
    assert_eq!(receipt["state"], "answered");
    let attachment = Grant {
        station: serde_json::from_value(grant["station"].clone()).unwrap(),
        worker: serde_json::from_value(grant["worker"].clone()).unwrap(),
        endpoint: serde_json::from_value(next["op"]["dial"]["endpoint"].clone()).unwrap(),
        generation: 2,
        rate: 8000,
        downlink: 0,
        uplink: 0,
        expires: next["op"]["dial"]["expires"].as_u64().unwrap(),
    };
    let offer = attachment.offer(&control).unwrap();
    receipt["state"] = json!("attached");
    assert_eq!(receive(&mut control), receipt);
    drop(offer.confirm().unwrap());
    std::thread::sleep(Duration::from_millis(30));
    command(&mut control, json!({"grant":grant,"op":"observe"}));
    assert_eq!(receive(&mut control)["state"], "active");
    command(&mut control, json!({"grant":grant,"op":"withdraw"}));
    assert_eq!(receive(&mut control)["state"], "withdrawn");
    finish(worker, true);
}

/// Keep the ordinary released codec and listener in the traffic witness.
/// Only the failed call's worker is stopped. The station-side executor lives on.
#[tokio::test]
async fn a_stalled_link_cannot_stop_another_and_reconnect_needs_fresh_authority() {
    use rustix::process::{Pid, Signal, WaitOptions, kill_process, waitpid};
    struct Stopped<'a>(&'a mut Child);
    impl Drop for Stopped<'_> {
        fn drop(&mut self) {
            // Never strand a stopped process if a traffic assertion fails.
            let _ = self.0.kill();
        }
    }

    let mut target = Remote::open("ulaw");
    let (mut worker, mut control, original, port) = start_account("ulaw", None, 0);
    let mut first = Link::attach(&mut target, &mut control, &original, "ulaw");
    let mut unaffected = Remote::open("ulaw");
    let (other, mut independent, authority) = start("ulaw");
    let mut continuing = Link::attach(&mut unaffected, &mut independent, &authority, "ulaw");
    first.traffic(2).await;
    continuing.traffic(2).await;

    let stalled = Stopped(&mut worker);
    let pid = Pid::from_child(stalled.0);
    kill_process(pid, Signal::STOP).unwrap();
    assert!(
        waitpid(Some(pid), WaitOptions::UNTRACED)
            .unwrap()
            .unwrap()
            .1
            .stopped()
    );
    // Fill the two slots without yielding. Each callback stays nonblocking,
    // drops overflow and retains source positions while the far end is stopped.
    let before = Instant::now();
    let mut queued = 0;
    for _ in 0..16 {
        let now = now_ns();
        for slot in 0..8 {
            if first
                .audio
                .publish(now, first.tick * 160, now + 80_000_000, &[0.7; 160])
            {
                assert!(slot < 2, "callback queue grew beyond two slots");
                queued += 1;
            }
            first.tick += 1;
        }
        continuing.traffic(1).await;
    }
    assert!(queued >= 2);
    assert!(before.elapsed() < Duration::from_secs(3));
    command(&mut independent, json!({"op":"observe","grant":authority}));
    assert_eq!(receive(&mut independent)["state"], "active");
    let previous = first.request.clone();
    drop(stalled);
    assert!(!worker.wait().unwrap().success());
    first.retired().await;
    continuing.traffic(2).await;

    // A restarted worker cannot honor the old command or a transmit request.
    for op in [previous["op"].clone(), json!("ptt")] {
        let (replacement, mut socket, fresh, _) = start_account("ulaw", Some(&original), port);
        assert_ne!(fresh["worker"], original["worker"]);
        let grant = if op == "ptt" { &fresh } else { &original };
        command(&mut socket, json!({"op":op,"grant":grant}));
        finish(replacement, false);
    }
    let (fresh, mut socket, current, _) = start_account("ulaw", Some(&original), port);
    assert_ne!(current["worker"], original["worker"]);
    let mut replacement = Link::attach(&mut target, &mut socket, &current, "ulaw");
    assert_ne!(
        replacement.request["op"]["dial"]["endpoint"],
        previous["op"]["dial"]["endpoint"]
    );
    replacement.traffic(2).await;
    continuing.traffic(2).await;
    for (mut station, grant, link, process) in [
        (socket, current, replacement, fresh),
        (independent, authority, continuing, other),
    ] {
        command(&mut station, json!({"op":"withdraw","grant":grant}));
        assert_eq!(
            receive(&mut station),
            json!({"state":"withdrawn","grant":grant})
        );
        link.retired().await;
        finish(process, true);
    }
}

#[path = "inbound.rs"]
mod inbound;

#[tokio::test]
async fn negotiated_digits_preserve_the_native_receipt_without_a_replay() {
    use rptadv_gateway_pcm::{Event, Kind};
    let mut target = Remote::open("ulaw");
    let (worker, mut control, grant) = start("ulaw");
    let mut link = Link::open(&mut target, &mut control, &grant, "ulaw", Some("asl-v1"));
    link.traffic(2).await;
    let events = link.events.as_mut().unwrap();
    let event = Event {
        kind: Kind::Digit(b'7'),
        token: 1,
        expires: now_ns() + 2_000_000_000,
    };
    assert!(events.send(now_ns(), event));
    assert!(events.send(now_ns(), event));
    assert!(!events.send(
        now_ns(),
        Event {
            kind: Kind::Key(true),
            ..event
        }
    ));
    link.peer.send_digit(b'#').unwrap();
    let mut accepted = 0;
    let mut caller = 0;
    let mut station = 0;
    let mut input = [0.; 8192];
    for _ in 0..140 {
        if let Some(frame) = events.receive(now_ns()) {
            match frame.kind {
                Kind::DigitReceipt(true) => {
                    assert_eq!((frame.token, frame.expires), (event.token, event.expires));
                    accepted += 1;
                }
                Kind::Digit(b'#') => caller += 1,
                Kind::Key(_) => {}
                _ => panic!("unrequested event"),
            }
        }
        if let IaxEvent::Digit(symbol) = link.peer.poll(&mut input, &mut [0; 1024]).unwrap() {
            assert_eq!(symbol, b'7');
            station += 1;
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    assert_eq!((accepted, caller, station), (1, 1, 1));
    link.traffic(1).await;
    command(&mut control, json!({"op":"withdraw","grant":grant}));
    assert_eq!(receive(&mut control)["state"], "withdrawn");
    link.retired().await;
    finish(worker, true);
}

#[tokio::test]
async fn scheduled_pcm_has_one_native_receipt_per_span_and_one_end() {
    use rptadv_gateway_pcm::Kind;
    for codec in ["ulaw", "slin@48000"] {
        let mut target = Remote::open(codec);
        let (worker, mut control, grant) = start(codec);
        let mut link = Link::open(&mut target, &mut control, &grant, codec, Some("asl-v2"));
        let queue = link.scheduled.as_mut().unwrap();
        let events = link.events.as_mut().unwrap();
        let mut input = [0.; 8192];
        let rate = link.peer.sample_rate_hz();
        let samples = vec![0.4; (rate / 50) as usize];
        let mut count = 0;
        let mut audio = false;
        let now = now_ns();
        let expires = now + 3_000_000_000;
        for i in 0..12u64 {
            let block = if i == 11 { &[][..] } else { samples.as_slice() };
            let token = queue
                .submit(
                    now_ns(),
                    expires,
                    i * samples.len() as u64,
                    20 * i as u32,
                    i == 0,
                    block,
                )
                .unwrap();
            let mut acknowledged = false;
            for _ in 0..50 {
                if let Some(event) = events.receive(now_ns())
                    && let Kind::Audio(ok) = event.kind
                {
                    assert_eq!((event.token, event.expires, ok), (token, expires, true));
                    assert!(!acknowledged);
                    acknowledged = true;
                    count += 1;
                }
                if let IaxEvent::Audio(n) = link.peer.poll(&mut input, &mut [0; 1024]).unwrap() {
                    audio |= input[..n].iter().any(|x| x.abs() > 0.01);
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
                if acknowledged && now_ns() >= now + (i + 1) * 20_000_000 {
                    break;
                }
            }
            assert!(acknowledged, "{codec} token {token}");
        }
        assert_eq!(count, 12);
        assert!(audio);
        command(&mut control, json!({"op":"withdraw","grant":grant}));
        assert_eq!(receive(&mut control)["state"], "withdrawn");
        link.retired().await;
        finish(worker, true);
    }
}

#[tokio::test]
async fn playout_edits_and_reversal_belong_to_the_exact_live_leg() {
    for fault in [
        "replay",
        "generation",
        "endpoint",
        "tuple",
        "legacy",
        "retired",
    ] {
        let mut target = Remote::open("ulaw");
        let (worker, mut control, grant) = start("ulaw");
        let link = Link::open(
            &mut target,
            &mut control,
            &grant,
            "ulaw",
            (fault != "legacy").then_some("asl-v2"),
        );
        let mut change = json!({"endpoint":link.request["op"]["dial"]["endpoint"],"sequence":1,"id":1,"jitter_ms":[30,60,140]});
        if fault == "replay" {
            for (id, tuple) in [(1, [30, 60, 140]), (2, [20, 40, 100])] {
                change["id"] = json!(id);
                change["jitter_ms"] = json!(tuple);
                command(&mut control, json!({"grant":grant,"op":{"playout":change}}));
                assert_eq!(
                    receive(&mut control),
                    json!({"grant":grant,"playout":change,"state":"applied"})
                );
            }
        }
        match fault {
            "generation" => change["sequence"] = json!(2),
            "endpoint" => change["endpoint"] = json!(Uuid::new_v4()),
            "tuple" => change["jitter_ms"] = json!([40, 10, 80]),
            "retired" => {
                link.task.abort();
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
            _ => {}
        }
        command(&mut control, json!({"grant":grant,"op":{"playout":change}}));
        finish(worker, false);
        if fault != "retired" {
            link.retired().await;
        }
    }
}

#[tokio::test]
async fn dial_only_has_no_listener_registration_or_reusable_call_authority() {
    const ROLE: &[&str] = &["--dial-only"];
    for invalid in [&["--unknown"][..], &["--dial-only", "extra"]] {
        let (worker, _) = launch_with_role(&current_user(), invalid);
        finish(worker, false);
    }
    let reserved = UdpSocket::bind("0.0.0.0:0").unwrap();
    let port = reserved.local_addr().unwrap().port();
    for fault in [
        "power",
        "credentials",
        "legacy",
        "listen",
        "again",
        "supervised",
        "ok",
    ] {
        let (worker, mut control, grant) = negotiate_with_role(ROLE);
        let mut auth = prepare(&grant, port);
        if fault != "power" {
            auth["op"] = json!("prepare_dial");
        }
        if fault != "credentials" {
            auth["account"].as_object_mut().unwrap().remove("registrar");
        }
        auth["account"]["codecs"] = json!(["ulaw"]);
        command(&mut control, auth);
        if matches!(fault, "power" | "credentials") {
            finish(worker, false);
            continue;
        }
        assert_eq!(
            receive(&mut control),
            json!({"state":"prepared","grant":grant})
        );
        command(&mut control, json!({"op":"activate","grant":grant}));
        assert_eq!(
            receive(&mut control),
            json!({"state":"active","grant":grant,"registration":"off"})
        );
        let mut remote = Remote::open("ulaw");
        if fault == "legacy" || fault == "listen" {
            let mut op = request(&grant, remote.address);
            if fault == "listen" {
                op["op"] = json!({"listen":{"endpoint":Uuid::new_v4(),"sequence":1,"expires":now_ns()+3_000_000_000u64,"jitter_ms":[20,40,100],"events":"asl-v2"}});
            }
            command(&mut control, op);
            finish(worker, false);
            continue;
        }
        let mut link = Link::attach_profile(
            &mut remote,
            &mut control,
            &grant,
            "ulaw",
            Some("asl-v2"),
            fault == "supervised",
        );
        if fault == "supervised" {
            let deadline = link.request["op"]["dial"]["expires"].as_u64().unwrap();
            while now_ns() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            command(&mut control, json!({"op":"observe","grant":grant}));
            assert_eq!(receive(&mut control)["state"], "active");
            let expiry = now_ns() + 200_000_000;
            let queue = link.scheduled.as_mut().unwrap();
            let token = queue
                .submit(now_ns(), expiry, 0, 0, true, &[0.25; 160])
                .unwrap();
            let events = link.events.as_mut().unwrap();
            loop {
                if let Some(receipt) = events.receive(now_ns()) {
                    assert_eq!(receipt.kind, rptadv_gateway_pcm::Kind::Audio(true));
                    assert_eq!((receipt.token, receipt.expires), (token, expiry));
                    break;
                }
                assert!(now_ns() < expiry);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(control);
        } else if fault == "again" {
            let mut call = link.request.clone();
            call["op"]["dial"]["sequence"] = json!(2);
            command(&mut control, call);
        } else {
            command(&mut control, json!({"op":"observe","grant":grant}));
            assert_eq!(receive(&mut control)["state"], "active");
            command(&mut control, json!({"op":"withdraw","grant":grant}));
            assert_eq!(receive(&mut control)["state"], "withdrawn");
        }
        link.retired().await;
        finish(worker, fault == "ok");
    }
}

fn supervised_radio_dial(address: SocketAddr) -> (Child, UnixStream, Value, Uuid, u64) {
    let reserved = UdpSocket::bind("127.0.0.1:0").unwrap();
    let (worker, mut station, grant) = negotiate_with_role(&["--dial-only"]);
    let mut auth = prepare(&grant, reserved.local_addr().unwrap().port());
    auth["op"] = json!("prepare_dial");
    auth["account"].as_object_mut().unwrap().remove("registrar");
    auth["account"]["codecs"] = json!(["ulaw"]);
    command(&mut station, auth);
    assert_eq!(
        receive(&mut station),
        json!({"state":"prepared","grant":grant})
    );
    command(&mut station, json!({"op":"activate","grant":grant}));
    assert_eq!(
        receive(&mut station),
        json!({"state":"active","grant":grant,"registration":"off"})
    );

    let mut dial = request(&grant, address);
    let endpoint: Uuid = serde_json::from_value(dial["op"]["dial"]["endpoint"].clone()).unwrap();
    let op = &mut dial["op"]["dial"];
    op["events"] = json!("asl-v2");
    op["text"] = json!("asl-radio-ingress-v1");
    op["lease"] = json!("supervised");
    let expires = now_ns() + 600_000_000;
    op["expires"] = json!(expires);
    command(&mut station, dial);
    (worker, station, grant, endpoint, expires)
}

#[test]
fn supervised_radio_refuses_an_answer_after_setup_expiry() {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let (worker, mut station, grant, endpoint, expires) =
        supervised_radio_dial(socket.local_addr().unwrap());

    // The worker ACKs ACCEPT in time, then ACKs the valid ANSWER after expiry.
    // No descriptor is offered. The parent must remain usable for withdrawal.
    let peer = RadioRemote::accept(socket);
    assert!(now_ns() < expires);
    std::thread::sleep(Duration::from_nanos(expires.saturating_sub(now_ns())));
    assert!(now_ns() >= expires);
    peer.full(1, 0, [4, 4], &[]);
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"endpoint":endpoint,"sequence":1,"state":"refused"})
    );
    command(&mut station, json!({"op":"withdraw","grant":grant}));
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"state":"withdrawn"})
    );
    finish(worker, true);
}

#[test]
fn supervised_dial_refuses_valid_text_after_setup_expiry_and_releases_the_leg() {
    use std::{io::ErrorKind, os::fd::AsFd};

    let mut remote = Remote::open("ulaw");
    let (mut text, remote_text) = UnixStream::pair().unwrap();
    text.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let (worker, mut station, grant, endpoint, expires) = supervised_radio_dial(remote.address);
    let _peer = remote.accept();
    let answered = receive(&mut station);
    let origin = answered["origin_ns"].as_u64().unwrap();
    assert!(origin <= now_ns());
    assert_eq!(
        answered,
        json!({"grant":grant,"state":"answered","sequence":1,"endpoint":endpoint,
            "rate":8000,"codec":"ulaw","origin_ns":origin,"events":"asl-v2",
            "text":"asl-radio-ingress-v1","lease":"supervised"})
    );

    // Keep the real PCM offer pending. Only an attached receipt permits confirm().
    let before_pcm = now_ns();
    let _offer = Grant {
        station: serde_json::from_value(grant["station"].clone()).unwrap(),
        worker: serde_json::from_value(grant["worker"].clone()).unwrap(),
        endpoint,
        generation: 1,
        rate: 8000,
        expires: u64::MAX,
        downlink: 0,
        uplink: 0,
    }
    .offer(&station)
    .unwrap();
    assert!(
        now_ns() < expires,
        "PCM was not offered in the setup window"
    );

    // P and T share the ordered control stream. Require silence until the
    // absolute setup deadline, allowing for early returns from timed reads.
    let timeout = station.read_timeout().unwrap();
    while let Some(left) = NonZeroU64::new(expires.saturating_sub(now_ns())) {
        station
            .set_read_timeout(Some(Duration::from_nanos(left.get())))
            .unwrap();
        let error = station.read(&mut [0]).unwrap_err();
        assert!(matches!(
            error.kind(),
            ErrorKind::WouldBlock | ErrorKind::TimedOut
        ));
    }
    station.set_read_timeout(timeout).unwrap();
    assert!(now_ns() >= expires);
    rptadv_gateway_pcm::offer_descriptor(&station, b'T', remote_text.as_fd()).unwrap();
    drop(remote_text);
    assert!(
        now_ns() - before_pcm < 1_000_000_000,
        "text missed the separate one-second descriptor exchange window"
    );
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"endpoint":endpoint,"sequence":1,"state":"refused"})
    );
    assert_eq!(text.read(&mut [0]).unwrap(), 0);
    command(&mut station, json!({"op":"withdraw","grant":grant}));
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"state":"withdrawn"})
    );
    finish(worker, true);
}

fn attach_text(
    station: &mut UnixStream,
    grant: &Value,
    endpoint: &Value,
    expires: u64,
    profile: &str,
) -> (
    UnixStream,
    rptadv_gateway_pcm::Worker,
    rptadv_gateway_pcm::Audio,
) {
    let mut response = receive(station);
    assert_eq!(response["state"], "answered");
    assert_eq!(response["text"], profile);
    assert_eq!(response["events"], "asl-v2");
    assert_eq!(response["grant"], *grant);
    assert_eq!(response["endpoint"], *endpoint);
    assert_eq!(response["sequence"], 1);
    assert_eq!(response["rate"], 8000);
    assert_eq!(response["codec"], "ulaw");
    let offer = Grant {
        station: serde_json::from_value(grant["station"].clone()).unwrap(),
        worker: serde_json::from_value(grant["worker"].clone()).unwrap(),
        endpoint: serde_json::from_value(endpoint.clone()).unwrap(),
        generation: 1,
        rate: 8000,
        expires,
        downlink: 0,
        uplink: 0,
    }
    .offer(&*station)
    .unwrap();
    use std::os::fd::AsFd;
    let (text, remote_text) = UnixStream::pair().unwrap();
    text.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    rptadv_gateway_pcm::offer_descriptor(&*station, b'T', remote_text.as_fd()).unwrap();
    drop(remote_text);
    response["state"] = json!("attached");
    assert_eq!(receive(station), response);
    let (pump, audio) = offer.confirm().unwrap();
    (text, pump, audio)
}

fn text_request(
    station: &mut UnixStream,
    grant: &Value,
    endpoint: &Value,
    send: Option<Value>,
    take: bool,
) -> Value {
    let mut body = json!({"endpoint":endpoint,"sequence":1,"receive":take});
    if let Some(send) = send {
        body["send"] = send;
    }
    command(station, json!({"grant":grant,"op":{"text":body}}));
    let receipt = receive(station);
    assert_eq!(receipt["grant"], *grant);
    assert_eq!(receipt["endpoint"], *endpoint);
    assert_eq!(receipt["sequence"], 1);
    assert_eq!(receipt["state"], "text");
    receipt
}

#[test]
fn scheduled_peer_allstar_text_is_bidirectional_exact_and_opt_in() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let (worker, mut station, grant) = start("ulaw");
    let mut remote = Remote::open("ulaw");
    let mut dial = request(&grant, remote.address);
    dial["op"]["dial"]["events"] = json!("asl-v2");
    dial["op"]["dial"]["text"] = json!("asl-v1");
    let endpoint = dial["op"]["dial"]["endpoint"].clone();
    let expires = dial["op"]["dial"]["expires"].as_u64().unwrap();
    command(&mut station, dial);
    let mut peer = remote.accept();
    let (mut text, _pump, _audio) = attach_text(&mut station, &grant, &endpoint, expires, "asl-v1");
    let request = |station: &mut UnixStream, send: Option<Value>, take: bool| {
        let reply = text_request(station, &grant, &endpoint, send, take);
        assert!(reply.get("radio_ingress").is_none());
        reply
    };
    let until = now_ns() + 3_000_000_000;
    let initial = b"!NEWKEY1!";
    let outbound = |token, offset, length, payload: &[u8]| {
        json!({"token":token,"expires":until,"offset":offset,"length":length,
               "bytes_b64":STANDARD.encode(payload)})
    };
    let mut acknowledgment = request(
        &mut text,
        Some(outbound(1, 0, initial.len(), initial)),
        false,
    )["sent"]
        .clone();
    let mut native = vec![0; 65507];
    let mut audio = [0.; 8192];
    let await_sent = |peer: &mut IaxPeer,
                      station: &mut UnixStream,
                      acknowledgment: &mut Value,
                      native: &mut [u8],
                      audio: &mut [f32],
                      token,
                      expected: &[u8]| {
        let mut observed = false;
        while !observed || acknowledgment.is_null() {
            assert!(now_ns() < until, "text not accepted by native owner");
            if let IaxEvent::Text(count) = peer.poll(audio, native).unwrap() {
                assert!(!observed, "one authorization cannot replay");
                assert_eq!(&native[..count], expected);
                observed = true;
            }
            let reply = request(station, None, false);
            assert!(reply.get("received").is_none());
            if let Some(receipt) = reply.get("sent") {
                *acknowledgment = receipt.clone();
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(*acknowledgment, json!({"token":token,"accepted":true}));
    };
    await_sent(
        &mut peer,
        &mut text,
        &mut acknowledgment,
        &mut native,
        &mut audio,
        1,
        initial,
    );

    let payload = [b"D 716701 716799 ".as_slice(), &vec![b'x'; 5024]].concat();
    let one = request(
        &mut text,
        Some(outbound(2, 0, payload.len(), &payload[..4096])),
        false,
    );
    assert!(
        one.get("sent").is_none(),
        "partial text must not reach native send"
    );
    assert!(!matches!(
        peer.poll(&mut audio, &mut native).unwrap(),
        IaxEvent::Text(_)
    ));
    let mut acknowledgment = request(
        &mut text,
        Some(outbound(2, 4096, payload.len(), &payload[4096..])),
        false,
    )["sent"]
        .clone();
    await_sent(
        &mut peer,
        &mut text,
        &mut acknowledgment,
        &mut native,
        &mut audio,
        2,
        &payload,
    );

    peer.send_text(&payload).unwrap();
    let inbound_until = now_ns() + 2_000_000_000;
    let mut received = Vec::new();
    let mut token = None;
    while received.len() < payload.len() {
        assert!(now_ns() < inbound_until, "native text not relayed");
        let paused = request(&mut text, None, false);
        assert!(paused.get("received").is_none());
        if let Some(fragment) = request(&mut text, None, true).get("received") {
            assert_eq!(fragment["offset"], received.len());
            assert_eq!(fragment["length"], payload.len());
            let current = fragment["token"].as_u64().unwrap();
            assert_eq!(*token.get_or_insert(current), current);
            received.extend(
                STANDARD
                    .decode(fragment["bytes_b64"].as_str().unwrap())
                    .unwrap(),
            );
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(received, payload);
    command(&mut station, json!({"grant":grant,"op":"withdraw"}));
    assert_eq!(receive(&mut station)["state"], "withdrawn");
    finish(worker, true);
}

// A minimal loopback counterpart for the released client's interop_peer fixture.
// The ordinary peer binding receives radio controls but has no KEY sender.
struct RadioRemote {
    socket: UdpSocket,
    worker_call: u16,
}

impl RadioRemote {
    const CALL: u16 = 5678;

    fn answer(socket: UdpSocket) -> Self {
        let peer = Self::accept(socket);
        peer.full(1, 0, [4, 4], &[]); // ANSWER
        peer
    }

    fn accept(socket: UdpSocket) -> Self {
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut bytes = [0; 1500];
        let (n, address) = socket.recv_from(&mut bytes).unwrap();
        assert!(address.ip().is_loopback());
        assert!(n >= 12 && bytes[0] & 0x80 != 0);
        assert_eq!(&bytes[10..12], &[6, 1]); // IAX NEW
        let worker_call = u16::from_be_bytes([bytes[0], bytes[1]]) & 0x7fff;
        assert_ne!(worker_call, 0);
        socket.connect(address).unwrap();
        let peer = Self {
            socket,
            worker_call,
        };
        peer.full(0, 0, [6, 7], &[9, 4, 0, 0, 0, 4]); // ACCEPT, FORMAT = ulaw
        peer
    }

    fn full(&self, sequence: u8, timestamp: u32, kind: [u8; 2], payload: &[u8]) {
        let mut frame = (0x8000 | Self::CALL).to_be_bytes().to_vec();
        frame.extend_from_slice(&self.worker_call.to_be_bytes());
        frame.extend_from_slice(&timestamp.to_be_bytes());
        frame.extend_from_slice(&[sequence, 1]);
        frame.extend_from_slice(&kind);
        frame.extend_from_slice(payload);
        assert_eq!(self.socket.send(&frame).unwrap(), frame.len());

        let mut ack = [0; 1500];
        assert!(self.socket.recv(&mut ack).unwrap() >= 12);
        assert_eq!(&ack[9..12], &[sequence + 1, 6, 4]);
    }

    fn voice(&self, timestamp: u16, value: u8) {
        let mut mini = [value; 164];
        mini[..2].copy_from_slice(&Self::CALL.to_be_bytes());
        mini[2..4].copy_from_slice(&timestamp.to_be_bytes());
        assert_eq!(self.socket.send(&mini).unwrap(), mini.len());
    }
}

#[tokio::test]
async fn scheduled_radio_ingress_matches_rendered_voice_and_clears_on_explicit_unkey() {
    use rptadv_gateway_pcm::Kind;

    async fn wait_for<T>(until: u64, mut read: impl FnMut(u64) -> Option<T>) -> T {
        loop {
            let now = now_ns();
            assert!(now < until, "missing radio event or PCM");
            if let Some(value) = read(now) {
                return value;
            }
            tokio::task::yield_now().await;
        }
    }

    let (worker, mut station, grant) = start("ulaw");
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut dial = request(&grant, socket.local_addr().unwrap());
    let profile = "asl-radio-ingress-v1";
    dial["op"]["dial"]["events"] = json!("asl-v2");
    dial["op"]["dial"]["text"] = json!(profile);
    let endpoint = dial["op"]["dial"]["endpoint"].clone();
    let expires = dial["op"]["dial"]["expires"].as_u64().unwrap();
    command(&mut station, dial);
    let remote = RadioRemote::answer(socket);
    let (mut text, mut pump, mut audio) =
        attach_text(&mut station, &grant, &endpoint, expires, profile);
    let mut events = pump.events().unwrap();
    let _scheduled = pump.scheduled_sender().unwrap();
    let task = tokio::spawn(pump.run());
    let mut snapshot = || {
        let reply = text_request(&mut text, &grant, &endpoint, None, false);
        reply
            .get("radio_ingress")
            .expect("negotiated ingress")
            .clone()
    };

    let until = expires.min(now_ns() + 3_000_000_000);
    remote.full(2, 980, [4, 12], &[]); // RADIO_KEY
    let key = wait_for(until, |now| events.receive(now)).await;
    assert_eq!(key.kind, Kind::Key(true));
    assert!(key.expires <= expires);
    let state = snapshot();
    assert_eq!(state["explicit_unkey_serial"], 0);
    assert_eq!(state["key_unkey_serial"], 0);
    assert_eq!(state.get("voice"), Some(&Value::Null));
    assert_eq!(state.get("tagged_through"), Some(&Value::Null));

    // Only one original is outstanding. Match its sign, source coordinate
    // and exact end cursor before sending the next, opposite-polarity Mini.
    let mut cursor = 0;
    let mut last_origin = 0;
    let mut last_voice = Value::Null;
    for (timestamp, value, sign) in [(1000, 0x80, 1.0), (1020, 0x00, -1.0)] {
        remote.voice(timestamp, value);
        let block = wait_for(until, |now| audio.receive(now)).await;
        assert_eq!(block.position, cursor);
        assert_eq!(block.samples().len(), 160);
        assert!(block.samples().iter().all(|sample| sample * sign > 0.01));
        assert!(block.expires <= expires);
        let origin = block.original_rx_ns().expect("timed worker PCM");
        assert!(origin > last_origin && origin < block.expires);
        last_origin = origin;
        cursor += block.samples().len() as u64;
        let state = snapshot();
        assert_eq!(state["key_unkey_serial"], 0);
        assert_eq!(state["explicit_unkey_serial"], 0);
        assert_eq!(state["tagged_through"], cursor);
        let voice = &state["voice"];
        assert_eq!(voice["position"], (1_u64 << 32) + u64::from(timestamp));
        assert_eq!(voice["unkey_serial"], 0);
        let born = voice["born_ns"].as_u64().unwrap();
        assert!(born > last_voice["born_ns"].as_u64().unwrap_or(0) && born <= now_ns());
        last_voice = voice.clone();
    }

    remote.full(3, 1040, [4, 13], &[]); // RADIO_UNKEY
    let unkey = wait_for(until, |now| events.receive(now)).await;
    assert_eq!(unkey.kind, Kind::Key(false));
    assert!(unkey.token > key.token && unkey.expires <= expires);
    let state = snapshot();
    assert_eq!(state["explicit_unkey_serial"], 1);
    assert_eq!(state.get("key_unkey_serial"), Some(&Value::Null));
    assert_eq!(state.get("tagged_through"), Some(&Value::Null));
    assert_eq!(state["voice"], last_voice);

    command(&mut station, json!({"grant":grant,"op":"withdraw"}));
    assert_eq!(receive(&mut station)["state"], "withdrawn");
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(!audio.active(now_ns()));
    finish(worker, true);
}

#[test]
fn text_offer_wrong_type_refuses_leg_without_corrupting_parent_framing() {
    use std::os::{fd::AsFd, unix::net::UnixDatagram};

    let (worker, mut station, grant) = start("ulaw");
    let mut remote = Remote::open("ulaw");
    let mut dial = request(&grant, remote.address);
    dial["op"]["dial"]["events"] = json!("asl-v2");
    dial["op"]["dial"]["text"] = json!("asl-v1");
    let endpoint = dial["op"]["dial"]["endpoint"].clone();
    let expires = dial["op"]["dial"]["expires"].as_u64().unwrap();
    command(&mut station, dial);
    let _peer = remote.accept();
    assert_eq!(receive(&mut station)["state"], "answered");
    let _offer = Grant {
        station: serde_json::from_value(grant["station"].clone()).unwrap(),
        worker: serde_json::from_value(grant["worker"].clone()).unwrap(),
        endpoint: serde_json::from_value(endpoint.clone()).unwrap(),
        generation: 1,
        rate: 8000,
        expires,
        downlink: 0,
        uplink: 0,
    }
    .offer(&station)
    .unwrap();
    let (datagram, _other) = UnixDatagram::pair().unwrap();
    rptadv_gateway_pcm::offer_descriptor(&station, b'T', datagram.as_fd()).unwrap();
    assert_eq!(
        receive(&mut station),
        json!({"grant":grant,"endpoint":endpoint,"sequence":1,"state":"refused"})
    );
    command(&mut station, json!({"grant":grant,"op":"withdraw"}));
    assert_eq!(receive(&mut station)["state"], "withdrawn");
    finish(worker, true);
}
