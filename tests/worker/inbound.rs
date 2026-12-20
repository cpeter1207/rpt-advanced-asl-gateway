//! The station must authorize each exact NEW before accepting a peer.
use super::*;

fn listen(control: &mut UnixStream, grant: &Value, sequence: u64) -> (Value, u64) {
    let expires = now_ns() + 10_000_000_000;
    let endpoint = Uuid::new_v4();
    command(
        control,
        json!({"grant":grant,"op":{"listen":{
            "endpoint":endpoint,"sequence":sequence,"expires":expires,"jitter_ms":[20,40,100]
        }}}),
    );
    let receipt =
        json!({"grant":grant,"endpoint":endpoint,"sequence":sequence,"state":"listening"});
    assert_eq!(receive(control), receipt);
    (receipt, expires)
}

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

fn originate(port: u16, heard: Arc<AtomicBool>) -> std::thread::JoinHandle<bool> {
    std::thread::spawn(move || {
        let path = std::env::var("RPT_ADVANCED_LIBDIR").unwrap();
        let network = unsafe { Network::load(Path::new(&path)) }.unwrap();
        let client = network.client().clone();
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        let Ok(mut peer) =
            client.dial_with_codecs(address, "716799", "716701", &["ulaw".into()], 2400)
        else {
            return false;
        };
        let mut input = [0.; 8192];
        for tick in 0..100 {
            let mut packet = peer.prepare_block(&[0.35; 160], tick * 20).unwrap();
            assert!(packet.send(&mut peer).unwrap());
            std::thread::sleep(Duration::from_millis(20));
            if let IaxEvent::Audio(n) = peer.poll(&mut input, &mut [0; 1024]).unwrap()
                && input[..n].iter().any(|s| s.abs() > 0.01)
                && heard.load(Ordering::Acquire)
            {
                return true;
            }
        }
        panic!("no station audio after authorization");
    })
}

#[tokio::test]
async fn a_live_station_decision_precedes_the_exact_incoming_attachment() {
    let (worker, mut station, grant, port) = start_account("ulaw", None, 0);
    let (mut idle, _) = listen(&mut station, &grant, 1);
    idle["state"] = json!("refused");
    assert_eq!(receive(&mut station), idle);
    for (sequence, decision) in [(2, "deny"), (3, "allow")] {
        let (mut receipt, expires) = listen(&mut station, &grant, sequence);
        let confirmed = Arc::new(AtomicBool::new(false));
        let call = originate(port, confirmed.clone());
        let mut challenge = receipt.clone();
        challenge["state"] = json!("authorize");
        challenge["remote"] = json!("716799");
        challenge["source"] = json!("127.0.0.1");
        assert_eq!(receive(&mut station), challenge);
        challenge["state"] = json!(decision);
        command(&mut station, challenge);
        if decision == "deny" {
            receipt["state"] = json!("refused");
            assert_eq!(receive(&mut station), receipt);
            assert!(!call.join().unwrap());
            continue;
        }
        receipt["state"] = json!("answered");
        receipt["codec"] = json!("ulaw");
        receipt["rate"] = json!(8000);
        assert_eq!(receive(&mut station), receipt);
        let attachment = Grant {
            station: serde_json::from_value(grant["station"].clone()).unwrap(),
            worker: serde_json::from_value(grant["worker"].clone()).unwrap(),
            endpoint: serde_json::from_value(receipt["endpoint"].clone()).unwrap(),
            generation: sequence,
            rate: 8000,
            expires,
            downlink: 0,
            uplink: 0,
        };
        let offer = attachment.offer(&station).unwrap();
        receipt["state"] = json!("attached");
        assert_eq!(receive(&mut station), receipt);
        let (owner, mut audio) = offer.confirm().unwrap();
        let task = tokio::spawn(owner.run());
        // The worker must refuse a second admission immediately, without
        // waiting on a station callback or disturbing this peer's audio.
        let busy = Uuid::new_v4();
        command(
            &mut station,
            json!({"grant":grant,"op":{"listen":{
                "endpoint":busy,"sequence":4,"expires":expires,"jitter_ms":[20,40,100]
            }}}),
        );
        assert_eq!(
            receive(&mut station),
            json!({"grant":grant,"endpoint":busy,"sequence":4,"state":"refused"})
        );
        let mut heard = false;
        for tick in 0..100 {
            let now = now_ns();
            audio.publish(now, tick * 160, now + 180_000_000, &[0.35; 160]);
            tokio::time::sleep(Duration::from_millis(20)).await;
            if let Some(block) = audio.receive(now_ns()) {
                heard |= block.samples().iter().any(|v| v.abs() > 0.01);
                confirmed.store(heard, Ordering::Release);
            }
            if call.is_finished() {
                break;
            }
        }
        assert!(heard);
        assert!(call.join().unwrap());
        command(&mut station, json!({"grant":grant,"op":"withdraw"}));
        assert_eq!(receive(&mut station)["state"], "withdrawn");
        assert!(
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
    }
    finish(worker, true);
}

#[test]
fn stale_identity_or_unresponsive_station_refuses_the_incoming_call() {
    for fault in ["stale", "paused"] {
        let (worker, mut station, grant, port) = start_account("ulaw", None, 0);
        listen(&mut station, &grant, 1);
        let confirmed = Arc::new(AtomicBool::new(false));
        let call = originate(port, confirmed.clone());
        let mut challenge = receive(&mut station);
        assert_eq!(challenge["state"], "authorize");
        if fault == "stale" {
            challenge["state"] = json!("allow");
            challenge["source"] = json!("127.0.0.2");
            command(&mut station, challenge);
        }
        assert!(!matches!(station.read(&mut [0; 1]), Ok(1)));
        finish(worker, false);
        assert!(!call.join().unwrap());
    }
}

#[test]
fn an_incoming_offer_never_supplies_a_dial_target() {
    let (worker, mut station, grant) = start("ulaw");
    let mut invalid = request(&grant, "127.0.0.1:4569".parse().unwrap());
    let dial = invalid["op"]["dial"].take();
    invalid["op"] = json!({"listen":dial});
    command(&mut station, invalid);
    finish(worker, false);
}

fn shared(grant: &Value, sequence: u64, endpoint: Uuid) -> Value {
    let mut request = json!({"grant":grant, "op":{"listen":{"endpoint":endpoint,"sequence":sequence,
    "expires":now_ns()+4_000_000_000u64,"jitter_ms":[20,40,100],
    "events":"asl-v2","lease":"shared"}}});
    if grant.get("listener_id").is_some() {
        request["op"]["listen"]
            .as_object_mut()
            .unwrap()
            .remove("jitter_ms");
        request["op"]["listen"]["ticket"] = json!(43);
    }
    request
}

#[test]
fn shared_admission_cannot_mix_grant_kinds() {
    for mode in ["legacy", "dial", "downgrade", "upgrade"] {
        let (worker, mut control, grant) = start("ulaw");
        let mut ask = shared(&grant, 1, Uuid::new_v4());
        match mode {
            "legacy" => ask["op"]["listen"]["events"] = json!("asl-v1"),
            "dial" => {
                let mut offer = request(&grant, "127.0.0.1:4569".parse().unwrap());
                offer["op"]["dial"]["lease"] = json!("shared");
                offer["op"]["dial"]["events"] = json!("asl-v2");
                ask = offer;
            }
            _ => {
                let mut previous = ask.clone();
                if mode == "upgrade" {
                    previous["op"]["listen"]
                        .as_object_mut()
                        .unwrap()
                        .remove("lease");
                } else {
                    ask["op"]["listen"].as_object_mut().unwrap().remove("lease");
                }
                command(&mut control, previous);
                assert_eq!(receive(&mut control)["state"], "listening");
                assert_eq!(receive(&mut control)["state"], "refused");
                ask["op"]["listen"]["sequence"] = json!(2);
            }
        }
        command(&mut control, ask);
        finish(worker, false);
    }
}

struct Live {
    endpoint: Uuid,
    sequence: u64,
    tx: rptadv_gateway_pcm::ScheduledSender,
    signals: rptadv_gateway_pcm::Events,
    _audio: rptadv_gateway_pcm::Audio,
    _remote: std::sync::mpsc::Sender<()>,
    client: std::thread::JoinHandle<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Live {
    async fn completion(&mut self) {
        let expires = now_ns() + 190_000_000;
        let token = self
            .tx
            .submit(now_ns(), expires, 0, 0, true, &[0.25; 160])
            .unwrap();
        loop {
            if let Some(event) = self.signals.receive(now_ns()) {
                assert_eq!(
                    (event.kind, event.token, event.expires),
                    (rptadv_gateway_pcm::Kind::Audio(true), token, expires)
                );
                break;
            }
            assert!(now_ns() < expires, "other admission stalled the first leg");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

#[tokio::test]
async fn shared_admission_keeps_calls_independent_during_authorization() {
    calls(false, "asl-v1").await;
}

#[tokio::test]
async fn group_challenge_binds_one_of_two_accounts_on_a_shared_port() {
    calls(true, "asl-v1").await;
}

#[tokio::test]
async fn grouped_radio_keeps_first_call_live_without_attributing_egress_to_ingress() {
    calls(true, "asl-radio-ingress-v1").await;
}

async fn calls(grouped: bool, profile: &str) {
    let (worker, mut control, grant, port) = if grouped {
        use crate::group::*;
        let (worker, mut control, grant) = open();
        let port = UdpSocket::bind("0.0.0.0:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let rows = json!({(Uuid::from_u128(1).to_string()):row(716701,port),(Uuid::from_u128(2).to_string()):row(716702,port)});
        step(&mut control, &grant, apply(43, 0, rows), "applied");
        step(&mut control, &grant, phase("publish", 43), "published");
        step(&mut control, &grant, phase("finish", 43), "finished");
        (worker, control, grant, port)
    } else {
        start_account("ulaw", None, 0)
    };
    let mut live: Vec<Live> = Vec::new();
    let mut first_text: Option<UnixStream> = None;
    for sequence in 1..=2 {
        let endpoint = Uuid::new_v4();
        let mut listen = shared(&grant, sequence, endpoint);
        if sequence == 1 {
            listen["op"]["listen"]["text"] = json!(profile);
        }
        command(&mut control, listen);
        let mut receipt = json!({"grant":grant,"endpoint":endpoint,"sequence":sequence,"state":"listening","lease":"shared"});
        if grouped {
            receipt["ticket"] = json!(43);
        }
        assert_eq!(receive(&mut control), receipt);
        if grouped {
            receipt["port_id"] = json!(Uuid::from_u128(sequence.into()));
        }
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let remote = (716700 + sequence).to_string();
        let origin = remote.clone();
        let client = std::thread::spawn(move || {
            let directory = std::env::var("RPT_ADVANCED_LIBDIR").unwrap();
            let network = unsafe { Network::load(Path::new(&directory)) }.unwrap();
            let _peer = network
                .client()
                .clone()
                .dial_with_codecs(
                    SocketAddr::from(([127, 0, 0, 1], port)),
                    &origin,
                    if grouped && sequence == 2 {
                        "716702"
                    } else {
                        "716701"
                    },
                    &["ulaw".into()],
                    2400,
                )
                .unwrap();
            assert!(rx.recv_timeout(Duration::from_secs(5)).is_err());
        });
        let mut challenge = receipt.clone();
        challenge["state"] = json!("authorize");
        challenge["remote"] = json!(remote);
        challenge["source"] = json!("127.0.0.1");
        assert_eq!(receive(&mut control), challenge);
        if let Some(first) = live.first_mut() {
            first.completion().await;
            let text = first_text.as_mut().unwrap();
            let receipt_deadline = now_ns() + 190_000_000;
            let mut op = json!({"endpoint":first.endpoint,"sequence":first.sequence,"send":{"token":1,"expires":now_ns()+1_000_000_000,"offset":0,"length":9,"bytes_b64":"IU5FV0tFWTEh"}});
            loop {
                assert!(now_ns() < receipt_deadline, "other admission stalled text");
                command(text, json!({"grant":grant,"op":{"text":op}}));
                let receipt = receive(text);
                assert_eq!(receipt["state"], "text");
                if let Some(sent) = receipt.get("sent") {
                    assert_eq!(*sent, json!({"token":1,"accepted":true}));
                    // Only the first leg sent PCM. Neither peer has sent any voice in.
                    if profile == "asl-radio-ingress-v1" {
                        assert_eq!(
                            receipt["radio_ingress"],
                            json!({
                                "explicit_unkey_serial":0,"key_unkey_serial":null,
                                "voice":null,"tagged_through":null
                            })
                        );
                    } else {
                        assert!(receipt.get("radio_ingress").is_none());
                    }
                    break;
                }
                op.as_object_mut().unwrap().remove("send");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        challenge["state"] = json!("allow");
        command(&mut control, challenge);
        let answer = receive(&mut control);
        receipt["state"] = json!("answered");
        receipt["codec"] = json!("ulaw");
        receipt["rate"] = json!(8000);
        receipt["events"] = json!("asl-v2");
        receipt["origin_ns"] = json!(answer["origin_ns"].as_u64().unwrap());
        if sequence == 1 {
            receipt["text"] = json!(profile);
        }
        assert_eq!(answer, receipt);
        let attachment = Grant {
            station: serde_json::from_value(grant["station"].clone()).unwrap(),
            worker: serde_json::from_value(grant["worker"].clone()).unwrap(),
            endpoint,
            generation: sequence,
            rate: 8000,
            expires: u64::MAX,
            downlink: 0,
            uplink: 0,
        };
        let offer = attachment.offer(&control).unwrap();
        if sequence == 1 {
            use std::os::fd::AsFd;
            let (text, remote) = UnixStream::pair().unwrap();
            text.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            rptadv_gateway_pcm::offer_descriptor(&control, b'T', remote.as_fd()).unwrap();
            first_text = Some(text);
        }
        receipt["state"] = json!("attached");
        assert_eq!(receive(&mut control), receipt);
        let (mut owner, audio) = offer.confirm().unwrap();
        live.push(Live {
            endpoint,
            sequence,
            tx: owner.scheduled_sender().unwrap(),
            signals: owner.events().unwrap(),
            _audio: audio,
            _remote: tx,
            client,
            task: tokio::spawn(owner.run()),
        });
    }
    live[1].completion().await;
    command(&mut control, shared(&grant, 3, live[0].endpoint));
    assert_eq!(receive(&mut control)["state"], "refused");
    for peer in &live {
        let edit = json!({"endpoint":peer.endpoint,"sequence":peer.sequence,"id":1,"jitter_ms":[30,60,140]});
        command(&mut control, json!({"grant":grant,"op":{"playout":edit}}));
        assert_eq!(
            receive(&mut control),
            json!({"grant":grant,"state":"applied","playout":edit})
        );
    }
    let finished = live.remove(0);
    finished.task.abort();
    let _ = finished.task.await;
    drop(finished._remote);
    finished.client.join().unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    for before_reap in [true, false] {
        if !before_reap {
            command(&mut control, shared(&grant, 4, live[0].endpoint));
            assert_eq!(receive(&mut control)["state"], "refused");
        }
        let edit = json!({"endpoint":finished.endpoint,"sequence":finished.sequence,"id":2,"jitter_ms":[20,40,100]});
        command(&mut control, json!({"grant":grant,"op":{"playout":edit}}));
        assert_eq!(
            receive(&mut control),
            json!({"grant":grant,"state":"refused","playout":edit})
        );
    }
    let edit = json!({"endpoint":live[0].endpoint,"sequence":live[0].sequence,"id":2,"jitter_ms":[20,40,100]});
    command(&mut control, json!({"grant":grant,"op":{"playout":edit}}));
    assert_eq!(
        receive(&mut control),
        json!({"grant":grant,"state":"applied","playout":edit})
    );
    command(&mut control, json!({"grant":grant,"op":"withdraw"}));
    assert_eq!(receive(&mut control)["state"], "withdrawn");
    for peer in live {
        drop(peer._remote);
        peer.client.join().unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), peer.task)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
    }
    finish(worker, true);
}
