//! Exercise provider faults and delayed packets without a real station.
use super::*;
use crate::iax::tests::runtime_test_peer;
use rptadv_gateway_pcm::{Grant, Worker};
use std::{cell::Cell, ffi::c_void};
use tokio::net::UnixStream;
use uuid::Uuid;

thread_local! {
    static RESPONSE:Cell<u32>=const{Cell::new(0)};
}

#[test]
fn partial_and_refused_preparation_cannot_emit_a_fragment() {
    unsafe extern "C" fn invalid(
        _: *mut c_void,
        _: *const f32,
        count: usize,
        _: *mut u8,
        _: usize,
        _: u32,
        out: *mut EncodeResult,
    ) -> i32 {
        let output = unsafe { &mut *out };
        match RESPONSE.get() {
            0 => return -1,
            1 => {}
            _ => {
                output.consumed_frames = count;
                output.packet_frames = count as u32;
            }
        }
        0
    }
    let mut peer = runtime_test_peer();
    assert!(matches!(
        peer.prepare_block(&[0.; 159], 0),
        Err(IaxError::InvalidParameters)
    ));
    peer.api.prepare_audio = Some(invalid);
    for response in 0..3 {
        RESPONSE.set(response);
        assert!(matches!(
            peer.prepare_block(&[0.; 160], 0),
            Err(IaxError::Codec)
        ));
    }
}

fn queues() -> (Worker, Audio, Worker, Audio, u64) {
    let (local, remote) = UnixStream::pair().unwrap();
    let expires = now_ns() + 5_000_000_000;
    let attachment = Grant {
        station: Uuid::new_v4(),
        worker: Uuid::new_v4(),
        endpoint: Uuid::new_v4(),
        generation: 1,
        downlink: 0,
        uplink: 0,
        rate: 8000,
        expires,
    };
    let offer = attachment.offer(&local).unwrap();
    let (rx, reader) = Worker::accept_offer(&remote, attachment).unwrap();
    let (tx, writer) = offer.confirm().unwrap();
    (rx, reader, tx, writer, expires)
}

#[tokio::test]
async fn endpoint_loss_and_remote_hangup_retire_only_live_media() {
    let (rx, audio, _sender, _writer, expires) = queues();
    drop(rx);
    assert_eq!(
        runtime_test_peer()
            .exchange(audio, expires, None, None)
            .await,
        None
    );

    unsafe extern "C" fn gap_then_hangup(
        _: *mut c_void,
        _: *mut f32,
        _: usize,
        _: *mut u8,
        _: usize,
        kind: *mut u32,
        length: *mut usize,
    ) -> i32 {
        let gap = RESPONSE.replace(1) == 0;
        unsafe {
            kind.write(if gap { 7 } else { 3 });
            length.write(if gap { 160 } else { 0 });
        }
        0
    }
    let (_rx, audio, _sender, _writer, expires) = queues();
    let mut peer = runtime_test_peer();
    RESPONSE.set(0);
    peer.api.poll = Some(gap_then_hangup);
    assert_eq!(peer.exchange(audio, expires, None, None).await, None);
}

#[tokio::test]
async fn socket_retries_keep_original_time_and_expire_without_re_encoding() {
    unsafe extern "C" fn blocked(
        _: *mut c_void,
        _: *const u8,
        _: usize,
        _: u32,
        timestamp: u32,
    ) -> i32 {
        RESPONSE.set(if timestamp == 0 {
            RESPONSE.get() + 1
        } else {
            u32::MAX
        });
        1
    }
    let (rx, audio, tx, mut station, expires) = queues();
    let rx = tokio::spawn(rx.run());
    let tx = tokio::spawn(tx.run());
    let mut peer = runtime_test_peer();
    peer.api.send_prepared_audio = Some(blocked);
    RESPONSE.set(0);
    let deadline = now_ns() + 100_000_000;
    assert!(station.publish(now_ns(), 0, deadline, &[0.25; 160]));
    let run = peer.exchange(audio, expires, None, None);
    tokio::pin!(run);
    let observe = async {
        tokio::time::sleep(Duration::from_millis(160)).await;
        let attempts = RESPONSE.get();
        assert!(
            attempts > 1 && attempts < 1000,
            "observed {attempts} retries"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(RESPONSE.get(), attempts);
    };
    tokio::select! {
        _ = observe => {},
        _ = &mut run => panic!("unexpected transport failure"),
    }
    rx.abort();
    tx.abort();
}

#[test]
fn scalar_commands_never_accept_keying_and_preserve_rejections() {
    unsafe extern "C" fn reject(_: *mut c_void, symbol: u8) -> i32 {
        RESPONSE.set(u32::from(symbol));
        -1
    }
    let mut peer = runtime_test_peer();
    RESPONSE.set(0);
    peer.api.send_digit = Some(reject);
    let command = Event {
        kind: Kind::Digit(b'3'),
        token: 8,
        expires: 77,
    };
    assert_eq!(peer.complete_digit(77, command), None);
    assert_eq!(
        peer.complete_digit(
            42,
            Event {
                kind: Kind::Key(true),
                ..command
            }
        ),
        None
    );
    assert_eq!(RESPONSE.get(), 0);
    assert_eq!(
        peer.complete_digit(76, command),
        Some(Event {
            kind: Kind::DigitReceipt(false),
            ..command
        })
    );
    assert_eq!(RESPONSE.get(), u32::from(b'3'));
    assert_eq!(notification(IaxEvent::RadioKey), Some(Kind::Key(true)));
    assert_eq!(notification(IaxEvent::RadioUnkey), Some(Kind::Key(false)));
}

#[tokio::test]
async fn the_receive_notifications_keep_order_without_moving_audio_positions() {
    unsafe extern "C" fn transitions(
        _: *mut c_void,
        _: *mut f32,
        _: usize,
        _: *mut u8,
        _: usize,
        kind: *mut u32,
        length: *mut usize,
    ) -> i32 {
        let tick = RESPONSE.get();
        RESPONSE.set(tick + 1);
        unsafe {
            kind.write(match tick {
                0 => 5,
                1 => 6,
                _ => 0,
            });
            length.write(0);
        }
        0
    }
    let (mut rx, audio, mut tx, mut station, expires) = queues();
    let events = rx.events().unwrap();
    let mut signals = tx.events().unwrap();
    let mut peer = runtime_test_peer();
    peer.api.poll = Some(transitions);
    RESPONSE.set(0);
    let rx = tokio::spawn(rx.run());
    let tx = tokio::spawn(tx.run());
    let verify = async {
        for (token, on) in [(1, true), (2, false)] {
            let signal = loop {
                let now = now_ns();
                assert!(now < expires);
                if let Some(signal) = signals.receive(now) {
                    break signal;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            assert_eq!((signal.token, signal.kind), (token, Kind::Key(on)));
            assert!(signal.expires <= expires);
            assert!(station.receive(now_ns()).is_none());
        }
    };
    tokio::select! {
        _=verify=>{},
        _=peer.exchange(audio,expires,Some(events),None)=>panic!("premature closure"),
    }
    rx.abort();
    tx.abort();
}

#[tokio::test]
async fn radio_ingress_crosses_full_pcm_queue_and_never_follows_a_terminal_turn() {
    use crate::iax::{executor::RadioRaw, text::TextPipe};

    unsafe extern "C" fn ingress(_: *mut c_void, output: *mut RadioRaw) -> i32 {
        let output = unsafe { &mut *output };
        output.explicit_unkey_serial = 1;
        output.voice_position = 200;
        output.voice_age_ns = 20_000_000;
        output.voice_unkey_serial = 0;
        0
    }
    unsafe extern "C" fn terminal(
        _: *mut c_void,
        _: *mut f32,
        _: usize,
        _: *mut u8,
        _: usize,
        kind: *mut u32,
        length: *mut usize,
    ) -> i32 {
        unsafe {
            kind.write(3);
            length.write(0);
        }
        0
    }

    let (mut worker, mut audio, _remote, mut station, expires) = queues();
    let before = now_ns();
    let blocked = (0..1024)
        .any(|index| !audio.publish(before, index * FRAMES as u64, expires, &[0.125; FRAMES]));
    assert!(blocked, "the PCM queue must be full and unserviced");
    let pipe = TextPipe::with_radio_ingress(&mut worker, &mut audio).unwrap();
    let legacy = TextPipe::new(expires);
    let mut peer = runtime_test_peer();
    peer.radio_read = Some(ingress);
    let verify = async {
        let published = loop {
            let now = now_ns();
            assert!(now < expires);
            if let Some(published) = pipe.radio_ingress(now) {
                break published;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        assert_eq!(published.explicit_unkey_serial, 1);
        assert_eq!(published.key_unkey_serial, None);
        let old_voice = published.voice.unwrap();
        assert_eq!((old_voice.position, old_voice.unkey_serial), (200, 0));
        assert!(old_voice.born_ns <= now_ns() - 20_000_000);
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(pipe.radio_ingress(now_ns()), Some(published));
        assert!(legacy.radio_ingress(now_ns()).is_none());
        assert!(station.receive(now_ns()).is_none());
    };
    // Keep Audio alive through worker teardown to isolate which owner revoked the lease.
    let exchange = peer.exchange_with_text(audio, expires, None, None, Some(&pipe));
    tokio::pin!(exchange);
    tokio::select! {
        _ = verify => {},
        _ = &mut exchange => {
            panic!("native observation must not depend on the PCM worker")
        },
    }
    drop(worker);
    assert!(pipe.radio_ingress(now_ns()).is_none());

    let (mut worker, mut audio, _remote, _station, expires) = queues();
    let pipe = TextPipe::with_radio_ingress(&mut worker, &mut audio).unwrap();
    let mut peer = runtime_test_peer();
    peer.api.poll = Some(terminal);
    peer.radio_read = Some(ingress);
    assert_eq!(
        peer.exchange_with_text(audio, expires, None, None, Some(&pipe))
            .await,
        None
    );
    assert!(pipe.radio_ingress(now_ns()).is_none());
}

#[test]
fn timed_mark_requires_same_rendered_packet_epoch_and_binds_exact_cursor() {
    use super::super::text::{RadioIngress, RadioVoice};

    let old = RadioVoice {
        position: 40,
        born_ns: 11,
        unkey_serial: 0,
    };
    let fresh = RadioVoice {
        position: 60,
        born_ns: 22,
        unkey_serial: 1,
    };
    let mut observed = RadioIngress {
        explicit_unkey_serial: 1,
        key_unkey_serial: Some(1),
        tagged_through: None,
        voice: Some(fresh),
    };
    assert_eq!(bind_rendered(&mut observed, None, 160, 80), None);
    let untimed = RadioVoice {
        born_ns: 0,
        ..fresh
    };
    assert_eq!(bind_rendered(&mut observed, Some(untimed), 160, 80), None);
    assert_eq!(bind_rendered(&mut observed, Some(fresh), 160, 0), None);
    assert_eq!(bind_rendered(&mut observed, Some(old), 160, 80), None);
    assert_eq!(observed.tagged_through, None);
    assert_eq!(bind_rendered(&mut observed, Some(fresh), 240, 80), Some(22));
    assert_eq!(observed.tagged_through, Some(320));
    assert_eq!(
        observed.voice,
        Some(fresh),
        "never substitute ingress for rendering"
    );
}

#[tokio::test]
async fn radio_cursor_survives_idle_but_not_unkey_replay_or_endpoint_loss() {
    use super::super::text::{RadioIngress, RadioVoice, TextPipe};

    let (mut worker, mut audio, _remote, _station, expires) = queues();
    let pipe = TextPipe::with_radio_ingress(&mut worker, &mut audio).unwrap();
    let now = now_ns();
    let old = RadioVoice {
        position: 40,
        born_ns: now,
        unkey_serial: 0,
    };
    let mut first = RadioIngress {
        explicit_unkey_serial: 0,
        key_unkey_serial: Some(0),
        tagged_through: None,
        voice: Some(old),
    };
    assert_eq!(bind_rendered(&mut first, Some(old), 0, 80), Some(now));
    assert_eq!(TextPipe::new(expires).observe_radio(now, first), None);
    pipe.observe_radio(now, first).unwrap();
    let mut second = first;
    assert_eq!(bind_rendered(&mut second, Some(old), 80, 80), Some(now));
    pipe.observe_radio(now, second).unwrap();
    let idle = RadioIngress {
        tagged_through: None,
        ..second
    };
    pipe.observe_radio(now, idle).unwrap();
    assert_eq!(pipe.observe_radio(now, first), None);
    assert_eq!(pipe.radio_ingress(now), Some(second));

    let released = RadioIngress {
        explicit_unkey_serial: 1,
        key_unkey_serial: None,
        ..idle
    };
    pipe.observe_radio(now, released).unwrap();
    assert_eq!(pipe.observe_radio(now, second), None);
    assert_eq!(pipe.radio_ingress(now), Some(released));
    let mut rekeyed = RadioIngress {
        key_unkey_serial: Some(1),
        ..released
    };
    assert_eq!(bind_rendered(&mut rekeyed, Some(old), 160, 80), None);
    pipe.observe_radio(now, rekeyed).unwrap();
    assert_eq!(pipe.radio_ingress(now).unwrap().tagged_through, None);
    drop(audio);
    assert_eq!(pipe.radio_ingress(now), None);
    assert_eq!(pipe.observe_radio(now, rekeyed), None);
}

#[tokio::test]
async fn split_render_keeps_one_original_time_for_both_pcm_spans() {
    use crate::iax::{
        executor::{RadioRaw, RenderedRaw},
        text::TextPipe,
    };

    unsafe extern "C" fn poll(
        _: *mut c_void,
        samples: *mut f32,
        capacity: usize,
        _: *mut u8,
        _: usize,
        kind: *mut u32,
        length: *mut usize,
    ) -> i32 {
        let turn = RESPONSE.get();
        let audio = turn < 2;
        if audio {
            if capacity < 80 {
                return -1;
            }
            unsafe { std::slice::from_raw_parts_mut(samples, 80) }.fill(0.25);
            RESPONSE.set(turn + 1);
        }
        unsafe {
            kind.write(if audio { 1 } else { 0 });
            length.write(if audio { 80 } else { 0 });
        }
        0
    }
    unsafe extern "C" fn ingress(_: *mut c_void, output: *mut RadioRaw) -> i32 {
        let output = unsafe { &mut *output };
        output.key_unkey_serial = 0;
        output.voice_position = 40;
        output.voice_age_ns = 0;
        0
    }
    unsafe extern "C" fn rendered(_: *mut c_void, output: *mut RenderedRaw) -> i32 {
        let output = unsafe { &mut *output };
        output.position = 40;
        output.frames = 80;
        // Equal age estimates on two polls would otherwise re-time the second span.
        output.age_ns = 0;
        0
    }

    let (mut worker, mut audio, remote, mut station, expires) = queues();
    let pipe = TextPipe::with_radio_ingress(&mut worker, &mut audio).unwrap();
    let mut peer = runtime_test_peer();
    RESPONSE.set(0);
    peer.api.poll = Some(poll);
    peer.radio_read = Some(ingress);
    peer.radio_rendered_read = Some(rendered);
    let rx = tokio::spawn(worker.run());
    let tx = tokio::spawn(remote.run());
    let verify = async {
        let mut origin = None;
        for position in [0, 80] {
            let block = loop {
                let now = now_ns();
                assert!(now < expires);
                if let Some(block) = station.receive(now) {
                    break block;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            assert_eq!(block.position, position);
            assert_eq!(block.samples(), &[0.25; 80]);
            let stamp = block.original_rx_ns().unwrap();
            assert_eq!(stamp, *origin.get_or_insert(stamp));
        }
        let observed = pipe.radio_ingress(now_ns()).unwrap();
        assert_eq!(observed.tagged_through, Some(160));
    };
    tokio::select! {
        _ = verify => {},
        _ = peer.exchange_with_text(audio, expires, None, None, Some(&pipe)) => {
            panic!("premature closure");
        }
    }
    rx.abort();
    tx.abort();
}

#[test]
fn unavailable_observations_never_authorize_a_rendered_packet() {
    use crate::iax::{
        IaxError,
        executor::{RadioRaw, RenderedRaw},
    };

    unsafe extern "C" fn ingress(_: *mut c_void, raw: *mut RadioRaw) -> i32 {
        let value = unsafe { &mut *raw };
        match RESPONSE.get() {
            1 => return -1,
            2 => value.struct_size -= 1,
            3 => value.abi_version += 1,
            4 => value.voice_unkey_serial = 1,
            5 => value.key_unkey_serial = 1,
            6 => value.voice_position = 40,
            _ => {}
        }
        0
    }
    unsafe extern "C" fn rendered(_: *mut c_void, raw: *mut RenderedRaw) -> i32 {
        let value = unsafe { &mut *raw };
        match RESPONSE.get() {
            1 => return -1,
            2 => value.struct_size -= 1,
            3 => value.abi_version += 1,
            4 => value.frames = 79,
            5 => value.frames = 80,
            6 => {
                value.frames = 80;
                value.position = 40;
            }
            _ => {}
        }
        0
    }

    let mut peer = runtime_test_peer();
    assert!(!peer.supports_radio_ingress());
    peer.radio_read = Some(ingress);
    RESPONSE.set(0);
    assert!(!peer.supports_radio_ingress());
    peer.radio_rendered_read = Some(rendered);
    assert!(peer.supports_radio_ingress());
    for status in 1..=5 {
        RESPONSE.set(status);
        assert_eq!(peer.radio_ingress(), Err(IaxError::Operation));
    }
    for status in 1..=4 {
        RESPONSE.set(status);
        assert_eq!(peer.rendered_radio(Some(80)), Err(IaxError::Operation));
    }
    // A matching frame count without an original position or time is untagged.
    for status in [5, 6] {
        RESPONSE.set(status);
        assert_eq!(peer.rendered_radio(Some(80)), Ok(None));
    }
    assert_eq!(peer.radio_ingress().unwrap().voice, None);
    RESPONSE.set(0);
}

#[tokio::test]
async fn worker_revoked_during_poll_disallows_any_radio_read() {
    use crate::iax::{executor::RadioRaw, text::TextPipe};

    thread_local! {
        static OWNER: std::cell::RefCell<Option<Worker>> = const { std::cell::RefCell::new(None) };
    }
    unsafe extern "C" fn poll(
        _: *mut c_void,
        _: *mut f32,
        _: usize,
        _: *mut u8,
        _: usize,
        kind: *mut u32,
        length: *mut usize,
    ) -> i32 {
        OWNER.with(|slot| drop(slot.take()));
        unsafe {
            kind.write(0);
            length.write(0);
        }
        0
    }
    unsafe extern "C" fn ingress(_: *mut c_void, _: *mut RadioRaw) -> i32 {
        RESPONSE.set(1);
        0
    }
    let (mut worker, mut audio, _remote, _station, expires) = queues();
    let pipe = TextPipe::with_radio_ingress(&mut worker, &mut audio).unwrap();
    assert_eq!(pipe.check_radio_lease(now_ns()), Some(()));
    let mut peer = runtime_test_peer();
    peer.api.poll = Some(poll);
    peer.radio_read = Some(ingress);
    RESPONSE.set(0);
    OWNER.with(|slot| *slot.borrow_mut() = Some(worker));
    assert_eq!(
        peer.exchange_with_text(audio, expires, None, None, Some(&pipe))
            .await,
        None
    );
    assert!(OWNER.with(|slot| slot.take().is_none()));
    assert_eq!(pipe.check_radio_lease(now_ns()), None);
    assert_eq!(RESPONSE.get(), 0);
}
