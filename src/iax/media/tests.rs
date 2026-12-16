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
