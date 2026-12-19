//! Independent simulated station using Linux sequenced packet sockets.
use super::*;
use rustix::{
    net::{SocketFlags, socketpair},
    process::{geteuid, getpid},
};

#[test]
fn renewal_keeps_the_endpoint_and_every_original_deadline() {
    let (a, b) = std::os::unix::net::UnixStream::pair().unwrap();
    let grant = grant();
    let offer = grant.offer(&a).unwrap();
    let (mut peer, mut remote) = Worker::accept_offer(&b, grant.clone()).unwrap();
    let (mut station, mut local) = offer.confirm().unwrap();
    assert!(station.renewal(&mut remote).is_err());
    let station_lease = station.renewal(&mut local).unwrap();
    assert!(station.renewal(&mut local).is_err());
    let peer_lease = peer.renewal(&mut remote).unwrap();
    let mut tx = station.scheduled_sender().unwrap();
    let mut rx = peer.scheduled_receiver().unwrap();
    let mut client = station.events().unwrap();
    let mut server = peer.events().unwrap();
    let now = now_ns();
    let old = grant.expires;
    let event = Event {
        kind: Kind::Digit(b'7'),
        token: 1,
        expires: old,
    };
    assert!(client.send(now, event));
    assert!(remote.publish(now, 21, old, &[0.25]));
    assert_eq!(tx.submit(now, old, 11, 100, false, &[0.75]).unwrap(), 1);
    let next = Grant {
        expires: old + 100_000_000,
        ..grant.clone()
    };
    for invalid in [
        Grant {
            station: Uuid::nil(),
            ..next.clone()
        },
        Grant {
            worker: Uuid::nil(),
            ..next.clone()
        },
        Grant {
            endpoint: Uuid::nil(),
            ..next.clone()
        },
        Grant {
            generation: 5,
            ..next.clone()
        },
        Grant {
            rate: 16000,
            ..next.clone()
        },
        Grant {
            uplink: 22,
            ..next.clone()
        },
        Grant {
            downlink: 22,
            ..next.clone()
        },
        Grant {
            expires: old - 1,
            ..next.clone()
        },
        Grant {
            expires: now + 600_000_000_001,
            ..next.clone()
        },
    ] {
        assert!(station_lease.renew(now, &invalid).is_err());
        assert_eq!(station_lease.expires(), old);
    }
    assert!(peer_lease.renew(old, &next).is_err());
    station_lease.renew(now, &next).unwrap();
    assert_eq!(peer_lease.expires(), old);
    assert!(!remote.publish(now, 22, next.expires, &[0.5]));
    peer_lease.renew(now, &next).unwrap();
    assert!(peer_lease.renew(now, &next).is_err());
    assert_eq!(peer_lease.expires(), next.expires);
    station.turn(now).unwrap();
    peer.turn(now).unwrap();
    station.turn(now).unwrap();
    assert!(local.receive(old).is_none());
    assert!(server.receive(old).is_none());
    assert!(rx.receive(old).is_none());
    let event = Event {
        token: 2,
        expires: next.expires,
        ..event
    };
    assert!(client.send(old, event));
    assert!(remote.publish(old, 22, next.expires, &[0.5]));
    assert_eq!(
        tx.submit(old, next.expires, 12, 101, true, &[0.125])
            .unwrap(),
        2
    );
    station.turn(old).unwrap();
    peer.turn(old).unwrap();
    station.turn(old).unwrap();
    assert_eq!(local.receive(old).unwrap().samples(), &[0.5]);
    assert_eq!(rx.receive(old).unwrap().samples(), &[0.125]);
    assert_eq!(server.receive(old), Some(event));
    let later = Grant {
        expires: next.expires + 1,
        ..next
    };
    station_lease.renew(old, &later).unwrap();
    peer_lease.renew(old, &later).unwrap();
    drop(peer);
    drop(local);
    let revoked = Grant {
        expires: later.expires + 1,
        ..later
    };
    for lease in [station_lease, peer_lease] {
        assert_eq!(lease.expires(), 0);
        assert!(lease.renew(old, &revoked).is_err());
    }
    assert!(!remote.active(now));
}

fn pair() -> (OwnedFd, OwnedFd) {
    socketpair(
        AddressFamily::UNIX,
        SocketType::SEQPACKET,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .unwrap()
}

fn grant() -> Grant {
    Grant {
        station: Uuid::from_bytes([1; 16]),
        worker: Uuid::from_bytes([2; 16]),
        endpoint: Uuid::from_bytes([3; 16]),
        generation: 4,
        downlink: 11,
        uplink: 21,
        rate: 8000,
        expires: now_ns() + 5_000_000_000,
    }
}

fn hello(g: &Grant) -> Vec<u8> {
    let mut bytes = b"PCM1\x01\0\0\0".to_vec();
    bytes.extend_from_slice(g.station.as_bytes());
    bytes.extend_from_slice(g.worker.as_bytes());
    bytes.extend_from_slice(g.endpoint.as_bytes());
    bytes.extend_from_slice(&g.generation.to_be_bytes());
    bytes.extend_from_slice(&g.downlink.to_be_bytes());
    bytes.extend_from_slice(&g.expires.to_be_bytes());
    bytes.extend_from_slice(&g.uplink.to_be_bytes());
    bytes.extend_from_slice(&g.rate.to_be_bytes());
    bytes
}

fn data(g: &Grant, position: u64, pcm: &[f32]) -> Vec<u8> {
    let mut packet = hello(g);
    packet.truncate(80);
    packet[4] = 3;
    packet[6..8].copy_from_slice(&(pcm.len() as u16).to_be_bytes());
    packet[64..72].copy_from_slice(&position.to_be_bytes());
    for sample in pcm {
        packet.extend_from_slice(&sample.to_be_bytes());
    }
    packet
}

fn put(fd: &OwnedFd, bytes: &[u8]) {
    assert_eq!(send(fd, bytes, SendFlags::DONTWAIT).unwrap(), bytes.len());
}

fn take(fd: &OwnedFd) -> Vec<u8> {
    let mut packet = vec![0; 4096];
    let (n, _) = recv(fd, &mut packet[..], RecvFlags::DONTWAIT).unwrap();
    packet.truncate(n);
    packet
}

fn start(g: Grant) -> (OwnedFd, Worker, Audio) {
    let (station, gateway) = pair();
    let mut packet = hello(&g);
    put(&station, &packet);
    let (worker, audio) = Worker::attach(
        gateway,
        geteuid().as_raw(),
        getpid().as_raw_nonzero().get(),
        g,
    )
    .unwrap();
    packet[4] = 2;
    assert_eq!(take(&station), packet);
    (station, worker, audio)
}

#[test]
fn negotiated_signals_share_the_attachment_but_never_advance_pcm() {
    let grant = grant();
    let now = now_ns();
    let (station, mut worker, mut audio) = start(grant.clone());
    let mut packet = hello(&grant);
    packet.truncate(80);
    packet[4..8].copy_from_slice(&[5, 1, 0, b'2']);
    put(&station, &packet);
    worker.turn(now).unwrap();
    let mut events = worker.events().unwrap();
    assert!(worker.events().is_err());
    assert!(events.receive(now).is_none());
    assert!(audio.receive(now).is_none());
    for (offset, value) in [
        (0, b'X'),
        (4, 6),
        (5, 0),
        (5, 3),
        (5, 8),
        (6, 1),
        (7, b'X'),
        (9, 9),
        (26, 9),
        (42, 9),
        (56, 9),
        (72, 255),
    ] {
        let mut bad = packet.clone();
        bad[offset] = value;
        put(&station, &bad);
        worker.turn(now).unwrap();
        assert!(events.receive(now).is_none());
    }
    put(&station, &packet);
    put(&station, &packet);
    worker.turn(now).unwrap();
    let event = Event {
        kind: Kind::Digit(b'2'),
        token: grant.downlink,
        expires: grant.expires,
    };
    assert_eq!(events.receive(now), Some(event));
    assert!(events.receive(now).is_none());
    put(&station, &data(&grant, grant.downlink, &[0.5]));
    worker.turn(now).unwrap();
    assert_eq!(audio.receive(now).unwrap().samples(), &[0.5]);
    assert!(events.send(
        now,
        Event {
            kind: Kind::Audio(true),
            ..event
        }
    ));
    worker.turn(now).unwrap();
    packet[4..8].copy_from_slice(&[6, 0, 0, 1]);
    assert_eq!(take(&station), packet);
    drop(worker);
    assert!(!events.send(now, event));
}

#[test]
fn event_queues_keep_each_direction_bounded_and_drop_stale_credit() {
    let g = grant();
    let now = now_ns();
    let (local, remote) = std::os::unix::net::UnixStream::pair().unwrap();
    let offer = g.offer(local).unwrap();
    let (mut gateway, _a) = Worker::accept_offer(remote, g.clone()).unwrap();
    let (mut station, _b) = offer.confirm().unwrap();
    let mut e = station.events().unwrap();
    let mut f = gateway.events().unwrap();
    for kind in [Kind::Key(false), Kind::DigitReceipt(true)] {
        assert!(!e.send(
            now,
            Event {
                kind,
                token: 0,
                expires: g.expires
            }
        ));
    }
    let base = Event {
        kind: Kind::Digit(b'9'),
        token: 0,
        expires: g.expires,
    };
    assert!(!e.send(
        now,
        Event {
            expires: now,
            ..base
        }
    ));
    assert!(!e.send(
        now,
        Event {
            expires: g.expires + 1,
            ..base
        }
    ));
    assert!(!e.send(
        now,
        Event {
            kind: Kind::Digit(b'X'),
            ..base
        }
    ));
    assert!(!e.send(
        now,
        Event {
            kind: Kind::Audio(false),
            ..base
        }
    ));
    for i in 0..SLOTS {
        assert!(e.send(
            now,
            Event {
                token: i as u64,
                ..base
            }
        ));
    }
    assert!(!e.send(now, base));
    station.turn(now).unwrap();
    gateway.turn(now).unwrap();
    assert_eq!(f.receive(now), Some(base));
    assert_eq!(f.receive(g.expires), None);
    for (token, kind) in [
        Kind::Audio(false),
        Kind::Audio(true),
        Kind::DigitReceipt(false),
        Kind::DigitReceipt(true),
        Kind::Key(true),
        Kind::Key(false),
        Kind::Digit(b'A'),
    ]
    .into_iter()
    .enumerate()
    {
        let ev = Event {
            token: token as u64,
            kind,
            ..base
        };
        assert!(f.send(now, ev));
        gateway.turn(now).unwrap();
        station.turn(now).unwrap();
        assert_eq!(e.receive(now), Some(ev));
    }
    assert!(e.send(
        now,
        Event {
            token: 8,
            expires: now + 1,
            ..base
        }
    ));
    station.turn(now + 2).unwrap();
    gateway.turn(now + 2).unwrap();
    assert!(f.receive(now + 2).is_none());
}

#[test]
fn event_expiry_backpressure_and_socket_loss_never_replay_an_effect() {
    let g = grant();
    let now = now_ns();
    let (peer, mut worker, _audio) = start(g.clone());
    let mut events = worker.events().unwrap();
    let mut bytes = hello(&g);
    bytes.truncate(80);
    bytes[4..8].copy_from_slice(&[5, 1, 0, b'#']);
    bytes[72..].copy_from_slice(&now.to_be_bytes());
    put(&peer, &bytes);
    worker.turn(now).unwrap();
    bytes[72..].copy_from_slice(&g.expires.to_be_bytes());
    put(&peer, &bytes);
    worker.turn(now).unwrap();
    assert!(events.receive(now).is_none());
    while send(&worker.socket, &bytes, SendFlags::DONTWAIT).is_ok() {}
    let event = Event {
        kind: Kind::Key(false),
        token: 1,
        expires: g.expires,
    };
    assert!(events.send(now, event));
    worker.turn(now).unwrap();
    rustix::net::shutdown(&worker.socket, rustix::net::Shutdown::Write).unwrap();
    worker.turn(now).unwrap();
    assert!(events.send(now, Event { token: 2, ..event }));
    assert!(worker.turn(now).is_err());
    drop(worker);
    assert!(events.receive(now).is_none());
}

#[test]
fn only_a_matching_grant_carries_fresh_contiguous_mono_pcm() {
    let g = grant();
    let (station, mut worker, mut audio) = start(g.clone());
    let good = data(&g, 11, &[0.25, -0.5]);
    for field in [0, 4, 5, 7, 8, 24, 40, 63, 71] {
        let mut stale = good.clone();
        stale[field] ^= 1;
        put(&station, &stale);
        worker.turn(now_ns()).unwrap();
        assert!(audio.receive(now_ns()).is_none());
    }
    put(&station, &good);
    assert!(audio.publish(now_ns(), 21, g.expires, &[0.125]));
    worker.turn(now_ns()).unwrap();
    let block = audio.receive(now_ns()).unwrap();
    assert_eq!(
        (block.position, block.expires, block.samples()),
        (11, g.expires, &[0.25, -0.5][..])
    );
    let mut expected = data(&g, 21, &[0.125]);
    expected[4] = 4;
    assert_eq!(take(&station), expected);
    put(&station, &good);
    worker.turn(now_ns()).unwrap();
    assert!(audio.receive(now_ns()).is_none());
}

#[test]
fn control_peer_type_and_complete_attach_must_match_before_acknowledgment() {
    let uid = geteuid().as_raw();
    let pid = getpid().as_raw_nonzero().get();
    let (_, stream) = std::os::unix::net::UnixStream::pair().unwrap();
    assert!(Worker::attach(stream.into(), uid, pid, grant()).is_err());
    let g = grant();
    let (_silent, fd) = pair();
    assert_eq!(
        Worker::attach(fd, uid, pid, g.clone())
            .err()
            .unwrap()
            .kind(),
        ErrorKind::WouldBlock
    );
    let (station, fd) = pair();
    put(&station, &hello(&g));
    rustix::net::shutdown(&fd, rustix::net::Shutdown::Write).unwrap();
    assert_eq!(
        Worker::attach(fd, uid, pid, g.clone())
            .err()
            .unwrap()
            .kind(),
        ErrorKind::BrokenPipe
    );
    for (user, process, decision) in [
        (uid ^ 1, pid, g.clone()),
        (uid, pid ^ 1, g.clone()),
        (
            uid,
            pid,
            Grant {
                station: Uuid::nil(),
                ..g.clone()
            },
        ),
        (
            uid,
            pid,
            Grant {
                worker: Uuid::nil(),
                ..g.clone()
            },
        ),
        (
            uid,
            pid,
            Grant {
                endpoint: Uuid::nil(),
                ..g.clone()
            },
        ),
        (
            uid,
            pid,
            Grant {
                generation: 0,
                ..g.clone()
            },
        ),
        (
            uid,
            pid,
            Grant {
                rate: 0,
                ..g.clone()
            },
        ),
        (
            uid,
            pid,
            Grant {
                expires: now_ns(),
                ..g.clone()
            },
        ),
    ] {
        let (s, fd) = pair();
        put(&s, &hello(&decision));
        assert_eq!(
            Worker::attach(fd, user, process, decision)
                .err()
                .unwrap()
                .kind(),
            ErrorKind::PermissionDenied
        );
    }
    let mut extra = hello(&g);
    extra.push(0);
    for bytes in [
        extra,
        hello(&Grant {
            uplink: 22,
            ..g.clone()
        }),
        vec![0],
    ] {
        let (s, fd) = pair();
        put(&s, &bytes);
        assert_eq!(
            Worker::attach(fd, uid, pid, g.clone())
                .err()
                .unwrap()
                .kind(),
            ErrorKind::InvalidData
        );
    }
}

#[test]
fn original_receive_timestamp_stays_with_a_signed_worker_pcm_frame() {
    let (station_ctl, worker_ctl) = std::os::unix::net::UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&station_ctl).unwrap();
    let (worker, _worker_audio) = Worker::accept_offer(&worker_ctl, g.clone()).unwrap();
    let (mut station, mut audio) = offer.confirm().unwrap();
    let now = now_ns();
    let original = now - 40_000_000;
    let make = |received, position, samples: &[f32]| {
        let mut packet = data(&g, position, samples);
        packet[4] = 4;
        packet[5] = 2;
        packet.splice(HEADER..HEADER, u64::to_be_bytes(received));
        packet
    };

    // Invalid metadata must not consume the expected coordinate.
    for invalid in [0, now + 1] {
        put(&worker.socket, &make(invalid, g.uplink, &[0.125]));
        station.turn(now).unwrap();
        assert!(audio.receive(now).is_none());
    }
    // At the frame cutoff the original time is no longer earlier than expiry.
    let mut at_cutoff = make(now, g.uplink, &[0.125]);
    at_cutoff[72..80].copy_from_slice(&now.to_be_bytes());
    put(&worker.socket, &at_cutoff);
    station.turn(now).unwrap();
    assert!(audio.receive(now).is_none());

    // The existing station-to-worker path accepts ordinary PCM only.
    let (old_station, mut old_worker, mut old_audio) = start(g.clone());
    let mut wrong_direction = data(&g, g.downlink, &[0.125]);
    wrong_direction[5] = ORIGINAL_RX;
    wrong_direction.splice(HEADER..HEADER, original.to_be_bytes());
    put(&old_station, &wrong_direction);
    old_worker.turn(now).unwrap();
    assert!(old_audio.receive(now).is_none());
    put(&old_station, &data(&g, g.downlink, &[0.375]));
    old_worker.turn(now).unwrap();
    let ordinary = old_audio.receive(now).unwrap();
    assert_eq!(
        (
            ordinary.position,
            ordinary.samples(),
            ordinary.original_rx_ns()
        ),
        (g.downlink, &[0.375][..], None)
    );

    // A maximum-span timed frame fits and remains PCM, not a control record.
    put(&worker.socket, &make(original, g.uplink, &[0.25; FRAMES]));
    station.turn(now).unwrap();
    let block = audio
        .receive(now)
        .expect("signed timed PCM must be admitted");
    assert_eq!(block.position, g.uplink);
    assert_eq!(block.expires, g.expires);
    assert_eq!(block.original_rx_ns(), Some(original));
    assert_eq!(block.samples(), &[0.25; FRAMES]);

    let mut legacy = data(&g, g.uplink + FRAMES as u64, &[0.5]);
    legacy[4] = 4;
    put(&worker.socket, &legacy);
    station.turn(now).unwrap();
    let block = audio.receive(now).unwrap();
    assert_eq!(block.samples(), &[0.5]);
    assert_eq!(block.original_rx_ns(), None);
}

#[test]
fn original_receive_timestamp_survives_real_worker_publish_and_split() {
    let (station_ctl, worker_ctl) = std::os::unix::net::UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&station_ctl).unwrap();
    let (mut worker, mut worker_audio) = Worker::accept_offer(&worker_ctl, g.clone()).unwrap();
    let (mut station, mut audio) = offer.confirm().unwrap();
    let now = now_ns();
    let original = now - 40_000_000;
    assert!(!audio.publish_received(now, g.downlink, g.expires, original, &[0.5]));
    assert!(!worker_audio.publish_received(now, g.uplink, g.expires, now + 1, &[0.5]));
    assert!(!worker_audio.publish_received(now, g.uplink, g.expires, 0, &[0.5]));
    assert!(!worker_audio.publish_received(now, g.uplink, now, now, &[0.5]));
    assert!(worker_audio.publish_received(now, g.uplink, g.expires, original, &[0.25; FRAMES]));
    assert!(worker_audio.publish_received(
        now + 10_000_000,
        g.uplink + FRAMES as u64,
        g.expires,
        original,
        &[0.5],
    ));
    worker.turn(now + 10_000_000).unwrap();
    station.turn(now + 10_000_000).unwrap();
    for (position, sample) in [(g.uplink, 0.25), (g.uplink + FRAMES as u64, 0.5)] {
        let block = audio.receive(now + 10_000_000).unwrap();
        assert_eq!(block.position, position);
        assert_eq!(block.original_rx_ns(), Some(original));
        assert_eq!(block.expires, g.expires);
        assert!(block.samples().iter().all(|item| *item == sample));
    }
}

#[test]
fn invalid_frames_never_advance_the_clock_or_extend_their_deadlines() {
    let g = grant();
    let t = now_ns();
    let (s, mut worker, mut audio) = start(g.clone());
    let mut extra = data(&g, 11, &[0.; FRAMES]);
    extra.push(0);
    for packet in [
        extra,
        data(&g, 11, &[]),
        data(&g, 11, &[0.; FRAMES + 1]),
        data(&g, 11, &[f32::NAN]),
        data(&g, u64::MAX, &[0.]),
        data(&g, 20, &[0.]),
        data(
            &Grant {
                expires: g.expires + 1,
                ..g.clone()
            },
            11,
            &[0.],
        ),
    ] {
        put(&s, &packet);
        worker.turn(t).unwrap();
        assert!(audio.receive(t).is_none());
    }
    for (position, deadline, pcm) in [
        (u64::MAX, g.expires, &[1.][..]),
        (20, g.expires, &[1.]),
        (21, t, &[1.]),
        (21, g.expires + 1, &[1.]),
        (21, g.expires, &[]),
        (21, g.expires, &[0.; FRAMES + 1]),
        (21, g.expires, &[f32::INFINITY]),
    ] {
        assert!(!audio.publish(t, position, deadline, pcm));
    }
    // A stale but otherwise valid span expires on the original timeline.
    put(
        &s,
        &data(
            &Grant {
                expires: t,
                ..g.clone()
            },
            11,
            &[1.],
        ),
    );
    put(
        &s,
        &data(
            &Grant {
                expires: t + 1,
                ..g.clone()
            },
            12,
            &[1.],
        ),
    );
    assert!(audio.publish(t, 21, t + 1, &[1.]));
    worker.turn(t).unwrap();
    assert_eq!(audio.incoming.slots(), 1);
    assert_eq!(&take(&s)[72..80], &(t + 1).to_be_bytes());
    assert!(audio.receive(t + 1).is_none());
    put(&s, &data(&g, 13, &[0.25]));
    assert!(audio.publish(t, 22, t + 1, &[1.]));
    assert!(audio.publish(t, 23, g.expires, &[1.]));
    worker.turn(t + 1).unwrap();
    assert_eq!(audio.receive(t + 1).unwrap().position, 13);
    let gap = take(&s);
    assert_eq!(gap[5], 1);
    assert_eq!(&gap[64..72], &23u64.to_be_bytes());
    for position in [14, 15] {
        put(
            &s,
            &data(
                &Grant {
                    expires: t + 2,
                    ..g.clone()
                },
                position,
                &[1.],
            ),
        );
    }
    worker.turn(t + 1).unwrap();
    assert!(audio.receive(t + 2).is_none());
}

#[test]
fn full_rings_and_a_stalled_station_drop_newest_only_for_that_endpoint() {
    let t = now_ns();
    let g = grant();
    let (s, mut worker, mut audio) = start(g.clone());
    for n in 0..3 {
        put(&s, &data(&g, 11 + n, &[n as f32]));
        assert_eq!(audio.publish(t, 21 + n, g.expires, &[1.]), n < 2);
    }
    worker.turn(t).unwrap();
    worker.turn(t).unwrap();
    for n in 0..2 {
        let block = audio.receive(t).unwrap();
        assert_eq!(block.samples(), &[n as f32]);
        assert_eq!(&take(&s)[64..72], &(21u64 + n).to_be_bytes());
    }
    assert!(audio.receive(t).is_none());
    let mut skipped = data(&g, 40, &[0.5]);
    skipped[5] = 1;
    put(&s, &skipped);
    assert!(audio.publish(t, 24, g.expires, &[1.]));
    worker.turn(t).unwrap();
    assert_eq!(audio.receive(t).unwrap().position, 40);
    assert_eq!(take(&s)[5], 1);

    // Fill the real kernel send queue without allowing the station to drain it.
    let mut position = 25;
    for _ in 0..32 {
        assert!(audio.publish(t, position, g.expires, &[0.75; FRAMES]));
        worker.turn(t).unwrap();
        position += FRAMES as u64;
    }
    assert!(worker.grant.uplink < position);
    let (other, mut second, mut local) = start(Grant {
        endpoint: Uuid::from_bytes([9; 16]),
        ..g.clone()
    });
    assert!(local.publish(t, 21, g.expires, &[0.25]));
    second.turn(t).unwrap();
    assert_eq!(&take(&other)[80..], &0.25f32.to_be_bytes());
    let mut bytes = [0; PACKET];
    while recv(&s, &mut bytes[..], RecvFlags::DONTWAIT).is_ok() {}
    assert!(audio.publish(t, position, g.expires, &[1.]));
    worker.turn(t).unwrap();
    assert_eq!(take(&s)[5], 1);
}

#[tokio::test]
async fn disconnect_expiry_or_cancellation_retire_both_sides_and_discard_pending_work() {
    let g = grant();
    let t = now_ns();
    let (s, mut worker, mut audio) = start(g.clone());
    put(&s, &data(&g, 11, &[0.2]));
    worker.turn(t).unwrap();
    assert!(audio.publish(t, 21, g.expires, &[1.]));
    drop(s);
    assert_eq!(
        worker.run().await.unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
    assert!(!audio.active(t));
    assert!(audio.receive(t).is_none());
    assert!(!audio.publish(t, 22, g.expires, &[1.]));

    let (s, mut worker, mut audio) = start(g.clone());
    assert!(audio.publish(t, 21, g.expires, &[1.]));
    worker.turn(t).unwrap();
    drop(s);
    assert_eq!(
        worker.run().await.unwrap_err().kind(),
        ErrorKind::ConnectionReset
    );
    assert!(!audio.active(t));
    let (_s, mut worker, mut audio) = start(g.clone());
    assert!(audio.publish(t, 21, g.expires, &[1.]));
    rustix::net::shutdown(&worker.socket, rustix::net::Shutdown::Write).unwrap();
    assert_eq!(worker.turn(t).unwrap_err().kind(), ErrorKind::BrokenPipe);
    let (_s, mut worker, audio) = start(g.clone());
    assert!(!audio.active(g.expires));
    assert_eq!(
        worker.turn(g.expires).unwrap_err().kind(),
        ErrorKind::NotConnected
    );
    drop(audio);
    assert_eq!(worker.turn(t).unwrap_err().kind(), ErrorKind::NotConnected);
    let (_s, worker, audio) = start(g);
    let owner = tokio::spawn(worker.run());
    tokio::task::yield_now().await;
    owner.abort();
    assert!(owner.await.unwrap_err().is_cancelled());
    assert!(!audio.active(t));
}

async fn next_record(socket: &OwnedFd) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut buf = [0; PACKET];
        loop {
            match recv(socket, &mut buf[..], RecvFlags::DONTWAIT) {
                Err(Errno::AGAIN) => tokio::time::sleep(Duration::from_millis(1)).await,
                other => return buf[..other.unwrap().0].to_vec(),
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn process_restart_requires_a_fresh_attachment_and_rejects_old_incarnation_samples() {
    use std::{
        os::fd::AsFd,
        process::{Command, Stdio},
    };
    // The child inherits one already-authorized, connected endpoint from the
    // simulated station. The fixture takes its trusted decision outside PCM.
    if let Ok(id) = std::env::var("RPTADV_TEST_WORKER") {
        let g = Grant {
            worker: id.parse().unwrap(),
            expires: std::env::var("RPTADV_TEST_EXPIRY")
                .unwrap()
                .parse()
                .unwrap(),
            ..grant()
        };
        let descriptor = std::io::stdin().as_fd().try_clone_to_owned().unwrap();
        let pid = std::env::var("RPTADV_TEST_STATION_PID")
            .unwrap()
            .parse()
            .unwrap();
        let (worker, mut audio) =
            Worker::attach(descriptor, geteuid().as_raw(), pid, g.clone()).unwrap();
        let owner = tokio::spawn(worker.run());
        while audio.active(now_ns()) {
            if let Some(block) = audio.receive(now_ns()) {
                assert!(audio.publish(now_ns(), g.uplink, block.expires, block.samples()));
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            owner.await.unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        return;
    }
    let original = grant();
    for epoch in [2, 7] {
        let g = Grant {
            worker: Uuid::from_bytes([epoch; 16]),
            ..original.clone()
        };
        let (s, gateway) = pair();
        let mut request = hello(&g);
        put(&s, &request);
        let mut child=Command::new(std::env::current_exe().unwrap())
            .args(["--exact","tests::process_restart_requires_a_fresh_attachment_and_rejects_old_incarnation_samples"])
            .env("RPTADV_TEST_STATION_PID",std::process::id().to_string())
            .env("RPTADV_TEST_WORKER",g.worker.to_string())
            .env("RPTADV_TEST_EXPIRY",g.expires.to_string())
            .stdin(Stdio::from(gateway)).spawn().unwrap();
        request[4] = 2;
        assert_eq!(next_record(&s).await, request);
        if epoch == 7 {
            put(&s, &data(&original, 11, &[-1.]));
        }
        put(&s, &data(&g, 11, &[0.25, -0.125]));
        let mut expected = data(&g, 21, &[0.25, -0.125]);
        expected[4] = 4;
        assert_eq!(next_record(&s).await, expected);
        if epoch == 2 {
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            assert!(next_record(&s).await.is_empty());
        } else {
            drop(s);
            assert!(child.wait().unwrap().success());
        }
    }
}

#[test]
fn a_single_descriptor_on_the_authenticated_stream_preserves_both_pcm_directions() {
    let (a, b) = std::os::unix::net::UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&a).unwrap();
    let (mut peer, mut audio) = Worker::accept_offer(&b, g.clone()).unwrap();
    let (mut station, mut local) = offer.confirm().unwrap();
    assert!(local.publish(now_ns(), g.downlink, g.expires, &[0.1]));
    assert!(audio.publish(now_ns(), g.uplink, g.expires, &[0.2]));
    station.turn(now_ns()).unwrap();
    peer.turn(now_ns()).unwrap();
    station.turn(now_ns()).unwrap();
    assert_eq!(local.receive(now_ns()).unwrap().samples(), &[0.2]);
    assert_eq!(audio.receive(now_ns()).unwrap().samples(), &[0.1]);
    drop(peer);
    assert!(station.turn(now_ns()).is_err());
}

#[test]
fn missing_descriptors_and_mismatched_attach_never_activate_the_station() {
    use std::io::Write;
    let (mut a, b) = std::os::unix::net::UnixStream::pair().unwrap();
    a.write_all(b"p").unwrap();
    let mut g = grant();
    assert!(Worker::accept_offer(&b, g.clone()).is_err());
    let offer = g.offer(&a).unwrap();
    g.generation += 1;
    assert!(Worker::accept_offer(&b, g).is_err());
    assert!(offer.confirm().is_err());
}

#[test]
fn a_missing_extra_or_truncated_rights_payload_cannot_publish_audio() {
    use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, sendmsg};
    use std::{
        io::{IoSlice, Write},
        mem::MaybeUninit,
        os::fd::AsFd,
    };
    let (mut local, remote) = std::os::unix::net::UnixStream::pair().unwrap();
    local.write_all(b"P").unwrap();
    assert!(Worker::accept_offer(&remote, grant()).is_err());
    let (one, two) = pair();
    for count in [2, 16] {
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(16))];
        let mut cmsg = SendAncillaryBuffer::new(&mut space);
        let mut fds = [one.as_fd(); 16];
        fds[1] = two.as_fd();
        assert!(cmsg.push(SendAncillaryMessage::ScmRights(&fds[..count])));
        sendmsg(
            &local,
            &[IoSlice::new(b"P")],
            &mut cmsg,
            SendFlags::DONTWAIT,
        )
        .unwrap();
        assert!(Worker::accept_offer(&remote, grant()).is_err());
    }
}

#[test]
fn only_the_requested_right_is_accepted_on_the_stream() {
    use std::io::Write;
    let (mut local, remote) = std::os::unix::net::UnixStream::pair().unwrap();
    assert_eq!(
        Worker::accept_offer(&remote, grant()).err().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    rustix::net::sockopt::set_socket_passcred(&remote, true).unwrap();
    local.write_all(b"P").unwrap();
    assert!(Worker::accept_offer(&remote, grant()).is_err());
    drop(remote);
    assert!(grant().offer(&local).is_err());
}

#[test]
fn scheduled_source_pressure_never_advances_position_or_consumes_an_end_twice() {
    let (a, b) = std::os::unix::net::UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&a).unwrap();
    let (mut peer, mut opposite) = Worker::accept_offer(&b, g.clone()).unwrap();
    let (mut station, mut local) = offer.confirm().unwrap();
    let mut tx = station.scheduled_sender().unwrap();
    let mut rx = peer.scheduled_receiver().unwrap();
    assert!(station.scheduled_sender().is_err());
    assert!(peer.scheduled_receiver().is_err());
    let now = now_ns();
    let dead = g.expires;
    for (position, expires, samples) in [
        (10, dead, &[0.1][..]),
        (11, now, &[0.1]),
        (11, dead + 1, &[0.1]),
        (11, dead, &[f32::INFINITY]),
        (11, dead, &[0.2; FRAMES + 1]),
        (u64::MAX, dead, &[0.1]),
    ] {
        assert!(
            tx.submit(now, expires, position, 22, false, samples)
                .is_err()
        );
    }
    assert_eq!(tx.submit(now, dead, 11, 22, true, &[0.35; 3]).unwrap(), 1);
    assert_eq!(tx.submit(now, dead, 14, 22, false, &[0.2; 2]).unwrap(), 2);
    assert_eq!(
        tx.submit(now, dead, 16, 23, false, &[]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    station.turn(now).unwrap();
    peer.turn(now).unwrap();
    assert_eq!(tx.submit(now, dead, 16, 23, false, &[]).unwrap(), 3);
    station.turn(now).unwrap();
    peer.turn(now).unwrap();
    let first = rx.receive(now).unwrap();
    assert_eq!(
        (
            first.position,
            first.timestamp_ms,
            first.expires,
            first.token
        ),
        (11, 22, dead, 1)
    );
    assert!(first.reset);
    assert_eq!(first.samples(), [0.35; 3]);
    let next = rx.receive(now).unwrap();
    assert_eq!(next.samples(), [0.2; 2]);
    assert!(!next.reset);
    peer.turn(now).unwrap();
    let end = rx.receive(now).unwrap();
    assert_eq!((end.position, end.timestamp_ms, end.token), (16, 23, 3));
    assert!(end.samples().is_empty());
    assert!(rx.receive(now).is_none());
    assert!(opposite.publish(now, g.uplink, dead, &[0.2]));
    peer.turn(now).unwrap();
    station.turn(now).unwrap();
    assert_eq!(local.receive(now).unwrap().samples(), [0.2]);
    // A concurrently spawned process can briefly inherit the descriptor
    // before exec. Signal closure even while another reference exists.
    rustix::net::shutdown(&station.socket, rustix::net::Shutdown::Both).unwrap();
    drop(station);
    assert!(tx.submit(now, dead, 16, 23, true, &[0.1]).is_err());
    assert!(peer.turn(now).is_err());
    drop(peer);
    assert!(rx.receive(now).is_none());
}

#[test]
fn scheduled_wire_must_match_each_grant_and_retire_stale_attempts() {
    let g = grant();
    let now = now_ns();
    let (socket, mut owner, mut audio) = start(g.clone());
    let mut wire = hello(&g);
    wire.truncate(80);
    wire[4..8].copy_from_slice(&[7, 1, 0, 1]);
    wire.extend_from_slice(&1u64.to_be_bytes());
    wire.extend_from_slice(&u32::MAX.to_be_bytes());
    wire.extend_from_slice(&0.375f32.to_be_bytes());
    put(&socket, &wire);
    owner.turn(now).unwrap();
    assert!(audio.receive(now).is_none());
    let mut rx = owner.scheduled_receiver().unwrap();
    put(&socket, &data(&g, g.downlink, &[0.2]));
    owner.turn(now).unwrap();
    assert!(audio.receive(now).is_none());
    assert!(rx.receive(now).is_none());
    for (start, bytes) in [
        (6, (FRAMES as u16 + 1).to_be_bytes().to_vec()),
        (0, vec![b'X']),
        (4, vec![8]),
        (5, vec![2]),
        (24, vec![0]),
        (80, vec![0; 8]),
        (64, (g.downlink - 1).to_be_bytes().to_vec()),
        (64, u64::MAX.to_be_bytes().to_vec()),
        (72, (g.expires + 1).to_be_bytes().to_vec()),
        (92, f32::NAN.to_be_bytes().to_vec()),
    ] {
        let mut malformed = wire.clone();
        malformed[start..start + bytes.len()].copy_from_slice(&bytes);
        put(&socket, &malformed);
        owner.turn(now).unwrap();
        assert!(rx.receive(now).is_none());
    }
    put(&socket, &wire);
    owner.turn(now).unwrap();
    let first = rx.receive(now).unwrap();
    assert_eq!(first.timestamp_ms, u32::MAX);
    assert_eq!(first.into_block().samples(), [0.375]);
    wire[64..72].copy_from_slice(&(g.downlink + 1).to_be_bytes());
    put(&socket, &wire);
    owner.turn(now).unwrap();
    assert!(rx.receive(now).is_none());
    wire[80..88].copy_from_slice(&2u64.to_be_bytes());
    wire[72..80].copy_from_slice(&now.to_be_bytes());
    put(&socket, &wire);
    owner.turn(now).unwrap();
    wire[64..72].copy_from_slice(&(g.downlink + 2).to_be_bytes());
    wire[72..80].copy_from_slice(&g.expires.to_be_bytes());
    put(&socket, &wire);
    owner.turn(now).unwrap();
    assert!(rx.receive(now).is_none());
    wire[80..88].copy_from_slice(&3u64.to_be_bytes());
    put(&socket, &wire);
    owner.turn(now).unwrap();
    assert!(rx.receive(g.expires).is_none());
    drop(rx);
    assert!(owner.turn(now).is_err());
}

#[test]
fn scheduled_kernel_congestion_retains_only_live_work_for_one_submission() {
    let g = grant();
    let now = now_ns();
    let (socket, mut owner, _audio) = start(g.clone());
    let mut tx = owner.scheduled_sender().unwrap();
    let mut count = 0;
    while send(&owner.socket, &[99; 80], SendFlags::DONTWAIT).is_ok() {
        count += 1;
    }
    tx.submit(now, now + 1, g.uplink, 3, false, &[0.5]).unwrap();
    tx.submit(now, g.expires, g.uplink + 1, 4, true, &[0.25])
        .unwrap();
    owner.turn(now).unwrap();
    owner.turn(now + 1).unwrap();
    for _ in 0..count {
        assert_eq!(take(&socket), [99; 80]);
    }
    owner.turn(now + 2).unwrap();
    let bytes = take(&socket);
    assert_eq!(&bytes[4..8], &[8, 1, 0, 1]);
    assert_eq!(&bytes[80..88], &2u64.to_be_bytes());
    assert_eq!(&bytes[92..], &0.25f32.to_be_bytes());
    owner.turn(now + 3).unwrap();
    assert!(matches!(
        recv(&socket, &mut [0; 16][..], RecvFlags::DONTWAIT),
        Err(Errno::AGAIN)
    ));
    tx.submit(now, g.expires, g.uplink + 2, 5, false, &[])
        .unwrap();
    rustix::net::shutdown(&socket, rustix::net::Shutdown::Both).unwrap();
    drop(socket);
    let mut buffer = [0; PACKET + scheduled::EXTRA];
    assert!(owner.flush_scheduled(now, &mut buffer).is_err());
    drop(tx);
    assert!(owner.turn(now).is_err());
}
