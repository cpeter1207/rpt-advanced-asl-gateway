use rptadv_gateway_pcm_sdk::{
    Audio, Event, EventKind, HardRelease, MAX_FRAMES, PcmGrant, Pump, Sdk, Span,
};
use std::{
    io::{ErrorKind, Read, Write},
    os::{fd::AsFd, unix::net::UnixStream},
    path::Path,
};

fn sdk() -> Sdk {
    let file = std::env::var_os("RPTADV_GATEWAY_PCM_DSO").unwrap();
    // SAFETY: the runner verifies the exact candidate artifact.
    unsafe { Sdk::load_verified(Path::new(&file)) }.unwrap()
}

fn route(sdk: &Sdk, id: u8, now: u64) -> (PcmGrant, Pump, Audio, Pump, Audio) {
    route_between(sdk, sdk, id, now)
}

fn route_between(
    station: &Sdk,
    worker: &Sdk,
    id: u8,
    now: u64,
) -> (PcmGrant, Pump, Audio, Pump, Audio) {
    let grant = PcmGrant {
        station: [1; 16],
        worker: [2; 16],
        endpoint: [id; 16],
        generation: 3,
        downlink: 0,
        uplink: 0,
        expires: now + 2_000_000_000,
        rate: 48000,
    };
    let (s, w) = UnixStream::pair().unwrap();
    let offer = station.offer(s.as_fd(), &grant).unwrap();
    let (peer, remote) = worker.accept_offer(w.as_fd(), &grant).unwrap();
    let (pump, audio) = offer.confirm().unwrap();
    (grant, pump, audio, peer, remote)
}

#[test]
fn timed_native_slots_keep_pcm_and_original_receive_clock_together() {
    let sdk = sdk();
    sdk.require_timed_pcm().unwrap();
    let now = sdk.now_ns();
    let original = now - 40_000_000;
    let (grant, mut pump, mut audio, mut peer, mut remote) = route(&sdk, 3, now);

    for samples in [&[][..], &[0.0; MAX_FRAMES + 1][..]] {
        assert!(matches!(
            remote.publish_received(now, 0, grant.expires, original, samples),
            Err(error) if error.kind() == ErrorKind::InvalidInput
        ));
    }
    assert!(
        !remote
            .publish_received(now, 0, grant.expires, now + 1, &[0.125])
            .unwrap()
    );
    assert!(
        remote
            .publish_received(now, 0, grant.expires, original, &[0.25; MAX_FRAMES])
            .unwrap()
    );
    assert!(remote.publish(now, MAX_FRAMES as u64, grant.expires, &[0.5]));
    peer.turn(now).unwrap();
    pump.turn(now).unwrap();
    let first = audio.receive_with_origin(now).unwrap().unwrap();
    assert_eq!(first.position(), 0);
    assert_eq!(first.expires(), grant.expires);
    assert_eq!(first.original_rx_ns(), Some(original));
    assert_eq!(first.samples(), &[0.25; MAX_FRAMES]);
    let second = audio.receive_with_origin(now).unwrap().unwrap();
    assert_eq!(second.position(), MAX_FRAMES as u64);
    assert_eq!(second.original_rx_ns(), None);
    assert_eq!(second.samples(), &[0.5]);
    assert!(audio.receive_with_origin(now).unwrap().is_none());

    // The optional descriptor has no effect unless both endpoints select it.
    let sideband = sdk.require_release_sideband().unwrap();
    let (control_s, control_w) = UnixStream::pair().unwrap();
    control_w.set_nonblocking(true).unwrap();
    assert!(
        matches!(sideband.take(control_w.as_fd()), Err(e) if e.kind() == ErrorKind::WouldBlock)
    );
    let (mut local, child) = UnixStream::pair().unwrap();
    sideband.offer(control_s.as_fd(), child.as_fd()).unwrap();
    let mut remote = UnixStream::from(sideband.take(control_w.as_fd()).unwrap());
    remote
        .set_read_timeout(Some(std::time::Duration::from_secs(1)))
        .unwrap();
    let release = HardRelease {
        serial: 1,
        key_floor: 2,
        pcm_floor: 3,
    };
    local.write_all(&release.encode()).unwrap();
    let mut encoded = [0; HardRelease::LEN];
    remote.read_exact(&mut encoded).unwrap();
    assert_eq!(HardRelease::decode(encoded), Some(release));
    drop(control_s);
    assert!(
        matches!(sideband.take(control_w.as_fd()), Err(e) if e.kind() == ErrorKind::InvalidData)
    );

    if let Some(file) = std::env::var_os("RPTADV_GATEWAY_PCM_LEGACY_DSO").filter(|s| !s.is_empty())
    {
        // SAFETY: the package preflight verifies this published baseline ELF.
        let legacy = unsafe { Sdk::load_verified(Path::new(&file)) }.unwrap();
        legacy.require_worker().unwrap();
        assert!(
            matches!(legacy.require_release_sideband(), Err(e) if e.kind() == ErrorKind::Unsupported)
        );
        assert_eq!(
            legacy.require_timed_pcm().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        for (id, station, worker) in [(4, &sdk, &legacy), (5, &legacy, &sdk)] {
            let (grant, mut pump, mut audio, mut peer, mut remote) =
                route_between(station, worker, id, now);
            assert!(remote.publish(now, 0, grant.expires, &[0.625]));
            peer.turn(now).unwrap();
            pump.turn(now).unwrap();
            let block = audio.receive(now).unwrap().unwrap();
            assert_eq!(block.samples(), &[0.625]);
            assert_eq!(block.original_rx_ns(), None);
            assert!(audio.publish(now, 0, grant.expires, &[0.375]));
            pump.turn(now).unwrap();
            peer.turn(now).unwrap();
            let block = remote.receive(now).unwrap().unwrap();
            assert_eq!(block.samples(), &[0.375]);
            assert_eq!(block.original_rx_ns(), None);
        }
        eprintln!("mixed published alpha2 PCM verified in both owner directions");
    }
}

#[test]
fn local_ownership_mismatch_empty_pcm_and_event_credit_do_not_publish() {
    let first = sdk();
    let second = sdk();
    let now = first.now_ns();
    let (grant, mut pump, mut audio, _first_peer, _first_remote) = route(&first, 3, now);
    let (_, _other_pump, mut foreign, _other_peer, _other_remote) = route(&second, 4, now);
    assert!(matches!(pump.claim_lease(&mut foreign), Err(e) if e.kind()==ErrorKind::InvalidInput));
    let lease = pump.claim_lease(&mut audio).unwrap();
    assert!(pump.claim_lease(&mut audio).is_err());
    assert!(!audio.publish(now, 0, grant.expires, &[]));
    assert!(!audio.publish(now, 0, grant.expires, &[0.; MAX_FRAMES + 1]));
    assert!(audio.receive(now).unwrap().is_none());
    let wrong = PcmGrant {
        endpoint: [99; 16],
        expires: grant.expires + 100_000,
        ..grant
    };
    assert!(lease.renew(now, &wrong).is_err());
    let next = PcmGrant {
        expires: grant.expires + 100_000,
        ..grant
    };
    lease.renew(now, &next).unwrap();
    assert_eq!(lease.expires(), next.expires);
    let mut events = pump.open_events().unwrap();
    assert!(pump.open_events().is_err());
    assert!(events.receive(now).unwrap().is_none());
    let make = |token, symbol| Event {
        kind: EventKind::Digit(symbol),
        token,
        expires: grant.expires,
    };
    assert!(events.send(now, make(1, b'!')).is_err());
    assert!(events.send(now, make(2, b'2')).unwrap());
    assert!(events.send(now, make(3, b'2')).unwrap());
    assert!(!events.send(now, make(4, b'2')).unwrap());
}

#[test]
fn errors_and_backpressure_leave_scheduled_tokens_unused() {
    let sdk = sdk();
    let now = sdk.now_ns();
    let (grant, mut pump, _audio, mut peer, _remote) = route(&sdk, 3, now);
    let mut send = pump.open_scheduled_send().unwrap();
    let mut recv = peer.open_scheduled_receive().unwrap();
    assert!(pump.open_scheduled_send().is_err());
    assert!(peer.open_scheduled_receive().is_err());
    assert!(recv.receive(now).unwrap().is_none());
    let span = |position, expires, samples| Span {
        position,
        expires,
        timestamp_ms: 0,
        reset: position == 0,
        samples,
    };
    assert!(
        send.submit(now, span(0, grant.expires, &[0.; MAX_FRAMES + 1]))
            .is_err()
    );
    assert!(send.submit(now, span(0, now, &[0.5])).is_err());
    let first = send
        .submit(now, span(0, grant.expires, &[0.5]))
        .unwrap()
        .unwrap();
    let second = send
        .submit(now, span(1, grant.expires, &[]))
        .unwrap()
        .unwrap();
    assert_eq!((first.get(), second.get()), (1, 2));
    assert!(
        send.submit(now, span(2, grant.expires, &[]))
            .unwrap()
            .is_none()
    );
}

#[test]
fn terminal_confirmation_and_worker_invalid_descriptor_fail_before_ownership() {
    let sdk = sdk();
    let now = sdk.now_ns();
    let grant = PcmGrant {
        station: [1; 16],
        worker: [2; 16],
        endpoint: [3; 16],
        generation: 1,
        downlink: 0,
        uplink: 0,
        expires: now + 2_000_000_000,
        rate: 48000,
    };
    let file = std::fs::File::open("/dev/null").unwrap();
    assert!(matches!(sdk.accept_offer(file.as_fd(),&grant),
        Err(e) if e.kind()==ErrorKind::InvalidData));
    let (station, peer) = UnixStream::pair().unwrap();
    let offer = sdk.offer(station.as_fd(), &grant).unwrap();
    drop(peer);
    assert!(matches!(offer.confirm(), Err(e) if e.kind()==ErrorKind::InvalidData));
}

#[test]
fn incomplete_table_and_invalid_native_output_are_rejected() {
    let dir = std::path::PathBuf::from(std::env::var_os("RPTADV_GATEWAY_PCM_TEST_DSOS").unwrap());
    // SAFETY: these are deliberately invalid local test fixtures with stable C layout,
    // not deployable providers. Their static handles remain valid during all test calls.
    assert!(
        matches!(unsafe { Sdk::load_verified(&dir.join("incomplete.so")) },
        Err(e) if e.kind()==ErrorKind::InvalidData)
    );
    let fake = unsafe { Sdk::load_verified(&dir.join("rejected.so")) }.unwrap();
    // This pre-existing shim exports publish_received but not receive_with_origin.
    assert_eq!(
        fake.require_timed_pcm().unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    let file = std::fs::File::open("/dev/null").unwrap();
    let grant = PcmGrant {
        station: [1; 16],
        worker: [2; 16],
        endpoint: [3; 16],
        generation: 1,
        downlink: 0,
        uplink: 0,
        expires: 100,
        rate: 48000,
    };
    assert!(matches!(fake.accept_offer(file.as_fd(), &grant),
        Err(error) if error.kind() == ErrorKind::InvalidInput));
    let (mut pump, mut audio) = fake.offer(file.as_fd(), &grant).unwrap().confirm().unwrap();

    assert!(matches!(
        audio.publish_received(10, 0, grant.expires, 9, &[0.25]),
        Err(error) if error.kind() == ErrorKind::InvalidInput
    ));
    for turn in [0, 1, 2] {
        assert!(matches!(audio.receive(turn), Err(e) if e.kind()==ErrorKind::InvalidData));
    }
    assert!(
        matches!(pump.open_events().unwrap().receive(0), Err(e) if e.kind()==ErrorKind::InvalidData)
    );
    assert!(
        matches!(pump.open_scheduled_receive().unwrap().receive(0), Err(e) if e.kind()==ErrorKind::InvalidData)
    );
}

#[test]
fn exact_authenticated_refusal_preserves_the_control_stream_for_the_next_grant() {
    let sdk = sdk();
    let now = sdk.now_ns();
    let grant = PcmGrant {
        station: [1; 16],
        worker: [2; 16],
        endpoint: [3; 16],
        generation: 2,
        downlink: 0,
        uplink: 0,
        expires: now + 2_000_000_000,
        rate: 8000,
    };
    let (s, w) = UnixStream::pair().unwrap();
    assert!(
        matches!(sdk.accept_offer(w.as_fd(), &grant), Err(e) if e.kind()==ErrorKind::WouldBlock)
    );
    let refused_grant = PcmGrant {
        endpoint: [0; 16],
        ..grant
    };
    let refused = sdk.offer(s.as_fd(), &refused_grant).unwrap();
    assert!(
        matches!(sdk.accept_offer(w.as_fd(), &refused_grant), Err(e) if e.kind()==ErrorKind::PermissionDenied)
    );
    drop(refused);
    let offer = sdk.offer(s.as_fd(), &grant).unwrap();
    let (_remote, _audio) = sdk.accept_offer(w.as_fd(), &grant).unwrap();
    let (_owner, audio) = offer.confirm().unwrap();
    assert!(audio.active(now));
}

#[test]
fn callback_clock_runs_one_owner_and_drains_before_context_drop() {
    use rptadv_gateway_pcm_sdk::Clock;
    use std::{
        ffi::c_void,
        sync::{Arc, mpsc},
        time::Duration,
    };

    unsafe extern "C" fn step(context: *mut c_void) -> i32 {
        // SAFETY: registration is joined before this sender is dropped below.
        let sender = unsafe { &*context.cast::<mpsc::Sender<()>>() };
        let _ = sender.send(());
        0
    }

    let sdk = sdk();
    let clock = Arc::new(Clock::new(sdk.clone()));
    let (sender, receiver) = mpsc::channel::<()>();
    let ptr = Box::into_raw(Box::new(sender));
    clock.set_deadline(1_000_000);
    // SAFETY: context remains initialized and owned through drop(registration).
    let registration = unsafe { clock.attach(step, ptr.cast()) }.unwrap();
    receiver.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(matches!(unsafe { clock.attach(step, ptr.cast()) },
        Err(error) if error.kind() == ErrorKind::AlreadyExists));
    registration.wake();
    registration.stop();
    drop(registration);
    // SAFETY: no thread can borrow the context after joined registration drop.
    drop(unsafe { Box::from_raw(ptr) });
    while receiver.try_recv().is_ok() {}
    assert_eq!(receiver.try_recv(), Err(mpsc::TryRecvError::Disconnected));

    unsafe extern "C" fn finish(context: *mut c_void) -> i32 {
        // SAFETY: context remains owned until the registration joins.
        unsafe { step(context) };
        1
    }
    let clock = Arc::new(Clock::new(sdk));
    let (sender, receiver) = mpsc::channel::<()>();
    let ptr = Box::into_raw(Box::new(sender));
    // SAFETY: context remains initialized and owned through drop.
    let finished = unsafe { clock.attach(finish, ptr.cast()) }.unwrap();
    receiver.recv_timeout(Duration::from_secs(1)).unwrap();
    drop(finished);
    // SAFETY: joined callback cannot reenter.
    drop(unsafe { Box::from_raw(ptr) });
    assert_eq!(receiver.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}

#[test]
fn callback_owner_serializes_until_stop_and_joins_before_context_release() {
    use rptadv_gateway_pcm_sdk::Clock;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU32, Ordering::SeqCst},
        },
        thread,
        time::Duration,
    };
    struct Context {
        clock: Arc<Clock>,
        calls: AtomicU32,
    }
    unsafe extern "C" fn turn(context: *mut std::ffi::c_void) -> i32 {
        let context = unsafe { &*context.cast::<Context>() };
        context.clock.set_deadline(1_000_000);
        if context.calls.fetch_add(1, SeqCst) == 1 {
            -1
        } else {
            0
        }
    }
    let mut context = Context {
        clock: Arc::new(Clock::new(sdk())),
        calls: AtomicU32::new(0),
    };
    let address = std::ptr::from_mut(&mut context).cast();
    let registration = unsafe { context.clock.attach(turn, address) }.unwrap();
    assert!(unsafe { context.clock.attach(turn, address) }.is_err());
    let end = std::time::Instant::now() + Duration::from_secs(2);
    while context.calls.load(SeqCst) < 2 {
        assert!(std::time::Instant::now() < end);
        registration.wake();
        thread::yield_now();
    }
    drop(registration);
    assert_eq!(context.calls.load(SeqCst), 2);
    let other = Arc::new(Clock::new(sdk()));
    unsafe extern "C" fn service(_: *mut std::ffi::c_void) -> i32 {
        0
    }
    let token = unsafe { other.attach(service, std::ptr::null_mut()) }.unwrap();
    token.stop();
    drop(token);
}
