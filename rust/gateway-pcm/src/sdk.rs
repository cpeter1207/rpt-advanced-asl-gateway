//! Stable, process-local C ABI for both ends of the gateway PCM pipe.
use super::{
    Audio, Event, Events, FRAMES, Grant, Kind, Lease, Offer, ScheduledReceiver, ScheduledSender,
    Worker, now_ns,
};
use std::{io::ErrorKind, mem::size_of, os::fd::BorrowedFd, ptr, slice};
use uuid::Uuid;

#[repr(C)]
struct GrantV1 {
    station: [u8; 16],
    worker: [u8; 16],
    endpoint: [u8; 16],
    generation: u64,
    downlink: u64,
    uplink: u64,
    expires: u64,
    rate: u32,
}

impl From<&GrantV1> for Grant {
    fn from(value: &GrantV1) -> Self {
        Self {
            station: Uuid::from_bytes(value.station),
            worker: Uuid::from_bytes(value.worker),
            endpoint: Uuid::from_bytes(value.endpoint),
            generation: value.generation,
            downlink: value.downlink,
            uplink: value.uplink,
            expires: value.expires,
            rate: value.rate,
        }
    }
}

#[repr(C)]
struct EndsV1 {
    pump: *mut Worker,
    audio: *mut Audio,
}

#[repr(C)]
struct BlockV1 {
    position: u64,
    expires: u64,
    count: u32,
    samples: [f32; FRAMES],
}

#[repr(C)]
struct EventV1 {
    token: u64,
    expires: u64,
    tag: u8,
    value: u8,
}

#[repr(C)]
struct ScheduledV1 {
    token: u64,
    position: u64,
    expires: u64,
    timestamp_ms: u32,
    count: u32,
    reset: u8,
    samples: [f32; FRAMES],
}

#[repr(C)]
pub(super) struct SdkV1 {
    size: usize,
    clock_ns: extern "C" fn() -> u64,
    offer: unsafe extern "C" fn(i32, *const GrantV1) -> *mut Offer,
    confirm: unsafe extern "C" fn(*mut Offer, *mut EndsV1) -> i32,
    drop_offer: unsafe extern "C" fn(*mut Offer),
    pump: unsafe extern "C" fn(*mut Worker, u64) -> i32,
    drop_pump: unsafe extern "C" fn(*mut Worker),
    publish: unsafe extern "C" fn(*mut Audio, u64, u64, u64, *const f32, u32) -> i32,
    receive: unsafe extern "C" fn(*mut Audio, u64, *mut BlockV1) -> i32,
    drop_audio: unsafe extern "C" fn(*mut Audio),
    audio_active: unsafe extern "C" fn(*const Audio, u64) -> i32,
    open_events: unsafe extern "C" fn(*mut Worker) -> *mut Events,
    send_event: unsafe extern "C" fn(*mut Events, u64, *const EventV1) -> i32,
    receive_event: unsafe extern "C" fn(*mut Events, u64, *mut EventV1) -> i32,
    drop_events: unsafe extern "C" fn(*mut Events),
    claim_lease: unsafe extern "C" fn(*mut Worker, *mut Audio) -> *mut Lease,
    renew: unsafe extern "C" fn(*const Lease, u64, *const GrantV1) -> i32,
    drop_lease: unsafe extern "C" fn(*mut Lease),
    open_scheduled_send: unsafe extern "C" fn(*mut Worker) -> *mut ScheduledSender,
    submit_scheduled:
        unsafe extern "C" fn(*mut ScheduledSender, u64, *const ScheduledV1, *mut u64) -> i32,
    drop_scheduled_send: unsafe extern "C" fn(*mut ScheduledSender),
    open_scheduled_receive: unsafe extern "C" fn(*mut Worker) -> *mut ScheduledReceiver,
    receive_scheduled: unsafe extern "C" fn(*mut ScheduledReceiver, u64, *mut ScheduledV1) -> i32,
    drop_scheduled_receive: unsafe extern "C" fn(*mut ScheduledReceiver),
    accept_offer: unsafe extern "C" fn(i32, *const GrantV1, *mut EndsV1) -> i32,
    lease_expires: unsafe extern "C" fn(*const Lease) -> u64,
    publish_received: unsafe extern "C" fn(*mut Audio, u64, u64, u64, u64, *const f32, u32) -> i32,
    receive_with_origin: unsafe extern "C" fn(*mut Audio, u64, *mut BlockV1, *mut u64) -> i32,
}

static SDK_V1: SdkV1 = SdkV1 {
    size: size_of::<SdkV1>(),
    clock_ns: clock,
    offer,
    confirm,
    drop_offer: release::<Offer>,
    pump,
    drop_pump: release::<Worker>,
    publish,
    receive,
    drop_audio: release::<Audio>,
    audio_active,
    open_events,
    send_event,
    receive_event,
    drop_events: release::<Events>,
    claim_lease,
    renew,
    drop_lease: release::<Lease>,
    open_scheduled_send,
    submit_scheduled,
    drop_scheduled_send: release::<ScheduledSender>,
    open_scheduled_receive,
    receive_scheduled,
    drop_scheduled_receive: release::<ScheduledReceiver>,
    accept_offer,
    lease_expires,
    publish_received,
    receive_with_origin,
};

/// An immutable prefix. Handles are private to the producing shared object.
#[unsafe(no_mangle)]
pub(super) extern "C" fn rptadv_gateway_pcm_v1() -> *const SdkV1 {
    &SDK_V1
}

#[repr(C)]
pub(super) struct SidebandV1 {
    size: usize,
    offer_release: unsafe extern "C" fn(i32, i32) -> i32,
    take_release: unsafe extern "C" fn(i32, *mut i32) -> i32,
}

static SIDEBAND_V1: SidebandV1 = SidebandV1 {
    size: size_of::<SidebandV1>(),
    offer_release,
    take_release,
};

#[unsafe(no_mangle)]
pub(super) extern "C" fn rptadv_gateway_pcm_sideband_v1() -> *const SidebandV1 {
    &SIDEBAND_V1
}

unsafe extern "C" fn offer_release(control: i32, child: i32) -> i32 {
    if control < 0 || child < 0 {
        return -1;
    }
    let control = unsafe { BorrowedFd::borrow_raw(control) };
    let child = unsafe { BorrowedFd::borrow_raw(child) };
    match super::offer_descriptor(control, b'R', child) {
        Ok(()) => 0,
        Err(error) if error.kind() == ErrorKind::WouldBlock => -2,
        Err(_) => -1,
    }
}

unsafe extern "C" fn take_release(control: i32, out: *mut i32) -> i32 {
    use std::os::fd::IntoRawFd;
    if control < 0 || out.is_null() {
        return -1;
    }
    let control = unsafe { BorrowedFd::borrow_raw(control) };
    match super::take_descriptor(control, b'R') {
        Ok(child) if super::require_stream_descriptor(&child).is_ok() => {
            unsafe { out.write(child.into_raw_fd()) };
            0
        }
        Err(error) if error.kind() == ErrorKind::WouldBlock => -2,
        _ => -1,
    }
}

extern "C" fn clock() -> u64 {
    now_ns()
}

unsafe extern "C" fn offer(fd: i32, grant: *const GrantV1) -> *mut Offer {
    if fd < 0 {
        return ptr::null_mut();
    }
    // SAFETY: caller provides a valid grant and a live borrowed fd for this call.
    let Some(grant) = (unsafe { grant.as_ref() }) else {
        return ptr::null_mut();
    };
    let fd = unsafe { BorrowedFd::borrow_raw(fd) };
    Grant::from(grant)
        .offer(fd)
        .map_or(ptr::null_mut(), |offer| Box::into_raw(Box::new(offer)))
}

unsafe extern "C" fn confirm(offer: *mut Offer, out: *mut EndsV1) -> i32 {
    if offer.is_null() {
        return -1;
    }
    // SAFETY: this transfers the exact one-owner handle back, even on error.
    let offer = unsafe { Box::from_raw(offer) };
    if out.is_null() {
        return -1;
    }
    let Ok((pump, audio)) = offer.confirm() else {
        return -1;
    };
    // SAFETY: caller provided a writable nonnull output slot.
    unsafe { write_ends(out, pump, audio) };
    0
}

unsafe extern "C" fn accept_offer(fd: i32, grant: *const GrantV1, out: *mut EndsV1) -> i32 {
    if fd < 0 || out.is_null() {
        return -3;
    }
    // SAFETY: caller supplies a live fd and a valid grant borrowed for this call.
    let Some(grant) = (unsafe { grant.as_ref() }) else {
        return -3;
    };
    let fd = unsafe { BorrowedFd::borrow_raw(fd) };
    match Worker::accept_offer_checked(fd, Grant::from(grant)) {
        Ok(Some((pump, audio))) => {
            // SAFETY: caller provided a writable nonnull output slot.
            unsafe { write_ends(out, pump, audio) };
            1
        }
        Ok(None) => -2,
        Err(error) if error.kind() == ErrorKind::WouldBlock => 0,
        Err(_) => -1,
    }
}

unsafe fn write_ends(out: *mut EndsV1, pump: Worker, audio: Audio) {
    // SAFETY: the caller provides a writable nonaliasing slot for both owners.
    unsafe {
        out.write(EndsV1 {
            pump: Box::into_raw(Box::new(pump)),
            audio: Box::into_raw(Box::new(audio)),
        })
    };
}

unsafe extern "C" fn lease_expires(lease: *const Lease) -> u64 {
    // SAFETY: caller borrows a live lease handle, without racing its release.
    unsafe { lease.as_ref() }.map_or(0, Lease::expires)
}

unsafe extern "C" fn pump(worker: *mut Worker, now: u64) -> i32 {
    // SAFETY: the transport owner has exclusive access during this turn.
    unsafe { worker.as_mut() }.map_or(-1, |worker| if worker.turn(now).is_ok() { 0 } else { -1 })
}

unsafe extern "C" fn publish(
    audio: *mut Audio,
    now: u64,
    position: u64,
    expires: u64,
    samples: *const f32,
    count: u32,
) -> i32 {
    // SAFETY: same borrowed audio and precisely bounded sample contract.
    unsafe { publish_inner(audio, now, position, expires, None, samples, count) }
}

unsafe extern "C" fn publish_received(
    audio: *mut Audio,
    now: u64,
    position: u64,
    expires: u64,
    original_rx_ns: u64,
    samples: *const f32,
    count: u32,
) -> i32 {
    // SAFETY: same borrowed audio and precisely bounded sample contract.
    unsafe {
        publish_inner(
            audio,
            now,
            position,
            expires,
            Some(original_rx_ns),
            samples,
            count,
        )
    }
}

unsafe fn publish_inner(
    audio: *mut Audio,
    now: u64,
    position: u64,
    expires: u64,
    original_rx_ns: Option<u64>,
    samples: *const f32,
    count: u32,
) -> i32 {
    if samples.is_null() || !(1..=FRAMES as u32).contains(&count) {
        return -1;
    }
    // SAFETY: the audio owner has exclusive access; samples are valid for count reads.
    let Some(audio) = (unsafe { audio.as_mut() }) else {
        return -1;
    };
    let samples = unsafe { slice::from_raw_parts(samples, count as usize) };
    i32::from(match original_rx_ns {
        Some(origin) => audio.publish_received(now, position, expires, origin, samples),
        None => audio.publish(now, position, expires, samples),
    })
}

unsafe extern "C" fn receive(audio: *mut Audio, now: u64, out: *mut BlockV1) -> i32 {
    // SAFETY: the caller supplies the original complete block slot.
    unsafe { receive_inner(audio, now, out, None) }
}

unsafe extern "C" fn receive_with_origin(
    audio: *mut Audio,
    now: u64,
    out: *mut BlockV1,
    original_rx_ns: *mut u64,
) -> i32 {
    if original_rx_ns.is_null() {
        return -1;
    }
    // SAFETY: the caller provides two writable, nonoverlapping outputs.
    unsafe { receive_inner(audio, now, out, Some(original_rx_ns)) }
}

unsafe fn receive_inner(
    audio: *mut Audio,
    now: u64,
    out: *mut BlockV1,
    original_rx_ns: Option<*mut u64>,
) -> i32 {
    if out.is_null() {
        return -1;
    }
    // SAFETY: the audio owner has exclusive access during this read.
    let Some(audio) = (unsafe { audio.as_mut() }) else {
        return -1;
    };
    let Some(block) = audio.receive(now) else {
        return 0;
    };
    // SAFETY: caller provides writable and nonoverlapping outputs without aliasing audio.
    unsafe {
        if let Some(origin) = original_rx_ns {
            origin.write(block.original_rx_ns().unwrap_or(0));
        }
        out.write(BlockV1 {
            position: block.position,
            expires: block.expires,
            count: block.frames as u32,
            samples: block.pcm,
        })
    };
    1
}

unsafe extern "C" fn audio_active(audio: *const Audio, now: u64) -> i32 {
    // SAFETY: caller borrows a live audio handle without concurrent use.
    unsafe { audio.as_ref() }.map_or(-1, |audio| i32::from(audio.active(now)))
}

unsafe extern "C" fn open_events(worker: *mut Worker) -> *mut Events {
    // SAFETY: the caller owns the pump exclusively during attachment setup.
    unsafe { worker.as_mut() }
        .and_then(|worker| worker.events().ok())
        .map_or(ptr::null_mut(), |events| Box::into_raw(Box::new(events)))
}

unsafe extern "C" fn send_event(events: *mut Events, now: u64, event: *const EventV1) -> i32 {
    // SAFETY: caller owns the events handle and borrows a live event for this call.
    let (Some(events), Some(event)) = (unsafe { events.as_mut() }, unsafe { event.as_ref() })
    else {
        return -1;
    };
    let Some(kind) = Kind::decode(&[event.tag, 0, event.value], false) else {
        return -1;
    };
    i32::from(events.send(
        now,
        Event {
            kind,
            token: event.token,
            expires: event.expires,
        },
    ))
}

unsafe extern "C" fn receive_event(events: *mut Events, now: u64, out: *mut EventV1) -> i32 {
    if out.is_null() {
        return -1;
    }
    // SAFETY: caller exclusively owns the events handle.
    let Some(events) = (unsafe { events.as_mut() }) else {
        return -1;
    };
    let Some(event) = events.receive(now) else {
        return 0;
    };
    let [tag, _, value] = event.kind.encode();
    // SAFETY: caller provides a properly aligned nonaliasing output slot.
    unsafe {
        out.write(EventV1 {
            token: event.token,
            expires: event.expires,
            tag,
            value,
        })
    };
    1
}

unsafe extern "C" fn claim_lease(worker: *mut Worker, audio: *mut Audio) -> *mut Lease {
    // SAFETY: the caller owns both disjoint handles exclusively during setup.
    let (Some(worker), Some(audio)) = (unsafe { worker.as_mut() }, unsafe { audio.as_mut() })
    else {
        return ptr::null_mut();
    };
    worker
        .renewal(audio)
        .ok()
        .map_or(ptr::null_mut(), |lease| Box::into_raw(Box::new(lease)))
}

unsafe extern "C" fn renew(lease: *const Lease, now: u64, grant: *const GrantV1) -> i32 {
    // SAFETY: both borrowed pointers are valid for this call and not destroyed.
    let (Some(lease), Some(grant)) = (unsafe { lease.as_ref() }, unsafe { grant.as_ref() }) else {
        return -1;
    };
    if lease.renew(now, &Grant::from(grant)).is_ok() {
        0
    } else {
        -1
    }
}

unsafe extern "C" fn open_scheduled_send(worker: *mut Worker) -> *mut ScheduledSender {
    // SAFETY: caller owns the pump exclusively during setup.
    unsafe { worker.as_mut() }
        .and_then(|worker| worker.scheduled_sender().ok())
        .map_or(ptr::null_mut(), |send| Box::into_raw(Box::new(send)))
}

unsafe extern "C" fn open_scheduled_receive(worker: *mut Worker) -> *mut ScheduledReceiver {
    // SAFETY: caller owns the pump exclusively during setup.
    unsafe { worker.as_mut() }
        .and_then(|worker| worker.scheduled_receiver().ok())
        .map_or(ptr::null_mut(), |recv| Box::into_raw(Box::new(recv)))
}

unsafe extern "C" fn submit_scheduled(
    send: *mut ScheduledSender,
    now: u64,
    span: *const ScheduledV1,
    token: *mut u64,
) -> i32 {
    if token.is_null() {
        return -1;
    }
    // SAFETY: caller exclusively owns send and borrows a valid span.
    let (Some(send), Some(span)) = (unsafe { send.as_mut() }, unsafe { span.as_ref() }) else {
        return -1;
    };
    let Some(samples) = span.samples.get(..span.count as usize) else {
        return -1;
    };
    if span.reset > 1 {
        return -1;
    }
    match send.submit(
        now,
        span.expires,
        span.position,
        span.timestamp_ms,
        span.reset == 1,
        samples,
    ) {
        Ok(value) => {
            // SAFETY: writable nonoverlapping return slot supplied by caller.
            unsafe { token.write(value) };
            1
        }
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => 0,
        Err(_) => -1,
    }
}

unsafe extern "C" fn receive_scheduled(
    recv: *mut ScheduledReceiver,
    now: u64,
    out: *mut ScheduledV1,
) -> i32 {
    if out.is_null() {
        return -1;
    }
    // SAFETY: caller exclusively owns the receive handle.
    let Some(recv) = (unsafe { recv.as_mut() }) else {
        return -1;
    };
    let Some(span) = recv.receive(now) else {
        return 0;
    };
    let (token, timestamp_ms, reset) = (span.token, span.timestamp_ms, u8::from(span.reset));
    let block = span.into_block();
    // SAFETY: writable nonoverlapping return slot supplied by caller.
    unsafe {
        out.write(ScheduledV1 {
            token,
            position: block.position,
            expires: block.expires,
            timestamp_ms,
            count: block.frames as u32,
            reset,
            samples: block.pcm,
        })
    };
    1
}

unsafe extern "C" fn release<T>(value: *mut T) {
    if !value.is_null() {
        // SAFETY: caller relinquishes the uniquely owned handle once.
        drop(unsafe { Box::from_raw(value) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{mem::MaybeUninit, os::fd::AsRawFd, os::unix::net::UnixStream};

    #[test]
    fn release_sideband_returns_bounded_io_status_without_consuming_pcm() {
        use std::{io::Write, os::fd::FromRawFd, os::unix::net::UnixDatagram};

        let api = unsafe { &*rptadv_gateway_pcm_sideband_v1() };
        let (mut station, worker) = UnixStream::pair().unwrap();
        let (release, child) = UnixStream::pair().unwrap();
        let (datagram, _mate) = UnixDatagram::pair().unwrap();
        let s = station.as_raw_fd();
        let w = worker.as_raw_fd();
        let child_fd = child.as_raw_fd();
        let mut received = -1;
        unsafe {
            assert_eq!((api.offer_release)(-1, child_fd), -1);
            assert_eq!((api.offer_release)(s, -1), -1);
            assert_eq!((api.take_release)(-1, &mut received), -1);
            assert_eq!((api.take_release)(w, ptr::null_mut()), -1);
            assert_eq!((api.take_release)(w, &mut received), -2);
            assert_eq!(received, -1);

            assert_eq!((api.offer_release)(s, datagram.as_raw_fd()), 0);
            assert_eq!((api.take_release)(w, &mut received), -1);
            assert_eq!(received, -1);
            assert_eq!((api.offer_release)(s, child_fd), 0);
            assert_eq!((api.take_release)(w, &mut received), 0);
            drop(UnixStream::from_raw_fd(received));
        }

        station.set_nonblocking(true).unwrap();
        let bytes = [0; 4096];
        let mut blocked = false;
        for _ in 0..256 {
            match station.write(&bytes) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    blocked = true;
                    break;
                }
                result => assert!(result.unwrap() > 0),
            }
        }
        assert!(
            blocked,
            "fixture failed to reach bounded local socket backpressure"
        );
        assert_eq!(unsafe { (api.offer_release)(s, child_fd) }, -2);

        drop(worker);
        assert_eq!(unsafe { (api.offer_release)(s, child_fd) }, -1);
        drop(station);
        let (closed, eof) = UnixStream::pair().unwrap();
        drop(closed);
        assert_eq!(
            unsafe { (api.take_release)(eof.as_raw_fd(), &mut received) },
            -1
        );
        assert!(release.peer_addr().is_ok());
    }

    #[test]
    fn sends_and_receives_samples_via_the_station_abi() {
        exercise_station(unsafe { &*rptadv_gateway_pcm_v1() });
    }

    #[test]
    #[ignore = "requires cargo build and RPTADV_GATEWAY_PCM_DSO"]
    fn loads_provider_and_exchanges_pcm_with_linked_worker() {
        let path = std::env::var_os("RPTADV_GATEWAY_PCM_DSO").unwrap();
        let library = unsafe { libloading::Library::new(path) }.unwrap();
        let entry = unsafe {
            library.get::<unsafe extern "C" fn() -> *const SdkV1>(b"rptadv_gateway_pcm_v1\0")
        }
        .unwrap();
        let table = unsafe { entry() };
        assert!(!table.is_null());
        assert_eq!(unsafe { *table.cast::<usize>() }, size_of::<SdkV1>());
        exercise_station(unsafe { &*table });
        exercise_worker_abi(unsafe { &*table });
    }

    #[test]
    fn rejects_invalid_arguments_without_publishing_or_leaking_a_new_offer() {
        let api = unsafe { &*rptadv_gateway_pcm_v1() };
        let (station, _worker) = UnixStream::pair().unwrap();
        let now = (api.clock_ns)();
        let grant = GrantV1 {
            station: [1; 16],
            worker: [2; 16],
            endpoint: [3; 16],
            generation: 1,
            downlink: 0,
            uplink: 0,
            expires: now + 2_000_000_000,
            rate: 48_000,
        };
        let mut ends = MaybeUninit::<EndsV1>::uninit();
        let mut block = MaybeUninit::<BlockV1>::uninit();
        let mut event = MaybeUninit::<EventV1>::uninit();
        let mut span = MaybeUninit::<ScheduledV1>::uninit();
        let tx = [0.25_f32];
        let mut token = 99;
        unsafe {
            assert!((api.offer)(-1, &grant).is_null());
            assert!((api.offer)(station.as_raw_fd(), ptr::null()).is_null());
            assert_eq!((api.confirm)(ptr::null_mut(), ends.as_mut_ptr()), -1);
            let pending = (api.offer)(station.as_raw_fd(), &grant);
            assert!(!pending.is_null());
            assert_eq!((api.confirm)(pending, ptr::null_mut()), -1);
            let (unserved, _peer) = UnixStream::pair().unwrap();
            let pending = (api.offer)(unserved.as_raw_fd(), &grant);
            assert!(!pending.is_null());
            assert_eq!((api.confirm)(pending, ends.as_mut_ptr()), -1);

            assert_eq!((api.pump)(ptr::null_mut(), now), -1);
            assert_eq!((api.audio_active)(ptr::null(), now), -1);
            for (samples, count) in [(ptr::null(), 1), (tx.as_ptr(), 0), (tx.as_ptr(), 1)] {
                assert_eq!(
                    (api.publish)(ptr::null_mut(), now, 0, grant.expires, samples, count),
                    -1
                );
            }
            assert_eq!((api.receive)(ptr::null_mut(), now, block.as_mut_ptr()), -1);
            assert_eq!((api.receive)(ptr::null_mut(), now, ptr::null_mut()), -1);
            assert!((api.open_events)(ptr::null_mut()).is_null());
            assert_eq!((api.send_event)(ptr::null_mut(), now, ptr::null()), -1);
            assert_eq!(
                (api.receive_event)(ptr::null_mut(), now, event.as_mut_ptr()),
                -1
            );
            assert_eq!(
                (api.receive_event)(ptr::null_mut(), now, ptr::null_mut()),
                -1
            );
            assert!((api.claim_lease)(ptr::null_mut(), ptr::null_mut()).is_null());
            assert_eq!((api.renew)(ptr::null(), now, &grant), -1);
            assert!((api.open_scheduled_send)(ptr::null_mut()).is_null());
            assert!((api.open_scheduled_receive)(ptr::null_mut()).is_null());
            assert_eq!(
                (api.submit_scheduled)(ptr::null_mut(), now, ptr::null(), &mut token),
                -1
            );
            assert_eq!(
                (api.submit_scheduled)(ptr::null_mut(), now, ptr::null(), ptr::null_mut()),
                -1
            );
            assert_eq!(token, 99);
            assert_eq!(
                (api.receive_scheduled)(ptr::null_mut(), now, span.as_mut_ptr()),
                -1
            );
            assert_eq!(
                (api.receive_scheduled)(ptr::null_mut(), now, ptr::null_mut()),
                -1
            );
            (api.drop_offer)(ptr::null_mut());
        }
    }

    #[test]
    fn worker_sdk_reuses_station_transport_and_distinguishes_readiness() {
        exercise_worker_abi(unsafe { &*rptadv_gateway_pcm_v1() });
    }

    fn exercise_worker_abi(api: &SdkV1) {
        use std::os::fd::AsFd;
        assert_eq!(
            std::mem::offset_of!(SdkV1, accept_offer),
            24 * size_of::<usize>()
        );
        let (station, worker) = UnixStream::pair().unwrap();
        let now = (api.clock_ns)();
        let grant = GrantV1 {
            station: [1; 16],
            worker: [2; 16],
            endpoint: [3; 16],
            generation: 3,
            downlink: 11,
            uplink: 17,
            expires: now + 2_000_000_000,
            rate: 48_000,
        };
        let fd = worker.as_raw_fd();
        let mut peer = EndsV1 {
            pump: ptr::null_mut(),
            audio: ptr::null_mut(),
        };
        unsafe {
            assert_eq!((api.accept_offer)(fd, &grant, &mut peer), 0);
            assert_eq!((api.accept_offer)(-1, &grant, &mut peer), -3);
            assert_eq!((api.accept_offer)(fd, ptr::null(), &mut peer), -3);
            assert_eq!((api.accept_offer)(fd, &grant, ptr::null_mut()), -3);
        }
        assert!(peer.pump.is_null() && peer.audio.is_null());
        let _empty = offer_descriptor_without_attach(&station);
        unsafe {
            assert_eq!((api.accept_offer)(fd, &grant, &mut peer), -1);
            assert_eq!((api.accept_offer)(fd, &grant, &mut peer), 0);
        }
        assert!(peer.pump.is_null() && peer.audio.is_null());
        let (station, worker) = UnixStream::pair().unwrap();
        let other_grant = GrantV1 {
            generation: grant.generation + 1,
            ..grant
        };
        unsafe {
            let pending = (api.offer)(station.as_raw_fd(), &grant);
            assert!(!pending.is_null());
            assert_eq!(
                (api.accept_offer)(worker.as_raw_fd(), &other_grant, &mut peer),
                -1
            );
            (api.drop_offer)(pending);
        }
        assert!(peer.pump.is_null() && peer.audio.is_null());
        let (station, worker) = UnixStream::pair().unwrap();
        let fd = worker.as_raw_fd();
        let refused_grant = GrantV1 {
            endpoint: [0; 16],
            ..grant
        };
        let (partial_control, partial_peer) = UnixStream::pair().unwrap();
        let _partial = offer_descriptor_without_attach(&partial_control);
        assert_eq!(
            unsafe { (api.accept_offer)(partial_peer.as_raw_fd(), &refused_grant, &mut peer) },
            -1
        );
        assert!(peer.pump.is_null() && peer.audio.is_null());
        let (unsafe_control, unsafe_peer) = UnixStream::pair().unwrap();
        let (_keep, wrong_type) = UnixStream::pair().unwrap();
        send_test_descriptor(&unsafe_control, wrong_type.as_fd());
        assert_eq!(
            unsafe { (api.accept_offer)(unsafe_peer.as_raw_fd(), &refused_grant, &mut peer) },
            -1
        );
        assert!(peer.pump.is_null() && peer.audio.is_null());
        unsafe {
            let pending = (api.offer)(station.as_raw_fd(), &refused_grant);
            assert!(!pending.is_null());
            assert_eq!((api.accept_offer)(fd, &refused_grant, &mut peer), -2);
            (api.drop_offer)(pending);
        }
        assert!(peer.pump.is_null() && peer.audio.is_null());

        let mut local = MaybeUninit::<EndsV1>::uninit();
        let mut block = MaybeUninit::<BlockV1>::uninit();
        unsafe {
            let pending = (api.offer)(station.as_raw_fd(), &grant);
            assert!(!pending.is_null());
            assert_eq!((api.accept_offer)(fd, &grant, &mut peer), 1);
            assert_eq!((api.confirm)(pending, local.as_mut_ptr()), 0);
            let local = local.assume_init();
            let lease = (api.claim_lease)(peer.pump, peer.audio);
            assert!(!lease.is_null());
            assert_eq!((api.lease_expires)(ptr::null()), 0);
            assert_eq!((api.lease_expires)(lease), grant.expires);
            assert_eq!(
                (api.publish)(local.audio, now, 11, grant.expires, [0.25_f32].as_ptr(), 1),
                1
            );
            assert_eq!(
                (api.publish)(peer.audio, now, 17, grant.expires, [-0.5_f32].as_ptr(), 1),
                1
            );
            assert_eq!((api.pump)(local.pump, now), 0);
            assert_eq!((api.pump)(peer.pump, now), 0);
            assert_eq!((api.pump)(local.pump, now), 0);
            assert_eq!((api.receive)(peer.audio, now, block.as_mut_ptr()), 1);
            let downlink = block.assume_init_read();
            assert_eq!(
                (
                    downlink.position,
                    downlink.expires,
                    downlink.count,
                    downlink.samples[0]
                ),
                (11, grant.expires, 1, 0.25)
            );
            assert_eq!((api.receive)(local.audio, now, block.as_mut_ptr()), 1);
            let uplink = block.assume_init_read();
            assert_eq!(
                (
                    uplink.position,
                    uplink.expires,
                    uplink.count,
                    uplink.samples[0]
                ),
                (17, grant.expires, 1, -0.5)
            );

            // Use the actual negotiated worker endpoint under the in-process ABI,
            // so the native coverage report includes the provider implementation.
            let origin = now - 1;
            assert_eq!(
                (api.publish_received)(
                    peer.audio,
                    now,
                    18,
                    grant.expires,
                    now + 1,
                    [0.25].as_ptr(),
                    1
                ),
                0
            );
            assert_eq!(
                (api.publish_received)(
                    peer.audio,
                    now,
                    18,
                    grant.expires,
                    origin,
                    [0.5].as_ptr(),
                    1
                ),
                1
            );
            assert_eq!(
                (api.publish)(peer.audio, now, 19, grant.expires, [0.75].as_ptr(), 1),
                1
            );
            assert_eq!((api.pump)(peer.pump, now), 0);
            assert_eq!((api.pump)(local.pump, now), 0);

            let mut stamp = u64::MAX;
            assert_eq!(
                (api.receive_with_origin)(local.audio, now, block.as_mut_ptr(), ptr::null_mut()),
                -1
            );
            assert_eq!(
                (api.receive_with_origin)(local.audio, now, ptr::null_mut(), &mut stamp),
                -1
            );
            assert_eq!(stamp, u64::MAX);
            assert_eq!(
                (api.receive_with_origin)(local.audio, now, block.as_mut_ptr(), &mut stamp),
                1
            );
            let timed = block.assume_init_read();
            assert_eq!(
                (
                    timed.position,
                    timed.expires,
                    timed.count,
                    timed.samples[0],
                    stamp
                ),
                (18, grant.expires, 1, 0.5, origin)
            );

            assert_eq!(
                (api.receive_with_origin)(local.audio, now, block.as_mut_ptr(), &mut stamp),
                1
            );
            let ordinary = block.assume_init_read();
            assert_eq!(
                (
                    ordinary.position,
                    ordinary.count,
                    ordinary.samples[0],
                    stamp
                ),
                (19, 1, 0.75, 0)
            );

            let mut unchanged = ordinary;
            stamp = u64::MAX;
            assert_eq!(
                (api.receive_with_origin)(local.audio, now, &mut unchanged, &mut stamp),
                0
            );
            assert_eq!(
                (
                    unchanged.position,
                    unchanged.count,
                    unchanged.samples[0],
                    stamp
                ),
                (19, 1, 0.75, u64::MAX)
            );
            let reported = (api.lease_expires)(lease);
            assert_eq!((api.pump)(peer.pump, reported), -1);
            assert_eq!((api.audio_active)(peer.audio, reported), 0);
            (api.drop_pump)(peer.pump);
            assert_eq!((api.lease_expires)(lease), 0);
            (api.drop_audio)(peer.audio);
            (api.drop_lease)(lease);
            (api.drop_pump)(local.pump);
            (api.drop_audio)(local.audio);
        }
    }

    fn offer_descriptor_without_attach(station: &UnixStream) -> std::os::fd::OwnedFd {
        use rustix::net::{AddressFamily, SocketFlags, SocketType, socketpair};
        use std::os::fd::AsFd;
        let flags = SocketFlags::CLOEXEC | SocketFlags::NONBLOCK;
        let (empty, remote) =
            socketpair(AddressFamily::UNIX, SocketType::SEQPACKET, flags, None).unwrap();
        send_test_descriptor(station, remote.as_fd());
        empty
    }

    fn send_test_descriptor(station: &UnixStream, remote: BorrowedFd<'_>) {
        use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
        use std::io::IoSlice;
        let mut buffer = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut ancillary = SendAncillaryBuffer::new(&mut buffer);
        let descriptors = [remote];
        assert!(ancillary.push(SendAncillaryMessage::ScmRights(&descriptors)));
        assert_eq!(
            sendmsg(
                station,
                &[IoSlice::new(b"P")],
                &mut ancillary,
                SendFlags::DONTWAIT
            )
            .unwrap(),
            1
        );
    }

    fn exercise_station(api: &SdkV1) {
        let (station, worker) = UnixStream::pair().unwrap();
        let now = (api.clock_ns)();
        let grant = GrantV1 {
            station: [1; 16],
            worker: [2; 16],
            endpoint: [3; 16],
            generation: 1,
            downlink: 0,
            uplink: 0,
            expires: now + 2_000_000_000,
            rate: 48_000,
        };
        let pending = unsafe { (api.offer)(station.as_raw_fd(), &grant) };
        assert!(!pending.is_null());
        let (mut remote_pump, mut remote_audio) =
            Worker::accept_offer(&worker, Grant::from(&grant)).unwrap();
        let mut ends = MaybeUninit::<EndsV1>::uninit();
        assert_eq!(unsafe { (api.confirm)(pending, ends.as_mut_ptr()) }, 0);
        let ends = unsafe { ends.assume_init() };
        let tx = [0.25_f32, -0.25];
        let rx = [0.5_f32, -0.5];
        let deadline = grant.expires;
        assert_eq!(
            unsafe { (api.publish)(ends.audio, now, 0, deadline, tx.as_ptr(), tx.len() as u32) },
            1
        );
        assert!(remote_audio.publish(now, 0, deadline, &rx));
        assert_eq!(unsafe { (api.pump)(ends.pump, now) }, 0);
        remote_pump.turn(now).unwrap();
        assert_eq!(remote_audio.receive(now).unwrap().samples(), tx);
        assert_eq!(unsafe { (api.pump)(ends.pump, now) }, 0);
        let mut received = MaybeUninit::<BlockV1>::uninit();
        assert_eq!(
            unsafe { (api.receive)(ends.audio, now, received.as_mut_ptr()) },
            1
        );
        assert_eq!(
            unsafe { (api.receive)(ends.audio, now, MaybeUninit::uninit().as_mut_ptr()) },
            0
        );
        let received = unsafe { received.assume_init() };
        assert_eq!(received.count, 2);
        assert_eq!(received.position, 0);
        assert_eq!(received.expires, deadline);
        assert_eq!(received.samples[..2], rx);
        let event_channel = unsafe { (api.open_events)(ends.pump) };
        let mut remote_events = remote_pump.events().unwrap();
        assert!(!event_channel.is_null());
        assert!(unsafe { (api.open_events)(ends.pump) }.is_null());
        let lease = unsafe { (api.claim_lease)(ends.pump, ends.audio) };
        assert!(!lease.is_null());
        assert!(unsafe { (api.claim_lease)(ends.pump, ends.audio) }.is_null());
        let digit = EventV1 {
            token: 1,
            expires: deadline,
            tag: 1,
            value: b'5',
        };
        let denied = EventV1 {
            tag: 3,
            value: 1,
            ..digit
        };
        assert_eq!(unsafe { (api.send_event)(event_channel, now, &denied) }, 0);
        assert_eq!(
            unsafe {
                (api.send_event)(
                    event_channel,
                    now,
                    &EventV1 {
                        tag: u8::MAX,
                        ..digit
                    },
                )
            },
            -1
        );
        assert_eq!(
            unsafe { (api.receive_event)(event_channel, now, MaybeUninit::uninit().as_mut_ptr()) },
            0
        );
        assert_eq!(unsafe { (api.send_event)(event_channel, now, &digit) }, 1);
        assert!(remote_events.send(
            now,
            Event {
                kind: Kind::Key(true),
                token: 2,
                expires: deadline
            }
        ));
        assert_eq!(unsafe { (api.pump)(ends.pump, now) }, 0);
        remote_pump.turn(now).unwrap();
        assert_eq!(remote_events.receive(now).unwrap().kind, Kind::Digit(b'5'));
        assert_eq!(unsafe { (api.pump)(ends.pump, now) }, 0);
        let mut transition = MaybeUninit::<EventV1>::uninit();
        assert_eq!(
            unsafe { (api.receive_event)(event_channel, now, transition.as_mut_ptr()) },
            1
        );
        let transition = unsafe { transition.assume_init() };
        assert_eq!(
            (transition.tag, transition.value, transition.token),
            (3, 1, 2)
        );
        let extended = GrantV1 {
            expires: deadline + 1_000_000_000,
            ..grant
        };
        assert_eq!(unsafe { (api.renew)(lease, now, &extended) }, 0);
        assert_eq!(unsafe { (api.renew)(lease, now, &extended) }, -1);
        assert_eq!(unsafe { (api.audio_active)(ends.audio, now) }, 1);
        assert_eq!(
            unsafe { (api.audio_active)(ends.audio, extended.expires) },
            0
        );
        assert_eq!(unsafe { (api.pump)(ends.pump, extended.expires) }, -1);
        exercise_scheduled(api, ends.pump, &mut remote_pump, now, deadline);
        unsafe {
            (api.drop_audio)(ends.audio);
            (api.drop_pump)(ends.pump);
            assert_eq!(
                (api.renew)(
                    lease,
                    now,
                    &GrantV1 {
                        expires: deadline + 2_000_000_000,
                        ..grant
                    }
                ),
                -1
            );
            (api.drop_events)(event_channel);
            (api.drop_lease)(lease);
        }
    }

    fn exercise_scheduled(
        api: &SdkV1,
        station: *mut Worker,
        worker: &mut Worker,
        now: u64,
        deadline: u64,
    ) {
        let send = unsafe { (api.open_scheduled_send)(station) };
        let recv = unsafe { (api.open_scheduled_receive)(station) };
        let mut remote_recv = worker.scheduled_receiver().unwrap();
        let mut remote_send = worker.scheduled_sender().unwrap();
        assert!(!send.is_null() && !recv.is_null());
        let mut span = ScheduledV1 {
            position: 2,
            expires: deadline,
            timestamp_ms: u32::MAX,
            count: 1,
            reset: 1,
            samples: [0.5; FRAMES],
            token: 0,
        };
        let mut token = 0;
        assert_eq!(
            unsafe { (api.receive_scheduled)(recv, now, MaybeUninit::uninit().as_mut_ptr()) },
            0
        );
        span.count = FRAMES as u32 + 1;
        assert_eq!(
            unsafe { (api.submit_scheduled)(send, now, &span, &mut token) },
            -1
        );
        span.count = 1;
        span.reset = 2;
        assert_eq!(
            unsafe { (api.submit_scheduled)(send, now, &span, &mut token) },
            -1
        );
        span.reset = 1;
        span.expires = now;
        assert_eq!(
            unsafe { (api.submit_scheduled)(send, now, &span, &mut token) },
            -1
        );
        assert_eq!(token, 0);
        span.expires = deadline;
        assert_eq!(
            unsafe { (api.submit_scheduled)(send, now, &span, &mut token) },
            1
        );
        assert_eq!(token, 1);
        span.position = 3;
        span.count = 0;
        assert_eq!(
            unsafe { (api.submit_scheduled)(send, now, &span, &mut token) },
            1
        );
        assert_eq!(token, 2);
        assert_eq!(
            unsafe { (api.submit_scheduled)(send, now, &span, &mut token) },
            0
        );
        assert_eq!(token, 2);
        assert_eq!(
            remote_send
                .submit(now, deadline, 2, 10, false, &[0.25])
                .unwrap(),
            1
        );
        assert_eq!(unsafe { (api.pump)(station, now) }, 0);
        worker.turn(now).unwrap();
        let first = remote_recv.receive(now).unwrap();
        assert_eq!(
            (
                first.token,
                first.position,
                first.timestamp_ms,
                first.expires,
                first.reset
            ),
            (1, 2, u32::MAX, deadline, true)
        );
        assert_eq!(first.samples(), [0.5]);
        let end = remote_recv.receive(now).unwrap();
        assert_eq!((end.token, end.position, end.samples()), (2, 3, &[][..]));
        assert_eq!(unsafe { (api.pump)(station, now) }, 0);
        let mut result = MaybeUninit::<ScheduledV1>::uninit();
        assert_eq!(
            unsafe { (api.receive_scheduled)(recv, now, result.as_mut_ptr()) },
            1
        );
        let result = unsafe { result.assume_init() };
        assert_eq!(
            (
                result.token,
                result.position,
                result.timestamp_ms,
                result.count,
                result.samples[0]
            ),
            (1, 2, 10, 1, 0.25)
        );
        unsafe {
            (api.drop_scheduled_send)(send);
            (api.drop_scheduled_receive)(recv);
        }
    }
}
