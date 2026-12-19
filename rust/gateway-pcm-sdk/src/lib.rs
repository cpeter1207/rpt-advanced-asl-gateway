//! Protocol-neutral ownership of a versioned gateway PCM transport.
//!
//! Admission and conversion into controller source clocks are caller-owned.
//! No callback owns a descriptor or executes the pump, which belongs to the
//! control owner. No native source is linked or duplicated.
use libloading::{Library, Symbol};
mod callback;
pub use callback::{Clock, Registration};

use std::{
    io::{self, ErrorKind},
    mem::{MaybeUninit, size_of},
    os::fd::{AsRawFd, BorrowedFd},
    path::Path,
    ptr::NonNull,
    sync::Arc,
};

#[allow(non_camel_case_types, dead_code)]
mod abi {
    include!(concat!(env!("OUT_DIR"), "/pcm.rs"));
}
pub use abi::rptadv_pcm_grant_v1 as PcmGrant;
/// Maximum frames in one supported transport block.
pub const MAX_FRAMES: usize = abi::RPTADV_PCM_MAX_FRAMES as usize;
type Api = abi::rptadv_pcm_sdk_v1;
type Entry = unsafe extern "C" fn() -> *const Api;

struct Native {
    table: NonNull<Api>,
    advertised: usize,
    _library: Library,
}

// The returned table is immutable and valid while its Library is retained.
unsafe impl Send for Native {}
unsafe impl Sync for Native {}

impl Native {
    fn read_slot<T: Copy>(
        &self,
        offset: usize,
        field: fn(*const Api) -> *const Option<T>,
    ) -> Option<T> {
        let end = offset.checked_add(size_of::<Option<T>>())?;
        if end > self.advertised {
            return None;
        }
        // The exact field read lies wholly inside the versioned table.
        unsafe { field(self.table.as_ptr()).read() }
    }
}

macro_rules! slot {
    ($native:expr, $field:ident) => {
        $native.read_slot(std::mem::offset_of!(Api, $field), |table| unsafe {
            &raw const (*table).$field
        })
    };
}

mod release;
pub use release::{HardRelease, ReleaseSideband};
mod scheduled;
mod worker;
pub use scheduled::{ScheduledReceive, ScheduledSend, Span};
pub use worker::{Event, EventKind, Events, Lease};

/// One validated, immutable descriptor from the staged installed SDK.
#[derive(Clone)]
pub struct Sdk(Arc<Native>);

impl Sdk {
    /// Resolve only the released ABI's fixed entry; no native fallback.
    ///
    /// # Safety
    /// The caller supplies an installed or independently verified native DSO
    /// from the project. It must implement the published ABI for its lifetime.
    pub unsafe fn load_verified(path: &Path) -> io::Result<Self> {
        let library = unsafe { Library::new(path) }.map_err(io::Error::other)?;
        let entry: Symbol<'_, Entry> =
            unsafe { library.get(b"rptadv_gateway_pcm_v1\0") }.map_err(io::Error::other)?;
        let raw = NonNull::new(unsafe { entry() }.cast_mut()).ok_or(ErrorKind::InvalidData)?;
        // A newer header may describe appended slots not present on an
        // older provider. Access only each consumed slot's checked prefix.
        let advertised = unsafe { raw.cast::<usize>().as_ptr().read() };
        let native = Native {
            table: raw,
            advertised,
            _library: library,
        };
        if ([
            slot!(native, clock_ns).is_some(),
            slot!(native, offer).is_some(),
            slot!(native, confirm).is_some(),
            slot!(native, drop_offer).is_some(),
            slot!(native, pump).is_some(),
            slot!(native, drop_pump).is_some(),
            slot!(native, publish).is_some(),
            slot!(native, receive).is_some(),
            slot!(native, drop_audio).is_some(),
            slot!(native, audio_active).is_some(),
        ])
        .contains(&false)
        {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(Self(Arc::new(native)))
    }

    /// Require both optional timed-PCM slots before granting a timed route.
    pub fn require_timed_pcm(&self) -> io::Result<()> {
        if slot!(self.0, publish_received).is_some() && slot!(self.0, receive_with_origin).is_some()
        {
            Ok(())
        } else {
            Err(ErrorKind::Unsupported.into())
        }
    }

    /// Read the provider's monotonic clock on the control owner.
    pub fn now_ns(&self) -> u64 {
        let clock = slot!(self.0, clock_ns).unwrap();
        unsafe { clock() }
    }

    /// Borrow the trusted control descriptor only for offering the exact route.
    pub fn offer(&self, channel: BorrowedFd<'_>, grant: &PcmGrant) -> io::Result<Offer> {
        let offer = slot!(self.0, offer).unwrap();
        let pointer = unsafe { offer(channel.as_raw_fd(), grant) };
        Ok(Offer(Owned::new(
            self,
            pointer,
            slot!(self.0, drop_offer).unwrap(),
        )?))
    }
}

struct Owned<T> {
    sdk: Sdk,
    pointer: Option<NonNull<T>>,
    destroy: unsafe extern "C" fn(*mut T),
}

// The SDK explicitly permits moving exclusive opaque owners between threads;
// no one may call through a given pointer concurrently. Owned never shares a
// pointer, and the library Arc outlives every call and destruction.
unsafe impl<T> Send for Owned<T> {}

impl<T> Owned<T> {
    fn new(sdk: &Sdk, pointer: *mut T, destroy: unsafe extern "C" fn(*mut T)) -> io::Result<Self> {
        Ok(Self {
            sdk: sdk.clone(),
            pointer: Some(NonNull::new(pointer).ok_or(ErrorKind::InvalidData)?),
            destroy,
        })
    }

    fn as_raw(&self) -> *mut T {
        self.pointer.unwrap().as_ptr()
    }
}

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        if let Some(pointer) = self.pointer.take() {
            unsafe { (self.destroy)(pointer.as_ptr()) }
        }
    }
}

/// An exact offer that has not yet been acknowledged by the worker.
pub struct Offer(Owned<abi::rptadv_pcm_offer>);
/// The non-audio owner. It runs transport turns off the callback.
pub struct Pump(Owned<abi::rptadv_pcm_pump>);
/// The audio-callback side; reads and writes bounded queues, never sockets.
pub struct Audio(
    Owned<abi::rptadv_pcm_audio>,
    MaybeUninit<abi::rptadv_pcm_block_v1>,
);

impl Offer {
    /// Consumes the pending grant even if the installed SDK refuses it.
    pub fn confirm(mut self) -> io::Result<(Pump, Audio)> {
        let sdk = &self.0.sdk;
        let offer = self.0.pointer.take().unwrap();
        let mut out = MaybeUninit::<abi::rptadv_pcm_ends_v1>::uninit();
        let confirm = slot!(sdk.0, confirm).unwrap();
        if unsafe { confirm(offer.as_ptr(), out.as_mut_ptr()) } != 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        sdk.finish_ends(unsafe { out.assume_init() })
    }
}

impl Sdk {
    fn finish_ends(&self, out: abi::rptadv_pcm_ends_v1) -> io::Result<(Pump, Audio)> {
        let sdk = self;
        let pump = Owned::new(sdk, out.pump, slot!(sdk.0, drop_pump).unwrap());
        let audio = Owned::new(sdk, out.audio, slot!(sdk.0, drop_audio).unwrap());
        // Check both before returning so a partial native reply drops any
        // valid supplied owner and cannot leave a callback route alive.
        Ok((Pump(pump?), Audio(audio?, MaybeUninit::uninit())))
    }
}

impl Pump {
    /// Run one non-callback pump turn using the caller's monotonic reading.
    pub fn turn(&mut self, now: u64) -> io::Result<()> {
        let pump = slot!(self.0.sdk.0, pump).unwrap();
        let status = unsafe { pump(self.0.as_raw(), now) };
        if status == 0 {
            Ok(())
        } else {
            Err(ErrorKind::ConnectionAborted.into())
        }
    }
}

/// Lease expiry remains distinct from capture time and from sample position.
pub struct Block<'a>(&'a abi::rptadv_pcm_block_v1, Option<u64>);

impl Block<'_> {
    pub fn position(&self) -> u64 {
        self.0.position
    }
    pub fn expires(&self) -> u64 {
        self.0.expires
    }
    pub fn original_rx_ns(&self) -> Option<u64> {
        self.1
    }
    pub fn samples(&self) -> &[f32] {
        &self.0.samples[..self.0.count as usize]
    }
}

impl Audio {
    /// Publish exactly one bounded block. A full queue is not an error and
    /// never compresses the media timeline; the caller preserves positions.
    pub fn publish(&mut self, now: u64, position: u64, expires: u64, samples: &[f32]) -> bool {
        if samples.is_empty() || samples.len() > abi::RPTADV_PCM_MAX_FRAMES as usize {
            return false;
        }
        let publish = slot!(self.0.sdk.0, publish).unwrap();
        unsafe {
            publish(
                self.0.as_raw(),
                now,
                position,
                expires,
                samples.as_ptr(),
                samples.len() as u32,
            ) == 1
        }
    }

    /// Publish real worker PCM with its immutable original reception time.
    /// Requires matching timed-route capability, not just this DSO's slots.
    pub fn publish_received(
        &mut self,
        now: u64,
        position: u64,
        expires: u64,
        original_rx_ns: u64,
        samples: &[f32],
    ) -> io::Result<bool> {
        let publish = slot!(self.0.sdk.0, publish_received).ok_or(ErrorKind::Unsupported)?;
        if samples.is_empty() || samples.len() > abi::RPTADV_PCM_MAX_FRAMES as usize {
            return Err(ErrorKind::InvalidInput.into());
        }
        match unsafe {
            publish(
                self.0.as_raw(),
                now,
                position,
                expires,
                original_rx_ns,
                samples.as_ptr(),
                samples.len() as u32,
            )
        } {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ErrorKind::InvalidInput.into()),
        }
    }

    /// Read the next current block without blocking, allocation or clock I/O.
    pub fn receive(&mut self, now: u64) -> io::Result<Option<Block<'_>>> {
        let receive = slot!(self.0.sdk.0, receive).unwrap();
        let status = unsafe { receive(self.0.as_raw(), now, self.1.as_mut_ptr()) };
        self.checked_block(status, None)
    }

    /// Like receive, with original worker reception time when supplied.
    pub fn receive_with_origin(&mut self, now: u64) -> io::Result<Option<Block<'_>>> {
        let receive = slot!(self.0.sdk.0, receive_with_origin).ok_or(ErrorKind::Unsupported)?;
        let mut origin = 0;
        let status = unsafe { receive(self.0.as_raw(), now, self.1.as_mut_ptr(), &mut origin) };
        self.checked_block(status, (origin != 0).then_some(origin))
    }

    fn checked_block(
        &self,
        status: i32,
        original_rx_ns: Option<u64>,
    ) -> io::Result<Option<Block<'_>>> {
        match status {
            0 => Ok(None),
            1 => {
                let out = unsafe { self.1.assume_init_ref() };
                if out.count == 0 || out.count as usize > out.samples.len() {
                    return Err(ErrorKind::InvalidData.into());
                }
                Ok(Some(Block(out, original_rx_ns)))
            }
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    /// An expired or revoked route does not supply PCM or signaling authority.
    pub fn active(&self, now: u64) -> bool {
        let active = slot!(self.0.sdk.0, audio_active).unwrap();
        unsafe { active(self.0.as_raw(), now) == 1 }
    }
}
#[cfg(test)]
mod tests {
    use super::Sdk;
    use std::{fs::File, os::fd::AsFd, path::Path};

    #[test]
    fn installed_sdk_loads_but_does_not_consume_an_incompatible_descriptor() {
        let sdk = unsafe {
            Sdk::load_verified(Path::new(
                &std::env::var_os("RPTADV_GATEWAY_PCM_DSO").unwrap(),
            ))
        }
        .expect("versioned installed SDK");
        assert!(sdk.now_ns() > 0);
        let descriptor = File::open("/dev/null").unwrap();
        assert!(
            sdk.offer(
                descriptor.as_fd(),
                &super::PcmGrant {
                    station: [1; 16],
                    worker: [2; 16],
                    endpoint: [3; 16],
                    generation: 1,
                    downlink: 0,
                    uplink: 0,
                    expires: sdk.now_ns() + 1_000_000_000,
                    rate: 48_000
                }
            )
            .is_err()
        );
        assert!(
            descriptor.metadata().is_ok(),
            "offer is borrowing, not taking the fd"
        );
    }
}

#[cfg(test)]
mod appended_slots {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn baseline_provider_rejects_unavailable_worker_tail_without_consuming_fd() {
        let file =
            std::path::PathBuf::from(std::env::var_os("RPTADV_GATEWAY_PCM_TEST_DSOS").unwrap())
                .join("legacy.so");
        // SAFETY: tests explicitly bind the verified staged pre-extension DSO.
        let sdk = unsafe { Sdk::load_verified(Path::new(&file)).unwrap() };
        assert_eq!(
            sdk.require_worker().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            sdk.require_timed_pcm().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        let (station, _peer) = UnixStream::pair().unwrap();
        let grant = PcmGrant {
            station: [1; 16],
            worker: [2; 16],
            endpoint: [3; 16],
            generation: 1,
            downlink: 0,
            uplink: 0,
            expires: sdk.now_ns() + 1_000_000_000,
            rate: 48_000,
        };
        use std::os::fd::AsFd;
        assert!(matches!(sdk.accept_offer(station.as_fd(), &grant),
            Err(ref why) if why.kind()== ErrorKind::Unsupported));
        assert!(station.local_addr().is_ok());
    }
}

#[cfg(test)]
mod common_provider_acceptance {
    use super::*;
    use std::{os::fd::AsFd, os::unix::net::UnixStream};

    #[test]
    fn exact_common_provider_lease_and_bidirectional_pcm_survive_owner_split_without_fallback() {
        let file = std::env::var_os("RPTADV_GATEWAY_PCM_DSO").expect("verified common candidate");
        let file = std::fs::canonicalize(file).unwrap();
        // SAFETY: the runner independently authenticates the test candidate bytes.
        let sdk = unsafe { Sdk::load_verified(&file).unwrap() };
        eprintln!("opened gateway PCM provider ELF: {}", file.display());
        sdk.require_worker().unwrap();
        let now = sdk.now_ns();
        let grant = PcmGrant {
            station: [1; 16],
            worker: [2; 16],
            endpoint: [3; 16],
            generation: 3,
            downlink: 11,
            uplink: 17,
            expires: now + 2_000_000_000,
            rate: 48_000,
        };
        let (station, worker) = UnixStream::pair().unwrap();
        assert!(matches!(sdk.accept_offer(worker.as_fd(), &grant),
            Err(ref e) if e.kind()==ErrorKind::WouldBlock));
        let offered = sdk.offer(station.as_fd(), &grant).unwrap();
        let (mut wp, mut wa) = sdk.accept_offer(worker.as_fd(), &grant).unwrap();
        let (mut sp, mut sa) = offered.confirm().unwrap();
        let lease = wp.claim_lease(&mut wa).unwrap();
        assert_eq!(lease.expires(), grant.expires);
        let mut we = wp.open_events().unwrap();
        let mut se = sp.open_events().unwrap();
        let e = Event {
            kind: EventKind::Digit(b'4'),
            token: 50,
            expires: grant.expires,
        };
        assert!(se.send(now, e).unwrap());
        let key = Event {
            kind: EventKind::RemoteKey(true),
            token: 51,
            expires: grant.expires,
        };
        assert!(we.send(now, key).unwrap());
        // Every owner keeps the exact DSO alive; no caller retains Sdk.
        drop(sdk);
        assert!(sa.publish(now, 11, grant.expires, &[0.25]));
        assert!(wa.publish(now, 17, grant.expires, &[-0.5]));
        sp.turn(now).unwrap();
        wp.turn(now).unwrap();
        sp.turn(now).unwrap();
        let down = wa.receive(now).unwrap().unwrap();
        assert_eq!(
            (down.position(), down.expires(), down.samples()),
            (11, grant.expires, &[0.25][..])
        );
        let up = sa.receive(now).unwrap().unwrap();
        assert_eq!(
            (up.position(), up.expires(), up.samples()),
            (17, grant.expires, &[-0.5][..])
        );
        assert_eq!(we.receive(now).unwrap(), Some(e));
        assert_eq!(se.receive(now).unwrap(), Some(key));
        let mut ahead = sp.open_scheduled_send().unwrap();
        let mut decoded = wp.open_scheduled_receive().unwrap();
        assert!(decoded.receive(now).unwrap().is_none());
        let z = ahead
            .submit(
                now,
                Span {
                    position: 12,
                    expires: grant.expires,
                    timestamp_ms: u32::MAX,
                    reset: true,
                    samples: &[0.0],
                },
            )
            .unwrap()
            .unwrap();
        let end = ahead
            .submit(
                now,
                Span {
                    position: 13,
                    expires: grant.expires,
                    timestamp_ms: 0,
                    reset: false,
                    samples: &[],
                },
            )
            .unwrap()
            .unwrap();
        sp.turn(now).unwrap();
        wp.turn(now).unwrap();
        let (got, silence) = decoded.receive(now).unwrap().unwrap();
        assert_eq!(
            (
                got,
                silence.position,
                silence.timestamp_ms,
                silence.reset,
                silence.samples
            ),
            (z, 12, u32::MAX, true, &[0.0][..])
        );
        let (got, closed) = decoded.receive(now).unwrap().unwrap();
        assert_eq!(
            (
                got,
                closed.position,
                closed.timestamp_ms,
                closed.reset,
                closed.samples
            ),
            (end, 13, 0, false, &[][..])
        );
        assert!(wp.turn(grant.expires).is_err());
        assert!(!wa.active(grant.expires));
        drop(wp);
        assert_eq!(lease.expires(), 0);
    }
}
