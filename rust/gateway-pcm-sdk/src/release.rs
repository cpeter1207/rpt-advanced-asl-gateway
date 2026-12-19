//! The ordered hard-release stream is independent of PCM ring backpressure.
use super::{Native, Sdk, abi};
use libloading::Symbol;
use std::{
    io::{self, ErrorKind},
    mem::{MaybeUninit, size_of},
    os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd},
    sync::Arc,
};

type Api = abi::rptadv_pcm_sideband_v1;
type Entry = unsafe extern "C" fn() -> *const Api;
type Offer = unsafe extern "C" fn(i32, i32) -> i32;
type Take = unsafe extern "C" fn(i32, *mut i32) -> i32;

/// A negotiated descriptor helper, retained as long as its installed DSO.
pub struct ReleaseSideband {
    _native: Arc<Native>,
    offer: Offer,
    take: Take,
}

impl Sdk {
    /// Refuse an installed SDK without the exact required ancillary slots.
    pub fn require_release_sideband(&self) -> io::Result<ReleaseSideband> {
        let unsupported = || io::Error::from(ErrorKind::Unsupported);
        let entry: Symbol<'_, Entry> =
            unsafe { self.0._library.get(b"rptadv_gateway_pcm_sideband_v1\0") }
                .map_err(|_| unsupported())?;
        let api = unsafe { entry() };
        if api.is_null() || unsafe { api.cast::<usize>().read() } < size_of::<Api>() {
            return Err(unsupported());
        }
        let api = unsafe { &*api };
        Ok(ReleaseSideband {
            _native: Arc::clone(&self.0),
            offer: api.offer_release.ok_or_else(unsupported)?,
            take: api.take_release.ok_or_else(unsupported)?,
        })
    }
}

fn result(status: i32) -> io::Result<()> {
    match status {
        0 => Ok(()),
        -2 => Err(ErrorKind::WouldBlock.into()),
        _ => Err(ErrorKind::InvalidData.into()),
    }
}

impl ReleaseSideband {
    /// The caller must already authenticate the parent, negotiate the child,
    /// and supply an already connected Unix stream endpoint as the child.
    pub fn offer(&self, control: BorrowedFd<'_>, child: BorrowedFd<'_>) -> io::Result<()> {
        result(unsafe { (self.offer)(control.as_raw_fd(), child.as_raw_fd()) })
    }

    /// Validate ancillary framing and Unix stream socket type, not connectedness.
    /// The caller remains responsible for authenticating the peer and lease.
    pub fn take(&self, control: BorrowedFd<'_>) -> io::Result<OwnedFd> {
        let mut out = MaybeUninit::uninit();
        result(unsafe { (self.take)(control.as_raw_fd(), out.as_mut_ptr()) })?;
        Ok(unsafe { OwnedFd::from_raw_fd(out.assume_init()) })
    }
}

/// A hard release on its already exact-generation authenticated attachment.
/// Both floors are inclusive for old key tokens and exclusive for old PCM.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HardRelease {
    pub serial: u64,
    pub key_floor: u64,
    pub pcm_floor: u64,
}

impl HardRelease {
    pub const LEN: usize = 24;

    pub fn encode(self) -> [u8; Self::LEN] {
        let mut wire = [0; Self::LEN];
        wire[..8].copy_from_slice(&self.serial.to_be_bytes());
        wire[8..16].copy_from_slice(&self.key_floor.to_be_bytes());
        wire[16..].copy_from_slice(&self.pcm_floor.to_be_bytes());
        wire
    }

    pub fn decode(wire: [u8; Self::LEN]) -> Option<Self> {
        let serial = u64::from_be_bytes(wire[..8].try_into().unwrap());
        (serial != 0).then(|| Self {
            serial,
            key_floor: u64::from_be_bytes(wire[8..16].try_into().unwrap()),
            pcm_floor: u64::from_be_bytes(wire[16..].try_into().unwrap()),
        })
    }
}

#[cfg(test)]
#[test]
fn hard_release_has_fixed_ordered_attachment_record() {
    let record = HardRelease {
        serial: 2,
        key_floor: 3,
        pcm_floor: 7,
    };
    assert_eq!(HardRelease::decode(record.encode()), Some(record));
    assert_eq!(HardRelease::decode([0; 24]), None);
}

#[cfg(test)]
#[test]
fn incomplete_release_extensions_do_not_change_base_pcm_availability() {
    let fixtures =
        std::path::PathBuf::from(std::env::var_os("RPTADV_GATEWAY_PCM_TEST_DSOS").unwrap());
    for filename in [
        "legacy.so",
        "release-NULL.so",
        "release-SHORT.so",
        "release-NO_OFFER.so",
        "release-NO_TAKE.so",
    ] {
        let sdk = unsafe { Sdk::load_verified(&fixtures.join(filename)) }.unwrap();
        assert_eq!(sdk.now_ns(), 10);
        assert!(matches!(
            sdk.require_release_sideband(),
            Err(error) if error.kind() == ErrorKind::Unsupported
        ));
    }
}
