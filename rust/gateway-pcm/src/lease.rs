//! One control-plane renewal capability per local side of an attachment.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

struct Authority {
    original: Grant,
    expires: AtomicU64,
}

/// Cloneable only by the trusted owner. A PCM frame cannot renew a grant.
#[derive(Clone)]
pub struct Lease(Arc<Authority>);

impl Lease {
    pub(super) fn new(mut grant: Grant, kind: u8) -> Self {
        // The station uses reversed local cursors. Bind renewal to the
        // canonical attachment origins, even after both cursors advance.
        if kind == 4 {
            std::mem::swap(&mut grant.downlink, &mut grant.uplink);
        }
        Self(Arc::new(Authority {
            expires: AtomicU64::new(grant.expires),
            original: grant,
        }))
    }

    /// Current monotonic deadline in nanoseconds, or zero after revocation.
    pub fn expires(&self) -> u64 {
        self.0.expires.load(Ordering::Acquire)
    }

    /// Extend only after authenticating the same grant on the control channel.
    /// Existing packets, events and queued submissions keep their original age.
    pub fn renew(&self, now: u64, next: &Grant) -> io::Result<()> {
        let mut identity = next.clone();
        identity.expires = self.0.original.expires;
        let current = now_ns();
        if identity != self.0.original
            || next.expires > now.min(current).saturating_add(600_000_000_000)
        {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let observed = now.max(current);
        self.0
            .expires
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |end| {
                (observed < end && next.expires > end).then_some(next.expires)
            })
            .map(|_| ())
            .map_err(|_| ErrorKind::PermissionDenied.into())
    }
}

impl Worker {
    /// Claim once for the matching queue before starting this worker.
    /// Negotiate and confirm the extension independently on both peers.
    pub fn renewal(&mut self, audio: &mut Audio) -> io::Result<Lease> {
        if self.renewal_claimed || !Arc::ptr_eq(&self.lease.0, &audio.lease.0) {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.renewal_claimed = true;
        Ok(self.lease.clone())
    }
}

// Either owner ending invalidates all outstanding renewal handles. Atomic
// update cannot overwrite zero even if the final grant races teardown.
impl Drop for Worker {
    fn drop(&mut self) {
        self.lease.0.expires.store(0, Ordering::Release);
    }
}
impl Drop for Audio {
    fn drop(&mut self) {
        self.lease.0.expires.store(0, Ordering::Release);
    }
}
