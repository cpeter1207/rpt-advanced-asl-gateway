//! Worker-side ownership glue for the same common PCM library.
use super::{Api, Audio, Owned, PcmGrant, Pump, Sdk, abi};
use std::{
    io::{self, ErrorKind},
    mem::MaybeUninit,
    os::fd::{AsRawFd, BorrowedFd},
    sync::Arc,
};

impl Sdk {
    /// Assert the worker-side common transport is complete before accepting
    /// an account. The earlier station-only prefix never serves as a fallback.
    pub fn require_worker(&self) -> io::Result<()> {
        if [
            slot!(self.0, accept_offer).is_some(),
            slot!(self.0, lease_expires).is_some(),
            slot!(self.0, claim_lease).is_some(),
            slot!(self.0, renew).is_some(),
            slot!(self.0, drop_lease).is_some(),
            slot!(self.0, open_events).is_some(),
            slot!(self.0, send_event).is_some(),
            slot!(self.0, receive_event).is_some(),
            slot!(self.0, drop_events).is_some(),
        ]
        .contains(&false)
        {
            return Err(ErrorKind::Unsupported.into());
        }
        Ok(())
    }

    /// Accept a descriptor from the trusted, nonblocking control channel.
    /// An idle channel returns WouldBlock before consuming anything; the
    /// caller owns readiness and the overall control-plane deadline.
    pub fn accept_offer(
        &self,
        channel: BorrowedFd<'_>,
        grant: &PcmGrant,
    ) -> io::Result<(Pump, Audio)> {
        let accept = slot!(self.0, accept_offer).ok_or(ErrorKind::Unsupported)?;
        let mut out = MaybeUninit::<abi::rptadv_pcm_ends_v1>::uninit();
        // SAFETY: the descriptor and immutable grant are borrowed and the
        // complete out value is initialized only for success (1).
        match unsafe { accept(channel.as_raw_fd(), grant, out.as_mut_ptr()) } {
            0 => Err(ErrorKind::WouldBlock.into()),
            1 => self.finish_ends(unsafe { out.assume_init() }),
            -2 => Err(ErrorKind::PermissionDenied.into()),
            -3 => Err(ErrorKind::InvalidInput.into()),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
}

impl Pump {
    /// Claim the optional bounded events half once during negotiated setup.
    pub fn open_events(&mut self) -> io::Result<Events> {
        let sdk = &self.0.sdk;
        let open = slot!(sdk.0, open_events).ok_or(ErrorKind::Unsupported)?;
        let send = slot!(sdk.0, send_event).ok_or(ErrorKind::Unsupported)?;
        let receive = slot!(sdk.0, receive_event).ok_or(ErrorKind::Unsupported)?;
        let drop_events = slot!(sdk.0, drop_events).ok_or(ErrorKind::Unsupported)?;
        // SAFETY: only this Pump owns the native transport.
        let events = unsafe { open(self.0.as_raw()) };
        Ok(Events {
            owner: Owned::new(sdk, events, drop_events)?,
            send,
            receive,
        })
    }

    /// Claim the single shared renewal capability for matching audio queues.
    pub fn claim_lease(&mut self, audio: &mut Audio) -> io::Result<Lease> {
        let sdk = &self.0.sdk;
        if !Arc::ptr_eq(&sdk.0, &audio.0.sdk.0) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let claim = slot!(sdk.0, claim_lease).ok_or(ErrorKind::Unsupported)?;
        let expires = slot!(sdk.0, lease_expires).ok_or(ErrorKind::Unsupported)?;
        let renew = slot!(sdk.0, renew).ok_or(ErrorKind::Unsupported)?;
        let drop_lease = slot!(sdk.0, drop_lease).ok_or(ErrorKind::Unsupported)?;
        // SAFETY: both private handles belong exclusively to this caller
        // during setup. The native implementation checks exact grant match.
        let lease = unsafe { claim(self.0.as_raw(), audio.0.as_raw()) };
        Ok(Lease(Arc::new(LeaseState {
            owner: Owned::new(sdk, lease, drop_lease)?,
            expires,
            renew,
        })))
    }
}

struct LeaseState {
    owner: Owned<abi::rptadv_pcm_lease>,
    expires: unsafe extern "C" fn(*const abi::rptadv_pcm_lease) -> u64,
    renew: unsafe extern "C" fn(*const abi::rptadv_pcm_lease, u64, *const PcmGrant) -> i32,
}

// The common ABI permits concurrent lease reads and renewals: the provider
// maintains one atomic deadline, does not mutate the grant, and guarantees
// revocation cannot be reversed. Arc retains the native handle during calls.
unsafe impl Sync for LeaseState {}

/// The deadline starts after admission and cannot be revived after teardown.
#[derive(Clone)]
pub struct Lease(Arc<LeaseState>);

impl Lease {
    /// Read the negotiated monotonic deadline without allocation or I/O.
    pub fn expires(&self) -> u64 {
        unsafe { (self.0.expires)(self.0.owner.as_raw()) }
    }

    /// Extend only after separately authenticating the same peer's grant.
    pub fn renew(&self, now: u64, grant: &PcmGrant) -> io::Result<()> {
        if unsafe { (self.0.renew)(self.0.owner.as_raw(), now, grant) } == 0 {
            Ok(())
        } else {
            Err(ErrorKind::PermissionDenied.into())
        }
    }
}

/// Typed callback events with no implication of local transmit authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    Audio(bool),
    Digit(u8),
    DigitReceipt(bool),
    RemoteKey(bool),
}

/// The token and expiry remain bound to one event for this route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    pub kind: EventKind,
    pub token: u64,
    pub expires: u64,
}

impl Event {
    fn to_abi(self) -> abi::rptadv_pcm_event_v1 {
        let (tag, value) = match self.kind {
            EventKind::Audio(ok) => (0, u8::from(ok)),
            EventKind::Digit(symbol) => (1, symbol),
            EventKind::DigitReceipt(ok) => (2, u8::from(ok)),
            EventKind::RemoteKey(active) => (3, u8::from(active)),
        };
        abi::rptadv_pcm_event_v1 {
            tag,
            value,
            token: self.token,
            expires: self.expires,
        }
    }

    fn from_abi(event: abi::rptadv_pcm_event_v1) -> io::Result<Self> {
        let kind = match (event.tag, event.value) {
            (0, value @ 0..=1) => EventKind::Audio(value != 0),
            (1, symbol @ (b'0'..=b'9' | b'A'..=b'D' | b'*' | b'#')) => EventKind::Digit(symbol),
            (2, value @ 0..=1) => EventKind::DigitReceipt(value != 0),
            (3, value @ 0..=1) => EventKind::RemoteKey(value != 0),
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        Ok(Self {
            kind,
            token: event.token,
            expires: event.expires,
        })
    }
}

/// Exclusive callback owner for a negotiated event queue.
pub struct Events {
    owner: Owned<abi::rptadv_pcm_events>,
    send: unsafe extern "C" fn(
        *mut abi::rptadv_pcm_events,
        u64,
        *const abi::rptadv_pcm_event_v1,
    ) -> i32,
    receive: unsafe extern "C" fn(
        *mut abi::rptadv_pcm_events,
        u64,
        *mut abi::rptadv_pcm_event_v1,
    ) -> i32,
}

impl Events {
    /// Queue without blocking; false indicates no current credit.
    pub fn send(&mut self, now: u64, event: Event) -> io::Result<bool> {
        let event = event.to_abi();
        match unsafe { (self.send)(self.owner.as_raw(), now, &event) } {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ErrorKind::InvalidInput.into()),
        }
    }

    /// Receive one current event without allocating or touching sockets.
    pub fn receive(&mut self, now: u64) -> io::Result<Option<Event>> {
        let mut out = MaybeUninit::<abi::rptadv_pcm_event_v1>::uninit();
        match unsafe { (self.receive)(self.owner.as_raw(), now, out.as_mut_ptr()) } {
            0 => Ok(None),
            1 => Event::from_abi(unsafe { out.assume_init() }).map(Some),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_events_retain_native_token_expiry_and_direction_neutral_kind() {
        for kind in [
            EventKind::Audio(false),
            EventKind::Audio(true),
            EventKind::Digit(b'#'),
            EventKind::DigitReceipt(false),
            EventKind::DigitReceipt(true),
            EventKind::RemoteKey(false),
            EventKind::RemoteKey(true),
        ] {
            let event = Event {
                kind,
                token: 100,
                expires: 940,
            };
            assert_eq!(Event::from_abi(event.to_abi()).unwrap(), event);
        }
        for (tag, value) in [(4, 0), (0, 2), (1, b'e'), (2, 254), (3, 2)] {
            assert!(
                Event::from_abi(abi::rptadv_pcm_event_v1 {
                    tag,
                    value,
                    token: 0,
                    expires: 0
                })
                .is_err()
            );
        }
    }
}
