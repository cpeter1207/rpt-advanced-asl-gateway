//! Optional event records for an established endpoint. No event carries PCM
//! or changes source position, and no additional socket is needed.
use super::*;

/// Scalar operations authorized by the negotiated endpoint profile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Actual provider acceptance (true) or retirement (false).
    Audio(bool),
    /// One completed ASCII DTMF symbol.
    Digit(u8),
    /// Provider acceptance of the corresponding digit.
    DigitReceipt(bool),
    /// A remote radio key transition. Never authorizes local transmission.
    Key(bool),
}

impl Kind {
    pub(super) fn encode(self) -> [u8; 3] {
        match self {
            Self::Audio(ok) => [0, 0, ok as u8],
            Self::Digit(symbol) => [1, 0, symbol],
            Self::DigitReceipt(ok) => [2, 0, ok as u8],
            Self::Key(on) => [3, 0, on as u8],
        }
    }
    pub(super) fn decode(bytes: &[u8], downlink: bool) -> Option<Self> {
        match *bytes {
            [1, 0, d @ (b'0'..=b'9' | b'A'..=b'D' | b'*' | b'#')] => Some(Self::Digit(d)),
            [0, 0, x @ 0..=1] if !downlink => Some(Self::Audio(x == 1)),
            [2, 0, x @ 0..=1] if !downlink => Some(Self::DigitReceipt(x == 1)),
            [3, 0, x @ 0..=1] if !downlink => Some(Self::Key(x == 1)),
            _ => None,
        }
    }
}

/// Bound to this attachment's grant, including on retransmission or delay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event {
    /// Completed native action or its disposition.
    pub kind: Kind,
    /// Audio position, or the strictly increasing digit or radio sequence.
    pub token: u64,
    /// Original absolute monotonic deadline in nanoseconds.
    pub expires: u64,
}

/// Callback side of a bounded event exchange. Only the PCM task performs I/O.
pub struct Events {
    incoming: Consumer<Event>,
    outgoing: Producer<Event>,
    downlink: bool,
    lease: Lease,
}

impl Events {
    /// Return false without waiting when credit or authorization has elapsed.
    pub fn send(&mut self, now: u64, event: Event) -> bool {
        now < event.expires
            && event.expires <= self.lease.expires()
            && Kind::decode(&event.kind.encode(), self.downlink).is_some()
            && self.outgoing.push(event).is_ok()
    }
    /// Retire stale events before they reach a potentially delayed consumer.
    pub fn receive(&mut self, now: u64) -> Option<Event> {
        if self.lease.expires() == 0 {
            return None;
        }
        (0..SLOTS).find_map(|_| self.incoming.pop().ok().filter(|e| now < e.expires))
    }
}

pub(super) struct Signals {
    incoming: Producer<Event>,
    outgoing: Consumer<Event>,
    lease: Lease,
    seen: [Option<u64>; 4],
}

impl Worker {
    /// Enable once, after control negotiation and before running the owner.
    pub fn events(&mut self) -> io::Result<Events> {
        if self.events.is_some() {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let (incoming, rx) = RingBuffer::new(SLOTS);
        let (tx, outgoing) = RingBuffer::new(SLOTS);
        self.events = Some(Signals {
            incoming,
            outgoing,
            lease: self.lease.clone(),
            seen: [None; 4],
        });
        Ok(Events {
            incoming: rx,
            outgoing: tx,
            downlink: self.header[4] == 4,
            lease: self.lease.clone(),
        })
    }
}

impl Signals {
    pub(super) fn accept(&mut self, now: u64, header: &[u8; HEADER], bytes: &[u8]) {
        if bytes[..4] != header[..4] || bytes[4] != header[4] + 2 || bytes[8..64] != header[8..64] {
            return;
        }
        let Some(kind) = Kind::decode(&bytes[5..8], bytes[4] == 5) else {
            return;
        };
        let token = u64::from_be_bytes(bytes[64..72].try_into().unwrap());
        let expires = u64::from_be_bytes(bytes[72..80].try_into().unwrap());
        let last = &mut self.seen[bytes[5] as usize];
        if expires > self.lease.expires() || last.is_some_and(|n| token <= n) {
            return;
        }
        *last = Some(token);
        if now < expires {
            let _ = self.incoming.push(Event {
                kind,
                token,
                expires,
            });
        }
    }
    pub(super) fn flush(
        &mut self,
        now: u64,
        header: &[u8; HEADER],
        socket: &OwnedFd,
    ) -> io::Result<()> {
        let mut wire = *header;
        wire[4] = 9 - header[4];
        for _ in 0..SLOTS {
            let Ok(event) = self.outgoing.pop() else {
                break;
            };
            if now >= event.expires {
                continue;
            }
            wire[5..8].copy_from_slice(&event.kind.encode());
            wire[64..72].copy_from_slice(&event.token.to_be_bytes());
            wire[72..80].copy_from_slice(&event.expires.to_be_bytes());
            match send(socket, &wire, SendFlags::DONTWAIT | SendFlags::NOSIGNAL) {
                Ok(_) => {}
                Err(Errno::AGAIN) => break,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}
