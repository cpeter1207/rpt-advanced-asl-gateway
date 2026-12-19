//! One station-authorized PCM attachment. Only the owner task touches the socket.
mod events;
mod lease;
pub use lease::Lease;
mod scheduled;
mod sdk;
pub use scheduled::{ScheduledReceiver, ScheduledSender, Submission};
mod transfer;
pub use events::{Event, Events, Kind};
use rtrb::{Consumer, Producer, RingBuffer};
use rustix::{
    io::Errno,
    net::{
        AddressFamily, RecvFlags, SendFlags, SocketType, recv, send,
        sockopt::{set_socket_send_buffer_size, socket_domain, socket_peercred, socket_type},
    },
    time::{ClockId, clock_gettime},
};
use std::{
    io::{self, ErrorKind},
    os::fd::OwnedFd,
    time::Duration,
};
pub use transfer::{Offer, offer_descriptor, require_stream_descriptor, take_descriptor};
use uuid::Uuid;

const SLOTS: usize = 2;
const HEADER: usize = 80;
const ORIGINAL_RX: u8 = 2;
const ORIGINAL_RX_LEN: usize = std::mem::size_of::<u64>();
const PACKET: usize = HEADER + FRAMES * 4;
/// Capacity, not a required callback size. A larger span needs multiple blocks.
pub const FRAMES: usize = 960;

/// Read Linux CLOCK_MONOTONIC on control or network work only. Audio callbacks
/// use the corresponding timestamp supplied by their existing sample clock.
pub fn now_ns() -> u64 {
    let time = clock_gettime(ClockId::Monotonic);
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

/// Trusted control-plane decision, independent of the data received on this fd.
#[derive(Clone, PartialEq, Eq)]
pub struct Grant {
    /// Station generation, worker incarnation and one admitted endpoint.
    pub station: Uuid,
    /// New for each worker process.
    pub worker: Uuid,
    /// Never reused between attachments.
    pub endpoint: Uuid,
    /// Nonzero endpoint generation at the station.
    pub generation: u64,
    /// First station sample at the negotiated rate after station conversion.
    pub downlink: u64,
    /// First peer sample at the negotiated source rate.
    pub uplink: u64,
    /// Rate in Hz for both directions. The station owns conversion.
    pub rate: u32,
    /// Absolute monotonic deadline in nanoseconds.
    pub expires: u64,
}

/// Mono samples retaining their original position and expiry through the queue.
pub struct Block {
    /// Inclusive origin in the direction's sample domain.
    pub position: u64,
    /// Exclusive monotonic deadline in nanoseconds.
    pub expires: u64,
    original_rx_ns: u64,
    frames: usize,
    pcm: [f32; FRAMES],
}

impl Block {
    /// Original receiver-local monotonic time, never the publication time.
    pub fn original_rx_ns(&self) -> Option<u64> {
        (self.original_rx_ns != 0).then_some(self.original_rx_ns)
    }

    /// Only the represented samples, with no padding.
    pub fn samples(&self) -> &[f32] {
        &self.pcm[..self.frames]
    }
}

/// Lock-free callback side. No socket, clock reads, allocation or task wakeups.
pub struct Audio {
    incoming: Consumer<Block>,
    outgoing: Producer<Block>,
    next: u64,
    lease: Lease,
    can_publish_received: bool,
}

impl Audio {
    /// Drop the newest block under backpressure. A subsequent block retains its
    /// true start, so losing a span cannot compress the source timeline.
    pub fn publish(&mut self, now: u64, position: u64, expires: u64, samples: &[f32]) -> bool {
        self.publish_block(now, position, expires, 0, samples)
    }

    /// Publish worker ingress with immutable original receive time. Use only on
    /// a grant whose station has negotiated support for timed worker PCM.
    pub fn publish_received(
        &mut self,
        now: u64,
        position: u64,
        expires: u64,
        original_rx_ns: u64,
        samples: &[f32],
    ) -> bool {
        self.can_publish_received
            && original_rx_ns != 0
            && original_rx_ns <= now
            && original_rx_ns < expires
            && self.publish_block(now, position, expires, original_rx_ns, samples)
    }

    fn publish_block(
        &mut self,
        now: u64,
        position: u64,
        expires: u64,
        original_rx_ns: u64,
        samples: &[f32],
    ) -> bool {
        let Some(end) = position.checked_add(samples.len() as u64) else {
            return false;
        };
        if !self.active(now)
            || position < self.next
            || now >= expires
            || expires > self.lease.expires()
            || !(1..=FRAMES).contains(&samples.len())
            || !samples.iter().all(|x| x.is_finite())
        {
            return false;
        }
        self.next = end;
        let mut block = Block {
            position,
            expires,
            original_rx_ns,
            frames: samples.len(),
            pcm: [0.; FRAMES],
        };
        block.pcm[..samples.len()].copy_from_slice(samples);
        self.outgoing.push(block).is_ok()
    }

    /// Never drain a revoked owner's queued data into a subsequent attachment.
    pub fn receive(&mut self, now: u64) -> Option<Block> {
        for _ in 0..SLOTS {
            let block = self.incoming.pop().ok()?;
            if self.active(now) && now < block.expires {
                return Some(block);
            }
        }
        None
    }

    /// The opposite queue ends belong exclusively to the authorization task.
    pub fn active(&self, now: u64) -> bool {
        now < self.lease.expires()
    }
}

/// Per-endpoint asynchronous owner. Drop it on grant withdrawal or control loss.
pub struct Worker {
    socket: OwnedFd,
    incoming: Producer<Block>,
    outgoing: Consumer<Block>,
    header: [u8; HEADER],
    grant: Grant,
    lease: Lease,
    renewal_claimed: bool,
    events: Option<events::Signals>,
    scheduled_tx: Option<Consumer<Submission>>,
    scheduled_rx: Option<scheduled::Incoming>,
}

impl Grant {
    fn handshake(&self) -> [u8; HEADER + 12] {
        let mut hello = [0; HEADER + 12];
        hello[..5].copy_from_slice(b"PCM1\x01");
        hello[8..24].copy_from_slice(self.station.as_bytes());
        hello[24..40].copy_from_slice(self.worker.as_bytes());
        hello[40..56].copy_from_slice(self.endpoint.as_bytes());
        hello[56..64].copy_from_slice(&self.generation.to_be_bytes());
        hello[64..72].copy_from_slice(&self.downlink.to_be_bytes());
        hello[72..80].copy_from_slice(&self.expires.to_be_bytes());
        hello[80..88].copy_from_slice(&self.uplink.to_be_bytes());
        hello[88..].copy_from_slice(&self.rate.to_be_bytes());
        hello
    }
}

fn check(socket: &OwnedFd, hello: [u8; HEADER + 12]) -> io::Result<()> {
    let mut input = [0; HEADER + 12];
    let (_, length) = recv(
        socket,
        &mut input[..],
        RecvFlags::TRUNC | RecvFlags::DONTWAIT,
    )?;
    if (length, input) != (hello.len(), hello) {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(())
}

impl Worker {
    /// The station queues one attach record before handing off its descriptor.
    /// Verify the control peer's kernel identity and acknowledge that exact
    /// grant before making either queue available.
    pub fn attach(socket: OwnedFd, uid: u32, pid: i32, grant: Grant) -> io::Result<(Self, Audio)> {
        Self::verify_peer(&socket, uid, pid)?;
        if !Self::valid_grant(&grant) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let acknowledgment = Self::checked_offer(&socket, &grant)?;
        Self::attach_verified(socket, grant, acknowledgment)
    }

    fn verify_peer(socket: &OwnedFd, uid: u32, pid: i32) -> io::Result<()> {
        if (socket_domain(socket)?, socket_type(socket)?)
            != (AddressFamily::UNIX, SocketType::SEQPACKET)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let peer = socket_peercred(socket)?;
        if (peer.uid.as_raw(), peer.pid.as_raw_nonzero().get()) != (uid, pid) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    fn valid_grant(grant: &Grant) -> bool {
        ![grant.station, grant.worker, grant.endpoint].contains(&Uuid::nil())
            && grant.generation != 0
            && (8000..=48000).contains(&grant.rate)
            && now_ns() < grant.expires
    }

    fn checked_offer(socket: &OwnedFd, grant: &Grant) -> io::Result<[u8; HEADER + 12]> {
        let mut hello = grant.handshake();
        check(socket, hello)?;
        hello[4] = 2;
        Ok(hello)
    }

    fn attach_verified(
        socket: OwnedFd,
        grant: Grant,
        acknowledgment: [u8; HEADER + 12],
    ) -> io::Result<(Self, Audio)> {
        send(
            &socket,
            &acknowledgment,
            SendFlags::DONTWAIT | SendFlags::NOSIGNAL,
        )?;
        Self::new(socket, grant, 3)
    }

    fn new(socket: OwnedFd, grant: Grant, kind: u8) -> io::Result<(Self, Audio)> {
        set_socket_send_buffer_size(&socket, PACKET * SLOTS)?;
        let mut header: [u8; HEADER] = grant.handshake()[..HEADER].try_into().unwrap();
        header[4] = kind;
        let (incoming, rx) = RingBuffer::new(SLOTS);
        let (tx, outgoing) = RingBuffer::new(SLOTS);
        let lease = Lease::new(grant.clone(), kind);
        let audio = Audio {
            incoming: rx,
            outgoing: tx,
            next: grant.uplink,
            lease: lease.clone(),
            can_publish_received: kind == 3,
        };
        Ok((
            Self {
                socket,
                incoming,
                outgoing,
                header,
                grant,
                lease,
                renewal_claimed: false,
                events: None,
                scheduled_tx: None,
                scheduled_rx: None,
            },
            audio,
        ))
    }

    /// Run on the shared non-audio executor. Bound both directions per wake.
    pub async fn run(mut self) -> io::Result<()> {
        loop {
            self.turn(now_ns())?;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn turn(&mut self, now: u64) -> io::Result<()> {
        if now >= self.lease.expires() {
            return Err(ErrorKind::NotConnected.into());
        }
        if self
            .scheduled_tx
            .as_ref()
            .is_some_and(Consumer::is_abandoned)
            || self
                .scheduled_rx
                .as_ref()
                .is_some_and(|rx| rx.queue.is_abandoned())
        {
            return Err(ErrorKind::NotConnected.into());
        }
        let mut bytes = [0; PACKET + scheduled::EXTRA];
        for _ in 0..SLOTS {
            // Leave the next sequenced record in the kernel on backpressure.
            if self
                .scheduled_rx
                .as_ref()
                .is_some_and(|rx| rx.queue.slots() == 0)
            {
                break;
            }
            match recv(
                &self.socket,
                &mut bytes[..],
                RecvFlags::DONTWAIT | RecvFlags::TRUNC,
            ) {
                Err(Errno::AGAIN) => break,
                Err(error) => return Err(error.into()),
                Ok((_, 0)) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok((_, HEADER)) if self.events.is_some() => {
                    self.events
                        .as_mut()
                        .unwrap()
                        .accept(now, &self.header, &bytes);
                }
                Ok((_, size)) if self.scheduled_rx.is_some() => {
                    self.receive_scheduled(now, &bytes[..], size)
                }
                Ok((_, size)) => self.accept(now, &bytes[..], size),
            }
        }
        if let Some(signals) = &mut self.events {
            signals.flush(now, &self.header, &self.socket)?;
        }
        if self.scheduled_tx.is_some() {
            return self.flush_scheduled(now, &mut bytes);
        }
        for _ in 0..SLOTS {
            let Ok(block) = self.outgoing.pop() else {
                break;
            };
            if now >= block.expires {
                continue;
            }
            bytes[..HEADER].copy_from_slice(&self.header);
            bytes[4] = 7 - self.header[4];
            bytes[5] = u8::from(block.position != self.grant.uplink);
            bytes[6..8].copy_from_slice(&(block.frames as u16).to_be_bytes());
            bytes[64..72].copy_from_slice(&block.position.to_be_bytes());
            bytes[72..80].copy_from_slice(&block.expires.to_be_bytes());
            let start = if block.original_rx_ns != 0 {
                bytes[5] |= ORIGINAL_RX;
                bytes[HEADER..HEADER + ORIGINAL_RX_LEN]
                    .copy_from_slice(&block.original_rx_ns.to_be_bytes());
                HEADER + ORIGINAL_RX_LEN
            } else {
                HEADER
            };
            for (word, sample) in bytes[start..].chunks_exact_mut(4).zip(block.samples()) {
                word.copy_from_slice(&sample.to_be_bytes());
            }
            match send(
                &self.socket,
                &bytes[..start + block.frames * 4],
                SendFlags::DONTWAIT | SendFlags::NOSIGNAL,
            ) {
                Err(Errno::AGAIN) => break,
                Err(error) => return Err(error.into()),
                Ok(_) => self.grant.uplink = block.position + block.frames as u64,
            }
        }
        Ok(())
    }

    fn accept(&mut self, now: u64, bytes: &[u8], size: usize) {
        let frames = u16::from_be_bytes(bytes[6..8].try_into().unwrap()) as usize;
        let position = u64::from_be_bytes(bytes[64..72].try_into().unwrap());
        let expires = u64::from_be_bytes(bytes[72..80].try_into().unwrap());
        let Some(end) = position.checked_add(frames as u64) else {
            return;
        };
        let timed = bytes[5] & ORIGINAL_RX != 0;
        let start = HEADER + if timed { ORIGINAL_RX_LEN } else { 0 };
        let expected_flags =
            u8::from(position > self.grant.downlink) | if timed { ORIGINAL_RX } else { 0 };
        if !(1..=FRAMES).contains(&frames)
            || size != start + frames * 4
            || bytes[..5] != self.header[..5]
            || bytes[8..64] != self.header[8..64]
            || position < self.grant.downlink
            || bytes[5] != expected_flags
            || expires > self.lease.expires()
        {
            return;
        }
        let original_rx_ns = if timed {
            let origin = u64::from_be_bytes(bytes[HEADER..start].try_into().unwrap());
            if self.header[4] != 4 || origin == 0 || origin > now || origin >= expires {
                return;
            }
            origin
        } else {
            0
        };
        let mut block = Block {
            position,
            expires,
            original_rx_ns,
            frames,
            pcm: [0.; FRAMES],
        };
        for (sample, word) in block
            .pcm
            .iter_mut()
            .take(frames)
            .zip(bytes[start..].chunks_exact(4))
        {
            *sample = f32::from_be_bytes(word.try_into().unwrap());
            if !sample.is_finite() {
                return;
            }
        }
        self.grant.downlink = end;
        if now < expires {
            let _ = self.incoming.push(block);
        }
    }
}

#[cfg(test)]
mod tests;
