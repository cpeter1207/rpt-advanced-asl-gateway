//! Optional ordered, retryable source records. Negotiate each direction
//! on the authenticated control channel before running the descriptor pump.
use super::*;

pub(super) const EXTRA: usize = 12;
const START: usize = HEADER + EXTRA;

/// One complete scheduled span. An empty span ends the current burst.
pub struct Submission {
    /// Unique, strictly increasing within this attachment and direction.
    pub token: u64,
    /// Original provider clock, preserved even if it wraps.
    pub timestamp_ms: u32,
    /// Reset codec state immediately before consuming these samples.
    pub reset: bool,
    block: Block,
}
impl std::ops::Deref for Submission {
    type Target = Block;
    fn deref(&self) -> &Block {
        &self.block
    }
}
impl Submission {
    /// Transfer the original storage, absolute sample position and deadline.
    pub fn into_block(self) -> Block {
        self.block
    }
}

/// Bounded producer. The socket owner retains queued work on congestion.
pub struct ScheduledSender {
    queue: Producer<Submission>,
    next: u64,
    token: u64,
    lease: Lease,
}
impl ScheduledSender {
    /// Queue a complete span or a timestamped end marker. WouldBlock leaves
    /// the original position and token available to the caller for retry.
    pub fn submit(
        &mut self,
        now: u64,
        expires: u64,
        position: u64,
        timestamp_ms: u32,
        reset: bool,
        samples: &[f32],
    ) -> io::Result<u64> {
        if self.lease.expires() == 0 {
            return Err(ErrorKind::NotConnected.into());
        }
        let end = position
            .checked_add(samples.len() as u64)
            .ok_or(ErrorKind::InvalidInput)?;
        if position < self.next
            || now >= expires
            || expires > self.lease.expires()
            || samples.len() > FRAMES
            || !samples.iter().all(|s| s.is_finite())
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let token = self.token.checked_add(1).ok_or(ErrorKind::InvalidInput)?;
        let mut block = Block {
            position,
            expires,
            original_rx_ns: 0,
            frames: samples.len(),
            pcm: [0.; FRAMES],
        };
        block.pcm[..samples.len()].copy_from_slice(samples);
        self.queue
            .push(Submission {
                token,
                timestamp_ms,
                reset,
                block,
            })
            .map_err(|_| ErrorKind::WouldBlock)?;
        self.token = token;
        self.next = end;
        Ok(token)
    }
}

/// Bounded receive side. Deadline and owner checks also apply after a pause.
pub struct ScheduledReceiver(Consumer<Submission>, Lease);
impl ScheduledReceiver {
    /// Pop at most one fresh span, retiring stale work first.
    pub fn receive(&mut self, now: u64) -> Option<Submission> {
        if self.1.expires() == 0 {
            return None;
        }
        (0..SLOTS).find_map(|_| self.0.pop().ok().filter(|b| now < b.expires))
    }
}

pub(super) struct Incoming {
    pub(super) queue: Producer<Submission>,
    last: u64,
}

impl Worker {
    /// Opt into scheduled egress instead of ordinary lossy PCM. Pair only
    /// with a scheduled receiver on the other side of this direction.
    pub fn scheduled_sender(&mut self) -> io::Result<ScheduledSender> {
        if self.scheduled_tx.is_some() {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let (queue, rx) = RingBuffer::new(SLOTS);
        self.scheduled_tx = Some(rx);
        Ok(ScheduledSender {
            queue,
            next: self.grant.uplink,
            token: 0,
            lease: self.lease.clone(),
        })
    }

    /// Opt into scheduled ingress. Ordinary PCM in this direction is refused.
    pub fn scheduled_receiver(&mut self) -> io::Result<ScheduledReceiver> {
        if self.scheduled_rx.is_some() {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let (queue, rx) = RingBuffer::new(SLOTS);
        self.scheduled_rx = Some(Incoming { queue, last: 0 });
        Ok(ScheduledReceiver(rx, self.lease.clone()))
    }

    pub(super) fn receive_scheduled(&mut self, now: u64, bytes: &[u8], size: usize) {
        let rx = self.scheduled_rx.as_mut().unwrap();
        let frames = u16::from_be_bytes(bytes[6..8].try_into().unwrap()) as usize;
        let position = u64::from_be_bytes(bytes[64..72].try_into().unwrap());
        let expires = u64::from_be_bytes(bytes[72..80].try_into().unwrap());
        let token = u64::from_be_bytes(bytes[80..88].try_into().unwrap());
        let timestamp_ms = u32::from_be_bytes(bytes[88..START].try_into().unwrap());
        let Some(end) = position.checked_add(frames as u64) else {
            return;
        };
        if frames > FRAMES
            || size != START + frames * 4
            || bytes[..4] != self.header[..4]
            || bytes[4] != self.header[4] + 4
            || bytes[5] > 1
            || bytes[8..64] != self.header[8..64]
            || token <= rx.last
            || position < self.grant.downlink
            || expires > self.lease.expires()
        {
            return;
        }
        let mut block = Block {
            position,
            expires,
            original_rx_ns: 0,
            frames,
            pcm: [0.; FRAMES],
        };
        for (sample, word) in block.pcm[..frames]
            .iter_mut()
            .zip(bytes[START..].chunks_exact(4))
        {
            *sample = f32::from_be_bytes(word.try_into().unwrap());
            if !sample.is_finite() {
                return;
            }
        }
        rx.last = token;
        self.grant.downlink = end;
        if now < expires {
            let _ = rx.queue.push(Submission {
                token,
                timestamp_ms,
                reset: bytes[5] == 1,
                block,
            });
        }
    }

    pub(super) fn flush_scheduled(&mut self, now: u64, bytes: &mut [u8]) -> io::Result<()> {
        let tx = self.scheduled_tx.as_mut().unwrap();
        bytes[..HEADER].copy_from_slice(&self.header);
        bytes[4] = 11 - self.header[4];
        for _ in 0..SLOTS {
            let Ok(unit) = tx.peek() else { break };
            if now < unit.expires {
                bytes[5] = u8::from(unit.reset);
                bytes[6..8].copy_from_slice(&(unit.frames as u16).to_be_bytes());
                bytes[64..72].copy_from_slice(&unit.position.to_be_bytes());
                bytes[72..80].copy_from_slice(&unit.expires.to_be_bytes());
                bytes[80..88].copy_from_slice(&unit.token.to_be_bytes());
                bytes[88..START].copy_from_slice(&unit.timestamp_ms.to_be_bytes());
                for (word, sample) in bytes[START..].chunks_exact_mut(4).zip(unit.samples()) {
                    word.copy_from_slice(&sample.to_be_bytes());
                }
                match send(
                    &self.socket,
                    &bytes[..START + unit.frames * 4],
                    SendFlags::DONTWAIT | SendFlags::NOSIGNAL,
                ) {
                    Err(Errno::AGAIN) => break,
                    Err(error) => return Err(error.into()),
                    Ok(_) => {}
                }
            }
            let _ = tx.pop();
        }
        Ok(())
    }
}
