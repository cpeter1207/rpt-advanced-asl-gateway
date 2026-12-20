//! Bounded per-call ASL text outside the PCM and event wire.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
};

const CHUNK: usize = 4096;
const MAXIMUM: usize = 65_507;
const INBOUND: usize = 8;
pub(crate) const AGE: u64 = 1_000_000_000;

/// One opaque ordered fragment of a native ASL text message.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Fragment {
    token: u64,
    expires: u64,
    offset: usize,
    length: usize,
    bytes_b64: String,
}

/// One native submission disposition; the token cannot be sent again.
#[derive(Serialize)]
pub struct Receipt {
    token: u64,
    accepted: bool,
}

struct Message {
    token: u64,
    expires: u64,
    length: usize,
    bytes: Vec<u8>,
    offset: usize,
}

/// One native original voice coordinate with its conservative receipt time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RadioVoice {
    /// Strictly advancing original IAX source position.
    pub position: u64,
    /// Absolute monotonic arrival in nanoseconds.
    pub born_ns: u64,
    /// Explicit unkey serial current at native admission.
    pub unkey_serial: u64,
}

/// Independent native observations, not station transmit authorization.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RadioIngress {
    /// Number of reliably sequenced explicit releases on this attachment.
    pub explicit_unkey_serial: u64,
    /// Accepted positive key tied to the latest release epoch, or absent.
    pub key_unkey_serial: Option<u64>,
    /// Exclusive downlink sample cursor proved for this tag/authority epoch.
    pub tagged_through: Option<u64>,
    /// Latest progressing original voice, not decoded/queued media.
    pub voice: Option<RadioVoice>,
}

#[derive(Default)]
struct State {
    radio_ingress: Option<RadioIngress>,
    last_tx: u64,
    last_rx: u64,
    tx: Option<Message>,
    in_native: Option<u64>,
    sent: Option<Receipt>,
    rx: VecDeque<Message>,
}

impl State {
    fn expire(&mut self, now: u64) {
        if let Some(message) = self.tx.take_if(|message| now >= message.expires) {
            self.sent = Some(Receipt {
                token: message.token,
                accepted: false,
            });
        }
    }
}

/// One bounded local bridge between one authenticated call control owner and
/// its exclusive IAX owner. Never operated on a Product/audio callback.
pub struct TextPipe {
    expires: u64,
    radio_lease: Option<rptadv_gateway_pcm::Lease>,
    state: Mutex<State>,
}

impl TextPipe {
    /// Create the bridge only after explicit text profile negotiation.
    pub fn new(expires: u64) -> Arc<Self> {
        Arc::new(Self {
            expires,
            radio_lease: None,
            state: Mutex::default(),
        })
    }

    /// Enable the separately negotiated native ingress profile for this lease.
    pub(crate) fn with_radio_ingress(
        worker: &mut rptadv_gateway_pcm::Worker,
        audio: &mut rptadv_gateway_pcm::Audio,
    ) -> std::io::Result<Arc<Self>> {
        // Claim the matching pair once. This observer only reads expiry and
        // never extends the lease. Either endpoint dropping revokes it.
        let lease = worker.renewal(audio)?;
        Ok(Arc::new(Self {
            expires: lease.expires(),
            radio_lease: Some(lease),
            state: Mutex::default(),
        }))
    }

    /// Whether the controller negotiated the native ingress extension.
    pub fn radio_enabled(&self) -> bool {
        self.radio_lease.is_some()
    }

    /// The sideband may not report facts after the same PCM lease ends.
    pub fn check_radio_lease(&self, now: u64) -> Option<()> {
        self.radio_lease
            .as_ref()
            .is_none_or(|lease| now < lease.expires())
            .then_some(())
    }

    /// Fetch the latest owner snapshot, separately from text credits and PCM.
    pub fn radio_ingress(&self, now: u64) -> Option<RadioIngress> {
        self.check_radio_lease(now)?;
        self.lock().radio_ingress
    }

    pub(crate) fn observe_radio(&self, now: u64, mut value: RadioIngress) -> Option<()> {
        self.check_radio_lease(now)?;
        if !self.radio_enabled() {
            return None;
        }
        let mut state = self.lock();
        if let Some(prior) = state.radio_ingress {
            if value.explicit_unkey_serial < prior.explicit_unkey_serial
                || prior
                    .tagged_through
                    .zip(value.tagged_through)
                    .is_some_and(|(old, new)| new < old)
            {
                return None;
            }
            if value.explicit_unkey_serial == prior.explicit_unkey_serial
                && value.key_unkey_serial == Some(value.explicit_unkey_serial)
                && value.tagged_through.is_none()
            {
                value.tagged_through = prior.tagged_through;
            }
            if let Some(voice) = prior.voice
                && value
                    .voice
                    .is_none_or(|fresh| fresh.position <= voice.position)
            {
                // Repeated snapshot reads never re-time an accepted packet.
                value.voice = Some(voice);
            }
        }
        state.radio_ingress = Some(value);
        Some(())
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Accept one contiguous exact fragment without asserting native delivery.
    pub fn submit(&self, now: u64, input: Fragment) -> bool {
        if input.token == 0
            || !(1..=MAXIMUM).contains(&input.length)
            || input.expires <= now
            || input.expires > self.expires
        {
            return false;
        }
        let mut buffer = [0; CHUNK + 2];
        let Ok(count) = STANDARD.decode_slice(input.bytes_b64.as_bytes(), &mut buffer) else {
            return false;
        };
        if !(1..=CHUNK).contains(&count)
            || input
                .offset
                .checked_add(count)
                .is_none_or(|end| end > input.length)
        {
            return false;
        }
        let mut state = self.lock();
        state.expire(now);
        if state.in_native.is_some() || state.sent.is_some() {
            return false;
        }
        if state.tx.is_none() {
            if input.offset != 0 || input.token <= state.last_tx {
                return false;
            }
            state.last_tx = input.token;
            state.tx = Some(Message {
                token: input.token,
                expires: input.expires,
                length: input.length,
                bytes: Vec::with_capacity(input.length),
                offset: 0,
            });
        }
        let message = state.tx.as_mut().expect("known pending text");
        if (
            message.token,
            message.expires,
            message.length,
            message.bytes.len(),
        ) != (input.token, input.expires, input.length, input.offset)
        {
            return false;
        }
        message.bytes.extend_from_slice(&buffer[..count]);
        true
    }

    /// Poll a native receipt and, only with receive credit, one input fragment.
    pub fn poll(&self, now: u64, receive: bool) -> (Option<Receipt>, Option<Fragment>) {
        let mut state = self.lock();
        state.expire(now);
        let sent = state.sent.take();
        if !receive {
            return (sent, None);
        }
        state.rx.retain(|message| now < message.expires);
        let Some(message) = state.rx.front_mut() else {
            return (sent, None);
        };
        let start = message.offset;
        let end = (start + CHUNK).min(message.length);
        let received = Fragment {
            token: message.token,
            expires: message.expires,
            offset: start,
            length: message.length,
            bytes_b64: STANDARD.encode(&message.bytes[start..end]),
        };
        message.offset = end;
        if end == message.length {
            state.rx.pop_front();
        }
        (sent, Some(received))
    }

    pub(super) fn incoming(&self, now: u64, bytes: &[u8]) -> Option<()> {
        if bytes.is_empty() {
            return Some(());
        }
        let mut state = self.lock();
        state.rx.retain(|message| now < message.expires);
        if now >= self.expires || bytes.len() > MAXIMUM || state.rx.len() == INBOUND {
            return None;
        }
        let token = state.last_rx.checked_add(1)?;
        state.last_rx = token;
        state.rx.push_back(Message {
            token,
            expires: self.expires.min(now.saturating_add(AGE)),
            length: bytes.len(),
            bytes: bytes.to_vec(),
            offset: 0,
        });
        Some(())
    }

    pub(super) fn native_turn(&self, now: u64, send: impl FnOnce(&[u8]) -> bool) {
        let pending = {
            let mut state = self.lock();
            state.expire(now);
            if state
                .tx
                .as_ref()
                .is_none_or(|message| message.bytes.len() != message.length)
            {
                return;
            }
            let pending = state.tx.take().expect("complete text");
            state.in_native = Some(pending.token);
            pending
        };
        let accepted = rptadv_gateway_pcm::now_ns() < pending.expires && send(&pending.bytes);
        let mut state = self.lock();
        state.in_native = None;
        state.sent = Some(Receipt {
            token: pending.token,
            accepted,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fragment(token: u64, expires: u64, offset: usize, length: usize, bytes: &[u8]) -> Fragment {
        Fragment {
            token,
            expires,
            offset,
            length,
            bytes_b64: STANDARD.encode(bytes),
        }
    }

    #[test]
    fn only_complete_current_fragments_can_reach_native_owner_once() {
        let now = rptadv_gateway_pcm::now_ns();
        let end = now + AGE;
        let pipe = TextPipe::new(end);
        assert!(!pipe.submit(now, fragment(0, end, 0, 1, &[1])));
        let mut malformed = fragment(1, end, 0, 1, &[1]);
        malformed.bytes_b64.push('!');
        assert!(!pipe.submit(now, malformed));
        assert!(!pipe.submit(now, fragment(1, end, 0, 0, &[1])));
        assert!(!pipe.submit(now, fragment(1, end, 0, MAXIMUM + 1, &[1])));
        assert!(!pipe.submit(now, fragment(1, now, 0, 1, &[1])));
        assert!(!pipe.submit(now, fragment(1, end + 1, 0, 1, &[1])));
        assert!(!pipe.submit(now, fragment(1, end, 0, 1, &[])));
        assert!(!pipe.submit(now, fragment(1, end, 0, 1, &[1, 2])));
        assert!(!pipe.submit(now, fragment(1, end, usize::MAX, 1, &[1])));
        assert!(!pipe.submit(now, fragment(1, end, 0, CHUNK + 1, &vec![1; CHUNK + 1])));
        assert!(!pipe.submit(now, fragment(1, end, 1, 2, &[1])));
        assert!(pipe.submit(now, fragment(1, end, 0, 3, &[1])));
        assert!(!pipe.submit(now, fragment(2, end, 1, 3, &[2])));
        assert!(!pipe.submit(now, fragment(1, end - 1, 1, 3, &[2])));
        assert!(!pipe.submit(now, fragment(1, end, 1, 2, &[2])));
        assert!(!pipe.submit(now, fragment(1, end, 2, 3, &[2])));
        pipe.native_turn(now, |_| panic!("partial command"));
        assert!(pipe.poll(now, false).0.is_none());
        assert!(pipe.submit(now, fragment(1, end, 1, 3, &[2, 3])));
        pipe.native_turn(now, |bytes| {
            assert_eq!(bytes, [1, 2, 3]);
            assert!(!pipe.submit(now, fragment(2, end, 0, 1, &[4])));
            true
        });
        assert!(!pipe.submit(now, fragment(2, end, 0, 1, &[4])));
        let receipt = pipe.poll(now, false).0.unwrap();
        assert_eq!((receipt.token, receipt.accepted), (1, true));
        assert!(!pipe.submit(now, fragment(1, end, 0, 1, &[4])));
        assert!(pipe.submit(now, fragment(2, end, 0, 1, &[4])));
        pipe.native_turn(now, |_| false);
        assert!(!pipe.poll(now, false).0.unwrap().accepted);
        pipe.native_turn(now, |_| panic!("replay"));
    }

    #[test]
    fn original_expiry_discards_partial_and_native_ready_work() {
        let actual = rptadv_gateway_pcm::now_ns();
        let stale = actual - 2;
        let lease = actual + AGE;
        let pipe = TextPipe::new(lease);
        assert!(pipe.submit(stale, fragment(1, actual - 1, 0, 1, &[1])));
        pipe.native_turn(stale, |_| panic!("stale native send"));
        assert!(!pipe.poll(actual, false).0.unwrap().accepted);
        assert!(pipe.submit(stale, fragment(2, actual - 1, 0, 2, &[1])));
        let expired = pipe.poll(actual, false).0.unwrap();
        assert_eq!((expired.token, expired.accepted), (2, false));
        assert!(pipe.poll(actual, false).0.is_none());
    }

    #[test]
    fn receive_credit_preserves_exact_offsets_and_bounds_retained_text() {
        let now = rptadv_gateway_pcm::now_ns();
        let deadline = now + 10;
        let pipe = TextPipe::new(deadline);
        assert!(pipe.incoming(now, &[]).is_some());
        assert!(pipe.incoming(deadline, b"stale").is_none());
        assert!(pipe.incoming(now, &vec![0; MAXIMUM + 1]).is_none());
        let message = vec![255; MAXIMUM];
        assert!(pipe.incoming(now, &message).is_some());
        assert!(pipe.poll(now, false).1.is_none());
        let mut found = Vec::new();
        while let Some(piece) = pipe.poll(now, true).1 {
            assert_eq!(
                (piece.token, piece.expires, piece.offset, piece.length),
                (1, deadline, found.len(), message.len())
            );
            found.extend(STANDARD.decode(piece.bytes_b64).unwrap());
        }
        assert_eq!(found, message);
        for _ in 0..INBOUND {
            assert!(pipe.incoming(now, b"queued").is_some());
        }
        assert!(pipe.incoming(now, b"overflow").is_none());
        assert!(pipe.poll(deadline, true).1.is_none());
        pipe.lock().last_rx = u64::MAX;
        assert!(pipe.incoming(now, b"overflowed token").is_none());
    }
}
