//! One exclusive non-audio owner pumps the two PCM rings. Preserve the
//! station-selected source positions and deadlines across queue pressure.
use super::{EncodeResult, IaxError, IaxEvent, IaxPeer};
use rptadv_gateway_pcm::{Audio, Event, Events, FRAMES, Kind, now_ns};
use std::{collections::VecDeque, ops::Range, time::Duration};

const AGE: u64 = 200_000_000;

#[cfg(test)]
mod tests;

/// An encoder may split a 20 ms PCM block into shorter packets.
struct Packet {
    data: Range<usize>,
    frames: u32,
    timestamp: u32,
}

/// A complete negotiated-rate source period. Each packet keeps its bytes
/// and original start time through uncommitted socket congestion.
pub struct PreparedBlock {
    bytes: [u8; 4096],
    packets: VecDeque<Packet>,
    frames: u32,
}

impl PreparedBlock {
    fn end(timestamp: u32) -> Self {
        Self {
            bytes: [0; 4096],
            packets: VecDeque::from([Packet {
                data: 0..0,
                frames: 0,
                timestamp,
            }]),
            frames: 0,
        }
    }

    /// Attempt one packet. Retain any outstanding bytes until sent or expired.
    pub fn send(&mut self, peer: &mut IaxPeer) -> Result<bool, IaxError> {
        let next = self.packets.front().ok_or(IaxError::Operation)?;
        if peer.send_prepared(&self.bytes[next.data.clone()], next.frames, next.timestamp)? {
            self.packets.pop_front();
        }
        Ok(self.packets.is_empty())
    }
}

impl IaxPeer {
    /// Prepare one 20 ms source period off the audio callback. Linear 48 kHz
    /// consumes two 10 ms packets where PCMU consumes a single 20 ms packet.
    pub fn prepare_block(
        &mut self,
        samples: &[f32],
        timestamp: u32,
    ) -> Result<PreparedBlock, IaxError> {
        let rate = self.sample_rate_hz();
        let frames = rate / 50;
        if samples.len() != frames as usize {
            return Err(IaxError::InvalidParameters);
        }
        let mut bytes = [0; 4096];
        let mut position = 0;
        let mut used = 0;
        let mut packets = VecDeque::with_capacity(2);
        while position < samples.len() {
            // The released encode result contains only integers.
            let mut result: EncodeResult = unsafe { std::mem::zeroed() };
            result.struct_size = size_of_val(&result) as u32;
            let status =
                self.prepare_audio(&samples[position..], &mut bytes[used..], 0, &mut result);
            let consumed = result.consumed_frames;
            if (status, result.status, result.packet_frames as usize) != (0, 0, consumed)
                || !(1..=samples.len() - position).contains(&consumed)
                || !(1..=bytes.len() - used).contains(&result.encoded_bytes)
            {
                return Err(IaxError::Codec);
            }
            let end = used + result.encoded_bytes;
            packets.push_back(Packet {
                data: used..end,
                frames: result.packet_frames,
                timestamp: timestamp.wrapping_add(position as u32 * 1000 / rate),
            });
            position += consumed;
            used = end;
        }
        Ok(PreparedBlock {
            bytes,
            packets,
            frames,
        })
    }

    /// Pump a separately admitted, finite-lifetime call. A delayed descriptor
    /// cannot extend its deadline or make an expired packet sendable again.
    pub async fn exchange(
        self,
        audio: Audio,
        expires: u64,
        events: Option<Events>,
        scheduled: Option<rptadv_gateway_pcm::ScheduledReceiver>,
    ) -> Option<()> {
        self.exchange_with_text(audio, expires, events, scheduled, None)
            .await
    }

    /// Pump the separately negotiated text path.
    pub async fn exchange_with_text(
        mut self,
        mut audio: Audio,
        expires: u64,
        mut events: Option<Events>,
        mut scheduled: Option<rptadv_gateway_pcm::ScheduledReceiver>,
        sideband: Option<&super::text::TextPipe>,
    ) -> Option<()> {
        let mut serial = 0u64;
        let mut input = vec![0.; 8192];
        let mut text = vec![0; 65507];
        let mut source = 0u64;
        let mut last_rendered: Option<super::text::RadioVoice> = None;
        let mut expected = None;
        let mut pending = None;
        let rate = u64::from(self.sample_rate_hz());
        loop {
            let now = now_ns();
            if !audio.active(now) {
                return None;
            }
            let incoming = self.poll(&mut input, &mut text).ok()?;
            if matches!(incoming, IaxEvent::Hangup | IaxEvent::NeedCapacity(_)) {
                return None;
            }
            // Publish confirmed ingress on the profile's ordered control path
            // before any decoded PCM from this same turn can be queued.
            let mut original_rx_ns = None;
            if let Some(pipe) = sideband.filter(|pipe| pipe.radio_enabled()) {
                if !audio.active(now_ns()) {
                    return None;
                }
                let mut observation = self.radio_ingress().ok()?;
                if let IaxEvent::Audio(frames) = incoming {
                    let rendered = self.rendered_radio(Some(frames)).ok()?.map(|mut tag| {
                        if let Some(prior) = last_rendered
                            && (prior.position, prior.unkey_serial)
                                == (tag.position, tag.unkey_serial)
                        {
                            // The approximate age read must not re-time a split packet.
                            tag.born_ns = prior.born_ns;
                        }
                        last_rendered = Some(tag);
                        tag
                    });
                    original_rx_ns = bind_rendered(&mut observation, rendered, source, frames);
                }
                pipe.observe_radio(now_ns(), observation)?;
            }
            match incoming {
                IaxEvent::Audio(n) => {
                    let until = (now + AGE).min(expires);
                    let published_now = original_rx_ns.map_or(now, |_| now_ns());
                    for chunk in input[..n].chunks(FRAMES) {
                        if let Some(original) = original_rx_ns {
                            audio.publish_received(published_now, source, until, original, chunk);
                        } else {
                            audio.publish(now, source, until, chunk);
                        }
                        source = source.checked_add(chunk.len() as u64)?;
                    }
                }
                IaxEvent::Text(n) => {
                    if let Some(pipe) = sideband {
                        pipe.incoming(now, &text[..n])?;
                    }
                }
                IaxEvent::Gap(n) => source = source.checked_add(n as u64)?,
                _ => {}
            }
            if let Some(pipe) = sideband {
                pipe.native_turn(now_ns(), |bytes| self.send_text(bytes).is_ok());
            }
            if let Some(signals) = events.as_mut() {
                if let Some(kind) = notification(incoming) {
                    serial = serial.checked_add(1)?;
                    signals.send(
                        now,
                        Event {
                            kind,
                            token: serial,
                            expires: expires.min(now + AGE),
                        },
                    );
                }
                if let Some(receipt) = signals
                    .receive(now_ns())
                    .and_then(|command| self.complete_digit(now_ns(), command))
                {
                    signals.send(now_ns(), receipt);
                }
            }
            if pending.is_none() {
                let next = match &mut scheduled {
                    Some(queue) => queue.receive(now).map(|unit| {
                        let meta = (unit.timestamp_ms, unit.reset, Some(unit.token));
                        (unit.into_block(), meta)
                    }),
                    None => audio.receive(now).map(|block| {
                        let timestamp =
                            (u128::from(block.position) * 1000 / u128::from(rate)) as u32;
                        (block, (timestamp, false, None))
                    }),
                };
                if let Some((block, (timestamp, reset, token))) = next {
                    let packet = if block.samples().is_empty() {
                        expected = None;
                        PreparedBlock::end(timestamp)
                    } else {
                        if reset || expected != Some(block.position) {
                            (self.reset_encoder() == 0).then_some(())?;
                        }
                        let packet = self.prepare_block(block.samples(), timestamp).ok()?;
                        expected = Some(block.position.checked_add(u64::from(packet.frames))?);
                        packet
                    };
                    pending = Some((packet, block.expires, token));
                }
            }
            if let Some((mut packet, expiry, token)) = pending.take() {
                if now_ns() >= expiry {
                    expected = None;
                } else if !packet.send(&mut self).ok()? {
                    pending = Some((packet, expiry, token));
                } else if let Some(token) = token {
                    // Report one completion only after every encoded fragment
                    // reached the native owner. A missing receipt never retries.
                    events.as_mut()?.send(
                        now_ns(),
                        Event {
                            kind: Kind::Audio(true),
                            token,
                            expires: expiry,
                        },
                    );
                }
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

// Only the just-rendered real packet can label this PCM span. The ordered
// control proof sequesters the upper bound until its exact epoch is visible.
fn bind_rendered(
    observation: &mut super::text::RadioIngress,
    rendered: Option<super::text::RadioVoice>,
    source: u64,
    frames: usize,
) -> Option<u64> {
    let rendered = rendered.filter(|tag| {
        tag.born_ns != 0
            && frames != 0
            && observation.key_unkey_serial == Some(tag.unkey_serial)
            && observation.explicit_unkey_serial == tag.unkey_serial
    })?;
    observation.tagged_through = Some(source.checked_add(frames as u64)?);
    Some(rendered.born_ns)
}

/// Remote key state is an observation only. It cannot request transmission.
fn notification(input: IaxEvent) -> Option<Kind> {
    match input {
        IaxEvent::Digit(digit) => Some(Kind::Digit(digit)),
        IaxEvent::RadioKey => Some(Kind::Key(true)),
        IaxEvent::RadioUnkey => Some(Kind::Key(false)),
        _ => None,
    }
}

impl IaxPeer {
    /// The provider consumes each completed digit once. A failed or lost
    /// receipt can never be interpreted as permission to transmit it again.
    fn complete_digit(&mut self, now: u64, command: Event) -> Option<Event> {
        let Kind::Digit(symbol) = command.kind else {
            return None;
        };
        if now >= command.expires {
            return None;
        }
        Some(Event {
            kind: Kind::DigitReceipt(self.send_digit(symbol).is_ok()),
            ..command
        })
    }
}
