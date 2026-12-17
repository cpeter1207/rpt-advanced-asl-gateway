//! Optional pre-existing scheduled playout; silence and end are not absence.
use super::{Api, Owned, Pump, abi};
use std::{
    io::{self, ErrorKind},
    mem::MaybeUninit,
    num::NonZeroU64,
};

/// A scheduled span at its endpoint's original sample position and wire time.
/// An empty samples slice explicitly ends a burst.
pub struct Span<'a> {
    pub position: u64,
    pub expires: u64,
    pub timestamp_ms: u32,
    pub reset: bool,
    pub samples: &'a [f32],
}

fn write_span(out: &mut abi::rptadv_pcm_scheduled_v1, span: Span<'_>) -> io::Result<()> {
    let count = span.samples.len();
    if count > out.samples.len() {
        return Err(ErrorKind::InvalidInput.into());
    }
    out.token = 0;
    out.position = span.position;
    out.expires = span.expires;
    out.timestamp_ms = span.timestamp_ms;
    out.reset = u8::from(span.reset);
    out.count = count as u32;
    out.samples[..count].copy_from_slice(span.samples);
    Ok(())
}

/// One admitted scheduled downlink. Owns all reusable send scratch.
pub struct ScheduledSend {
    owner: Owned<abi::rptadv_pcm_scheduled_send>,
    scratch: abi::rptadv_pcm_scheduled_v1,
}

/// One admitted scheduled uplink. Exposes a borrowed provider span.
pub struct ScheduledReceive {
    owner: Owned<abi::rptadv_pcm_scheduled_receive>,
    scratch: MaybeUninit<abi::rptadv_pcm_scheduled_v1>,
}

impl Pump {
    /// Claim once and only after production control negotiated this capability.
    pub fn open_scheduled_send(&mut self) -> io::Result<ScheduledSend> {
        let sdk = &self.0.sdk;
        let open = slot!(sdk.0, open_scheduled_send).ok_or(ErrorKind::Unsupported)?;
        let drop = slot!(sdk.0, drop_scheduled_send).ok_or(ErrorKind::Unsupported)?;
        slot!(sdk.0, submit_scheduled).ok_or(ErrorKind::Unsupported)?;
        let result = unsafe { open(self.0.as_raw()) };
        Ok(ScheduledSend {
            owner: Owned::new(sdk, result, drop)?,
            scratch: abi::rptadv_pcm_scheduled_v1 {
                token: 0,
                position: 0,
                expires: 0,
                timestamp_ms: 0,
                count: 0,
                reset: 0,
                samples: [0.; abi::RPTADV_PCM_MAX_FRAMES as usize],
            },
        })
    }

    /// Claim the independent receive endpoint after negotiated support.
    pub fn open_scheduled_receive(&mut self) -> io::Result<ScheduledReceive> {
        let sdk = &self.0.sdk;
        let open = slot!(sdk.0, open_scheduled_receive).ok_or(ErrorKind::Unsupported)?;
        let drop = slot!(sdk.0, drop_scheduled_receive).ok_or(ErrorKind::Unsupported)?;
        slot!(sdk.0, receive_scheduled).ok_or(ErrorKind::Unsupported)?;
        let result = unsafe { open(self.0.as_raw()) };
        Ok(ScheduledReceive {
            owner: Owned::new(sdk, result, drop)?,
            scratch: MaybeUninit::uninit(),
        })
    }
}

impl ScheduledSend {
    /// Return the exact native receipt token, or None when no credit was
    /// consumed. Only that latter case may be retried without advancing.
    pub fn submit(&mut self, now: u64, span: Span<'_>) -> io::Result<Option<NonZeroU64>> {
        write_span(&mut self.scratch, span)?;
        let submit = slot!(self.owner.sdk.0, submit_scheduled).unwrap();
        let mut token = MaybeUninit::<u64>::uninit();
        match unsafe { submit(self.owner.as_raw(), now, &self.scratch, token.as_mut_ptr()) } {
            0 => Ok(None),
            1 => NonZeroU64::new(unsafe { token.assume_init() })
                .map(Some)
                .ok_or(ErrorKind::InvalidData.into()),
            _ => Err(ErrorKind::InvalidInput.into()),
        }
    }
}

fn read_span(out: &abi::rptadv_pcm_scheduled_v1) -> io::Result<(NonZeroU64, Span<'_>)> {
    let token = NonZeroU64::new(out.token).ok_or(ErrorKind::InvalidData)?;
    let samples = out
        .samples
        .get(..out.count as usize)
        .ok_or(ErrorKind::InvalidData)?;
    let reset = match out.reset {
        0 => false,
        1 => true,
        _ => return Err(ErrorKind::InvalidData.into()),
    };
    Ok((
        token,
        Span {
            position: out.position,
            expires: out.expires,
            timestamp_ms: out.timestamp_ms,
            reset,
            samples,
        },
    ))
}

impl ScheduledReceive {
    /// None is empty; Some with empty samples is an explicit burst end.
    pub fn receive(&mut self, now: u64) -> io::Result<Option<(NonZeroU64, Span<'_>)>> {
        let receive = slot!(self.owner.sdk.0, receive_scheduled).unwrap();
        match unsafe { receive(self.owner.as_raw(), now, self.scratch.as_mut_ptr()) } {
            0 => Ok(None),
            1 => read_span(unsafe { self.scratch.assume_init_ref() }).map(Some),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheduled_silence_and_explicit_end_keep_position_timestamp_and_reset() {
        let mut out = abi::rptadv_pcm_scheduled_v1 {
            token: 0,
            position: 0,
            expires: 0,
            timestamp_ms: 0,
            count: 0,
            reset: 0,
            samples: [0.; abi::RPTADV_PCM_MAX_FRAMES as usize],
        };
        for samples in [&[0.0, 0.0][..], &[][..]] {
            write_span(
                &mut out,
                Span {
                    position: 120,
                    expires: 550,
                    timestamp_ms: 214,
                    reset: true,
                    samples,
                },
            )
            .unwrap();
            assert_eq!(out.token, 0, "a token only comes from the provider");
            out.token = 700;
            let (token, span) = read_span(&out).unwrap();
            assert_eq!(
                (
                    token.get(),
                    span.position,
                    span.expires,
                    span.timestamp_ms,
                    span.reset
                ),
                (700, 120, 550, 214, true)
            );
            assert_eq!(span.samples, samples);
        }
        out.reset = 2;
        assert!(read_span(&out).is_err());
    }
}
