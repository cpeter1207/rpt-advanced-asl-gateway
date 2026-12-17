//! Pass only the connected PCM descriptor, on the already authenticated control stream.
use super::*;
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SocketFlags, recvmsg, sendmsg, socketpair,
};
use std::{
    io::{IoSlice, IoSliceMut},
    mem::MaybeUninit,
    os::fd::AsFd,
};

/// Pass one owned endpoint on an already authenticated control stream.
/// The caller alone orders the marker relative to its framed control messages.
pub fn offer_descriptor(
    stream: impl AsFd,
    marker: u8,
    descriptor: std::os::fd::BorrowedFd<'_>,
) -> io::Result<()> {
    let mut buffer = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ancillary = SendAncillaryBuffer::new(&mut buffer);
    let descriptors = [descriptor];
    ancillary.push(SendAncillaryMessage::ScmRights(&descriptors));
    sendmsg(
        stream,
        &[IoSlice::new(&[marker])],
        &mut ancillary,
        SendFlags::DONTWAIT | SendFlags::NOSIGNAL,
    )?;
    Ok(())
}

/// Take exactly one descriptor for the expected ancillary marker. Caller
/// checks socket type and authenticated peer before using the new endpoint.
pub fn take_descriptor(stream: impl AsFd, expected: u8) -> io::Result<OwnedFd> {
    let mut buffer = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ancillary = RecvAncillaryBuffer::new(&mut buffer);
    let mut marker = [0];
    let flags = RecvFlags::DONTWAIT | RecvFlags::CMSG_CLOEXEC;
    let frame = recvmsg(
        stream,
        &mut [IoSliceMut::new(&mut marker)],
        &mut ancillary,
        flags,
    )?;
    if frame.bytes != 1 || marker != [expected] || frame.flags.contains(ReturnFlags::CTRUNC) {
        return Err(ErrorKind::InvalidData.into());
    }
    // The iterator closes any rights not taken, including on rejection.
    let Some(RecvAncillaryMessage::ScmRights(mut fds)) = ancillary.drain().next() else {
        return Err(ErrorKind::InvalidData.into());
    };
    let descriptor = fds.next().ok_or(ErrorKind::InvalidData)?;
    if fds.next().is_some() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(descriptor)
}

/// Verify this passed endpoint is a Unix stream, not the PCM datagram pipe.
pub fn require_stream_descriptor(descriptor: &OwnedFd) -> io::Result<()> {
    if (socket_domain(descriptor)?, socket_type(descriptor)?)
        != (AddressFamily::UNIX, SocketType::STREAM)
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}

/// Station side awaiting an exact acknowledgment before exposing either queue.
pub struct Offer(OwnedFd, Grant);

impl Grant {
    /// Send a single marker with exactly one descriptor between control frames.
    pub fn offer(&self, stream: impl AsFd) -> io::Result<Offer> {
        let flags = SocketFlags::CLOEXEC | SocketFlags::NONBLOCK;
        let (local, remote) = socketpair(AddressFamily::UNIX, SocketType::SEQPACKET, flags, None)?;
        let send_flags = SendFlags::DONTWAIT | SendFlags::NOSIGNAL;
        send(&local, &self.handshake(), send_flags)?;
        offer_descriptor(stream, b'P', remote.as_fd())?;
        Ok(Offer(local, self.clone()))
    }
}

impl Offer {
    /// Call after the authenticated worker reports attachment.
    pub fn confirm(self) -> io::Result<(Worker, Audio)> {
        let Self(socket, mut grant) = self;
        let mut expected = grant.handshake();
        expected[4] = 2;
        check(&socket, expected)?;
        std::mem::swap(&mut grant.uplink, &mut grant.downlink);
        Worker::new(socket, grant, 4)
    }
}

impl Worker {
    /// Verify the transferred descriptor against the authenticated station.
    /// WouldBlock is retryable only before the control marker is consumed.
    pub fn accept_offer(stream: impl AsFd, grant: Grant) -> io::Result<(Self, Audio)> {
        Self::accept_offer_checked(stream, grant)?.ok_or_else(|| ErrorKind::PermissionDenied.into())
    }

    // None is an authenticated grant refusal; descriptor/peer errors are not.
    pub(super) fn accept_offer_checked(
        stream: impl AsFd,
        grant: Grant,
    ) -> io::Result<Option<(Self, Audio)>> {
        let peer = socket_peercred(&stream).map_err(|error| offer_terminal(error.into()))?;
        let socket = take_descriptor(stream, b'P')?;
        Self::verify_peer(&socket, peer.uid.as_raw(), peer.pid.as_raw_nonzero().get())
            .map_err(offer_terminal)?;
        // A routine refusal requires a complete, exact authenticated Attach.
        let acknowledgment = Self::checked_offer(&socket, &grant).map_err(offer_terminal)?;
        if !Self::valid_grant(&grant) {
            return Ok(None);
        }
        Self::attach_verified(socket, grant, acknowledgment)
            .map(Some)
            .map_err(offer_terminal)
    }
}

fn offer_terminal(error: io::Error) -> io::Error {
    if error.kind() == ErrorKind::WouldBlock {
        // A failure outside the control read is not readiness.
        // After consuming a marker a retry would read a different record.
        ErrorKind::InvalidData.into()
    } else {
        error
    }
}
