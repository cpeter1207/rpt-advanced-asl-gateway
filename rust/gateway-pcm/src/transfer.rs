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

/// Station side awaiting an exact acknowledgment before exposing either queue.
pub struct Offer(OwnedFd, Grant);

impl Grant {
    /// Send a single marker with exactly one descriptor between control frames.
    pub fn offer(&self, stream: impl AsFd) -> io::Result<Offer> {
        let flags = SocketFlags::CLOEXEC | SocketFlags::NONBLOCK;
        let (local, remote) = socketpair(AddressFamily::UNIX, SocketType::SEQPACKET, flags, None)?;
        let send_flags = SendFlags::DONTWAIT | SendFlags::NOSIGNAL;
        send(&local, &self.handshake(), send_flags)?;
        let mut buffer = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut ancillary = SendAncillaryBuffer::new(&mut buffer);
        let descriptors = [remote.as_fd()];
        ancillary.push(SendAncillaryMessage::ScmRights(&descriptors));
        sendmsg(stream, &[IoSlice::new(b"P")], &mut ancillary, send_flags)?;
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
    pub fn accept_offer(stream: impl AsFd, grant: Grant) -> io::Result<(Self, Audio)> {
        let peer = socket_peercred(&stream)?;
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
        if marker != *b"P" || frame.flags.contains(ReturnFlags::CTRUNC) {
            return Err(ErrorKind::InvalidData.into());
        }
        // Linux coalesces all sent rights into one message. Dropping the
        // iterator closes every received descriptor we have not consumed.
        let Some(RecvAncillaryMessage::ScmRights(mut fds)) = ancillary.drain().next() else {
            return Err(ErrorKind::InvalidData.into());
        };
        let socket = fds.next().ok_or(ErrorKind::InvalidData)?;
        if fds.next().is_some() {
            return Err(ErrorKind::InvalidData.into());
        }
        Self::attach(
            socket,
            peer.uid.as_raw(),
            peer.pid.as_raw_nonzero().get(),
            grant,
        )
    }
}
