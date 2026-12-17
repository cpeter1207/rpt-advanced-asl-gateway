//! Private station channels negotiate a version only after checking the kernel peer UID.
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::{self, ErrorKind};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use zeroize::Zeroizing;

/// PID 1 disables this socket at more than six dispatches in a
/// minute. Retain the last five attempts across successful rejoins and
/// leave headroom for a separate station activation.
#[derive(Default)]
pub struct Activations([Option<tokio::time::Instant>; 5]);

impl Activations {
    /// Earliest safe next connection given a proposed retry time.
    pub fn earliest(&self, now: tokio::time::Instant) -> tokio::time::Instant {
        self.0[0].map_or(now, |oldest| {
            now.max(oldest + std::time::Duration::from_secs(61))
        })
    }

    /// Account for a connection before attempting it, including initial activation.
    pub fn record(&mut self, now: tokio::time::Instant) {
        self.0.rotate_left(1);
        self.0[4] = Some(now);
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    versions: Vec<u32>,
}

/// Effective UID of the dedicated service running this endpoint.
pub fn service_uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

/// Resolve an installed, dedicated service account at startup without making
/// station initialization depend on a remote name or identity provider.
pub fn local_service_uid(account: &str) -> io::Result<u32> {
    lookup_uid(&std::fs::read_to_string("/etc/passwd")?, account)
}

fn lookup_uid(users: &str, account: &str) -> io::Result<u32> {
    let records = users.lines().map(|row| {
        let mut fields = row.split(':');
        let name = fields.next().unwrap_or_default();
        let uid = fields.nth(1).and_then(|field| field.parse::<u32>().ok());
        (name, uid)
    });
    let mut matches = records.clone().filter(|(name, _)| *name == account);
    let uid = matches
        .next()
        .and_then(|(_, uid)| uid)
        .filter(|uid| (1..u32::MAX).contains(uid))
        .ok_or(ErrorKind::NotFound)?;
    if matches.next().is_some() || records.filter(|(_, id)| *id == Some(uid)).count() != 1 {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(uid)
}

/// One authenticated Unix stream. Each endpoint chooses its own hard frame bound.
pub struct Channel<const LIMIT: u32>(UnixStream);

/// Borrow the authenticated stream for a negotiated descriptor transfer.
/// Finish the ancillary message before resuming framed JSON reads or writes.
impl<const LIMIT: u32> AsRef<UnixStream> for Channel<LIMIT> {
    fn as_ref(&self) -> &UnixStream {
        &self.0
    }
}

impl<const LIMIT: u32> Channel<LIMIT> {
    fn authenticated(stream: UnixStream, uid: u32, pid: Option<i32>) -> io::Result<Self> {
        let peer = stream.peer_cred()?;
        if peer.uid() != uid || pid.is_some() && peer.pid() != pid {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(Self(stream))
    }

    /// Use an already negotiated stream passed on an authenticated channel.
    pub fn from_passed_stream(stream: UnixStream, uid: u32, pid: i32) -> io::Result<Self> {
        Self::authenticated(stream, uid, Some(pid))
    }

    /// Verify the expected server identity before proposing the supported protocol.
    pub async fn connect(stream: UnixStream, uid: u32, pid: Option<i32>) -> io::Result<Self> {
        let mut channel = Self::authenticated(stream, uid, pid)?;
        channel.send(&json!({"versions":[1]})).await?;
        if channel.receive().await? != json!({"version":1}) {
            return Err(ErrorKind::Unsupported.into());
        }
        Ok(channel)
    }

    /// Reject unsupported versions and mismatched credentials before accepting operations.
    pub async fn negotiate(stream: UnixStream, uid: u32) -> io::Result<Self> {
        let mut channel = Self::authenticated(stream, uid, None)?;
        let hello: Hello = serde_json::from_value(channel.receive().await?)?;
        if !hello.versions.contains(&1) {
            return Err(ErrorKind::Unsupported.into());
        }
        channel.send(&json!({"version":1})).await?;
        Ok(channel)
    }

    /// Bound before allocation and wipe even a partial frame on cancellation or error.
    /// Callers borrowing private fields must validate their own schema and duplicates.
    pub async fn receive_bytes(&mut self) -> io::Result<Zeroizing<Vec<u8>>> {
        let length = self.0.read_u32().await?;
        if !(1..=LIMIT).contains(&length) {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut bytes = Zeroizing::new(vec![0; length as usize]);
        self.0.read_exact(&mut bytes).await?;
        Ok(bytes)
    }

    /// Decode one public object and reject duplicate JSON members.
    pub async fn receive(&mut self) -> io::Result<Value> {
        let bytes = self.receive_bytes().await?;
        let value = rptadv_json::decode_value(&bytes).map_err(|_| ErrorKind::InvalidData)?;
        if !value.is_object() {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(value)
    }

    /// Check the complete encoded size before committing even a header to the peer.
    pub async fn send(&mut self, value: &impl serde::Serialize) -> io::Result<()> {
        let bytes = Zeroizing::new(serde_json::to_vec(value)?);
        self.send_bytes(&bytes).await
    }

    /// Write one pre-encoded frame without copying a caller-owned private buffer.
    pub async fn send_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        if !(1..=LIMIT as usize).contains(&bytes.len()) {
            return Err(ErrorKind::InvalidData.into());
        }
        self.0.write_u32(bytes.len() as u32).await?;
        self.0.write_all(bytes).await
    }

    /// Wait for disconnection or unexpected pipelining during a single outstanding
    /// operation. The caller must retire this channel if the wait completes.
    pub async fn interrupted(&mut self) {
        let _ = self.0.read_u8().await;
    }
}

#[cfg(test)]
mod tests;
