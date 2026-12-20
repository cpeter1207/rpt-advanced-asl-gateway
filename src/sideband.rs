//! One authenticated ASL-only text stream per admitted call.
use crate::{Control, EXCHANGE, json, reply, timeout};
use rpt_advanced_asl_gateway::iax::text::{Fragment, TextPipe};
use rptadv_gateway_pcm::{now_ns, require_stream_descriptor, take_descriptor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{io, os::fd::OwnedFd};
use tokio::io::Interest;
use uuid::Uuid;

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(crate) enum Profile {
    #[serde(rename = "asl-v1")]
    Asl,
    #[serde(rename = "asl-radio-ingress-v1")]
    RadioIngress,
}

impl Profile {
    pub(crate) fn radio_ingress(self) -> bool {
        matches!(self, Self::RadioIngress)
    }
}

/// Framing errors here invalidate the original ordered control stream.
pub(crate) async fn take(parent: &Control) -> Option<OwnedFd> {
    let stream = parent.as_ref();
    timeout(
        EXCHANGE,
        stream.async_io(Interest::READABLE, || take_descriptor(stream, b'T')),
    )
    .await
    .ok()?
    .ok()
}

/// A consumed descriptor with wrong provenance is scoped to this call.
pub(crate) fn authenticate(parent: &Control, fd: OwnedFd) -> io::Result<Control> {
    require_stream_descriptor(&fd)?;
    let peer = parent.as_ref().peer_cred()?;
    let pid = peer.pid().ok_or(io::ErrorKind::PermissionDenied)?;
    let stream = std::os::unix::net::UnixStream::from(fd);
    stream.set_nonblocking(true)?;
    Control::from_passed_stream(tokio::net::UnixStream::from_std(stream)?, peer.uid(), pid)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    grant: Value,
    op: Operation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    text: Text,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Text {
    endpoint: Uuid,
    sequence: u64,
    send: Option<Fragment>,
    #[serde(default)]
    receive: bool,
}

pub(crate) async fn serve(
    channel: Option<Control>,
    pipe: Option<&TextPipe>,
    grant: Value,
    endpoint: Uuid,
    sequence: u64,
) -> Option<()> {
    let (Some(mut channel), Some(pipe)) = (channel, pipe) else {
        return std::future::pending().await;
    };
    loop {
        let request = serde_json::from_value::<Request>(channel.receive().await.ok()?).ok()?;
        let text = request.op.text;
        if request.grant != grant || text.endpoint != endpoint || text.sequence != sequence {
            return None;
        }
        let now = now_ns();
        pipe.check_radio_lease(now)?;
        let state = if text.send.is_none_or(|fragment| pipe.submit(now, fragment)) {
            "text"
        } else {
            "refused"
        };
        let (sent, received) = pipe.poll(now, text.receive);
        let mut result =
            json!({"grant":grant,"endpoint":endpoint,"sequence":sequence,"state":state});
        if let Some(sent) = sent {
            result["sent"] = json!(sent);
        }
        if let Some(received) = received {
            result["received"] = json!(received);
        }
        if let Some(ingress) = pipe.radio_ingress(now) {
            result["radio_ingress"] = json!(ingress);
        }
        pipe.check_radio_lease(now_ns())?;
        reply(&mut channel, result).await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsFd;
    use tokio::net::UnixStream;

    fn pair() -> (Control, UnixStream) {
        let (provider, station) = UnixStream::pair().unwrap();
        let credentials = provider.peer_cred().unwrap();
        (
            Control::from_passed_stream(provider, credentials.uid(), credentials.pid().unwrap())
                .unwrap(),
            station,
        )
    }

    #[tokio::test]
    async fn exact_ancillary_child_refuses_other_types_without_retiring_parent() {
        let (parent, station) = pair();
        let (wrong, _) = std::os::unix::net::UnixDatagram::pair().unwrap();
        rptadv_gateway_pcm::offer_descriptor(&station, b'T', wrong.as_fd()).unwrap();
        let descriptor = take(&parent).await.unwrap();
        assert_eq!(
            authenticate(&parent, descriptor).err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
        let (remote, _local) = UnixStream::pair().unwrap();
        rptadv_gateway_pcm::offer_descriptor(&station, b'T', remote.as_fd()).unwrap();
        assert!(authenticate(&parent, take(&parent).await.unwrap()).is_ok());
        rptadv_gateway_pcm::offer_descriptor(&station, b'P', remote.as_fd()).unwrap();
        assert!(take(&parent).await.is_none());
    }

    #[tokio::test]
    async fn wrong_owned_scope_ends_this_stream_and_other_call_is_independent() {
        let grant = json!({"station":Uuid::new_v4(),"worker":Uuid::new_v4()});
        let endpoint = Uuid::new_v4();
        let expires = now_ns() + 3_000_000_000;
        let pipe = TextPipe::new(expires);
        for (asked_grant, asked_endpoint, sequence) in [
            (json!({}), endpoint, 1),
            (grant.clone(), Uuid::new_v4(), 1),
            (grant.clone(), endpoint, 2),
        ] {
            let (worker, client) = pair();
            let creds = client.peer_cred().unwrap();
            let mut client =
                Control::from_passed_stream(client, creds.uid(), creds.pid().unwrap()).unwrap();
            let job = tokio::spawn({
                let grant = grant.clone();
                let pipe = pipe.clone();
                async move { serve(Some(worker), Some(&pipe), grant, endpoint, 1).await }
            });
            client.send(&json!({"grant":asked_grant,"op":{"text":{"endpoint":asked_endpoint,"sequence":sequence}}})).await.unwrap();
            assert!(job.await.unwrap().is_none());
            assert!(client.receive().await.is_err());
        }
        let (worker, client) = pair();
        let creds = client.peer_cred().unwrap();
        let mut client =
            Control::from_passed_stream(client, creds.uid(), creds.pid().unwrap()).unwrap();
        let job = tokio::spawn({
            let grant = grant.clone();
            async move { serve(Some(worker), Some(&pipe), grant, endpoint, 1).await }
        });
        client
            .send(&json!({"grant":grant,"op":{"text":{"endpoint":endpoint,"sequence":1}}}))
            .await
            .unwrap();
        let accepted = client.receive().await.unwrap();
        assert_eq!(accepted["state"], "text");
        assert!(accepted.get("radio_ingress").is_none());
        client.send(&json!({"grant":grant,"op":{"text":{"endpoint":endpoint,"sequence":1,"send":{"token":0,"expires":expires,"offset":0,"length":1,"bytes_b64":"YQ=="}}}})).await.unwrap();
        let refused = client.receive().await.unwrap();
        assert_eq!(refused["state"], "refused");
        assert!(refused.get("sent").is_none());
        drop(client);
        assert!(job.await.unwrap().is_none());
    }
}
