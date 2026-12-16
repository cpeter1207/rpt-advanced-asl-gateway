//! Synchronous NEW admission on one explicitly selected listener.
//! No peer task or audio callback waits for a station decision.
use super::{Control, EXCHANGE, json, reply, timeout};
use rpt_advanced_asl_gateway::iax::{
    IaxPeer,
    managed::{Authority, Incoming, Listeners},
};
use rptadv_gateway_pcm::now_ns;
use serde_json::Value;
use std::{
    net::IpAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

struct Admission<'a> {
    control: &'a mut Control,
    local: Option<Authority>,
    query: Value,
    expires: u64,
    asked: bool,
    failed: bool,
    approved: Option<(Authority, String, IpAddr)>,
    peer: Option<(Authority, IaxPeer)>,
}

#[cfg(test)]
mod tests;

impl Admission<'_> {
    // Keep the original standalone admission rule: consume the proof once,
    // then transfer the peer only to a matching current datagram owner.
    fn complete_peer(
        &mut self,
        local: Authority,
        remote: &str,
        source: &str,
        admit: impl FnOnce(&mut Self),
    ) {
        if let Some((approved, name, address)) = self.approved.take()
            && local == approved
            && name == remote
            && source.parse::<IpAddr>() == Ok(address)
            && now_ns() < self.expires
        {
            admit(self);
        }
    }

    fn ask(&mut self, local: Authority, remote: &str, source: IpAddr) -> Option<bool> {
        let mut question = self.query.clone();
        if self.local.is_none() {
            question["port_id"] = json!(uuid::Uuid::from_bytes(local.station));
        }
        question["state"] = json!("authorize");
        question["remote"] = json!(remote);
        question["source"] = json!(source);
        // The provider lends a peer on this thread only. The bounded control
        // exchange borrows just the stream, never the provider or a peer.
        let control = &mut *self.control;
        let runtime = tokio::runtime::Handle::current();
        let answer = std::thread::scope(|scope| {
            std::thread::Builder::new()
                .spawn_scoped(scope, || {
                    runtime.block_on(async {
                        timeout(EXCHANGE, async {
                            control.send(&question).await?;
                            control.receive().await
                        })
                        .await
                        .ok()?
                        .ok()
                    })
                })
                .ok()?
                .join()
                .ok()?
        })?;
        let approved = answer["state"] == "allow";
        question["state"] = json!(if approved { "allow" } else { "deny" });
        (question == answer).then_some(approved)
    }
}

impl Incoming for Admission<'_> {
    fn individual(
        &mut self,
        poll: impl FnOnce(&mut Self) -> Result<bool, rpt_advanced_asl_gateway::iax::IaxError>,
    ) -> Result<bool, rpt_advanced_asl_gateway::iax::IaxError> {
        let result = poll(self);
        // A proof can never cross the provider's datagram boundary.
        self.approved = None;
        result
    }
    fn authorize(&mut self, local: Authority, remote: &str, source: &str) -> bool {
        if self.asked || self.local.is_some_and(|id| id != local) || remote.len() > 63 {
            return false;
        }
        self.asked = true;
        let Ok(source) = source.parse::<IpAddr>() else {
            return false;
        };
        self.failed = true;
        let Some(approved) = self.ask(local, remote, source) else {
            return false;
        };
        self.failed = false;
        if !approved || now_ns() >= self.expires {
            return false;
        }
        self.approved = Some((local, remote.into(), source));
        true
    }

    fn accept(&mut self, local: Authority, remote: &str, source: &str, peer: IaxPeer) {
        self.complete_peer(local, remote, source, |owner| {
            owner.peer = Some((local, peer))
        });
    }
}

pub(super) async fn listen(
    control: &mut Control,
    local: Option<Authority>,
    listeners: &mut Listeners,
    mut query: Value,
    expires: u64,
) -> Option<Option<(Authority, IaxPeer)>> {
    query["state"] = json!("listening");
    reply(control, query.clone()).await?;
    let mut admission = Admission {
        control,
        local,
        query,
        expires,
        asked: false,
        failed: false,
        approved: None,
        peer: None,
    };
    let deadline = expires.min(now_ns() + 250_000_000);
    while now_ns() < deadline && !admission.asked {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
        listeners.poll(now as u32, &mut admission).ok()?;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    (!admission.failed).then_some(admission.peer)
}
