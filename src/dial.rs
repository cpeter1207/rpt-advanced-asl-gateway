//! Ordinary numeric legs. Only the station resolves an address,
//! authorizes a call and decides whether the resulting PCM can reach a radio.
use super::{Control, EXCHANGE, Network, Selection, json, reply, timeout};
use rpt_advanced_asl_gateway::{
    iax::{IaxPeer, managed::Listeners, playout::Delays},
    registry::{Member, Registry, Row},
};
use rptadv_gateway_pcm::{Grant as Attachment, now_ns};
use serde::Deserialize;
use std::net::SocketAddr;
use tokio::task::JoinSet;
use uuid::Uuid;

#[derive(Clone, Copy, Deserialize, serde::Serialize)]
enum Profile {
    #[serde(rename = "asl-v1")]
    Asl,
    #[serde(rename = "asl-v2")]
    Scheduled,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Lease {
    Supervised,
    Shared,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    endpoint: Uuid,
    sequence: u64,
    destination: Option<String>,
    address: Option<SocketAddr>,
    expires: u64,
    ticket: Option<std::num::NonZeroU64>,
    jitter_ms: Option<[u32; 3]>,
    events: Option<Profile>,
    lease: Option<Lease>,
    text: Option<crate::sideband::Profile>,
}

/// An unattached peer moving once between serialized owners.
struct Answer(IaxPeer);
// SAFETY: IAX2 ABI 2 grants one serialized owner and retains no caller
// borrow after dial or admission. The network executor explicitly permits
// exclusive movable jitter. No peer callback has been attached. The original
// task relinquishes the unique handle, which retains its descriptor and catalog.
unsafe impl Send for Answer {}

impl Answer {
    fn into_peer(self) -> IaxPeer {
        self.0
    }
}

fn available(
    shared: bool,
    count: usize,
    text: Option<crate::sideband::Profile>,
    supports_radio: bool,
) -> bool {
    count < (if shared { 16 } else { 1 })
        && (!text.is_some_and(crate::sideband::Profile::radio_ingress) || supports_radio)
}

// The native probe is meaningful only for the radio profile. Check the
// deadline after it returns, before announcing a usable peer.
fn can_answer(radio: bool, expires: u64, probe: impl FnOnce() -> bool) -> bool {
    (!radio || probe()) && now_ns() < expires
}

#[derive(Default)]
pub(super) struct Calls {
    sequence: u64,
    live: JoinSet<()>,
    shared: bool,
    current: Vec<Current>,
}

impl Calls {
    pub async fn stop(&mut self) {
        self.current.clear();
        self.live.shutdown().await;
    }

    pub async fn start(
        &mut self,
        control: &mut Control,
        network: &Network,
        selection: &Selection,
        request: Request,
        listen: Option<&mut Listeners>,
    ) -> Option<()> {
        while self.live.try_join_next().is_some() {}
        self.current.retain(|leg| leg.registry.strong_count() != 0);
        let now = now_ns();
        if selection.dial_only
            && (listen.is_some()
                || self.sequence != 0
                || !matches!(request.events, Some(Profile::Scheduled)))
        {
            return None;
        }
        let scheduled = matches!(request.events, Some(Profile::Scheduled));
        if request.text.is_some() && !scheduled {
            return None;
        }
        let shared = matches!(request.lease, Some(Lease::Shared));
        if shared {
            if listen.is_none() || !matches!(request.events, Some(Profile::Scheduled)) {
                return None;
            }
        } else if request.lease.is_some() && !selection.dial_only {
            return None;
        }
        if self.sequence != 0 && self.shared != shared {
            return None;
        }
        self.shared = shared;
        if request.endpoint.is_nil()
            || request.sequence != self.sequence.checked_add(1)?
            || request.expires <= now
            || request.expires > now + 600_000_000_000
        {
            return None;
        }
        let settings = match (selection.group.as_ref(), request.ticket, request.jitter_ms) {
            (None, None, Some([minimum, initial, maximum])) => {
                Some(Delays::new(minimum, initial, maximum)?)
            }
            (Some(group), Some(ticket), None)
                if shared && group.current(listen.as_deref()?, ticket) =>
            {
                None
            }
            _ => return None,
        };
        self.sequence = request.sequence;
        let grant = &selection.grant;
        let mut response = json!({"grant":grant,"endpoint":request.endpoint,"sequence":request.sequence,"state":"refused"});
        if shared {
            response["lease"] = json!("shared");
        }
        if let Some(ticket) = request.ticket {
            response["ticket"] = json!(ticket);
        }
        if !available(
            shared,
            self.live.len(),
            request.text,
            network.supports_radio_ingress(),
        ) || self
            .current
            .iter()
            .any(|leg| leg.endpoint == request.endpoint)
        {
            return reply(control, response).await;
        }
        let refusal = response.clone();
        let answer = match (listen, request.destination, request.address) {
            (Some(listeners), None, None) => {
                crate::inbound::listen(
                    control,
                    selection.authority,
                    listeners,
                    response.clone(),
                    request.expires,
                )
                .await?
            }
            (None, Some(destination), Some(address)) => {
                if address.port() == 0
                    || !(1..=63).contains(&destination.len())
                    || !destination.bytes().all(|b| b.is_ascii_digit())
                {
                    return None;
                }
                let client = network.client().clone();
                let authority = selection.authority?;
                let local = authority.wire.to_string();
                let codecs = selection.codecs.clone();
                // Never move a prepared or attached peer off its owner or retry a lost dial.
                tokio::select! {
                    biased;
                    ()=control.interrupted()=>return None,
                    result=async {
                        tokio::task::spawn_blocking(move || {
                            client.dial_with_codecs(address,&local,&destination,&codecs,4000).map(Answer)
                        }).await
                    } => result.ok()?.ok().map(|Answer(peer)|(authority,peer)),
                }
            }
            _ => return None,
        };
        let Some((authority, mut peer)) = answer else {
            return reply(control, response).await;
        };
        let rate = peer.sample_rate_hz();
        let registry = Registry::new(grant.station, grant.worker);
        let delays = if let Some(delays) = settings {
            delays
        } else {
            response["port_id"] = json!(Uuid::from_bytes(authority.station));
            selection.group.as_ref()?.delays(authority)?
        };
        registry
            .confirm(Some(Row { authority, delays }), false)
            .ok()?
            .then_some(())?;
        let playout = network.prepare_managed_playout(&mut peer, delays).ok()?;
        let radio_ingress = request
            .text
            .is_some_and(crate::sideband::Profile::radio_ingress);
        if !can_answer(radio_ingress, request.expires, || {
            peer.supports_radio_ingress()
        }) {
            return reply(control, refusal).await;
        }
        let member = Member::publish(&registry, authority, delays, playout)?;
        // Only the explicit supervised profiles may replace the setup deadline
        // with the station's live control lease. Individual PCM, event and
        // native-receipt deadlines never inherit the longer lifetime.
        let expires = if request.lease.is_some() {
            if !shared {
                response["lease"] = json!("supervised");
            }
            u64::MAX
        } else {
            request.expires
        };
        let attachment = Attachment {
            station: grant.station,
            worker: grant.worker,
            endpoint: request.endpoint,
            generation: self.sequence,
            downlink: 0,
            uplink: 0,
            rate,
            expires,
        };
        response["state"] = json!("answered");
        response["codec"] = json!(peer.codec()?);
        response["rate"] = json!(rate);
        if let Some(profile) = request.text {
            response["text"] = json!(profile);
        }
        if let Some(profile) = request.events {
            response["events"] = json!(profile);
        }
        if scheduled {
            let elapsed = u64::from(peer.elapsed_ms()) * 1_000_000;
            response["origin_ns"] = json!(now_ns().checked_sub(elapsed)?);
        }
        reply(control, response.clone()).await?;
        let (mut owner, mut audio) = timeout(EXCHANGE, member.attach(control.as_ref(), attachment))
            .await
            .ok()?
            .ok()?;
        let events = request.events.map(|_| owner.events()).transpose().ok()?;
        let queue = scheduled
            .then(|| owner.scheduled_receiver())
            .transpose()
            .ok()?;
        let text = if request.text.is_some() {
            let descriptor = crate::sideband::take(control).await?;
            let Ok(channel) = crate::sideband::authenticate(control, descriptor) else {
                return reply(control, refusal).await;
            };
            Some((
                channel,
                if radio_ingress {
                    owner.radio_ingress_pipe(&mut audio).ok()?
                } else {
                    rpt_advanced_asl_gateway::iax::text::TextPipe::new(expires)
                },
            ))
        } else {
            None
        };
        let text_grant = json!(grant);
        let endpoint = request.endpoint;
        let sequence = request.sequence;
        response["state"] = json!("attached");
        // A supervised PCM lease outlives setup only once attachment succeeds.
        // Consume both ordered offers before refusing this leg so the parent
        // stream stays aligned for other calls and withdrawal.
        let remaining = request.expires.saturating_sub(now_ns());
        if remaining == 0 {
            return reply(control, refusal).await;
        }
        timeout(
            EXCHANGE.min(std::time::Duration::from_nanos(remaining)),
            control.send(&response),
        )
        .await
        .ok()?
        .ok()?;
        (now_ns() < request.expires).then_some(())?;
        let answer = Answer(peer);
        let pump = move || async move {
            let peer = answer.into_peer();
            let (channel, pipe) = text.unzip();
            tokio::select! {
                _ = owner.run() => {},
                _ = peer.exchange_with_text(audio, expires, events, queue, pipe.as_deref()) => {},
                _ = crate::sideband::serve(channel, pipe.as_deref(), text_grant, endpoint, sequence) => {},
            }
        };
        let stop = if shared {
            // An incoming NEW retains its synchronous native callback during
            // authorization. Keep each established endpoint off that thread.
            // The server's async executor continues routing existing peers.
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let runtime = tokio::runtime::Handle::current();
            self.live.spawn_blocking(move || {
                runtime.block_on(async move {
                    tokio::select! {biased;_=rx=>{},()=pump()=>{}}
                })
            });
            Some(tx)
        } else {
            self.live.spawn_local(pump());
            None
        };
        if scheduled {
            self.current.push(Current {
                authority,
                endpoint: request.endpoint,
                sequence: self.sequence,
                last_edit: 0,
                registry: std::sync::Arc::downgrade(&registry),
                _stop: stop,
            });
        }
        Some(())
    }
}

/// One immutable change on one selected peer. The station retains both the
/// candidate tuple and the original tuple needed for a reversal.
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Edit {
    endpoint: Uuid,
    sequence: u64,
    id: u64,
    jitter_ms: [u32; 3],
}

struct Current {
    authority: rpt_advanced_asl_gateway::iax::managed::Authority,
    endpoint: Uuid,
    sequence: u64,
    last_edit: u64,
    registry: std::sync::Weak<Registry>,
    _stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Calls {
    /// Keep media on its current owner. A missing live member cannot turn
    /// an empty registry into a false positive confirmation.
    pub async fn playout(
        &mut self,
        control: &mut Control,
        selection: &Selection,
        edit: Edit,
    ) -> Option<()> {
        let Some(current) = self
            .current
            .iter_mut()
            .find(|leg| leg.endpoint == edit.endpoint)
        else {
            self.shared.then_some(())?;
            return reply(
                control,
                json!({"grant":selection.grant,"playout":edit,"state":"refused"}),
            )
            .await;
        };
        if edit.sequence != current.sequence || edit.id != current.last_edit.checked_add(1)? {
            return None;
        }
        let [minimum, initial, maximum] = edit.jitter_ms;
        let row = Row {
            authority: current.authority,
            delays: Delays::new(minimum, initial, maximum)?,
        };
        current.last_edit = edit.id;
        let state = settle(|| match current.registry.upgrade() {
            Some(registry) => Some(registry.edit(row)),
            None => self
                .shared
                .then_some(Err(rpt_advanced_asl_gateway::iax::IaxError::Operation)),
        })
        .await?;
        reply(
            control,
            json!({"grant":selection.grant,"playout":edit,"state":state}),
        )
        .await
    }
}

async fn settle(
    mut poll: impl FnMut() -> Option<Result<bool, rpt_advanced_asl_gateway::iax::IaxError>>,
) -> Option<&'static str> {
    timeout(EXCHANGE / 2, async {
        loop {
            match poll()? {
                Ok(true) => return Some("applied"),
                Err(_) => return Some("refused"),
                Ok(false) => tokio::time::sleep(std::time::Duration::from_millis(2)).await,
            }
        }
    })
    .await
    .ok()?
}
#[cfg(test)]
#[tokio::test]
async fn only_a_native_reply_can_complete_a_playout_edit() {
    use rpt_advanced_asl_gateway::iax::IaxError;
    for (finish, expected) in [
        (Some(Err(IaxError::Operation)), Some("refused")),
        (None, None),
    ] {
        let mut poll = Some(Ok(false));
        assert_eq!(settle(|| poll.take().or(finish)).await, expected);
    }
}

#[cfg(test)]
#[test]
fn shared_listener_never_exceeds_the_owner_bound() {
    assert!(available(true, 15, None, false));
    assert!(!available(true, 16, None, true));
    assert!(!available(false, 1, None, true));
}

#[cfg(test)]
#[test]
fn radio_profile_requires_both_observation_slots_before_call_setup() {
    use crate::sideband::Profile::{Asl, RadioIngress};
    assert!(available(false, 0, None, false));
    assert!(available(false, 0, Some(Asl), false));
    assert!(!available(false, 0, Some(RadioIngress), false));
    assert!(!available(true, 1, Some(RadioIngress), false));
    assert!(available(true, 1, Some(RadioIngress), true));
}

#[cfg(test)]
#[test]
fn legacy_answer_skips_the_probe_and_a_failed_probe_refuses_radio() {
    assert!(can_answer(false, u64::MAX, || panic!("legacy probe")));
    assert!(!can_answer(true, u64::MAX, || false));
    assert!(can_answer(true, u64::MAX, || true));
    assert!(!can_answer(true, now_ns(), || true));
}
