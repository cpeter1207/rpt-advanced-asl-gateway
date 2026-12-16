//! One station's reversible, credential-free listener selection. Existing
//! calls remain on their original owners until the station retires them.
use rpt_advanced_asl_gateway::iax::{
    Network,
    managed::{Authority, Listeners},
    playout::Delays,
};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    num::{NonZeroU16, NonZeroU64},
};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    account_id: Uuid,
    generation: NonZeroU64,
    node: NonZeroU64,
    port: NonZeroU16,
    jitter_ms: [u32; 3],
    codecs: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Transition {
    Apply {
        ticket: NonZeroU64,
        basis: u64,
        rows: BTreeMap<String, Record>,
    },
    Publish {
        ticket: NonZeroU64,
    },
    Reverse {
        ticket: NonZeroU64,
    },
    Finish {
        ticket: NonZeroU64,
    },
}

type Rows = BTreeMap<[u8; 16], (Authority, Delays)>;

struct Pending {
    ticket: NonZeroU64,
    rows: Rows,
    published: bool,
}

#[derive(Default)]
pub(super) struct Group {
    active: Rows,
    pending: Option<Pending>,
}

impl Group {
    pub fn current(&self, listeners: &Listeners, ticket: NonZeroU64) -> bool {
        self.pending.is_none() && listeners.basis() == Some(ticket)
    }
    pub fn delays(&self, local: Authority) -> Option<Delays> {
        let (selected, delays) = self.active.get(&local.station)?;
        (*selected == local).then_some(*delays)
    }
    pub fn transition(
        &mut self,
        listeners: &mut Listeners,
        network: &Network,
        change: Transition,
    ) -> Option<(NonZeroU64, &'static str)> {
        match change {
            Transition::Apply {
                ticket,
                basis,
                rows,
            } => {
                let mut next = Rows::new();
                let mut codecs = BTreeMap::new();
                let mut accounts = Vec::new();
                for (key, record) in rows {
                    let authority = Authority {
                        station: *Uuid::parse_str(&key).ok()?.as_bytes(),
                        account: *record.account_id.as_bytes(),
                        generation: record.generation,
                        port: record.port,
                        wire: record.node,
                    };
                    let [low, initial, high] = record.jitter_ms;
                    let delays = Delays::new(low, initial, high)?;
                    let mut policy = BTreeMap::new();
                    for (remote, order) in record.codecs {
                        if remote.len() > 63
                            || !remote.bytes().all(|b| b.is_ascii_digit())
                            || order.is_empty()
                            || order.iter().any(String::is_empty)
                        {
                            return None;
                        }
                        policy.insert(remote, order.into());
                    }
                    if !policy.is_empty() {
                        codecs.insert(authority.wire, policy);
                    }
                    accounts.push(authority);
                    next.insert(authority.station, (authority, delays));
                }
                listeners
                    .prepare_with_codecs(NonZeroU64::new(basis), ticket, &accounts, codecs)
                    .ok()?;
                self.pending = Some(Pending {
                    ticket,
                    rows: next,
                    published: false,
                });
                // A failed native bind may have changed earlier sockets.
                // Retain the exact journal for an explicit reverse.
                let applied = listeners
                    .apply(ticket, network.client(), |server| {
                        network.enable_listener(server)
                    })
                    .is_ok();
                Some((ticket, if applied { "applied" } else { "refused" }))
            }
            Transition::Publish { ticket } => {
                let stage = self.pending.as_mut().filter(|s| !s.published)?;
                listeners.publish(ticket).ok()?;
                stage.published = true;
                Some((ticket, "published"))
            }
            Transition::Reverse { ticket } => {
                self.pending.as_ref().filter(|s| s.ticket == ticket)?;
                if listeners.reverse(ticket).is_err() {
                    return Some((ticket, "refused"));
                }
                self.pending = None;
                Some((ticket, "reversed"))
            }
            Transition::Finish { ticket } => {
                self.pending.as_ref()?.published.then_some(())?;
                listeners.finish(ticket).ok()?;
                self.active = self.pending.take()?.rows;
                Some((ticket, "finished"))
            }
        }
    }
}

#[cfg(test)]
#[test]
fn a_failed_reverse_retains_the_pending_journal() {
    let ticket = NonZeroU64::MIN;
    let mut group = Group {
        pending: Some(Pending {
            ticket,
            rows: Rows::new(),
            published: false,
        }),
        ..Default::default()
    };
    let mut listeners = Listeners::default();
    let sdk = std::env::var("RPT_ADVANCED_LIBDIR").unwrap();
    let network = unsafe { Network::load(std::path::Path::new(&sdk)) }.unwrap();
    assert_eq!(
        group.transition(&mut listeners, &network, Transition::Reverse { ticket }),
        Some((ticket, "refused"))
    );
    assert!(group.pending.is_some());
}
