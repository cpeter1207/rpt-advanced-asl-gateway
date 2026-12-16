//! Resolve a single station-controlled listener selection without retaining its frame.
use base64::{Engine, engine::general_purpose::STANDARD};
use rpt_advanced_asl_gateway::{
    iax::managed::{Authority, Listeners},
    registration::{ManagedRegistrar, RegistrarIdentity},
};
use rptadv_json::{BorrowedChildren, decode_borrowed};
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU16, NonZeroU64};
use uuid::Uuid;
use zeroize::Zeroizing;

#[cfg(test)]
mod tests;

/// An exact worker, station incarnation, operation and ASL account selection.
#[derive(Deserialize, Serialize, Eq, PartialEq)]
pub(super) struct Grant {
    pub worker: Uuid,
    pub station: Uuid,
    request_id: Uuid,
    #[serde(flatten)]
    scope: Scope,
}

#[derive(Deserialize, Serialize, Eq, PartialEq)]
#[serde(untagged, deny_unknown_fields)]
enum Scope {
    Account {
        port_id: Uuid,
        account_id: Uuid,
        generation: NonZeroU64,
    },
    Group {
        listener_id: Uuid,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request<'a> {
    op: &'a str,
    grant: Grant,
    #[serde(borrow)]
    account: Option<Account<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Account<'a> {
    node: NonZeroU64,
    port: NonZeroU16,
    codecs: Vec<String>,
    #[serde(borrow)]
    registrar: Option<Registrar<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registrar<'a> {
    url: &'a str,
    interval_s: u16,
    record_version: Uuid,
    credential_b64: &'a str,
}

impl Registrar<'_> {
    /// A distinct, versioned credential is usable only by this HTTPS registrar.
    fn prepare(&self, authority: Authority) -> Option<ManagedRegistrar> {
        let url = url::Url::parse(self.url).ok()?;
        if url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || !(30..=600).contains(&self.interval_s)
            || self.record_version.is_nil()
        {
            return None;
        }
        let mut secret = Zeroizing::new([0u8; 4096]);
        let size = STANDARD
            .decode_slice(self.credential_b64, secret.as_mut())
            .ok()?;
        ManagedRegistrar::prepare(
            RegistrarIdentity {
                station: authority.station,
                account: authority.account,
                record_version: *self.record_version.as_bytes(),
                attempt: authority.generation,
            },
            authority.wire,
            Some(self.url),
            authority.port,
            self.interval_s,
            Some(std::str::from_utf8(&secret[..size]).ok()?),
        )
    }
}

/// Guard against duplicate keys and positional arrays posing as records.
/// Neither pass builds a JSON value containing the credential.
fn parse<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Option<T> {
    let BorrowedChildren::Object(fields) = decode_borrowed(bytes).ok()?.children else {
        return None;
    };
    if !matches!(fields.get("grant")?.children, BorrowedChildren::Object(_)) {
        return None;
    }
    if let BorrowedChildren::Object(op) = &fields.get("op")?.children {
        let action = op
            .get("dial")
            .or_else(|| op.get("listen"))
            .or_else(|| op.get("playout"))
            .or_else(|| op.get("transition"))?;
        let BorrowedChildren::Object(body) = &action.children else {
            return None;
        };
        if let Some(rows) = body.get("rows") {
            let BorrowedChildren::Object(data) = &rows.children else {
                return None;
            };
            if data
                .values()
                .any(|r| !matches!(r.children, BorrowedChildren::Object(_)))
            {
                return None;
            }
        }
    }
    if let Some(account) = fields.get("account") {
        let BorrowedChildren::Object(account) = &account.children else {
            return None;
        };
        if account
            .get("registrar")
            .is_some_and(|v| !matches!(v.children, BorrowedChildren::Object(_)))
        {
            return None;
        }
    }
    serde_json::from_slice(bytes).ok()
}

/// The socket and service choose the only capability offered to the station.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Role {
    Listener,
    Dial,
    Registration,
}

/// Listeners stay dormant through preparation. Reversal and withdrawal own their exact ticket.
pub(super) struct Selection {
    pub grant: Grant,
    pub authority: Option<Authority>,
    pub group: Option<crate::group::Group>,
    pub codecs: std::sync::Arc<[String]>,
    pub listeners: Listeners,
    pub dial_only: bool,
    pub registrar: Option<ManagedRegistrar>,
}

impl Selection {
    pub fn decode(bytes: &[u8], worker: Uuid, role: Role) -> Option<Self> {
        let dial_only = role == Role::Dial;
        let Request { op, grant, account } = parse(bytes)?;
        if grant.worker != worker || grant.station.is_nil() || grant.request_id.is_nil() {
            return None;
        }
        let (port_id, account_id, generation) = match grant.scope {
            Scope::Account {
                port_id,
                account_id,
                generation,
            } => (port_id, account_id, generation),
            Scope::Group { listener_id } => {
                if role != Role::Listener
                    || op != "prepare_group"
                    || listener_id.is_nil()
                    || account.is_some()
                {
                    return None;
                }
                return Some(Self {
                    grant,
                    authority: None,
                    group: Some(crate::group::Group::default()),
                    codecs: std::sync::Arc::from([]),
                    listeners: Listeners::default(),
                    dial_only,
                    registrar: None,
                });
            }
        };
        let account = account?;
        let authority = Authority {
            station: *port_id.as_bytes(),
            account: *account_id.as_bytes(),
            generation,
            wire: account.node,
            port: account.port,
        };
        if role == Role::Registration {
            if op != "prepare_registration"
                || !account.codecs.is_empty()
                || port_id.is_nil()
                || account_id.is_nil()
            {
                return None;
            }
            return Some(Self {
                grant,
                // Retain the versioned credential, never an IAX lease.
                authority: None,
                group: None,
                codecs: std::sync::Arc::from([]),
                listeners: Listeners::default(),
                dial_only,
                registrar: Some(account.registrar?.prepare(authority)?),
            });
        }
        if op != if dial_only { "prepare_dial" } else { "prepare" }
            || dial_only && account.registrar.is_some()
            || account.codecs.is_empty()
        {
            return None;
        }
        let mut listeners = Listeners::default();
        let codecs: std::sync::Arc<[String]> = account.codecs.into();
        let defaults = [(String::new(), codecs.clone())].into();
        listeners
            .prepare_with_codecs(
                None,
                authority.generation,
                &[authority],
                [(authority.wire, defaults)].into(),
            )
            .ok()?;
        let registrar = match account.registrar {
            Some(settings) => Some(settings.prepare(authority)?),
            None => None,
        };
        Some(Self {
            grant,
            authority: Some(authority),
            group: None,
            codecs,
            listeners,
            dial_only,
            registrar,
        })
    }

    /// Local adoption and the asynchronous HTTPS result are separate observations.
    pub fn registration(&self) -> &'static str {
        match self.registrar.as_ref().map(ManagedRegistrar::state) {
            None => "off",
            Some(state) => state.label(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Action {
    Activate,
    Dial(crate::dial::Request),
    Listen(crate::dial::Request),
    Playout(crate::dial::Edit),
    Transition(crate::group::Transition),
    Observe,
    Withdraw,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    op: Action,
    grant: Grant,
}

impl Grant {
    pub fn command(&self, bytes: &[u8]) -> Option<Action> {
        let command: Command = parse(bytes)?;
        (command.grant == *self).then_some(command.op)
    }
}
