//! Dormant and reversible membership for the standalone ASL listener owner.

use super::{IaxClient, IaxError, IaxPeer, IaxServer};
use std::ffi::c_char;
use std::ffi::c_void;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    net::{Ipv4Addr, SocketAddr},
    num::{NonZeroU16, NonZeroU64},
    sync::Arc,
};

const MAX_IAX_DATAGRAMS_PER_POLL: usize = 256;

fn drain_iax_datagrams(
    mut poll: impl FnMut() -> Result<bool, crate::iax::IaxError>,
) -> Result<(), crate::iax::IaxError> {
    for _ in 0..MAX_IAX_DATAGRAMS_PER_POLL {
        if !poll()? {
            break;
        }
    }
    Ok(())
}

/// Exact local identity supplied by the authenticated product selection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Authority {
    /// Registered local port UUID, independent of the operator's display key.
    pub station: [u8; 16],
    /// Registered account UUID. Deleting and recreating an account changes this.
    pub account: [u8; 16],
    /// Generation of this account authority, stable for retained peer media.
    pub generation: NonZeroU64,
    /// Numeric IAX called/calling number on the wire.
    pub wire: NonZeroU64,
    /// UDP port shared by accounts at this local endpoint.
    pub port: NonZeroU16,
}

type Groups = BTreeMap<NonZeroU16, BTreeMap<NonZeroU64, Authority>>;
type CodecOrders = BTreeMap<NonZeroU64, BTreeMap<String, Arc<[String]>>>;

enum Change {
    Added(NonZeroU16),
    Membership(NonZeroU16),
}

struct Transition {
    ticket: NonZeroU64,
    desired: Groups,
    codecs: CodecOrders,
    started: bool,
    applied: bool,
    published: bool,
    touched: Vec<Change>,
}

/// Single foreground owner of server handles. Existing sockets remain owned through reversal.
#[derive(Default)]
pub struct Listeners {
    serial: Option<NonZeroU64>,
    last_ticket: Option<NonZeroU64>,
    active: Groups,
    codecs: CodecOrders,
    sockets: BTreeMap<NonZeroU16, IaxServer>,
    pending: Option<Transition>,
}

impl Listeners {
    /// Current confirmed serial, independent of a pending preparation.
    pub fn basis(&self) -> Option<NonZeroU64> {
        self.serial
    }

    /// Stage only selected, enabled accounts; reserve no socket or external resource.
    pub fn prepare(
        &mut self,
        basis: Option<NonZeroU64>,
        ticket: NonZeroU64,
        accounts: &[Authority],
    ) -> Result<(), IaxError> {
        self.prepare_with_codecs(basis, ticket, accounts, CodecOrders::new())
    }

    /// Stage the numeric authorities and their next-call codec policies together.
    pub fn prepare_with_codecs(
        &mut self,
        basis: Option<NonZeroU64>,
        ticket: NonZeroU64,
        accounts: &[Authority],
        codecs: CodecOrders,
    ) -> Result<(), IaxError> {
        if self.pending.is_some()
            || basis != self.serial
            || self.last_ticket.is_some_and(|old| ticket <= old)
        {
            return Err(IaxError::Operation);
        }
        let desired = groups(accounts)?;
        self.pending = Some(Transition {
            ticket,
            desired,
            codecs,
            started: false,
            applied: false,
            published: false,
            touched: Vec::new(),
        });
        self.last_ticket = Some(ticket);
        Ok(())
    }
}

fn groups(accounts: &[Authority]) -> Result<Groups, IaxError> {
    let mut desired = Groups::new();
    let mut wires = BTreeSet::new();
    let mut stations = BTreeSet::new();
    let mut bindings = BTreeSet::new();
    for &account in accounts {
        if account.station == [0; 16]
            || account.account == [0; 16]
            || !wires.insert(account.wire)
            || !stations.insert(account.station)
            || !bindings.insert(account.account)
        {
            return Err(IaxError::InvalidParameters);
        }
        desired
            .entry(account.port)
            .or_default()
            .insert(account.wire, account);
    }
    Ok(desired)
}

fn configure(
    server: &mut IaxServer,
    members: &BTreeMap<NonZeroU64, Authority>,
    codecs: &CodecOrders,
) -> Result<(), IaxError> {
    let nodes: Vec<_> = members.keys().map(ToString::to_string).collect();
    let orders = members
        .keys()
        .zip(&nodes)
        .filter_map(|(wire, node)| codecs.get(wire).map(|orders| (node.as_str(), orders)));
    let default = orders.clone().find_map(|(_, orders)| orders.get(""));
    let defaults = default.into_iter().map(|codecs| ("", "", codecs.as_ref()));
    let overrides = orders.flat_map(|(node, orders)| {
        orders
            .iter()
            .filter(|(remote, _)| !remote.is_empty())
            .map(move |(remote, codecs)| (node, remote.as_str(), codecs.as_ref()))
    });
    server.configure_codecs(&nodes, defaults.chain(overrides))
}

impl Listeners {
    /// Bind new ports and change retained memberships. Keep the previous membership
    /// and all fallible updates until the aggregate releases or reverses this attempt.
    pub fn apply(
        &mut self,
        ticket: NonZeroU64,
        client: &IaxClient,
        mut enable: impl FnMut(&mut IaxServer) -> Result<(), IaxError>,
    ) -> Result<(), IaxError> {
        let stage = self
            .pending
            .as_mut()
            .filter(|s| s.ticket == ticket)
            .ok_or(IaxError::Operation)?;
        if stage.applied {
            return Ok(());
        }
        if stage.started {
            return Err(IaxError::Operation);
        }
        stage.started = true;
        for (&port, members) in &stage.desired {
            if let Some(server) = self.sockets.get_mut(&port) {
                if !self.active[&port].keys().eq(members.keys())
                    || members
                        .keys()
                        .any(|wire| self.codecs.get(wire) != stage.codecs.get(wire))
                {
                    // A failed provider update can leave its result uncertain. Reverse it too.
                    stage.touched.push(Change::Membership(port));
                    configure(server, members, &stage.codecs)?;
                }
            } else {
                let nodes: Vec<_> = members.keys().map(ToString::to_string).collect();
                let addr = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port.get()));
                let mut server = IaxServer::bind(client, addr, &nodes)?;
                if members.keys().any(|wire| stage.codecs.contains_key(wire)) {
                    configure(&mut server, members, &stage.codecs)?;
                }
                enable(&mut server)?;
                self.sockets.insert(port, server);
                stage.touched.push(Change::Added(port));
            }
        }
        stage.applied = true;
        Ok(())
    }

    /// Expose the candidate only at the aggregate confirmation barrier.
    pub fn publish(&mut self, ticket: NonZeroU64) -> Result<(), IaxError> {
        let stage = self
            .pending
            .as_mut()
            .filter(|s| s.ticket == ticket && s.applied)
            .ok_or(IaxError::Operation)?;
        stage.published = true;
        Ok(())
    }

    /// Retire withdrawn listeners once the aggregate commits and affected peer owners have drained.
    pub fn finish(&mut self, ticket: NonZeroU64) -> Result<(), IaxError> {
        if self.pending.is_none() && self.serial == Some(ticket) {
            return Ok(());
        }
        if !self
            .pending
            .as_ref()
            .is_some_and(|s| s.ticket == ticket && s.published)
        {
            return Err(IaxError::Operation);
        }
        let stage = self.pending.take().expect("checked attempt");
        self.sockets
            .retain(|port, _| stage.desired.contains_key(port));
        self.active = stage.desired;
        self.codecs = stage.codecs;
        self.serial = Some(ticket);
        Ok(())
    }

    /// Abort dormant selection or reverse actual mutations last-first. A failed
    /// reverse keeps its remaining journal, handles and admission fence for retry.
    pub fn reverse(&mut self, ticket: NonZeroU64) -> Result<(), IaxError> {
        if self.pending.is_none() && self.last_ticket == Some(ticket) && self.serial != Some(ticket)
        {
            return Ok(());
        }
        let stage = self
            .pending
            .as_mut()
            .filter(|s| s.ticket == ticket)
            .ok_or(IaxError::Operation)?;
        stage.published = false;
        stage.applied = false;
        while let Some(change) = stage.touched.last() {
            match change {
                Change::Added(port) => {
                    self.sockets.remove(port);
                }
                Change::Membership(port) => {
                    let server = self.sockets.get_mut(port).ok_or(IaxError::Operation)?;
                    configure(server, &self.active[port], &self.codecs)?;
                }
            }
            stage.touched.pop();
        }
        self.pending = None;
        Ok(())
    }

    /// Acquire the exact authority for a callback. Between apply and publish only
    /// accounts retained identically in both selections can admit new peers.
    pub fn authority(&self, port: NonZeroU16, wire: NonZeroU64) -> Option<Authority> {
        visible(&self.active, self.pending.as_ref(), port, wire)
    }

    /// Poll bounded NEW work on the frontend owner. Directory resolution runs on
    /// this non-media caller; the product rechecks the captured authority and ACL at admission.
    pub fn poll<A: Incoming>(
        &mut self,
        now_seconds: u32,
        admission: &mut A,
    ) -> Result<(), IaxError> {
        let mut first_error = None;
        for (&port, server) in &mut self.sockets {
            if let Err(error) = drain_iax_datagrams(|| {
                admission.individual(|admission| {
                    let mut context = Poll {
                        active: &self.active,
                        stage: self.pending.as_ref(),
                        port,
                        client: server._owner.clone(),
                        admission,
                    };
                    unsafe {
                        server.poll(
                            now_seconds,
                            Some(authorize::<A>),
                            Some(accept::<A>),
                            std::ptr::from_mut(&mut context).cast(),
                        )
                    }
                })
            }) {
                let _ = writeln!(
                    std::io::stderr(),
                    "IAX2 listener on UDP port {port} poll failed: {error}"
                );
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

fn visible(
    active: &Groups,
    stage: Option<&Transition>,
    port: NonZeroU16,
    wire: NonZeroU64,
) -> Option<Authority> {
    let old = active
        .get(&port)
        .and_then(|group| group.get(&wire))
        .copied();
    if let Some(s) = stage.filter(|s| s.started) {
        let new = s
            .desired
            .get(&port)
            .and_then(|group| group.get(&wire))
            .copied();
        if s.published || old == new { new } else { None }
    } else {
        old
    }
}

/// Admission operations on the non-media foreground owner. Both calls receive the
/// exact authority selected for this listener, independent of the native wire labels.
pub trait Incoming {
    /// Scope the callback state to the processing of one provider datagram.
    fn individual(
        &mut self,
        poll: impl FnOnce(&mut Self) -> Result<bool, IaxError>,
    ) -> Result<bool, IaxError>
    where
        Self: Sized,
    {
        poll(self)
    }
    /// Resolve the numeric peer and authenticate its source against current admission.
    fn authorize(&mut self, local: Authority, remote: &str, source: &str) -> bool;
    /// Recheck captured ownership and attach the uniquely transferred peer, or drop it.
    fn accept(&mut self, local: Authority, remote: &str, source: &str, peer: IaxPeer);
}

/// Until a separate station endpoint grant exists, refuse every call.
pub struct NoEndpoint;
impl Incoming for NoEndpoint {
    fn authorize(&mut self, _: Authority, _: &str, _: &str) -> bool {
        false
    }
    fn accept(&mut self, _: Authority, _: &str, _: &str, _: IaxPeer) {}
}

unsafe fn input<'a>(pointer: *const c_char, length: usize) -> Option<&'a str> {
    if length > isize::MAX as usize || (pointer.is_null() && length != 0) {
        return None;
    }
    let bytes = if length == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(pointer.cast(), length) }
    };
    std::str::from_utf8(bytes).ok()
}

struct Poll<'a, A> {
    active: &'a Groups,
    stage: Option<&'a Transition>,
    port: NonZeroU16,
    client: IaxClient,
    admission: &'a mut A,
}

impl<A> Poll<'_, A> {
    unsafe fn identity<'a>(
        &self,
        local: *const u8,
        llen: usize,
        remote: *const u8,
        rlen: usize,
        source: *const u8,
        slen: usize,
    ) -> Option<(Authority, &'a str, &'a str)> {
        // SAFETY: the matched server lends all three spans for this synchronous callback.
        let (local, remote, source) = unsafe {
            (
                input(local.cast(), llen)?,
                input(remote.cast(), rlen)?,
                input(source.cast(), slen)?,
            )
        };
        let wire: NonZeroU64 = local.parse().ok()?;
        if wire.to_string() != local
            || remote.is_empty()
            || !remote.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        Some((
            visible(self.active, self.stage, self.port, wire)?,
            remote,
            source,
        ))
    }
}

unsafe extern "C" fn authorize<A: Incoming>(
    ctx: *mut c_void,
    l: *const u8,
    ll: usize,
    r: *const u8,
    rl: usize,
    s: *const u8,
    sl: usize,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: poll installs a live exclusive context and provider-borrowed spans.
        let ctx = unsafe { &mut *ctx.cast::<Poll<'_, A>>() };
        let Some((a, remote, source)) = (unsafe { ctx.identity(l, ll, r, rl, s, sl) }) else {
            return -1;
        };
        i32::from(!ctx.admission.authorize(a, remote, source))
    }))
    .unwrap_or(-1)
}

unsafe extern "C" fn accept<A: Incoming>(
    ctx: *mut c_void,
    l: *const u8,
    ll: usize,
    r: *const u8,
    rl: usize,
    s: *const u8,
    sl: usize,
    raw: *mut c_void,
) -> i32 {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: this server transfers its matched, uniquely owned peer into the callback.
        let ctx = unsafe { &mut *ctx.cast::<Poll<'_, A>>() };
        let Some((a, remote, source)) = (unsafe { ctx.identity(l, ll, r, rl, s, sl) }) else {
            return -1;
        };
        let Ok(peer) = (unsafe { ctx.client.clone().adopt_inbound(raw) }) else {
            return -1;
        };
        // The C contract requires zero after we take the raw peer, including
        // on product refusal or unwind: its Rust owner will release it once.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ctx.admission.accept(a, remote, source, peer)
        }));
        0
    }))
    .unwrap_or(-1)
}

#[cfg(test)]
mod tests {
    #[test]
    fn inbound_listener_drains_queued_packets_but_bounds_each_cycle() {
        let mut received = 0;
        super::drain_iax_datagrams(|| {
            received += 1;
            Ok(received < 3)
        })
        .unwrap();
        assert_eq!(received, 3);

        received = 0;
        super::drain_iax_datagrams(|| {
            received += 1;
            Ok(true)
        })
        .unwrap();
        assert_eq!(received, super::MAX_IAX_DATAGRAMS_PER_POLL);
    }

    use super::*;
    use std::{net::UdpSocket, path::Path};

    fn number(value: u64) -> NonZeroU64 {
        value.try_into().unwrap()
    }
    fn account(value: u8, port: NonZeroU16) -> Authority {
        Authority {
            station: [value; 16],
            account: [value + 10; 16],
            generation: number(1),
            wire: number(716700 + u64::from(value)),
            port,
        }
    }

    #[test]
    fn listener_preparation_rejects_missing_authority_ids_without_reserving_the_ticket() {
        let mut listeners = Listeners::default();
        let local = account(1, NonZeroU16::new(1001).unwrap());
        let ticket = number(1);
        for invalid in [
            Authority {
                station: [0; 16],
                ..local
            },
            Authority {
                account: [0; 16],
                ..local
            },
        ] {
            assert_eq!(
                listeners.prepare(None, ticket, &[invalid]),
                Err(IaxError::InvalidParameters)
            );
            assert_eq!(listeners.basis(), None);
        }
        assert_eq!(listeners.prepare(None, ticket, &[local]), Ok(()));
    }

    #[test]
    fn polling_advances_an_independent_listener_after_a_group_error() {
        use super::super::{
            ServerAccept, ServerAuthorize,
            tests::{client_with_destroy, server_descriptor},
        };

        unsafe extern "C" fn destroy(_: *mut c_void) {}
        unsafe extern "C" fn first(
            _: *mut c_void,
            _: u32,
            _: ServerAuthorize,
            _: ServerAccept,
            _: *mut c_void,
        ) -> i32 {
            -1
        }
        unsafe extern "C" fn second(
            _: *mut c_void,
            _: u32,
            authorize: ServerAuthorize,
            accept: ServerAccept,
            ctx: *mut c_void,
        ) -> i32 {
            let (Some(authorize), Some(accept)) = (authorize, accept) else {
                return -1;
            };
            let (local, remote, source) = (b"716702", b"123", b"127.0.0.1");
            for (local, remote) in [
                ("0716702", "123"),
                ("716702", ""),
                ("716702", "N0CALL"),
                ("716709", "123"),
            ] {
                // SAFETY: the selected server context and borrowed strings remain live.
                let status = unsafe {
                    authorize(
                        ctx,
                        local.as_ptr(),
                        local.len(),
                        remote.as_ptr(),
                        remote.len(),
                        source.as_ptr(),
                        source.len(),
                    )
                };
                if status != -1 {
                    return -1;
                }
            }
            // Static spans and an ignored fake peer token live through these synchronous calls.
            if unsafe {
                authorize(
                    ctx,
                    local.as_ptr(),
                    local.len(),
                    remote.as_ptr(),
                    remote.len(),
                    source.as_ptr(),
                    source.len(),
                )
            } != 0
            {
                return -1;
            }
            // A stale local identity may be withdrawn after native authorization.
            // Neither an unknown identity nor an absent peer reaches the admission owner.
            for (identity, peer) in [
                ("716709", std::ptr::dangling_mut::<c_void>()),
                ("716702", std::ptr::null_mut()),
            ] {
                if unsafe {
                    accept(
                        ctx,
                        identity.as_ptr(),
                        identity.len(),
                        remote.as_ptr(),
                        remote.len(),
                        source.as_ptr(),
                        source.len(),
                        peer,
                    )
                } != -1
                {
                    return -1;
                }
            }
            unsafe {
                accept(
                    ctx,
                    local.as_ptr(),
                    local.len(),
                    remote.as_ptr(),
                    remote.len(),
                    source.as_ptr(),
                    source.len(),
                    std::ptr::dangling_mut::<c_void>(),
                )
            }
        }
        #[derive(Default)]
        struct Probe {
            authorized: Vec<Authority>,
            accepted: Vec<Authority>,
        }
        impl Incoming for Probe {
            fn authorize(&mut self, local: Authority, _: &str, _: &str) -> bool {
                self.authorized.push(local);
                true
            }
            fn accept(&mut self, local: Authority, _: &str, _: &str, _: IaxPeer) {
                self.accepted.push(local);
            }
        }

        let low = account(1, NonZeroU16::new(1001).unwrap());
        let high = account(2, NonZeroU16::new(1002).unwrap());
        let mut listeners = Listeners::default();
        for local in [low, high] {
            let mut api = server_descriptor();
            api.poll = if local == low {
                Some(first)
            } else {
                Some(second)
            };
            listeners.sockets.insert(
                local.port,
                IaxServer {
                    _owner: client_with_destroy(destroy),
                    api,
                    handle: std::ptr::NonNull::dangling(),
                },
            );
            listeners
                .active
                .entry(local.port)
                .or_default()
                .insert(local.wire, local);
        }

        let mut probe = Probe::default();
        for _ in 0..2 {
            assert_eq!(listeners.poll(0, &mut probe), Err(IaxError::Operation));
        }
        assert_eq!(probe.authorized, [high, high]);
        assert_eq!(probe.accepted, [high, high]);
    }

    fn check_wire(
        listeners: &mut Listeners,
        client: IaxClient,
        local: Authority,
        policy: Option<(&str, &[&str])>,
    ) {
        struct Probe {
            expected: Authority,
            selected: Option<(u32, Option<String>)>,
        }
        impl Incoming for Probe {
            fn authorize(&mut self, local: Authority, remote: &str, source: &str) -> bool {
                local == self.expected && remote == "716799" && source == "127.0.0.1"
            }
            fn accept(&mut self, local: Authority, remote: &str, source: &str, peer: IaxPeer) {
                assert!(self.authorize(local, remote, source));
                self.selected = Some((peer.sample_rate_hz(), peer.codec()));
            }
        }
        let mut probe = Probe {
            expected: local,
            selected: None,
        };
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, local.port.get()));
        let offer = policy.map(|(_, codecs)| {
            codecs
                .iter()
                .map(|&codec| codec.to_owned())
                .collect::<Vec<_>>()
        });
        let dial = std::thread::spawn(move || {
            let wire = local.wire.to_string();
            let peer = match offer {
                Some(codecs) => client.dial_with_codecs(address, "716799", &wire, &codecs, 4000),
                None => client.dial(address, "716799", &wire, "", 4000),
            }
            .unwrap();
            (peer.sample_rate_hz(), peer.codec())
        });
        let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while probe.selected.is_none() && std::time::Instant::now() < until {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as u32;
            listeners.poll(now, &mut probe).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let outgoing = dial.join().unwrap();
        let incoming = probe.selected.expect("accepted peer");
        assert_eq!(outgoing, incoming);
        if let Some((expected, _)) = policy {
            assert_eq!(incoming, (48_000, Some(expected.into())));
        }
    }

    #[test]
    fn real_grouped_socket_restores_membership_after_second_bind_refusal() {
        let client = IaxClient::load(Path::new("librptadviax2.so.2")).unwrap();
        let reserve = || UdpSocket::bind("0.0.0.0:0").unwrap();
        let mut sockets = [reserve(), reserve()];
        sockets.sort_by_key(|socket| socket.local_addr().unwrap().port());
        let [first, occupied] = sockets;
        let address = first.local_addr().unwrap();
        let port = address.port().try_into().unwrap();
        let a = account(1, port);
        let b = account(2, port);
        let contested = occupied.local_addr().unwrap();
        let c = account(3, contested.port().try_into().unwrap());
        let mut listeners = Listeners::default();
        listeners.prepare(None, number(1), &[a, b]).unwrap();
        listeners.reverse(number(1)).unwrap();
        assert!(listeners.sockets.is_empty());
        drop(first);
        assert_eq!(
            listeners.prepare(Some(number(1)), number(2), &[a, b]),
            Err(IaxError::Operation)
        );
        listeners.prepare(None, number(2), &[a, b]).unwrap();
        assert_eq!(
            listeners.prepare(None, number(3), &[a, c]),
            Err(IaxError::Operation)
        );
        assert_eq!(listeners.publish(number(1)), Err(IaxError::Operation));
        listeners.apply(number(2), &client, |_| Ok(())).unwrap();
        listeners
            .apply(number(2), &client, |_| panic!("already applied"))
            .unwrap();
        assert_eq!(listeners.finish(number(2)), Err(IaxError::Operation));
        assert!(listeners.authority(port, a.wire).is_none());
        listeners.publish(number(2)).unwrap();
        listeners.finish(number(2)).unwrap();
        listeners.finish(number(2)).unwrap();
        assert_eq!(listeners.finish(number(1)), Err(IaxError::Operation));
        assert_eq!(listeners.reverse(number(2)), Err(IaxError::Operation));
        assert_eq!(listeners.sockets.len(), 1);
        assert!(UdpSocket::bind(address).is_err());

        listeners
            .prepare(Some(number(2)), number(3), &[a, c])
            .unwrap();
        assert!(listeners.apply(number(3), &client, |_| Ok(())).is_err());
        assert_eq!(listeners.authority(a.port, a.wire), Some(a));
        assert_ne!(listeners.authority(b.port, b.wire), Some(b));
        check_wire(&mut listeners, client.clone(), a, None);
        drop(occupied);
        assert_eq!(
            listeners.apply(number(3), &client, |_| Ok(())),
            Err(IaxError::Operation)
        );
        drop(UdpSocket::bind(contested).unwrap());
        listeners.reverse(number(3)).unwrap();
        listeners.reverse(number(3)).unwrap();
        assert_eq!(listeners.authority(b.port, b.wire), Some(b));
        assert_eq!(listeners.basis(), Some(number(2)));
        check_wire(&mut listeners, client.clone(), b, None);
        assert_eq!(
            listeners.prepare(Some(number(2)), number(3), &[a, c]),
            Err(IaxError::Operation)
        );
        for conflict in [
            Authority { wire: a.wire, ..c },
            Authority {
                station: a.station,
                ..c
            },
            Authority {
                account: a.account,
                ..c
            },
        ] {
            assert_eq!(
                listeners.prepare(Some(number(2)), number(4), &[a, b, conflict]),
                Err(IaxError::InvalidParameters)
            );
            assert_eq!(listeners.basis(), Some(number(2)));
            assert_eq!(listeners.authority(a.port, a.wire), Some(a));
        }

        // Bind a provisional socket before reaching a second, occupied endpoint.
        let mut reserved = [reserve(), reserve()];
        reserved.sort_by_key(|socket| socket.local_addr().unwrap().port());
        let [spare, blocked] = reserved;
        let spare_address = spare.local_addr().unwrap();
        let provisional = account(3, spare_address.port().try_into().unwrap());
        let unavailable = account(4, blocked.local_addr().unwrap().port().try_into().unwrap());
        listeners
            .prepare(
                Some(number(2)),
                number(4),
                &[a, b, provisional, unavailable],
            )
            .unwrap();
        assert_eq!(listeners.finish(number(2)), Err(IaxError::Operation));
        drop(spare);
        assert!(listeners.apply(number(4), &client, |_| Ok(())).is_err());
        assert!(
            UdpSocket::bind(spare_address).is_err(),
            "provisional IAX owner bound the socket"
        );
        assert_eq!(
            listeners.authority(provisional.port, provisional.wire),
            None
        );

        listeners.reverse(number(4)).unwrap();
        assert_eq!(listeners.reverse(number(2)), Err(IaxError::Operation));
        drop(UdpSocket::bind(spare_address).unwrap());
        assert!(UdpSocket::bind(address).is_err());
        assert_eq!(listeners.basis(), Some(number(2)));
        assert_eq!(listeners.authority(b.port, b.wire), Some(b));
        check_wire(&mut listeners, client.clone(), b, None);

        let changed = Authority {
            account: [99; 16],
            generation: number(5),
            ..a
        };
        listeners
            .prepare(Some(number(2)), number(5), &[changed])
            .unwrap();
        listeners.apply(number(5), &client, |_| Ok(())).unwrap();
        assert_eq!(listeners.authority(changed.port, changed.wire), None);
        listeners.publish(number(5)).unwrap();
        assert_eq!(listeners.basis(), Some(number(2)));
        assert_eq!(
            listeners.authority(changed.port, changed.wire),
            Some(changed)
        );
        check_wire(&mut listeners, client.clone(), changed, None);
        listeners.finish(number(5)).unwrap();
        assert_ne!(listeners.authority(a.port, a.wire), Some(a));
        assert_eq!(
            listeners.authority(changed.port, changed.wire),
            Some(changed)
        );
        assert!(UdpSocket::bind(address).is_err());
        listeners.prepare(Some(number(5)), number(6), &[]).unwrap();
        listeners.apply(number(6), &client, |_| Ok(())).unwrap();
        listeners.publish(number(6)).unwrap();
        listeners.finish(number(6)).unwrap();
        drop(UdpSocket::bind(address).unwrap());
    }

    #[test]
    fn unavailable_native_codec_orders_leave_the_retained_pcmu_listener_usable() {
        let library = Path::new("librptadviax2.so.2");
        let client = crate::iax::tests::selected_client(library, 1);
        let reserved = UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = reserved.local_addr().unwrap();
        let local = account(1, address.port().try_into().unwrap());
        let order = |codec: &str| {
            CodecOrders::from([(
                local.wire,
                BTreeMap::from([("".into(), Arc::from([codec.to_owned()]))]),
            )])
        };
        let incumbent = number(1);
        let mut listeners = Listeners::default();
        listeners.prepare(None, incumbent, &[local]).unwrap();
        drop(reserved);
        listeners.apply(incumbent, &client, |_| Ok(())).unwrap();
        listeners.publish(incumbent).unwrap();
        listeners.finish(incumbent).unwrap();

        for (ticket, codec) in [(2, "opus"), (3, "slin@48000")] {
            assert!(matches!(
                client.clone().dial_with_codecs(
                    address,
                    "716799",
                    &local.wire.to_string(),
                    &[codec.into()],
                    500,
                ),
                Err(IaxError::Codec)
            ));
            let ticket = number(ticket);
            listeners
                .prepare_with_codecs(Some(incumbent), ticket, &[local], order(codec))
                .unwrap();
            assert_eq!(
                listeners.apply(ticket, &client, |_| panic!("the listener is already bound")),
                Err(IaxError::Codec),
                "the retained PCMU-only catalog cannot supply {codec}"
            );
            assert_eq!(listeners.authority(local.port, local.wire), Some(local));
            listeners.reverse(ticket).unwrap();
            assert_eq!(listeners.basis(), Some(incumbent));
            assert!(UdpSocket::bind(address).is_err());
        }
        // Both peers of this ordinary loopback call use the native PCMU-only catalog.
        check_wire(&mut listeners, client.clone(), local, None);

        let next = number(4);
        listeners
            .prepare_with_codecs(Some(incumbent), next, &[local], order("ulaw"))
            .unwrap();
        listeners
            .apply(next, &client, |_| panic!("the listener is already bound"))
            .unwrap();
        listeners.publish(next).unwrap();
        listeners.finish(next).unwrap();
        assert_eq!(listeners.basis(), Some(next));
        check_wire(&mut listeners, client, local, None);
    }

    #[test]
    fn static_peer_order_selects_slin48_and_site_order_falls_back_to_opus() {
        let client = IaxClient::load(Path::new("librptadviax2.so.2")).unwrap();
        let reserved = UdpSocket::bind("127.0.0.1:0").unwrap();
        let local = account(1, reserved.local_addr().unwrap().port().try_into().unwrap());
        drop(reserved);
        let offer = ["slin@48000", "opus", "ulaw"];
        let orders = CodecOrders::from([(
            local.wire,
            BTreeMap::from([("".into(), Arc::from(["opus".into(), "ulaw".into()]))]),
        )]);
        let mut specific = orders.clone();
        specific
            .get_mut(&local.wire)
            .unwrap()
            .insert("716799".into(), Arc::from(offer.map(str::to_owned)));
        let mut listeners = Listeners::default();
        for (ticket, order, commit, expected) in [
            (number(1), specific, true, "slin@48000"),
            (number(2), orders.clone(), false, "slin@48000"),
            (number(3), orders.clone(), true, "opus"),
            // A new ticket carrying the unchanged policy retains the same socket and offer.
            (number(4), orders, true, "opus"),
        ] {
            listeners
                .prepare_with_codecs(listeners.basis(), ticket, &[local], order)
                .unwrap();
            listeners.apply(ticket, &client, |_| Ok(())).unwrap();
            if commit {
                listeners.publish(ticket).unwrap();
                listeners.finish(ticket).unwrap();
            } else {
                listeners.reverse(ticket).unwrap();
            }
            check_wire(
                &mut listeners,
                client.clone(),
                local,
                Some((expected, &offer)),
            );
        }

        // The replacement omitted the original node but still contains its codec policy.
        let old_node = local.wire.to_string();
        let replacement_nodes = [number(local.wire.get() + 1).to_string()];
        let stale_codecs = ["ulaw".to_owned()];
        assert_eq!(
            listeners
                .sockets
                .get_mut(&local.port)
                .unwrap()
                .configure_codecs(
                    &replacement_nodes,
                    [(old_node.as_str(), "716799", stale_codecs.as_slice())],
                ),
            Err(IaxError::Operation)
        );
        check_wire(&mut listeners, client, local, Some(("opus", &offer)));
    }

    #[test]
    fn negotiated_managed_peer_applies_and_reverses_policy_while_exchanging_audio() {
        use crate::{
            iax::Network,
            iax::{IaxEvent, playout::Delays, tests::send_pcm},
        };
        use std::{
            sync::mpsc,
            thread,
            time::{Duration, Instant},
        };
        struct Capture(Authority, Option<IaxPeer>);
        impl Incoming for Capture {
            fn authorize(&mut self, a: Authority, remote: &str, source: &str) -> bool {
                a == self.0 && remote == "716799" && source == "127.0.0.1"
            }
            fn accept(&mut self, _: Authority, _: &str, _: &str, peer: IaxPeer) {
                self.1 = Some(peer);
            }
        }
        fn audio(peer: &mut IaxPeer) -> bool {
            let mut buffer = [0.0; 8192];
            matches!(peer.poll(&mut buffer, &mut [0; 1024]), Ok(IaxEvent::Audio(n)) if buffer[..n].iter().any(|s| s.abs() > 0.005))
        }
        fn send(peer: &mut IaxPeer) {
            // One 100 ms source segment, packetized by the negotiated encoder and flushed once.
            let count = (peer.sample_rate_hz() / 10) as usize;
            let speech: Vec<_> = (0..count)
                .map(|i| if i % 32 < 16 { 0.35 } else { -0.35 })
                .collect();
            send_pcm(peer, &speech);
        }
        let library = std::env::var_os("RPT_ADVANCED_LIBDIR").unwrap();
        let host = unsafe { Network::load(std::path::Path::new(&library)) }.unwrap();
        let client = host.client().clone();
        let temporary = UdpSocket::bind("0.0.0.0:0").unwrap();
        let port = temporary.local_addr().unwrap().port().try_into().unwrap();
        let a = account(1, port);
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port.get()));
        let mut listeners = Listeners::default();
        listeners.prepare(None, number(1), &[a]).unwrap();
        drop(temporary);
        listeners
            .apply(number(1), &client, |s| host.enable_listener(s))
            .unwrap();
        listeners.publish(number(1)).unwrap();
        listeners.finish(number(1)).unwrap();
        let (send_gate, start) = mpsc::sync_channel(1);
        let remote = thread::spawn(move || {
            let mut peer = client
                .dial(address, "716799", &a.wire.to_string(), "", 4000)
                .unwrap();
            start.recv_timeout(Duration::from_secs(5)).unwrap();
            send(&mut peer);
            let deadline = Instant::now() + Duration::from_secs(5);
            while !audio(&mut peer) {
                assert!(Instant::now() < deadline, "no controller-to-peer samples");
                thread::sleep(Duration::from_millis(2));
            }
        });
        let mut capture = Capture(a, None);
        let deadline = Instant::now() + Duration::from_secs(5);
        while capture.1.is_none() {
            assert!(
                Instant::now() < deadline,
                "numeric incoming peer not delivered"
            );
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as u32;
            listeners.poll(now, &mut capture).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let mut peer = capture.1.take().unwrap();
        let original = Delays::new(20, 40, 100).unwrap();
        let mut edits = host.prepare_managed_playout(&mut peer, original).unwrap();
        send_gate.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !audio(&mut peer) {
            assert!(Instant::now() < deadline, "no peer-to-controller samples");
            thread::sleep(Duration::from_millis(2));
        }
        for tuple in [Delays::new(25, 50, 110).unwrap(), original] {
            let request = edits.request(tuple).unwrap();
            assert_eq!(request.applied(), None);
            let _ = audio(&mut peer);
            assert_eq!(request.applied(), Some(true));
        }
        send(&mut peer);
        remote.join().unwrap();
    }
}

#[cfg(test)]
#[test]
fn ungranted_calls_reject_and_discard_even_a_transferred_peer() {
    let a = Authority {
        station: [1; 16],
        account: [2; 16],
        wire: NonZeroU64::MIN,
        port: NonZeroU16::MIN,
        generation: NonZeroU64::MIN,
    };
    let mut ungranted = NoEndpoint;
    assert!(!ungranted.authorize(a, "716799", "127.0.0.1"));
    ungranted.accept(a, "716799", "127.0.0.1", super::tests::runtime_test_peer());
    // Both lengths must be rejected before attempting any read.
    assert_eq!(unsafe { input(std::ptr::null(), 0) }, Some(""));
    for len in [1, usize::MAX] {
        assert!(unsafe { input(std::ptr::null(), len) }.is_none());
    }
}
