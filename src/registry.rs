//! Keep account changes fenced until an admitted peer has attached or retired.
//! Only a separate, already authorized station endpoint can supply a PCM grant.
use crate::iax::{
    IaxError,
    managed::Authority,
    playout::{Delays, PlayoutControl, Receipt},
};
use rptadv_gateway_pcm::{Audio, Grant, Worker};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    num::NonZeroU64,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[cfg(test)]
mod tests;

type Station = [u8; 16];
type Rows = BTreeMap<Station, Row>;

/// Local projection of a station selection. No credential or callback is retained.
#[derive(Clone, Copy)]
pub struct Row {
    /// Exact port, account, listener identity and generation.
    pub authority: Authority,
    /// Station-resolved jitter settings.
    pub delays: Delays,
}

#[derive(Default)]
struct State {
    published: Rows,
    peers: PeerRegistry,
    ingress: bool,
}

/// One ASL listener's peer membership, tied to the negotiated control lifetime.
pub struct Registry {
    station: Uuid,
    worker: Uuid,
    state: Mutex<State>,
}

impl Registry {
    /// Start closed for a new authenticated station and worker incarnation.
    pub fn new(station: Uuid, worker: Uuid) -> Arc<Self> {
        Arc::new(Self {
            station,
            worker,
            state: Mutex::default(),
        })
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Poll the original reversible playout barrier for one listener. A blocked
    /// or refused transition keeps membership fenced until settled or reversed.
    pub fn confirm(&self, selection: Option<Row>, reversing: bool) -> Result<bool, IaxError> {
        Self::change(&mut self.lock(), selection, reversing)
    }

    /// Do not confirm an empty or retired leg if its task drops membership
    /// between a weak upgrade and the edit on the control thread.
    pub fn edit(&self, row: Row) -> Result<bool, IaxError> {
        let mut state = self.lock();
        if !state
            .peers
            .entries
            .values()
            .any(|leg| leg.phase == Attachment::Attached && leg.authority == row.authority)
        {
            return Err(IaxError::Operation);
        }
        Self::change(&mut state, Some(row), false)
    }

    fn change(
        state: &mut State,
        selection: Option<Row>,
        reversing: bool,
    ) -> Result<bool, IaxError> {
        let next: Rows = selection
            .into_iter()
            .map(|row| (row.authority.station, row))
            .collect();
        let affected = state.published.keys().copied().collect();
        state.peers.fence(&affected);
        if !state
            .peers
            .adjust(&next, reversing)
            .map_err(|()| IaxError::Operation)?
            || !state.peers.drained(&next)
        {
            return Ok(false);
        }
        state.ingress = selection.is_some();
        state.published = next;
        state.peers.released();
        Ok(true)
    }
}

fn serial(next: &mut u64) -> Option<NonZeroU64> {
    *next = next.checked_add(1)?;
    NonZeroU64::new(*next)
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Attachment {
    Prepared,
    Attaching,
    Attached,
    Retiring,
}

struct Entry {
    authority: Authority,
    delays: Delays,
    phase: Attachment,
    control: PlayoutControl,
    queued: Option<(Delays, Receipt)>,
}

#[derive(Default)]
struct PeerRegistry {
    next: u64,
    entries: BTreeMap<NonZeroU64, Entry>,
    fenced: BTreeSet<Station>,
}

impl PeerRegistry {
    fn fence(&mut self, affected: &BTreeSet<Station>) {
        self.fenced.clone_from(affected);
    }
    fn released(&mut self) {
        self.fenced.clear();
    }
    fn drained(&self, selected: &Rows) -> bool {
        self.entries.values().all(|entry| {
            !self.fenced.contains(&entry.authority.station)
                || (entry.phase != Attachment::Retiring
                    && selected
                        .get(&entry.authority.station)
                        .is_some_and(|row| row.authority == entry.authority))
        })
    }

    fn adjust(&mut self, selected: &Rows, reversing: bool) -> Result<bool, ()> {
        let mut ready = true;
        for entry in self
            .entries
            .values_mut()
            .filter(|e| self.fenced.contains(&e.authority.station))
        {
            if entry.phase == Attachment::Retiring {
                continue;
            }
            if entry.phase == Attachment::Attaching {
                ready = false;
                continue;
            }
            let target = selected
                .get(&entry.authority.station)
                .filter(|r| r.authority == entry.authority);
            if entry.phase == Attachment::Prepared {
                if target.is_none_or(|r| r.delays != entry.delays) {
                    entry.phase = Attachment::Retiring;
                }
                continue;
            }
            if let Some((tuple, receipt)) = &entry.queued {
                match receipt.applied() {
                    None => {
                        ready = false;
                        continue;
                    }
                    Some(true) => entry.delays = *tuple,
                    Some(false) if !reversing || target.is_some_and(|r| r.delays == *tuple) => {
                        entry.queued = None;
                        return Err(());
                    }
                    Some(false) => {}
                }
                entry.queued = None;
            }
            if let Some(row) = target.filter(|r| r.delays != entry.delays) {
                entry.queued = Some((row.delays, entry.control.request(row.delays).ok_or(())?));
                ready = false;
            }
        }
        Ok(ready)
    }
}

/// The unique peer wrapper owns final deregistration. Attach/stop may take a short borrow.
pub struct Member {
    shared: Arc<Registry>,
    id: NonZeroU64,
}

impl Member {
    /// Publish the prepared native control only while its authority and delays still match.
    pub fn publish(
        shared: &Arc<Registry>,
        authority: Authority,
        delays: Delays,
        control: PlayoutControl,
    ) -> Option<Self> {
        let mut state = shared.lock();
        if !selected_playout(&state, authority, delays) {
            return None;
        }
        let id = serial(&mut state.peers.next)?;
        state.peers.entries.insert(
            id,
            Entry {
                authority,
                delays,
                phase: Attachment::Prepared,
                control,
                queued: None,
            },
        );
        Some(Self {
            shared: Arc::clone(shared),
            id,
        })
    }

    fn attaching(&self) -> Option<Attach> {
        let mut state = self.shared.lock();
        let entry = state.peers.entries.get(&self.id)?;
        if !selected_playout(&state, entry.authority, entry.delays)
            || entry.phase != Attachment::Prepared
        {
            return None;
        }
        state.peers.entries.get_mut(&self.id)?.phase = Attachment::Attaching;
        Some(Attach {
            shared: self.shared.clone(),
            id: self.id,
        })
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        self.shared.lock().peers.entries.remove(&self.id);
    }
}

struct Attach {
    shared: Arc<Registry>,
    id: NonZeroU64,
}
impl Attach {
    fn completed(&self, success: bool) {
        if let Some(entry) = self.shared.lock().peers.entries.get_mut(&self.id) {
            entry.phase = if success {
                Attachment::Attached
            } else {
                Attachment::Retiring
            };
        }
    }
    fn retiring(&self) {
        self.completed(false);
    }
}

fn selected(state: &State, a: Authority) -> Option<&Row> {
    if !state.ingress || state.peers.fenced.contains(&a.station) {
        return None;
    }
    state.published.get(&a.station).filter(|r| r.authority == a)
}

fn selected_playout(state: &State, authority: Authority, delays: Delays) -> bool {
    selected(state, authority).is_some_and(|row| row.delays == delays)
}

/// The task owns the registry slot through errors, EOF and cancellation.
pub struct Endpoint {
    worker: Worker,
    _member: Member,
}

impl Endpoint {
    /// Bind the authenticated text observer to this endpoint's audio pair.
    pub fn radio_ingress_pipe(
        &mut self,
        audio: &mut Audio,
    ) -> io::Result<Arc<crate::iax::text::TextPipe>> {
        crate::iax::text::TextPipe::with_radio_ingress(&mut self.worker, audio)
    }

    /// Accept only the negotiated source-timed profile on station egress.
    pub fn scheduled_receiver(&mut self) -> io::Result<rptadv_gateway_pcm::ScheduledReceiver> {
        self.worker.scheduled_receiver()
    }

    /// Enable scalar events on an explicitly negotiated attachment only.
    pub fn events(&mut self) -> io::Result<rptadv_gateway_pcm::Events> {
        self.worker.events()
    }

    /// Drive only the bounded socket bridge on a non-audio executor.
    pub async fn run(self) -> io::Result<()> {
        self.worker.run().await
    }
}

impl Member {
    /// Attach only after station authorization. UID and PID are from the
    /// authenticated control connection, never the received hello record.
    pub async fn attach(
        self,
        stream: &tokio::net::UnixStream,
        grant: Grant,
    ) -> io::Result<(Endpoint, Audio)> {
        if grant.station != self.shared.station || grant.worker != self.shared.worker {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let attach = self.attaching().ok_or(io::ErrorKind::PermissionDenied)?;
        let result = stream
            .async_io(tokio::io::Interest::READABLE, || {
                Worker::accept_offer(stream, grant.clone())
            })
            .await;
        if result.is_err() {
            attach.retiring();
        }
        let (worker, audio) = result?;
        attach.completed(true);
        Ok((
            Endpoint {
                worker,
                _member: self,
            },
            audio,
        ))
    }
}
