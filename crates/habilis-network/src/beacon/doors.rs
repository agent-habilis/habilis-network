//! The doors that the holder of a beacon keeps: 1 on each relay of the list.

use std::mem;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::future;
use iroh::{Endpoint, EndpointId, RelayUrl, SecretKey};
use n0_future::task::JoinSet;
use n0_future::time;
use parking_lot::Mutex;
use tokio::sync::{Semaphore, mpsc, watch};

use crate::lookup::{self, EndpointRole, StoppableTask, TransportHandles, TransportOpts};
use crate::protocol::meshes::{LookupOpts, Mesh, RelayChoice};
use crate::util::clock::Instant;
#[cfg(test)]
use crate::util::tuning::DOOR_BURST;
use crate::util::tuning::{
    DOOR_KNOCK, DOOR_MAX_CONNECTIONS, DOOR_MAX_PENDING, DOOR_RETRY_MAX, DOOR_RETRY_MIN,
};

use super::knock::{DOOR_ALPN, DoorHandler, HolderRoom};
use super::{Knock, KnockLimits};

/// The budget of the knocks. Every door of the node takes from the same one.
pub(crate) type SharedKnockLimits = Arc<Mutex<KnockLimits>>;

/// The door of 1 relay.
#[derive(Debug, Clone)]
pub(crate) struct DoorSite {
    pub(crate) relay: RelayUrl,
    pub(crate) secret: SecretKey,
}

/// What it takes to open the doors of a mesh.
#[derive(Debug, Clone)]
pub(crate) struct DoorPlan {
    sites: Vec<DoorSite>,
    limits: SharedKnockLimits,
    knocks: mpsc::Sender<Knock>,
    /// What each answer says of the holder, as the event loop last read it.
    room: Arc<watch::Sender<HolderRoom>>,
    /// The cap of attempts of each door.
    pending: usize,
    /// How long each door gives 1 connection.
    lifetime: Duration,
    /// How many sets of doors this plan opened. The clones of the plan count together.
    #[cfg(test)]
    opened: Arc<AtomicUsize>, // Shared with the clones, which count together.
}

impl DoorPlan {
    /// The plan of `mesh`: a door on each relay of its list. A mesh on the port ladder, one with
    /// no relay and one with a single relay have no door.
    pub(crate) fn of(mesh: &Mesh, knocks: mpsc::Sender<Knock>) -> Self {
        let relays: Vec<RelayUrl> = if mesh.is_loopback() {
            Vec::new()
        } else {
            lookup::relay_list(&mesh.lookups().relay_lookup).collect()
        };
        // 2 spellings of 1 relay have 1 key, so they are 1 door.
        let mut sites: Vec<DoorSite> = Vec::new();
        for relay in relays {
            let secret = mesh.door_secret(&relay);
            if sites
                .iter()
                .all(|site| site.secret.public() != secret.public())
            {
                sites.push(DoorSite { relay, secret });
            }
        }
        if sites.len() < 2 {
            sites.clear();
        }
        Self {
            sites,
            // Every door of the node takes from it.
            limits: Arc::new(Mutex::new(KnockLimits::new(Instant::now()))),
            knocks,
            room: Arc::default(),
            pending: DOOR_MAX_PENDING,
            lifetime: DOOR_KNOCK,
            #[cfg(test)]
            opened: Arc::default(),
        }
    }

    /// A plan with no door.
    #[cfg(test)]
    pub(crate) fn none() -> Self {
        Self {
            sites: Vec::new(),
            // As in `of`.
            limits: Arc::new(Mutex::new(KnockLimits::new(Instant::now()))),
            knocks: mpsc::channel(1).0,
            room: Arc::default(),
            pending: DOOR_MAX_PENDING,
            lifetime: DOOR_KNOCK,
            opened: Arc::default(),
        }
    }

    /// Doors that take at most `pending` attempts at once.
    #[cfg(test)]
    pub(crate) fn with_pending(mut self, pending: usize) -> Self {
        self.pending = pending;
        self
    }

    /// Doors that give each connection `lifetime`.
    #[cfg(test)]
    pub(crate) fn with_lifetime(mut self, lifetime: Duration) -> Self {
        self.lifetime = lifetime;
        self
    }

    /// Take the whole budget, with no refill for as long as a test runs: the takes count from a
    /// time far ahead.
    #[cfg(test)]
    pub(crate) fn spend_budget(&self) {
        let ahead = Instant::now() + Duration::from_secs(3600);
        let mut limits = self.limits.lock();
        for _ in 0..DOOR_BURST {
            limits.take(SecretKey::generate().public(), ahead);
        }
    }

    /// The doors of the mesh, none for a mesh that has no door.
    pub(crate) fn sites(&self) -> &[DoorSite] {
        &self.sites
    }

    #[cfg(test)]
    pub(crate) fn opened(&self) -> usize {
        self.opened.load(Ordering::SeqCst)
    }

    /// Whether a knock of `joiner` may lead to a dial now.
    pub(crate) fn may_pass(&self, joiner: EndpointId) -> bool {
        self.limits.lock().may_pass(joiner, Instant::now())
    }

    /// A knock of `joiner` starts a dial: it takes its cooldown and its place in the budget.
    pub(crate) fn take(&self, joiner: EndpointId) {
        self.limits.lock().take(joiner, Instant::now());
    }

    /// The answers of every door of the node say `room` from now.
    pub(crate) fn note_room(&self, room: HolderRoom) {
        self.room
            .send_if_modified(|held| mem::replace(held, room) != room);
    }

    /// Open the doors, each off the caller. `holder` is the member that they name.
    pub(crate) fn open(&self, holder: EndpointId, bind: TransportOpts) -> Option<Doors> {
        if self.sites.is_empty() {
            return None;
        }
        #[cfg(test)]
        self.opened.fetch_add(1, Ordering::SeqCst);
        let doors: Vec<(SecretKey, DoorHandler)> = self
            .sites
            .iter()
            .map(|site| {
                let handler = DoorHandler {
                    holder,
                    relay: site.relay.clone(),
                    // Each connection of the door takes a slot from the handler's clone.
                    slots: Arc::new(Semaphore::new(DOOR_MAX_CONNECTIONS)),
                    // The accept loop of the door and its tasks share it.
                    pending: Arc::new(Semaphore::new(self.pending)),
                    limits: Arc::clone(&self.limits),
                    knocks: self.knocks.clone(),
                    room: Arc::clone(&self.room),
                    lifetime: self.lifetime,
                };
                (site.secret.clone(), handler)
            })
            .collect();
        Some(Doors(StoppableTask::spawn(move |stopped| async move {
            let keep = |(secret, handler)| keep_door(secret, handler, bind, stopped.clone());
            future::join_all(doors.into_iter().map(keep)).await;
        })))
    }
}

/// The open doors of a beacon. Dropped, they close on their own.
#[derive(Debug)]
pub(crate) struct Doors(StoppableTask);

impl Doors {
    /// Doors that take `slow` to close, as ones whose relay does not answer.
    #[cfg(test)]
    pub(crate) fn that_close_slowly(slow: Duration) -> Self {
        Self(StoppableTask::spawn(move |mut stopped| async move {
            let _ = stopped.changed().await;
            time::sleep(slow).await;
        }))
    }

    /// Close every door, all at once, and wait for it as long as a close may take.
    pub(crate) async fn close(self) {
        self.0.stop_and_wait().await;
    }
}

/// Open 1 door, trying again with a growing wait, and close it once `stopped` says so.
async fn keep_door(
    secret: SecretKey,
    handler: DoorHandler,
    bind: TransportOpts,
    mut stopped: watch::Receiver<()>,
) {
    let mut wait = DOOR_RETRY_MIN;
    let endpoint = loop {
        let opened = tokio::select! {
            // The sender only goes; it sends nothing.
            _ = stopped.changed() => return,
            opened = open_door(secret.clone(), &handler.relay, bind) => opened,
        };
        match opened {
            Ok(endpoint) => break endpoint,
            Err(error) => {
                tracing::debug!(target: "habilis_network::beacon", relay = %handler.relay, %error, "door does not open; trying again");
            }
        }
        tokio::select! {
            _ = stopped.changed() => return,
            () = time::sleep(wait) => {}
        }
        wait = (wait * 2).min(DOOR_RETRY_MAX);
    };
    tracing::debug!(target: "habilis_network::beacon", relay = %handler.relay, "door endpoint bound");
    // An accept loop of its own, and no router: the cap counts an attempt from before its
    // handshake to its end.
    let mut taken = JoinSet::new();
    loop {
        tokio::select! {
            _ = stopped.changed() => break,
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                let Ok(place) = Arc::clone(&handler.pending).try_acquire_owned() else {
                    incoming.refuse();
                    continue;
                };
                let handler = handler.clone();
                taken.spawn(async move {
                    handler.take(incoming).await;
                    drop(place);
                });
            }
            Some(_) = taken.join_next() => {}
        }
    }
    // It closes every connection, and the tasks that hold them are aborted with the set.
    endpoint.close().await;
}

/// The endpoint of a door: 1 relay, no UDP transport, no lookup and no `WebRTC`.
async fn open_door(
    secret: SecretKey,
    relay: &RelayUrl,
    bind: TransportOpts,
) -> Result<Endpoint, lookup::EndpointError> {
    let lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone().into()]));
    let mut options = bind;
    options.udp = false;
    options.webrtc = false;
    let transports = TransportHandles {
        options,
        role: EndpointRole::Door,
        ..TransportHandles::default()
    };
    let alpns = vec![DOOR_ALPN.to_vec()];
    lookup::build_endpoint(&lookups, Some(secret), None, alpns, transports).await
}
