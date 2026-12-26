//! The doors that the holder of a beacon keeps: 1 on each relay of the list.

use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(test)]
use std::time::Duration;

use futures_util::future;
use iroh::protocol::Router;
use iroh::{Endpoint, EndpointId, RelayUrl, SecretKey};
use n0_future::time;
use parking_lot::Mutex;
use tokio::sync::{Semaphore, mpsc, watch};

use crate::lookup::{self, EndpointRole, StoppableTask, TransportHandles, TransportOpts};
use crate::protocol::meshes::{LookupOpts, Mesh, RelayChoice};
use crate::util::clock::Instant;
use crate::util::tuning::{DOOR_MAX_CONNECTIONS, DOOR_RETRY_MAX, DOOR_RETRY_MIN};

use super::knock::{DOOR_ALPN, DoorHandler};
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
        let sites: Vec<DoorSite> = if relays.len() < 2 {
            Vec::new()
        } else {
            relays
                .into_iter()
                .map(|relay| DoorSite {
                    secret: mesh.door_secret(&relay),
                    relay,
                })
                .collect()
        };
        Self {
            sites,
            // Every door of the node takes from it.
            limits: Arc::new(Mutex::new(KnockLimits::new(Instant::now()))),
            knocks,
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
            opened: Arc::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn sites(&self) -> &[DoorSite] {
        &self.sites
    }

    #[cfg(test)]
    pub(crate) fn opened(&self) -> usize {
        self.opened.load(Ordering::SeqCst)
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
                    limits: Arc::clone(&self.limits),
                    knocks: self.knocks.clone(),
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
    let router = Router::builder(endpoint).accept(DOOR_ALPN, handler).spawn();
    let _ = stopped.changed().await;
    // It closes the endpoint too.
    if let Err(error) = router.shutdown().await {
        tracing::debug!(target: "habilis_network::beacon", %error, "door did not close cleanly");
    }
}

/// The endpoint of a door: 1 relay, no IP transport, no lookup and no `WebRTC`.
async fn open_door(
    secret: SecretKey,
    relay: &RelayUrl,
    bind: TransportOpts,
) -> Result<Endpoint, lookup::EndpointError> {
    let lookups = LookupOpts::new(RelayChoice::Custom(vec![relay.clone()]));
    let mut options = bind;
    options.udp = false;
    options.webrtc = false;
    let transports = TransportHandles {
        options,
        // It takes knocks and resolves nothing, so it wires no lookup.
        role: EndpointRole::Dialer,
        ..TransportHandles::default()
    };
    lookup::build_endpoint(&lookups, Some(secret), None, Vec::new(), transports).await
}
