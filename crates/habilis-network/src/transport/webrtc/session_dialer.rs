//! The offer side of a node that runs no mesh: 1 attempt per peer at a time.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::{error, fmt, mem};

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr, EndpointId};
use n0_future::task;
use tokio::sync::watch;

use super::dial_signal;
use super::ice_profile::IceProfile;
use super::signal_deadlines::SignalDeadlines;
use crate::lookup::EndpointError;

/// The most attempts that one dialer runs at a time. A dial to one more peer is refused.
const MAX_ATTEMPTS: usize = 64;

/// Offers `WebRTC` sessions to peers, for a node that runs no mesh.
///
/// A peer that holds a session of ours takes a new offer as the proof that our half of it is
/// gone, and drops the session with every stream on it. So a dialer offers only when it holds no
/// session, and it makes 1 attempt per peer at a time: a caller that comes while one runs takes
/// its result, success or failure. The mesh has the same rule in its admission table.
///
/// The clones of a dialer share that rule, and [`close`](Self::close) closes all of them.
///
/// # Examples
///
/// It opens a session to a peer. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::iroh::{Endpoint, EndpointAddr};
/// use habilis_network::net::{EndpointError, address_book};
/// use habilis_network::net::direct::{IceProfile, SessionDialer, WebRtcHandle};
///
/// # async fn demo(endpoint: Endpoint, peer: EndpointAddr, handle: WebRtcHandle, ice: IceProfile) -> Result<(), EndpointError> {
/// let book = address_book(&endpoint);
/// let dialer = SessionDialer::new(endpoint, book, handle, ice);
/// dialer.ensure_session(peer).await
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct SessionDialer {
    endpoint: Endpoint,
    book: MemoryLookup,
    handle: WebRtcHandle,
    ice: IceProfile,
    deadlines: SignalDeadlines,
    attempts: Attempts,
}

/// What an attempt came to. The error is shared, because every caller of the attempt gets it.
type Outcome = Result<(), Arc<EndpointError>>;

/// The table of a dialer. Its clones and the attempts that run share it, and a change to it
/// wakes the ones that wait for a close or for the last attempt.
type Attempts = watch::Sender<Table>;

#[derive(Debug, Default)]
struct Table {
    gate: Gate,
    /// The attempts that run, by peer, [`MAX_ATTEMPTS`] at most. An entry goes when its attempt
    /// ends.
    running: HashMap<EndpointId, watch::Receiver<Option<Outcome>>>,
}

/// Whether the dialer takes new attempts. A closed one stays closed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Gate {
    #[default]
    Open,
    Closed,
}

/// What a call found in the table.
enum Claim {
    /// The result of an attempt that runs.
    Join(watch::Receiver<Option<Outcome>>),
    /// A new entry, whose attempt the caller starts.
    Start(
        watch::Sender<Option<Outcome>>,
        watch::Receiver<Option<Outcome>>,
    ),
}

impl Table {
    fn claim(&mut self, remote: EndpointId) -> Result<Claim, EndpointError> {
        if self.gate == Gate::Closed {
            return Err(closed());
        }
        let full = self.running.len() >= MAX_ATTEMPTS;
        match self.running.entry(remote) {
            Entry::Occupied(entry) => Ok(Claim::Join(entry.get().clone())),
            Entry::Vacant(_) if full => Err(EndpointError::internal(anyhow::anyhow!(
                "{MAX_ATTEMPTS} attempts run: no session to {remote} is offered"
            ))),
            Entry::Vacant(entry) => {
                let (end, attempt) = watch::channel(None);
                entry.insert(attempt.clone());
                Ok(Claim::Start(end, attempt))
            }
        }
    }
}

fn closed() -> EndpointError {
    EndpointError::internal(anyhow::anyhow!("the session dialer is closed"))
}

impl SessionDialer {
    /// A dialer that offers from `endpoint`, attaches to `handle`, and puts the address of a
    /// session into `book`.
    #[must_use]
    pub fn new(
        endpoint: Endpoint,
        book: MemoryLookup,
        handle: WebRtcHandle,
        ice: IceProfile,
    ) -> Self {
        Self {
            endpoint,
            book,
            handle,
            ice,
            deadlines: SignalDeadlines::DEFAULT,
            attempts: watch::Sender::default(),
        }
    }

    /// Return once the node holds a session with `peer`, and offer one if it holds none.
    ///
    /// A call that comes while an attempt to the peer runs takes the result of that attempt, so
    /// no call waits for more than 1 attempt. A call that comes after a failed attempt ended
    /// makes a new one. A dropped call waits no more. An attempt that has started runs to its
    /// end, because the peer is in the middle of it, unless the dialer is closed.
    ///
    /// # Errors
    /// The signalling dial fails, the peer refuses, the negotiation does not complete before the
    /// deadline, too many attempts run, or the dialer is closed.
    pub async fn ensure_session(&self, peer: EndpointAddr) -> Result<(), EndpointError> {
        let remote = peer.id;
        if self.handle.has_session(&remote) {
            return Ok(());
        }
        let mut attempt = self.attempt(peer)?;
        let outcome: Option<Outcome> = attempt
            .wait_for(Option::is_some)
            .await
            .map_err(|error| EndpointError::Internal(error.into()))?
            .clone();
        match outcome {
            Some(Err(error)) => Err(Cause::share(&error)),
            Some(Ok(())) | None => Ok(()),
        }
    }

    /// Refuse new attempts, stop the ones that run, and return once they have ended.
    ///
    /// No attempt of the dialer or of a clone attaches a session after this returns, and a
    /// call that waits for one gets an error. The sessions that are attached stay: they belong
    /// to the [`WebRtcHandle`]. A call that is dropped in the middle leaves the dialer closed
    /// and the attempts stopping, and another call waits for them.
    pub async fn close(&self) {
        self.attempts
            .send_if_modified(|table| mem::replace(&mut table.gate, Gate::Closed) == Gate::Open);
        let mut table = self.attempts.subscribe();
        // The wait fails only with no sender, and `self` holds one.
        let _ = table.wait_for(|table| table.running.is_empty()).await;
    }

    /// The attempt to `peer` that runs, or a new one.
    fn attempt(
        &self,
        peer: EndpointAddr,
    ) -> Result<watch::Receiver<Option<Outcome>>, EndpointError> {
        let remote = peer.id;
        let mut claim = None;
        // No waiter cares about a new entry, so this wakes none.
        self.attempts.send_if_modified(|table| {
            claim = Some(table.claim(remote));
            false
        });
        let (end, attempt) = match claim.expect("the table runs the closure once")? {
            Claim::Join(attempt) => return Ok(attempt),
            Claim::Start(end, attempt) => (end, attempt),
        };
        let dialer = self.clone();
        let mut table = self.attempts.subscribe();
        // A task of its own, so that a caller that goes away does not cut an offer that the peer
        // is answering: the peer would refuse the next one until it gave the first one up.
        let running = Running { dialer, remote };
        task::spawn(async move {
            let stopped = async {
                let _ = table.wait_for(|table| table.gate == Gate::Closed).await;
            };
            let outcome = tokio::select! {
                // First, so that a closed dialer polls no offer again.
                biased;
                // Held by the error of each caller.
                () = stopped => Err(Arc::new(closed())),
                outcome = running.dialer.offer(peer) => outcome,
            };
            // Out of the table first, so that a call that comes from here on makes its own.
            drop(running);
            end.send_replace(Some(outcome));
        });
        Ok(attempt)
    }

    async fn offer(&self, peer: EndpointAddr) -> Outcome {
        // An attempt that ended just before this one started may have attached.
        if self.handle.has_session(&peer.id) {
            return Ok(());
        }
        Box::pin(dial_signal::dial_signal(
            &self.endpoint,
            &self.book,
            peer,
            &self.handle,
            self.deadlines,
            self.ice,
        ))
        .await
        .map_err(Arc::new)
    }
}

/// The entry of an attempt, which goes with this value, also when the attempt panics.
struct Running {
    dialer: SessionDialer,
    remote: EndpointId,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.dialer
            .attempts
            .send_modify(|table| drop(table.running.remove(&self.remote)));
    }
}

/// The cause of a failed attempt, as each caller of the attempt holds it.
#[derive(Debug)]
struct Cause(
    // Every caller of the attempt holds the same error.
    Arc<EndpointError>,
);

impl Cause {
    /// An error of the kind of `error` for one caller.
    fn share(error: &Arc<EndpointError>) -> EndpointError {
        // Held by the error of each caller.
        let source = Box::new(Self(Arc::clone(error)));
        match &**error {
            EndpointError::CapRefused { remote, .. } => EndpointError::CapRefused {
                remote: *remote,
                source,
            },
            EndpointError::NotANeighbor { remote, .. } => EndpointError::NotANeighbor {
                remote: *remote,
                source,
            },
            EndpointError::Internal(_) => EndpointError::Internal(source),
        }
    }

    /// The error that this one stands for: the exchange error of a refusal, and else the whole.
    fn inner(&self) -> &(dyn error::Error + 'static) {
        match &*self.0 {
            EndpointError::CapRefused { source, .. }
            | EndpointError::NotANeighbor { source, .. } => source.as_ref(),
            EndpointError::Internal(_) => &*self.0,
        }
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.inner(), formatter)
    }
}

impl error::Error for Cause {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        self.inner().source()
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
