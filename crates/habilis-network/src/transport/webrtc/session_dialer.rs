//! The offer side of a node that runs no mesh: 1 attempt per peer at a time.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::{error, fmt};

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr, EndpointId};
use n0_future::task;
use parking_lot::Mutex;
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
/// The clones of a dialer share that rule.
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
    // The clones of a dialer and the attempts that run share the table.
    attempts: Arc<Attempts>,
}

/// What an attempt came to. The error is shared, because every caller of the attempt gets it.
type Outcome = Result<(), Arc<EndpointError>>;

/// The attempts that run, by peer. An entry goes when its attempt ends.
type Attempts = Mutex<HashMap<EndpointId, watch::Receiver<Option<Outcome>>>>;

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
            attempts: Arc::default(),
        }
    }

    /// Return once the node holds a session with `peer`, and offer one if it holds none.
    ///
    /// A call that comes while an attempt to the peer runs takes the result of that attempt, so
    /// no call waits for more than 1 attempt. A call that comes after a failed attempt ended
    /// makes a new one. A dropped call waits no more. An attempt that has started runs to its
    /// end, because the peer is in the middle of it.
    ///
    /// # Errors
    /// The signalling dial fails, the peer refuses, the negotiation does not complete before the
    /// deadline, or too many attempts run.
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

    /// The attempt to `peer` that runs, or a new one.
    fn attempt(
        &self,
        peer: EndpointAddr,
    ) -> Result<watch::Receiver<Option<Outcome>>, EndpointError> {
        let remote = peer.id;
        let mut attempts = self.attempts.lock();
        let full = attempts.len() >= MAX_ATTEMPTS;
        let entry = match attempts.entry(remote) {
            Entry::Occupied(entry) => return Ok(entry.get().clone()),
            Entry::Vacant(_) if full => {
                return Err(EndpointError::internal(anyhow::anyhow!(
                    "{MAX_ATTEMPTS} attempts run: no session to {remote} is offered"
                )));
            }
            Entry::Vacant(entry) => entry,
        };
        let (end, attempt) = watch::channel(None);
        entry.insert(attempt.clone());
        let dialer = self.clone();
        // A task of its own, so that a caller that goes away does not cut an offer that the peer
        // is answering: the peer would refuse the next one until it gave the first one up.
        task::spawn(async move {
            let running = Running { dialer, remote };
            let outcome = running.dialer.offer(peer).await;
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
        self.dialer.attempts.lock().remove(&self.remote);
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
