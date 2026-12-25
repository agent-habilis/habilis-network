//! A session with a peer, for a caller that has no event loop.

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr};
use n0_future::time;

use super::dial_signal;
use super::ice_profile::IceProfile;
use super::signal_deadlines::SignalDeadlines;
use crate::lookup::EndpointError;
use crate::transport::admission::{AdmissionGuard, Refusal, SignalAdmission};

/// Give `handle` a session with `peer`: the one that it holds, or the one of a new offer.
///
/// A node runs 1 round with a peer at a time, and `admission` says so for its offers and its answers: it is the table of
/// the [`WebRtcSignalAcceptor`](super::WebRtcSignalAcceptor) of the node. A call that finds a round with `peer` waits
/// for its end and takes its session, or its error. A round that its caller dropped has neither, and the call offers in
/// its place.
///
/// # Errors
/// The signalling dial fails, the peer refuses, the table takes no round, or no session is there before the deadline of
/// one round. A call that waited for a round gets the error of that round.
///
/// # Examples
///
/// It opens a `WebRTC` session with a peer. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::iroh::{Endpoint, EndpointAddr};
/// use habilis_network::net::{EndpointError, address_book};
/// use habilis_network::net::direct::{IceProfile, SignalAdmission, WebRtcHandle, open_session};
///
/// # async fn demo(endpoint: &Endpoint, peer: EndpointAddr, handle: &WebRtcHandle, admission: &SignalAdmission, ice: IceProfile) -> Result<(), EndpointError> {
/// let book = address_book(endpoint);
/// open_session(endpoint, &book, peer, handle, admission, ice).await
/// # }
/// ```
pub async fn open_session(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    admission: &SignalAdmission,
    ice: IceProfile,
) -> Result<(), EndpointError> {
    let deadlines = SignalDeadlines::DEFAULT;
    open_session_with(endpoint, book, peer, handle, admission, deadlines, ice).await
}

/// [`open_session`] with the deadlines spelled out, so tests need not wait them.
///
/// # Errors
/// As [`open_session`].
pub(crate) async fn open_session_with(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    admission: &SignalAdmission,
    deadlines: SignalDeadlines,
    ice: IceProfile,
) -> Result<(), EndpointError> {
    let remote = peer.id;
    let dial = async |guard: AdmissionGuard| {
        let peer = peer.clone();
        let round = dial_signal::dial_signal(endpoint, book, peer, handle, deadlines, ice, &guard);
        Box::pin(round).await
    };
    // Nobody to wait for: the deadline of the round is the limit of the call, so the round says that it failed.
    if let Ok(guard) = admission.try_admit_offer(remote, handle) {
        return dial(guard).await;
    }
    let after_the_others = async {
        loop {
            match admission.try_admit_offer(remote, handle) {
                Ok(guard) => return dial(guard).await,
                Err(Refusal::HaveSession) => return Ok(()),
                Err(Refusal::InFlight) => admission.round_over(remote).await?,
                Err(
                    refusal @ (Refusal::Cooling
                    | Refusal::Evicted
                    | Refusal::ShuttingDown
                    | Refusal::Denied
                    | Refusal::Pinned
                    | Refusal::AtCapacity),
                ) => {
                    return Err(EndpointError::internal(anyhow::anyhow!(
                        "no webrtc round with {remote} now: {refusal:?}"
                    )));
                }
            }
        }
    };
    // The end of this limit is not the end of a round: a caller that is left offers in its place.
    time::timeout(deadlines.round, after_the_others)
        .await
        .unwrap_or_else(|_elapsed| {
            Err(EndpointError::internal(anyhow::anyhow!(
                "no webrtc session with {remote} in {:?}",
                deadlines.round
            )))
        })
}
