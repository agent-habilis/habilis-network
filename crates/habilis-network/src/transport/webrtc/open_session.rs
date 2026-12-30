//! A session with a peer, for a caller that has no event loop.

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr};
use n0_future::{task, time};

use super::ice_profile::IceProfile;
use super::signal_deadlines::SignalDeadlines;
use super::{dial_signal, nudge_acceptor};
use crate::lookup::EndpointError;
use crate::transport::admission::{Refusal, SignalAdmission};

/// Give `handle` a session with `peer`: the one that it holds, or the one of a new offer.
///
/// A node runs one round with a peer at a time, and `admission` says so for its offers and its answers: it is the table
/// of the [`WebRtcSignalAcceptor`](super::WebRtcSignalAcceptor) of the node. A call that finds a round with `peer` waits
/// for its end, and takes its session or offers in its place. When the peer offers at the same time, the offer of the
/// lower id wins, and both calls take its session.
///
/// After the attach it nudges the peer, so that a connection that the endpoint holds moves onto the session. The nudge
/// runs in the background.
///
/// # Errors
/// The signalling dial fails, the peer refuses, the table takes no round, or no session is there before the deadline of
/// one round.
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
    open_session_within(endpoint, book, peer, handle, admission, ice, deadlines).await
}

/// [`open_session`] with the deadlines given.
pub(super) async fn open_session_within(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    admission: &SignalAdmission,
    ice: IceProfile,
    deadlines: SignalDeadlines,
) -> Result<(), EndpointError> {
    let remote = peer.id;
    let session = async {
        loop {
            let guard = match admission.try_admit_open(remote, handle) {
                Ok(guard) => guard,
                Err(Refusal::HaveSession) => return Ok(()),
                Err(Refusal::InFlight) => {
                    admission.round_over(remote).await;
                    continue;
                }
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
            };
            let round = Box::pin(dial_signal::offer_session(
                endpoint,
                book,
                peer.clone(),
                handle,
                ice,
            ));
            // The offer of the peer won: its round is the round of the pair now, and ours is dropped.
            let dialed = tokio::select! {
                biased;
                () = guard.given_up() => continue,
                dialed = round => dialed,
            };
            if matches!(dialed, Err(EndpointError::Crossed { .. })) {
                // The offer that won is on its way, and it takes the slot of this round when it arrives. A peer whose
                // offer ended meanwhile sends none, so the wait has the limit of one exchange.
                let _ = time::timeout(deadlines.exchange, guard.given_up()).await;
                continue;
            }
            dialed?.keep();
            let endpoint = endpoint.clone();
            task::spawn(async move { nudge_acceptor::nudge_session(&endpoint, remote).await });
            return Ok(());
        }
    };
    time::timeout(deadlines.round, session)
        .await
        .unwrap_or_else(|_elapsed| {
            Err(EndpointError::internal(anyhow::anyhow!(
                "no webrtc session with {remote} in {:?}",
                deadlines.round
            )))
        })
}
