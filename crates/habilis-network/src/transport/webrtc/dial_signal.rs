//! Dialling a peer over the signalling plane.

use super::consts::MESH_WEBRTC_SIGNAL_ALPN;
use super::ice_profile::IceProfile;
use super::round_connection::{self, RoundConnection};
use super::signal_deadlines::SignalDeadlines;
use super::web_rtc_signal_acceptor;

use anyhow::Result;
use habilis_network_iroh_webrtc_transport::{SignalEnvelope, WebRtcHandle};
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr};

use crate::transport::LOG_TARGET;
use crate::transport::admission::AdmissionGuard;
#[cfg(test)]
use crate::transport::admission::SignalAdmission;
#[cfg(test)]
use crate::util::tuning;

use crate::lookup::EndpointError;

use n0_future::time;
/// Offer a session to `peer` and attach it, in the round that `guard` holds: a node runs 1 round with a peer at a time,
/// so nobody dials without one. The dial ends with its round: when the slot is given up, the offer is too, because an
/// offer that arrives late ends the session that the pair has by then. The caller decides *whether* to dial (see the
/// role rule in `lifecycle`); this only performs the exchange, and tells the guard when the signal connection to the
/// peer is up and why the round failed.
///
/// # Errors
/// The signalling dial fails, the peer refuses, the round is given up, or the negotiation does not
/// complete before the deadline.
pub(crate) async fn dial_signal(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    deadlines: SignalDeadlines,
    ice: IceProfile,
    guard: &AdmissionGuard,
) -> Result<(), EndpointError> {
    // Bounded as a whole, because every step below can hang and only some of
    // them have a budget of their own. Nothing here was bounded before: the old
    // `JSEP_DEADLINE` wrapped only `complete()`, which runs *after* the answer
    // is read — so a peer that accepted our connection and then stalled before
    // writing kept this future alive for the life of the process, and its QUIC
    // keep-alives meant the connection never idled out either.
    let remote = peer.id;
    // Boxed for the same reason `answer_one` is: the pending session state
    // is large, and this future is held across a spawn.
    let round = Box::pin(dial_signal_round(
        endpoint, book, peer, handle, deadlines, ice, guard,
    ));
    let in_time = tokio::select! {
        biased;
        in_time = time::timeout(deadlines.round, round) => in_time,
        () = guard.given_up() => {
            return Err(EndpointError::internal(anyhow::anyhow!(
                "our offer to {remote} was given up"
            )));
        }
    };
    let ended = match in_time {
        Ok(result) => result,
        Err(_elapsed) => Err(EndpointError::internal(anyhow::anyhow!(
            "webrtc signalling with {remote} exceeded {:?}",
            deadlines.round
        ))),
    };
    // The offer of the peer won over a crossed one, so the pair still has a round.
    if let Err(error) = &ended
        && !matches!(error, EndpointError::Crossed { .. })
    {
        guard.share_failure(error);
    }
    ended
}

pub(crate) async fn dial_signal_round(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    deadlines: SignalDeadlines,
    ice: IceProfile,
    guard: &AdmissionGuard,
) -> Result<(), EndpointError> {
    let remote = peer.id;
    let local = endpoint.id();

    // Built before the dial, not after: the answerer's `accept_bi` returns as
    // soon as our stream opens, and it then sits through our whole gathering
    // budget waiting to read. Gathering first shortens its read window by
    // several seconds and costs us nothing.
    let offer = super::build_offer(local, handle, ice)
        .await
        .map_err(EndpointError::internal)?;

    // The connect holds the peer's slot like every later step does, and an id that nobody serves
    // never answers it: without its own bound the round lives to the round deadline.
    let dialed = match time::timeout(
        deadlines.exchange,
        endpoint.connect(peer, MESH_WEBRTC_SIGNAL_ALPN),
    )
    .await
    {
        Ok(connection) => connection.map_err(|error| {
            EndpointError::internal(
                anyhow::Error::new(error).context("dial the mesh WebRTC signal ALPN"),
            )
        })?,
        Err(_elapsed) => {
            return Err(EndpointError::internal(anyhow::anyhow!(
                "dial of the mesh WebRTC signal ALPN of {remote} exceeded {:?}",
                deadlines.exchange
            )));
        }
    };

    guard.note_reached();
    let held = RoundConnection(dialed);
    let connection = &held.0;

    // Any step of the exchange can be the one that trips over a refusal: a peer
    // at its cap closes as soon as it sees the connection, often before our
    // offer is even written. Consulting the close reason once, on whichever step
    // noticed, is what makes the refusal visible — checking it on only the
    // timeout branch missed every prompt refusal, which is all of them.
    let offer_bytes = serde_json::to_vec(offer.envelope())
        .map_err(|error| EndpointError::internal(error.into()))?;
    let raw = match web_rtc_signal_acceptor::exchange_envelopes(
        connection,
        &offer_bytes,
        remote,
        deadlines,
    )
    .await
    {
        Ok(raw) => raw,
        Err(error) => {
            return Err(web_rtc_signal_acceptor::with_refusal(
                connection, error, remote,
            ));
        }
    };
    let answer: SignalEnvelope = serde_json::from_slice(&raw).map_err(|error| {
        EndpointError::internal(anyhow::Error::new(error).context("parse signal answer"))
    })?;

    // The answer is here, but its side can still give the round up. Then no session comes, and only the close says so.
    let attached = tokio::select! {
        attached = offer.answer(answer).complete(remote, handle) => attached,
        () = round_connection::given_up(connection) => Err(anyhow::anyhow!("{remote} gave its answer up")),
    };
    attached.map_err(EndpointError::internal)?;
    web_rtc_signal_acceptor::register_session_addr(book, remote);
    // Signalling is done the moment the session is attached; the data rides its
    // own connections from here.
    connection.close(0u32.into(), b"jsep done");
    tracing::debug!(target: LOG_TARGET, %remote, "webrtc session attached (offerer)");
    Ok(())
}

/// Tests only: [`dial_signal`] for a node that runs no other round: its table is new.
///
/// # Errors
/// As [`dial_signal`].
#[cfg(test)]
pub(crate) async fn dial_signal_with(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    deadlines: SignalDeadlines,
    ice: IceProfile,
) -> Result<(), EndpointError> {
    let guard = SignalAdmission::new(tuning::MAX_CONNECTIONS)
        .try_admit_offer(peer.id, handle)
        .expect("a new table admits the first round, and the node holds no session with the peer");
    dial_signal(endpoint, book, peer, handle, deadlines, ice, &guard).await
}
