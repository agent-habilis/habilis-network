//! Dialling a peer over the signalling plane.

use super::consts::MESH_WEBRTC_SIGNAL_ALPN;
use super::ice_profile::IceProfile;
use super::owned_session::OwnedSession;
use super::signal_deadlines::SignalDeadlines;
use super::web_rtc_signal_acceptor;

use anyhow::Result;
use habilis_network_iroh_webrtc_transport::{SignalEnvelope, WebRtcHandle};
use iroh::address_lookup::memory::MemoryLookup;
use iroh::{Endpoint, EndpointAddr};

use crate::transport::LOG_TARGET;

use crate::lookup::EndpointError;

use n0_future::time;
/// Tests only: [`offer_session`] with the nudge, by a node that asks no admission table.
#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) async fn dial_signal(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    ice: IceProfile,
) -> Result<(), EndpointError> {
    use n0_future::task;

    let remote = peer.id;
    let session = Box::pin(offer_session(endpoint, book, peer, handle, ice)).await?;
    session.keep();
    let endpoint = endpoint.clone();
    task::spawn(async move { super::nudge_acceptor::nudge_session(&endpoint, remote).await });
    Ok(())
}

/// Offer a session to `peer` and attach it. The caller decides whether to offer, holds the slot of the pair, and nudges
/// the peer after the attach. The session ends when the caller drops it without [`OwnedSession::keep`].
///
/// # Errors
/// The signalling dial fails, the peer refuses, or the negotiation does not complete before the deadline.
pub(crate) async fn offer_session(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    ice: IceProfile,
) -> Result<OwnedSession, EndpointError> {
    Box::pin(offer_session_within(
        endpoint,
        book,
        peer,
        handle,
        SignalDeadlines::DEFAULT,
        ice,
    ))
    .await
}

/// [`offer_session`] with the deadlines spelled out, so tests need not wait them.
///
/// # Errors
/// As [`offer_session`].
pub(crate) async fn offer_session_within(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    deadlines: SignalDeadlines,
    ice: IceProfile,
) -> Result<OwnedSession, EndpointError> {
    // Bounded as a whole, because every step below can hang and only some of
    // them have a budget of their own. Nothing here was bounded before: the old
    // `JSEP_DEADLINE` wrapped only `complete()`, which runs *after* the answer
    // is read — so a peer that accepted our connection and then stalled before
    // writing kept this future alive for the life of the process, and its QUIC
    // keep-alives meant the connection never idled out either.
    let remote = peer.id;
    match time::timeout(
        deadlines.round,
        // Boxed for the same reason `answer_one` is: the pending session state
        // is large, and this future is held across a spawn.
        Box::pin(dial_signal_round(
            endpoint, book, peer, handle, deadlines, ice,
        )),
    )
    .await
    {
        Ok(result) => result,
        Err(_elapsed) => Err(EndpointError::internal(anyhow::anyhow!(
            "webrtc signalling with {remote} exceeded {:?}",
            deadlines.round
        ))),
    }
}

pub(crate) async fn dial_signal_round(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    deadlines: SignalDeadlines,
    ice: IceProfile,
) -> Result<OwnedSession, EndpointError> {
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
    let connection = match time::timeout(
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

    // Any step of the exchange can be the one that trips over a refusal: a peer
    // at its cap closes as soon as it sees the connection, often before our
    // offer is even written. Consulting the close reason once, on whichever step
    // noticed, is what makes the refusal visible — checking it on only the
    // timeout branch missed every prompt refusal, which is all of them.
    let offer_bytes = serde_json::to_vec(offer.envelope())
        .map_err(|error| EndpointError::Internal(error.into()))?;
    let raw = match web_rtc_signal_acceptor::exchange_envelopes(
        &connection,
        &offer_bytes,
        remote,
        deadlines,
    )
    .await
    {
        Ok(raw) => raw,
        Err(error) => {
            return Err(web_rtc_signal_acceptor::with_refusal(
                &connection,
                error,
                remote,
            ));
        }
    };
    let answer: SignalEnvelope = serde_json::from_slice(&raw).map_err(|error| {
        EndpointError::internal(anyhow::Error::new(error).context("parse signal answer"))
    })?;

    let session = Box::pin(offer.answer(answer).complete(remote, handle))
        .await
        .map_err(EndpointError::internal)?;
    web_rtc_signal_acceptor::register_session_addr(book, remote);
    // Signalling is done the moment the session is attached; the data rides its
    // own connections from here.
    connection.close(0u32.into(), b"jsep done");
    tracing::debug!(target: LOG_TARGET, %remote, "webrtc session attached (offerer)");
    Ok(session)
}

/// Tests only: [`offer_session_within`] by a node that keeps no ledger.
#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) async fn dial_signal_with(
    endpoint: &Endpoint,
    book: &MemoryLookup,
    peer: EndpointAddr,
    handle: &WebRtcHandle,
    deadlines: SignalDeadlines,
    ice: IceProfile,
) -> Result<(), EndpointError> {
    let round = offer_session_within(endpoint, book, peer, handle, deadlines, ice);
    Box::pin(round).await.map(OwnedSession::keep)
}
