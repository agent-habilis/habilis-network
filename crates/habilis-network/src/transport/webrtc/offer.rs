//! The offer round: sends one offer and waits for its answer.

use super::signal_deadlines::SignalDeadlines;
use super::{dial_signal, nudge_acceptor};
use crate::daemon::handler_ctx::HandlerCtx;
use crate::transport::admission::AdmissionGuard;
use crate::transport::ceiling::DialReason;

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::EndpointAddr;

use crate::transport::LOG_TARGET;

use crate::daemon::state;
use crate::lookup::EndpointError;
use crate::transport::probe;

use n0_future::task;
use n0_future::time::Instant;
/// What an offer is for, which decides what happens once its session attaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Offer {
    /// The rendezvous: graft at once, and say so.
    Rendezvous,
    /// The rendezvous, while its link is up on the relay: the link is the graft, so only the
    /// connection is nudged onto the session.
    RendezvousLinked,
    /// A pair that needs the lane: graft at once.
    Lane,
    /// A pair with UDP on both ends: detach instead if UDP won. Only this kind
    /// waits on that check, which dials the unicast lane: a lane pair's graft
    /// has to fire inside the freshly proven window, and the rendezvous accepts
    /// no unicast at all. The check holds the admission slot for up to 8 s
    /// after the round (a 3 s dial, then 5 s for UDP to be selected).
    UdpRace,
    /// A pair with UDP on both ends whose direct path is known dead (its proof was stale and
    /// was taken back): nothing to judge, so the frames parked for it flush at once. The
    /// connection that was open before the attach is nudged onto the session, as in the race.
    AfterLoss,
}

/// Note what a lane round that ended with `error` says about the peer. A peer that turns us away as a stranger counts
/// as a failure too. The underlay offers again soon after such an answer, because its link vector is on the way, and a
/// lane has no such reason.
fn note_error(guard: &AdmissionGuard, error: &EndpointError) {
    if matches!(error, EndpointError::CapRefused { .. }) {
        guard.note_refused();
    } else {
        guard.note_failed();
    }
}

/// The shared tail of every offer: hold the admission slot in a spawned
/// task (released by `Drop`, so the slot comes back whether the task
/// returns, is dropped, or is aborted at shutdown), run the JSEP round,
/// note a cap refusal — and on attach report the proven path, so the
/// loop's `DirectOutcome` arm grafts inside the freshly proven window.
/// Without that send nothing grafts a webrtc-shaped peer: the session
/// attaches and the graft never fires.
/// Written once — the two offer entry points had grown diverging copies.
pub(crate) fn spawn_offer_round(
    state: &mut state::EventLoopState,
    context: &HandlerCtx<'_>,
    address: EndpointAddr,
    handle: WebRtcHandle,
    guard: AdmissionGuard,
    offer: Offer,
    reason: DialReason,
) {
    state.idle.offers += 1;
    let peer = address.id;
    let endpoint = context.endpoint.clone();
    let book = state.address_book.clone();
    let ice = state.webrtc_ice;
    let proven = state.direct_proven.clone();
    let pool = state.unicast_pool.clone();
    let epoch = guard.epoch();
    let node = endpoint.id();
    let task = task::spawn(async move {
        let started = Instant::now();
        tracing::debug!(target: LOG_TARGET, node = %node.fmt_short(), %peer, book = ?book.get_endpoint_info(peer), "offer round started");
        let dialed = dial_signal::dial_signal(
            &endpoint,
            &book,
            address,
            &handle,
            SignalDeadlines::DEFAULT,
            ice,
            &guard,
        );
        if let Err(error) = Box::pin(dialed).await {
            note_error(&guard, &error);
            tracing::debug!(target: LOG_TARGET, %peer, %error, age_ms = started.elapsed().as_millis(), "webrtc offer failed");
            return;
        }
        tracing::debug!(target: LOG_TARGET, node = %node.fmt_short(), %peer, age_ms = started.elapsed().as_millis(), "offer round ended: signalled");
        // A connection opened before the attach rides the session only after a connect.
        if offer == Offer::UdpRace {
            nudge_acceptor::nudge_session(&endpoint, peer).await;
            // The race is judged on the connection after the nudge, before taking a ceiling unit:
            // if UDP already won, detaching immediately must not evict an existing direct peer.
            if pool.udp_won(peer).await {
                guard.forget_rounds();
                if handle.detach(&peer) {
                    tracing::debug!(target: LOG_TARGET, %peer, "udp won the race; webrtc session detached");
                }
                return;
            }
            guard.note_session_for(reason);
            let _ = proven.send(probe::DirectOutcome {
                peer,
                news: probe::PathNews::Offered,
            });
            return;
        }
        guard.note_session_for(reason);
        if matches!(offer, Offer::AfterLoss | Offer::RendezvousLinked) {
            nudge_acceptor::nudge_session(&endpoint, peer).await;
        }
        if offer == Offer::RendezvousLinked {
            tracing::info!(target: LOG_TARGET, %peer, "webrtc session attached to the linked rendezvous");
        } else {
            if offer == Offer::Rendezvous {
                tracing::info!(target: LOG_TARGET, %peer, "webrtc session attached to the rendezvous");
            }
            let _ = proven.send(probe::DirectOutcome {
                peer,
                news: probe::PathNews::Offered,
            });
        }
    });
    state
        .webrtc_admission
        .track(peer, epoch, task.abort_handle());
}

#[cfg(test)]
mod tests {
    use crate::lookup::EndpointError;
    use crate::testing;
    use crate::transport::admission::SignalAdmission;

    use habilis_network_iroh_webrtc_transport::{WebRtcHandle, WebRtcTransport};
    use std::io;
    use std::sync::Arc;
    use tokio::time;

    /// **Each error of a lane round but a refusal at the cap makes the peer rest.** An error that starts no rest lets
    /// the next round start at once.
    #[test]
    fn a_lane_round_that_is_turned_away_counts_as_a_failed_round() {
        // The end of a rest is a task of the runtime.
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            time::pause();
            let remote = testing::endpoint_id(1);
            let hub = WebRtcHandle::new(WebRtcTransport::new(testing::endpoint_id(2)));
            // the error keeps its cause shared
            let source = || Arc::new(io::Error::other("the exchange ended"));
            let turned_away = EndpointError::NotANeighbor {
                remote,
                source: source(),
            };
            let at_cap = EndpointError::CapRefused {
                remote,
                source: source(),
            };
            for (error, rests) in [
                (turned_away, true),
                (EndpointError::Internal(source()), true),
                (at_cap, false),
            ] {
                let admission = SignalAdmission::new(8);
                let round = admission.try_admit_offer(remote, &hub).expect("a round");
                super::note_error(&round, &error);
                assert_eq!(admission.is_resting(&remote), rests, "{error}");
            }
        });
    }
}
