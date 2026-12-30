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

/// Who asked for a round, which decides how its session takes its unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Origin {
    /// A knock on a door: a stranger asks, so its session evicts nobody.
    Door,
    /// Any other reason: the session registers as every session does, and can evict.
    Member,
}

/// A round that was admitted: the slot that it holds, what it is for and who asked for it.
pub(crate) struct Admitted {
    pub(crate) guard: AdmissionGuard,
    pub(crate) offer: Offer,
    pub(crate) origin: Origin,
    /// Whether the session evicts at the ceiling, when `origin` lets it.
    pub(crate) reason: DialReason,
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
    round: Admitted,
) {
    let Admitted {
        guard,
        offer,
        origin,
        reason,
    } = round;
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
        tracing::debug!(target: LOG_TARGET, node = %node.fmt_short(), %peer, book = ?book.info_of(peer), "offer round started");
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
            if !registers(&guard, origin, reason) {
                return;
            }
            let _ = proven.send(probe::DirectOutcome {
                peer,
                news: probe::PathNews::Offered(epoch),
            });
            return;
        }
        // The peer took the round: it is not refusing us, so its wait starts over.
        if !registers(&guard, origin, reason) {
            return;
        }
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
                news: probe::PathNews::Offered(epoch),
            });
        }
    });
    state
        .webrtc_admission
        .track(peer, epoch, task.abort_handle());
}

/// Put the session of a round of `origin` in the ledger. Returns whether it stays: the admission
/// table detaches one that does not, and a session of a door evicts nobody.
fn registers(guard: &AdmissionGuard, origin: Origin, reason: DialReason) -> bool {
    match origin {
        Origin::Member => guard.note_session_for(reason),
        Origin::Door => guard.note_session_of_door(),
    }
}

#[cfg(test)]
mod tests {
    use super::{Origin, registers};
    use crate::lookup::EndpointError;
    use crate::testing::{self, FakeHub};
    use crate::transport::Sessions;
    use crate::transport::admission::SignalAdmission;
    use crate::transport::ceiling::DialReason;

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

    #[test]
    fn a_stale_door_round_keeps_the_session_of_a_later_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        let joiner = testing::endpoint_id(1);
        let first = admission.try_admit(joiner, &hub).expect("a round");
        admission.take_back_round(joiner, first.epoch(), &hub);
        let _later = admission.try_admit(joiner, &hub).expect("a later round");
        hub.attach(joiner);

        let kept = registers(&first, Origin::Door, DialReason::Unprompted);

        assert!(!kept, "a stale round registered");
        assert!(hub.has_session(&joiner), "the later round lost its session");
    }

    #[test]
    fn a_door_round_with_no_room_loses_its_own_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(2);
        let hub = FakeHub::default();
        let joiner = testing::endpoint_id(1);
        let round = admission.try_admit(joiner, &hub).expect("a round");
        for byte in [2, 3] {
            hub.attach(testing::endpoint_id(byte));
            admission.note_success(testing::endpoint_id(byte));
        }
        hub.attach(joiner);

        let kept = registers(&round, Origin::Door, DialReason::Unprompted);

        assert!(!kept, "a session fitted over the cap");
        assert!(!hub.has_session(&joiner), "the session stays attached");
    }
}
