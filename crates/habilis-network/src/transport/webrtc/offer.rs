//! The offer round: sends one offer and waits for its answer.

use super::{dial_signal, nudge_acceptor};
use crate::daemon::handler_ctx::HandlerCtx;
use crate::transport::ceiling::DialReason;
use crate::transport::{AdmissionGuard, RoundEpoch, SignalAdmission};

use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use iroh::{EndpointAddr, EndpointId};

use crate::transport::LOG_TARGET;

use crate::daemon::state;
use crate::lookup::EndpointError;
use crate::transport::probe;

use super::consts::SIGNAL_EXCHANGE_DEADLINE;
use n0_future::time::Instant;
use n0_future::{task, time};
use std::time::Duration;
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

/// How the session of a round takes its place in the ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    /// The session of a stranger: it evicts nobody, and it goes when no unit is free.
    Door,
    /// The session of a member. At the ceiling it evicts, or it becomes an extra, as the reason says.
    Member(DialReason),
}

/// A round that was admitted: the slot that it holds, what it is for and how its session registers.
pub(crate) struct Admitted {
    pub(crate) guard: AdmissionGuard,
    pub(crate) offer: Offer,
    pub(crate) place: Place,
}

/// The shared tail of every offer: hold the admission slot in a spawned
/// task (released by `Drop`, so the slot comes back whether the task
/// returns, is dropped, or is aborted at shutdown), run the JSEP round,
/// note a cap refusal — and on attach report the proven path, so the
/// loop's `DirectOutcome` arm grafts inside the freshly proven window.
/// Without that send nothing ever moves a webrtc-shaped peer out of
/// `Pending`: the session attaches and the graft still never fires
/// (observed native↔browser: `links_pending=1` for the life of a cell).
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
        place,
    } = round;
    let peer = address.id;
    let endpoint = context.endpoint.clone();
    let book = state.address_book.clone();
    let admission = state.webrtc_admission.clone();
    let ice = state.webrtc_ice;
    let proven = state.direct_proven.clone();
    let pool = state.unicast_pool.clone();
    let epoch = guard.epoch();
    let node = endpoint.id();
    let task = task::spawn(async move {
        let guard = guard;
        let started = Instant::now();
        tracing::debug!(target: LOG_TARGET, node = %node.fmt_short(), %peer, book = ?book.get_endpoint_info(peer), "offer round started");
        let offered = Box::pin(dial_signal::offer_session(
            &endpoint, &book, address, &handle, ice,
        ))
        .await;
        let session = match offered {
            Ok(session) => session,
            Err(error) => {
                note_failure(&admission, &guard, peer, &error, SIGNAL_EXCHANGE_DEADLINE).await;
                tracing::debug!(target: LOG_TARGET, %peer, %error, age_ms = started.elapsed().as_millis(), "webrtc offer failed");
                return;
            }
        };
        tracing::debug!(target: LOG_TARGET, node = %node.fmt_short(), %peer, age_ms = started.elapsed().as_millis(), "offer round ended: signalled");
        // A connection opened before the attach rides the session only after a connect.
        if offer == Offer::UdpRace {
            nudge_acceptor::nudge_session(&endpoint, peer).await;
            // The race is judged on the connection after the nudge, before taking a ceiling unit:
            // if UDP already won, detaching immediately must not evict an existing direct peer.
            if pool.udp_won(peer).await {
                admission.forget_refusal(peer);
                if session.end() {
                    tracing::debug!(target: LOG_TARGET, %peer, "udp won the race; webrtc session detached");
                }
                return;
            }
            if !registers(&admission, peer, place, epoch) {
                return;
            }
            session.keep();
            let _ = proven.send(probe::DirectOutcome {
                peer,
                direct: true,
                answered: false,
                running: None,
                round: Some(epoch),
            });
            return;
        }
        // The peer took the round: it is not refusing us, so its wait starts over.
        if !registers(&admission, peer, place, epoch) {
            return;
        }
        session.keep();
        if matches!(offer, Offer::AfterLoss | Offer::RendezvousLinked) {
            nudge_acceptor::nudge_session(&endpoint, peer).await;
        } else {
            // iroh opens the session's path on a connection only from its client side, when a
            // dial names the address. Spawned: the graft must not wait for this dial.
            let nudging = endpoint.clone();
            task::spawn(async move { nudge_acceptor::nudge_session(&nudging, peer).await });
        }
        if offer == Offer::RendezvousLinked {
            tracing::info!(target: LOG_TARGET, %peer, "webrtc session attached to the linked rendezvous");
        } else {
            if offer == Offer::Rendezvous {
                tracing::info!(target: LOG_TARGET, %peer, "webrtc session attached to the rendezvous");
            }
            let _ = proven.send(probe::DirectOutcome {
                peer,
                direct: true,
                answered: false,
                running: None,
                round: Some(epoch),
            });
        }
    });
    state
        .webrtc_admission
        .track(peer, epoch, task.abort_handle());
}

/// Record what the error of an offer says about `peer`.
///
/// A crossed offer did not fail: the offer of the peer won and is on its way. The round keeps the slot for it, and the
/// slot goes to the answer when it arrives. If it does not arrive in `winner_deadline`, the pair has no session and the
/// round failed.
async fn note_failure(
    admission: &SignalAdmission,
    round: &AdmissionGuard,
    peer: EndpointId,
    error: &EndpointError,
    winner_deadline: Duration,
) {
    let epoch = round.epoch();
    if matches!(error, EndpointError::Crossed { .. }) {
        tracing::debug!(target: LOG_TARGET, %peer, "our offer crossed the one of the peer, which wins");
        if time::timeout(winner_deadline, round.given_up())
            .await
            .is_ok()
        {
            return;
        }
    }
    if matches!(error, EndpointError::CapRefused { .. }) && admission.is_live_round(peer, epoch) {
        admission.note_refused(peer);
    }
    admission.note_round_failed_of(peer, epoch);
    admission.wake_when_due(peer);
}

/// Put the session of a round in the ledger, in its `place`. Returns whether it stays: the admission
/// table detaches one that does not, and a session of a door evicts nobody.
fn registers(
    admission: &SignalAdmission,
    peer: EndpointId,
    place: Place,
    epoch: RoundEpoch,
) -> bool {
    match place {
        Place::Member(reason) => admission.note_success_of_round(peer, epoch, reason),
        Place::Door => admission.note_success_without_eviction(peer, epoch),
    }
}

#[cfg(test)]
mod tests {
    use super::{Place, SignalAdmission, note_failure, registers};
    use crate::lookup::EndpointError;
    use crate::testing::{self, FakeHub};
    use crate::transport::Sessions;
    use std::time::Duration;
    use tokio::time;

    fn crossed(peer: iroh::EndpointId) -> EndpointError {
        EndpointError::Crossed {
            remote: peer,
            source: anyhow::anyhow!("closed by the peer").into(),
        }
    }

    /// **An offer that crossed the winning one of the peer is no failure of the pair.** The answer to the winner takes
    /// the slot, and after the loss of its session the node offers at once.
    #[test]
    fn a_crossed_offer_records_no_failure_and_earns_no_wait() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            time::pause();
            let admission = SignalAdmission::new(2);
            let hub = FakeHub::default();
            let peer = testing::endpoint_id(1);
            let ours = admission.try_admit_offer(peer, &hub).expect("our offer");
            let error = crossed(peer);
            let (answer, ()) = tokio::join!(
                async {
                    time::sleep(Duration::from_secs(1)).await;
                    assert!(
                        !admission.has_failed_round(&peer),
                        "the crossed offer counts as a failure while the winner is on its way"
                    );
                    let answer = admission.try_admit_answer(peer, &hub, true);
                    answer.expect("the answer takes the slot of our offer")
                },
                note_failure(&admission, &ours, peer, &error, Duration::from_secs(5))
            );
            drop(ours);
            hub.attach(peer);
            let place = Place::Member(super::DialReason::Demand);
            let kept = registers(&admission, peer, place, answer.epoch());
            assert!(kept, "the session of the answer does not register");
            drop(answer);
            assert!(!admission.has_failed_round(&peer), "a failed round stays");

            assert!(hub.detach(&peer), "the session is lost");
            let next = admission.try_admit_offer(peer, &hub);
            assert!(next.is_ok(), "the next offer waits: {next:?}");
        });
    }

    /// The winning offer never arrives, so the pair has no session: the round fails, and only at the end of the wait.
    #[test]
    fn a_crossed_offer_fails_once_when_the_winner_does_not_arrive() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            time::pause();
            let admission = SignalAdmission::new(2);
            let hub = FakeHub::default();
            let peer = testing::endpoint_id(1);
            let ours = admission.try_admit_offer(peer, &hub).expect("our offer");
            let error = crossed(peer);
            let wait = Duration::from_secs(5);
            let early = async {
                time::sleep(Duration::from_secs(4)).await;
                admission.has_failed_round(&peer)
            };
            let (failed_early, ()) =
                tokio::join!(early, note_failure(&admission, &ours, peer, &error, wait));

            assert!(!failed_early, "the round failed before the end of the wait");
            assert!(admission.has_failed_round(&peer), "the round did not fail");
            drop(ours);
            assert_eq!(admission.in_flight(), 0, "the slot stays held");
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

        let kept = registers(&admission, joiner, Place::Door, first.epoch());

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

        let kept = registers(&admission, joiner, Place::Door, round.epoch());

        assert!(!kept, "a session fitted over the cap");
        assert!(!hub.has_session(&joiner), "the session stays attached");
    }
}
