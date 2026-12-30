//! The outcome of a direct probe of one peer.

use iroh::EndpointId;
use tokio::sync::mpsc;

use crate::daemon::state::{DirectState, EventLoopState, ProbeId};
use crate::transport::RoundEpoch;
use crate::util::clock::Instant;

/// News of the direct path to a peer, reported back to the event loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectOutcome {
    pub(crate) peer: EndpointId,
    pub(crate) news: PathNews,
}

/// What told of the direct path to a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PathNews {
    /// A probe of this node ended.
    ProbeEnded {
        /// The probe.
        probe: ProbeId,
        /// Whether it saw a direct path.
        direct: bool,
    },
    /// The session of this round, which this node offered, attached.
    Offered(RoundEpoch),
    /// The session of this round, which the peer offered, attached. The answerer grafts and flushes only when a frame
    /// is held for the peer, see [`DirectOutcome::applies`].
    Answered(RoundEpoch),
}

impl DirectOutcome {
    /// Whether the loop acts on this outcome at `now`. The result of a probe counts only while the mark of that probe
    /// is there: a peer that a link proved meanwhile, that left, or that an outage gave a new probe, keeps what it
    /// has. The session of a round counts only while the round is not stale: it was not given up, and no later round
    /// took its slot. A round that ended by itself is live, also when its session went before this read (UDP took over,
    /// the ceiling or the idle sweep took it): the peer is still grafted. An answered session matters only when a frame
    /// is held for the peer, which waits for the attach to be flushed.
    pub(crate) fn applies(self, state: &EventLoopState, now: Instant) -> bool {
        match self.news {
            PathNews::ProbeEnded { probe, .. } => {
                state.direct.get(&self.peer) == Some(&DirectState::Pending(probe))
            }
            PathNews::Offered(round) => !state.webrtc_admission.is_stale_round(self.peer, round),
            PathNews::Answered(round) => {
                !state.webrtc_admission.is_stale_round(self.peer, round)
                    && state.lane_session_wanted(self.peer, now)
            }
        }
    }
}

/// The result of a probe on its way to the loop. It goes out when it is dropped, so the end of the task sends it, in
/// whatever way the task ends, and no mark outlives its probe.
#[derive(Debug)]
#[must_use = "the result of the probe goes out when the report is dropped"]
pub(crate) struct ProbeReport {
    peer: EndpointId,
    probe: ProbeId,
    direct: bool,
    news: mpsc::UnboundedSender<DirectOutcome>,
}

impl ProbeReport {
    /// The report of `probe`, which starts now. It says that there is no direct path until [`Self::end`] says more.
    pub(crate) fn new(
        peer: EndpointId,
        probe: ProbeId,
        news: mpsc::UnboundedSender<DirectOutcome>,
    ) -> Self {
        Self {
            peer,
            probe,
            direct: false,
            news,
        }
    }

    /// The probe ended, and `direct` says whether it saw a direct path.
    pub(crate) fn end(mut self, direct: bool) {
        self.direct = direct;
    }
}

impl Drop for ProbeReport {
    fn drop(&mut self) {
        let _ = self.news.send(DirectOutcome {
            peer: self.peer,
            news: PathNews::ProbeEnded {
                probe: self.probe,
                direct: self.direct,
            },
        });
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use n0_future::task;
    use tokio::sync::mpsc;

    use super::{DirectOutcome, PathNews, ProbeReport};
    use crate::daemon::state::DirectState;
    use crate::testing;
    #[cfg(feature = "host")]
    use crate::transport::probe::grafts;
    use crate::util::clock::Instant;

    /// **The result of a probe counts for its own mark only.** A member that leaves drops the mark while the probe
    /// still runs. When it comes back, a new probe starts, and the result of the old one marked it `RelayOnly` while
    /// the new one ran.
    #[test]
    fn a_result_of_an_older_probe_does_not_end_the_mark_of_a_new_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(1);
        let now = Instant::now();
        let mut state = testing::fresh_state();
        let ended = |probe, direct| DirectOutcome {
            peer,
            news: PathNews::ProbeEnded { probe, direct },
        };
        let old = state.start_probe(peer);
        assert!(ended(old, false).applies(&state, now), "its own mark");

        state.direct.remove(&peer);
        assert!(!ended(old, true).applies(&state, now), "no mark is left");
        let new = state.start_probe(peer);

        for direct in [false, true] {
            assert!(
                !ended(old, direct).applies(&state, now),
                "direct {direct}: the result of the old probe"
            );
            assert!(
                ended(new, direct).applies(&state, now),
                "direct {direct}: the result of the new probe"
            );
        }
        state.direct.insert(peer, DirectState::Direct);
        assert!(
            !ended(new, false).applies(&state, now),
            "a link proved the peer while the probe ran"
        );
    }

    /// **The session of an answer counts until its round is stale.** A frame waits for the peer in both cases.
    #[test]
    fn a_session_of_an_answer_that_was_given_up_settles_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let peer = testing::endpoint_id(1);
        let now = Instant::now();
        let mut state = testing::fresh_state();
        state.want_lane_session(peer, now);
        let hub = testing::FakeHub::default();
        let round = state
            .webrtc_admission
            .try_admit(peer, &hub)
            .expect("a free slot");
        let answered = DirectOutcome {
            peer,
            news: PathNews::Answered(round.epoch()),
        };
        assert!(answered.applies(&state, now), "the session of the round");

        state
            .webrtc_admission
            .take_back_round(peer, round.epoch(), &hub);

        assert!(!answered.applies(&state, now), "the round was given up");
    }

    /// **A mark never outlives its probe.** The task of a probe that ends early sends the result too.
    #[test]
    fn a_probe_whose_task_ends_early_reports_no_direct_path() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let peer = testing::endpoint_id(1);
            let mut state = testing::fresh_state();
            let probe = state.start_probe(peer);
            let (sender, mut news) = mpsc::unbounded_channel();
            let report = ProbeReport::new(peer, probe, sender);
            let task = task::spawn(async move {
                let never: future::Pending<()> = future::pending();
                never.await;
                report.end(true);
            });

            task.abort();

            let outcome = news.recv().await.expect("the end of the task is told");
            let ended = PathNews::ProbeEnded {
                probe,
                direct: false,
            };
            assert_eq!(outcome.news, ended, "the probe ended with no direct path");
            assert!(
                outcome.applies(&state, Instant::now()),
                "the loop ends the mark of the probe with it"
            );
        });
    }

    /// **A probe that saw no direct path demotes the peer that waits for it, and no other.** Without that verdict the
    /// mark stays, and it hides the member from each pass that probes again.
    #[cfg(feature = "host")]
    #[test]
    fn a_late_unproven_verdict_only_demotes_a_pending_peer() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let node = testing::LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            let ids = [100, 101, 102, 103].map(testing::endpoint_id);
            let probes = ids.map(|peer| state.start_probe(peer));
            let [pending, probed_again, proven, gone] = ids;
            let newer = state.start_probe(probed_again);
            state.direct.insert(proven, DirectState::Direct);
            state.direct.remove(&gone);

            let ended = ids.into_iter().zip(probes);
            for (peer, probe) in ended {
                let news = PathNews::ProbeEnded {
                    probe,
                    direct: false,
                };
                let outcome = DirectOutcome { peer, news };
                grafts::on_outcome(outcome, &mut state, &context).await;
            }

            for (peer, verdict, why) in [
                (pending, Some(DirectState::RelayOnly), "its probe ended"),
                (
                    probed_again,
                    Some(DirectState::Pending(newer)),
                    "another probe runs",
                ),
                (proven, Some(DirectState::Direct), "a link proved it"),
                (gone, None, "it left"),
            ] {
                assert_eq!(state.direct.get(&peer).copied(), verdict, "{why}");
            }
            node.stop_gossip().await;
            node.endpoint.close().await;
        });
    }
}
