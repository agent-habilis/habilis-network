//! The outcome of a direct probe of one peer.

use iroh::EndpointId;

use crate::daemon::state::{DirectState, EventLoopState, ProbeId};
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
    /// A session that this node offered attached.
    Offered,
    /// A session that the peer offered attached. The answerer grafts and flushes only when a frame is held for the
    /// peer, see [`DirectOutcome::applies`].
    Answered,
}

impl DirectOutcome {
    /// Whether the loop acts on this outcome at `now`. The result of a probe counts only while the mark of that probe
    /// is there: a peer that a link proved meanwhile, that left, or that an outage gave a new probe, keeps what it
    /// has. An answered session matters only when a frame is held for the peer, which waits for the attach to be
    /// flushed.
    pub(crate) fn applies(self, state: &EventLoopState, now: Instant) -> bool {
        match self.news {
            PathNews::ProbeEnded { probe, .. } => {
                state.direct.get(&self.peer) == Some(&DirectState::Pending(probe))
            }
            PathNews::Offered => true,
            PathNews::Answered => state.lane_session_wanted(self.peer, now),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DirectOutcome, PathNews};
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
