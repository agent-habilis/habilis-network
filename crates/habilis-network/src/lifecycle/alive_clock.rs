//! Deadline clock for a node's `Alive` keepalive broadcasts.
//!
//! Only an undirected broadcast of a live kind that this node signed quiets this clock. Every
//! mesh broadcast flows through [`MeshSender::broadcast`](crate::transport::MeshSender::broadcast),
//! which is the sole caller of [`AliveClock::note_broadcast`].

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use n0_future::time::Instant as TokioInstant;

use crate::protocol::AuthorKey;
use crate::protocol::messages::MessageId;
use crate::util::tuning::ALIVE_INTERVAL;

/// Bounded ring size of recent own undirected live broadcast ids checked for duplicates.
const RECENT_LIVE_IDS_LIMIT: usize = 256;

#[derive(Debug)]
struct ClockState {
    last: TokioInstant,
    recent_order: VecDeque<MessageId>,
    recent_ids: HashSet<MessageId>,
}

impl ClockState {
    fn now() -> Self {
        Self {
            last: TokioInstant::now(),
            recent_order: VecDeque::new(),
            recent_ids: HashSet::new(),
        }
    }
}

/// Tracks when this node last broadcast an own-signed undirected live frame, and computes the next
/// keepalive deadline (`last + ALIVE_INTERVAL`).
#[derive(Debug, Clone)]
pub(crate) struct AliveClock {
    own_key: Option<AuthorKey>,
    // Shared between EventLoopState (reads deadline) and MeshSender (stamps after own live broadcasts).
    state: Arc<Mutex<ClockState>>,
}

impl AliveClock {
    /// A clock bound to this node's own session key, starting at now.
    pub(crate) fn new(own_key: AuthorKey) -> Self {
        Self {
            own_key: Some(own_key),
            // Shared between EventLoopState (reads deadline) and MeshSender (stamps after own live broadcasts).
            state: Arc::new(Mutex::new(ClockState::now())),
        }
    }

    /// A clock bound to no key, for standalone senders in unit tests that do not drive a loop.
    pub(crate) fn detached() -> Self {
        Self {
            own_key: None,
            // Matches the owned variant so MeshSender stays uniformly cloneable.
            state: Arc::new(Mutex::new(ClockState::now())),
        }
    }

    /// Record a completed undirected live broadcast signed by `author` with message `id`. Ignored
    /// when `author` is not this node's own key. Each own undirected live broadcast must carry a
    /// fresh message id: a repeated id trips a debug assertion and does not advance the keepalive
    /// clock in release builds.
    pub(crate) fn note_broadcast(&self, author: AuthorKey, id: MessageId) {
        if self.own_key != Some(author) {
            return;
        }
        let is_duplicate = {
            let mut guard = self.state.lock().expect("alive clock lock");
            if guard.recent_ids.contains(&id) {
                true
            } else {
                if guard.recent_order.len() >= RECENT_LIVE_IDS_LIMIT
                    && let Some(evicted) = guard.recent_order.pop_front()
                {
                    guard.recent_ids.remove(&evicted);
                }
                guard.recent_ids.insert(id.clone());
                guard.recent_order.push_back(id);
                guard.last = TokioInstant::now();
                false
            }
        };
        debug_assert!(
            !is_duplicate,
            "an own undirected live broadcast must carry a fresh message id"
        );
    }

    /// When this node last broadcast an own-signed undirected live frame.
    pub(crate) fn last(&self) -> TokioInstant {
        self.state.lock().expect("alive clock lock").last
    }

    /// Whether an `Alive` keepalive is due at `now` (`now >= last + ALIVE_INTERVAL`).
    pub(crate) fn is_due(&self, now: TokioInstant) -> bool {
        now >= self.last() + ALIVE_INTERVAL
    }

    /// The next deadline for the alive interval arm after it fires at `now`. Returns
    /// `last + ALIVE_INTERVAL` when still in the future, or `now + ALIVE_INTERVAL` when the
    /// deadline already passed (for example after a failed broadcast), preventing a tight loop.
    pub(crate) fn next_deadline(&self, now: TokioInstant) -> TokioInstant {
        let target = self.last() + ALIVE_INTERVAL;
        if target > now {
            target
        } else {
            now + ALIVE_INTERVAL
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::time::Duration;

    use n0_future::time::Instant as TokioInstant;
    use tokio::time as tokio_time;

    use super::AliveClock;
    use crate::protocol::AuthorKey;
    use crate::protocol::messages::MessageId;
    use crate::util::tuning::ALIVE_INTERVAL;

    #[test]
    fn only_own_author_resets_the_alive_clock() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            tokio_time::pause();
            let own = AuthorKey::from([1u8; 32]);
            let foreign = AuthorKey::from([2u8; 32]);
            let clock = AliveClock::new(own);
            let started = clock.last();

            tokio_time::advance(Duration::from_secs(10)).await;
            let foreign_id = MessageId::random();
            clock.note_broadcast(foreign, foreign_id.clone());
            clock.note_broadcast(foreign, foreign_id);
            assert_eq!(
                clock.last(),
                started,
                "a foreign author must not move the alive clock"
            );

            clock.note_broadcast(own, MessageId::random());
            assert_eq!(
                clock.last(),
                started + Duration::from_secs(10),
                "own author must move the alive clock to now"
            );
            assert!(
                !clock.is_due(TokioInstant::now()),
                "not due immediately after own live broadcast"
            );

            tokio_time::advance(ALIVE_INTERVAL).await;
            assert!(
                clock.is_due(TokioInstant::now()),
                "due at exact ALIVE_INTERVAL after own live broadcast"
            );
        });
    }

    #[test]
    fn next_deadline_tracks_last_plus_interval_and_never_spins_past_due() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            tokio_time::pause();
            let own = AuthorKey::from([3u8; 32]);
            let clock = AliveClock::new(own);
            let started = TokioInstant::now();

            tokio_time::advance(Duration::from_secs(5)).await;
            clock.note_broadcast(own, MessageId::random());
            assert_eq!(
                clock.next_deadline(TokioInstant::now()),
                started + Duration::from_secs(5) + ALIVE_INTERVAL,
                "future deadline is last + ALIVE_INTERVAL"
            );

            // Simulate a failed broadcast at the deadline: last stayed old, so next_deadline must
            // advance past now rather than re-arming in the past.
            tokio_time::advance(ALIVE_INTERVAL).await;
            let now = TokioInstant::now();
            assert!(clock.is_due(now), "deadline reached");
            assert_eq!(
                clock.next_deadline(now),
                now + ALIVE_INTERVAL,
                "past-due clock advances one interval to avoid a tight spin"
            );
        });
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "fresh message id")]
    fn a_repeated_live_broadcast_id_panics_in_debug() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            tokio_time::pause();
            let own = AuthorKey::from([4u8; 32]);
            let clock = AliveClock::new(own);
            let first = MessageId::random();
            let second = MessageId::random();
            clock.note_broadcast(own, first.clone());
            clock.note_broadcast(own, second);
            clock.note_broadcast(own, first);
        });
    }
}
