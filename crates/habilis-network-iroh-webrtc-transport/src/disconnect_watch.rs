//! The watch of one browser session for a disconnect that does not recover.

use std::cell::Cell;

use crate::connection_phase::ConnectionPhase;
use crate::verdict::{DISCONNECT_GRACE_MS, Verdict, WatchStep, judge_state, watch_step};

/// [`DISCONNECT_GRACE_MS`] for the sleep, which takes the browser's `i32`
/// milliseconds. Written out rather than cast so the two cannot drift.
const DISCONNECT_GRACE_MS_I32: i32 = 10_000;
const _: () = assert!(
    DISCONNECT_GRACE_MS_I32 as f64 == DISCONNECT_GRACE_MS,
    "the i32 disconnect grace constant matches the f64 one"
);

/// What one session does at each change of its connection state.
#[derive(Debug, Clone, Default)]
pub(crate) struct DisconnectWatch {
    /// How many times the state changed. A recovery and a new disconnect are two changes, so the wait
    /// of the first disconnect ends, and the second one has a whole grace of its own.
    changes: Cell<u64>,
}

impl DisconnectWatch {
    /// The connection changed to `phase`. At [`Verdict::Wait`] the caller starts [`Self::run`].
    pub(crate) fn on_change(&self, phase: ConnectionPhase) -> Verdict {
        self.changes.set(self.changes.get().wrapping_add(1));
        judge_state(phase, None)
    }

    /// Wait for the grace of a disconnect that begins now. Returns the state that ends the session
    /// and how long the disconnect lasted, in milliseconds, or `None` when the connection
    /// changed again: a disconnect that came after a recovery has a wait of its own.
    ///
    /// The state is re-read after each grace until it is `Keep` or `Remove`: a timer that fires early
    /// leaves the session waiting, and nothing else would look at it again, since
    /// `connectionstatechange` fires on a change only. Such a timer sleeps what is left of the grace,
    /// not a whole one.
    pub(crate) async fn run<State: Copy, Sleep: Future<Output = ()>>(
        &self,
        read_state: impl Fn() -> State,
        phase_of: impl Fn(State) -> ConnectionPhase,
        now_ms: impl Fn() -> f64,
        sleep_ms: impl Fn(i32) -> Sleep,
    ) -> Option<(State, f64)> {
        let since = now_ms();
        let change = self.changes.get();
        let mut wait = DISCONNECT_GRACE_MS_I32;
        loop {
            sleep_ms(wait).await;
            if self.changes.get() != change {
                return None;
            }
            let state = read_state();
            let elapsed = now_ms() - since;
            match watch_step(phase_of(state), elapsed) {
                WatchStep::Keep => return None,
                WatchStep::Remove => return Some((state, elapsed)),
                WatchStep::SleepAgain(rest) => wait = rest,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::future;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    use super::{DISCONNECT_GRACE_MS, DisconnectWatch};
    use crate::connection_phase::ConnectionPhase;
    use crate::verdict::Verdict;

    type Eviction = (ConnectionPhase, f64);
    type Running<'bench> = Pin<Box<dyn Future<Output = Option<Eviction>> + 'bench>>;

    /// The connection, the clock and the timers of one session, moved by hand.
    struct Bench {
        watch: DisconnectWatch,
        phase: Cell<ConnectionPhase>,
        now: Cell<f64>,
        /// The time at which the first timer ends too early, once.
        early: Cell<Option<f64>>,
        sleeps: RefCell<Vec<i32>>,
    }

    impl Bench {
        fn new() -> Self {
            Self {
                watch: DisconnectWatch::default(),
                phase: Cell::new(ConnectionPhase::Healthy),
                now: Cell::new(0.0),
                early: Cell::new(None),
                sleeps: RefCell::new(Vec::new()),
            }
        }

        fn sleep(&self, wait: i32) -> impl Future<Output = ()> {
            self.sleeps.borrow_mut().push(wait);
            let whole = self.now.get() + f64::from(wait);
            let due = self.early.take().unwrap_or(whole);
            future::poll_fn(move |_| {
                if self.now.get() >= due {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        }

        /// The connection changes to `phase` at `at`, as the closure of the browser sees it.
        fn change<'bench>(
            &'bench self,
            phase: ConnectionPhase,
            at: f64,
            running: &mut Vec<Running<'bench>>,
        ) {
            self.now.set(at);
            self.phase.set(phase);
            if self.watch.on_change(phase) == Verdict::Wait {
                let read_state = || self.phase.get();
                let now_ms = || self.now.get();
                let sleep_ms = |wait| self.sleep(wait);
                let watch = self.watch.run(read_state, |state| state, now_ms, sleep_ms);
                running.push(Box::pin(watch));
            }
            let evicted = self.evictions_at(at, running);
            assert!(evicted.is_empty(), "a change evicts nothing: {evicted:?}");
        }

        /// Moves the clock to `at`, polls each watch that runs and gives what they evict.
        fn evictions_at(&self, at: f64, running: &mut Vec<Running<'_>>) -> Vec<Eviction> {
            self.now.set(at);
            let mut evictions = Vec::new();
            let mut context = Context::from_waker(Waker::noop());
            running.retain_mut(|watch| match watch.as_mut().poll(&mut context) {
                Poll::Ready(ended) => {
                    evictions.extend(ended);
                    false
                }
                Poll::Pending => true,
            });
            evictions
        }
    }

    /// **A second disconnect inside the grace of the first one gets a whole grace of its own.**
    #[test]
    fn a_second_disconnect_inside_the_grace_gets_a_whole_grace_of_its_own() {
        let _guard = ::habilis_network_test_tracing::init();
        let bench = Bench::new();
        let mut running = Vec::new();
        bench.change(ConnectionPhase::Disconnected, 0.0, &mut running);
        bench.change(ConnectionPhase::Healthy, 3_000.0, &mut running);
        bench.change(ConnectionPhase::Disconnected, 8_000.0, &mut running);

        let first = bench.evictions_at(DISCONNECT_GRACE_MS, &mut running);
        assert_eq!(
            first,
            [],
            "the session was healthy at 3000, so the disconnect of 8000 has had 2000 of its grace"
        );

        let last = bench.evictions_at(8_000.0 + DISCONNECT_GRACE_MS, &mut running);
        assert_eq!(
            last,
            [(ConnectionPhase::Disconnected, DISCONNECT_GRACE_MS)],
            "the second disconnect ends the session once, after its own grace"
        );
    }

    #[test]
    fn control_a_disconnect_that_stays_ends_the_session_at_the_grace() {
        let _guard = ::habilis_network_test_tracing::init();
        let bench = Bench::new();
        let mut running = Vec::new();
        bench.change(ConnectionPhase::Disconnected, 0.0, &mut running);

        assert_eq!(bench.evictions_at(9_999.0, &mut running), [], "too early");
        assert_eq!(
            bench.evictions_at(DISCONNECT_GRACE_MS, &mut running),
            [(ConnectionPhase::Disconnected, DISCONNECT_GRACE_MS)],
            "the grace is over"
        );
    }

    #[test]
    fn control_a_disconnect_that_recovers_keeps_the_session() {
        let _guard = ::habilis_network_test_tracing::init();
        let bench = Bench::new();
        let mut running = Vec::new();
        bench.change(ConnectionPhase::Disconnected, 0.0, &mut running);
        bench.change(ConnectionPhase::Healthy, 3_000.0, &mut running);

        let evicted = bench.evictions_at(2.0 * DISCONNECT_GRACE_MS, &mut running);

        assert_eq!(evicted, [], "a healthy session was evicted");
        assert!(running.is_empty(), "the watch of a healthy session goes on");
    }

    #[test]
    fn control_a_timer_that_ends_early_sleeps_the_rest_of_the_grace() {
        let _guard = ::habilis_network_test_tracing::init();
        let bench = Bench::new();
        bench.early.set(Some(4_000.0));
        let mut running = Vec::new();
        bench.change(ConnectionPhase::Disconnected, 0.0, &mut running);

        assert_eq!(bench.evictions_at(4_000.0, &mut running), [], "too early");
        assert_eq!(*bench.sleeps.borrow(), [10_000, 6_000], "the second sleep");
        assert_eq!(
            bench.evictions_at(DISCONNECT_GRACE_MS, &mut running),
            [(ConnectionPhase::Disconnected, DISCONNECT_GRACE_MS)],
            "the grace is over"
        );
    }
}
