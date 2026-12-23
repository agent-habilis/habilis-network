//! End a daemon whose runtime no longer runs its tasks.
//!
//! Every way out of the daemon is a task of its runtime: the signal tasks, the orphan watch and the
//! IPC. A task that never returns to the runtime, such as a receive loop that spins, stops them all:
//! the daemon answers nothing, uses a full CPU, and survives SIGTERM and the end of its owner. The
//! watch runs on a thread of its own, so it still runs then, and it ends the process.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use std::{process, thread};

use n0_future::time as n0future_time;

/// How often the runtime beats, and how often the watch reads the beat.
const BEAT_EVERY: Duration = Duration::from_secs(1);

/// Wakeups of the watch in sequence with no beat, after which the runtime is held.
const HELD_AFTER_WAKEUPS: u32 = 30;

/// How long the watch waits for its error line before it ends the process without it.
const ERROR_LINE_WAIT: Duration = Duration::from_secs(1);

/// Start the beat on the runtime of the caller, and the watch on a thread of its own.
pub(super) fn spawn() {
    // the beat task writes the count and the watch thread reads it
    let beats = Arc::new(AtomicU64::new(0));
    tokio::spawn(beat(Arc::clone(&beats), BEAT_EVERY));
    let spawned = thread::Builder::new()
        .name("runtime-watch".to_owned())
        .spawn(move || {
            if watch(&beats, BEAT_EVERY, HELD_AFTER_WAKEUPS) == Runtime::Held {
                end_process();
            }
        });
    if let Err(error) = spawned {
        tracing::warn!(%error, "no runtime watch: the thread did not start");
    }
}

/// Write one error line, then abort.
///
/// An abort, not an exit: an exit runs the exit handlers, and one of them can wait for a lock that
/// the held thread owns. The abort also leaves a crash report with the stack of the held thread.
/// The line is written on a thread of its own for the same reason: the held thread can own the
/// lock of the log writer.
fn end_process() -> ! {
    let (written_tx, written_rx) = mpsc::channel();
    let _writer = thread::Builder::new()
        .name("runtime-watch-log".to_owned())
        .spawn(move || {
            tracing::error!(
                wakeups = HELD_AFTER_WAKEUPS,
                "the runtime ran no task; the daemon ends"
            );
            let _ = written_tx.send(());
        });
    let _ = written_rx.recv_timeout(ERROR_LINE_WAIT);
    process::abort()
}

// the count is shared with the watch thread
async fn beat(beats: Arc<AtomicU64>, every: Duration) {
    loop {
        n0future_time::sleep(every).await;
        beats.fetch_add(1, Ordering::Relaxed);
    }
}

/// What the watch found when it returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Runtime {
    /// The beat task lives, and the runtime did not run it.
    Held,
    /// The runtime ended, and dropped the beat task with it.
    Ended,
}

/// Return [`Runtime::Held`] when the watch woke `held_after` times in sequence and saw no new
/// beat, or [`Runtime::Ended`] when the beat task no longer exists.
///
/// The watch counts its own wakeups, not time. A process that was stopped (SIGSTOP, a debugger,
/// a machine that sleeps) wakes with an old beat, and that is one wakeup, not the length of the stop.
///
/// The beat task holds the other handle of `beats`. A runtime that is held keeps its tasks, and a
/// runtime that ended dropped them, so one handle left means that no beat can come.
fn watch(beats: &Arc<AtomicU64>, every: Duration, held_after: u32) -> Runtime {
    let mut seen = beats.load(Ordering::Relaxed);
    let mut wakeups_without_beat = 0;
    while wakeups_without_beat < held_after {
        thread::sleep(every);
        if Arc::strong_count(beats) == 1 {
            return Runtime::Ended;
        }
        let now = beats.load(Ordering::Relaxed);
        if now == seen {
            wakeups_without_beat += 1;
        } else {
            wakeups_without_beat = 0;
            seen = now;
        }
    }
    Runtime::Held
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, mpsc};
    use std::time::Duration;
    use std::{hint, thread};

    use tokio::{runtime, time};

    use super::{Runtime, beat, watch};

    const EVERY: Duration = Duration::from_millis(20);
    const HELD_AFTER: u32 = 10;
    /// Long enough for the watch to return 5 times over.
    const WAIT: Duration = Duration::from_secs(1);

    /// Run a current-thread runtime with the beat and `work`, and give what the watch returned
    /// within [`WAIT`], if it returned.
    fn watch_returns(work: impl Future<Output = ()> + Send + 'static) -> Option<Runtime> {
        // the beat task of the runtime writes the count and the watch thread reads it
        let beats = Arc::new(AtomicU64::new(0));
        let (returned_tx, returned_rx) = mpsc::channel();
        let watched = Arc::clone(&beats);
        thread::spawn(move || {
            let _ = returned_tx.send(watch(&watched, EVERY, HELD_AFTER));
        });
        // the flag is shared between the test and the runtime thread that it ends
        let released = Arc::new(AtomicBool::new(false));
        let release = Arc::clone(&released);
        let runtime_thread = thread::spawn(move || {
            let runtime = runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("runtime");
            runtime.block_on(async move {
                tokio::spawn(beat(beats, EVERY));
                tokio::spawn(work);
                while !release.load(Ordering::Relaxed) {
                    time::sleep(EVERY).await;
                }
            });
        });
        let returned = returned_rx.recv_timeout(WAIT).ok();
        released.store(true, Ordering::Relaxed);
        HELD.store(false, Ordering::Relaxed);
        runtime_thread.join().expect("runtime thread");
        returned
    }

    /// Whether the task of [`spin`] goes on.
    static HELD: AtomicBool = AtomicBool::new(false);

    /// A task that never returns to the runtime, as the receive loop of the defect did.
    #[expect(
        clippy::unused_async,
        reason = "the defect is a task that holds the runtime"
    )]
    async fn spin() {
        HELD.store(true, Ordering::Relaxed);
        while HELD.load(Ordering::Relaxed) {
            hint::spin_loop();
        }
    }

    #[test]
    fn a_runtime_that_a_task_holds_is_seen() {
        assert_eq!(
            watch_returns(spin()),
            Some(Runtime::Held),
            "the watch saw the held runtime"
        );
    }

    #[test]
    fn a_runtime_with_no_work_is_not_held() {
        assert_eq!(watch_returns(async {}), None, "an idle runtime still beats");
    }

    #[test]
    fn a_runtime_that_ended_is_not_held() {
        // the beat task of the runtime holds the other handle until the runtime drops it
        let beats = Arc::new(AtomicU64::new(0));
        let runtime = runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime");
        drop(runtime.spawn(beat(Arc::clone(&beats), EVERY)));
        drop(runtime);
        assert_eq!(
            watch(&beats, EVERY, HELD_AFTER),
            Runtime::Ended,
            "no beat can come from a runtime that ended, and that is not a held runtime"
        );
    }

    #[test]
    fn a_beat_starts_the_count_again() {
        // the test writes the beats in place of a beat task, and the watch thread reads them
        let beats = Arc::new(AtomicU64::new(0));
        let watched = Arc::clone(&beats);
        let (returned_tx, returned_rx) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                let _ = returned_tx.send(watch(&watched, EVERY, HELD_AFTER));
            });
            // No beat for 4 wakeups, then one beat: the count starts again, as after a stop of the
            // whole process, where the beat and the watch stop together.
            for _ in 0..8 {
                thread::sleep(EVERY * 4);
                beats.fetch_add(1, Ordering::Relaxed);
                assert!(returned_rx.try_recv().is_err(), "a beat came in time");
            }
            assert_eq!(
                returned_rx.recv_timeout(WAIT).ok(),
                Some(Runtime::Held),
                "the beats ended, so the watch returns"
            );
        });
    }
}
