//! End a daemon whose runtime no longer runs its tasks.
//!
//! Every way out of the daemon is a task of its runtime: the signal tasks, the orphan watch and the
//! IPC. A task that never returns to the runtime, such as a receive loop that spins, stops them all:
//! the daemon answers nothing, uses a full CPU, and survives SIGTERM and the end of its owner. The
//! watch runs on a thread of its own, so it still runs then, and it ends the process.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use std::{io, process, thread};

use n0_future::time as n0future_time;
use tokio::sync::mpsc as tokio_mpsc;

/// How often the runtime beats, and how often the watch reads the beat.
const BEAT_EVERY: Duration = Duration::from_secs(1);

/// Wakeups of the watch in sequence with no beat, after which the runtime is held.
const HELD_AFTER_WAKEUPS: u32 = 30;

/// How long the watch waits for its error line before it ends the process without it.
const ERROR_LINE_WAIT: Duration = Duration::from_secs(1);

/// Start the beat on the runtime of the caller, and the watch on a thread of its own.
///
/// The run of the daemon owns the receiver of `quit_tx`. The watch ends when that receiver is
/// gone: a run that returned has no runtime to watch.
pub(super) fn spawn(quit_tx: tokio_mpsc::Sender<()>) {
    // the beat task writes the count and the watch thread reads it
    let beats = Arc::new(AtomicU64::new(0));
    tokio::spawn(beat(Arc::clone(&beats), BEAT_EVERY));
    let spawned: io::Result<thread::JoinHandle<()>> = thread::Builder::new()
        .name("runtime-watch".to_owned())
        .spawn(move || {
            let run_returned = || quit_tx.is_closed();
            if watch(&beats, BEAT_EVERY, HELD_AFTER_WAKEUPS, run_returned) == Runtime::Held {
                end_process();
            }
        });
    if let Err(error) = spawned {
        tracing::warn!(
            target: "habilis_network::lifecycle",
            %error,
            "no runtime watch: the thread did not start"
        );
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
                target: "habilis_network::lifecycle",
                wakeups = HELD_AFTER_WAKEUPS,
                "the runtime ran no task; the daemon ends"
            );
            let _ = written_tx.send(());
        });
    let _ = written_rx.recv_timeout(ERROR_LINE_WAIT);
    process::abort()
}

/// Beat for as long as a watch reads the count: the watch holds the other handle of `beats`.
// the count is shared with the watch thread
async fn beat(beats: Arc<AtomicU64>, every: Duration) {
    while Arc::strong_count(&beats) > 1 {
        n0future_time::sleep(every).await;
        beats.fetch_add(1, Ordering::Relaxed);
    }
}

/// What the watch found when it returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Runtime {
    /// The beat task lives, and the runtime did not run it.
    Held,
    /// The run returned, or the runtime ended and dropped the beat task with it.
    Ended,
}

/// Return [`Runtime::Held`] when the watch woke `held_after` times in sequence and saw no new
/// beat, or [`Runtime::Ended`] when `run_returned` says so or the beat task no longer exists.
///
/// The watch counts its own wakeups, not time. A process that was stopped (SIGSTOP, a debugger,
/// a machine that sleeps) wakes with an old beat, and that is one wakeup, not the length of the stop.
///
/// The beat task holds the other handle of `beats`. A runtime that is held keeps its tasks, and a
/// runtime that ended dropped them, so one handle left means that no beat can come. A runtime that
/// nothing drives after the run returned keeps the beat task and never polls it, so the beat alone
/// cannot tell that case from a held runtime: `run_returned` does.
fn watch(
    // the count is shared with the beat task
    beats: &Arc<AtomicU64>,
    every: Duration,
    held_after: u32,
    run_returned: impl Fn() -> bool,
) -> Runtime {
    let mut seen = beats.load(Ordering::Relaxed);
    let mut wakeups_without_beat = 0;
    while wakeups_without_beat < held_after {
        thread::sleep(every);
        if run_returned() || Arc::strong_count(beats) == 1 {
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

    use tokio::sync::mpsc as tokio_mpsc;
    use tokio::{runtime, time};

    use super::{Runtime, beat, watch};

    const EVERY: Duration = Duration::from_millis(20);
    const HELD_AFTER: u32 = 10;
    /// Long enough for the watch to return 5 times over.
    const WAIT: Duration = Duration::from_secs(1);

    fn current_thread_runtime() -> runtime::Runtime {
        runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime")
    }

    /// The run of the daemon goes on.
    const fn run_goes_on() -> bool {
        false
    }

    /// Run a current-thread runtime with the beat and the task of `work`, and give what the watch
    /// returned within [`WAIT`], if it returned. `work` gets the flag that ends a [`spin`].
    // `work` shares the flag with the test, which ends the task with it
    fn watch_returns<Work>(work: impl FnOnce(Arc<AtomicBool>) -> Work) -> Option<Runtime>
    where
        Work: Future<Output = ()> + Send + 'static,
    {
        // the flag is shared between the test and the task that holds the runtime
        let held = Arc::new(AtomicBool::new(true));
        let work = work(Arc::clone(&held));
        // the beat task of the runtime writes the count and the watch thread reads it
        let beats = Arc::new(AtomicU64::new(0));
        let (returned_tx, returned_rx) = mpsc::channel();
        let watched = Arc::clone(&beats);
        thread::spawn(move || {
            let _ = returned_tx.send(watch(&watched, EVERY, HELD_AFTER, run_goes_on));
        });
        // the flag is shared between the test and the runtime thread that it ends
        let released = Arc::new(AtomicBool::new(false));
        let release = Arc::clone(&released);
        let runtime_thread = thread::spawn(move || {
            let runtime = current_thread_runtime();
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
        held.store(false, Ordering::Relaxed);
        runtime_thread.join().expect("runtime thread");
        returned
    }

    /// A task that never returns to the runtime, as the receive loop of the defect did.
    // the flag is shared with the test that ends the task
    async fn spin(held: Arc<AtomicBool>) {
        while held.load(Ordering::Relaxed) {
            hint::spin_loop();
        }
    }

    #[test]
    fn a_runtime_that_a_task_holds_is_seen() {
        assert_eq!(
            watch_returns(spin),
            Some(Runtime::Held),
            "the watch saw the held runtime"
        );
    }

    #[test]
    fn a_runtime_with_no_work_is_not_held() {
        assert_eq!(
            watch_returns(|_| async {}),
            None,
            "an idle runtime still beats"
        );
    }

    #[test]
    fn a_runtime_that_ended_is_not_held() {
        // the beat task of the runtime holds the other handle until the runtime drops it
        let beats = Arc::new(AtomicU64::new(0));
        let runtime = current_thread_runtime();
        drop(runtime.spawn(beat(Arc::clone(&beats), EVERY)));
        drop(runtime);
        assert_eq!(
            watch(&beats, EVERY, HELD_AFTER, run_goes_on),
            Runtime::Ended,
            "no beat can come from a runtime that ended, and that is not a held runtime"
        );
    }

    #[test]
    fn a_runtime_that_no_longer_runs_is_not_held() {
        // the beat task of the runtime holds the other handle, and nothing polls that task
        let beats = Arc::new(AtomicU64::new(0));
        let runtime = current_thread_runtime();
        drop(runtime.spawn(beat(Arc::clone(&beats), EVERY)));
        let (quit_tx, quit_rx): (tokio_mpsc::Sender<()>, _) = tokio_mpsc::channel(1);
        runtime.block_on(async move { drop(quit_rx) });
        assert_eq!(
            watch(&beats, EVERY, HELD_AFTER, || quit_tx.is_closed()),
            Runtime::Ended,
            "the run returned, so a runtime that nothing drives is not a held runtime"
        );
        drop(runtime);
    }

    #[test]
    fn a_beat_ends_with_its_watch() {
        let runtime = current_thread_runtime();
        let ended: Result<_, time::error::Elapsed> = runtime.block_on(async {
            // the test holds the handle of a watch, and then drops it as a watch that returned
            let beats = Arc::new(AtomicU64::new(0));
            let beating = tokio::spawn(beat(Arc::clone(&beats), EVERY));
            time::sleep(EVERY * 3).await;
            assert!(
                !beating.is_finished(),
                "the beat goes on while a watch reads it"
            );
            drop(beats);
            time::timeout(WAIT, beating).await
        });
        assert!(ended.is_ok(), "the beat ended after its watch: {ended:?}");
    }

    #[test]
    fn a_beat_starts_the_count_again() {
        // the test writes the beats in place of a beat task, and the watch thread reads them
        let beats = Arc::new(AtomicU64::new(0));
        let watched = Arc::clone(&beats);
        let (returned_tx, returned_rx) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                let _ = returned_tx.send(watch(&watched, EVERY, HELD_AFTER, run_goes_on));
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
