use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use signal_hook::consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};
use signal_hook::flag;

use crate::util::process;

/// Gives the termination signals their default action back once every CLI run of the process is
/// over, while it is held by a run that owns its process.
///
/// The handlers of [`spawn_quit_signal_tasks`](super::spawn_quit_signal_tasks) stay for the rest
/// of the process, and a signal that no run hears any more would be caught and dropped: a run that
/// ended before its loop (a failed start, a refused claim) would leave a process that SIGTERM no
/// longer ends. The default action is taken inside the signal handler, so it needs no runtime: the
/// one of the run can be gone. The first run of the process registers it, on. It goes off only in
/// [`hold_off`], once the quit handlers of a run are in, so a signal before them takes the default
/// action and a signal after them reaches them: none is lost. A signal that the process started
/// with as ignored is left out: it has no default action to get back.
pub(in crate::daemon) struct DefaultAfterRun {
    armed: bool,
}

/// How many CLI runs of this process are not over, and whether the signals take their default
/// action: the condition that the signal handler reads.
struct RunsOver {
    live: Mutex<usize>,
    // Shared with the signal handlers that signal-hook registers: each one reads it.
    over: Arc<AtomicBool>,
}

static RUNS_OVER: OnceLock<RunsOver> = OnceLock::new();

impl DefaultAfterRun {
    /// Count a run in, when it owns its process (`owns_process`): only a CLI run does. Another run
    /// holds nothing. The default action stays on until the run's handlers are in ([`hold_off`]).
    pub(in crate::daemon) fn arm(owns_process: bool) -> Self {
        if !owns_process {
            return Self { armed: false };
        }
        let runs = RUNS_OVER.get_or_init(|| {
            // Shared with the signal handlers below, which read it.
            let over = Arc::new(AtomicBool::new(true));
            for signal in [SIGINT, SIGTERM, SIGHUP, SIGQUIT] {
                // A signal that the process ignores at start stays ignored, so `nohup` keeps its
                // meaning: a handler with the default action would end that process.
                if process::ignores_signal(signal) {
                    continue;
                }
                // Fails only for a signal that the library does not know, not for these 4.
                if let Err(error) = flag::register_conditional_default(signal, Arc::clone(&over)) {
                    tracing::warn!(
                        target: "habilis_network::lifecycle",
                        signal,
                        %error,
                        "the default action of a signal cannot come back after the run"
                    );
                }
            }
            RunsOver {
                live: Mutex::new(0),
                over,
            }
        });
        let mut live = runs
            .live
            .lock()
            .expect("a run that counts itself in or out does not panic with the lock held");
        *live = live.saturating_add(1);
        Self { armed: true }
    }
}

/// Turn the default action off, once the quit handlers of a run that is counted in are in: from
/// now on they hear each signal. Nothing when no run is counted in.
pub(in crate::daemon) fn hold_off() {
    if let Some(runs) = RUNS_OVER.get() {
        let live = runs
            .live
            .lock()
            .expect("a run that counts itself in or out does not panic with the lock held");
        if *live > 0 {
            runs.over.store(false, Ordering::SeqCst);
        }
    }
}

impl Drop for DefaultAfterRun {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(runs) = RUNS_OVER.get() {
            let mut live = runs
                .live
                .lock()
                .expect("a run that counts itself in or out does not panic with the lock held");
            *live = live.saturating_sub(1);
            if *live == 0 {
                runs.over.store(true, Ordering::SeqCst);
            }
        }
    }
}
