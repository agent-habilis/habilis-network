//! Leaving the mesh: the graceful shutdown path and the signals that trigger it.
//!
//! Split out of `event_loop` because none of it is the loop — it is what runs
//! once, on the way out, and it was the largest block of the file that never
//! touched a tick.

use std::mem;
#[cfg(feature = "host")]
use std::path::PathBuf;
#[cfg(all(unix, feature = "host"))]
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Mutex, mpsc as std_mpsc};
#[cfg(feature = "host")]
use std::thread;
#[cfg(feature = "host")]
use std::{fs, io, sync::OnceLock};
#[cfg(all(feature = "host", not(unix)))]
use tokio::signal;

#[cfg(all(unix, feature = "host"))]
mod default_after_run;
mod owned_endpoints;
mod owned_files;
#[cfg(feature = "host")]
mod owner;
#[cfg(feature = "host")]
mod owner_pid_error;
mod quit_params;
#[cfg(all(unix, feature = "host"))]
mod runtime_watch;

#[cfg(feature = "host")]
use std::time::Duration;

use tokio::sync::mpsc;

use crate::{gossip, lifecycle};

use super::app::NodeDriver;
use super::handler_ctx::HandlerCtx;
use super::state::EventLoopState;
use crate::gossip::event::NodeEvent;
use crate::gossip::{MergeCtx, send_tombstones};
use crate::protocol::Message;
use crate::util::tuning;

#[cfg(all(unix, feature = "host"))]
use crate::util::end_signals::EndSignals;
#[cfg(feature = "host")]
use crate::util::process;
#[cfg(feature = "host")]
use crate::util::process_start::ProcessStart;
use n0_future::time as n0future_time;
#[cfg(feature = "host")]
use std::process as std_process;

#[cfg(all(unix, feature = "host"))]
pub(super) use default_after_run::{DefaultAfterRun, hold_off};
pub(super) use owned_endpoints::OwnedEndpoints;
pub(super) use owned_files::OwnedFiles;
#[cfg(feature = "host")]
pub(super) use owned_files::remove_set_aside;
#[cfg(feature = "host")]
pub(crate) use owner::Owner;
#[cfg(feature = "host")]
pub use owner_pid_error::OwnerPidError;
pub(super) use quit_params::QuitParams;
/// Graceful shutdown: remove the statusline state file first, then
/// announce `Left`, send the tombstones, and give the broadcast a moment to reach peers.
/// Shared by both the external-quit and ctrl-c/SIGTERM/SIGHUP paths so
/// they can't drift apart.
///
/// The state-file removal is the time-critical step: an external reader
/// (the shell statusline) shows the mesh pill while the file is fresh,
/// so a leaver must clear it *immediately*. It runs before the
/// best-effort `Left` broadcast and its 500 ms propagation sleep so a
/// kill landing during that window can't strand the file with a still-fresh
/// `last_updated`, leaving a ghost pill on the statusline.
pub(super) async fn shutdown<Driver: NodeDriver>(
    state: &mut EventLoopState,
    app: &mut Driver,
    context: &HandlerCtx<'_>,
    quit: &QuitParams<'_>,
) {
    // First, so that a start of the same member that comes during this shutdown waits for it.
    #[cfg(feature = "host")]
    state.keep_fresh.say_ends();
    // Release app-owned resources (fail parked app waiters, close the
    // blob-serving endpoint whose store spool is dropped with it).
    app.on_shutdown(state, context).await;
    #[cfg(feature = "host")]
    if let Some(sf) = state.state_file.as_ref() {
        sf.remove();
    }
    context
        .sink
        .emit(NodeEvent::Info(format!("left {}", quit.leave_label)));
    say_goodbye(state, context).await;
    // After the broadcast, so peers get the `Left` even when logging fails.
    lifecycle::log_leaving(quit.name.as_str());
    n0future_time::sleep(tuning::LEFT_PROPAGATION).await;
}
/// Take the entries of this run back from the shared documents and say `Left`, both signed by the session key of
/// this run. The caller gives the broadcast [`tuning::LEFT_PROPAGATION`] before it closes the network.
pub(super) async fn say_goodbye(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    let merge_ctx: MergeCtx<'_> = context.into();
    // The `Left` is the first frame handed to gossip. A page that unloads sends within one
    // macrotask, so a frame behind the first one can miss it, and the `Left` is the frame that ends
    // the presence of the key. It rides gossip only — deliberately NOT mirrored over unicast
    // (unlike the meta retraction in `on_shutdown`): presence drives the
    // survivors' rendezvous fast-reclaim, and a `Left` that lands while a
    // survivor's gossip still holds the dying beacon's link re-stands the
    // beacon into a stale connection and stalls (iroh-gossip#10; see the
    // post-departure-join test's SIGKILL choreography).
    gossip::broadcast_msg(
        context.sender,
        &Message::new_left(context.mesh, context.author).sign(&state.identity),
    )
    .await;
    send_tombstones(state, &merge_ctx).await;
}

/// Announce departure, and say whether the loop must hard-exit the process once it has ended.
///
/// `exit_on_quit` is the CLI hard-exit: the CLI process exits on quit rather than tearing down
/// its background tasks (advertiser, localhost HTTP server, iroh) and unwinding. In-process
/// quits pass `false` and unwind cleanly instead. The exit is the loop's to make, after
/// `release_rendezvous` has shed the beacon and closed the endpoints that the loop owns: an exit
/// from here skips both, and the peers of the beacon wait for its idle timeout. Under the
/// `dhat-heap` profiling build we *never* hard-exit regardless: it skips destructors, so the
/// heap profiler would never flush `dhat-heap.json`; `main` unwinds and the profiler drops.
pub(super) async fn announce_departure<Driver: NodeDriver>(
    state: &mut EventLoopState,
    app: &mut Driver,
    context: &HandlerCtx<'_>,
    quit: QuitParams<'_>,
) -> bool {
    // Empty out any parked long-poll waiters first, so a held call returns a
    // clean timeout (empty) rather than a dropped-channel error. Other app-owned
    // waiters (app RPC calls) are failed in `on_shutdown` (inside `shutdown`).
    app.close_poll_waiters();
    shutdown(state, app, context, &quit).await;
    quit.exit_on_quit && !cfg!(feature = "dhat-heap")
}
/// The state file of the CLI daemon of this process, for the exit that skips the leave.
#[cfg(feature = "host")]
pub(super) static STATE_FILE_OF_PROCESS: OnceLock<PathBuf> = OnceLock::new();

/// Ends the process with no leave. The state file goes first, so that the statusline does not show
/// a daemon that is gone.
#[cfg(feature = "host")]
fn exit_now(code: i32) -> ! {
    if let Some(path) = STATE_FILE_OF_PROCESS.get() {
        // A file that is already gone is what this wants, and there is no time for another try.
        let _ = fs::remove_file(path);
    }
    std_process::exit(code)
}

/// A CLI daemon ends at most this long after its `Left`, whatever its closes do.
#[cfg(feature = "host")]
const EXIT_AFTER_LEFT: Duration = Duration::from_secs(5);

/// What the end of the daemon waits for now, for the line of [`limit_exit`].
static ENDING: Mutex<&str> = Mutex::new("the loop of the daemon");

pub(super) fn ending(part: &'static str) {
    *ENDING.lock().expect("the lock of the ending part") = part;
}

/// Starts the limit on the end of the CLI daemon. Call it when the `Left` is out and its propagation
/// wait is over. A thread, so that a close that blocks a runtime thread cannot stop the limit.
/// The files of the run stay: this exit has no proof that the daemon holds the lock of its nickname, and a twin
/// binds the same socket path. The next start removes a stale socket file and takes the chunk folder again.
#[cfg(feature = "host")]
pub(super) fn limit_exit() {
    let rest = EXIT_AFTER_LEFT.saturating_sub(tuning::LEFT_PROPAGATION);
    let limit = thread::Builder::new().name("habilis-exit-limit".to_owned());
    let spawned = limit.spawn(move || {
        thread::sleep(rest);
        let waiting_for = *ENDING.lock().expect("the lock of the ending part");
        tracing::warn!(
            target: "habilis_network::lifecycle",
            waiting_for,
            "the daemon did not end within 5 s of its Left; it ends now"
        );
        exit_now(0)
    });
    if let Err(error) = spawned {
        tracing::warn!(target: "habilis_network::lifecycle", %error, "the end of the daemon has no limit");
    }
}

/// Spawn ctrl-c (all platforms) plus SIGTERM/SIGHUP/SIGQUIT (unix)
/// listener tasks feeding a single internal quit channel.
/// `tokio::signal::ctrl_c()` inside a `select!` branch doesn't reliably
/// interrupt a blocking stdin read, so we offload signal listening to
/// dedicated tasks.
///
/// Every catchable termination signal routes through the graceful
/// `shutdown()` path so the statusline state file is removed. SIGHUP in
/// particular is what a closing parent (e.g. the Monitor that hosts the
/// daemon for a `/gossip-*` session) tends to send; without catching it
/// the default action terminated the daemon without cleanup, stranding a
/// ghost pill on the statusline. Only SIGKILL stays uncatchable.
///
/// A signal that the process ignores at start stays ignored, so `nohup` keeps its meaning.
///
/// In the CLI daemon a second signal other than SIGHUP ends the process at once, with 128 plus its number: the leave can wait on a peer or an app, and the user asked twice.
///
/// On unix every handler is registered before this returns, not when its task first runs: a
/// signal that comes before the registration takes the default action, which ends the process
/// and leaves the state file.
///
/// A handler stays for the rest of the process: tokio never restores the default action. The
/// [`DefaultAfterRun`] of the run gives the signals their default action back once it is over.
///
/// # Errors
/// A unix handler cannot be registered.
#[cfg(feature = "host")]
pub(super) fn spawn_quit_signal_tasks(
    exit_on_quit: bool,
    owner: Option<Owner>,
    exit_when_owner_lost: bool,
) -> io::Result<(mpsc::Receiver<()>, RunGuard)> {
    let (quit_tx, quit_rx): (mpsc::Sender<()>, mpsc::Receiver<()>) = mpsc::channel(1);
    #[cfg(not(unix))]
    {
        let ctrl_c_tx = quit_tx.clone();
        tokio::spawn(async move {
            let mut asked = false;
            while signal::ctrl_c().await.is_ok() {
                if asked && exit_on_quit {
                    exit_now(130);
                }
                asked = true;
                // Full when the loop already has a quit to take.
                let _ = ctrl_c_tx.try_send(());
            }
        });
    }
    #[cfg(unix)]
    {
        let mut signals = EndSignals::listen()?;
        let signal_tx = quit_tx.clone();
        tokio::spawn(async move {
            signals.recv().await;
            // Full when the loop already has a quit to take.
            let _ = signal_tx.try_send(());
            loop {
                let second = signals.recv().await;
                if exit_on_quit {
                    exit_now(second.exit_code());
                }
            }
        });
    }
    // Only the CLI daemon owns a process to exit; the in-process driver runs
    // in-process with no parent of its own to lose, so it must never self-quit
    // on a host reparent.
    #[cfg(unix)]
    let run_guard = if exit_on_quit {
        runtime_watch::spawn(quit_tx.clone());
        let run_guard = spawn_orphan_watch(quit_tx, owner, exit_when_owner_lost)?;
        // After every handler is in, so that a signal before them took the default action.
        hold_off();
        run_guard
    } else {
        None
    };
    #[cfg(not(unix))]
    let run_guard = {
        let _ = (owner, exit_when_owner_lost);
        None
    };
    Ok((quit_rx, run_guard))
}
/// Whether `pid` can own a daemon, with the checks and messages of
/// `EventLoopConfig::owner_pid`. For a launcher that must refuse a bad
/// pid in the foreground, before it re-spawns the daemon detached.
///
/// # Errors
/// `pid` is 0 or 1, the calling process's own pid, or no live process has it
/// (a zombie counts as dead). The message is one line.
///
/// # Examples
///
/// The pids 0 and 1 are never a valid owner.
///
/// ```
/// use habilis_network::runtime::validate_owner_pid;
///
/// assert!(validate_owner_pid(0).is_err());
/// assert!(validate_owner_pid(1).is_err());
/// ```
#[cfg(feature = "host")]
pub fn validate_owner_pid(pid: u32) -> Result<(), OwnerPidError> {
    owner_start(pid).map(drop)
}

/// The start time of a valid owner, the one home of the owner checks.
#[cfg(feature = "host")]
fn owner_start(pid: u32) -> Result<u64, OwnerPidError> {
    if pid <= 1 {
        return Err(OwnerPidError::Reserved(pid));
    }
    if pid == std_process::id() {
        return Err(OwnerPidError::OwnSelf(pid));
    }
    match process::start_of(pid) {
        ProcessStart::Live(start) => Ok(start),
        ProcessStart::Gone => Err(OwnerPidError::NotRunning(pid)),
        ProcessStart::Unknown(error) => Err(OwnerPidError::Unreadable(pid, error.kind())),
    }
}
/// Detect orphaning by the spawning agent and route it through the same quit
/// channel as a signal. A hard-killed parent (`kill -9`, a reinstall, an IDE
/// restart) can't run any cleanup, so the spawned daemon is reparented instead
/// of terminated and would otherwise linger in the mesh forever. The daemon
/// watches its *own* parent — the only mechanism that survives SIGKILL and is
/// identical on macOS and Linux (`PR_SET_PDEATHSIG` and kqueue `NOTE_EXIT` are
/// each platform-specific). When the parent vanishes we feed `quit_tx`, reusing
/// the SIGTERM path that broadcasts `left` and exits cleanly.
// `unix` alone is not enough: `rustix` arrives with the `host` feature.
#[cfg(all(unix, feature = "host"))]
fn spawn_orphan_watch(
    quit_tx: mpsc::Sender<()>,
    owner: Option<Owner>,
    exit_when_owner_lost: bool,
) -> io::Result<RunGuard> {
    let interval = tuning::ppid_watch_interval();
    if let Some(owner) = owner {
        let (run_guard, run_ended) = std_mpsc::channel();
        let grace = exit_when_owner_lost.then(tuning::owner_exit_grace);
        thread::Builder::new()
            .name("habilis-owner-watch".to_owned())
            .spawn(move || watch_owner(owner, interval, grace, &quit_tx, &run_ended))?;
        return Ok(Some(run_guard));
    }
    let original_ppid = parent_pid();
    if !orphan_watch_warranted(original_ppid) {
        return Ok(None);
    }
    tokio::spawn(async move {
        loop {
            n0future_time::sleep(interval).await;
            super::state::note_ppid_wake();
            let current_ppid = parent_pid();
            if parent_lost(original_ppid, current_ppid) {
                let _ = quit_tx.send(()).await;
                return;
            }
        }
    });
    Ok(None)
}
/// The orphan watch of a daemon with an [`Owner`]: its parent is init, so the
/// owner's exit is the one event that ends it. A thread, so that a runtime that is stuck cannot
/// stop it.
///
/// It asks for the normal quit. With a `grace`, it ends the process when the run still goes on
/// that long after the owner was lost. It returns as soon as the run ends.
#[cfg(all(unix, feature = "host"))]
fn watch_owner(
    owner: Owner,
    interval: Duration,
    grace: Option<Duration>,
    quit_tx: &mpsc::Sender<()>,
    run_ended: &std_mpsc::Receiver<()>,
) {
    let ended_within =
        |wait| !matches!(run_ended.recv_timeout(wait), Err(RecvTimeoutError::Timeout));
    loop {
        if ended_within(interval) {
            return;
        }
        super::state::note_ppid_wake();
        if owner.lost() {
            break;
        }
    }
    // Full when the loop already has a quit to take.
    let _ = quit_tx.try_send(());
    let Some(grace) = grace else { return };
    if ended_within(grace) {
        return;
    }
    tracing::warn!(
        target: "habilis_network::lifecycle",
        "the owner is gone and the daemon did not end; it ends now"
    );
    exit_now(0)
}
/// The parent pid, or 0 when the kernel reports none.
#[cfg(all(unix, feature = "host"))]
fn parent_pid() -> i32 {
    use rustix::process::getppid;

    getppid().map_or(0, |pid| pid.as_raw_nonzero().get())
}

/// Whether the orphan watch is worth running. Skip it when the daemon already
/// has no agent to lose — a parent pid of 1 means it was launched detached
/// straight from init/launchd, so it must never self-terminate.
#[cfg(all(unix, feature = "host"))]
pub(super) fn orphan_watch_warranted(original_ppid: i32) -> bool {
    original_ppid > 1
}
/// The orphaning test: the parent pid changed from the one captured at startup.
/// Comparing against the *original* (not against `1`) is what makes this correct
/// on both platforms — macOS reparents an orphan to launchd (1), but under
/// systemd Linux reparents to a subreaper at some other pid. Pid reuse can't
/// fool it: the reaper's pid won't coincidentally equal the original parent's.
#[cfg(all(unix, feature = "host"))]
pub(super) fn parent_lost(original_ppid: i32, current_ppid: i32) -> bool {
    original_ppid != current_ppid
}
/// What a run holds as long as it goes on. Its drop ends the watch of the owner.
pub(super) type RunGuard = Option<std_mpsc::Sender<()>>;

/// A quit channel whose sender is deliberately leaked, so the receiver parks
/// forever. The loop's quit arm then only ever fires from `external_quit_rx`.
pub(super) fn never_quit() -> mpsc::Receiver<()> {
    let (quit_tx, quit_rx): (mpsc::Sender<()>, mpsc::Receiver<()>) = mpsc::channel(1);
    mem::forget(quit_tx);
    quit_rx
}

#[cfg(all(unix, feature = "host"))]
#[cfg(test)]
mod tests {
    use std::process::{Child, Command, ExitStatus, Output};
    use std::sync::mpsc as std_mpsc;
    use std::time::Duration;

    use signal_hook::consts;
    use tokio::sync::mpsc;

    use super::{Owner, orphan_watch_warranted, parent_lost, validate_owner_pid, watch_owner};

    use crate::{membership, protocol, util};
    use std::time::{Instant, Instant as std_Instant};
    use std::{env, process, thread};
    use tokio::time;
    const TICK: Duration = Duration::from_millis(10);

    fn spawn_owner() -> Child {
        Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep")
    }

    /// Run the owner watch; `true` when it quit within `within`.
    async fn watch_quits(owner: Owner, within: Duration) -> bool {
        let (quit_tx, mut quit_rx) = mpsc::channel(1);
        let (run_guard, run_ended) = std_mpsc::channel();
        let watch = thread::spawn(move || watch_owner(owner, TICK, None, &quit_tx, &run_ended));
        let quit = matches!(time::timeout(within, quit_rx.recv()).await, Ok(Some(())));
        drop(run_guard);
        watch.join().expect("the watch ends with its run");
        quit
    }

    /// A normal leave drops the guard of the run. A watch that stayed would end a long-lived host
    /// process when the owner goes later.
    #[test]
    fn owner_watch_ends_with_the_run_while_the_owner_lives() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut child = spawn_owner();
            let owner = Owner::try_new(child.id()).expect("live owner accepted");
            let (quit_tx, _quit_rx) = mpsc::channel(1);
            let (run_guard, run_ended) = std_mpsc::channel();
            let grace = Some(Duration::from_hours(1));
            let watch =
                thread::spawn(move || watch_owner(owner, TICK, grace, &quit_tx, &run_ended));
            drop(run_guard);
            let deadline = Instant::now() + Duration::from_secs(5);
            while !watch.is_finished() {
                assert!(Instant::now() < deadline, "the watch outlives its run");
                time::sleep(TICK).await;
            }
            child
                .kill()
                .expect("the spawned owner process can be killed");
            child
                .wait()
                .expect("the killed owner process can be reaped");
        });
    }

    #[test]
    fn owner_watch_stays_while_the_owner_lives() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut child = spawn_owner();
            let owner = Owner::try_new(child.id()).expect("live owner accepted");
            assert!(
                !watch_quits(owner, Duration::from_millis(300)).await,
                "an owner watch stays while the owner lives"
            );
            child
                .kill()
                .expect("the spawned owner process can be killed");
            child
                .wait()
                .expect("the killed owner process can be reaped");
        });
    }

    #[test]
    fn owner_watch_quits_when_the_owner_exits() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut child = spawn_owner();
            let owner = Owner::try_new(child.id()).expect("live owner accepted");
            child
                .kill()
                .expect("the spawned owner process can be killed");
            child
                .wait()
                .expect("the killed owner process can be reaped");
            assert!(
                watch_quits(owner, Duration::from_secs(2)).await,
                "an owner watch quits when the owner exits"
            );
        });
    }

    #[test]
    fn owner_watch_quits_when_the_owner_is_an_unreaped_zombie() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut child = spawn_owner();
            let owner = Owner::try_new(child.id()).expect("live owner accepted");
            child
                .kill()
                .expect("the spawned owner process can be killed");
            assert!(
                watch_quits(owner, Duration::from_secs(2)).await,
                "an owner watch quits for an unreaped zombie owner"
            );
            child
                .wait()
                .expect("the killed owner process can be reaped");
        });
    }

    /// Simulates reuse with `start + 1`: that a real reissue changes the start
    /// time is a property of the OS, not something this test can show.
    #[test]
    fn owner_watch_quits_when_the_pid_is_reissued() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut child = spawn_owner();
            let owner = Owner::try_new(child.id()).expect("live owner accepted");
            let reissued = Owner {
                start: owner.start + 1,
                ..owner
            };
            assert!(
                watch_quits(reissued, Duration::from_secs(2)).await,
                "an owner watch quits when the pid is reissued"
            );
            child
                .kill()
                .expect("the spawned owner process can be killed");
            child
                .wait()
                .expect("the killed owner process can be reaped");
        });
    }

    #[test]
    fn validate_owner_pid_accepts_only_a_live_other_process() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut child = spawn_owner();
        let pid = child.id();
        assert!(
            validate_owner_pid(pid).is_ok(),
            "a live other process is an accepted owner pid"
        );
        for refused in [0, 1, process::id()] {
            let error = validate_owner_pid(refused)
                .expect_err("refused")
                .to_string();
            assert!(!error.contains('\n'), "one error line: {error}");
        }
        child
            .kill()
            .expect("the spawned owner process can be killed");
        // SIGKILL lands asynchronously, so poll until the unreaped child is a
        // zombie; it stays one until the `wait` below.
        let deadline = std_Instant::now() + Duration::from_secs(2);
        while validate_owner_pid(pid).is_ok() {
            assert!(Instant::now() < deadline, "a zombie is refused");
            thread::sleep(TICK);
        }
        child
            .wait()
            .expect("the killed owner process can be reaped");
        assert!(validate_owner_pid(pid).is_err(), "a dead pid is refused");
    }

    #[test]
    fn owner_refuses_init_self_and_a_dead_pid() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(Owner::try_new(0).is_err(), "pid 0 is refused as an owner");
        assert!(Owner::try_new(process::id()).is_err(), "self is no owner");
        let init = Owner::try_new(1).expect_err("init refused").to_string();
        assert!(!init.contains('\n'), "one error line: {init}");
        assert!(!init.contains("agent"), "engine vocabulary only: {init}");
        let mut child = spawn_owner();
        let pid = child.id();
        child
            .kill()
            .expect("the spawned owner process can be killed");
        child
            .wait()
            .expect("the killed owner process can be reaped");
        assert!(
            Owner::try_new(pid).is_err(),
            "a dead pid is refused as an owner"
        );
    }

    #[test]
    fn orphan_watch_fires_only_on_a_parent_change() {
        // The agent that spawned us is alive ⇒ same ppid ⇒ stay running.
        let _guard = ::habilis_network_test_tracing::init();
        assert!(!parent_lost(4242, 4242), "an unchanged parent is not lost");
        // The agent died ⇒ reparented to launchd (1) ⇒ orphaned, quit.
        assert!(
            parent_lost(4242, 1),
            "a parent change to init counts as lost"
        );
        // …or, under a systemd subreaper, to some other pid ⇒ still orphaned.
        assert!(
            parent_lost(4242, 990),
            "a parent change to another pid counts as lost"
        );
    }

    #[test]
    fn orphan_watch_skips_an_already_detached_daemon() {
        // Spawned by a normal agent ⇒ worth watching.
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            orphan_watch_warranted(4242),
            "a daemon attached to a parent warrants the orphan watch"
        );
        // Launched detached straight from init/launchd ⇒ no parent to lose.
        assert!(
            !orphan_watch_warranted(1),
            "a detached daemon under init does not warrant the orphan watch"
        );
    }

    /// The test binary runs this test again, in a process of its own, with this variable set.
    const QUIT_CHILD: &str = "HABILIS_TEST_CLI_QUIT_CHILD";

    /// A CLI quit announces the departure and asks the loop to exit the process, which it does
    /// only after it has released the beacon and closed the endpoints that it owns. A process
    /// that exits inside the announcement skips both: the peers of the beacon wait for its idle
    /// timeout, and its endpoints are never closed. The check runs in a child process, because
    /// an exit inside the announcement ends the process.
    #[test]
    fn a_cli_quit_leaves_the_exit_to_the_loop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::{QuitParams, announce_departure};
            use crate::testing::LaneNode;

            if env::var_os(QUIT_CHILD).is_some() {
                let node = LaneNode::start().await;
                let context = node.context();
                let mut state = node.state();
                let (inbound, _unread) = mpsc::channel(1);
                let mut app = membership::MembershipApp::new(inbound);
                let name = protocol::MeshName::try_new("test").expect("a name");
                let exit = announce_departure(
                    &mut state,
                    &mut app,
                    &context,
                    QuitParams {
                        name: &name,
                        leave_label: "#test",
                        exit_on_quit: true,
                    },
                )
                .await;
                println!("QUIT_ANNOUNCED exit={exit}");
                node.endpoint.close().await;
                return;
            }
            let mut command = Command::new(env::current_exe().expect("the test binary"));
            command
                .args([
                    "--exact",
                    "daemon::shutdown::tests::a_cli_quit_leaves_the_exit_to_the_loop",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(QUIT_CHILD, "1");
            let output = command.output().expect("run the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            // A `dhat-heap` build does not exit the process on a quit, so that dhat can write its
            // profile: the loop then gets `false`.
            let exit = !cfg!(feature = "dhat-heap");
            assert!(
                stdout.contains(&format!("QUIT_ANNOUNCED exit={exit}")),
                "the process exited inside the quit, before the loop released its endpoints: {stdout}"
            );
        });
    }

    /// **The `Left` is the first frame that a shutdown hands to gossip, and the tombstones follow it.**
    ///
    /// A page that unloads sends within one macrotask, so the frame that ends the presence of the
    /// key must lead the ones behind it. The tap of the sender lists the broadcast frames in the
    /// order that gossip got them.
    #[test]
    fn the_left_is_the_first_frame_handed_to_gossip() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::{QuitParams, shutdown};
            use crate::daemon::state::RendezvousFlag;
            use crate::protocol::{Message, MessageKind, PresenceSubtype};
            use crate::testing::LaneNode;

            let node = LaneNode::start().await;
            let context = node.context();
            let mut state = node.state();
            state.rendezvous_flags.insert(RendezvousFlag::Linked);
            let (inbound, _unread) = mpsc::channel(1);
            let mut app = membership::MembershipApp::new(inbound);
            let name = protocol::MeshName::try_new("test").expect("a name");
            shutdown(
                &mut state,
                &mut app,
                &context,
                &QuitParams {
                    name: &name,
                    leave_label: "#test",
                    exit_on_quit: false,
                },
            )
            .await;

            let mut kinds: Vec<MessageKind> = Vec::new();
            for frame in node.sender.broadcast_frames() {
                let message = Message::parse(&frame).expect("a frame that parses");
                kinds.push(message.kind);
            }
            assert!(
                matches!(
                    kinds.first(),
                    Some(MessageKind::Presence {
                        subtype: PresenceSubtype::Left
                    })
                ),
                "the first frame handed to gossip is the `Left`: {kinds:?}"
            );
            assert_eq!(
                kinds.len(),
                3,
                "the `Left` and the tombstone of each channel go by gossip: {kinds:?}"
            );
            node.endpoint.close().await;
        });
    }

    /// The test binary runs the signal test again, in a process of its own, with the signal to send
    /// in this variable.
    const SIGNAL_CHILD: &str = "HABILIS_TEST_EARLY_SIGNAL_CHILD";

    /// A command that runs `test` of this test binary again, alone. `ignored` names a signal that the process starts
    /// with as ignored, as `trap` knows it.
    fn run_again(test: &str, ignored: Option<&str>) -> Command {
        let binary = env::current_exe().expect("the test binary");
        let mut command = match ignored {
            Some(signal) => {
                let mut shell = Command::new("sh");
                shell
                    .arg("-c")
                    .arg(format!("trap '' {signal}; exec \"$0\" \"$@\""))
                    .arg(binary);
                shell
            }
            None => Command::new(binary),
        };
        command.args(["--exact", test, "--nocapture", "--test-threads=1"]);
        command
    }

    /// Runs the test below again with `signal` to send, and gives the output of that run. `ignored` starts it with
    /// SIGHUP ignored, as `nohup` does.
    fn signal_child(signal: &str, ignored: bool) -> Output {
        run_again(
            "daemon::shutdown::tests::each_signal_right_after_the_handlers_are_spawned_reaches_the_quit_channel",
            ignored.then_some("HUP"),
        )
        .env(SIGNAL_CHILD, signal)
        .output()
        .expect("run the test binary")
    }

    /// Each termination signal that comes right after the handlers are spawned reaches the quit
    /// channel.
    ///
    /// The run writes its state file once this returns, so a handler that a task registers only
    /// when it first runs leaves a window in which the signal takes the default action: the process
    /// ends and the state file stays. Each signal runs in a child process of its own, on a runtime
    /// with one thread that does not yield before the signal, so no spawned task has run when it
    /// lands. A child, because the default action ends the process.
    #[test]
    fn each_signal_right_after_the_handlers_are_spawned_reaches_the_quit_channel() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            if let Some(signal) = env::var_os(SIGNAL_CHILD) {
                let signal = signal.to_string_lossy().into_owned();
                let (mut quit_rx, _run_guard) = super::spawn_quit_signal_tasks(false, None, false)
                    .expect("the handlers can be registered");
                let pid = process::id().to_string();
                let sent: ExitStatus = Command::new("kill")
                    .args([&signal, &pid])
                    .status()
                    .expect("kill can be run");
                assert!(sent.success(), "kill could not signal this process");
                // Block without yielding, so that the signal lands while no spawned task has run.
                thread::sleep(Duration::from_millis(200));
                let quit = time::timeout(Duration::from_secs(5), quit_rx.recv()).await;
                println!("QUIT_RECEIVED {signal} {}", matches!(quit, Ok(Some(()))));
                return;
            }
            // TERM is what `leave` sends, HUP what a closing parent sends, INT is Ctrl-C.
            // A test run that itself ignores SIGHUP passes that on, and the rule for it is the test below.
            let hangup = (!util::process::ignores_signal(consts::SIGHUP)).then_some("-HUP");
            let signals = ["-INT", "-TERM", "-QUIT"].into_iter().chain(hangup);
            for signal in signals {
                let output = signal_child(signal, false);
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    stdout.contains(&format!("QUIT_RECEIVED {signal} true")),
                    "{signal} did not reach the quit channel (child {}): {stdout}",
                    output.status
                );
            }
        });
    }

    #[test]
    fn a_hangup_that_a_process_starts_with_ignored_does_not_reach_the_quit_channel() {
        let output = signal_child("-HUP", true);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("QUIT_RECEIVED -HUP false"),
            "a closed terminal must not stop a node that started with `nohup` (child {}): {stdout}",
            output.status
        );
    }
}
