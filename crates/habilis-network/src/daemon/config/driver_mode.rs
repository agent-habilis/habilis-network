//! Which node driver a process runs: the mode of the event loop.

use tokio::sync::{broadcast, mpsc};

use crate::protocol::messages::Authored;

/// Who drives the event loop. The variants make illegal channel
/// combinations unrepresentable and let the loop *derive* both "exit the
/// process on quit?" and "spawn the unix-socket listener?" instead of
/// carrying them as independent, drift-prone bools.
///
/// # Examples
///
/// A command-line driver ends its loop when the command ends.
///
/// ```
/// use habilis_network::runtime::DriverMode;
///
/// let mode = DriverMode::Cli;
/// assert!(matches!(mode, DriverMode::Cli));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum DriverMode {
    /// A long-running CLI daemon that owns its process. Owns the unix-socket IPC listener
    /// (for `msg` / `poll`), and the only driver that registers signal handlers: ctrl-c, SIGTERM,
    /// SIGHUP and SIGQUIT take the graceful shutdown, then `std::process::exit`. Once every
    /// run of the process is over, a signal takes its default action again: a run that ended
    /// before its loop (a failed start, a refused claim) leaves a process that still ends on it.
    /// A signal that the process started with as ignored takes no default action, and an ignored
    /// SIGHUP (`nohup`) is not listened to. A watch aborts the process when its runtime runs no
    /// task for 30 seconds.
    Cli,
    /// Fully in-process, driven by a [`Node`](crate::daemon::node::Node). Outbound sends +
    /// polls arrive **typed** on the `session_rx` that [`run`](crate::daemon::run) takes
    /// alongside this; `msg_tx` fans inbound out to the consumer's broadcast, or
    /// is `None` when the consumer drains frames some other way (a poll-only
    /// session, or an app that consumes every frame inside the loop). Never
    /// exits the process, binds no socket and registers no signal handler: the
    /// embedder owns its signals. Shutdown on `quit_rx`.
    InProcess {
        /// Where the messages go.
        msg_tx: Option<broadcast::Sender<Authored>>,
        /// Where the quit signal comes from.
        quit_rx: mpsc::Receiver<()>,
    },
}
