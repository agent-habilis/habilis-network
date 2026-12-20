//! What shows that a daemon of a nickname runs on a mesh.

use std::path::PathBuf;

/// What shows that a daemon of the nickname runs on the mesh in the runtime folder, so that a start of it would be
/// a twin. [`SetupError::DaemonRuns`](super::SetupError::DaemonRuns) carries it.
///
/// # Examples
///
/// ```
/// use habilis_network::runtime::DaemonHolder;
///
/// fn advice(holder: &DaemonHolder) -> String {
///     match holder {
///         DaemonHolder::Process(pid) => format!("leave the daemon of pid {pid}"),
///         DaemonHolder::Socket | DaemonHolder::Lock(_) | _ => "use another nickname".to_owned(),
///     }
/// }
/// assert_eq!(advice(&DaemonHolder::Process(7)), "leave the daemon of pid 7");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DaemonHolder {
    /// The daemon answers on its control socket. A cleaner of old temp files can delete its lock file, so the socket
    /// is the proof, and no pid is known.
    Socket,
    /// The lock file names this live daemon, and its lock is held.
    Process(u32),
    /// A process holds the daemon lock at this path, and the file names no live daemon: the holder is a start that
    /// has not written its record yet, or a process that is not a daemon.
    Lock(PathBuf),
}
