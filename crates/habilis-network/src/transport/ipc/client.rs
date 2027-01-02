//! The client side of the IPC socket: send a command and read its reply.

use super::addressed::Addressed;
use super::ipc_error::IpcError;
use super::no_daemon::NoDaemon;
use super::unsafe_runtime_base::UnsafeRuntimeBase;
use super::{json_reply, listener};
use crate::protocol::{MeshId, Nickname};
use crate::util::consts::MAX_IPC_RESPONSE_BYTES;
use interprocess::local_socket::tokio::Stream;

use anyhow::Result;
use serde::Serialize;
use tokio::io::{AsyncWriteExt, BufReader};

use crate::util::line_read::{self, LineRead};

use std::time::Duration;
use std::{fs, path};
use tokio::{io, time};
/// Client-side: send an IPC command to the running server and return the raw JSON response.
/// The base is checked first, and nothing connects under one that is not
/// private to this user (see [`UnsafeRuntimeBase`]).
///
/// # Panics
/// If called with a command that carries no mesh id — never: `Info` uses `send_to_path`.
///
/// # Errors
/// [`NoDaemon`] when no server is listening, or the base is absent;
/// [`UnsafeRuntimeBase`] when the base is a link, a file, a folder of another
/// user, or a folder that others can write to, or when it cannot be read;
/// otherwise an invalid socket name or a failed request/response round trip.
///
/// # Examples
///
/// It sends a command to the daemon at the base path, and it returns the reply text. The doc test compiles it but does not run it.
///
/// ```no_run
/// use std::path::Path;
///
/// use habilis_network::protocol::Nickname;
/// use habilis_network::runtime::ipc::{Addressed, send};
/// use serde::Serialize;
///
/// # async fn demo<Cmd: Serialize + Addressed>(base: &Path, command: &Cmd, nickname: &Nickname) {
/// let _ = send(base, command, nickname).await;
/// # }
/// ```
pub async fn send<Cmd>(
    base: &path::Path,
    command: &Cmd,
    nickname: &Nickname,
) -> Result<String, IpcError>
where
    Cmd: Serialize + Addressed,
{
    use interprocess::local_socket::traits::tokio::Stream as _;
    match check_base(base) {
        Ok(BaseState::Private) => {}
        Ok(BaseState::Absent) => return Err(no_daemon(nickname)),
        Err(refused) => return Err(IpcError::UnsafeRuntimeBase(refused)),
    }
    let mesh = command
        .mesh_id()
        .expect("send() is only used for mesh-addressed commands; Info uses send_to_path");
    let path = listener::socket_path(base, mesh, nickname);
    let name = listener::to_name(&path)
        .map_err(|error| IpcError::internal(anyhow::anyhow!("invalid socket name: {error}")))?;
    let stream = Stream::connect(name)
        .await
        .map_err(|_| no_daemon(nickname))?;
    round_trip(stream, command)
        .await
        .map_err(IpcError::internal)
}

/// Whether a daemon of `nickname` on `mesh` answers on its control socket under `base`. A connect that succeeds is a
/// live daemon, whatever its lock file shows: a cleaner of old temp files can delete the lock file of a live daemon,
/// and it leaves the socket. A socket file that no daemon listens on refuses the connect. Nothing is sent, and no
/// file is made. A base that is absent, or that [`send`] would refuse, has no daemon that this process may reach.
///
/// A connect that does not end in 1 s is a live daemon: only a listener holds a connect open. A refused
/// connect cannot tell a listener whose queue of connects is full from no listener, so a daemon that is too busy to
/// take a connect is seen as no daemon.
///
/// # Examples
///
/// A start asks it before it writes a file, and a client asks it to tell a lost room from a daemon that is gone. The
/// doc test compiles it but does not run it.
///
/// ```no_run
/// use std::path::Path;
///
/// use habilis_network::protocol::{MeshId, Nickname};
/// use habilis_network::runtime::ipc::daemon_answers;
///
/// # async fn demo(base: &Path, mesh: &MeshId, nickname: &Nickname) {
/// if daemon_answers(base, mesh, nickname).await {
///     // A live daemon serves this nickname on the mesh: use it, and start no twin.
/// }
/// # }
/// ```
pub async fn daemon_answers(base: &path::Path, mesh: &MeshId, nickname: &Nickname) -> bool {
    use interprocess::local_socket::traits::tokio::Stream as _;
    if !matches!(check_base(base), Ok(BaseState::Private)) {
        return false;
    }
    let path = listener::socket_path(base, mesh, nickname);
    let Ok(name) = listener::to_name(&path) else {
        return false;
    };
    match time::timeout(PROBE_WAIT, Stream::connect(name)).await {
        Ok(connected) => connected.is_ok(),
        Err(_elapsed) => true,
    }
}

/// How long [`daemon_answers`] waits for its connect.
const PROBE_WAIT: Duration = Duration::from_secs(1);

/// Client-side: send an IPC command to a specific socket path. `doctor` uses
/// this to query each live daemon discovered under [`crate::util::runtime_base`] — a
/// missing/dead socket is a plain `Err` the caller can skip.
///
/// It takes a path, not a base, so it does not check the base: the caller
/// checks it first. A path from [`active_socket_paths`] is already checked.
///
/// # Errors
/// The path is not valid UTF-8, the socket can't be connected (no live
/// daemon), or the request/response round trip fails.
///
/// # Examples
///
/// It sends a command to the daemon socket at the given path. The doc test compiles it but does not run it.
///
/// ```no_run
/// use std::path::Path;
///
/// use habilis_network::runtime::ipc::send_to_path;
/// use serde::Serialize;
///
/// # async fn demo<Cmd: Serialize>(path: &Path, command: &Cmd) {
/// let _ = send_to_path(path, command).await;
/// # }
/// ```
pub async fn send_to_path<Cmd: Serialize>(
    path: &path::Path,
    command: &Cmd,
) -> Result<String, IpcError> {
    use anyhow::Context;
    use interprocess::local_socket::traits::tokio::Stream as _;
    let path_str = path
        .to_str()
        .context("socket path is not valid UTF-8")
        .map_err(IpcError::internal)?;
    let name = listener::to_name(path_str)
        .map_err(|error| IpcError::internal(anyhow::anyhow!("invalid socket name: {error}")))?;
    let stream = Stream::connect(name)
        .await
        .map_err(|error| IpcError::internal(anyhow::anyhow!("connect {path_str}: {error}")))?;
    round_trip(stream, command)
        .await
        .map_err(IpcError::internal)
}

fn no_daemon(nickname: &Nickname) -> IpcError {
    IpcError::NoDaemon(NoDaemon {
        nickname: nickname.clone(),
    })
}

/// What a client finds at the runtime base, when it may go on.
enum BaseState {
    /// A folder of this user that others cannot write to.
    Private,
    /// Nothing is there, so no daemon of this user runs.
    Absent,
}

/// Read the base before a client connects or lists. Fail closed: a refusal, or
/// an error of the check itself, is [`UnsafeRuntimeBase`], and it warns on the
/// `lifecycle` target, which a release build keeps.
#[cfg(unix)]
fn check_base(base: &path::Path) -> Result<BaseState, UnsafeRuntimeBase> {
    use crate::util::{RuntimeBaseCheck, check_runtime_base};
    let reason = match check_runtime_base(base) {
        Ok(RuntimeBaseCheck::Private) => return Ok(BaseState::Private),
        Ok(RuntimeBaseCheck::Absent) => return Ok(BaseState::Absent),
        Ok(RuntimeBaseCheck::Refused(error)) => error.to_string(),
        Ok(_) => format!(
            "the check of runtime dir {} found something this client does not know",
            base.display()
        ),
        Err(error) => format!(
            "the check of runtime dir {} failed: {error}",
            base.display()
        ),
    };
    tracing::warn!(
        target: "habilis_network::lifecycle",
        base = %base.display(),
        %reason,
        "an IPC client refuses an unsafe runtime base"
    );
    Err(UnsafeRuntimeBase {
        base: base.to_path_buf(),
        reason,
    })
}

/// The runtime-base check is a Unix one; elsewhere the client goes on as before.
#[cfg(not(unix))]
fn check_base(_base: &path::Path) -> Result<BaseState, UnsafeRuntimeBase> {
    Ok(BaseState::Private)
}

/// Write `cmd`, half-close, and read back the single-line JSON response.
/// The shared body of [`send`] and [`send_to_path`].
async fn round_trip<Cmd: Serialize>(stream: Stream, command: &Cmd) -> Result<String> {
    let (read_half, mut write_half) = io::split(stream);

    let json = serde_json::to_string(command)?;
    write_half
        .write_all(json_reply::framed(&json).as_bytes())
        .await?;
    write_half.shutdown().await?;

    let mut reader = BufReader::new(read_half);
    match line_read::read_bounded_line(&mut reader, MAX_IPC_RESPONSE_BYTES).await? {
        LineRead::Line(line) => Ok(line.trim().to_string()),
        LineRead::Eof => Ok(String::new()),
        LineRead::TooLong => anyhow::bail!("IPC response too large"),
        _ => anyhow::bail!("IPC response unreadable"),
    }
}

/// Every live daemon's IPC socket on this machine — one `<nickname stem>.ipc.sock`
/// inside each mesh's folder (`<base>/<mesh stem>/`). A stem is one way: the record in the
/// lock file of a daemon gives its mesh id and nickname. Best-effort: a missing
/// base yields an empty list. Drives the consumer's active-mesh discovery, so it
/// walks the per-mesh subfolders. A base that is not private to this user (see
/// [`UnsafeRuntimeBase`]) lists nothing, and it warns.
///
/// # Examples
///
/// A base path with no daemon sockets lists none.
///
/// ```
/// use std::path::Path;
///
/// use habilis_network::runtime::ipc::active_socket_paths;
///
/// assert_eq!(active_socket_paths(Path::new("/nonexistent")).count(), 0);
/// ```
pub fn active_socket_paths(base: &path::Path) -> impl Iterator<Item = path::PathBuf> {
    let listable = matches!(check_base(base), Ok(BaseState::Private));
    let root = listable.then_some(base);
    let opened = root.map(fs::read_dir);
    let read_dirs = opened.into_iter().flatten();
    let entries = read_dirs.flatten().flatten();
    let dir_paths = entries.map(|entry| entry.path());
    let dirs = dir_paths.filter(|path| path.is_dir());
    let read_mesh = |dir: path::PathBuf| fs::read_dir(dir).into_iter().flatten().flatten();
    let files = dirs.flat_map(read_mesh);
    let paths = files.map(|entry| entry.path());
    paths.filter(|path| path.extension().is_some_and(|ext| ext == "sock"))
}
