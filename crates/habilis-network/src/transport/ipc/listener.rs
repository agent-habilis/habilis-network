//! The listener side of the IPC socket: bind, serve, and answer each connection.

use super::json_reply;
use crate::protocol::{MeshId, Nickname};
use crate::transport::IpcMessage;
use crate::util::consts::MAX_IPC_COMMAND_BYTES;

use std::time::Duration;

use anyhow::Result;
use interprocess::local_socket::tokio::{Listener, Stream};
use interprocess::local_socket::{ListenerOptions, Name};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::gossip::event;
use crate::util;
use crate::util::clock;
use crate::util::line_read::{self, LineRead};
use crate::util::tuning::{IPC_ACCEPT_BACKOFF_MAX, IPC_ACCEPT_BACKOFF_MIN, IPC_IO_TIMEOUT};
use tokio::sync::oneshot;

use std::{fs, path, sync};
use tokio::{io, time};
/// Returns the IPC endpoint identifier for a specific agent on a mesh —
/// a filesystem socket path (the project targets Unix only). Lives in the
/// mesh's runtime folder beside its `<nickname stem>.tracing.log` / `<nickname stem>.state.json`.
pub(crate) fn socket_path(base: &path::Path, mesh: &MeshId, nickname: &Nickname) -> String {
    let folder = util::mesh_runtime_dir(base, &util::FileStem::of_mesh(mesh.as_str()));
    let member = util::FileStem::of_nickname(nickname.as_str());
    format!("{}/{member}.ipc.sock", folder.display())
}

pub(super) fn to_name(path: &str) -> Result<Name<'_>> {
    use interprocess::local_socket::{GenericFilePath, PathNameType};
    use std::{borrow, ffi};
    Ok(GenericFilePath::map(borrow::Cow::Borrowed(
        ffi::OsStr::new(path),
    ))?)
}

/// Refuse a socket path that does not fit in `sun_path`, before any folder or file is made.
/// The limit is the capacity of `sun_path` minus 1 byte for the closing NUL.
fn check_socket_path(path: &str) -> Result<()> {
    let limit = util::SOCKET_PATH_CAPACITY - 1;
    anyhow::ensure!(
        path.len() <= limit,
        "IPC socket path is {len} bytes, over the limit of {limit} bytes \
         (sun_path holds {capacity} bytes, 1 is kept for the NUL): {path}. \
         Use a shorter runtime base.",
        len = path.len(),
        capacity = util::SOCKET_PATH_CAPACITY,
    );
    Ok(())
}

/// Bind the local IPC socket synchronously, returning the listening
/// socket. Done *before* the daemon marks itself ready so that "ready"
/// can never precede an accepting socket: a `ready` gate that observes
/// the readiness flag is then guaranteed a subsequent `connect` succeeds.
///
/// # Errors
/// A socket path over the `sun_path` limit, an invalid socket name, or the OS refusing the bind.
pub(crate) fn bind(base: &path::Path, mesh: &MeshId, nickname: &Nickname) -> Result<Listener> {
    let path = socket_path(base, mesh, nickname);
    check_socket_path(&path)?;

    // The runtime base must exist and be private (0700) before the socket is
    // created inside it: this control socket has no in-band auth, so the base's
    // permissions are what keep another local user from reaching it. The choke
    // point validates the base (fails closed on a squat/symlink) and creates
    // the mesh folder in one step.
    util::ensure_mesh_runtime_dir(base, &util::FileStem::of_mesh(mesh.as_str()))
        .map_err(|error| anyhow::anyhow!("failed to prepare runtime dir: {error}"))?;
    // Best-effort cleanup of a stale socket file.
    let _ = fs::remove_file(&path);

    let name = to_name(&path)?;
    // The drop of the listener does not remove the socket file: after a cleaner deleted the lock file of this
    // daemon, a twin can bind its own socket at this path, and the drop would remove that one. The end of the run
    // removes the file (`OwnedFiles`), and only when no twin holds the lock.
    let listener: Listener = ListenerOptions::new()
        .name(name)
        .reclaim_name(false)
        .create_tokio()
        .map_err(|error| anyhow::anyhow!("failed to bind IPC socket {path}: {error}"))?;
    // The socket is a full control plane — inject broadcasts, read and merge
    // mesh/meta state — with no bearer token (unlike the localhost HTTP TCP
    // binding). Restrict it to the owner. The 0700 base already blocks other
    // users; this is defense in depth against a permissive umask on the socket.
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Err(error) = fs::set_permissions(&path, fs::Permissions::from_mode(0o600)) {
            tracing::warn!(?path, %error, "IPC socket: could not restrict to 0600");
        }
    }
    tracing::info!(?path, "IPC socket listening");
    Ok(listener)
}

/// Server-side accept loop over an already-[`bind`]-ed socket: forward
/// each connection's command to the event loop. Spawned after `bind`
/// returns, so by the time this runs the socket is already accepting.
pub(crate) async fn serve<Cmd>(
    listener: Listener,
    tx: mpsc::Sender<IpcMessage<Cmd>>,
    // trait object: the listener and its connections share the sink
    sink: sync::Arc<dyn event::NodeSink>,
) where
    Cmd: DeserializeOwned + Send + 'static,
{
    use interprocess::local_socket::traits::tokio::Listener as _;
    // Accept errors are retried forever: they are almost always
    // transient (fd exhaustion under load, an aborted handshake), and
    // the old `break` permanently killed msg/poll for the process
    // lifetime on the first one — a silent partial outage on a daemon
    // meant to run for weeks. The backoff keeps a persistently failing
    // listener from spinning; the operator-facing error event fires
    // once per failure streak, not once per retry.
    let mut backoff = IPC_ACCEPT_BACKOFF_MIN;
    let mut failing = false;
    loop {
        match listener.accept().await {
            Ok(stream) => {
                backoff = IPC_ACCEPT_BACKOFF_MIN;
                failing = false;
                let tx = tx.clone();
                tokio::spawn(handle_connection(stream, tx));
            }
            Err(error) => {
                if !failing {
                    sink.emit(event::NodeEvent::Error(format!(
                        "IPC: accept error (retrying): {error}"
                    )));
                    failing = true;
                }
                tracing::warn!(
                    %error,
                    backoff_ms = clock::millis_saturating(backoff),
                    "IPC: accept error; retrying"
                );
                time::sleep(backoff).await;
                backoff = next_accept_backoff(backoff);
            }
        }
    }
}

/// Double the accept backoff up to its cap.
pub(super) fn next_accept_backoff(current: Duration) -> Duration {
    current.saturating_mul(2).min(IPC_ACCEPT_BACKOFF_MAX)
}

async fn handle_connection<Cmd>(stream: Stream, tx: mpsc::Sender<IpcMessage<Cmd>>)
where
    Cmd: DeserializeOwned + Send + 'static,
{
    let (read_half, mut write_half) = io::split(stream);
    let mut reader = BufReader::new(read_half);

    // I/O deadline on both legs: a client that connects and goes silent
    // (or stops draining the response) would otherwise pin this task and
    // its fd for the daemon's lifetime.
    let io_deadline = IPC_IO_TIMEOUT;
    let line = match time::timeout(
        io_deadline,
        line_read::read_bounded_line(&mut reader, MAX_IPC_COMMAND_BYTES),
    )
    .await
    {
        Ok(Ok(LineRead::Line(line))) => line,
        Ok(Ok(LineRead::TooLong)) => {
            let error = json_reply::json_error("command too large");
            let _ = time::timeout(
                io_deadline,
                write_half.write_all(json_reply::framed(&error).as_bytes()),
            )
            .await;
            return;
        }
        Ok(Ok(LineRead::Eof) | _) => return,
        Err(_idle) => {
            tracing::debug!("IPC: connection sent nothing within the read deadline; closing");
            return;
        }
    };

    let parsed: serde_json::Result<Cmd> = serde_json::from_str(line.trim());
    let response = match parsed {
        Err(error) => json_reply::json_error(&format!("parse error: {error}")),
        Ok(command) => {
            let (resp_tx, resp_rx) = oneshot::channel();
            if tx.send((command, resp_tx)).await.is_err() {
                json_reply::json_error("server channel closed")
            } else {
                match resp_rx.await {
                    Ok(reply) => reply,
                    Err(_) => json_reply::json_error("response channel dropped"),
                }
            }
        }
    };

    let _ = time::timeout(
        io_deadline,
        write_half.write_all(json_reply::framed(&response).as_bytes()),
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::{bind, socket_path};
    use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
    use crate::util::SOCKET_PATH_CAPACITY;
    use std::os::unix::fs::PermissionsExt as _;
    use std::{env, fs, path, process};

    /// Bytes of `sun_path` on this target, the NUL included. Pinned to the literal per OS so the
    /// test does not trust the constant it guards.
    fn sun_path_capacity() -> usize {
        let capacity = SOCKET_PATH_CAPACITY;
        assert_eq!(
            capacity,
            if cfg!(target_os = "macos") { 104 } else { 108 },
            "the capacity of sun_path on this OS"
        );
        capacity
    }

    /// A private folder that goes away when the test ends, also when an assert fails.
    struct Root(path::PathBuf);

    impl Root {
        fn new(name: &str) -> Self {
            let dir = env::temp_dir().join(format!("{name}-{}", process::id()));
            drop(fs::remove_dir_all(&dir));
            fs::create_dir_all(&dir).expect("a temp dir");
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("a private dir");
            Self(dir)
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    /// The longest stems leave room: a user id of 10 digits, the longest stem of a nickname and
    /// the socket suffix, which is the longest suffix of a socket, fit in `sun_path`.
    #[test]
    fn the_longest_socket_path_fits() {
        let _guard = ::habilis_network_test_tracing::init();
        let widest = Nickname::try_new(&"\u{1F600}".repeat(32)).expect("a nickname");
        let longest = Nickname::try_new(&"a".repeat(32)).expect("a nickname");
        let base = path::Path::new("/tmp/agent-gossip-4294967295");
        for nickname in [widest, longest] {
            let path = socket_path(base, &a_mesh_id(), &nickname);
            assert!(
                path.len() < sun_path_capacity(),
                "{} bytes: {path}",
                path.len()
            );
        }
    }

    fn a_mesh_id() -> MeshId {
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([4u8; 32]), name, config).expect("a mesh");
        MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh")
    }

    /// A base below `root` that makes the socket path exactly `len` bytes long.
    fn base_for_socket_len(
        root: &Root,
        mesh: &MeshId,
        nick: &Nickname,
        len: usize,
    ) -> path::PathBuf {
        let probe = socket_path(&root.0.join("x"), mesh, nick).len();
        let pad = (len + 1).checked_sub(probe).expect("a root short enough");
        let base = root.0.join("x".repeat(pad));
        fs::create_dir(&base).expect("the padded base");
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).expect("a private base");
        assert_eq!(
            socket_path(&base, mesh, nick).len(),
            len,
            "the padded socket path length"
        );
        base
    }

    #[tokio::test]
    async fn a_socket_path_over_the_sun_path_limit_is_refused_with_its_length_and_limit() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = Root::new("ipcl-o");
        let mesh = a_mesh_id();
        let nick = Nickname::try_new("ab").expect("a nickname");
        let capacity = sun_path_capacity();
        let limit = capacity - 1;
        // `capacity` bytes leave no room for the NUL: macOS binds it, a stricter target does not.
        // `capacity + 1` bytes make the OS refuse the bind with no word about the limit.
        for len in [capacity, capacity + 1] {
            let base = base_for_socket_len(&root, &mesh, &nick, len);

            let error = bind(&base, &mesh, &nick).expect_err("a path over the limit is refused");

            let text = error.to_string();
            assert!(
                text.contains(&format!("{len} bytes"))
                    && text.contains(&format!("limit of {limit}")),
                "the error names the path length and the limit (NUL not counted): {text}"
            );
        }
    }

    #[tokio::test]
    async fn a_socket_path_at_the_sun_path_limit_binds() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = Root::new("ipcl-a");
        let mesh = a_mesh_id();
        let nick = Nickname::try_new("ab").expect("a nickname");
        let base = base_for_socket_len(&root, &mesh, &nick, sun_path_capacity() - 1);

        bind(&base, &mesh, &nick).expect("a path with room for the NUL binds");
    }

    /// A forced exit (`shutdown::limit_exit`) removes no file: the next start finds the socket file of the dead run
    /// at its path, and must bind over it.
    #[tokio::test]
    async fn a_start_after_a_forced_exit_binds_over_the_socket_file_that_it_left() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = Root::new("ipcl-f");
        let mesh = a_mesh_id();
        let nick = Nickname::try_new("ab").expect("a nickname");
        let base = base_for_socket_len(&root, &mesh, &nick, sun_path_capacity() - 1);
        let first = bind(&base, &mesh, &nick).expect("the first start binds");
        drop(first);
        let left = socket_path(&base, &mesh, &nick);
        assert!(
            path::Path::new(&left).exists(),
            "the end with no clean up leaves the socket file at {left}"
        );

        let second = bind(&base, &mesh, &nick);

        assert!(
            second.is_ok(),
            "the start after the forced exit must bind: {second:?}"
        );
    }
}
