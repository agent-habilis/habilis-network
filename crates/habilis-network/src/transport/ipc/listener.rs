//! The listener side of the IPC socket: bind, serve, and answer each connection.

use super::json_reply;
use crate::protocol::{MeshId, Nickname};
use crate::transport::IpcMessage;
use crate::util::consts::MAX_IPC_COMMAND_BYTES;

use std::time::Duration;

use anyhow::Result;
use interprocess::local_socket::tokio::{Listener, Stream};
use interprocess::local_socket::traits::StreamCommon;
use interprocess::local_socket::{ListenerOptions, Name};
use rustix::process;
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
/// mesh's runtime folder beside its `<nick>.tracing.log` / `<nick>.state.json`.
pub(crate) fn socket_path(base: &path::Path, mesh: &MeshId, nickname: &Nickname) -> String {
    format!(
        "{}/{nickname}.ipc.sock",
        util::mesh_runtime_dir(base, mesh.as_str()).display()
    )
}

pub(super) fn to_name(path: &str) -> Result<Name<'_>> {
    use interprocess::local_socket::{GenericFilePath, PathNameType};
    use std::{borrow, ffi};
    Ok(GenericFilePath::map(borrow::Cow::Borrowed(
        ffi::OsStr::new(path),
    ))?)
}

/// Bind the local IPC socket synchronously, returning the listening
/// socket. Done *before* the daemon marks itself ready so that "ready"
/// can never precede an accepting socket: a `ready` gate that observes
/// the readiness flag is then guaranteed a subsequent `connect` succeeds.
///
/// # Errors
/// An invalid socket name, or the OS refusing the bind.
pub(crate) fn bind(base: &path::Path, mesh: &MeshId, nickname: &Nickname) -> Result<Listener> {
    let path = socket_path(base, mesh, nickname);

    // The runtime base must exist and be private (0700) before the socket is
    // created inside it: this control socket has no in-band auth, so the base's
    // permissions are what keep another local user from reaching it. The choke
    // point validates the base (fails closed on a squat/symlink) and creates
    // the mesh folder in one step.
    util::ensure_mesh_runtime_dir(base, mesh.as_str())
        .map_err(|error| anyhow::anyhow!("failed to prepare runtime dir: {error}"))?;
    // Best-effort cleanup of a stale socket file.
    let _ = fs::remove_file(&path);

    let name = to_name(&path)?;
    let listener = ListenerOptions::new()
        .name(name)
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
                let peer_euid = stream.peer_creds().map(|creds| creds.euid());
                let own_euid = process::geteuid().as_raw();
                if !peer_euid_is_allowed(&peer_euid, own_euid) {
                    tracing::warn!(
                        ?peer_euid,
                        "IPC: peer credential check failed; closing connection"
                    );
                    continue;
                }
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

/// Whether an accepted connection's peer is allowed onto the IPC socket: the
/// peer's effective uid, `peer_euid`, must equal this process's own, `own_euid`.
/// Fails closed: a `peer_creds` error, or a peer that reports no uid at all
/// (`Ok(None)`, on a platform the credential is unavailable on), is refused —
/// the base's own permissions are a second, independent layer, not a
/// substitute for this one.
pub(super) fn peer_euid_is_allowed(peer_euid: &io::Result<Option<u32>>, own_euid: u32) -> bool {
    matches!(peer_euid, Ok(Some(euid)) if *euid == own_euid)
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
                write_half.write_all(format!("{error}\n").as_bytes()),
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
        write_half.write_all(format!("{response}\n").as_bytes()),
    )
    .await;
}

#[cfg(test)]
mod peer_euid_tests {
    use tokio::io;

    #[test]
    fn the_same_euid_is_allowed() {
        assert!(
            super::peer_euid_is_allowed(&Ok(Some(501)), 501),
            "a peer with the daemon's own euid must be allowed"
        );
    }

    #[test]
    fn a_different_euid_is_refused() {
        assert!(
            !super::peer_euid_is_allowed(&Ok(Some(502)), 501),
            "a peer with another euid must be refused"
        );
    }

    #[test]
    fn no_reported_euid_is_refused() {
        assert!(
            !super::peer_euid_is_allowed(&Ok(None), 501),
            "a peer that reports no euid at all must be refused, not allowed by default"
        );
    }

    #[test]
    fn a_peer_creds_error_is_refused() {
        assert!(
            !super::peer_euid_is_allowed(&Err(io::Error::other("no peer credentials")), 501),
            "a peer_creds error must be refused, not allowed by default"
        );
    }
}
