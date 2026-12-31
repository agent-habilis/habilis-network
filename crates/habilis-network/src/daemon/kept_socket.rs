//! The control socket of a live daemon, bound again when a cleaner deleted its file.

use std::path::{Path, PathBuf};
use std::{fmt, fs, io};

use anyhow::Result;
use interprocess::local_socket::tokio::Listener;
use tokio::task::JoinHandle;

use crate::protocol::{MeshId, Nickname};
use crate::transport::ipc::{self, ReplyGate};

/// Spawns the accept loop of a listener, which hands each request to the run.
pub(crate) type ServeSpawner = Box<dyn Fn(Listener) -> JoinHandle<()> + Send + Sync>;

/// The control socket of a run: the listener that answers at its path, and how to bind it again. A cleaner of old
/// temp files can delete the socket file; the listener then answers nobody, and a client finds no daemon.
pub(crate) struct KeptSocket {
    base: PathBuf,
    mesh: MeshId,
    author: Nickname,
    path: PathBuf,
    /// The device and the inode of the socket file that the listener bound.
    bound: (u64, u64),
    serve: JoinHandle<()>,
    spawn_serve: ServeSpawner,
    /// The commands of each listener of this socket whose reply is not written yet.
    replies: ReplyGate,
}

impl KeptSocket {
    /// Binds the control socket of `author` on `mesh` under `base`, and spawns its accept loop with `spawn_serve`.
    ///
    /// # Errors
    /// The socket cannot be bound, or its file cannot be read.
    pub(crate) fn bind(
        base: &Path,
        mesh: &MeshId,
        author: &Nickname,
        replies: ReplyGate,
        spawn_serve: ServeSpawner,
    ) -> Result<Self> {
        let path = PathBuf::from(ipc::socket_path(base, mesh, author));
        let listener = ipc::bind(base, mesh, author)?;
        let bound = socket_id(&path)?;
        let serve = spawn_serve(listener);
        Ok(Self {
            base: base.to_path_buf(),
            mesh: mesh.clone(),
            author: author.clone(),
            path,
            bound,
            serve,
            spawn_serve,
            replies,
        })
    }

    /// Binds the socket again when its path names no file, or another file than the one that the listener bound.
    /// The caller does it only while no twin holds the lock: a socket at the path is then a stale file.
    ///
    /// # Errors
    /// The socket cannot be bound again; the listener that the run has stays.
    pub(crate) fn restore(&mut self) -> Result<()> {
        if socket_id(&self.path).ok() == Some(self.bound) {
            return Ok(());
        }
        let listener = ipc::bind(&self.base, &self.mesh, &self.author)?;
        self.bound = socket_id(&self.path)?;
        self.serve.abort();
        self.serve = (self.spawn_serve)(listener);
        tracing::info!(target: "habilis_network::lifecycle", path = %self.path.display(), "the control socket was gone, and the daemon bound it again");
        Ok(())
    }

    /// The commands whose reply is not written yet.
    pub(crate) fn replies(&self) -> &ReplyGate {
        &self.replies
    }

    /// The path of the socket file.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl fmt::Debug for KeptSocket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeptSocket")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// The device and the inode of the socket file at `path`, with no link followed.
fn socket_id(path: &Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = fs::symlink_metadata(path)?;
    Ok((meta.dev(), meta.ino()))
}
