//! The commands of the control socket whose reply is not written yet.

use std::sync::Arc;

use tokio::sync::{RwLock, RwLockReadGuard};
use tokio::time;

use crate::util::tuning::IPC_REPLY_AT_EXIT;

/// Each connection with a command in work holds the lock for read, and the end of the run waits to
/// write. The lock is fair: a command that comes while the end waits does not make the wait longer.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReplyGate(
    // Shared by the connections of the listener and the end of the run.
    Arc<RwLock<()>>,
);

impl ReplyGate {
    /// Held from a command until its reply is written.
    pub(super) async fn in_work(&self) -> RwLockReadGuard<'_, ()> {
        self.0.read().await
    }

    /// Waits until the reply of each command in work is written, for [`IPC_REPLY_AT_EXIT`] at
    /// most: a client that does not read cannot hold the exit longer.
    pub(crate) async fn written(&self) {
        if time::timeout(IPC_REPLY_AT_EXIT, self.0.write())
            .await
            .is_err()
        {
            tracing::debug!("IPC: a reply was not written within the wait of the exit");
        }
    }
}
