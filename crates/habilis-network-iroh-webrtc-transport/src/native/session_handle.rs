//! The send side of one session, and the guard that stops its driver.

#[cfg(feature = "test-hooks")]
use std::mem;
use std::sync::Arc;

use crate::native::remote_watch::RemoteWatch;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time;

use tokio::runtime;
/// Aborts the session driver task when the handle leaves the registry, so
/// a `detach` (or dropping the whole transport) reliably stops the str0m
/// loop instead of detaching it.
///
/// Not at once: dropping the handle also closes the driver's outbound queue,
/// and the driver answers that by closing the data channel, which is how the
/// far side learns of the detach. [`CLOSE_GRACE`] lets that close go out; a
/// driver still running after it is aborted.
#[derive(Debug)]
struct AbortOnDrop(JoinHandle<()>);

const CLOSE_GRACE: Duration = Duration::from_secs(1);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        let abort = self.0.abort_handle();
        match runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    time::sleep(CLOSE_GRACE).await;
                    abort.abort();
                });
            }
            Err(_) => abort.abort(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct SessionHandle {
    pub(crate) out_tx: mpsc::Sender<Bytes>,
    // the session drop counter, shared with the registry
    pub(crate) dropped_tx: Arc<AtomicU64>,
    /// Where the driver says that the session sends.
    pub(crate) remote: RemoteWatch,
    /// Aborts the driver when the registry drops this handle.
    _task: AbortOnDrop,
}

impl SessionHandle {
    pub(crate) fn new(
        out_tx: mpsc::Sender<Bytes>,
        // the session drop counter, shared with the registry
        dropped_tx: Arc<AtomicU64>,
        remote: RemoteWatch,
        task: JoinHandle<()>,
    ) -> Self {
        Self {
            out_tx,
            dropped_tx,
            remote,
            _task: AbortOnDrop(task),
        }
    }

    /// Stops the driver with no close to the far side, as the end of the process does.
    #[cfg(feature = "test-hooks")]
    pub(crate) fn cut(&self) {
        // The driver closes the session when its queue closes. One sender that never drops keeps
        // the queue open, so a driver that runs at this moment sends no close either.
        let Self {
            out_tx,
            _task: guard,
            ..
        } = self;
        mem::forget(out_tx.clone());
        guard.0.abort();
    }
}
