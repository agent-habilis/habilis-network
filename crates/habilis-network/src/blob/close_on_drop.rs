use std::sync::{LazyLock, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use std::{future, mem};

use iroh::Endpoint;
use n0_future::task::JoinSet;
use tokio::runtime::Handle;
use tokio::time;

/// The closes that dropped endpoints started and that have not ended. A clean exit waits for
/// them with [`finish_closes`]: a close that the runtime cancels sends no close frame.
static CLOSING: LazyLock<Mutex<JoinSet<()>>> = LazyLock::new(|| Mutex::new(JoinSet::new()));

/// Wait until every endpoint that a fetch gave up has finished its close, or until `bound` has
/// passed. A fetch does not wait for the close of an endpoint that it gave up (the loser of a
/// hedge, the endpoint of a stalled attempt): the close of an endpoint with a handshake that no
/// peer answers takes about 3 s, and more on a path with a long round trip. A process that exits
/// right after a fetch calls this first, so that those closes send their close frames. A close
/// that is still running at `bound` is cancelled.
pub async fn finish_closes(bound: Duration) {
    let mut closing = mem::take(&mut *CLOSING.lock().unwrap_or_else(PoisonError::into_inner));
    let ended = async {
        while future::poll_fn(|cx| closing.poll_join_next(cx))
            .await
            .is_some()
        {}
    };
    let _ = time::timeout(bound, ended).await;
}

/// An endpoint that closes itself when the fetch future is dropped before it closes the
/// endpoint. `Endpoint::close` is async, so the drop spawns it. Without this a cancelled fetch
/// leaks the endpoint: the task that follows its home relay holds a clone for the life of the
/// process.
#[must_use = "the endpoint closes when this is dropped"]
pub(super) struct CloseOnDrop {
    pub(super) endpoint: Endpoint,
    // The runtime of the fetch. A drop on a plain thread has no runtime of its own.
    runtime: Handle,
    closed: bool,
}

impl CloseOnDrop {
    pub(super) fn new(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            runtime: Handle::current(),
            closed: false,
        }
    }

    pub(super) async fn close(mut self) {
        self.endpoint.close().await;
        self.closed = true;
    }
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if !self.closed {
            let endpoint = self.endpoint.clone();
            let _entered = self.runtime.enter();
            let mut closing = CLOSING.lock().expect("the close list is not poisoned");
            // Reap the closes that ended, so that a long-lived process keeps no entry for them.
            let mut reap = Context::from_waker(Waker::noop());
            while let Poll::Ready(Some(_)) = closing.poll_join_next(&mut reap) {}
            closing.spawn(async move { endpoint.close().await });
        }
    }
}
