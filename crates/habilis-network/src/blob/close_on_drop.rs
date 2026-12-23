use std::sync::LazyLock;
use std::time::Duration;

use iroh::Endpoint;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::time;

/// How many closes that dropped endpoints started and that have not ended. A clean exit waits for
/// them with [`finish_closes`]: a close that the runtime cancels sends no close frame. The count
/// is shared by all runtimes of the process, and a waiter only reads it: it takes no close from
/// another runtime and cancels none.
static CLOSING: LazyLock<watch::Sender<usize>> = LazyLock::new(|| watch::channel(0).0);

/// One close in the count. The count falls when the close ends and when the runtime drops the
/// close before it ends.
struct Closing;

impl Closing {
    fn start() -> Self {
        CLOSING.send_modify(|count| *count += 1);
        Self
    }
}

impl Drop for Closing {
    fn drop(&mut self) {
        CLOSING.send_modify(|count| *count -= 1);
    }
}

/// Wait for the closes that dropped endpoints started, for at most `bound`. It waits for every
/// such close in the process, also one that another runtime runs. It cancels no close, and it
/// returns at `bound` if a close is still running; that close runs on until its runtime ends.
///
/// A fetch does not wait for the close of an endpoint that it gave up (the loser of a hedge, the
/// endpoint of a stalled attempt): the close of an endpoint with a handshake that no peer answers
/// takes about 3 s, and more on a path with a long round trip. A process that exits right after
/// a fetch calls this first, so that those closes send their close frames.
pub async fn finish_closes(bound: Duration) {
    let mut count = CLOSING.subscribe();
    let _ = time::timeout(bound, count.wait_for(|running| *running == 0)).await;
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
            let closing = Closing::start();
            self.runtime.spawn(async move {
                let _closing = closing;
                endpoint.close().await;
            });
        }
    }
}
