//! The receiving end of a channel whose requests carry their reply channel.

use std::fmt;

#[cfg(target_arch = "wasm32")]
use n0_future::task;
#[cfg(not(target_arch = "wasm32"))]
use tokio::runtime;
use tokio::sync::mpsc;

/// A receiver of the loop, whose requests each carry a reply channel and whose senders can outlive it.
///
/// A send gets its place in the channel and puts its request in later. A receiver that drops takes
/// the requests that are in the channel, 1 time: a request that comes after that stays there, its reply
/// channel open, for as long as a sender of the channel lives, and the caller waits for ever. So the drop
/// of this type takes the requests that are there, and if a place is still held, a task waits until it is
/// used or given back and drops its request. The drop waits for no sender. A native drop outside a runtime,
/// or while its runtime shuts down, has no such task, and a late request then stays in the channel.
#[must_use]
pub(crate) struct Requests<Request: Send + 'static>(pub(crate) Option<mpsc::Receiver<Request>>);

#[cfg(all(feature = "host", feature = "mdns"))]
impl<Request: Send + 'static> Requests<Request> {
    /// The next request, or `None` when no more can come.
    pub(crate) async fn recv(&mut self) -> Option<Request> {
        self.0.as_mut()?.recv().await
    }

    /// The next request that is in the channel now.
    pub(crate) fn try_recv(&mut self) -> Option<Request> {
        self.0.as_mut()?.try_recv().ok()
    }
}

impl<Request: Send + 'static> fmt::Debug for Requests<Request> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("Requests").field(&self.0).finish()
    }
}

impl<Request: Send + 'static> Drop for Requests<Request> {
    fn drop(&mut self) {
        let Some(mut requests) = self.0.take() else {
            return;
        };
        requests.close();
        while let Ok(request) = requests.try_recv() {
            drop(request);
        }
        // With no place held, nothing comes after this: a closed channel gives no new place.
        if requests.capacity() == requests.max_capacity() {
            return;
        }
        let late = async move { while requests.recv().await.is_some() {} };
        // A drop must not panic, and a spawn with no runtime does.
        #[cfg(not(target_arch = "wasm32"))]
        if let Ok(runtime) = runtime::Handle::try_current() {
            runtime.spawn(late);
        }
        #[cfg(target_arch = "wasm32")]
        task::spawn(late);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use tokio::sync::mpsc;

    use super::Requests;

    #[test]
    fn a_drop_with_no_runtime_and_a_held_place_does_not_panic() {
        let _guard = ::habilis_network_test_tracing::init();
        let (sender, receiver): (mpsc::Sender<()>, _) = mpsc::channel(1);
        let place = sender.try_reserve_owned().expect("the channel is empty");
        drop(Requests(Some(receiver)));
        drop(place);
    }

    /// A sender that lives holds no place, and the drop must not panic. The test cannot see if a task starts.
    #[test]
    fn a_drop_with_no_runtime_and_no_held_place_returns() {
        let _guard = ::habilis_network_test_tracing::init();
        let (_sender, receiver): (mpsc::Sender<()>, _) = mpsc::channel(1);
        drop(Requests(Some(receiver)));
    }
}
