use std::future::Future;
use std::time::Duration;

use iroh::{Endpoint, EndpointId, endpoint_info};
use n0_future::task::JoinHandle;
use tokio::sync::{mpsc, oneshot};

use crate::lookup::await_close;
use crate::util::clock::Instant;
use crate::util::tuning::RENDEZVOUS_CLOSE;

use super::{Doors, rung_ladder};

use crate::{lookup, transport};
use n0_future::task;
#[cfg(test)]
use std::future;
#[cfg(not(target_arch = "wasm32"))]
use tokio::runtime;
/// Runs `closing` on a task of its own, and gives a receiver that resolves when it ends, or when
/// `bound` runs out. A relay that stopped answering must not hold a shed for ever: whoever waits on
/// the receiver, the end of the run among them, waits at most `bound`. Past the bound `closing` is
/// dropped, with the handles that it holds, as [`Rendezvous::shed_and_wait`] does for its own close.
pub(super) fn spawn_bounded_close(
    bound: Duration,
    closing: impl Future<Output = ()> + Send + 'static,
) -> oneshot::Receiver<()> {
    let (done, closed) = oneshot::channel();
    task::spawn(async move {
        await_close(bound, "shed beacon", closing).await;
        let _ = done.send(());
    });
    closed
}

/// A live co-hosted rendezvous endpoint. Dropping it aborts both tasks,
/// releasing the endpoint + router (and, private, freeing the
/// deterministic port for the next member to claim).
#[derive(Debug)]
#[must_use]
pub(crate) struct Rendezvous {
    /// The gossip co-host: subscribes, bridges the rendezvous into the
    /// mesh, and re-asserts the peer link each heal tick.
    pub(crate) task: JoinHandle<()>,
    /// The relay-rung liveness/discovery monitor (`spawn_relay_monitor`).
    /// `None` for private / relay-disabled meshes (nothing to monitor).
    pub(crate) monitor: Option<lookup::StoppableTask>,
    /// The co-hosted endpoint itself, retained so [`Self::shed_then`] and
    /// [`Self::shed_and_wait`] can close it gracefully — a plain drop (task
    /// abort) skips the orderly QUIC close, and the peer's link to its own
    /// dead beacon lingers as a zombie until the idle timeout, stalling the
    /// post-shed re-graft.
    pub(crate) endpoint: Endpoint,
    /// The members that linked to this beacon, as its gossip task saw them come up. The holder
    /// reads them: a member that it does not know is a sign that another group may exist.
    pub(crate) arrivals: mpsc::Receiver<EndpointId>,
    /// Set by the release paths, which close the endpoint themselves. A drop with it unset is a
    /// beacon that nobody released, and closes the endpoint on its own.
    pub(crate) released: bool,
    /// The monitor of this beacon. The event loop applies a rung only from this one: the monitor
    /// of a beacon that was shed can still have a decision on its way.
    pub(crate) generation: lookup::Generation,
    /// How many times this beacon published its record again from the same endpoint.
    pub(crate) republished: u32,
    /// The doors on the relays of the list. They live as long as the beacon.
    pub(crate) doors: Option<Doors>,
}

/// A beacon's `WebRTC` answerer and the table that admits its sessions.
pub(crate) type RendezvousLane = Option<(
    habilis_network_iroh_webrtc_transport::WebRtcHandle,
    transport::SignalAdmission,
)>;

/// Puts `closed` in `slot`, which then answers when every close that it was given ended. The probe
/// of the id starts on that answer, and an old beacon that still closes answers for the id: so no
/// writer drops a close that is pending. The closes are joined on their own task, so that no writer
/// waits in the event loop.
pub(crate) fn keep_close(slot: &mut Option<oneshot::Receiver<()>>, closed: oneshot::Receiver<()>) {
    let Some(pending) = slot.take() else {
        *slot = Some(closed);
        return;
    };
    let (ended, all) = oneshot::channel();
    task::spawn(async move {
        // An error says that the close task is gone, and then nothing is left to wait for.
        let _ = pending.await;
        let _ = closed.await;
        let _ = ended.send(());
    });
    *slot = Some(all);
}

impl Rendezvous {
    /// The index of the rung in `ladder` that this beacon is bound on: `0` is the first rung that a
    /// joiner tries. `None` when it is bound on none of them (a public beacon).
    pub(crate) fn rung_in(&self, ladder: &[u16]) -> Option<usize> {
        rung_ladder::rung_of(&self.endpoint, ladder)
    }

    /// Tests only: make this beacon stop answering and keep its rung. The endpoint stays bound and
    /// the co-host task stays alive, as a stopped process or a wedged accept loop leaves them;
    /// no connection of the gossip ALPN is taken.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub(crate) fn stall(&self) {
        self.endpoint.set_alpns(Vec::new());
    }

    /// Publish the record of the rendezvous again from this endpoint.
    ///
    /// The newest record is the one that a lookup returns, so a holder whose record is not the newest
    /// becomes it with a new publish, and needs no new beacon: the socket, the address, the links and
    /// the DHT client stay. iroh publishes again when the user data of the endpoint changes, by the
    /// path that it publishes every other change of the endpoint, so each call sets a new generation
    /// tag. The beacon is never an mDNS member, so the tag is its only user data.
    ///
    /// # Errors
    /// Returns an error if the endpoint is closed or the tag does not fit the user data.
    pub(crate) fn republish(&mut self) -> anyhow::Result<()> {
        use anyhow::Context as _;

        anyhow::ensure!(
            !self.endpoint.is_closed(),
            "the endpoint of the beacon is closed"
        );
        let generation = self.republished.saturating_add(1);
        let tag: endpoint_info::UserData = format!("republish-{generation}")
            .parse()
            .context("the generation tag does not fit the endpoint user data")?;
        self.endpoint.set_user_data_for_address_lookup(Some(tag));
        self.republished = generation;
        Ok(())
    }

    /// The members that linked to this beacon since the last call.
    pub(crate) fn take_arrivals(&mut self) -> Vec<EndpointId> {
        let mut arrived = Vec::new();
        while let Ok(id) = self.arrivals.try_recv() {
            arrived.push(id);
        }
        arrived
    }

    /// A beacon holding `endpoint`, for a test that needs a held beacon without a claim.
    #[cfg(test)]
    pub(crate) fn for_test(endpoint: Endpoint) -> Self {
        Self {
            task: task::spawn(future::pending()),
            monitor: None,
            endpoint,
            arrivals: mpsc::channel(1).1,
            released: false,
            republished: 0,
            doors: None,
            generation: lookup::Generation::next(),
        }
    }

    /// Close the doors on a task of their own, bounded, with a receiver that resolves when it is
    /// done. `None` when there are none. A relay that does not answer holds this close and not
    /// the one of the endpoint, whose id is free without the doors.
    pub(crate) fn close_doors_beside(&mut self) -> Option<oneshot::Receiver<()>> {
        let doors = self.doors.take()?;
        Some(spawn_bounded_close(RENDEZVOUS_CLOSE, doors.close()))
    }

    /// Release the beacon *gracefully*: abort the tasks, then close the endpoint off-loop so every
    /// peer holding a link to it (including our own peer) sees an immediate `NeighborDown` instead
    /// of a zombie link that only dies at the QUIC idle timeout. The receiver resolves when that
    /// close is done: the event loop waits on it to re-probe the id at once.
    pub(crate) fn shed_then(mut self) -> oneshot::Receiver<()> {
        self.released = true;
        let endpoint = self.endpoint.clone();
        // Whoever must see the end of their close takes the receiver before this.
        drop(self.close_doors_beside());
        let shed_at = Instant::now();
        let closed = spawn_bounded_close(RENDEZVOUS_CLOSE, async move {
            endpoint.close().await;
            tracing::debug!(
                target: "habilis_network::beacon",
                age_ms = u64::try_from(shed_at.elapsed().as_millis()).unwrap_or(u64::MAX),
                "beacon closed"
            );
            // The last handle of the endpoint goes before the event does, so that whoever waits sees
            // the id free of it.
            drop(endpoint);
        });
        // `self` drops here, aborting the co-host task and stopping the monitor.
        closed
    }

    /// The same graceful release, *awaited* — for the event loop's teardown.
    ///
    /// [`Self::shed_then`] hands the close to a spawned task, which is right
    /// mid-run and useless on the way out: the runtime is about to go away, so
    /// a detached close is never polled and the endpoint reaches its `Drop`
    /// still open. iroh says so — `Endpoint dropped without calling
    /// Endpoint::close. Aborting ungracefully.` — on every departure of every
    /// co-hosting member, which is all of them.
    ///
    /// Bounded, because winding down must not hang on a relay that stopped
    /// answering. See `RENDEZVOUS_CLOSE`. Past the bound we are no worse
    /// off than before this existed.
    ///
    /// The monitor is stopped and waited for in the same budget, not aborted:
    /// mid re-walk it holds a probe endpoint of its own, which an abort drops
    /// open.
    pub(crate) async fn shed_and_wait(mut self) {
        let endpoint = self.endpoint.clone();
        let monitor = self.monitor.take();
        let doors = self.doors.take();
        self.released = true;
        // Abort the co-host task first, so it is not still driving the
        // endpoint while it closes.
        drop(self);
        tokio::join!(
            async {
                await_close(RENDEZVOUS_CLOSE, "rendezvous endpoint", endpoint.close()).await;
            },
            async {
                if let Some(monitor) = monitor {
                    monitor.stop_and_wait().await;
                }
            },
            close_doors(doors),
        );
    }
}

async fn close_doors(doors: Option<Doors>) {
    if let Some(doors) = doors {
        doors.close().await;
    }
}

/// Aborts the co-host task and stops the monitor (dropping it signals the
/// stop, and the monitor then closes any probe endpoint of its own). A beacon
/// that was not released through [`Rendezvous::shed_then`] or
/// [`Rendezvous::shed_and_wait`] hands its endpoint to a detached close, because
/// closing is async and `Drop` is not.
///
/// A drop is what a crash leaves, when the daemon task is aborted with the
/// beacon in its slot. Without the close, iroh logs `Endpoint dropped without
/// calling Endpoint::close. Aborting ungracefully.` and every peer linked to
/// that beacon waits out the QUIC idle timeout instead of seeing a
/// `NeighborDown`. The close runs only where a runtime is there to run it. The
/// release sites stay the way to wait for the close.
impl Drop for Rendezvous {
    fn drop(&mut self) {
        self.task.abort();
        if !self.released {
            close_detached(self.endpoint.clone());
        }
    }
}

/// Close `endpoint` on a task of its own, for a `Drop` that cannot wait. Outside a runtime there
/// is nothing to run the close, and the endpoint is dropped as before.
fn close_detached(endpoint: Endpoint) {
    #[cfg(not(target_arch = "wasm32"))]
    if runtime::Handle::try_current().is_err() {
        return;
    }
    drop(task::spawn(async move {
        endpoint.close().await;
    }));
}

#[cfg(test)]
mod bounded_close_tests {
    use std::future;
    use std::time::Duration;

    use n0_future::time;
    use tokio::time::pause;

    use super::spawn_bounded_close;
    use crate::util::tuning::RENDEZVOUS_CLOSE;

    /// A close that never ends holds the sender of its receiver in a pending task. The end of a run
    /// waits for that receiver with no limit of its own, so the bound of the task must end the wait.
    #[test]
    fn a_close_that_never_ends_answers_its_receiver_at_the_bound() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn("habilis_network", "shed beacon");
            pause();
            let closed = spawn_bounded_close(RENDEZVOUS_CLOSE, future::pending());

            let answered = time::timeout(RENDEZVOUS_CLOSE + Duration::from_secs(1), closed).await;

            assert_eq!(answered, Ok(Ok(())), "no answer at the bound of the close");
        });
    }
}
