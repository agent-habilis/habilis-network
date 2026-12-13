//! The split of the mesh topic, before anything reads a message.
//!
//! One task owns the topic receiver and reads it all the time, so that the work of the event loop
//! cannot make the topic lag. A mesh message goes to the event loop on a bounded queue that drops
//! the newest when it is full; a neighbor event, a lag or an error goes on a queue that does not
//! drop.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::{Stream, StreamExt as _};
use iroh::EndpointId;
use iroh_gossip::{
    Error as ApiError, Event, Gossip, GossipReceiver, GossipSender, JoinOptions, TopicId,
};
use tokio::sync::{mpsc, oneshot};

use crate::util::tuning::MESH_TOPIC_EVENTS_CAP;
use n0_future::task;

mod mesh_receiver;
mod route;
mod topic_item;

pub(crate) use mesh_receiver::MeshReceiver;
pub(crate) use route::Route;
pub(crate) use topic_item::TopicItem;

/// Join the mesh topic with a queue that outlasts a stall of the splitter.
///
/// The rendezvous takes no slot of the active view. It serves to let others in, and the node that
/// hosts it keeps its link for that (the view of the beacon is never empty), so a link that took
/// one of the G places would leave that node at G - 1 peers forever. A resubscribe names it
/// again, as the fresh topic knows nothing of the last one. Every member names it, so a joiner
/// that is linked to it holds G + 1 links until `release_rendezvous_if_due` lets the link go.
pub(crate) async fn subscribe_mesh(
    gossip: &Gossip,
    topic_id: TopicId,
    rendezvous: EndpointId,
    bootstrap: impl IntoIterator<Item = EndpointId>,
) -> Result<(GossipSender, GossipReceiver), ApiError> {
    let topic = gossip
        .subscribe_with_opts(
            topic_id,
            JoinOptions::with_bootstrap(bootstrap)
                .with_subscription_capacity(MESH_TOPIC_EVENTS_CAP),
        )
        .await?;
    let (sender, receiver) = topic.split();
    sender.uncounted_peers(vec![rendezvous]).await?;
    Ok((sender, receiver))
}

/// Where an item of the topic goes.
pub(crate) fn route(item: &TopicItem) -> Route {
    match item {
        Ok(Event::Received(_)) => Route::Data,
        Ok(Event::NeighborUp(_) | Event::NeighborDown(_) | Event::Lagged | _) | Err(_) => {
            Route::Control
        }
    }
}

/// Start the task that reads `stream`.
pub(crate) fn spawn_split<S>(stream: S) -> MeshReceiver<S>
where
    S: Stream<Item = TopicItem> + Unpin + Send + 'static,
{
    spawn_split_capped(stream, MESH_TOPIC_EVENTS_CAP)
}

/// [`spawn_split`] with the capacity of the data queue given.
pub(crate) fn spawn_split_capped<S>(stream: S, capacity: usize) -> MeshReceiver<S>
where
    S: Stream<Item = TopicItem> + Unpin + Send + 'static,
{
    // the gauge and the splitter share the high-water mark
    let high_water = Arc::new(AtomicUsize::new(0));
    let gauge = Arc::clone(&high_water);
    let (data_tx, data) = mpsc::channel(capacity);
    let (control_tx, control) = mpsc::unbounded_channel();
    let (dead_tx, dead) = oneshot::channel();
    task::spawn(async move {
        let mut stream = stream;
        let mut dropped = 0u64;
        loop {
            // A quiet topic has no next item to show that the reader is gone.
            let item = tokio::select! {
                item = stream.next() => item,
                () = control_tx.closed() => break,
            };
            let Some(item) = item else {
                break;
            };
            let delivered: bool = match route(&item) {
                Route::Control => control_tx.send(item).is_ok(),
                Route::Data => match data_tx.try_send(item) {
                    Ok(()) => {
                        gauge.fetch_max(capacity - data_tx.capacity(), Ordering::Relaxed);
                        true
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        dropped += 1;
                        // The first drop and then every 256th: a storm must not flood the log.
                        if dropped == 1 || dropped.is_multiple_of(256) {
                            tracing::warn!(
                                target: "habilis_network::gossip",
                                dropped,
                                "mesh message dropped: the queue to the event loop is full"
                            );
                        }
                        true
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => false,
                },
            };
            if !delivered {
                break;
            }
        }
        let _ = dead_tx.send(stream);
    });
    MeshReceiver {
        data,
        control: Some(control),
        dead: Some(dead),
        high_water,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use futures_util::StreamExt as _;
    use futures_util::stream::{self, BoxStream};
    use iroh_gossip::{DeliveryScope, Event};

    use super::{MeshReceiver, TopicItem, spawn_split};
    use crate::testing;

    use tokio::sync::mpsc;
    use tokio::time;
    type Mesh = MeshReceiver<BoxStream<'static, TopicItem>>;

    /// A topic that the test feeds by hand.
    fn topic() -> (
        mpsc::UnboundedSender<TopicItem>,
        BoxStream<'static, TopicItem>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        let events = stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
        .boxed();
        (tx, events)
    }

    fn message(content: Bytes) -> Event {
        Event::Received(testing::gossip_message(
            content,
            DeliveryScope::Neighbors,
            testing::endpoint_id(9),
        ))
    }

    fn numbered(index: usize) -> Bytes {
        let mut content = b"m".to_vec();
        content.extend_from_slice(&index.to_le_bytes());
        Bytes::from(content)
    }

    /// Wait until the splitter has queued a control event, or fail after 5 s. The loop has read
    /// nothing meanwhile, so the splitter read the whole topic before it.
    async fn control_queued(mesh: &Mesh) {
        let deadline = time::Instant::now() + Duration::from_secs(5);
        while mesh
            .control
            .as_ref()
            .is_none_or(mpsc::UnboundedReceiver::is_empty)
        {
            assert!(
                time::Instant::now() < deadline,
                "the splitter never reached the control event"
            );
            time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn next_within(mesh: &mut Mesh) -> Option<TopicItem> {
        time::timeout(Duration::from_secs(2), mesh.next())
            .await
            .expect("an event within 2 s")
    }

    /// A new subscription replaces the old one, and the old one must end at once.
    #[test]
    fn a_dropped_reader_ends_the_subscription_on_a_quiet_topic() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, events) = topic();

            drop(spawn_split(events));

            time::timeout(Duration::from_secs(2), tx.closed())
                .await
                .expect("the splitter drops the topic within 2 s");
        });
    }

    /// `Lagged` is forwarded, so that the loop logs it.
    #[test]
    fn a_lagged_event_is_forwarded() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, events) = topic();
            let mut mesh = spawn_split(events);

            tx.send(Ok(Event::Lagged)).expect("send");

            assert!(
                matches!(next_within(&mut mesh).await, Some(Ok(Event::Lagged))),
                "the loop sees the lag"
            );
        });
    }

    /// The end of the topic reaches the loop as `None`, and the receiver is handed back for the
    /// drain of what it buffered.
    #[test]
    fn the_end_of_the_topic_is_forwarded_and_the_receiver_comes_back() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, events) = topic();
            let mut mesh = spawn_split(events);

            tx.send(Ok(message(Bytes::from_static(b"last"))))
                .expect("send");
            drop(tx);

            assert!(
                matches!(next_within(&mut mesh).await, Some(Ok(Event::Received(_)))),
                "the end of the topic is forwarded and the receiver comes back"
            );
            assert!(next_within(&mut mesh).await.is_none(), "the topic ended");
            assert!(mesh.into_dead().is_some(), "the dead receiver comes back");
        });
    }

    /// A loop that is busy does not make the topic lag: the splitter reads past the mesh messages
    /// at once, so a control event sent after them reaches the loop first, and the mesh messages
    /// wait in order.
    #[test]
    fn a_busy_loop_does_not_stop_the_splitter_reading() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, events) = topic();
            let mut mesh = spawn_split(events);

            for index in 0..10 {
                tx.send(Ok(message(numbered(index)))).expect("send");
            }
            tx.send(Ok(Event::NeighborDown(testing::endpoint_id(7))))
                .expect("send");
            control_queued(&mesh).await;

            assert!(
                matches!(
                    next_within(&mut mesh).await,
                    Some(Ok(Event::NeighborDown(_)))
                ),
                "the control event overtakes the mesh messages that wait"
            );
            for index in 0..10 {
                let Some(Ok(Event::Received(forwarded))) = next_within(&mut mesh).await else {
                    panic!("a mesh message was lost");
                };
                assert_eq!(forwarded.content, numbered(index), "in order");
            }
        });
    }

    /// A storm of mesh messages beyond the queue: the splitter keeps reading, the newest mesh
    /// messages are dropped, and the control events (a `NeighborDown`) are never dropped and come
    /// first.
    #[test]
    fn a_storm_of_mesh_messages_drops_the_newest_and_keeps_the_control_events() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::util::tuning::MESH_TOPIC_EVENTS_CAP;

            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "mesh message dropped: the queue to the event loop is full",
            );

            let (tx, events) = topic();
            let mut mesh = spawn_split(events);
            let storm = MESH_TOPIC_EVENTS_CAP + 100;

            for index in 0..storm {
                tx.send(Ok(message(numbered(index)))).expect("send");
            }
            tx.send(Ok(Event::NeighborDown(testing::endpoint_id(7))))
                .expect("send");
            drop(tx);
            control_queued(&mesh).await;

            assert!(
                matches!(
                    next_within(&mut mesh).await,
                    Some(Ok(Event::NeighborDown(_)))
                ),
                "the control event comes first and was not dropped"
            );
            assert_eq!(
                mesh.high_water(),
                MESH_TOPIC_EVENTS_CAP,
                "the data queue was full at its peak"
            );
            let mut kept = Vec::new();
            while let Some(Ok(Event::Received(item))) = next_within(&mut mesh).await {
                kept.push(item.content);
            }
            assert_eq!(
                kept.len(),
                MESH_TOPIC_EVENTS_CAP,
                "the newest 100 mesh messages were dropped"
            );
            assert_eq!(kept.first(), Some(&numbered(0)), "oldest first");
        });
    }

    /// The end of the topic reaches the loop only after the mesh messages that were queued
    /// before it: none is lost behind the control channel.
    #[test]
    fn the_end_of_the_topic_comes_after_the_queued_mesh_messages() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, events) = topic();
            let mut mesh = spawn_split(events);

            for index in 0..3u8 {
                tx.send(Ok(message(numbered(usize::from(index)))))
                    .expect("send");
            }
            drop(tx);
            time::sleep(Duration::from_millis(100)).await;

            for index in 0..3u8 {
                let Some(Ok(Event::Received(item))) = next_within(&mut mesh).await else {
                    panic!("a queued mesh message was lost");
                };
                assert_eq!(
                    item.content,
                    numbered(usize::from(index)),
                    "the end of the topic comes after the queued mesh messages in order"
                );
            }
            assert!(next_within(&mut mesh).await.is_none(), "then the end");
        });
    }

    /// The heal arm asks for the dead receiver without waiting: a subscription that has not ended
    /// yields none, at once.
    #[test]
    fn into_dead_does_not_wait_for_a_subscription_that_has_not_ended() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (_tx, events) = topic();
            let mesh = spawn_split(events);

            assert!(mesh.into_dead().is_none(), "the stream has not ended");
        });
    }
}
