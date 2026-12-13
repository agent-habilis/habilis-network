//! The bytes of the iroh-gossip messages, control and data, from the metrics of the gossip actor.
//! The counters are totals since the actor started, so the census keeps the last reading and
//! reports the difference.

use iroh_gossip::Metrics;

/// The gossip messages at one moment, or the difference of two readings.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(crate) struct GossipMsgs {
    /// The bytes of the control and of the data messages, in and out.
    pub(crate) ctrl_out: u64,
    pub(crate) data_out: u64,
    pub(crate) ctrl_in: u64,
    pub(crate) data_in: u64,
}

impl GossipMsgs {
    /// The counters of `metrics` now.
    pub(crate) fn read(metrics: &Metrics) -> Self {
        Self {
            ctrl_out: metrics.msgs_ctrl_sent_size.get(),
            data_out: metrics.msgs_data_sent_size.get(),
            ctrl_in: metrics.msgs_ctrl_recv_size.get(),
            data_in: metrics.msgs_data_recv_size.get(),
        }
    }

    /// The counts since `earlier`, field by field. Zero, not a wrap, if a field went back.
    pub(crate) fn since(self, earlier: Self) -> Self {
        Self {
            ctrl_out: self.ctrl_out.saturating_sub(earlier.ctrl_out),
            data_out: self.data_out.saturating_sub(earlier.data_out),
            ctrl_in: self.ctrl_in.saturating_sub(earlier.ctrl_in),
            data_in: self.data_in.saturating_sub(earlier.data_in),
        }
    }
}

/// What the gossip actor counted since the reading in `mark`, which becomes the new reading. The
/// mark belongs to the loop that owns the actor behind `metrics`. The first call, with no mark,
/// covers the time since the actor started.
pub(crate) fn gossip_msgs_delta(mark: &mut Option<GossipMsgs>, metrics: &Metrics) -> GossipMsgs {
    let now = GossipMsgs::read(metrics);
    let earlier = mark.replace(now).unwrap_or_default();
    now.since(earlier)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use iroh::endpoint::presets;
    use iroh::protocol::Router;
    use iroh_gossip as proto;
    use iroh_gossip::{ALPN as GOSSIP_ALPN, Event, Gossip};
    use n0_future::StreamExt as _;
    use tokio::time;

    use super::GossipMsgs;
    use crate::lookup;

    #[test]
    fn the_difference_of_two_readings_saturates() {
        let earlier = GossipMsgs {
            data_out: 90,
            ctrl_in: 7,
            ..GossipMsgs::default()
        };
        let later = GossipMsgs {
            data_out: 120,
            ..GossipMsgs::default()
        };
        let delta = later.since(earlier);
        assert_eq!(
            (delta.data_out, delta.ctrl_in),
            (30, 0),
            "no wrap below zero"
        );
    }

    /// A broadcast between two real gossip nodes shows in the metrics of both: data messages out
    /// of the sender and into the receiver, and the join as control messages.
    #[test]
    fn a_broadcast_between_two_nodes_shows_in_the_message_counters() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let bind = || async {
                    iroh::Endpoint::builder(presets::Minimal)
                        .relay_mode(iroh::RelayMode::Disabled)
                        .bind()
                        .await
                        .expect("bind a loopback endpoint")
                };
                let (first, second) = (bind().await, bind().await);
                let (go_first, go_second) = (
                    Gossip::builder().spawn(first.clone()),
                    Gossip::builder().spawn(second.clone()),
                );
                let builder_first = Router::builder(first.clone());
                let router_first = builder_first.accept(GOSSIP_ALPN, go_first.clone()).spawn();
                let builder_second = Router::builder(second.clone());
                let router_second = builder_second
                    .accept(GOSSIP_ALPN, go_second.clone())
                    .spawn();
                lookup::add_peer_addr(&lookup::address_book(&second), first.addr());
                lookup::add_peer_addr(&lookup::address_book(&first), second.addr());

                let topic = proto::TopicId::from_bytes([3u8; 32]);
                let first_topic = go_first.subscribe(topic, vec![]).await.expect("subscribe");
                let mut second_topic = go_second
                    .subscribe_and_join(topic, vec![first.id()])
                    .await
                    .expect("join the first node");
                let (sink, _stream) = first_topic.split();
                let payload = bytes::Bytes::from(vec![9u8; 300]);
                sink.broadcast(payload.clone()).await.expect("broadcast");
                time::timeout(Duration::from_secs(10), async {
                    while let Some(event) = second_topic.next().await {
                        if let Ok(Event::Received(message)) = event {
                            assert_eq!(
                                message.content, payload,
                                "the receiver got the bytes that were broadcast"
                            );
                            return;
                        }
                    }
                })
                .await
                .expect("the payload arrives");

                let sent = GossipMsgs::read(go_first.metrics());
                let got = GossipMsgs::read(go_second.metrics());
                assert!(
                    sent.data_out >= 304,
                    "its bytes hold the payload: {}",
                    sent.data_out
                );
                assert!(
                    got.data_in >= 304,
                    "the data bytes in cover the payload: {}",
                    got.data_in
                );
                assert!(got.ctrl_out > 0, "the joiner sent control messages");
                assert!(sent.ctrl_in > 0, "and the first node read them");
                let _ = Arc::clone(go_first.metrics());

                router_first.shutdown().await.expect("shutdown");
                router_second.shutdown().await.expect("shutdown");
            },
        );
    }
}
