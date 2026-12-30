//! The two ends of a pair read the same kind of path again soon after each change (issue #127).
//!
//! The lower id offers a `WebRTC` session only while it reads no direct path, and the higher id
//! waits for that offer. When the lower id reads `Ip` and the higher id reads the relay with no
//! proof of a direct path, nobody offers. The pair leaves that row only when the two readings agree
//! again, and this test bounds how long that takes.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, Instant};

use habilis_network::iroh::EndpointId;
use habilis_network::membership::{
    self, Blocking, InspectTest, Membership, Messaging, PairReading, Request,
};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::{Lookup, Transport};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// The longest time that nobody offers. The measurement for the issue found no such time in samples
/// of 50 ms, so this leaves room for a slow host only.
const ROW_LIMIT: Duration = Duration::from_secs(5);

/// The time between two samples.
const SAMPLE: Duration = Duration::from_millis(50);

struct Member {
    nick: String,
    membership: Membership,
    _events: UnboundedReceiver<String>,
}

impl Member {
    async fn open(nick: &str, options: membership::JoinOptions) -> Self {
        let options = options.bind(Bind::Loopback).nick(Some(nick.to_owned()));
        let (sink, events) = membership::json_sink();
        let membership = membership::join(&options, sink)
            .await
            .expect("the member opens");
        Self {
            nick: nick.to_owned(),
            membership,
            _events: events,
        }
    }

    async fn id(&self) -> EndpointId {
        self.membership
            .request(|reply| Request::InspectTest(InspectTest::EndpointId { reply }))
            .await
            .expect("the loop runs")
    }

    /// What this member reads of `peer`, or `None` while it does not know the peer.
    async fn reading_of(&self, peer: &Self) -> Option<PairReading> {
        let peer = peer.nick.clone();
        self.membership
            .request(|reply| Request::InspectTest(InspectTest::PairReading { peer, reply }))
            .await
            .expect("the loop runs")
            .ok()
    }

    /// Blocks the IP paths to `peer`, or opens them again.
    async fn block_ip_to(&self, peer: &Self, is_blocked: bool) {
        let remote_ports = if is_blocked {
            peer.membership.node.bound_ports().to_vec()
        } else {
            Vec::new()
        };
        self.membership
            .request(|reply| {
                Request::Blocking(Blocking::BlockIpTo {
                    remote_ports,
                    reply,
                })
            })
            .await
            .expect("the loop runs");
    }

    async fn send_to(&self, peer: &Self) {
        let to = membership::parse_to(Some(&peer.nick)).expect("a nickname is a valid recipient");
        let body = membership::msg_body("one frame").expect("the body fits");
        self.membership
            .request(|reply| Request::Messaging(Messaging::Send { to, body, reply }))
            .await
            .expect("the loop runs")
            .expect("the frame is accepted");
    }
}

/// 2 members with each transport that know each other, the lower id first, and their relay.
async fn linked_pair() -> (Member, Member, impl Sized) {
    let (relay, server) = test_relay::spawn_plain().await.expect("a local relay");
    let on_local_relay = membership::JoinOptions::default()
        .lookup(vec![Lookup::Relay])
        .relay_urls(vec![relay.to_string()]);
    let with_every_transport = on_local_relay.transport(vec![
        Transport::Udp,
        Transport::WebRtc,
        Transport::Multihop,
        Transport::Relay,
    ]);
    let creator = Member::open("creator", with_every_transport).await;
    let mesh = creator.membership.node.mesh_id().to_string();
    let joiner = Member::open(
        "joiner",
        membership::JoinOptions::default().mesh(Some(mesh)),
    )
    .await;
    let (lower, higher) = if creator.id().await < joiner.id().await {
        (creator, joiner)
    } else {
        (joiner, creator)
    };
    time::timeout(Duration::from_secs(60), async {
        while lower.reading_of(&higher).await.is_none() || higher.reading_of(&lower).await.is_none()
        {
            time::sleep(SAMPLE).await;
        }
    })
    .await
    .expect("the members link");

    (lower, higher, server)
}

/// What the samples of one step saw.
#[derive(Debug, Default)]
struct Watched {
    /// The longest time in the row where nobody offers.
    longest_row: Duration,
    /// The last kind that each end read, the lower id first.
    last: (Option<String>, Option<String>),
}

/// Samples both ends for `span`. `row_began` goes from step to step, so that a time in the row that
/// crosses 2 steps counts as one.
async fn watch(
    (lower, higher): (&Member, &Member),
    span: Duration,
    row_began: &mut Option<Instant>,
) -> Watched {
    let started = Instant::now();
    let mut watched = Watched::default();
    while started.elapsed() < span {
        let (low, high) = tokio::join!(lower.reading_of(higher), higher.reading_of(lower));
        let low = low.expect("the lower id knows the higher id");
        let high = high.expect("the higher id knows the lower id");
        let nobody_offers = low.kind.as_deref() == Some("Ip")
            && !high.proven
            && matches!(high.kind.as_deref(), None | Some("Relay" | "None"));
        if nobody_offers {
            let began = *row_began.get_or_insert_with(Instant::now);
            watched.longest_row = watched.longest_row.max(began.elapsed());
        } else {
            *row_began = None;
        }
        watched.last = (low.kind, high.kind);
        time::sleep(SAMPLE).await;
    }
    watched
}

/// **A pair does not stay in the row where nobody offers a session**: not after the first link, not
/// while the IP path is gone at both ends, and not after it comes back.
#[test]
fn the_two_ends_of_a_pair_do_not_stay_on_readings_where_nobody_offers() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (lower, higher, _server) = linked_pair().await;

        // A send opens the connection that the path watcher of the lower id reads.
        tokio::join!(lower.send_to(&higher), higher.send_to(&lower));
        let pair = (&lower, &higher);
        let mut row_began = None;
        let linked = watch(pair, Duration::from_secs(6), &mut row_began).await;

        tokio::join!(
            lower.block_ip_to(&higher, true),
            higher.block_ip_to(&lower, true)
        );
        let lost = watch(pair, Duration::from_secs(12), &mut row_began).await;

        tokio::join!(
            lower.block_ip_to(&higher, false),
            higher.block_ip_to(&lower, false)
        );
        let back = watch(pair, Duration::from_secs(12), &mut row_began).await;

        let (left_lower, left_higher) = tokio::join!(
            lower.membership.node.leave(),
            higher.membership.node.leave()
        );
        left_lower.expect("the lower id leaves");
        left_higher.expect("the higher id leaves");

        assert_ne!(
            lost.last.0.as_deref(),
            Some("Ip"),
            "the block takes the IP path away, or the test shows nothing: {lost:?}"
        );
        for (step, watched) in [("linked", linked), ("lost", lost), ("back", back)] {
            assert!(
                watched.longest_row <= ROW_LIMIT,
                "nobody offered for {:?} in the step `{step}`: {watched:?}",
                watched.longest_row
            );
        }
    });
}

/// The watcher of a pair is at the lower id alone, so a reading gives its report there and nowhere else.
#[test]
fn a_reading_gives_the_report_of_the_watcher_at_the_lower_id_alone() {
    ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
        let (lower, higher, _server) = linked_pair().await;
        tokio::join!(lower.send_to(&higher), higher.send_to(&lower));
        time::timeout(Duration::from_secs(60), async {
            while lower
                .reading_of(&higher)
                .await
                .and_then(|reading| reading.watched)
                .as_deref()
                != Some("Ip")
            {
                time::sleep(SAMPLE).await;
            }
        })
        .await
        .expect("the watcher of the lower id reports the path");
        let higher_reads = higher.reading_of(&lower).await.expect("a known peer");
        assert_eq!(higher_reads.watched, None, "the higher id has no watcher");

        let (left_lower, left_higher) = tokio::join!(
            lower.membership.node.leave(),
            higher.membership.node.leave()
        );
        left_lower.expect("the lower id leaves");
        left_higher.expect("the higher id leaves");
    });
}
