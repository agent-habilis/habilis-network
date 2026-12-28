//! A joiner that waits at a holder at its connection ceiling says so, and not that it has no path.
//! The holder is a real one behind the doors of local relays, the first of which is full. It drops
//! each knock after its door answered it, so that the joiner waits for as long as the test reads:
//! a holder that takes knocks lets 1 `Join` in each 15 s, and the joiner could be that one.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

mod filling_relay;

use std::sync::atomic::Ordering;
use std::time::Duration;

use habilis_network::membership::{self, Beacons, Inspect, Membership, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::Lookup;
use habilis_network::util::tuning::MIN_MAX_CONNECTIONS;
use serde_json::Value;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

/// How long the members have to form before the relay is full.
const FORM_DEADLINE: Duration = Duration::from_mins(1);

/// 10 s past the first reading of the cause, at 20 s, and so past the second one.
const WAIT: Duration = Duration::from_secs(30);

struct Member {
    membership: Membership,
    events: UnboundedReceiver<String>,
}

impl Member {
    async fn open(options: membership::JoinOptions) -> Self {
        let options = options.max_connections(MIN_MAX_CONNECTIONS);
        let (sink, events) = membership::json_sink();
        let membership = membership::join(&options, sink)
            .await
            .expect("open a member");
        Self { membership, events }
    }

    fn mesh(&self) -> String {
        self.membership.node.mesh_id().to_string()
    }

    async fn roster_size(&self) -> usize {
        self.membership
            .request(|reply| Request::Inspect(Inspect::PeerCount { reply }))
            .await
            .expect("the loop answers")
    }

    async fn drop_knocks(&self) {
        self.membership
            .request(|reply| Request::Beacons(Beacons::DropKnocks { reply }))
            .await
            .expect("the loop answers");
    }

    /// The causes of a stalled join that it says in the next `window`.
    async fn causes_within(&mut self, window: Duration) -> Vec<String> {
        let mut causes = Vec::new();
        let _ = time::timeout(window, async {
            while let Some(event) = self.events.recv().await {
                let event: Value = serde_json::from_str(&event).expect("an event is JSON");
                if event["kind"] == "join_stalled" {
                    causes.extend(event["cause"].as_str().map(str::to_owned));
                }
            }
        })
        .await;
        causes
    }

    async fn leave(self) {
        let _ = self.membership.node.leave().await;
    }
}

fn base(nick: &str) -> membership::JoinOptions {
    membership::JoinOptions::default()
        .bind(Bind::Loopback)
        .nick(Some(nick.to_owned()))
}

#[test]
fn a_joiner_that_waits_at_a_full_holder_reads_holder_full() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        habilis_network_test_tracing::allow_warn("iroh::net_report::reportgen", "probe failed");
        habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Failed to connect to relay server",
        );
        habilis_network_test_tracing::allow_warn("iroh_relay::server::http_server", "relay full");

        let (first, _first_server, full) = filling_relay::spawn_relay_that_fills().await;
        let (second, _second_server) = test_relay::spawn_plain().await.expect("local relay");
        let ladder = vec![first.to_string(), second.to_string()];
        let created = base("creator").lookup(vec![Lookup::Relay]);
        let creator = Member::open(created.relay_urls(ladder)).await;
        let mesh = creator.mesh();
        let mut others = Vec::new();
        for index in 0..MIN_MAX_CONNECTIONS {
            let nick = format!("member{index}");
            others.push(Member::open(base(&nick).mesh(Some(mesh.clone()))).await);
        }
        let size = others.len() + 1;
        time::timeout(FORM_DEADLINE, async {
            while creator.roster_size().await != size {
                time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .expect("the mesh forms");
        creator.drop_knocks().await;
        full.store(true, Ordering::SeqCst);

        let mut late = Member::open(base("late").mesh(Some(mesh))).await;
        let said = late.causes_within(WAIT).await;

        assert_eq!(said, ["holder_full"], "the joiner of a full holder");
        late.leave().await;
        for other in others {
            other.leave().await;
        }
        creator.leave().await;
    });
}
