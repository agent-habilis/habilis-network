//! Two members of a `WebRTC`-only mesh on one computer: the snapshot says that the far end of the
//! session is this computer.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, Instant};

use habilis_network::membership::{self, Inspect, Membership, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::topology::{PathLabel, PathPlace};
use tokio::time;

/// Long enough for two members to meet through a local relay and open a session.
const DEADLINE: Duration = Duration::from_secs(60);

async fn open(nick: &str, options: membership::JoinOptions) -> Membership {
    let (sink, _events) = membership::json_sink();
    let options = options.nick(Some(nick.to_owned()));
    membership::join(&options, sink)
        .await
        .expect("open a member")
}

/// The place of each `webrtc` path in the snapshot of `member`.
async fn webrtc_places(member: &Membership) -> Vec<Option<PathPlace>> {
    let reading = member
        .request(|reply| Request::Inspect(Inspect::Topology { reply }))
        .await;
    let peers = reading.map(|snapshot| snapshot.peers).unwrap_or_default();
    let open = peers.into_iter().flat_map(|peer| peer.paths);
    let sessions = open.filter(|path| path.path == PathLabel::Webrtc);
    sessions.map(|path| path.place).collect()
}

#[test]
fn a_webrtc_session_between_two_members_of_one_computer_is_local() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let creator_options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .lookup(vec![Lookup::Relay])
            .transport(vec![Transport::WebRtc]);
        let creator_options = creator_options.relay_urls(vec![relay.to_string()]);
        let creator = open("ann", creator_options).await;
        let mesh = creator.node.mesh_id().to_string();
        let joiner_options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .mesh(Some(mesh));
        let joiner = open("ben", joiner_options).await;

        let started = Instant::now();
        loop {
            let places = webrtc_places(&joiner).await;
            if !places.is_empty() && places.iter().all(|place| *place == Some(PathPlace::Local)) {
                break;
            }
            assert!(
                started.elapsed() < DEADLINE,
                "no webrtc path read local: {places:?}"
            );
            time::sleep(Duration::from_millis(100)).await;
        }

        let _ = joiner.node.leave().await;
        let _ = creator.node.leave().await;
    });
}
