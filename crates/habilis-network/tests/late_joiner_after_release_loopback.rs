//! A joiner that arrives after the mesh formed. It must learn the members, and the members must
//! learn the joiner, before the 90 s plumtree dedup window ends. A delivery that waits for that
//! window is a failure.
//!
//! Six members on a local relay, the default transport list. Then a seventh member joins.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use habilis_network::membership::{self, Inspect, Membership, Request};
use habilis_network::net::Bind;
use habilis_network::protocol::Lookup;

use habilis_network::net::test_relay;
use tokio::time;
const OLD_MEMBERS: usize = 6;
const FORMATION_DEADLINE: Duration = Duration::from_mins(2);
/// Less than the 90 s dedup window: a delivery that waited for it is a failure.
const LATE_JOINER_DEADLINE: Duration = Duration::from_mins(1);

fn logs() -> String {
    habilis_network_test_tracing::captured_logs()
}

async fn open(nick: &str, options: membership::JoinOptions) -> Membership {
    let (sink, _events) = membership::json_sink();
    let options = options.nick(Some(nick.to_owned()));
    membership::join(&options, sink)
        .await
        .expect("open a member")
}

/// The nicknames of the live peers in the roster of a member.
async fn roster(member: &Membership) -> Vec<String> {
    let json = member
        .request(|reply| Request::Inspect(Inspect::Peers { reply }))
        .await
        .unwrap_or_default();
    let roster: Option<serde_json::Value> = serde_json::from_str(&json).ok();
    roster
        .and_then(|roster| {
            roster["peers"].as_array().map(|peers| {
                let live = peers
                    .iter()
                    .filter(|peer| peer["quiet"] != serde_json::Value::Bool(true));
                live.filter_map(|peer| peer["nickname"].as_str().map(str::to_owned))
                    .collect()
            })
        })
        .unwrap_or_default()
}

fn release_lines() -> String {
    let text = logs();
    let lines: Vec<_> = text
        .lines()
        .filter(|line| line.contains("rendezvous"))
        .collect();
    lines.join("\n")
}

#[test]
fn a_joiner_after_the_mesh_formed_meets_all_members() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");

        // The relay can report that another endpoint connected with the same endpoint id. Measured
        // cause: 2 or more members re-claim the rendezvous within a few ms after its holder
        // left, the rival check sheds all but the lowest id in 0.36 to 0.39 s (4 of 5 double
        // claims, 16 members), and this WARN is the trace of that overlap. A claim race at
        // formation (a holder that is bound and not serving yet answers the probe with a refusal)
        // is by the code, and not seen in this test.
        habilis_network_test_tracing::allow_warn(
            "iroh::socket::transports::relay::actor",
            "Another endpoint connected with the same endpoint id",
        );
        let creator_options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .lookup(vec![Lookup::Relay])
            .relay_urls(vec![relay.to_string()]);
        let creator = open("member-00", creator_options).await;
        let beacon_wait = Instant::now();
        while !logs().contains("beacon role active") {
            assert!(
                beacon_wait.elapsed() < Duration::from_mins(1),
                "the creator never claimed the beacon"
            );
            time::sleep(Duration::from_millis(250)).await;
        }
        let mesh = creator.node.mesh_id().to_string();
        let mut members = vec![creator];
        for index in 1..OLD_MEMBERS {
            members.push(
                open(
                    &format!("member-{index:02}"),
                    membership::JoinOptions::default()
                        .bind(Bind::Loopback)
                        .mesh(Some(mesh.clone())),
                )
                .await,
            );
            time::sleep(Duration::from_millis(500)).await;
        }

        let formation = Instant::now();
        loop {
            let mut full = true;
            for member in &members {
                full &= roster(member).await.len() == OLD_MEMBERS - 1;
            }
            if full {
                break;
            }
            assert!(
                formation.elapsed() < FORMATION_DEADLINE,
                "the old mesh never formed\n{}",
                release_lines()
            );
            time::sleep(Duration::from_millis(250)).await;
        }

        let late = open(
            "member-late",
            membership::JoinOptions::default()
                .bind(Bind::Loopback)
                .mesh(Some(mesh)),
        )
        .await;
        let started = Instant::now();
        let mut old_learned: BTreeMap<usize, Duration> = BTreeMap::new();
        let mut late_learned_all = None;
        while started.elapsed() < LATE_JOINER_DEADLINE
            && (old_learned.len() < OLD_MEMBERS || late_learned_all.is_none())
        {
            let indexed: Vec<(usize, &Membership)> = members.iter().enumerate().collect();
            for (index, member) in indexed {
                if !old_learned.contains_key(&index)
                    && roster(member)
                        .await
                        .iter()
                        .any(|nick| nick == "member-late")
                {
                    old_learned.insert(index, started.elapsed());
                }
            }
            if late_learned_all.is_none() && roster(&late).await.len() >= OLD_MEMBERS {
                late_learned_all = Some(started.elapsed());
            }
            time::sleep(Duration::from_millis(250)).await;
        }

        eprintln!("old members that learned the joiner, after the join: {old_learned:?}");
        eprintln!("the joiner learned all {OLD_MEMBERS} members after: {late_learned_all:?}");
        assert!(
            old_learned.len() == OLD_MEMBERS,
            "only {} of {OLD_MEMBERS} old members learned the joiner inside \
         {LATE_JOINER_DEADLINE:?}: {old_learned:?}\n{}",
            old_learned.len(),
            release_lines()
        );
        assert!(
            late_learned_all.is_some(),
            "the joiner did not learn all {OLD_MEMBERS} members inside {LATE_JOINER_DEADLINE:?}\n{}",
            release_lines()
        );
        members.push(late);
        for member in members {
            let _ = member.node.leave().await;
        }
    });
}
