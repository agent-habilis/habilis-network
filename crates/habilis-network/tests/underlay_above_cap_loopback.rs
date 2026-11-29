//! The sessions of the multihop underlay do not churn when a node knows more members than its cap.
//!
//! Ten members without `udp`, and the minimum `max_connections` of 8, so the cap of every underlay
//! is 8 and every member knows nine others. The underlay of a node without `udp` wants a session
//! to each known member. A session of the underlay is a route edge, so its table refuses a newcomer
//! at the cap and evicts nobody; when it evicted, the evicted member was dialed again and the
//! sessions swung (measured on c4e507c: 1, 2 and 2 evictions in the three windows, with a cap of 2
//! on 4 members). The test counts the evictions in three windows of a minute, after the mesh has
//! settled, and expects none in the last one, and the same number of sessions in the last two
//! windows. It counts the evictions whose cause is `a session` or `a connection`: a new session or
//! a new connection that takes the unit of another one is the rotation of the pool (the least
//! recently used goes). It does not count the cause `a gossip neighbor`: a gossip neighbor is never
//! evicted and takes the unit of a session, which is the designed order of the ceiling
//! (`ceiling.rs`, module doc). The evidence is a pair of runs, one that passes with such an eviction
//! in its last window and one that fails with the cause `a session`.
//!
//! It does not assert that every member holds a session: a cap of 8 on 10 members can leave a node
//! whose partners are all full with none, and above the cap a pair routes through others. The rule
//! promises no eviction and a stable count, and the test asserts that.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, Instant};

use habilis_network::membership::{self, Inspect, Membership, Request, Routing};
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::util::tuning::MIN_MAX_CONNECTIONS;

use habilis_network::net::test_relay;
use tokio::time;
const MEMBERS: usize = 10;
const CAP: usize = MIN_MAX_CONNECTIONS;
const MESH_DEADLINE: Duration = Duration::from_mins(3);
const SETTLE: Duration = Duration::from_secs(30);
const WINDOW: Duration = Duration::from_mins(1);
const WINDOWS: usize = 3;
const EVICTION: &str = "evicting a session at the ceiling";
/// The causes that the product prints (`SignalAdmission::note_success` and `note_connection`) when a
/// new session or a new connection takes the unit of another one: the rotation of the pool that
/// this test forbids.
const ROTATION: [&str; 2] = [r#"cause="a session""#, r#"cause="a connection""#];
/// The cause of the designed order, which the test does not count: a gossip neighbor is never
/// evicted and takes the unit of a session (`ceiling.rs`, module doc). Measured: a run whose last
/// window held one eviction of this cause passes, and a run whose last window held one of the cause
/// `a session` fails.
const DESIGNED: &str = r#"cause="a gossip neighbor""#;

/// Whether the line names a cause of the rotation.
fn has_rotation_cause(line: &str) -> bool {
    ROTATION.iter().any(|cause| line.contains(cause))
}

/// The evictions of the log that this test forbids: the line of the eviction and its cause on the
/// same line.
fn rotation_evictions(log: &str) -> usize {
    let evictions = log.lines().filter(|line| line.contains(EVICTION));
    evictions.filter(|line| has_rotation_cause(line)).count()
}

/// The eviction lines whose cause is neither a rotation nor the designed one. A product that renames
/// a cause would make the count above blind, and this count turns the test red instead.
fn unknown_causes(log: &str) -> usize {
    let evictions = log.lines().filter(|line| line.contains(EVICTION));
    evictions
        .filter(|line| !has_rotation_cause(line) && !line.contains(DESIGNED))
        .count()
}

fn evictions() -> usize {
    rotation_evictions(&habilis_network_test_tracing::captured_logs())
}

#[cfg(test)]
mod counting {
    use super::{rotation_evictions, unknown_causes};

    /// The line of the late eviction of a measured run: a gossip neighbor took the unit of a
    /// session, which is the designed order of the ceiling.
    const NEIGHBOR: &str = r#"2026-11-29T20:48:07.647962Z  INFO habilis_network::transport: evicting a session at the ceiling victim=4f1bdd0142 newcomers=9f2b9664d0 local=95350ed39b cause="a gossip neighbor""#;

    /// The line of the late eviction of the rotation: a new session took the unit of another one.
    const SESSION: &str = r#"2026-11-29T17:42:48.259636Z  INFO habilis_network::transport: evicting a session at the ceiling victim=dbc1bc6915 newcomers=4586d686fd local=f268db587d cause="a session""#;

    /// The cause that the product prints for a new connection, built from the line above.
    fn connection() -> String {
        SESSION.replace("a session\"", "a connection\"")
    }

    #[test]
    fn an_eviction_for_a_gossip_neighbor_is_not_counted() {
        assert_eq!(
            rotation_evictions(NEIGHBOR),
            0,
            "a gossip neighbor takes the unit of a session by the designed order: not counted"
        );
    }

    #[test]
    fn an_eviction_for_a_new_session_is_counted() {
        assert_eq!(
            rotation_evictions(SESSION),
            1,
            "a new session that takes the unit of another one is the rotation: counted"
        );
    }

    #[test]
    fn an_eviction_for_a_new_connection_is_counted() {
        assert_eq!(
            rotation_evictions(&connection()),
            1,
            "a new connection follows the same rule of the cache as a new session: counted"
        );
    }

    #[test]
    fn a_cause_that_the_test_does_not_know_is_reported() {
        let renamed = SESSION.replace("a session\"", "a new session\"");
        assert_eq!(
            unknown_causes(&renamed),
            1,
            "a renamed cause is not a known one"
        );
        assert_eq!(
            unknown_causes(&format!("{NEIGHBOR}\n{SESSION}\n{}\n", connection())),
            0,
            "the causes that the product prints are all known"
        );
    }

    #[test]
    fn only_the_lines_of_the_rotation_are_counted_in_a_log_of_both() {
        let log = format!("{NEIGHBOR}\n{SESSION}\n{NEIGHBOR}\n{}\n", connection());
        assert_eq!(
            rotation_evictions(&log),
            2,
            "2 of the 4 lines have the cause of the rotation"
        );
    }
}

async fn roster_len(member: &Membership) -> usize {
    let json = member
        .request(|reply| Request::Inspect(Inspect::Peers { reply }))
        .await
        .unwrap_or_default();
    let roster: Option<serde_json::Value> = serde_json::from_str(&json).ok();
    roster
        .and_then(|roster| roster["peers"].as_array().map(Vec::len))
        .unwrap_or(0)
}

async fn underlay_sessions(member: &Membership) -> usize {
    member
        .request(|reply| Request::Routing(Routing::UnderlaySessions { reply }))
        .await
        .expect("the loop answers")
}

async fn sessions_of_all(members: &[Membership]) -> Vec<usize> {
    let mut counts = Vec::new();
    for member in members {
        counts.push(underlay_sessions(member).await);
    }
    counts
}

#[test]
fn a_node_above_its_cap_does_not_rotate_its_sessions_in_steady_state() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let (first_sink, _first_events) = membership::json_sink();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some("m0".to_owned()))
            .lookup(vec![Lookup::Relay]);
        let relay_urls = vec![relay.to_string()];
        let options = options
            .transport(vec![
                Transport::WebRtc,
                Transport::Multihop,
                Transport::Relay,
            ])
            .relay_urls(relay_urls)
            .max_connections(CAP);
        let creator: Membership = membership::join(&options, first_sink)
            .await
            .expect("open the first member");
        let mesh = creator.node.mesh_id().to_string();
        let mut members = vec![creator];
        let mut sinks = Vec::new();
        for index in 1..MEMBERS {
            let (sink, events) = membership::json_sink();
            sinks.push(events);
            let member_options: membership::JoinOptions = membership::JoinOptions::default()
                .bind(Bind::Loopback)
                .nick(Some(format!("m{index}")))
                .mesh(Some(mesh.clone()));
            let member_options = member_options.max_connections(CAP);
            members.push(
                membership::join(&member_options, sink)
                    .await
                    .expect("open a member"),
            );
        }

        let meshing = Instant::now();
        'mesh: loop {
            for member in &members {
                if roster_len(member).await != MEMBERS - 1 {
                    assert!(
                        meshing.elapsed() < MESH_DEADLINE,
                        "the members never saw each other"
                    );
                    time::sleep(Duration::from_millis(500)).await;
                    continue 'mesh;
                }
            }
            break;
        }
        time::sleep(SETTLE).await;

        let mut per_window = Vec::new();
        let mut totals = Vec::new();
        for window in 0..WINDOWS {
            let before = evictions();
            time::sleep(WINDOW).await;
            let sessions = sessions_of_all(&members).await;
            let count = evictions() - before;
            eprintln!(
                "WINDOW {window}: {count} evictions, underlay sessions per member {sessions:?}"
            );
            per_window.push(count);
            let total: usize = sessions.iter().sum();
            totals.push(total);
        }
        for member in members {
            let _ = member.node.leave().await;
        }
        assert_eq!(
            totals[WINDOWS - 1],
            totals[WINDOWS - 2],
            "the sessions still swung between the last two windows (sums per window: {totals:?})"
        );
        assert_eq!(
            per_window.last().copied(),
            Some(0),
            "a new session or connection still took the unit of another in the last minute (evictions per minute: {per_window:?})"
        );
        assert_eq!(
            unknown_causes(&habilis_network_test_tracing::captured_logs()),
            0,
            "an eviction line has a cause that this test does not know: the count would be blind"
        );
    });
}
