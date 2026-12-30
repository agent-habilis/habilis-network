//! A `WebRTC`-only mesh larger than the direct-peer ceiling must still give
//! every member the full roster.
//!
//! Each node holds at most `MAX_CONNECTIONS` (16) sessions. The rendezvous
//! session used to count as one of them, and the rendezvous pseudo-node
//! accepted only 16 sessions itself and never let one go. The first 16 joiners
//! therefore filled the rendezvous, and every later joiner stayed alone with
//! an empty roster.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{self, Inspect, Membership, Request};
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};

use habilis_network::net::test_relay;
use std::process::{Child, Command, Stdio};
use std::{env, fs, io};
use tokio::{sync, task, time};
/// One more than `MAX_CONNECTIONS + 1`, so that a node cannot hold a session
/// to every other member and still keep one for the rendezvous.
const MEMBERS: usize = 18;
const FORMATION_DEADLINE: Duration = Duration::from_mins(2);
/// The limit of the sessions that the members offer until each one has the full roster, for each pair of the mesh. Both
/// ends of a pair can offer, and a round that fails is offered again. Fewer offers than members means that the log line
/// that the test counts has another text.
const OFFERS_PER_PAIR: usize = 6;

/// The test binary runs [`CRASH_TEST`] again, in a process of its own, with the mesh to join in this variable.
const MESH_OF_THE_CHILD: &str = "HABILIS_TEST_MESH_OF_THE_CHILD";
const CRASH_TEST: &str = "a_joiner_after_a_crash_still_gets_the_full_roster";

/// A member in a process of its own. Its end is a crash: the process is killed, so it says nothing to the others.
struct MemberProcess(Child);

impl MemberProcess {
    fn start(mesh: &str) -> Self {
        let mut command = Command::new(env::current_exe().expect("the test binary"));
        command
            .args(["--exact", CRASH_TEST, "--nocapture", "--test-threads=1"])
            .env(MESH_OF_THE_CHILD, mesh)
            .stdin(Stdio::piped())
            .stdout(Stdio::null());
        Self(command.spawn().expect("run the test binary"))
    }

    /// The process of the child: a member of `mesh` until its input ends, so it does not outlive the test.
    async fn run(mesh: String) {
        let options = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .mesh(Some(mesh));
        let _member = open("member-that-crashes", options).await;
        let _ = task::block_in_place(|| io::stdin().read_line(&mut String::new()));
    }
}

impl Drop for MemberProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The tests share one log buffer, and a test counts lines in it, so a second test that runs at
/// the same time adds its own lines to the count.
fn serial() -> &'static sync::Mutex<()> {
    static SERIAL: OnceLock<sync::Mutex<()>> = OnceLock::new();
    SERIAL.get_or_init(|| sync::Mutex::new(()))
}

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

async fn roster_len(member: &Membership) -> usize {
    let json = member
        .request(|reply| Request::Inspect(Inspect::Peers { reply }))
        .await
        .unwrap_or_default();
    let decoded: Option<serde_json::Value> = serde_json::from_str(&json).ok();
    decoded
        .and_then(|roster| {
            // A swept peer stays in the roster as quiet, so count the live ones.
            roster["peers"].as_array().map(|peers| {
                peers
                    .iter()
                    .filter(|peer| peer["quiet"] != serde_json::Value::Bool(true))
                    .count()
            })
        })
        .unwrap_or(0)
}

/// A creator that hosts the rendezvous and `count - 1` joiners on one
/// `WebRTC`-only mesh over a local relay, as live members.
async fn start_group(relay: &RelayUrl, count: usize) -> Vec<Membership> {
    let relay_urls = vec![relay.to_string()];
    let creator_options: membership::JoinOptions = membership::JoinOptions::default()
        .bind(Bind::Loopback)
        .lookup(vec![Lookup::Relay])
        .transport(vec![Transport::WebRtc])
        .relay_urls(relay_urls);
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
    for index in 1..count {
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
    members
}

/// Every member leaves, the first one last. The first member holds the rendezvous. If it left
/// first, the members that remain would all claim the rendezvous at once: two of them can claim
/// it a few milliseconds apart, and the relay then logs a WARN for the connection that it
/// replaced. That overlap is the contest the beacon resolves by design, and no test here is
/// about it.
async fn leave_all(mut members: Vec<Membership>) {
    members.reverse();
    for member in members {
        let _ = member.node.leave().await;
    }
}

/// The roster size of every member, once all hold `peers` or the deadline ends.
async fn rosters_until(members: &[Membership], peers: usize, deadline: Duration) -> Vec<usize> {
    let started = Instant::now();
    let mut rosters = Vec::new();
    while started.elapsed() < deadline {
        rosters.clear();
        for member in members {
            rosters.push(roster_len(member).await);
        }
        if rosters.iter().all(|len| *len == peers) {
            break;
        }
        time::sleep(Duration::from_secs(1)).await;
    }
    rosters
}

#[test]
fn every_member_of_a_webrtc_only_mesh_past_the_ceiling_gets_the_full_roster() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug",
    );
    habilis_network_test_tracing::run_multi_thread(guard, 8, async {
        let _serial = serial().lock().await;
        habilis_network_test_tracing::clear_captured_logs();

        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let members = start_group(&relay, MEMBERS).await;

        let rosters = rosters_until(&members, MEMBERS - 1, FORMATION_DEADLINE).await;
        let text = logs();
        let offers: usize = text
            .lines()
            .filter(|line| line.contains("offer round started"))
            .count();

        leave_all(members).await;
        let lines: Vec<_> = text
            .lines()
            .filter(|line| {
                ["direct-peer cap", "refused a signal offer", "evicted"]
                    .iter()
                    .any(|needle| line.contains(needle))
            })
            .take(60)
            .collect();
        let trace = lines.join("\n");
        assert!(
            rosters.iter().all(|len| *len == MEMBERS - 1),
            "every roster must hold {} peers; roster sizes by member: {rosters:?}\n{trace}",
            MEMBERS - 1
        );
        let pairs = MEMBERS * (MEMBERS - 1) / 2;
        assert!(
            (MEMBERS..=OFFERS_PER_PAIR * pairs).contains(&offers),
            "{offers} offers for {pairs} pairs: a session at the ceiling must not be offered again and again"
        );
    });
}

/// A crash is the case that puts every member back on the rendezvous: the
/// sweep removes the silent member, and each member that had let go of the
/// rendezvous owes it one return. The rendezvous has 16 slots, so the return
/// must end: the members that came back must let go again, or a joiner that
/// arrives after the crash finds the rendezvous full and the mesh is closed to
/// it, as it was before members let go at all.
#[test]
fn a_joiner_after_a_crash_still_gets_the_full_roster() {
    let guard = habilis_network_test_tracing::init_capturing(
        "habilis_network=info,habilis_network::transport=debug",
    );
    if let Ok(mesh) = env::var(MESH_OF_THE_CHILD) {
        habilis_network_test_tracing::run_multi_thread(guard, 2, MemberProcess::run(mesh));
        return;
    }
    habilis_network_test_tracing::run_multi_thread(guard, 8, async {
        let _serial = serial().lock().await;
        habilis_network_test_tracing::clear_captured_logs();

        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let mut members = start_group(&relay, MEMBERS - 1).await;
        let mesh = members[0].node.mesh_id().to_string();
        let doomed = MemberProcess::start(&mesh);
        let rosters = rosters_until(&members, MEMBERS - 1, FORMATION_DEADLINE).await;
        assert!(
            rosters.iter().all(|len| *len == MEMBERS - 1),
            "the mesh never formed: {rosters:?}"
        );
        let visits_before = rendezvous_visits();

        tracing::info!(target: "habilis_network::test", "member crashed");
        drop(doomed);
        let swept = rosters_until(&members, MEMBERS - 2, Duration::from_mins(4)).await;
        assert!(
            swept.iter().all(|len| *len == MEMBERS - 2),
            "the sweep never removed the crashed member: {swept:?}"
        );

        // The sweep sends the members that let go of the rendezvous back to it. A
        // member at its own 16 sessions has no slot for the visit, so some come
        // back and some do not. Every one that came back must let go again, by its
        // own release or because the beacon dropped it from a full view.
        let started = Instant::now();
        loop {
            let visits = rendezvous_visits() - visits_before;
            let holders = rendezvous_holders(&logs());
            if visits >= 1 && holders == 0 {
                break;
            }
            if started.elapsed() >= Duration::from_mins(3) {
                dump_logs();
            }
            assert!(
                started.elapsed() < Duration::from_mins(3),
                "{visits} members came back to the rendezvous after the crash and {holders} still \
             hold it\n{}\n{}",
                holder_report(&logs()),
                come_back_trace()
            );
            time::sleep(Duration::from_secs(1)).await;
        }

        members.push(
            open(
                "late-joiner",
                membership::JoinOptions::default()
                    .bind(Bind::Loopback)
                    .mesh(Some(mesh)),
            )
            .await,
        );
        let joined = rosters_until(&members, MEMBERS - 1, Duration::from_mins(2)).await;

        let trace = come_back_trace();
        dump_logs();
        leave_all(members).await;
        assert!(
            joined.iter().all(|len| *len == MEMBERS - 1),
            "a joiner after the crash must see everyone; roster sizes: {joined:?}\n{trace}"
        );
    });
}

/// The whole log, written to the file that `HABILIS_TEST_LOG_DUMP` names, if set.
fn dump_logs() {
    if let Ok(path) = env::var("HABILIS_TEST_LOG_DUMP") {
        let _ = fs::write(path, logs());
    }
}

/// How many times a member has linked to the rendezvous, in this run.
fn rendezvous_visits() -> usize {
    let text = logs();
    let visits = text.lines().filter(|line| {
        let up = line.contains("gossip neighbor up");
        up && line.contains("is_rendezvous=true")
    });
    visits.count()
}

/// How many members hold a link to the rendezvous that they made after the crash: those whose
/// last rendezvous event after the crash is a `neighbor up`. A member lets go of the link by its
/// own release, or because the beacon drops it from a full view. Both end in a `neighbor down`,
/// and only the first logs a release. A member that held the link before the crash and logs no
/// event after it is none of these: it did not come back.
fn rendezvous_holders(log: &str) -> usize {
    holder_names(log).len()
}

/// The members that [`rendezvous_holders`] counts, by name, in name order.
fn holder_names(log: &str) -> Vec<&str> {
    let after_the_crash = log.split("member crashed").nth(1).unwrap_or_default();
    let mut last_is_up = HashMap::new();
    for line in after_the_crash.lines() {
        if !line.contains("is_rendezvous=true") {
            continue;
        }
        let up = line.contains("gossip neighbor up");
        if !up && !line.contains("gossip neighbor down") {
            continue;
        }
        let rest = line.split("local=").nth(1);
        let Some(local) = rest.and_then(|rest| rest.split_whitespace().next()) else {
            continue;
        };
        last_is_up.insert(local, up);
    }
    // The host serves the rendezvous and never releases it, so its own link events after the
    // crash say nothing about a return.
    let host = current_beacon_host(log);
    let mut names: Vec<&str> = Vec::new();
    for (local, up) in last_is_up {
        if up && Some(local) != host {
            names.push(local);
        }
    }
    names.sort_unstable();
    names
}

/// The node that serves the rendezvous at the end of the log: the last one that logs "beacon role
/// active". A node that held the role before and lost it is a member like any other.
fn current_beacon_host(log: &str) -> Option<&str> {
    let line: &str = log
        .lines()
        .rev()
        .find(|line| line.contains("beacon role active"))?;
    let rest = line.split("node=").nth(1)?;
    rest.split_whitespace().next()
}

/// For each member that still holds the rendezvous, its events about the rendezvous after the
/// crash, in log order: when it came back and every release since.
fn holder_report(log: &str) -> String {
    let after_the_crash = log.split("member crashed").nth(1).unwrap_or_default();
    let mut report: Vec<String> = Vec::new();
    for local in holder_names(log) {
        let mark = format!("local={local} ");
        report.push(format!(
            "{local} holds the rendezvous; its events after the crash:"
        ));
        for line in after_the_crash.lines() {
            let about =
                line.contains("is_rendezvous=true") || line.contains("released the rendezvous");
            if about && line.contains(&mark) {
                report.push(line.to_owned());
            }
        }
    }
    report.join("\n")
}

#[test]
fn the_report_names_each_holder_with_its_rendezvous_events() {
    let rendezvous = "endpoint_id=aa is_rendezvous=true";
    let log: String = [
        format!("gossip neighbor up local=before {rendezvous}"),
        "member crashed".to_owned(),
        format!("gossip neighbor up local=one {rendezvous}"),
        format!("gossip neighbor up local=two {rendezvous}"),
        "enough links to members: released the rendezvous local=two links=3".to_owned(),
        format!("gossip neighbor down local=two {rendezvous}"),
    ]
    .join("\n");
    let report = holder_report(&log);
    assert!(report.starts_with("one holds the rendezvous"), "{report}");
    assert!(
        report.contains(&format!("gossip neighbor up local=one {rendezvous}")),
        "{report}"
    );
    assert!(
        !report.contains("two"),
        "a member that let go is no holder: {report}"
    );
    assert!(
        !report.contains("before"),
        "a member that did not come back is no holder: {report}"
    );
}

/// A member that the beacon dropped is gone from the rendezvous, though it logged no release: it
/// is no holder, and a member that came back after its drop is one. A member that held the link
/// since before the crash and stayed is none.
#[test]
fn a_member_that_the_beacon_dropped_holds_no_link() {
    let rendezvous = "endpoint_id=aa is_rendezvous=true";
    let log: String = [
        format!("gossip neighbor up local=stayed {rendezvous}"),
        format!("gossip neighbor up local=crashed {rendezvous}"),
        "member crashed".to_owned(),
        format!("gossip neighbor up local=one {rendezvous}"),
        format!("gossip neighbor up local=two {rendezvous}"),
        format!("gossip neighbor down local=two {rendezvous}"),
        format!("gossip neighbor up local=three {rendezvous}"),
        "enough links to members: released the rendezvous local=three links=3".to_owned(),
        format!("gossip neighbor down local=three {rendezvous}"),
        format!("gossip neighbor up local=three {rendezvous}"),
        "gossip neighbor up local=four endpoint_id=bb is_rendezvous=false".to_owned(),
    ]
    .join("\n");
    assert_eq!(
        rendezvous_holders(&log),
        2,
        "one and the returned three, not the member that stayed"
    );
}

/// The beacon host serves the rendezvous and never releases it, so its link events after the
/// crash, a down and an up, make it no holder.
#[test]
fn the_beacon_host_is_no_holder_when_its_own_link_flaps_after_the_crash() {
    let rendezvous = "endpoint_id=aa is_rendezvous=true";
    let log: String = [
        "beacon role active: serving the rendezvous node=host".to_owned(),
        format!("gossip neighbor up local=host {rendezvous}"),
        "member crashed".to_owned(),
        format!("gossip neighbor down local=host {rendezvous}"),
        format!("gossip neighbor up local=host {rendezvous}"),
        format!("gossip neighbor up local=one {rendezvous}"),
    ]
    .join("\n");
    assert_eq!(
        holder_names(&log),
        vec!["one"],
        "only the member that came back holds the link"
    );
}

/// The beacon role can move. A node that held it before the crash and lost it is a member like
/// any other, and its link to the rendezvous after the crash is a return that must end.
#[test]
fn a_node_that_lost_the_beacon_role_is_a_holder_again() {
    let rendezvous = "endpoint_id=aa is_rendezvous=true";
    let log: String = [
        "beacon role active: serving the rendezvous node=old".to_owned(),
        "member crashed".to_owned(),
        "beacon role active: serving the rendezvous node=new".to_owned(),
        format!("gossip neighbor up local=old {rendezvous}"),
        format!("gossip neighbor up local=new {rendezvous}"),
    ]
    .join("\n");
    assert_eq!(
        holder_names(&log),
        vec!["old"],
        "the host at the end is no holder, and the node that lost the role is one"
    );
}

/// The lines that say how the rendezvous was released and visited again.
fn come_back_trace() -> String {
    let text = logs();
    let lines: Vec<_> = text
        .lines()
        .filter(|line| {
            [
                "released the rendezvous",
                "refused a signal offer",
                "nothing to close",
                "is_rendezvous=true",
            ]
            .iter()
            .any(|needle| line.contains(needle))
        })
        .collect();
    let newest = lines.into_iter().rev().take(60);
    let recent: Vec<_> = newest.rev().collect();
    recent.join("\n")
}
