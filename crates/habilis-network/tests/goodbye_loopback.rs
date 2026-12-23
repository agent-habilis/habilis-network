//! A goodbye reaches the peers at once, and the node ends with no wait.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, Instant};

use habilis_network::membership::{self, DEPARTURE_GRACE, Membership};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::Lookup;
use habilis_network::runtime::GoodbyeOutcome;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

struct Member {
    membership: Membership,
    events: UnboundedReceiver<String>,
}

async fn open(nick: &str, options: membership::JoinOptions) -> Member {
    let (sink, events) = membership::json_sink();
    let options = options.bind(Bind::Loopback).nick(Some(nick.to_owned()));
    let membership = membership::join(&options, sink)
        .await
        .expect("open a member");
    Member { membership, events }
}

/// Two members that see each other: the first one creates the mesh, the second one joins it.
async fn pair() -> (Member, Member) {
    let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
    let leaver = open(
        "leaver",
        membership::JoinOptions::default()
            .lookup(vec![Lookup::Relay])
            .relay_urls(vec![relay.to_string()]),
    )
    .await;
    let mesh = leaver.membership.node.mesh_id().to_string();
    let watcher = open(
        "watcher",
        membership::JoinOptions::default().mesh(Some(mesh)),
    )
    .await;
    time::sleep(Duration::from_secs(2)).await;
    (leaver, watcher)
}

/// How long until the member has an event of kind `left`, or `None` when none comes in `bound`.
async fn left_after(member: &mut Member, since: Instant, bound: Duration) -> Option<Duration> {
    let seen = time::timeout(bound, async {
        while let Some(line) = member.events.recv().await {
            if line.contains("\"kind\":\"left\"") {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false);
    seen.then(|| since.elapsed())
}

/// The moment, after the start of a leave, when the page says goodbye.
const GOODBYE_AT: Duration = Duration::from_millis(100);

/// How many `left` events the member gets in `window`.
async fn lefts_in(member: &mut Member, window: Duration) -> usize {
    let mut count = 0;
    let _ = time::timeout(window, async {
        while let Some(line) = member.events.recv().await {
            if line.contains("\"kind\":\"left\"") {
                count += 1;
            }
        }
    })
    .await;
    count
}

/// **A goodbye in the grace of a leave sends the `Left` now, and the leave that follows neither fails nor sends a second `Left`.**
///
/// `depart` sleeps for [`DEPARTURE_GRACE`] before it sends its quit. A page that unloads in that
/// sleep has no timer left, so the quit of the goodbye must not wait for it.
#[test]
fn a_goodbye_in_the_grace_of_a_leave_says_left_now_and_once() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (leaver, mut watcher) = pair().await;
        let handle = leaver.membership.node.goodbye_handle();
        let leaving = tokio::spawn(membership::depart(leaver.membership.node));
        time::sleep(GOODBYE_AT).await;

        let since = Instant::now();
        assert_eq!(
            handle.now(),
            GoodbyeOutcome::Queued,
            "the grace has not sent the quit, so the goodbye queues it"
        );
        let first = left_after(&mut watcher, since, Duration::from_secs(5)).await;
        let rest = lefts_in(&mut watcher, Duration::from_secs(2)).await;
        let ended = leaving.await.expect("the leave task does not panic");

        let first = first.expect("the watcher sees the goodbye");
        let grace_left = DEPARTURE_GRACE.saturating_sub(GOODBYE_AT);
        assert!(
            first < grace_left.saturating_sub(Duration::from_millis(200)),
            "the watcher sees `left` before the grace of the leave ends ({grace_left:?} away): {first:?}"
        );
        assert_eq!(
            rest, 0,
            "no second `left` follows the goodbye and the leave"
        );
        assert!(
            ended.is_ok(),
            "the leave after the goodbye does not fail: {ended:?}"
        );
        let _ = watcher.membership.node.leave().await;
    });
}

/// **A goodbye after the node ended, and a second goodbye, find the node already leaving.**
#[test]
fn a_goodbye_that_comes_late_or_twice_is_already_leaving() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (leaver, watcher) = pair().await;
        let handle = leaver.membership.node.goodbye_handle();
        assert_eq!(
            handle.now(),
            GoodbyeOutcome::Queued,
            "the first goodbye is queued"
        );
        leaver
            .membership
            .node
            .leave()
            .await
            .expect("the node ends cleanly");

        assert_eq!(
            handle.now(),
            GoodbyeOutcome::AlreadyLeaving,
            "the loop has ended, so the goodbye has nothing to ask"
        );
        let _ = watcher.membership.node.leave().await;
    });
}
