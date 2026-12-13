//! The gossip active view is a target, not only a cap (G).
//!
//! A mesh of at most G + 1 members forms a full gossip mesh: every member holds a
//! link to every other. A bigger mesh forms a dense overlay in which every member
//! holds G links, and the views stay stable once they are full.
//!
//! The transport list has `relay`, so the relay may carry payload. That is the
//! case where no probe holds a graft and a `PeerInfo` is not repeated, so the
//! alive tick is what fills a view that missed a graft (`probe::fill_active_view`).
//! The count of links is read from the roster: a peer is `direct` only while the
//! member holds a live gossip link to it.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use habilis_network::iroh::RelayUrl;
use habilis_network::membership::{self, Inspect, Membership, Messaging, Request};
use habilis_network::net::Bind;
use habilis_network::protocol::{Lookup, Transport};
use habilis_network::util::tuning::{
    self, MIN_MAX_CONNECTIONS, ROUTER_SHUTDOWN_LOADED, STARVED, Tuning,
};
use tokio::sync::mpsc::UnboundedReceiver;

use futures_util::future;
use habilis_network::net::test_relay;
use std::future as std_future;
use tokio::{task, time};
/// Long enough for a mesh of ten to form and for the alive ticks to fill what the
/// first grafts missed.
const FILL_DEADLINE: Duration = Duration::from_mins(3);

/// How long the views must stay full in the stability test.
const STABLE_FOR: Duration = Duration::from_mins(5);

/// The active view cap of the tests: the minimum a node accepts, so a mesh needs more than 9
/// members to be bigger than G + 1.
const VIEW_CAP: usize = MIN_MAX_CONNECTIONS;

/// The members of the churn test: 15, so each view holds 8 of the 14 others.
const CHURN_MEMBERS: usize = 15;

/// The members of the stability test: 12, so each view holds 8 of the 11 others.
const STABLE_MEMBERS: usize = 12;

/// How long the churn test counts link changes, after the formation.
const CHURN_WINDOW: Duration = Duration::from_mins(5);

/// What a settled view may change: the alive tick fills one gap and the relink
/// cooldown paces the rest.
const MAX_LINK_UPS_PER_MEMBER_PER_MINUTE: f64 = 2.0;

/// The share of G that a member holds on average. Without a floor, a view that nothing
/// fills passes the test above.
const MIN_MEAN_LINKS_OF_G: f64 = 0.9;

struct Member {
    membership: Membership,
    _events: UnboundedReceiver<String>,
}

impl Member {
    async fn open(options: &membership::JoinOptions) -> Self {
        let (sink, events) = membership::json_sink();
        let membership = membership::join(options, sink)
            .await
            .expect("open a member");
        Self {
            membership,
            _events: events,
        }
    }

    async fn create(nick: &str, relay: &RelayUrl, max_connections: usize) -> Self {
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .lookup(vec![Lookup::Relay]);
        let relay_urls = vec![relay.to_string()];
        let options = options
            .transport(vec![
                Transport::Udp,
                Transport::WebRtc,
                Transport::Multihop,
                Transport::Relay,
            ])
            .relay_urls(relay_urls)
            .max_connections(max_connections);
        Self::open(&options).await
    }

    async fn join(nick: &str, creator: &Self, max_connections: usize) -> Self {
        let mesh = creator.membership.node.mesh_id().to_string();
        let options: membership::JoinOptions = membership::JoinOptions::default()
            .bind(Bind::Loopback)
            .nick(Some(nick.to_owned()))
            .mesh(Some(mesh));
        let options = options.max_connections(max_connections);
        Self::open(&options).await
    }

    /// The nicknames of the peers this member holds a live gossip link to.
    async fn linked_set(&self) -> BTreeSet<String> {
        let json = self
            .membership
            .request(|reply| Request::Inspect(Inspect::Peers { reply }))
            .await
            .unwrap_or_default();
        let roster: serde_json::Value = serde_json::from_str(&json).unwrap_or_default();
        let peers = roster["peers"].as_array().cloned().unwrap_or_default();
        let direct = peers
            .iter()
            .filter(|peer| peer["reach"].as_str() == Some("direct"));
        direct
            .filter_map(|peer| peer["nickname"].as_str().map(str::to_owned))
            .collect()
    }

    /// How many peers the roster holds, and how many of them are linked now.
    async fn counts(&self) -> (usize, usize) {
        let json = self
            .membership
            .request(|reply| Request::Inspect(Inspect::Peers { reply }))
            .await
            .unwrap_or_default();
        let roster: serde_json::Value = serde_json::from_str(&json).unwrap_or_default();
        let peers = roster["peers"].as_array().cloned().unwrap_or_default();
        let linked: usize = peers
            .iter()
            .filter(|peer| peer["reach"].as_str() == Some("direct"))
            .count();
        (peers.len(), linked)
    }
}

/// `count` members on a local relay, each with the active view cap `max_connections`.
async fn mesh(count: usize, max_connections: usize) -> (Vec<Member>, task::JoinHandle<()>) {
    let (relay, server) = test_relay::spawn_plain().await.expect("local relay");
    let keep = tokio::spawn(async move {
        let _server = server;
        let forever: std_future::Pending<()> = std_future::pending();
        forever.await;
    });
    let first = Member::create("m0", &relay, max_connections).await;
    let mut members = Vec::with_capacity(count);
    for index in 1..count {
        members.push(Member::join(&format!("m{index}"), &first, max_connections).await);
    }
    members.insert(0, first);
    (members, keep)
}

/// Wait until every member holds `want` links, or return the last counts read.
async fn until_every_view_holds(
    members: &[Member],
    want: usize,
    deadline: Duration,
) -> Result<(), Vec<(usize, usize)>> {
    let started = Instant::now();
    loop {
        let mut counts = Vec::with_capacity(members.len());
        for member in members {
            counts.push(member.counts().await);
        }
        if counts.iter().all(|(_, linked)| *linked == want) {
            return Ok(());
        }
        let links_per_member: Vec<_> = counts.iter().map(|(_, linked)| *linked).collect();
        eprintln!(
            "{:>4} s: links per member {:?}",
            started.elapsed().as_secs(),
            links_per_member
        );
        if started.elapsed() >= deadline {
            return Err(counts);
        }
        time::sleep(Duration::from_secs(10)).await;
    }
}

/// The close of an endpoint waits for the closing period of its connections, which a loaded host
/// stretches past the 8 s of a leave: 2 to 6 of 20 copies of the ten-member test at once failed on
/// the WARN of that bound. The members of the test leave together, and each leave has the bound of
/// a loaded host. Production keeps 8 s.
fn leave_on_a_loaded_host() {
    tuning::init(Tuning::default().router_shutdown(ROUTER_SHUTDOWN_LOADED));
}

/// The closes that ended past the 8 s production bound, from the lifecycle INFO line of
/// `OwnedEndpoints::close`: printed at the end of the test, so a close that has slowed from 8 s to
/// 60 s shows in the output of a failing run or of a run with `--nocapture`, even though the longer
/// bound of the test lets it pass.
fn report_slow_closes() {
    let logs = habilis_network_test_tracing::captured_logs();
    let slow: Vec<&str> = logs
        .lines()
        .filter(|line| line.contains("past the production bound"))
        .collect();
    println!("closes past the production bound: {}", slow.len());
    for line in slow {
        println!("{line}");
    }
}

/// All members leave at once. Each leave has its own bound, so one after the other the bounds
/// add up: ten leaves of a loaded host take minutes where together they take the longest one.
async fn leave_together(members: Vec<Member>) {
    future::join_all(
        members
            .into_iter()
            .map(|member| member.membership.node.leave()),
    )
    .await;
}

/// The relay can report that another endpoint connected with the same endpoint id. Measured
/// cause: 2 or more members re-claim the rendezvous within a few ms after its holder left, the
/// rival check sheds all but the lowest id in 0.36 to 0.39 s (4 of 5 double claims, 16 members),
/// and this WARN is the trace of that overlap. A claim race at formation (a holder that is bound
/// and not serving yet answers the probe with a refusal) is by the code, and not seen in the
/// 20 runs of the ten-member test.
fn allow_double_claim_warn() {
    habilis_network_test_tracing::allow_warn(
        "iroh::socket::transports::relay::actor",
        "Another endpoint connected with the same endpoint id",
    );
}

#[test]
fn a_mesh_of_ten_links_every_member_to_every_other() {
    let guard = habilis_network_test_tracing::init_capturing("habilis_network::lifecycle=info");
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        leave_on_a_loaded_host();
        allow_double_claim_warn();
        let (members, keep) = mesh(10, 32).await;

        let result = until_every_view_holds(&members, 9, FILL_DEADLINE).await;
        assert!(
            result.is_ok(),
            "every member must hold 9 links; (roster, linked) per member: {:?}",
            result.expect_err("the message prints only when is_ok failed")
        );

        leave_together(members).await;
        report_slow_closes();
        keep.abort();
    });
}

/// G + 1 members: every member holds at least half of G, and each message reaches all of them.
/// Gossip refills a view only when it is below half, so no full mesh is owed.
#[test]
fn a_mesh_of_g_plus_one_keeps_half_a_view_and_delivers_to_all() {
    let guard = habilis_network_test_tracing::init_capturing("habilis_network::lifecycle=info");
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        leave_on_a_loaded_host();
        let (mut members, keep) = mesh(VIEW_CAP + 1, VIEW_CAP).await;

        let result = until_every_view_holds_at_least(&members, VIEW_CAP / 2, FILL_DEADLINE).await;
        assert!(
            result.is_ok(),
            "every member must hold {} links or more; (roster, linked) per member: {:?}",
            VIEW_CAP / 2,
            result.expect_err("the message prints only when is_ok failed")
        );
        assert_each_message_reaches_all(&mut members).await;

        leave_together(members).await;
        report_slow_closes();
        keep.abort();
    });
}

/// Wait until every member holds `want` links or more, or return the last counts read.
async fn until_every_view_holds_at_least(
    members: &[Member],
    want: usize,
    deadline: Duration,
) -> Result<(), Vec<(usize, usize)>> {
    let started = Instant::now();
    loop {
        let mut counts = Vec::with_capacity(members.len());
        for member in members {
            counts.push(member.counts().await);
        }
        if counts.iter().all(|(_, linked)| *linked >= want) {
            return Ok(());
        }
        if started.elapsed() >= deadline {
            return Err(counts);
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

/// Each member broadcasts once, and every other member gets it.
async fn assert_each_message_reaches_all(members: &mut [Member]) {
    let texts: Vec<String> = (0..members.len())
        .map(|index| format!("from {index}"))
        .collect();
    for (member, text) in members.iter().zip(&texts) {
        let body = membership::msg_body(text).expect("fits one frame");
        let sent = member
            .membership
            .request(|reply| {
                Request::Messaging(Messaging::Send {
                    to: None,
                    body,
                    reply,
                })
            })
            .await;
        assert!(
            matches!(sent, Ok(Ok(()))),
            "the broadcast \"{text}\" was not sent"
        );
    }
    for (index, member) in members.iter_mut().enumerate() {
        let mut missing: BTreeSet<&str> = texts.iter().map(String::as_str).collect();
        missing.remove(texts[index].as_str());
        let started = Instant::now();
        while !missing.is_empty() && started.elapsed() < Duration::from_secs(30) {
            while let Ok(message) = member.membership.inbound.try_recv() {
                missing.remove(message.text.as_str());
            }
            time::sleep(Duration::from_millis(100)).await;
        }
        assert!(missing.is_empty(), "member {index} never got {missing:?}");
    }
}

/// Fifteen members with G = 8. A graft is a join, and a full view cannot refuse a
/// join, so every graft evicts a neighbor and the views must not be pushed around by
/// grafts nobody needs. After the views settle, the links may change at most twice per
/// member per minute. The links are sampled every five seconds, so a flap shorter than
/// that is not counted: the figure is a floor of the real churn.
///
/// A frozen overlay has no churn either, so the views must also stay filled: the mean
/// number of links per member is at least 90 percent of G, and every member holds at
/// least G - 1 links in at least half of the samples. A member that every other member
/// refuses gets a link only from the fallback of a starved node (`STARVED`), so the
/// window starts after two of them. A member that is 1 link short and was refused asks a
/// fallback `Join` too, and each peer that drops a link for it is 1 link short in turn, so the
/// links can still change in the window: at most twice per member per minute.
/// Takes eighteen minutes, so it only runs when asked for: `-- --ignored`.
#[test]
#[ignore = "eighteen minutes: the views are sampled"]
fn a_mesh_of_fifteen_with_g_eight_has_a_bounded_churn_after_formation() {
    let guard = habilis_network_test_tracing::init_capturing("habilis_network::lifecycle=info");
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        leave_on_a_loaded_host();
        allow_double_claim_warn();
        let (members, keep) = mesh(CHURN_MEMBERS, VIEW_CAP).await;

        let started = Instant::now();
        let settle = FILL_DEADLINE + STARVED.saturating_mul(2);
        let mut link_ups = 0_u32;
        let mut link_total = 0_u32;
        let mut link_samples = 0_u32;
        let mut near_target = vec![0_u32; members.len()];
        let mut previous: Vec<BTreeSet<String>> = Vec::new();
        while started.elapsed() < settle + CHURN_WINDOW {
            let mut now = Vec::with_capacity(members.len());
            let indexed: Vec<(usize, &Member)> = members.iter().enumerate().collect();
            for (index, member) in indexed {
                let links = member.linked_set().await;
                if let Some(before) = previous.get(index) {
                    link_ups += u32::try_from(links.difference(before).count()).unwrap_or(u32::MAX);
                }
                if started.elapsed() >= settle {
                    link_total += u32::try_from(links.len()).unwrap_or(u32::MAX);
                    link_samples += 1;
                    near_target[index] += u32::from(links.len() + 1 >= VIEW_CAP);
                }
                now.push(links);
            }
            // Only the window after the settling counts.
            if started.elapsed() >= settle {
                previous = now;
            }
            time::sleep(Duration::from_secs(5)).await;
        }
        let minutes = CHURN_WINDOW.as_secs_f64() / 60.0;
        let per_member_per_minute =
            f64::from(link_ups) / f64::from(u32::try_from(members.len()).unwrap_or(1)) / minutes;
        let samples_per_member = link_samples / u32::try_from(members.len()).unwrap_or(1);
        let mean_links = f64::from(link_total) / f64::from(link_samples.max(1));
        let view_cap = f64::from(u32::try_from(VIEW_CAP).unwrap_or(0));
        eprintln!(
            "link ups in {minutes} min: {link_ups}, {per_member_per_minute:.1} per member per min; \
         mean links per member {mean_links:.2} of {VIEW_CAP}"
        );
        eprintln!("samples at G - 1 or more, per member: {near_target:?} of {samples_per_member}");
        assert!(
            near_target
                .iter()
                .all(|count| count * 2 >= samples_per_member),
            "a member held fewer than G - 1 links in more than half of the samples: \
         {near_target:?} of {samples_per_member}"
        );
        assert!(
            mean_links >= MIN_MEAN_LINKS_OF_G * view_cap,
            "a frozen overlay: {mean_links:.2} links per member on average, at least \
         {MIN_MEAN_LINKS_OF_G} of {VIEW_CAP} wanted"
        );
        assert!(
            per_member_per_minute <= MAX_LINK_UPS_PER_MEMBER_PER_MINUTE,
            "{per_member_per_minute:.1} link ups per member per minute after the formation, \
         at most {MAX_LINK_UPS_PER_MEMBER_PER_MINUTE} allowed"
        );

        leave_together(members).await;
        report_slow_closes();
        keep.abort();
    });
}

/// Twelve members with G = 8. The overlay is a hot potato: a graft at a full peer
/// evicts one of its links, so the views move. What is claimed is what can hold:
/// every member reaches G at least once, and the fraction of samples at G and the
/// rate of link changes are printed as numbers, with a floor on the first only.
/// Takes eighteen minutes, so it only runs when asked for: `-- --ignored`.
#[test]
#[ignore = "eighteen minutes: the views are sampled"]
fn a_mesh_larger_than_g_plus_one_reaches_g_everywhere_and_the_churn_is_reported() {
    let guard = habilis_network_test_tracing::init_capturing("habilis_network::lifecycle=info");
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        leave_on_a_loaded_host();
        allow_double_claim_warn();
        let (members, keep) = mesh(STABLE_MEMBERS, VIEW_CAP).await;

        let mut reached = vec![false; members.len()];
        let mut at_cap = 0_u32;
        let mut samples = 0_u32;
        let mut changes = 0_u32;
        let mut previous: Vec<BTreeSet<String>> = Vec::new();
        let started = Instant::now();
        // The wait of a late member for its `Join` is `STARVED` (5 minutes), so the samples count
        // after the time that the churn test settles for: the fill deadline and 2 waits.
        let settle = FILL_DEADLINE + STARVED.saturating_mul(2);
        let window = settle + STABLE_FOR;
        while started.elapsed() < window {
            let mut now = Vec::with_capacity(members.len());
            let indexed: Vec<(usize, &Member)> = members.iter().enumerate().collect();
            for (index, member) in indexed {
                let links = member.linked_set().await;
                reached[index] |= links.len() == VIEW_CAP;
                // Only after the settle time do samples count toward the fraction.
                if started.elapsed() >= settle {
                    samples += 1;
                    at_cap += u32::from(links.len() == VIEW_CAP);
                    if let Some(before) = previous.get(index) {
                        changes += u32::try_from(links.symmetric_difference(before).count())
                            .unwrap_or(u32::MAX);
                    }
                }
                now.push(links);
            }
            if started.elapsed() >= settle {
                previous = now;
            }
            time::sleep(Duration::from_secs(5)).await;
        }
        let minutes = STABLE_FOR.as_secs_f64() / 60.0;
        eprintln!(
            "reached G at least once: {reached:?}; samples at G: {at_cap} of {samples}; \
         link changes: {changes} in {minutes} min, {:.1} per member per min",
            f64::from(changes) / f64::from(u32::try_from(members.len()).unwrap_or(1)) / minutes
        );
        assert!(
            reached.iter().all(|reached| *reached),
            "every member must hold {VIEW_CAP} links at least once: {reached:?}"
        );
        assert!(
            at_cap * 2 >= samples,
            "fewer than half of the samples had a view at G: {at_cap} of {samples}"
        );

        leave_together(members).await;
        report_slow_closes();
        keep.abort();
    });
}
