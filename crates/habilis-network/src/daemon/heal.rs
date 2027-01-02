//! Healing the gossip mesh: the heal tick, the resubscribe path when the
//! stream ends, and applying a rung change chosen off-loop.
//!
//! Split out of `event_loop` for the same reason as `cohost_arm` — this is
//! recovery, not the loop, and it reads better without the tick arms around it.

use crate::daemon::state::{RendezvousFlag, Standing};
use std::mem;
mod gossip_link;
mod resubscribe;
mod resubscribe_env;

use std::time::Duration;

use anyhow::Result;

use super::event_loop::tick_gap::TickGap;
use super::handler_ctx::HandlerCtx;
use super::state::EventLoopState;
use super::{cohost_arm, setup};
use crate::gossip::app::NodeApp;
use crate::gossip::event::NodeEvent;
use crate::transport::MeshSender;
use crate::util::clock::{Instant, millis_saturating};
use crate::util::tuning::{RESUBSCRIBE_MAX_ATTEMPTS, heal_stall_threshold};
use crate::{beacon, gossip, lookup};

use crate::transport::webrtc;
use crate::util::tuning;
use iroh::EndpointId;

use resubscribe::Resubscribe;

pub(super) use gossip_link::GossipLink;
pub(super) use resubscribe_env::ResubscribeEnv;

/// Monotonic `gap` past `stall_threshold`: the process was throttled
/// (but not fully frozen) between heal ticks (macOS App Nap / timer
/// coalescing) long enough that the mesh died of idle timeout.
pub(super) fn is_resume(gap: Duration, stall_threshold: Duration) -> bool {
    gap > stall_threshold
}
/// The macOS-sleep signature the monotonic gap is blind to: the
/// monotonic clock pauses in lockstep with the frozen process, so a
/// day-long suspend shows only a few seconds of `mono_gap` while the
/// wall clock jumped the whole way. A `wall_gap` exceeding `mono_gap`
/// by more than `stall_threshold` means time elapsed that the process
/// could not observe — it was suspended and the mesh is dead.
pub(super) fn is_wall_resume(
    wall_gap: Duration,
    mono_gap: Duration,
    stall_threshold: Duration,
) -> bool {
    wall_gap.saturating_sub(mono_gap) > stall_threshold
}

/// The try of a member that never linked, on the reclaim ticker (see `join_retry`). It grafts the
/// rendezvous as the heal tick does, offers a session only where none is held, and claims nothing.
pub(super) async fn retry_join(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    rendezvous_id: EndpointId,
) {
    if !state.join_retry_due(Instant::now())
        || state.rendezvous_flags.contains(&RendezvousFlag::Linked)
        || !state.rendezvous_wanted()
    {
        return;
    }
    webrtc::rendezvous::offer_rendezvous_on_retry(state, context);
    if webrtc::rendezvous::rendezvous_graftable(state) {
        gossip::heal::tick_heal(rendezvous_id, context.sender).await;
    }
}

/// One heal tick (factored out of `event_loop` for the line budget).
/// On a resume edge the steady probe can't rebuild a mesh that fully
/// died while the timers were frozen, so re-enter cold-joiner mode,
/// re-assert the relay-homed rendezvous hint (the network changed),
/// and run the long re-bootstrap probe. Otherwise the normal probe.
///
/// A resume is either a monotonic stall (throttle) OR a wall-vs-
/// monotonic divergence (suspend/sleep) — the latter is the only
/// signal that survives a macOS sleep, which freezes the monotonic
/// clock with the process.
pub(super) async fn run_heal(
    gap: TickGap,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    params: &beacon::RendezvousParams,
) {
    gossip::drop_unconfirmed_links(state, context).await;
    // A periodic return that fell due is owed from this tick, for a bounded time.
    state.pay_periodic_return(Instant::now(), context.endpoint.id());
    // The endpoint forgets the rungs that this member shed its beacon on (the sheds clean the book
    // at once, and only this tick can tell the endpoint).
    let retired = state.rungs.take_retired();
    if !retired.is_empty() {
        beacon::forget_rungs(params, context.endpoint, &state.address_book, |port| {
            retired.contains(&port)
        })
        .await;
    }
    // A browser-shaped peer's rendezvous link can only ever be admitted on
    // a data channel; keep offering one while the link is down.
    webrtc::rendezvous::negotiate_rendezvous_session(state, context);
    // A node that came back to a mesh whose links are all up gets no link
    // event to release on, so the heal tick checks too.
    gossip::heal::release_rendezvous_if_due(state, context).await;
    let threshold = heal_stall_threshold();
    let hard_edge = is_resume(gap.mono, threshold) || is_wall_resume(gap.wall, gap.mono, threshold);
    if hard_edge {
        tracing::warn!(
            target: "habilis_network::gossip",
            mono_gap_ms = millis_saturating(gap.mono),
            wall_gap_ms = millis_saturating(gap.wall),
            "heal: hard re-bootstrap edge"
        );
        state.note_degraded();
        // The frozen-era link view is stale by definition; clearing this
        // re-arms the regular tick's probe until a fresh NeighborUp. Every link
        // is stale too, so a node that had let go of the rendezvous is owed
        // one return to it.
        state.rendezvous_flags.remove(&RendezvousFlag::Linked);
        state.owe_rendezvous_return(Instant::now());
        // The links are dead and the network may be seconds away: re-graft fast, not at the
        // next tick.
        state.arm_after_wake(Instant::now());
        // A free reading taken before the freeze is stale for the same
        // reason, across the widest gap any of these deadlines can span. So is the answer of a
        // probe that was dialing through the freeze: it ends over a dead connection and reads "free".
        state.forget_rendezvous_verdict();
        // An ask of who serves the rendezvous that came due while the process was frozen would read
        // a mesh that is still re-forming; push it out a period so the re-bootstrap settles first.
        if state.next_holder_probe.is_some() {
            state.next_holder_probe = Some(Instant::now() + tuning::heal_interval());
        }
        // Re-assert the rendezvous hint (the network changed). The rung
        // is re-validated off-loop by the beacon's liveness self-monitor,
        // so a rung that died during the freeze self-corrects — no inline
        // list walk on the event loop here.
        setup::reregister_rendezvous(&state.address_book, context.endpoint, params, &state.rungs)
            .await;
        if webrtc::rendezvous::rendezvous_graftable(state) {
            gossip::heal::tick_heal_hard(context.endpoint, params.id, context.sender).await;
        }
    } else if state.rendezvous_flags.contains(&RendezvousFlag::Linked) {
        // A live rendezvous link has nothing to heal — and healing it
        // anyway is what flapped it once per tick (both heal legs dial
        // `GOSSIP_ALPN`, which the beacon's gossip adopts, superseding
        // the healthy link; see `tick_heal`). `NeighborDown` re-arms
        // this gate instantly.
        tracing::debug!(
            target: "habilis_network::gossip",
            "heal tick: rendezvous linked; idle"
        );
    } else if !state.rendezvous_wanted() {
        // Enough links to others: the rendezvous was let go of on purpose, and
        // grafting it now would undo that. A node that falls below the count
        // comes back through the next tick.
        tracing::debug!(
            target: "habilis_network::gossip",
            "heal tick: rendezvous released; idle"
        );
    } else if webrtc::rendezvous::rendezvous_graftable(state) {
        gossip::heal::tick_heal(params.id, context.sender).await;
    } else {
        // The JSEP offer fired at the top of this tick; the graft waits for
        // the session it needs to survive the beacon's accept gate.
        tracing::debug!(
            target: "habilis_network::gossip",
            "heal tick: rendezvous graft held until a webrtc session attaches"
        );
    }
    // Rendezvous-independent re-bridge. Fires on the hard (resume) edge —
    // where a reused endpoint id can be stuck behind a stale *accepted*
    // rendezvous connection (iroh-gossip#10), so the rendezvous re-graft
    // alone may not re-admit us — or on steady-state loss of every live
    // link (relay flap). Re-dials remembered peers directly. Skipped when
    // healthy (`hard_edge` false and links remain) and for a lone node
    // (nothing remembered), so it adds no churn. `linked_endpoints` is
    // not cleared on the resume edge, hence the explicit `hard_edge` arm.
    if (hard_edge || state.linked_endpoints.is_empty()) && !state.known_endpoints.is_empty() {
        gossip::heal::rebridge_known(state, context).await;
    }
    // A member that the LAN showed and that has no link is asked again.
    gossip::lan::ask_unlinked_again(state, context).await;
    // Starvation watchdog: links/heal can look busy while no traffic
    // flows (the roster-collapse signature), so the last word every heal
    // tick is a check on verified *inbound* silence.
    if state.starvation_due(Instant::now(), tuning::starvation_threshold()) {
        gossip::heal::recover_from_starvation(state, context).await;
    }
}
/// One heal-tick turn while the gossip stream is down: attempt the
/// resubscribe and, on success, swap in the fresh sender/receiver,
/// drain the dead subscription's buffer (the actor counts those
/// messages as delivered — overlay dedup will never re-push them, and
/// repeats of them are deduped too, so the buffer is the
/// only copy), then re-enter the overlay via the starvation-recovery
/// primitive (degraded mesh, throttles cleared, known peers re-dialed,
/// arrival re-announced). On `Fatal` (the actor itself is gone) the
/// daemon stops posing as a live member: statusline state file cleared
/// (a `Left` broadcast is pointless on a dead topic), then `Err`: the loop releases the beacon
/// and the endpoints it owns, and on the CLI path exits with code 1 after that.
pub(super) async fn resubscribe_tick(
    env: &ResubscribeEnv<'_>,
    state: &mut EventLoopState,
    app: &mut dyn NodeApp,
    link: GossipLink<'_>,
) -> Result<()> {
    match try_resubscribe(env, state, link.attempts).await {
        Resubscribe::Restored(new_sender, new_receiver) => {
            adopt_subscription(
                env,
                state,
                app,
                link.sender,
                link.receiver,
                (new_sender, new_receiver),
            )
            .await;
            let context = env.parts.handler_ctx(link.sender);
            gossip::heal::recover_from_starvation(state, &context).await;
        }
        Resubscribe::Pending => {}
        Resubscribe::Fatal => {
            #[cfg(feature = "host")]
            if let Some(state_file) = state.state_file.as_ref() {
                state_file.remove();
            }
            env.parts.sink.emit(NodeEvent::Error(
                "gossip subscription unrecoverable; shutting down".to_owned(),
            ));
            anyhow::bail!("gossip subscription unrecoverable after repeated resubscribe attempts");
        }
    }
    Ok(())
}

/// Swap in a new subscription. The old one hands over its queued messages, and each link waits
/// for the new one to name it.
async fn adopt_subscription(
    env: &ResubscribeEnv<'_>,
    state: &mut EventLoopState,
    app: &mut dyn NodeApp,
    sender: &mut MeshSender,
    receiver: &mut gossip::split::MeshReceiver<iroh_gossip::GossipReceiver>,
    (new_sender, new_receiver): (
        iroh_gossip::GossipSender,
        gossip::split::MeshReceiver<iroh_gossip::GossipReceiver>,
    ),
) {
    let mut old_receiver = mem::replace(receiver, new_receiver);
    sender.replace_gossip(new_sender);
    state.standing.insert(Standing::GossipOpen);
    state.await_link_confirmation(env.params.id);
    let context = env.parts.handler_ctx(sender);
    gossip::drain_queued(&mut old_receiver, state, app, &context).await;
    // Nothing in the normal path: the guard for a splitter that ended early.
    if let Some(mut topic_receiver) = old_receiver.into_dead() {
        gossip::drain_dead_receiver(&mut topic_receiver, state, app, &context).await;
    }
}

/// Re-open the gossip topic after its stream terminally ended, for example
/// when the actor dropped the subscription. A lag does not end the stream:
/// the topic reports it and keeps the subscription (the split counts it),
/// whatever the docs of iroh-gossip say about closing a lagging subscriber.
/// Bootstrap is the rendezvous plus every remembered peer so the fresh
/// subscription re-grafts without waiting for lookups. `Fatal` after
/// `RESUBSCRIBE_MAX_ATTEMPTS` consecutive failures: a subscribe error
/// means the gossip actor itself is gone (endpoint closed), which no
/// retry can fix.
pub(super) async fn try_resubscribe(
    env: &ResubscribeEnv<'_>,
    state: &EventLoopState,
    attempts: &mut u32,
) -> Resubscribe {
    let mut bootstrap = Vec::new();
    if !state
        .rendezvous_flags
        .contains(&RendezvousFlag::GraftNeedsSession)
        && state.rendezvous_wanted()
    {
        bootstrap.push(env.params.id);
    }
    bootstrap.extend(state.known_endpoints.iter().copied());
    match gossip::split::subscribe_mesh(env.gossip, env.params.topic_id, env.params.id, bootstrap)
        .await
    {
        Ok((sender, receiver)) => {
            *attempts = 0;
            tracing::warn!(
                target: "habilis_network::gossip",
                "gossip stream restored (resubscribed)"
            );
            env.parts.sink.emit(NodeEvent::Info(
                "gossip stream restored; rejoining the mesh".to_owned(),
            ));
            let receiver = gossip::split::spawn_split(receiver);
            Resubscribe::Restored(sender, receiver)
        }
        Err(error) => {
            *attempts += 1;
            tracing::warn!(
                target: "habilis_network::gossip",
                %error,
                attempts = *attempts,
                "gossip resubscribe failed"
            );
            if *attempts >= RESUBSCRIBE_MAX_ATTEMPTS {
                Resubscribe::Fatal
            } else {
                Resubscribe::Pending
            }
        }
    }
}
/// Apply a bootstrap rung chosen **off the event loop** (the startup
/// confirmation probe or the beacon's liveness self-monitor publishing
/// through `rendezvous_params.rung_tx`). Cheap and non-blocking — the
/// list walk already ran in the background task. A rung that the monitor
/// of a beacon decided is applied only while that beacon is the one held:
/// a beacon that was shed ends its monitor, but a decision that the monitor
/// published at the same time can still arrive. A beacon that moved its own
/// relay to a lower rung in place ([`lookup::RungChange::Moved`]) serves on:
/// the loop registers the rung and does nothing else. If the new rung
/// differs from the one we're homed on, re-pre-register `rendezvous_id`
/// at it and drop the beacon so `maybe_cohost` rebuilds it homed on the
/// new rung.
pub(crate) fn apply_rung_change(
    state: &mut EventLoopState,
    params: &mut beacon::RendezvousParams,
    rendezvous: &mut Option<beacon::Rendezvous>,
    decision: lookup::RungDecision,
) {
    if let Some(from) = decision.from
        && rendezvous.as_ref().map(|held| held.generation) != Some(from)
    {
        tracing::debug!(
            target: "habilis_network::beacon",
            rung = ?decision.rung,
            "a rung that the monitor of a retired beacon decided; ignored"
        );
        return;
    }
    let selected = decision.rung;
    // The beacon moved its own relay in place, and serves on. It is no new claim, so nothing of
    // a re-home applies: the beacon is not shed, the arbitration epoch goes on, and the reading of
    // the rendezvous stays. The loop only follows the rung: joiners are told where it is, and the
    // next claim homes on it.
    if decision.change == lookup::RungChange::Moved {
        if let lookup::RungRefresh::Rehome(new) =
            lookup::plan_rung_refresh(params.bootstrap_relay.as_ref(), selected)
        {
            tracing::info!(
                target: "habilis_network::beacon",
                old = ?params.bootstrap_relay,
                new = ?new,
                "the beacon moved to another relay rung in place; registering the rung"
            );
            params.bootstrap_relay = new;
            register_the_rung(state, params);
        }
        return;
    }
    if let lookup::RungRefresh::Rehome(new) =
        lookup::plan_rung_refresh(params.bootstrap_relay.as_ref(), selected)
    {
        tracing::info!(
            target: "habilis_network::beacon",
            old = ?params.bootstrap_relay,
            new = ?new,
            "bootstrap relay rung changed; re-registering rendezvous and re-homing the beacon"
        );
        params.bootstrap_relay = new;
        register_the_rung(state, params);
        // Release the beacon so `maybe_cohost` → `beacon::ensure` rebuilds it
        // homed on the new rung at the next heal/reclaim tick — `shed_then`, not a
        // plain drop. The old endpoint is still open and still homed on the
        // rung we are abandoning; dropping it leaves iroh to tear the socket
        // down ungracefully and leaves peers linked to a corpse until the QUIC
        // idle timeout. This fires exactly when relays are flaky, which is
        // when a graceful handover matters most.
        if let Some(mut old) = rendezvous.take() {
            // The end of the run waits for this close too.
            cohost_arm::close_the_doors(state, &mut old);
            beacon::keep_close(&mut state.beacon_closing, old.shed_then());
        }
        state.end_later_rung_asks();
        // A rehome starts a fresh arbitration epoch, so the re-check backoff
        // starts over with it. Without this the next claim reads the round
        // count the *previous* epoch reached and backs off as though it were
        // still contending, which defeats `next_recheck_delay`'s round-0
        // branch — the deterministic tie-break that exists precisely so two
        // simultaneous claimants shed in a decidable order.
        state.holder_contest = beacon::HolderContest::default();
        // The rendezvous now answers at a different rung, so a free reading
        // taken against the old one is not about this identity at all.
        state.forget_rendezvous_verdict();
    }
}

/// Register the rendezvous at the rung of `params` for joiners. The one place that reads which
/// rungs of the ladder are offered, for both ways of applying a rung.
fn register_the_rung(state: &EventLoopState, params: &beacon::RendezvousParams) {
    setup::register_rendezvous(&state.address_book, params, &state.rungs.offered_rungs());
}

#[cfg(test)]
mod tests {
    use super::{is_resume, is_wall_resume};
    use std::time::Duration;

    #[cfg(feature = "host")]
    use super::{GossipLink, ResubscribeEnv, resubscribe_tick, run_heal};
    #[cfg(feature = "host")]
    use crate::beacon;
    #[cfg(feature = "host")]
    use crate::daemon::cohost_arm::{CohostArm, maybe_reclaim};
    #[cfg(feature = "host")]
    use crate::daemon::config::CoHostPolicy;
    #[cfg(feature = "host")]
    use crate::daemon::event_loop;
    #[cfg(feature = "host")]
    use crate::daemon::event_loop::ctx_parts::CtxParts;
    #[cfg(feature = "host")]
    use crate::daemon::event_loop::tick_gap::TickGap;
    #[cfg(feature = "host")]
    use crate::daemon::handler_ctx::HandlerCtx;
    #[cfg(feature = "host")]
    use crate::daemon::state::{EventLoopState, RendezvousFlag, Standing};
    #[cfg(feature = "host")]
    use crate::gossip;
    #[cfg(feature = "host")]
    use crate::gossip::app::NodeApp;
    #[cfg(feature = "host")]
    use crate::gossip::split;
    #[cfg(feature = "host")]
    use crate::lookup;
    #[cfg(feature = "host")]
    use crate::lookup::TransportOpts;
    #[cfg(feature = "host")]
    use crate::membership;
    #[cfg(feature = "host")]
    use crate::protocol::meshes;
    #[cfg(feature = "host")]
    use crate::testing;
    #[cfg(feature = "host")]
    use crate::testing::LaneNode;
    #[cfg(feature = "host")]
    use crate::transport;
    #[cfg(feature = "host")]
    use crate::transport::MeshSender;
    #[cfg(feature = "host")]
    use crate::transport::PayloadPath;
    #[cfg(feature = "host")]
    use crate::util::clock::Instant;
    #[cfg(feature = "host")]
    use bytes::Bytes;
    #[cfg(feature = "host")]
    use futures_util::StreamExt as _;
    #[cfg(feature = "host")]
    use iroh::address_lookup::MemoryLookup;
    #[cfg(feature = "host")]
    use iroh::endpoint::presets;
    #[cfg(feature = "host")]
    use iroh::protocol::Router;
    #[cfg(feature = "host")]
    use iroh_gossip as proto;
    #[cfg(feature = "host")]
    use iroh_gossip::{Event, Gossip, GossipTopic, JoinOptions};
    #[cfg(feature = "host")]
    use n0_future::Stream;
    #[cfg(feature = "host")]
    use std::env;
    #[cfg(feature = "host")]
    use std::ops::Range;
    #[cfg(feature = "host")]
    use std::process;
    #[cfg(feature = "host")]
    use std::sync::Arc;
    #[cfg(feature = "host")]
    use std::sync::atomic::{AtomicBool, Ordering};
    #[cfg(feature = "host")]
    use tokio::sync::mpsc;
    #[cfg(feature = "host")]
    use tokio::sync::oneshot;
    #[cfg(feature = "host")]
    use tokio::time;
    /// The test binary runs the test below again, in a process of its own, with this variable set.
    #[cfg(feature = "host")]
    const FATAL_CHILD: &str = "HABILIS_TEST_FATAL_RESUBSCRIBE_CHILD";

    #[cfg(feature = "host")]
    fn rendezvous_params(topic_id: proto::TopicId) -> beacon::RendezvousParams {
        let secret = iroh::SecretKey::generate();
        beacon::RendezvousParams {
            topic_id,
            id: secret.public(),
            secret,
            bind_ports: Vec::new(),
            lookups: meshes::LookupOpts::loopback(),
            relay_transport: PayloadPath::DirectOnly,
            bootstrap_relay: None,
            rung_tx: mpsc::unbounded_channel().0,
            beacon_begun: transport::BeaconBegun::default(),
            bind_options: TransportOpts::default(),
            doors: beacon::DoorPlan::none(),
        }
    }

    #[cfg(feature = "host")]
    fn ctx_parts<'a>(node: &'a LaneNode, params: &beacon::RendezvousParams) -> CtxParts<'a> {
        CtxParts {
            endpoint: &node.endpoint,
            mesh: &node.mesh,
            author: &node.author,
            identity: &node.identity,
            our_pubkey: node.our_pubkey,
            max_connections: 16,
            rendezvous_id: params.id,
            external_msg_tx: None,
            sink: &node.sink,
        }
    }

    #[cfg(feature = "host")]
    const NO_GAP: TickGap = TickGap {
        mono: Duration::ZERO,
        wall: Duration::ZERO,
    };

    #[cfg(feature = "host")]
    async fn within<T>(missing: &str, wait: impl Future<Output = T>) -> T {
        time::timeout(Duration::from_secs(10), wait)
            .await
            .unwrap_or_else(|_| panic!("no {missing} within 10 s"))
    }

    /// The next event of a subscription, or a failure that names it.
    #[cfg(feature = "host")]
    async fn next_event<S>(missing: &str, stream: &mut S) -> Event
    where
        S: Stream<Item = Result<Event, iroh_gossip::Error>> + Unpin,
    {
        within(missing, stream.next())
            .await
            .expect("an open stream")
            .expect("an event")
    }

    #[cfg(feature = "host")]
    async fn until_message<S>(last: u32, missing: &str, stream: &mut S)
    where
        S: Stream<Item = Result<Event, iroh_gossip::Error>> + Unpin,
    {
        let last = last.to_le_bytes();
        while !matches!(next_event(missing, stream).await, Event::Received(message) if message.content[..] == last)
        {
        }
    }

    #[cfg(feature = "host")]
    async fn send_numbers(topic: &mut GossipTopic, numbers: Range<u32>) {
        for index in numbers {
            let content = Bytes::from(index.to_le_bytes().to_vec());
            topic.broadcast(content).await.expect("broadcast");
        }
    }

    #[cfg(feature = "host")]
    async fn loopback_peer(book: &MemoryLookup) -> (iroh::Endpoint, Gossip, Router) {
        let builder = iroh::Endpoint::builder(presets::Minimal);
        let offline = builder.relay_mode(iroh::RelayMode::Disabled);
        let lookup = book.clone();
        let endpoint = offline
            .address_lookup(lookup)
            .bind()
            .await
            .expect("bind a loopback endpoint");
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let accepted = gossip.clone();
        let router = Router::builder(endpoint.clone())
            .accept(iroh_gossip::ALPN, accepted)
            .spawn();
        (endpoint, gossip, router)
    }

    /// A node with real neighbors, after a lag of its subscription during which one of them left
    /// and another one came.
    #[cfg(feature = "host")]
    struct Lagged {
        gone: iroh::Endpoint,
        stays: iroh::Endpoint,
        came: iroh::Endpoint,
        saw_lag: bool,
        _peers: [(Gossip, Router); 3],
        _topics: [GossipTopic; 2],
    }

    #[cfg(feature = "host")]
    async fn change_the_links_in_a_lag(
        node: &LaneNode,
        parts: &CtxParts<'_>,
        topic_id: proto::TopicId,
        state: &mut EventLoopState,
        app: &mut dyn NodeApp,
    ) -> Lagged {
        let book = MemoryLookup::new();
        book.add_endpoint_info(node.endpoint.addr());
        let (gone, gone_gossip, gone_router) = loopback_peer(&book).await;
        let (stays, stays_gossip, stays_router) = loopback_peer(&book).await;
        let (came, came_gossip, came_router) = loopback_peer(&book).await;
        let node_id = node.endpoint.id();

        // The subscription that stalls, and a second one that reads all the time.
        let one = JoinOptions::with_bootstrap([]).with_subscription_capacity(1);
        let stalled = node.gossip.subscribe_with_opts(topic_id, one).await;
        let (stalled_sender, mut stalled) = stalled.expect("subscribe").split();
        let sender = MeshSender::new(stalled_sender);
        let probe = node.gossip.subscribe(topic_id, vec![]).await;
        let mut probe = probe.expect("probe");
        let gone_topic = gone_gossip
            .subscribe(topic_id, vec![node_id])
            .await
            .expect("b joins");
        let mut stays_topic = stays_gossip
            .subscribe(topic_id, vec![node_id])
            .await
            .expect("c joins");

        while !(state.linked_endpoints.contains(&gone.id())
            && state.linked_endpoints.contains(&stays.id()))
        {
            let event = next_event("NeighborUp for b and c", &mut stalled).await;
            let context = parts.handler_ctx(&sender);
            gossip::handle_gossip_event(Some(Ok(event)), state, app, &context).await;
        }
        // A broadcast goes nowhere until c has its own side of the link.
        while next_event("link on the side of c", &mut stays_topic).await
            != Event::NeighborUp(node_id)
        {}

        // The reader stops here. Messages fill its queue, then b leaves and d joins.
        send_numbers(&mut stays_topic, 0..8).await;
        until_message(7, "message 7 on the probe", &mut probe).await;
        drop(gone_topic);
        while next_event("NeighborDown for b on the probe", &mut probe).await
            != Event::NeighborDown(gone.id())
        {}
        let came_topic = came_gossip
            .subscribe(topic_id, vec![node_id])
            .await
            .expect("d joins");
        while next_event("NeighborUp for d on the probe", &mut probe).await
            != Event::NeighborUp(came.id())
        {}
        // 1 at a time: with 2 paths to the node, a later number can come before an earlier one.
        // So the probe sees each of them before the next goes out, and all are in the queue of
        // the stalled reader when it reads again.
        for number in 8..600 {
            send_numbers(&mut stays_topic, number..number + 1).await;
            until_message(number, "each message on the probe", &mut probe).await;
        }

        let last = 599u32.to_le_bytes();
        let mut saw_lag = false;
        loop {
            let event = next_event("message 599 on the stalled stream", &mut stalled).await;
            if let Event::Received(message) = &event {
                if message.content[..] == last {
                    break;
                }
            } else {
                saw_lag |= event == Event::Lagged;
                let context = parts.handler_ctx(&sender);
                gossip::handle_gossip_event(Some(Ok(event)), state, app, &context).await;
            }
        }
        Lagged {
            gone,
            stays,
            came,
            saw_lag,
            _peers: [
                (gone_gossip, gone_router),
                (stays_gossip, stays_router),
                (came_gossip, came_router),
            ],
            _topics: [stays_topic, came_topic],
        }
    }

    /// A stream that ended can have lost the end of a link. The new subscription names the present
    /// neighbors only, and the next heal tick takes down the rest.
    #[cfg(feature = "host")]
    #[test]
    fn a_link_that_a_new_subscription_does_not_name_goes_at_the_next_heal_tick() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            for text in [
                "gossip stream restored (resubscribed)",
                "mesh starvation: no inbound traffic",
            ] {
                ::habilis_network_test_tracing::expect_warn("habilis_network::gossip", text);
            }
            let node = LaneNode::start().await;
            let topic_id = proto::TopicId::from_bytes([8u8; 32]);
            let topic = split::subscribe_mesh(&node.gossip, topic_id, testing::endpoint_id(9), [])
                .await
                .expect("subscribe");
            let (gossip_sender, gossip_receiver) = topic;
            let mut sender = MeshSender::new(gossip_sender);
            let mut receiver = split::spawn_split(gossip_receiver);
            let params = rendezvous_params(topic_id);
            let parts = ctx_parts(&node, &params);
            let env = ResubscribeEnv {
                gossip: &node.gossip,
                params: &params,
                parts: &parts,
            };
            let mut state = node.state();
            let (inbound, _unread) = mpsc::channel(1);
            let mut app = membership::MembershipApp::new(inbound);
            let gone = testing::endpoint_id(3);
            state.link(gone);
            state.standing.remove(&Standing::GossipOpen);

            let mut attempts = 0;
            let link = GossipLink {
                sender: &mut sender,
                receiver: &mut receiver,
                attempts: &mut attempts,
            };
            resubscribe_tick(&env, &mut state, &mut app, link)
                .await
                .expect("resubscribe");
            assert!(
                state.linked_endpoints.contains(&gone),
                "a link counts until the heal tick"
            );

            let context = parts.handler_ctx(&sender);
            run_heal(NO_GAP, &mut state, &context, &params).await;

            assert!(
                !state.linked_endpoints.contains(&gone),
                "the link that no subscription names is still counted"
            );
            node.endpoint.close().await;
        });
    }

    /// A lag drops the oldest events of a subscription, a `NeighborDown` and a `NeighborUp` among
    /// them. Gossip then gives the same subscription the changes that it missed, so the node makes
    /// no new one. The test is red with an iroh-gossip that does not.
    #[cfg(feature = "host")]
    #[test]
    fn a_lag_that_swallows_link_changes_leaves_the_links_right_with_no_new_subscription() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "gossip event stream lagged",
            );
            let node = LaneNode::start().await;
            let accepted = node.gossip.clone();
            let _router = Router::builder(node.endpoint.clone())
                .accept(iroh_gossip::ALPN, accepted)
                .spawn();
            let topic_id = proto::TopicId::from_bytes([9u8; 32]);
            let params = rendezvous_params(topic_id);
            let parts = ctx_parts(&node, &params);
            let mut state = node.state();
            let (inbound, _unread) = mpsc::channel(1);
            let mut app = membership::MembershipApp::new(inbound);

            let room =
                change_the_links_in_a_lag(&node, &parts, topic_id, &mut state, &mut app).await;

            assert!(
                room.saw_lag,
                "the reader never lagged, so the test shows nothing"
            );
            assert!(
                !state.linked_endpoints.contains(&room.gone.id()),
                "the neighbor that left during the lag is still linked"
            );
            assert!(
                state.linked_endpoints.contains(&room.came.id()),
                "the neighbor that came during the lag is not linked"
            );
            assert!(
                state.linked_endpoints.contains(&room.stays.id()),
                "a neighbor that stayed was taken down"
            );
            for endpoint in [room.gone, room.stays, room.came, node.endpoint.clone()] {
                endpoint.close().await;
            }
        });
    }

    /// A gossip actor that is gone ends the daemon, and the loop exits the process only after it
    /// has released the beacon and closed the endpoints that it owns, on its error path. An exit
    /// inside the resubscribe skips both. The check runs in a child process, because an exit
    /// inside the resubscribe ends the process.
    #[cfg(feature = "host")]
    #[test]
    fn a_fatal_resubscribe_leaves_the_exit_to_the_loop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::util::tuning::RESUBSCRIBE_MAX_ATTEMPTS;

            if env::var_os(FATAL_CHILD).is_some() {
                let node = LaneNode::start().await;
                let topic_id = proto::TopicId::from_bytes([8u8; 32]);
                let topic = split::subscribe_mesh(
                    &node.gossip,
                    topic_id,
                    iroh::SecretKey::generate().public(),
                    [],
                )
                .await
                .expect("subscribe while the actor lives");
                let (gossip_sender, gossip_receiver) = topic;
                let mut sender = MeshSender::new(gossip_sender);
                let mut receiver = split::spawn_split(gossip_receiver);
                node.stop_gossip().await;

                let secret = iroh::SecretKey::generate();
                let params = beacon::RendezvousParams {
                    doors: beacon::DoorPlan::none(),
                    topic_id,
                    id: secret.public(),
                    secret,
                    bind_ports: Vec::new(),
                    lookups: meshes::LookupOpts::loopback(),
                    relay_transport: PayloadPath::DirectOnly,
                    bootstrap_relay: None,
                    rung_tx: mpsc::unbounded_channel().0,
                    beacon_begun: transport::BeaconBegun::default(),
                    bind_options: TransportOpts::default(),
                };
                let parts = CtxParts {
                    endpoint: &node.endpoint,
                    mesh: &node.mesh,
                    author: &node.author,
                    identity: &node.identity,
                    our_pubkey: node.our_pubkey,
                    max_connections: 16,
                    rendezvous_id: testing::endpoint_id(9),
                    external_msg_tx: None,
                    sink: &node.sink,
                };
                let env = ResubscribeEnv {
                    gossip: &node.gossip,
                    params: &params,
                    parts: &parts,
                };
                let mut state = node.state();
                let (inbound, _unread) = mpsc::channel(1);
                let mut app = membership::MembershipApp::new(inbound);
                let mut attempts = 0;
                let mut outcome = Ok(());
                for _ in 0..RESUBSCRIBE_MAX_ATTEMPTS {
                    outcome = resubscribe_tick(
                        &env,
                        &mut state,
                        &mut app,
                        GossipLink {
                            sender: &mut sender,
                            receiver: &mut receiver,
                            attempts: &mut attempts,
                        },
                    )
                    .await;
                }
                println!("FATAL_RETURNED err={}", outcome.is_err());
                node.endpoint.close().await;
                return;
            }
            let mut command = process::Command::new(env::current_exe().expect("the test binary"));
            command
                .args([
                    "--exact",
                    "daemon::heal::tests::a_fatal_resubscribe_leaves_the_exit_to_the_loop",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(FATAL_CHILD, "1");
            let output = command.output().expect("run the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                stdout.contains("FATAL_RETURNED err=true"),
                "the process exited inside the resubscribe, before the loop released its endpoints: {stdout}"
            );
        });
    }

    /// What the wake tests need: a public mesh with no relay, and a member of it that holds nothing.
    #[cfg(feature = "host")]
    async fn woken_member(
        after: impl AsyncFnOnce(&mut EventLoopState, &HandlerCtx<'_>, &beacon::RendezvousParams),
    ) {
        use crate::daemon::event_loop::ctx_parts::CtxParts;
        use crate::testing::LaneNode;

        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::gossip",
            "heal: hard re-bootstrap edge",
        );
        let node = LaneNode::start().await;
        let topic_id = proto::TopicId::from_bytes([9u8; 32]);
        let topic = split::subscribe_mesh(
            &node.gossip,
            topic_id,
            iroh::SecretKey::generate().public(),
            [],
        )
        .await
        .expect("subscribe on a live actor");
        let (gossip_sender, _gossip_receiver) = topic;
        let sender = MeshSender::new(gossip_sender);
        let secret = iroh::SecretKey::generate();
        let params = beacon::RendezvousParams {
            topic_id,
            id: secret.public(),
            secret,
            bind_ports: Vec::new(),
            lookups: meshes::LookupOpts::loopback(),
            relay_transport: PayloadPath::DirectOnly,
            bootstrap_relay: None,
            rung_tx: mpsc::unbounded_channel().0,
            beacon_begun: transport::BeaconBegun::default(),
            bind_options: TransportOpts::default(),
            doors: beacon::DoorPlan::none(),
        };
        let parts = CtxParts {
            endpoint: &node.endpoint,
            mesh: &node.mesh,
            author: &node.author,
            identity: &node.identity,
            our_pubkey: node.our_pubkey,
            max_connections: 16,
            rendezvous_id: params.id,
            external_msg_tx: None,
            sink: &node.sink,
        };
        let context = parts.handler_ctx(&sender);
        let mut state = node.state();
        after(&mut state, &context, &params).await;
        node.endpoint.close().await;
    }

    /// A tick after `asleep` of wall time, on a monotonic clock that saw one heal interval.
    #[cfg(feature = "host")]
    fn tick_after(asleep: Duration) -> TickGap {
        TickGap {
            mono: Duration::from_secs(15),
            wall: asleep,
        }
    }

    /// A process that wakes holds links that are dead, and its network may be seconds away: the
    /// fast window re-grafts, where the next heal tick is 15 s later.
    #[cfg(feature = "host")]
    #[test]
    fn only_a_resume_edge_opens_the_wake_window() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            Box::pin(woken_member(async |state, context, params| {
                let tick = tick_after(Duration::from_secs(15));
                run_heal(tick, state, context, params).await;
                assert!(
                    state.wake_until.is_none(),
                    "a plain heal tick opens no window"
                );
                let woke = tick_after(Duration::from_hours(1));
                run_heal(woke, state, context, params).await;
                assert!(state.wake_until.is_some(), "a wake opens the window");
                assert!(
                    state.reclaim_until.is_none(),
                    "a wake opens no claim window"
                );
            }))
            .await;
        });
    }

    /// The network of a member that just woke may still be down, and a probe then reads "free". At
    /// the pace of the fast window, 2 such readings claim a second beacon after about 10 s. The
    /// claim walk stays on the heal tick, whose 2 readings are 15 s apart.
    #[cfg(feature = "host")]
    #[test]
    fn the_wake_window_walks_no_claim() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            Box::pin(woken_member(async |state, context, params| {
                let mut probe = None;
                let woke = tick_after(Duration::from_hours(1));
                run_heal(woke, state, context, params).await;
                let arm = CohostArm {
                    policy: CoHostPolicy::Deferred,
                    params,
                    started: Instant::now(),
                };
                let mut rendezvous = None;
                let mut pending_bind = None;
                maybe_reclaim(
                    state,
                    context,
                    &arm,
                    &mut rendezvous,
                    &mut probe,
                    &mut pending_bind,
                )
                .await;
                let walked_after_a_wake = probe.is_some() || pending_bind.is_some();
                // A lost link opens the claim window, as before.
                state.arm_reclaim(Instant::now());
                maybe_reclaim(
                    state,
                    context,
                    &arm,
                    &mut rendezvous,
                    &mut probe,
                    &mut pending_bind,
                )
                .await;
                let walked_after_a_lost_link = probe.is_some() || pending_bind.is_some();
                if let Some(probe) = probe.take() {
                    probe.abort_and_close().await;
                }
                assert!(
                    !walked_after_a_wake,
                    "a wake starts no probe before a claim"
                );
                assert!(walked_after_a_lost_link, "a lost link starts one");
            }))
            .await;
        });
    }

    /// A probe that was dialing when the process froze ends after the wake, over a connection that
    /// is dead, and reads "free". Its answer is from before the freeze. The probe goes on
    /// to its own close, and the shutdown waits for it.
    #[cfg(feature = "host")]
    #[test]
    fn the_answer_of_a_probe_of_before_a_wake_does_not_count() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            Box::pin(woken_member(async |state, context, params| {
                // Shared with the task of the probe, which says when it has closed.
                let closed = Arc::new(AtomicBool::new(false));
                let epoch = state.takeover.epoch();
                let probe = slow_to_close(Arc::clone(&closed), epoch);
                let tick = tick_after(Duration::from_secs(15));
                run_heal(tick, state, context, params).await;
                assert!(state.takeover.counts(epoch), "no wake, so it counts");
                let woke = tick_after(Duration::from_hours(1));
                run_heal(woke, state, context, params).await;
                assert!(!state.takeover.counts(epoch), "it started before");
                let next = state.takeover.epoch();
                assert!(state.takeover.counts(next), "one that starts now counts");
                let free = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
                let now = Instant::now();
                let read = event_loop::read_claim_answer(state, epoch, free, true, now);
                assert_eq!(read, None, "the answer of before the wake was read");
                // Shared with the task of the probe, which says when it has closed.
                let mut slot = Some(slow_to_close(Arc::new(AtomicBool::new(false)), epoch));
                event_loop::stop_outdated_probe(state, slot.as_mut());
                let moment = Duration::from_millis(500);
                let ended = time::timeout(moment, beacon::probe_outcome_closed(&mut slot)).await;
                assert!(ended.is_ok(), "the old probe keeps the slot after the wake");
                assert!(slot.is_none(), "the next probe finds no slot");
                // A leave right after the wake takes the probe and waits for its close.
                probe.abort_and_close().await;
                assert!(closed.load(Ordering::Acquire), "the close was waited for");
            }))
            .await;
        });
    }

    /// The dial of a probe of an old epoch is stopped at once, so its slot is free for the next probe
    /// long before the budget of a dial ends. Its task still closes its endpoint. A probe of the
    /// present epoch goes on.
    #[cfg(feature = "host")]
    #[test]
    fn a_reset_frees_the_slot_of_the_probe_that_is_out() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let mut state = testing::fresh_state();
            // Shared with the task of the probe, which says when it has closed.
            let closed = Arc::new(AtomicBool::new(false));
            let epoch = state.takeover.epoch();
            let mut slot = Some(slow_to_close(Arc::clone(&closed), epoch));
            let moment = Duration::from_millis(200);
            // The clock moves only while every task waits, so a slow machine cannot end a wait early.
            time::pause();

            event_loop::stop_outdated_probe(&state, slot.as_mut());
            let early = time::timeout(moment, beacon::probe_outcome_closed(&mut slot)).await;
            assert!(early.is_err(), "a probe of the present epoch was stopped");

            state.forget_rendezvous_verdict();
            event_loop::stop_outdated_probe(&state, slot.as_mut());
            // The next turn of the loop sees the same probe.
            event_loop::stop_outdated_probe(&state, slot.as_mut());
            let ended = time::timeout(moment, beacon::probe_outcome_closed(&mut slot)).await;
            assert!(ended.is_ok(), "the old probe did not answer in 200 ms");
            assert!(slot.is_none(), "the next probe finds no slot");

            time::sleep(moment).await;
            assert!(closed.load(Ordering::Acquire), "its close was cut short");
        });
    }

    /// A probe before a claim that dials until it is cancelled, then answers, and then closes for a
    /// while, as the task of a real one does.
    #[cfg(feature = "host")]
    // Shared with the task of the probe, which outlives the call.
    fn slow_to_close(closed: Arc<AtomicBool>, epoch: beacon::ClaimEpoch) -> beacon::RivalProbe {
        let (verdict, rx) = oneshot::channel();
        let (cancel, cancelled) = oneshot::channel();
        let (close_ended, prober_closed) = oneshot::channel();
        let task = tokio::spawn(async move {
            let _ = cancelled.await;
            let _ = verdict.send(beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection));
            time::sleep(Duration::from_millis(50)).await;
            closed.store(true, Ordering::Release);
            let _ = close_ended.send(());
        });
        beacon::RivalProbe {
            rx,
            task,
            endpoints: Vec::new(),
            stop: beacon::DialStop::Ready(cancel),
            purpose: beacon::ProbePurpose::BeforeClaim(epoch),
            closed: Some(prober_closed),
        }
    }

    /// A probe that dialed the old relay rung does not count after a change of the rung. The same
    /// rung changes nothing.
    #[cfg(feature = "host")]
    #[test]
    fn only_another_rung_ends_the_epoch_of_a_probe() {
        let _guard = ::habilis_network_test_tracing::init();
        let rung_of = |host: &str| -> iroh::RelayUrl {
            let url = format!("https://{host}.example/");
            url.parse().expect("a relay url")
        };
        for (rung, counts) in [("first", true), ("second", false)] {
            let mut state = testing::fresh_state();
            let epoch = state.takeover.epoch();
            let mut params = rendezvous_params(proto::TopicId::from_bytes([7u8; 32]));
            params.bootstrap_relay = Some(rung_of("first"));
            let decision = lookup::RungDecision {
                from: None,
                rung: Some(rung_of(rung)),
                change: lookup::RungChange::Rehome,
            };

            super::apply_rung_change(&mut state, &mut params, &mut None, decision);

            assert_eq!(state.takeover.counts(epoch), counts, "the rung {rung}");
        }
    }

    /// The tries end at the first link, also when it is the one to the rendezvous.
    #[cfg(feature = "host")]
    #[test]
    fn a_link_to_the_rendezvous_ends_the_tries() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = testing::fresh_state();
        let started = Instant::now();
        state.arm_after_start(started);
        state.note_rendezvous_link_up(started);
        // The link drops again before any member link came.
        state.rendezvous_flags.remove(&RendezvousFlag::Linked);
        assert!(
            !state.join_retry_due(started + Duration::from_secs(9)),
            "a try after the first link"
        );
    }

    #[test]
    fn is_resume_only_past_threshold() {
        let _guard = ::habilis_network_test_tracing::init();
        let threshold = Duration::from_mins(1);
        // A normal heal cadence (≤ ~15s) is never a resume.
        assert!(
            !is_resume(Duration::from_secs(0), threshold),
            "a zero gap is no resume"
        );
        assert!(
            !is_resume(Duration::from_secs(15), threshold),
            "a 15 s gap is no resume"
        );
        assert!(
            !is_resume(Duration::from_secs(59), threshold),
            "a 59 s gap is no resume"
        );
        // Exactly at the threshold is not yet a stall (strictly `>`).
        assert!(
            !is_resume(Duration::from_mins(1), threshold),
            "a one minute gap is still below the threshold"
        );
        // A multi-minute gap = the process was frozen → hard re-bootstrap.
        assert!(
            is_resume(Duration::from_secs(61), threshold),
            "a 61 s gap is a resume"
        );
        assert!(
            is_resume(Duration::from_hours(1), threshold),
            "a one hour gap is a resume"
        );
    }

    #[test]
    fn is_resume_respects_injected_threshold() {
        // The subprocess stall regression shortens the threshold via
        // the env knob; the comparison must track whatever is passed.
        let _guard = ::habilis_network_test_tracing::init();
        let short = Duration::from_secs(4);
        assert!(
            !is_resume(Duration::from_secs(3), short),
            "a 3 s gap is no resume under the injected threshold"
        );
        assert!(
            is_resume(Duration::from_secs(5), short),
            "a 5 s gap is a resume under the injected threshold"
        );
    }

    #[test]
    fn wall_resume_detects_macos_sleep_signature() {
        let _guard = ::habilis_network_test_tracing::init();
        let threshold = Duration::from_mins(1);
        // macOS sleep: the monotonic clock froze (a few seconds of
        // real post-wake time) while the wall clock jumped a full day.
        // The monotonic gap alone misses it; the divergence catches it.
        let mono_gap = Duration::from_secs(3);
        let wall_gap = Duration::from_hours(24);
        assert!(
            !is_resume(mono_gap, threshold),
            "a gap with no wall signature is no resume"
        );
        assert!(
            is_wall_resume(wall_gap, mono_gap, threshold),
            "a wall gap beside a monotonic gap is a wall resume"
        );
    }

    #[test]
    fn wall_resume_ignores_clocks_advancing_together() {
        let _guard = ::habilis_network_test_tracing::init();
        let threshold = Duration::from_mins(1);
        // Steady operation: wall and monotonic advance in lockstep, so
        // their divergence is ~0 — never a resume, whatever the cadence.
        assert!(
            !is_wall_resume(Duration::from_secs(15), Duration::from_secs(15), threshold),
            "clocks that advance together are no wall resume"
        );
        // A wall clock running slightly behind monotonic (NTP step
        // back) saturates to 0 divergence, not a spurious resume.
        assert!(
            !is_wall_resume(Duration::from_secs(10), Duration::from_secs(15), threshold),
            "a short gap pair is no wall resume"
        );
    }
}

#[cfg(kani)]
mod proofs;
