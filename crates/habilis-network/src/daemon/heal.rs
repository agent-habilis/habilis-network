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
    probe: &mut Option<beacon::RivalProbe>,
) {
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
        // reason, across the widest gap any of these deadlines can span.
        state.forget_rendezvous_verdict();
        // A probe before a claim that was dialing through the freeze ends over a dead
        // connection and reads "free": nothing may read it.
        // It stays in its slot until it ends, where the shutdown waits for the close of its
        // endpoint.
        if let Some(probe) = probe
            && probe.purpose == beacon::ProbePurpose::BeforeClaim
        {
            probe.void();
        }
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
    // A member of the LAN that was asked to be a neighbor and is still not one is asked again.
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
            let mut dead_receiver = mem::replace(link.receiver, new_receiver);
            link.sender.replace_gossip(new_sender);
            state.standing.insert(Standing::GossipOpen);
            // The dead subscription's link view is void; the fresh one
            // emits its own NeighborUps (and re-arms the probe gate).
            state.rendezvous_flags.remove(&RendezvousFlag::Linked);
            state.unlink_all();
            let context = env.parts.handler_ctx(link.sender);
            gossip::drain_queued(&mut dead_receiver, state, app, &context).await;
            // Nothing in the normal path: the guard for a splitter that ended early.
            if let Some(mut topic_receiver) = dead_receiver.into_dead() {
                gossip::drain_dead_receiver(&mut topic_receiver, state, app, &context).await;
            }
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
        Ok(topic) => {
            *attempts = 0;
            tracing::warn!(
                target: "habilis_network::gossip",
                "gossip stream restored (resubscribed)"
            );
            env.parts.sink.emit(NodeEvent::Info(
                "gossip stream restored; rejoining the mesh".to_owned(),
            ));
            let (sender, receiver) = topic.split();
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
        // homed on the new rung at the next heal/reclaim tick — `shed`, not a
        // plain drop. The old endpoint is still open and still homed on the
        // rung we are abandoning; dropping it leaves iroh to tear the socket
        // down ungracefully and leaves peers linked to a corpse until the QUIC
        // idle timeout. This fires exactly when relays are flaky, which is
        // when a graceful handover matters most.
        if let Some(mut old) = rendezvous.take() {
            // The end of the run waits for this close too.
            cohost_arm::close_the_doors(state, &mut old);
            old.shed();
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
    use crate::beacon;
    #[cfg(feature = "host")]
    use crate::daemon::cohost_arm::{CohostArm, maybe_reclaim};
    #[cfg(feature = "host")]
    use crate::daemon::config::CoHostPolicy;
    #[cfg(feature = "host")]
    use crate::daemon::event_loop::tick_gap::TickGap;
    #[cfg(feature = "host")]
    use crate::daemon::handler_ctx::HandlerCtx;
    #[cfg(feature = "host")]
    use crate::daemon::state::EventLoopState;
    #[cfg(feature = "host")]
    use crate::daemon::state::RendezvousFlag;
    #[cfg(feature = "host")]
    use crate::gossip::split;
    #[cfg(feature = "host")]
    use crate::lookup::TransportOpts;
    #[cfg(feature = "host")]
    #[cfg(feature = "host")]
    use crate::membership;
    #[cfg(feature = "host")]
    use crate::protocol::meshes;
    #[cfg(feature = "host")]
    use crate::testing;
    #[cfg(feature = "host")]
    use crate::transport;
    #[cfg(feature = "host")]
    use crate::transport::PayloadPath;
    #[cfg(feature = "host")]
    use crate::util::clock::Instant;
    #[cfg(feature = "host")]
    use iroh_gossip::proto;
    #[cfg(feature = "host")]
    use std::env;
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
    #[cfg(feature = "host")]
    /// The test binary runs the test below again, in a process of its own, with this variable set.
    #[cfg(feature = "host")]
    const FATAL_CHILD: &str = "HABILIS_TEST_FATAL_RESUBSCRIBE_CHILD";

    /// A gossip actor that is gone ends the daemon, and the loop exits the process only after it
    /// has released the beacon and closed the endpoints that it owns, on its error path. An exit
    /// inside the resubscribe skips both. The check runs in a child process, because an exit
    /// inside the resubscribe ends the process.
    #[cfg(feature = "host")]
    #[test]
    fn a_fatal_resubscribe_leaves_the_exit_to_the_loop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::{GossipLink, ResubscribeEnv, resubscribe_tick};
            use crate::daemon::event_loop::ctx_parts::CtxParts;
            use crate::testing::LaneNode;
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
                let (gossip_sender, gossip_receiver) = topic.split();
                let mut sender = transport::MeshSender::new(gossip_sender);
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

    /// A link that goes down while no subscription reads it leaves no `NeighborDown`: the new
    /// subscriber hears only of the neighbors that are live. So the links of the dead subscription
    /// do not survive the swap.
    #[cfg(feature = "host")]
    #[test]
    fn a_resubscribe_forgets_the_links_of_the_dead_subscription() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use super::{GossipLink, ResubscribeEnv, resubscribe_tick};
            use crate::daemon::event_loop::ctx_parts::CtxParts;
            use crate::testing::LaneNode;

            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "gossip stream restored",
            );
            // A resubscribe runs the starvation recovery. With no link left, the recovery dials a
            // peer that does not exist.
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::gossip",
                "mesh starvation",
            );
            ::habilis_network_test_tracing::expect_warn("iroh_gossip::net", "dial failed");
            let node = LaneNode::start().await;
            let topic_id = proto::TopicId::from_bytes([10u8; 32]);
            let topic = split::subscribe_mesh(
                &node.gossip,
                topic_id,
                iroh::SecretKey::generate().public(),
                [],
            )
            .await
            .expect("subscribe on a live actor");
            let (gossip_sender, gossip_receiver) = topic.split();
            let mut sender = transport::MeshSender::new(gossip_sender);
            let mut receiver = split::spawn_split(gossip_receiver);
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
                rendezvous_id: params.id,
                external_msg_tx: None,
                sink: &node.sink,
            };
            let env = ResubscribeEnv {
                gossip: &node.gossip,
                params: &params,
                parts: &parts,
            };
            let mut state = node.state();
            let gone = testing::endpoint_id(3);
            state.link(gone);
            let (inbound, _unread) = mpsc::channel(1);
            let mut app = membership::MembershipApp::new(inbound);
            let mut attempts = 0;

            resubscribe_tick(
                &env,
                &mut state,
                &mut app,
                GossipLink {
                    sender: &mut sender,
                    receiver: &mut receiver,
                    attempts: &mut attempts,
                },
            )
            .await
            .expect("the actor lives, so the resubscribe succeeds");

            assert!(
                !state.linked_endpoints.contains(&gone),
                "a link of the dead subscription is still held"
            );
            node.endpoint.close().await;
        });
    }

    /// One thing that happens to the links of a member.
    #[cfg(feature = "host")]
    #[derive(Debug, Clone, Copy, arbitrary::Arbitrary)]
    enum LinkEvent {
        Up(u8),
        Down(u8),
        SubscriptionReset,
    }

    /// The links of the state are the ones that are up since the last reset of the subscription.
    #[cfg(feature = "host")]
    #[test]
    fn prop_the_links_are_the_ones_up_since_the_last_reset() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            use crate::testing::LaneNode;
            use habilis_network_property::{Property, collection};
            use std::collections::BTreeSet;

            let node = LaneNode::start().await;
            Property::new(256).check(|input| {
                let events: Vec<LinkEvent> = collection(input, 0..=20, |input| {
                    let event = input.arbitrary()?;
                    Ok(event)
                })?;
                let mut state = node.state();
                let mut up = BTreeSet::new();
                for event in events {
                    match event {
                        LinkEvent::Up(peer) => {
                            let peer = testing::endpoint_id(peer % 4);
                            state.link(peer);
                            up.insert(peer);
                        }
                        LinkEvent::Down(peer) => {
                            let peer = testing::endpoint_id(peer % 4);
                            state.unlink(peer);
                            up.remove(&peer);
                        }
                        LinkEvent::SubscriptionReset => {
                            state.unlink_all();
                            up.clear();
                        }
                    }
                }
                let held: BTreeSet<_> = state.linked_endpoints.iter().copied().collect();
                assert_eq!(held, up, "the links since the last reset");
                Ok(())
            });
            node.endpoint.close().await;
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
        let (gossip_sender, _gossip_receiver) = topic.split();
        let sender = transport::MeshSender::new(gossip_sender);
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
            ::habilis_network_test_tracing::expect_warn("iroh_gossip::net", "dial failed");
            Box::pin(woken_member(async |state, context, params| {
                let mut probe = None;
                let tick = tick_after(Duration::from_secs(15));
                super::run_heal(tick, state, context, params, &mut probe).await;
                assert!(
                    state.wake_until.is_none(),
                    "a plain heal tick opens no window"
                );
                let woke = tick_after(Duration::from_hours(1));
                super::run_heal(woke, state, context, params, &mut probe).await;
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
                super::run_heal(woke, state, context, params, &mut probe).await;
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
    /// is dead, and reads "free". Its answer is from before the freeze. The probe keeps its
    /// endpoint, so it stays where the shutdown waits for it.
    #[cfg(feature = "host")]
    #[test]
    fn a_wake_voids_the_probe_that_was_in_flight() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            Box::pin(woken_member(async |state, context, params| {
                // Shared with the task of the probe, which says when it has closed.
                let closed = Arc::new(AtomicBool::new(false));
                let mut probe = Some(slow_to_close(Arc::clone(&closed)));
                let tick = tick_after(Duration::from_secs(15));
                super::run_heal(tick, state, context, params, &mut probe).await;
                let woke = tick_after(Duration::from_hours(1));
                super::run_heal(woke, state, context, params, &mut probe).await;
                // A leave right after the wake takes the probe and waits for its close.
                probe
                    .take()
                    .expect("the shutdown still finds the probe")
                    .abort_and_close()
                    .await;
                assert!(closed.load(Ordering::Acquire), "the close was waited for");

                // Shared with the task of the probe, which says when it has closed.
                let mut unread = Some(slow_to_close(Arc::new(AtomicBool::new(false))));
                super::run_heal(woke, state, context, params, &mut unread).await;
                let read = time::timeout(
                    Duration::from_millis(500),
                    beacon::probe_outcome_closed(&mut unread),
                )
                .await;
                assert!(read.is_err(), "nothing reads its verdict");
                assert!(unread.is_none(), "the slot is free again");
            }))
            .await;
        });
    }

    /// A probe before a claim that dials until it is cancelled, then closes for a while, and then
    /// answers, as the task of a real one does.
    #[cfg(feature = "host")]
    // Shared with the task of the probe, which outlives the call.
    fn slow_to_close(closed: Arc<AtomicBool>) -> beacon::RivalProbe {
        let (verdict, rx) = oneshot::channel();
        let (cancel, cancelled) = oneshot::channel();
        let task = tokio::spawn(async move {
            let _ = cancelled.await;
            time::sleep(Duration::from_millis(50)).await;
            closed.store(true, Ordering::Release);
            let _ = verdict.send(beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection));
        });
        beacon::RivalProbe {
            rx,
            task,
            endpoints: Vec::new(),
            cancel: Some(cancel),
            purpose: beacon::ProbePurpose::BeforeClaim,
            void: false,
            closed: None,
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
