//! The `select!` event loop itself — the bulk of the daemon.
//!
//! [`run`] sets up per-session state then drives [`event_loop`], which
//! multiplexes external inputs (stdin / IPC / gossip), time-driven
//! maintenance (heartbeat, sweep, heal, backfill, reclaim), and
//! shutdown. The orchestration lives here; the behavioral subsystems are
//! crate-root siblings (`crate::{gossip,lifecycle,beacon,lookup}`), and
//! the daemon-internal plumbing (`config`/`ctx`/`ipc`/`state`/`timers`/
//! `setup`) are siblings under `super`.

#[cfg(feature = "host")]
use super::setup;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use crate::daemon::state::TestHold;
use crate::daemon::state::{BeaconNote, Overlay, RendezvousFlag, Standing};
#[cfg(feature = "multihop")]
use crate::protocol;
#[cfg(not(target_arch = "wasm32"))]
use crate::topology::OwnNetworks;
use crate::{chunk_fetch, lookup, transport};
use iroh_gossip as net;
use n0_future::boxed::BoxStream;
use n0_future::{stream, time};
#[cfg(feature = "host")]
use serde::de;
use std::{future, mem, path, process};
pub(super) mod ctx_parts;
mod event_loop_error;
pub(super) mod tick_gap;

use iroh::EndpointId;
#[cfg(feature = "multihop")]
use std::collections::{BTreeSet, HashSet};

#[cfg(feature = "multihop")]
use habilis_network_iroh_multihop_transport::{AppId, CostRefresh};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
#[cfg(feature = "multihop")]
use iroh::RelayUrl;
use iroh::endpoint::RelayStatus;
use iroh::{Endpoint, EndpointAddr, Watcher as _};
use iroh_gossip::{Error as ApiError, Event, GossipReceiver, GossipSender};
use tokio::sync::{broadcast, mpsc, oneshot};
#[cfg(feature = "host")]
use tokio::task;

#[cfg(feature = "host")]
use crate::daemon::state_file::StateFile;
use crate::gossip::event::{NodeEvent, NodeSink};
use crate::gossip::join_stall::{JoinWatch, StallFacts, is_directory};
use crate::protocol::meshes::{LookupOpts, MeshName, RelayChoice};
use crate::protocol::messages::Authored;
use crate::protocol::{Mesh, MeshId, Nickname, UnixSecs};
use crate::transport::{IpcMessage, MeshSender};
use crate::util::clock::{Instant, SystemTime, millis_saturating};
use crate::util::jitter::Spread;
// The timer-driver clock, distinct from `clock::Instant` off wasm32 (there it is
// `tokio::time::Instant`). Aliased rather than path-qualified, matching
// `daemon::state` / `daemon::app`.
use crate::util::tuning::{
    ALIVE_INTERVAL, CLAIM_TURN_STEP, DIGEST_ROUND_TICK, LINKSTATE_INTERVAL, RECLAIM_INTERVAL,
    STATE_REFRESH, backfill_interval, heal_interval, sweep_interval,
};
use n0_future::time::Instant as TokioInstant;
// Gated with `spawn_orphan_watch`, its only caller.
use crate::{beacon, gossip, lifecycle};

use super::app::NodeDriver;
use super::claim_gate::{ClaimGate, Probe, Reading};
use super::cohost_arm::{
    CohostArm, LadderFacts, StartupWait, apply_bind_outcome, apply_holder_answer_with_bind,
    apply_later_rung_answer, arm_holder_probe, claims_at_startup, epoch_to_probe_in,
    maybe_cohost_with_bind, maybe_reclaim, note_rival_holds, offer_to_the_new_holder,
    reads_ladder_while_unmeshed, release_rendezvous, start_holder_probe_if_due,
    start_later_rung_probe_if_due, verdict_after_known_holders,
};
use super::config::{
    CoHostPolicy, DriverMode, EventLoopConfig, MeshSpec, RendezvousConfig, RuntimeConfig,
    TransportSet,
};
#[cfg(feature = "host")]
use super::daemon_lock::DaemonLock;
use super::door_links::{self, answer_knock, holder_room, take_door_answer};
use super::handler_ctx::HandlerCtx;
use super::heal::{
    GossipLink, ResubscribeEnv, apply_rung_change, resubscribe_tick, retry_join, run_heal,
};
#[cfg(feature = "host")]
use super::keep_fresh::KeepFresh;
#[cfg(feature = "host")]
use super::kept_socket::{KeptSocket, ServeSpawner};
#[cfg(feature = "host")]
use super::locks_folder::LocksFolder;
use super::shutdown::{
    OwnedEndpoints, OwnedFiles, QuitParams, announce_departure, ending, never_quit,
};
use super::state::{EventLoopState, FrameOverheads, MeshChunks, MeshSecrets};
use super::takeover::{self, Due, Ended, Refusal};
use super::{shutdown, timers};
use crate::protocol::Channel;
use ctx_parts::CtxParts;
pub use event_loop_error::EventLoopError;
use tick_gap::TickGap;

use crate::daemon::state;
#[cfg(feature = "host")]
use crate::transport::ipc;
#[cfg(feature = "multihop")]
use crate::transport::underlay_webrtc;
use crate::transport::{probe, webrtc};
use crate::util::requests::Requests;
use crate::util::version;
use tokio::sync::Notify;
/// Never returns normally — exits the process on ctrl-c / SIGTERM.
///
/// The engine loop is generic over the application: `app` implements
/// [`NodeDriver`] (the shipped application supplies the only production impl), and its
/// two typed driver inputs — the in-process `session_rx` (in-process) and the
/// localhost binding's `http_rx` — are threaded here so the
/// loop never names an application payload type.
///
/// # Errors
/// Propagates a fatal setup/transport error that terminates the event loop.
///
/// # Examples
///
/// It runs the event loop of a node until it stops. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::embed::NodeDriver;
/// use habilis_network::runtime::{EventLoopConfig, run};
///
/// # async fn demo<Driver: NodeDriver>(config: EventLoopConfig, app: Driver) {
/// let _ = run(config, app, None, None).await;
/// # }
/// ```
pub fn run<Driver: NodeDriver>(
    config: EventLoopConfig,
    app: Driver,
    session_rx: Option<mpsc::Receiver<Driver::Session>>,
    http_rx: Option<mpsc::Receiver<Driver::Http>>,
) -> impl Future<Output = Result<(), EventLoopError>> {
    // Wrapped at the call, so that a run that drops before its first poll closes the reply channels too.
    let (session_rx, http_rx) = (Requests(session_rx), Requests(http_rx));
    async move {
        // Held until the run returns, on every path: a start that fails or is refused, and the end of
        // the loop. A CLI run that exits the process on its quit never drops it.
        #[cfg(all(unix, feature = "host"))]
        let _default_after = shutdown::DefaultAfterRun::arm(owns_signals(&config.runtime.driver));
        run_checked(config, app, session_rx, http_rx)
            .await
            .map_err(EventLoopError::internal)
    }
}

/// The overheads of this session, each a probe of a real frame, and the page overhead of the longest nickname.
fn frame_overheads(mesh: &MeshId, author: &Nickname) -> FrameOverheads {
    // Thirty-two scalars of four UTF-8 bytes each: the longest that a nickname can be on the wire.
    let longest = Nickname::try_new(&"😀".repeat(32))
        .expect("thirty-two emoji are a valid nickname: thirty-two scalars, none forbidden");
    FrameOverheads {
        state: habilis_network_doc::frame_overhead(Channel::State, mesh, author),
        meta: habilis_network_doc::frame_overhead(Channel::Meta, mesh, author),
        page: habilis_network_doc::page_frame_overhead(mesh, author),
        worst_page: habilis_network_doc::page_frame_overhead(mesh, &longest),
    }
}

async fn run_checked<Driver: NodeDriver>(
    config: EventLoopConfig,
    app: Driver,
    session_rx: Requests<Driver::Session>,
    http_rx: Requests<Driver::Http>,
) -> Result<()> {
    let EventLoopConfig {
        mut mesh,
        transports,
        endpoints,
        mut rendezvous,
        mut runtime,
    } = config;

    // Every driver-derived fact in one place. Only the CLI exits the
    // process on quit and binds the unix socket; in-process drivers
    // (in-process: library API or MCP) take typed requests on `session_rx` instead.
    let exit_on_quit = matches!(runtime.driver, DriverMode::Cli);
    let owned = OwnedEndpoints::new(endpoints.router, endpoints.endpoint_owner, &transports);
    let Some(entry) = enter_run(&mut runtime, &mesh, owned, &mut rendezvous, exit_on_quit).await?
    else {
        return Ok(());
    };
    let _run_guard = entry.run_guard;
    #[cfg(feature = "host")]
    let state_file = host_state_file(&app, &mesh, &mut runtime, exit_on_quit, entry.claim.named);
    #[cfg(not(feature = "host"))]
    let state_file = runtime.state_file.take();
    let started = Instant::now();
    let leave_label = leave_label(&mesh);
    let chunks = open_run_chunks(&runtime, &mesh, &entry.owned, &mut rendezvous).await?;
    let mut state: EventLoopState = initial_state(
        mesh.keys.for_mesh(&mesh.mesh),
        MeshSecrets {
            password: mesh.mesh_password.take(),
            key: mesh.mesh_key.take(),
        },
        &transports,
        started,
        state_file,
        frame_overheads(&mesh.mesh, &mesh.author),
        chunks,
    );
    #[cfg(feature = "host")]
    {
        state.keep_fresh = entry.claim.kept;
    }
    let (ipc_rx, owned_files) = open_run_control_socket(
        entry.ipc_disabled,
        &runtime,
        (&mesh.mesh, &mesh.author),
        &entry.owned,
        &mut state,
        &mut rendezvous,
    )
    .await?;
    // The shared files of the run are made and its socket is bound: a start can take the locks folder again.
    #[cfg(feature = "host")]
    drop(entry.claim.hold);
    let fetch_rx = wire_fetches(&mut state, mesh.mint_mesh.take());
    let (direct_rx, path_rx, send_started_rx) = wire_transports(
        &mut state,
        &endpoints.endpoint,
        transports,
        &mut runtime,
        &rendezvous.rendezvous_params,
    );
    let relay_refused_rx = wire_relay_refused(&state);

    let (rendezvous_state, rival_probe, rung_reports) = start_rendezvous(
        &mut state,
        &rendezvous.rendezvous_params,
        &endpoints.endpoint,
        rendezvous.cohost,
    )
    .await;
    let (sender, receiver) = join_gossip(&mut state, endpoints.topic);

    // Arrival announce is deferred to the first `NeighborUp` — see
    // `gossip::handle_gossip_event`.

    let intervals = build_maintenance_intervals().await;

    // Flip `ready` to `true` only once the daemon can actually serve, then
    // re-write the state file (the earlier write reported `ready: false`) and
    // emit the `ready` event.
    //
    // "Serving" means: in CLI mode the IPC socket is bound — `spawn_ipc_rx`
    // binds *synchronously*, so a `Some` receiver proves an accepting socket
    // exists and a gate that observes the flag is guaranteed a subsequent
    // `poll`/`msg` connect succeeds. A bind failure never gets here: it ends the run above.
    // A `None` is a CLI run with no runtime base, which has no socket and is not ready.
    // In-process mode (in-process) has no socket by design (`req_rx` drives it)
    // and no `--state-file`, so it is always considered serving.
    //
    // The event is emitted *here*, beside the flag, rather than in `setup`:
    // there it announced a socket that had not been bound, so a client acting
    // on `ready` could race the listener. The two readiness signals — the
    // stdout event and the state-file flag a readiness gate polls — now
    // have one source and cannot disagree.
    if entry.ipc_disabled || ipc_rx.0.is_some() {
        announce_ready(
            &mut state,
            runtime.sink.as_ref(),
            &mesh.mesh,
            &mesh.name,
            &mesh.author,
        );
    }

    // `router` stays owned in this scope so its accept loop outlives
    // the event loop below (dropping it makes the daemon unreachable
    // to new peers).
    //
    // `Box::pin` keeps the event-loop future off `run`'s stack frame, so
    // `run` — and every caller that awaits it up through `cli::dispatch`
    // — stays under clippy's `large_futures` threshold. The future's
    // size is target-dependent (it crosses the limit on x86_64-linux but
    // not aarch64-macOS), so boxing the single await is more robust than
    // shaving struct fields.
    Box::pin(event_loop(EventLoop {
        sender,
        receiver,
        gossip: endpoints.gossip,
        endpoint: endpoints.endpoint,
        mesh: mesh.mesh,
        name: mesh.name,
        leave_label,
        author: mesh.author,
        sink: runtime.sink,
        max_connections: runtime.max_connections,
        state,
        app,
        ipc_rx,
        intervals,
        rendezvous: rendezvous_state,
        rival_probe,
        rendezvous_params: rendezvous.rendezvous_params,
        rung_rx: rendezvous.rung_rx,
        knock_rx: rendezvous.knock_rx,
        rung_probe: rendezvous.rung_probe,
        prober_closes: rendezvous.prober_closes,
        rung_reports,
        cohost: rendezvous.cohost,
        started,
        external_quit_rx: entry.external_quit_rx,
        external_req_rx: session_rx,
        external_msg_tx: entry.external_msg_tx,
        quit_rx: entry.quit_rx,
        exit_on_quit,
        http_rx,
        unicast_rx: Some(endpoints.unicast_rx),
        chunk_rx: endpoints.chunk_rx,
        fetch_rx,
        lan_contacts: endpoints.lan_contacts,
        direct_rx,
        path_rx,
        send_started_rx,
        relay_refused_rx,
        owned: entry.owned,
        owned_files,
    }))
    .await
}

/// What a run takes before it makes a file: the endpoints that it owns, its quit channel, the channels of its driver,
/// and on a host the claim of its files ([`claim_host`]).
struct RunEntry {
    owned: OwnedEndpoints,
    quit_rx: mpsc::Receiver<()>,
    external_quit_rx: Option<mpsc::Receiver<()>>,
    external_msg_tx: Option<broadcast::Sender<Authored>>,
    ipc_disabled: bool,
    // Held for the run: the signal handlers end with it.
    run_guard: shutdown::RunGuard,
    #[cfg(feature = "host")]
    claim: HostClaim,
}

/// The [`RunEntry`] of a host run. `None`: a quit came while the run waited for its claim, and the run closed the
/// endpoints and the probes of its setup.
#[cfg(feature = "host")]
async fn enter_run(
    runtime: &mut RuntimeConfig,
    mesh: &MeshSpec,
    owned: OwnedEndpoints,
    rendezvous: &mut RendezvousConfig,
    exit_on_quit: bool,
) -> Result<Option<RunEntry>> {
    let (mut quit_rx, run_guard, owned) =
        take_quit_channel(runtime, exit_on_quit, owned, rendezvous).await?;
    let (mut external_quit_rx, external_msg_tx, ipc_disabled) =
        driver_channels(&mut runtime.driver);
    let quits = (&mut quit_rx, &mut external_quit_rx);
    let Some(claim) = claim_host(runtime, mesh, &owned, rendezvous, quits).await? else {
        return Ok(None);
    };
    Ok(Some(RunEntry {
        owned,
        quit_rx,
        external_quit_rx,
        external_msg_tx,
        ipc_disabled,
        run_guard,
        claim,
    }))
}

/// The [`RunEntry`] of a run with no files to claim, which has no wait to quit.
#[cfg(not(feature = "host"))]
async fn enter_run(
    runtime: &mut RuntimeConfig,
    _mesh: &MeshSpec,
    owned: OwnedEndpoints,
    rendezvous: &mut RendezvousConfig,
    exit_on_quit: bool,
) -> Result<Option<RunEntry>> {
    let (quit_rx, run_guard, owned) =
        take_quit_channel(runtime, exit_on_quit, owned, rendezvous).await?;
    let (external_quit_rx, external_msg_tx, ipc_disabled) = driver_channels(&mut runtime.driver);
    Ok(Some(RunEntry {
        owned,
        quit_rx,
        external_quit_rx,
        external_msg_tx,
        ipc_disabled,
        run_guard,
    }))
}

/// Gives the state the mint of the creator, which backs the `invite` command, and the fetches of the run: they report
/// on a channel that the loop reads.
fn wire_fetches(
    state: &mut EventLoopState,
    mint_mesh: Option<Mesh>,
) -> mpsc::UnboundedReceiver<chunk_fetch::FetchDone> {
    state.mint_mesh = mint_mesh;
    let (fetch_tx, fetch_rx) = mpsc::unbounded_channel();
    state.fetches = chunk_fetch::Fetches::new(fetch_tx);
    fetch_rx
}

/// What the driver hands the loop: its quit and message channels, and whether the loop binds the
/// unix socket. The driver keeps a quit channel that never fires, and its other fields.
fn driver_channels(
    driver: &mut DriverMode,
) -> (
    Option<mpsc::Receiver<()>>,
    Option<broadcast::Sender<Authored>>,
    bool,
) {
    match driver {
        DriverMode::Cli => (None, None, false),
        DriverMode::InProcess {
            msg_tx, quit_rx, ..
        } => (
            Some(mem::replace(quit_rx, never_quit())),
            msg_tx.take(),
            true,
        ),
    }
}

/// Whether the driver owns the process, and so its signals: only the CLI does. An in-process
/// node lives in a process that another program owns.
const fn owns_signals(driver: &DriverMode) -> bool {
    matches!(driver, DriverMode::Cli)
}

/// The receiver of the IPC commands, and the files that the run owns.
type ControlSocket<Ipc> = (Requests<IpcMessage<Ipc>>, OwnedFiles);

/// The receiver of the IPC commands, and the socket that the run keeps.
#[cfg(feature = "host")]
type BoundSocket<Cmd> = (Option<mpsc::Receiver<IpcMessage<Cmd>>>, Option<KeptSocket>);

/// The control socket of the daemon, bound here, before the caller marks the session ready, and the
/// files that the run owns under the runtime base. No socket (`None`) when the driver has none:
/// in-process drivers take requests on their own channel.
///
/// # Errors
/// The bind of the socket failed. A CLI daemon with no control socket cannot be told anything, so
/// the run ends instead of serving without it.
#[cfg(feature = "host")]
fn control_socket<Ipc: de::DeserializeOwned + Send + 'static>(
    disabled: bool,
    runtime_base: Option<&path::Path>,
    mesh_id: &MeshId,
    author: &Nickname,
    // The IPC task keeps a handle to the sink after this call returns.
    sink: &Arc<dyn NodeSink>,
    state: &mut EventLoopState,
) -> Result<ControlSocket<Ipc>> {
    let (ipc_rx, kept) = spawn_ipc_rx(disabled, runtime_base, mesh_id, author, sink)?;
    let owned = owned_files(runtime_base, mesh_id, author, ipc_rx.is_some());
    state.keep_fresh.keep_socket(kept);
    Ok((Requests(ipc_rx), owned))
}

/// [`control_socket`] for the run, which ends at once when the socket cannot bind, before the node joins the gossip:
/// a node with no control socket never serves. The endpoints and the probes of setup close first, as a refused start
/// does, so that nothing is dropped without a close.
#[cfg(feature = "host")]
async fn open_run_control_socket<Ipc: de::DeserializeOwned + Send + 'static>(
    disabled: bool,
    runtime: &RuntimeConfig,
    (mesh_id, author): (&MeshId, &Nickname),
    owned: &OwnedEndpoints,
    state: &mut EventLoopState,
    rendezvous: &mut RendezvousConfig,
) -> Result<ControlSocket<Ipc>> {
    let base = runtime.runtime_base.as_deref();
    match control_socket(disabled, base, mesh_id, author, &runtime.sink, state) {
        Ok(socket) => Ok(socket),
        Err(error) => {
            tokio::join!(owned.clone().close(), release_setup_probes(rendezvous));
            Err(error)
        }
    }
}

/// A browser binds no control socket. The loop keeps its IPC `select!` arm — `IpcMessage` is
/// portable — and the arm simply never fires.
#[cfg(not(feature = "host"))]
#[expect(
    clippy::unused_async,
    reason = "the same signature as the version for a target with a socket, so the caller is one call"
)]
async fn open_run_control_socket<Ipc: Send + 'static>(
    _disabled: bool,
    _runtime: &RuntimeConfig,
    _identity: (&MeshId, &Nickname),
    _owned: &OwnedEndpoints,
    _state: &mut EventLoopState,
    _rendezvous: &mut RendezvousConfig,
) -> Result<ControlSocket<Ipc>> {
    Ok((Requests(None), OwnedFiles::default()))
}

/// The loop's quit channel. Only the CLI driver registers the process-wide signal handlers. A
/// handler stays for the rest of the process once it is registered, so an in-process node that
/// registered one would catch its embedder's ctrl-c while it runs and after it ended. It gets a
/// quit channel that never fires instead; shutdown comes from `external_quit_rx` or a drop. A
/// browser has no process signals to listen for.
///
/// The run takes its quit channel before it writes the state file: a signal that came before the
/// handlers would end the process with the default action and leave the file.
#[cfg(feature = "host")]
fn quit_channel(
    runtime: &RuntimeConfig,
    exit_on_quit: bool,
) -> Result<(mpsc::Receiver<()>, shutdown::RunGuard)> {
    use anyhow::Context as _;
    if owns_signals(&runtime.driver) {
        shutdown::spawn_quit_signal_tasks(exit_on_quit, runtime.owner, runtime.exit_when_owner_lost)
            .context("the termination signal handlers could not be registered")
    } else {
        Ok((never_quit(), None))
    }
}

#[cfg(not(feature = "host"))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the same signature as the version for a target with signals, so the caller is one call"
)]
fn quit_channel(
    runtime: &RuntimeConfig,
    _exit_on_quit: bool,
) -> Result<(mpsc::Receiver<()>, shutdown::RunGuard)> {
    let _ = owns_signals(&runtime.driver);
    Ok((never_quit(), None))
}

/// The quit channel of the run and the endpoints that it owns. A failed registration closes those
/// endpoints before it returns, as a refused claim does, so that nothing is dropped without a close.
async fn take_quit_channel(
    runtime: &RuntimeConfig,
    exit_on_quit: bool,
    owned: OwnedEndpoints,
    rendezvous: &mut RendezvousConfig,
) -> Result<(mpsc::Receiver<()>, shutdown::RunGuard, OwnedEndpoints)> {
    match quit_channel(runtime, exit_on_quit) {
        Ok((quit_rx, run_guard)) => Ok((quit_rx, run_guard, owned)),
        Err(error) => {
            tokio::join!(owned.close(), release_setup_probes(rendezvous));
            Err(error)
        }
    }
}

/// Stops the relay list walk and waits for the closes of the endpoints that read the busy rungs at setup, for a
/// run that ends before its loop starts. The end of the loop does the same in `finish`, and the callers run it at
/// the same time as the close of the owned endpoints, as `finish` does. Without it, a refused start hands those
/// closes to tasks that nobody waits for: one that a runtime drop cuts off leaves its endpoint open, and iroh logs
/// an ERROR for it.
async fn release_setup_probes(rendezvous: &mut RendezvousConfig) {
    if let Some(rung_probe) = rendezvous.rung_probe.take() {
        rung_probe.stop_and_wait().await;
    }
    super::cohost_arm::wait_for_prober_closes(mem::take(&mut rendezvous.prober_closes)).await;
}

/// Whether the member key and the run counter stay at a clean end. A state file that the caller named, or an
/// owner of the run, is what ties a kept member key to one node: the default path of a run with neither is
/// not named by anyone, and the key leaves with the run.
#[cfg(feature = "host")]
fn keeps_identity(explicit_state_file: bool, has_owner: bool) -> bool {
    explicit_state_file || has_owner
}

/// What a host daemon holds while it runs: the lock of the one live daemon of this nickname on the mesh, which setup
/// took before it created a file. The run holds it until it ends, after it removed its files. Gives the
/// [`HostClaim`] of the run.
///
/// A caller can keep a setup and start its run later. If a cleaner deleted the lock file in that time, another start
/// can hold a new lock file at the path, and this run would bind the socket and use the chunk folder of that daemon.
/// The refresh restores a deleted lock file only once the run is on, so the run ends here, before it makes a shared
/// file, when the path no longer names its lock file. The check takes the locks folder, and the run holds it
/// ([`HostClaim::hold`]) until it made its shared files and bound its socket: a twin start takes a new lock file only
/// while it holds that folder.
///
/// The wait for the folder ends on a quit of either channel in `quits`, the signals and the driver: the run then
/// closes the endpoints and the probes of its setup and ends with no error (`None`), as a refused claim does with its
/// error. A leave that comes in the wait does not wait for the cap of the folder.
#[cfg(feature = "host")]
async fn claim_host(
    runtime: &mut RuntimeConfig,
    mesh: &MeshSpec,
    owned: &OwnedEndpoints,
    rendezvous: &mut RendezvousConfig,
    quits: (&mut mpsc::Receiver<()>, &mut Option<mpsc::Receiver<()>>),
) -> Result<Option<HostClaim>> {
    let (quit_rx, external_quit_rx) = quits;
    let lock: Option<DaemonLock> = runtime.daemon_lock.take();
    let start: Option<Result<Option<LocksFolder>>> = match lock.as_ref() {
        Some(held) => tokio::select! {
            start = setup::hold_run_start(held, &mesh.mesh, &mesh.author) => Some(start.map(Some)),
            _ = quit_rx.recv() => None,
            _ = recv_opt(external_quit_rx) => None,
        },
        None => Some(Ok(None)),
    };
    let start_hold = match start {
        Some(Ok(start_hold)) => start_hold,
        Some(Err(refusal)) => {
            tokio::join!(owned.clone().close(), release_setup_probes(rendezvous));
            return Err(refusal);
        }
        None => {
            tokio::join!(owned.clone().close(), release_setup_probes(rendezvous));
            return Ok(None);
        }
    };
    Ok(Some(HostClaim {
        named: runtime.state_file.take(),
        kept: keep_fresh(lock, mesh, runtime),
        hold: start_hold,
    }))
}

/// What a host run holds once its claim stands.
#[cfg(feature = "host")]
struct HostClaim {
    /// The state file that the caller named.
    named: Option<path::PathBuf>,
    /// The files that the state refresh keeps fresh, the lock file among them.
    kept: KeepFresh,
    /// The hold of the locks folder for the start of the run, until it made its shared files and bound its socket.
    hold: Option<LocksFolder>,
}

/// The state file of a host daemon, seeded by the app: the one that the caller named, or the default path of a CLI
/// daemon. `None` when there is no file to write: an in-process session that keeps no file.
#[cfg(feature = "host")]
fn host_state_file<Driver: NodeDriver>(
    app: &Driver,
    mesh: &MeshSpec,
    runtime: &mut RuntimeConfig,
    exit_on_quit: bool,
    named_path: Option<path::PathBuf>,
) -> Option<StateFile> {
    let keeps_identity = keeps_identity(named_path.is_some(), runtime.owner.is_some());
    let state_file: Option<StateFile> = named_path
        .or_else(|| {
            let base = runtime.runtime_base.as_deref()?;
            exit_on_quit.then(|| setup::default_state_path(base, &mesh.mesh, &mesh.author))
        })
        .map(|path| {
            if exit_on_quit {
                // A process runs 1 CLI daemon, so there is no second path to keep.
                let _ = shutdown::STATE_FILE_OF_PROCESS.set(path.clone());
            }
            let owner_pid = runtime.owner.map(shutdown::Owner::pid);
            let pubkey = mesh.keys.session.author_key();
            let file = StateFile::new(path, &mesh.mesh, &mesh.author, &mesh.name, &pubkey)
                .base(runtime.runtime_base.clone())
                .keeps_identity(keeps_identity);
            file.topic(mesh.topic_string.as_deref())
                .owner_pid(owner_pid)
        });
    // Seed the state file with the application's own discovery fields before readiness is
    // advertised: the local client reads them from this mode-600 file.
    app.init_state_file(state_file.as_ref());
    state_file
}

/// The label of the departure line: a topic gossip shows `topic` plus the raw string it was
/// derived from (the name is lossy, and the wording mirrors the `joined topic …` startup line),
/// every other gossip its `#name`.
fn leave_label(mesh: &MeshSpec) -> String {
    mesh.topic_string.as_deref().map_or_else(
        || format!("#{}", mesh.name),
        |raw_topic| format!("topic {raw_topic}"),
    )
}

/// [`open_chunks`] for the run, which ends at once when the store cannot open: it closes the endpoints and the
/// probes of setup first, as a refused start does, so that nothing is dropped without a close.
async fn open_run_chunks(
    runtime: &RuntimeConfig,
    mesh: &MeshSpec,
    owned: &OwnedEndpoints,
    rendezvous: &mut RendezvousConfig,
) -> Result<MeshChunks> {
    match open_chunks(runtime.runtime_base.as_deref(), &mesh.mesh, &mesh.author) {
        Ok(chunks) => Ok(chunks),
        Err(error) => {
            tokio::join!(owned.clone().close(), release_setup_probes(rendezvous));
            Err(error)
        }
    }
}

/// The chunk store of this run: in the folder of the node under the runtime base, and in memory when there is no
/// runtime base.
fn open_chunks(
    runtime_base: Option<&path::Path>,
    mesh: &MeshId,
    author: &Nickname,
) -> Result<MeshChunks> {
    #[cfg(feature = "host")]
    if let Some(base) = runtime_base {
        use crate::util;
        util::ensure_mesh_runtime_dir(base, mesh.as_str())?;
        let folder = setup::default_chunks_path(base, mesh, author);
        return Ok(MeshChunks::open(Some(&folder))?);
    }
    #[cfg(not(feature = "host"))]
    let _ = (runtime_base, mesh, author);
    Ok(MeshChunks::open(None)?)
}

/// The files that this run made under the runtime base: the chunk folder of its store, and the
/// control socket when it bound one. A browser and a run with no runtime base made none.
#[cfg(feature = "host")]
fn owned_files(
    runtime_base: Option<&path::Path>,
    mesh: &MeshId,
    author: &Nickname,
    bound_socket: bool,
) -> OwnedFiles {
    let Some(base) = runtime_base else {
        return OwnedFiles::default();
    };
    let socket = bound_socket.then(|| path::PathBuf::from(ipc::socket_path(base, mesh, author)));
    OwnedFiles {
        socket,
        chunks: Some(setup::default_chunks_path(base, mesh, author)),
    }
}

/// Removes the files that the run made, unless another daemon of this nickname holds the lock file that a cleaner
/// deleted under this daemon: that daemon bound the control socket at the same path and uses the same chunk folder.
/// The refresh keeps its locks in the loop state, which drops them after the state file: the lock of the member key
/// lives while the drop of the state file removes the member key. The removal of the chunk folder runs on a blocking
/// worker, as it can take thousands of files.
#[cfg(feature = "host")]
async fn release(state: &mut EventLoopState, owned: OwnedFiles) {
    let Some(aside) = state.keep_fresh.release(&owned).await else {
        return;
    };
    let removed = task::spawn_blocking(move || shutdown::remove_set_aside(&aside)).await;
    if let Err(error) = removed {
        tracing::warn!(target: "habilis_network::lifecycle", %error, "the end of the run did not remove its chunk folder");
    }
}

/// The files of this run that the state refresh keeps fresh: the daemon lock, the files of the member key, and the
/// chunk folder.
#[cfg(feature = "host")]
fn keep_fresh(
    daemon_lock: Option<DaemonLock>,
    mesh: &MeshSpec,
    runtime: &RuntimeConfig,
) -> KeepFresh {
    let chunk_folder: Option<path::PathBuf> = runtime
        .runtime_base
        .as_deref()
        .map(|base| setup::default_chunks_path(base, &mesh.mesh, &mesh.author));
    KeepFresh::new(
        daemon_lock,
        mesh.keys.key_lock.clone(),
        mesh.keys.keys_state.as_deref(),
        chunk_folder,
    )
}

/// The state file a daemon seeds its state with: a host daemon has one, and a browser keeps its path.
#[cfg(feature = "host")]
type StateFileSeed = Option<StateFile>;
#[cfg(not(feature = "host"))]
type StateFileSeed = Option<path::PathBuf>;

/// The event loop's state, with the mesh's identity and secrets moved in. The state file goes
/// with it, so the first write the loop makes lands in the right place.
fn initial_state(
    // The loop holds the keys across `&mut state`, so it keeps shared handles.
    keys: state::RunKeys,
    secrets: MeshSecrets,
    transports: &TransportSet,
    started: Instant,
    state_file: StateFileSeed,
    overheads: FrameOverheads,
    chunks: MeshChunks,
) -> EventLoopState {
    #[cfg(not(feature = "host"))]
    drop(state_file);
    EventLoopState::new(
        state::StateInit {
            #[cfg(feature = "host")]
            state_file,
            keys,
            secrets,
            overheads,
            chunks,
            // The *same* table the Router's signal acceptor holds, not a fresh
            // one: the cap only counts if both roles count against it together.
            webrtc_admission: transports.webrtc_admission.clone(),
            address_book: transports.address_book.clone(),
            webrtc_ice: transports.webrtc_ice,
        },
        started,
    )
}

/// Keeps a watch on the own interfaces, which the place of a direct path is read from. A browser
/// names no interface.
#[cfg(not(target_arch = "wasm32"))]
async fn watch_own_networks(state: &mut EventLoopState) {
    state.own_networks = OwnNetworks::watch().await;
}

/// The peers that close a gossip dial of ours as relay-only report to the receiver that this
/// returns, through the sink of the admission table. The channel never closes: the table holds
/// the sender for the life of the loop.
fn wire_relay_refused(state: &EventLoopState) -> mpsc::UnboundedReceiver<probe::RelayRefused> {
    let (sink, refused) = mpsc::unbounded_channel();
    state.webrtc_admission.set_relay_refused_sink(sink);
    refused
}

/// Wires the transports, and what the runtime says of this node, into the state, and returns the receivers of the three channels that
/// report back to the loop: the direct-path probes, the path watchers and the failed flushes.
fn wire_transports(
    state: &mut EventLoopState,
    endpoint: &Endpoint,
    transports: TransportSet,
    runtime: &mut RuntimeConfig,
    rendezvous_params: &beacon::RendezvousParams,
) -> (
    mpsc::UnboundedReceiver<probe::DirectOutcome>,
    mpsc::UnboundedReceiver<probe::PathChange>,
    mpsc::UnboundedReceiver<EndpointId>,
) {
    #[cfg(feature = "multihop")]
    {
        state.multihop = transports.multihop; // the mesh policy's multihop: the registered transport's handle
        state.underlay_webrtc = transports.underlay_webrtc;
    }
    // The direct-path transport the session manager fills; `None` leaves
    // every pair to iroh's own paths.
    state.webrtc = transports.webrtc_enabled.then_some(transports.webrtc);
    state.unicast_pool =
        transport::UnicastPool::new(endpoint.clone(), transports.relay_transport.relay_allowed());
    state
        .unicast_pool
        .set_admission(state.webrtc_admission.clone());
    state.unicast_pool.set_tally(state.idle.wire_out.clone());
    // Before the first write, so the initial advertisement carries a real count.
    state.live_count = runtime.live_count.take();
    state.role = runtime.role;
    state.relay_transport = transports.relay_transport;
    if webrtc::session_policy::node_graft_needs_session(
        transports.relay_transport.relay_allowed(),
        transports.local_udp_transport,
    ) {
        state
            .rendezvous_flags
            .insert(RendezvousFlag::GraftNeedsSession);
    } else {
        state
            .rendezvous_flags
            .remove(&RendezvousFlag::GraftNeedsSession);
    }
    state.local_udp_transport = transports.local_udp_transport;
    // Direct-path probes report here; the loop grafts on the verdict.
    let (direct_tx, direct_rx) = mpsc::unbounded_channel();
    state.direct_proven = direct_tx;
    state
        .webrtc_admission
        .set_proven_sink(state.direct_proven.clone());
    // Path watchers report here; the loop re-races or detaches on it.
    let (path_tx, path_rx) = mpsc::unbounded_channel();
    state.webrtc_admission.set_path_sink(path_tx.clone());
    state.path_changes = path_tx;
    // Directed sends report here; the loop proves the pair or asks for its session.
    let (started_tx, started_rx) = mpsc::unbounded_channel();
    state.send_started = started_tx;
    state.rendezvous_id = Some(rendezvous_params.id);
    if rendezvous_params.answers_jsep() {
        state.rendezvous_flags.insert(RendezvousFlag::AnswersJsep);
    } else {
        state.rendezvous_flags.remove(&RendezvousFlag::AnswersJsep);
    }
    state.write_peer_count();
    (direct_rx, path_rx, started_rx)
}

/// Starts the rendezvous: an eager member co-hosts from t=0, and everyone else defers to the heal
/// gate. Returns the beacon, the probe of a claim that is still open, and the rung reports.
async fn start_rendezvous(
    state: &mut EventLoopState,
    rendezvous_params: &beacon::RendezvousParams,
    endpoint: &Endpoint,
    cohost: CoHostPolicy,
) -> (
    Option<beacon::Rendezvous>,
    Option<beacon::RivalProbe>,
    mpsc::UnboundedReceiver<beacon::RungReport>,
) {
    // An eager member co-hosts from t=0 so a beacon exists before any
    // joiner subscribes; everyone else defers to the heal gate
    // (`may_cohost`). `Eager` skips the probe (a brand-new mesh has no
    // peers to self-collide with); `EagerProbed` probes first, so several
    // advertisers sharing one directory `rendezvous_id` don't bind
    // duplicate copies. Why: `EventLoopConfig::cohost`.
    let mut rendezvous: Option<beacon::Rendezvous> = None;
    // The probe tasks of the private ladder report here; the loop notes the reading and walks.
    let (rung_report_tx, rung_reports) = mpsc::unbounded_channel();
    state.rungs = beacon::RungWatch::new(rung_report_tx);
    // The outstanding probe-before-claim, if any. Owned here beside the
    // beacon it decides, because a probe outlives the tick that started it:
    // its verdict arrives on the loop's own arm, up to `HEAL_PROBE`
    // later.
    let mut rival_probe: Option<beacon::RivalProbe> = None;
    if claims_at_startup(cohost) {
        let epoch = epoch_to_probe_in(cohost, state);
        let claimed = beacon::walk_ladder(
            rendezvous_params,
            endpoint,
            &state.address_book,
            beacon::Seat {
                current: &mut rendezvous,
                closing: &mut state.beacon_closing,
            },
            epoch,
            &mut rival_probe,
            &mut state.rungs,
        )
        .await
            == beacon::Held::Claimed;
        if claimed {
            arm_holder_probe(state, cohost, rendezvous_params);
        }
    } else if !rendezvous_params.bind_ports.is_empty() {
        // A member that does not claim at startup walks first on the reclaim ticker, and its book
        // left the busy rungs out: read them now, so its first link does not wait for that tick.
        beacon::read_ladder(
            rendezvous_params,
            endpoint,
            &state.address_book,
            &mut state.rungs,
        )
        .await;
    }

    // Open the fast reclaim window for the first few seconds of the loop's
    // life, so bootstrap gets the same event-driven retry that failover
    // does.
    //
    // Every other path into this window is armed by a `NeighborDown`
    // (`gossip::recv::arms_reclaim`), which a node that has *never* linked
    // never receives. That node is not a hypothetical: two peers starting
    // together race the beacon's own bind, and the one that dials the
    // rendezvous in the millisecond before it accepts gets nothing, has no
    // link to lose, and so arms nothing. Recovery then waited out the 15s
    // heal cadence — long enough that a two-peer mesh looks simply broken.
    // With the window open, `maybe_reclaim` re-grafts within
    // `RECLAIM_INTERVAL` instead, and stops as soon as the link is up.
    state.arm_after_start(Instant::now());
    (rendezvous, rival_probe, rung_reports)
}

/// Joins the gossip topic and starts the split of its receiver, so that the loop never waits for
/// the gossip actor.
fn join_gossip(
    state: &mut EventLoopState,
    topic: (GossipSender, GossipReceiver),
) -> (MeshSender, gossip::split::MeshReceiver<GossipReceiver>) {
    let (gossip_sender, receiver) = topic;
    let receiver = gossip::split::spawn_split(receiver);

    let sender = MeshSender::new(gossip_sender)
        .counting(state.idle.wire_out.clone())
        .acting_as(state.role);
    (sender, receiver)
}

/// Marks the loop ready and emits the `ready` event. See the call site for why it waits for the
/// IPC socket.
fn announce_ready(
    state: &mut EventLoopState,
    sink: &dyn NodeSink,
    mesh: &MeshId,
    name: &MeshName,
    author: &Nickname,
) {
    state.standing.insert(Standing::Ready);
    state.write_peer_count();
    sink.emit(NodeEvent::Ready {
        mesh: mesh.clone(),
        name: name.clone(),
        nickname: author.clone(),
    });
}

/// The alive tick: note the gap, broadcast the keepalive presence, then pay a held-back `PeerInfo` flood.
async fn alive_arm(
    anchors: &mut TickAnchors,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    timers::note_tick_gap(
        "alive",
        &mut anchors.alive,
        &mut anchors.alive_wall,
        ALIVE_INTERVAL,
    );
    lifecycle::heartbeat::tick_alive(state, context.sender, context.mesh, context.author).await;
    // A neighbor that came up inside the window of a flood is owed our address.
    if state.take_deferred_peerinfo(Instant::now()) {
        gossip::broadcast_peer_info(state, context).await;
        state.last_sent_at = Instant::now();
    }
}

/// The backfill tick: note the gap, then send the backfill that a newcomer is still owed. Loss
/// repair is not back yet, so the tick does not repair a lost frame.
async fn backfill_arm(
    anchors: &mut TickAnchors,
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
) {
    timers::note_tick_gap(
        "backfill",
        &mut anchors.backfill,
        &mut anchors.backfill_wall,
        backfill_interval(),
    );
    gossip::backfill::settle(state, Instant::now()).await;
    gossip::digest_round::send_roots(state, context).await;
}

/// The multihop link-state tick: re-broadcast our own links (one per direct
/// neighbour and one per member with a live underlay session, carrying our underlay dial address) so every peer keeps a fresh
/// routing graph for the multihop transport. Each link carries the cost of the handle
/// (`HandleConfig::link_cost`; a browser's is higher), until live telemetry (RTT, delivery) is
/// wired into the metric. No-op until meshed, or when the multihop transport is off — a vector
/// with no consumer helps no one — and while the underlay has no address a neighbor could dial.
/// Without the `multihop` feature the transport does not exist, so the tick has nothing
/// to broadcast. A no-op stub rather than a `cfg` at the `select!` arm, so the loop
/// body reads the same with and without the feature.
#[cfg(not(feature = "multihop"))]
fn linkstate_arm(state: &mut EventLoopState, context: &HandlerCtx<'_>) -> impl Future<Output = ()> {
    let _ = (state, context);
    future::ready(())
}

/// The members at the other end of the edges that our link-vector advertises: one per gossip
/// neighbour, and one per member whose underlay holds a live session with us (`held`), whether
/// or not a gossip link to it is up. The relay watcher closes a gossip link on purpose, and a
/// gossip dial that came before the session of its pair was refused, so a session that carries
/// a route must not lose its edge with the link. A hop that the underlay holds stuck is no edge:
/// the set that goes out, and the set that the next vector is compared with, both leave it out.
#[cfg(feature = "multihop")]
fn advertised_members(
    linked: &HashSet<EndpointId>,
    held: &[EndpointId],
    stuck: &HashSet<EndpointId>,
) -> Vec<EndpointId> {
    let mut members: BTreeSet<EndpointId> = linked.iter().copied().collect();
    members.extend(held.iter().copied());
    members.retain(|member| !stuck.contains(member));
    members.into_iter().collect()
}

#[cfg(feature = "multihop")]
pub(crate) async fn linkstate_arm(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    advertise_links(state, context, false).await;
}

/// Advertise the links of this node. The tick sends whatever the set is, as the vector is also
/// what keeps our edges alive in the graph of the others; `only_if_changed` is for a link that
/// came up (see [`linkstate_now`]).
#[cfg(feature = "multihop")]
async fn advertise_links(
    state: &mut EventLoopState,
    context: &HandlerCtx<'_>,
    only_if_changed: bool,
) {
    // Before the early return, and before our own vector goes in: a peer that has
    // stopped advertising must not keep its edges in the graph, and a node that is
    // not meshed yet keeps hearing vectors it will route over once it is.
    if let Some(handle) = state.multihop.as_ref() {
        let _ = handle.expire_stale();
    }
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    {
        if state.test_holds.contains(&TestHold::LinkState) {
            return;
        }
    }
    if !state.overlay.is_meshed() || state.multihop.is_none() {
        return;
    }
    let handle = state.multihop.as_ref().expect("checked above");
    // A vector names the address of our underlay, and a neighbor dials that address. An
    // underlay with no UDP and no relay yet has none: wait for the next tick.
    if handle.underlay_addr().addrs.is_empty() {
        return;
    }
    let held = state
        .underlay_webrtc
        .as_ref()
        .map_or_default(|underlay| underlay_webrtc::held_members(state, underlay));
    let stuck: HashSet<EndpointId> = handle.stuck_hops().map(AppId::get).collect();
    let members = advertised_members(&state.linked_endpoints, &held, &stuck);
    // The tick measures each link again; a vector between two ticks keeps the costs that went
    // out, so that a measure that moves does not send a broadcast of its own.
    let refresh = if only_if_changed {
        CostRefresh::Keep
    } else {
        CostRefresh::Measure
    };
    let neighbors = members.into_iter().map(AppId::new);
    let links: Vec<(EndpointId, u32)> = handle
        .link_costs(neighbors, refresh)
        .map(|(neighbor, cost)| (neighbor.get(), cost))
        .collect();
    let relays: Vec<RelayUrl> = handle.underlay_addr().relay_urls().cloned().collect();
    if only_if_changed
        && !advertised_changed(state.last_advertised.as_deref(), &links)
        && state.last_advertised_relays == relays
    {
        return;
    }
    let now = TokioInstant::now();
    if only_if_changed && !state.early_vector.admit(now) {
        return;
    }
    state.last_advertised = Some(links.clone());
    state.last_advertised_relays = relays;
    let edges: Vec<_> = links
        .iter()
        .map(|&(id, cost)| (AppId::new(id), cost))
        .collect();
    let vector = handle.link_vector(edges);
    // Fold our own vector into our own routing table: gossip never loops a
    // broadcast back, and without our outbound edges the local graph can't
    // source a route (`route_to(self, …)` would always be empty).
    let updated = handle.feed_topology(vector.clone());
    // Our own links changed the topology: a route may exist now that did not at the last tick.
    if updated {
        probe::nudge_climbing_pairs(state, context, true);
    }
    let Some(body) = gossip::json_body(&vector) else {
        return;
    };
    state.idle.broadcasts += 1;
    state.early_vector.sent(now);
    // The next tick's vector replaces this one, so nothing is kept of it.
    let vector_msg =
        protocol::Message::new_link_state(context.mesh, context.author, body).sign(&state.identity);
    gossip::broadcast_msg(context.sender, &vector_msg).await;
    // The vector that this node just sent is what a peer that turned our offer away lacked: the
    // wait that its turn-aways earned ends, and the underlay offers again at once. One offer per
    // vector sent: a link event, or the tick.
    if let Some(underlay) = state.underlay_webrtc.as_ref() {
        underlay.admission.forget_not_a_neighbor();
    }
    underlay_webrtc::tick_now(state);
}

/// Ends an item each time the address of the underlay changes; never, without a multihop
/// handle.
#[cfg(feature = "multihop")]
fn underlay_relay_changes(state: &EventLoopState) -> BoxStream<EndpointAddr> {
    state.multihop.as_ref().map_or_else(
        || Box::pin(stream::pending()) as BoxStream<EndpointAddr>,
        habilis_network_iroh_multihop_transport::MultihopHandle::underlay_addr_changes,
    )
}

/// Without the `multihop` feature there is no underlay.
#[cfg(not(feature = "multihop"))]
fn underlay_relay_changes(_state: &EventLoopState) -> BoxStream<EndpointAddr> {
    Box::pin(stream::pending())
}

/// Whether the links of a vector are another set than the last one that went out. None went
/// out yet: it is another one.
#[cfg(feature = "multihop")]
fn advertised_changed(last: Option<&[(EndpointId, u32)]>, links: &[(EndpointId, u32)]) -> bool {
    last != Some(links)
}

/// [`linkstate_arm`] now, for a change of the links: a link that came up (the vector of this
/// node is what lets a neighbor offer a session on the underlay and route over its edges), a
/// link that went, or a hop that became stuck (the others must stop routing over it). The next
/// tick is up to `LINKSTATE_INTERVAL` away. It sends only when the links are another set than
/// the last vector had, and at most one vector per `EARLY_VECTOR_GAP`: a change inside the gap
/// is due at its end ([`linkstate_due`]), so a second link that comes up 100 ms after the first
/// goes out within the gap, and a link that flaps back to the set that went out sends nothing.
#[cfg(feature = "multihop")]
pub(crate) async fn linkstate_now(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    if state.multihop.is_none() {
        return;
    }
    advertise_links(state, context, true).await;
}

/// A change of the links that [`linkstate_now`] held back is due: the vector goes out now if the
/// links are still another set than the last vector had.
#[cfg(feature = "multihop")]
pub(crate) async fn linkstate_due(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    state.early_vector.take_due();
    linkstate_now(state, context).await;
}

/// When a change of the links that [`linkstate_now`] held back is due. Only a node with a
/// multihop handle sends vectors, so on any other node nothing is ever due.
#[cfg(feature = "multihop")]
fn linkstate_due_at(state: &EventLoopState) -> Option<TokioInstant> {
    state.multihop.as_ref().and(state.early_vector.due())
}

/// Without the `multihop` feature no vector is ever due.
#[cfg(not(feature = "multihop"))]
fn linkstate_due_at(_state: &EventLoopState) -> Option<TokioInstant> {
    None
}

/// Whether this node runs the multihop transport: the mesh policy has `multihop` and the node
/// has a direct path. The link-state tick runs only then, so a node without it does not wake
/// for a tick that has nothing to send.
#[cfg(feature = "multihop")]
fn multihop_on(state: &EventLoopState) -> bool {
    state.multihop.is_some()
}

/// Without the `multihop` feature there is no multihop transport.
#[cfg(not(feature = "multihop"))]
fn multihop_on(_state: &EventLoopState) -> bool {
    false
}

/// The sweep-tick arm: note the gap, then evict silent peers. The app's own
/// timers that ride this cadence run via [`NodeDriver::on_tick`] right after.
fn sweep_arm(anchors: &mut TickAnchors, state: &mut EventLoopState, sink: &dyn NodeSink) {
    let (mono_gap, wall_gap) = timers::note_tick_gap(
        "sweep",
        &mut anchors.sweep,
        &mut anchors.sweep_wall,
        sweep_interval(),
    );
    lifecycle::heartbeat::forgive_stall(state, mono_gap.max(wall_gap));
    lifecycle::heartbeat::note_suspend(state, wall_gap.saturating_sub(mono_gap));
    lifecycle::heartbeat::tick_sweep(state, sink);
}

/// Owned working set for [`event_loop`]. `run` does setup, fills this,
/// and hands it over; the loop destructures it back into the same
/// locals the orchestrator used to hold inline. Splitting the 11-arm
/// `select!` out keeps both functions within the readability budget
/// (clippy `too_many_lines`) without an `#[allow]`.
struct EventLoop<Driver: NodeDriver> {
    sender: MeshSender,
    receiver: gossip::split::MeshReceiver<GossipReceiver>,
    /// The gossip frontend, kept so the loop can re-subscribe the topic
    /// after the stream terminally ends (see the heal arm) — without it
    /// a closed subscription would leave the daemon permanently deaf.
    gossip: net::Gossip,
    endpoint: Endpoint,
    mesh: MeshId,
    name: MeshName,
    /// The departure line's label: the raw topic string for a topic
    /// gossip (the derived name is lossy), `#name` otherwise.
    leave_label: String,
    author: Nickname,
    // trait object: the loop, its app output and the IPC server share one sink
    sink: Arc<dyn NodeSink>,
    max_connections: usize,
    state: EventLoopState,
    /// Application state behind the [`NodeDriver`] seam, disjoint from the mesh
    /// `state` and threaded as its own `&mut` through the app callbacks.
    app: Driver,
    ipc_rx: Requests<IpcMessage<Driver::Ipc>>,
    intervals: MaintenanceIntervals,
    rendezvous: Option<beacon::Rendezvous>,
    /// The outstanding probe-before-claim, whose verdict the loop applies on
    /// its own arm (`beacon::probe_verdict`). Off-loop by construction: a
    /// free rendezvous is only provably free once the dial exhausts its
    /// budget, and paying that inline froze the whole loop for ~5s a tick.
    rival_probe: Option<beacon::RivalProbe>,
    rendezvous_params: beacon::RendezvousParams,
    /// Bootstrap rung chosen off-loop (startup probe + beacon
    /// self-monitor); the loop applies changes via the rung-update arm.
    rung_rx: mpsc::UnboundedReceiver<lookup::RungDecision>,
    /// The knocks at the doors of this node's beacon.
    knock_rx: mpsc::Receiver<beacon::Knock>,
    /// The startup probe behind `rung_rx`, released with the rendezvous.
    rung_probe: Option<lookup::StoppableTask>,
    /// The closes of the probers that no slot holds any more: those that read the busy rungs at
    /// setup, and those of a probe that gave its answer.
    prober_closes: Vec<oneshot::Receiver<()>>,
    /// What the probe tasks of the private ladder found, and the walk that asked for it.
    rung_reports: mpsc::UnboundedReceiver<beacon::RungReport>,
    /// When this member may serve the rendezvous (see [`CoHostPolicy`]).
    cohost: CoHostPolicy,
    /// Event-loop start, for the unmeshed-joiner co-host grace.
    started: Instant,
    external_quit_rx: Option<mpsc::Receiver<()>>,
    /// The in-process typed session channel (in-process: library API or MCP); `None` on the CLI.
    external_req_rx: Requests<Driver::Session>,
    external_msg_tx: Option<broadcast::Sender<Authored>>,
    quit_rx: mpsc::Receiver<()>,
    exit_on_quit: bool,
    /// The application's localhost HTTP binding request channel; `None` off.
    http_rx: Requests<Driver::Http>,
    /// Inbound unicast frames from the `UNICAST_ALPN` acceptor, drained into
    /// `gossip::ingest` (same validation + dedup path as gossip). `Option` so
    /// the `select!` arm can disable itself if the channel ever closes.
    unicast_rx: Option<mpsc::Receiver<transport::UnicastFrame>>,
    /// Inbound chunk requests from the `CHUNKS_ALPN` acceptor, answered from the state. `Option` so the `select!`
    /// arm can disable itself if the channel ever closes.
    chunk_rx: Requests<transport::ChunkAsk>,
    /// The fetches of the values that pointers name, when one ends. Never closes: `state` holds a sender for the
    /// loop's lifetime.
    fetch_rx: mpsc::UnboundedReceiver<chunk_fetch::FetchDone>,
    /// The members of this mesh that the LAN announces (`gossip::lan`). `Option` so the arm is
    /// off without an mDNS handle and when the channel closes.
    lan_contacts: Option<mpsc::Receiver<lookup::LanEvent>>,
    /// Direct-path probe verdicts (`transport::probe`). Never closes: `state`
    /// holds a sender for the loop's lifetime.
    direct_rx: mpsc::UnboundedReceiver<probe::DirectOutcome>,
    /// Path watcher reports (`transport::probe::on_path_change`). Never closes,
    /// like `direct_rx`.
    path_rx: mpsc::UnboundedReceiver<probe::PathChange>,
    /// The endpoints of the directed sends that start. Never closes, like `direct_rx`.
    send_started_rx: mpsc::UnboundedReceiver<EndpointId>,
    /// The peers that closed a gossip dial of ours as relay-only. Never closes, like `direct_rx`.
    relay_refused_rx: mpsc::UnboundedReceiver<probe::RelayRefused>,
    /// Closed with the rendezvous as the loop ends.
    owned: OwnedEndpoints,
    /// Removed when the loop ends clean.
    owned_files: OwnedFiles,
}

/// The wakes that the loop waits on beside its channels and timers. Each one is rung from another
/// task: an admission table or a transport handle.
struct Wakes {
    slot_freed: Arc<Notify>, // shared with the admission table that rings it
    underlay_slot_freed: Arc<Notify>, // shared with the underlay admission
    offers_due: [Arc<Notify>; 2], // shared with the admission tables
    underlay_session_ended: Arc<Notify>, // shared with the underlay sessions
    route_wake: Arc<Notify>, // shared with the multihop handle
}

impl Wakes {
    fn of(state: &EventLoopState) -> Self {
        Self {
            slot_freed: state.webrtc_admission.slot_freed(),
            underlay_slot_freed: underlay_slot_freed_of(state),
            offers_due: offers_due_of(state),
            underlay_session_ended: underlay_session_ended_of(state),
            route_wake: route_wake_of(state),
        }
    }
}

/// The daemon's `select!` loop. Never returns normally on the CLI
/// path (ctrl-c / SIGTERM `std::process::exit`s); in-process drivers
/// break out via their external quit channel and get `Ok(())`.
/// Log the one per-daemon build-stamp line into the always-on file (one log
/// file == one process == one build). The `ready` JSON event carries the same
/// `version`; this is the file-log counterpart. Explicit pinned target so it
/// survives a release build's `error` base.
fn log_daemon_start(author: &Nickname) {
    tracing::info!(
        target: "habilis_network::lifecycle",
        version = version::build_string(),
        nickname = %author,
        "daemon starting"
    );
}

/// The state that the loop's `select!` arms read and write, and the handles they wait on. The
/// arms borrow its fields one at a time, so each arm can touch the fields it needs.
struct Loop<'node, Driver: NodeDriver> {
    parts: CtxParts<'node>,
    sender: MeshSender,
    receiver: gossip::split::MeshReceiver<GossipReceiver>,
    gossip: net::Gossip,
    mesh_name: MeshName,
    leave_label: String,
    state: EventLoopState,
    app: Driver,
    ipc_rx: Requests<IpcMessage<Driver::Ipc>>,
    intervals: MaintenanceIntervals,
    rendezvous: Option<beacon::Rendezvous>,
    rival_probe: Option<beacon::RivalProbe>,
    pending_bind: Option<beacon::RendezvousBind>,
    holder_prober: beacon::HolderProber,
    rendezvous_params: beacon::RendezvousParams,
    rung_rx: mpsc::UnboundedReceiver<lookup::RungDecision>,
    knock_rx: mpsc::Receiver<beacon::Knock>,
    knocker: beacon::Knocker,
    rung_probe: Option<lookup::StoppableTask>,
    prober_closes: Vec<oneshot::Receiver<()>>,
    rung_reports: mpsc::UnboundedReceiver<beacon::RungReport>,
    cohost: CoHostPolicy,
    started: Instant,
    /// Why this joiner has no link yet: off for a creator and for a loopback mesh.
    join_watch: JoinWatch,
    external_quit_rx: Option<mpsc::Receiver<()>>,
    external_req_rx: Requests<Driver::Session>,
    quit_rx: mpsc::Receiver<()>,
    exit_on_quit: bool,
    http_rx: Requests<Driver::Http>,
    unicast_rx: Option<mpsc::Receiver<transport::UnicastFrame>>,
    /// Inbound chunk requests from the `CHUNKS_ALPN` acceptor, answered from the state. `Option` so the `select!`
    /// arm can disable itself if the channel ever closes.
    chunk_rx: Requests<transport::ChunkAsk>,
    fetch_rx: mpsc::UnboundedReceiver<chunk_fetch::FetchDone>,
    lan_contacts: Option<mpsc::Receiver<lookup::LanEvent>>,
    direct_rx: mpsc::UnboundedReceiver<probe::DirectOutcome>,
    path_rx: mpsc::UnboundedReceiver<probe::PathChange>,
    send_started_rx: mpsc::UnboundedReceiver<EndpointId>,
    relay_refused_rx: mpsc::UnboundedReceiver<probe::RelayRefused>,
    anchors: TickAnchors,
    resubscribe_attempts: u32,
    owned: OwnedEndpoints,
    owned_files: OwnedFiles,
}
impl<Driver: NodeDriver> Loop<'_, Driver> {
    /// The app's startup hook, and the first offer of the rendezvous.
    async fn start(&mut self) {
        let context = self.parts.handler_ctx(&self.sender);
        self.app.on_startup(&mut self.state, &context).await;
        webrtc::rendezvous::offer_rendezvous_off_tick(&mut self.state, &context);
    }

    /// Releases the beacon and the endpoints that the loop owns, then exits the process when the
    /// run asked for it. An error ends the run as it returns.
    async fn finish(mut self, outcome: Result<bool>) -> Result<()> {
        ending("the beacon and the endpoints");
        release_rendezvous(
            &mut self.rendezvous,
            &mut self.rival_probe,
            &mut self.pending_bind,
            &mut self.holder_prober,
            &mut self.rung_probe,
            &mut self.state.rungs,
            self.owned,
        )
        .await;
        ending("a shed beacon");
        super::cohost_arm::wait_for_shed_close(&mut self.state).await;
        ending("the probe endpoints");
        super::cohost_arm::wait_for_prober_closes(self.prober_closes).await;
        // Before the exit below, which skips every destructor. An error end keeps the files: the
        // operator reads them to find out what went wrong.
        if outcome.is_ok() {
            #[cfg(feature = "host")]
            release(&mut self.state, self.owned_files).await;
            // A daemon with no lock file has no twin to leave its files to.
            #[cfg(not(feature = "host"))]
            self.owned_files.remove();
        }
        match outcome {
            Ok(exit_after_release) => {
                if exit_after_release {
                    process::exit(0);
                }
                Ok(())
            }
            Err(error) => {
                // The CLI exits with code 1 once everything is released.
                #[cfg(not(feature = "dhat-heap"))]
                if self.exit_on_quit {
                    process::exit(1);
                }
                Err(error)
            }
        }
    }

    /// The checks of every turn before the loop waits: the beacon's own flags, the arrivals on
    /// the beacon, and the `PeerInfo` that carries the beacon flag.
    async fn turn_start(&mut self) {
        self.end_claim_for_the_new_holder();
        stop_outdated_probe(&self.state, self.rival_probe.as_mut());
        // A round ends at once at a link to a member, and when this node takes the beacon.
        if self.state.has_member_link() || self.rendezvous.is_some() {
            self.knocker.stop();
        }
        #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
        super::cohost_arm::shed_on_request(
            &mut self.state,
            &self.rendezvous_params,
            &mut self.rendezvous,
            &mut self.pending_bind,
        );
        if self.state.claims_are_held()
            && let Some(pending) = self.pending_bind.as_mut()
        {
            pending.mark_stale();
        }
        #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
        super::cohost_arm::stall_on_request(&mut self.state, self.rendezvous.as_ref());
        #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
        if self.state.test_holds.contains(&TestHold::NoDoors)
            && let Some(held) = self.rendezvous.as_mut()
        {
            // Dropped, they close on their own.
            drop(held.doors.take());
        }
        // Whether this process hosts the beacon is read here, once per turn,
        // from the one place that owns it, so that no path that claims or sheds
        // the beacon has to remember to say so.
        if self.rendezvous.is_some() {
            self.state
                .rendezvous_flags
                .insert(RendezvousFlag::HostsRendezvous);
        } else {
            self.state
                .rendezvous_flags
                .remove(&RendezvousFlag::HostsRendezvous);
            // Also for a beacon that ended by itself, which no path lets go of.
            self.state.end_later_rung_asks();
            self.holder_prober.retire(&mut self.prober_closes);
        }
        // A member that links to our beacon and that we do not know is a sign of another group.
        if let Some(held) = self.rendezvous.as_mut() {
            for arrived in held.take_arrivals() {
                if arrived != self.parts.endpoint.id()
                    && !self.state.known_endpoints.contains(&arrived)
                {
                    self.state.note_second_group_sign(Instant::now());
                }
            }
        }
        // Said in our `PeerInfo` from here, for the same reason: no claim or shed path has to
        // remember to send it again.
        if self
            .state
            .rendezvous_flags
            .contains(&RendezvousFlag::HostsRendezvous)
            != self.state.beacon_notes.contains(&BeaconNote::FlagFlooded)
        {
            if self
                .state
                .rendezvous_flags
                .contains(&RendezvousFlag::HostsRendezvous)
            {
                self.state.beacon_notes.insert(BeaconNote::FlagFlooded);
            } else {
                self.state.beacon_notes.remove(&BeaconNote::FlagFlooded);
            }
            let context = self.parts.handler_ctx(&self.sender);
            gossip::broadcast_peer_info(&mut self.state, &context).await;
        }
    }

    /// Finalizes the ping round at its deadline.
    fn ping_deadline(&mut self) {
        self.state.idle.ext.deadlines += 1;
        finalize_ping_round(&mut self.state, self.parts.sink);
    }

    /// Sends the second probe of the ping round.
    async fn second_probe(&mut self) {
        self.state.idle.ext.deadlines += 1;
        let context = self.parts.handler_ctx(&self.sender);
        gossip::send_second_probe(&mut self.state, &context).await;
    }

    fn poll_deadline(&mut self) {
        self.state.idle.ext.deadlines += 1;
        self.app.poll_deadline_elapsed();
    }

    fn expire_deadlines(&mut self) {
        self.state.idle.ext.deadlines += 1;
        self.app.expire_deadlines(TokioInstant::now());
    }

    async fn ipc(&mut self, (command, response): IpcMessage<Driver::Ipc>) {
        self.state.idle.ext.ipc += 1;
        let context = self.parts.handler_ctx(&self.sender);
        let request = super::app::IpcRequest {
            command,
            response,
            name: &self.mesh_name,
        };
        if self
            .app
            .handle_ipc(request, &mut self.state, &context)
            .await
        {
            self.state.last_sent_at = Instant::now();
        }
    }

    async fn http(&mut self, request: Driver::Http) {
        self.state.idle.ext.http += 1;
        let context = self.parts.handler_ctx(&self.sender);
        self.app
            .handle_http(request, &mut self.state, &context)
            .await;
    }

    async fn gossip_event(&mut self, event: Option<Result<Event, ApiError>>) {
        self.state.idle.ext.note_gossip(event.as_ref());
        let context = self.parts.handler_ctx(&self.sender);
        gossip::handle_gossip_event(event, &mut self.state, &mut self.app, &context).await;
    }

    async fn direct_outcome(&mut self, outcome: probe::DirectOutcome) {
        self.state.idle.ext.direct_rx += 1;
        let context = self.parts.handler_ctx(&self.sender);
        probe::on_outcome(outcome, &mut self.state, &context).await;
        probe::ensure_watchers(
            &mut self.state,
            context.endpoint.id(),
            context.rendezvous_id,
        );
    }

    /// A lane slot freed: the offers that waited for it are made now.
    async fn top_up_lanes(&mut self) {
        self.state.idle.ext.other += 1;
        let context = self.parts.handler_ctx(&self.sender);
        probe::top_up_lane_offers(&mut self.state, &context).await;
    }

    /// The wait after a failed round ended.
    fn retry_offers(&mut self) {
        self.state.idle.ext.other += 1;
        let context = self.parts.handler_ctx(&self.sender);
        webrtc::retry::retry_sessions(&mut self.state, &context);
        #[cfg(feature = "multihop")]
        underlay_webrtc::tick_now(&self.state);
    }

    /// A round of the multihop underlay ended, offered or answered, or a session of the underlay
    /// ended: an offer that its answerer turned away, because our link vector had not reached it
    /// yet, is made again now, and not at the alive tick. A session that the round attached, or
    /// that ended, changes the edges of this node: its vector goes out at once, and nothing goes
    /// out when the set did not change.
    #[cfg(feature = "multihop")]
    async fn underlay_round_ended(&mut self) {
        underlay_webrtc::tick_now(&self.state);
        let context = self.parts.handler_ctx(&self.sender);
        linkstate_now(&mut self.state, &context).await;
    }

    /// The gate of the multihop underlay began to refuse a hop, made a refused hop stuck, or
    /// admitted one that it refused: the best first hop to a pair on the relay can be another
    /// now, and waiting for the stuck deadline and a link-state tick would cost 20 s or more.
    fn route_wake(&mut self) {
        self.state.idle.ext.other += 1;
        let context = self.parts.handler_ctx(&self.sender);
        route_wake_arm(&mut self.state, &context);
    }

    /// A hop that became stuck or was admitted again changes the links of this node, so the
    /// vector goes out now, not at the next tick.
    #[cfg(feature = "multihop")]
    async fn gate_changed_links(&mut self) {
        let context = self.parts.handler_ctx(&self.sender);
        linkstate_now(&mut self.state, &context).await;
    }

    /// The address of the multihop underlay changed: a vector that names another relay, or
    /// none, goes out now, and not at the next tick.
    #[cfg(feature = "multihop")]
    async fn underlay_moved(&mut self) {
        let context = self.parts.handler_ctx(&self.sender);
        linkstate_now(&mut self.state, &context).await;
    }

    /// Without the `multihop` feature there is no underlay.
    #[cfg(not(feature = "multihop"))]
    fn underlay_moved(&mut self) -> impl Future<Output = ()> {
        let _ = self;
        future::ready(())
    }

    /// A change of the links that the pace of the early vectors held back is due.
    #[cfg(feature = "multihop")]
    async fn linkstate_due(&mut self) {
        self.state.idle.linkstate += 1;
        let context = self.parts.handler_ctx(&self.sender);
        linkstate_due(&mut self.state, &context).await;
    }

    async fn lan_event(&mut self, event: lookup::LanEvent) {
        self.state.idle.ext.other += 1;
        let context = self.parts.handler_ctx(&self.sender);
        gossip::lan::on_lan_event(event, &mut self.state, &context).await;
    }

    fn directed_send_started(&mut self, peer: EndpointId) {
        self.state.idle.ext.other += 1;
        let context = self.parts.handler_ctx(&self.sender);
        gossip::directed_send_started(&mut self.state, &context, peer);
    }

    fn relay_refused(&mut self, refused: probe::RelayRefused) {
        self.state.idle.ext.relay_refused += 1;
        let local = self.parts.handler_ctx(&self.sender).endpoint.id();
        let probe::RefusalEffect {
            outcome,
            stamp_cleared,
        } = self.state.note_relay_refused(refused.peer);
        tracing::debug!(
            target: transport::LOG_TARGET,
            local = %local.fmt_short(),
            peer = %refused.peer.fmt_short(),
            outcome,
            stamp_cleared,
            "a peer closed our gossip dial as relay-only"
        );
    }

    /// Says why this joiner has no link to a member yet, when the cause is new.
    fn join_check(&mut self) {
        self.state.idle.ext.deadlines += 1;
        let facts = stall_facts(
            &self.rendezvous_params.lookups,
            self.parts.endpoint,
            &self.state,
        );
        if let Some(cause) = self.join_watch.read(facts, TokioInstant::now()) {
            self.parts.sink.emit(NodeEvent::JoinStalled {
                cause,
                topic: self.cohost == CoHostPolicy::EagerProbed,
            });
        }
    }

    async fn path_change(&mut self, change: probe::PathChange) {
        self.state.idle.ext.path_rx += 1;
        let context = self.parts.handler_ctx(&self.sender);
        if Some(change.peer) == self.state.rendezvous_id {
            webrtc::rendezvous::offer_rendezvous_on_path_loss(&mut self.state, &context);
        } else {
            probe::on_path_change(change, &mut self.state, &context).await;
        }
    }

    /// Inbound unicast rides the *same* validate + dedup path as gossip (`ingest`).
    async fn unicast(&mut self, frame: transport::UnicastFrame) {
        self.state.idle.ext.unicast += 1;
        let context = self.parts.handler_ctx(&self.sender);
        // The proof answer goes back on the plane it came by, to the endpoint of its connection.
        self.state.unicast_arrival = Some(frame.from);
        gossip::ingest_from(frame.bytes, &mut self.state, &mut self.app, &context).await;
        self.state.unicast_arrival = None;
        // A frame on a unicast connection shows that a connection to its endpoint is up: the proof
        // requests that waited for one go now.
        let sign = Some(lifecycle::PathSign::Unicast(frame.from));
        lifecycle::retry_deferred_asks(&mut self.state, &context, sign).await;
    }

    /// Takes in the value that a fetch brought, or notes that the fetch failed.
    async fn fetch_done(&mut self, done: chunk_fetch::FetchDone) {
        self.state.idle.ext.chunk += 1;
        let context = self.parts.handler_ctx(&self.sender);
        chunk_fetch::finish(
            &mut self.state,
            &mut self.app,
            &context,
            done,
            Instant::now(),
        )
        .await;
    }

    /// Answers one chunk request from the state, to the stream that waits for it.
    async fn chunk_ask(&mut self, ask: transport::ChunkAsk) {
        self.state.idle.ext.chunk += 1;
        chunk_fetch::Holder::serve(&mut self.state, ask, Instant::now()).await;
    }

    fn prune(&mut self) {
        self.state.idle.prune += 1;
        timers::tick_prune(&mut self.state, self.parts.sink);
        timers::tick_collection_census(&self.state);
    }

    /// The build of a seed of the state channel is done: sign the chain and send it, root first.
    /// A node that cannot reach the overlay keeps the frames for when it meshes.
    async fn alive(&mut self) {
        self.state.idle.alive += 1;
        let context = self.parts.handler_ctx(&self.sender);
        alive_arm(&mut self.anchors, &mut self.state, &context).await;
        // Retry WebRTC negotiation for any peer we still have no
        // session with. Without this a pair gets exactly one attempt
        // ever: negotiation fires on `PeerInfo`, and once the pair is
        // linked, `PeerInfo` stops re-flooding — so a first attempt
        // lost to a transient (the peer not yet reachable, an ICE
        // hiccup) is never retried, and the pair stays relay-only for
        // the life of the link. Observed exactly that, CLI↔browser.
        webrtc::retry::retry_sessions(&mut self.state, &context);
        // The same for the sessions of the multihop underlay, which open
        // only to a neighbor that has no UDP path to us.
        #[cfg(feature = "multihop")]
        if let Some(underlay) = &self.state.underlay_webrtc {
            underlay_webrtc::tick(&self.state, underlay);
        }
        // Same cadence for the direct-path probes a lookup-only relay
        // holds grafts on: a peer whose punch missed the deadline, or
        // whose session attached since, gets another look.
        probe::retry_direct(&mut self.state, &context, false).await;
        probe::ensure_watchers(
            &mut self.state,
            context.endpoint.id(),
            context.rendezvous_id,
        );
        probe::nudge_webrtc_riders(&mut self.state, &context);
    }

    async fn sweep(&mut self) {
        self.state.idle.sweep += 1;
        sweep_arm(&mut self.anchors, &mut self.state, self.parts.sink);
        let context = self.parts.handler_ctx(&self.sender);
        // The sweep is one more retry for a buffered broadcast that failed to send.
        if self.state.overlay.is_meshed() && !self.state.pending_outbound.is_empty() {
            gossip::flush_pending(&mut self.state, &context, "silence sweep").await;
        }
        // A `PeerInfo` that a member missed is repaired by no frame, only by the flood of its sender: send it again by period.
        if self.state.peerinfo_refresh_due(Instant::now()) {
            gossip::broadcast_peer_info(&mut self.state, &context).await;
            self.state.last_sent_at = Instant::now();
        }
        probe::prove_routed_pairs(&mut self.state, &context);
        chunk_fetch::on_sweep(&mut self.state, &context, Instant::now()).await;
        self.app.on_tick(&mut self.state, &context).await;
        // The proof requests that waited for a warm path and got none from a unicast frame: once more.
        lifecycle::retry_deferred_asks(&mut self.state, &context, None).await;
    }

    /// Knock on the doors of the mesh, while this member has no link to another one and holds
    /// no beacon. The creator of a new mesh has nobody to find.
    fn knock_doors(&mut self) {
        if self.state.has_member_link()
            || self.rendezvous.is_some()
            || self.cohost == CoHostPolicy::Eager
        {
            return;
        }
        let lane = if webrtc::lane_needs::local_needs_webrtc_lane(self.state.local_udp_transport) {
            beacon::Lane::WebRtc
        } else {
            beacon::Lane::AsItIs
        };
        let sites = self.rendezvous_params.doors.sites();
        let held = self.state.door_links.holds_claim(Instant::now());
        self.knocker.knock(self.parts.endpoint, sites, lane, held);
    }

    /// A door answered our knock, or gave up.
    fn door_answered(&mut self, answer: Option<beacon::DoorAnswer>) {
        let held = take_door_answer(
            &mut self.state,
            self.parts.endpoint.id(),
            self.rendezvous.is_some(),
            answer,
        );
        if held && let Some(pending) = self.pending_bind.as_mut() {
            pending.mark_stale();
        }
    }

    /// The doors of our beacon answer with the room that the links leave now.
    fn note_room(&self) {
        let room = holder_room(&self.state, self.parts.max_connections);
        self.rendezvous_params.doors.note_room(room);
    }

    /// A joiner knocked on a door of our beacon.
    async fn knocked(&mut self, knock: beacon::Knock) {
        let context = self.parts.handler_ctx(&self.sender);
        answer_knock(
            &mut self.state,
            &context,
            &self.rendezvous_params,
            self.rendezvous.is_some(),
            knock,
        )
        .await;
    }

    /// The heal tick: heal the mesh while the gossip stream lives, else resubscribe the topic.
    /// An error ends the loop, which releases the beacon first.
    async fn heal(&mut self) -> Result<()> {
        self.state.idle.heal += 1;
        self.knock_doors();
        let (mono_gap, wall_gap) = timers::note_tick_gap(
            "heal",
            &mut self.anchors.heal,
            &mut self.anchors.heal_wall,
            heal_interval(),
        );
        if self.state.standing.contains(&Standing::GossipOpen) {
            let context = self.parts.handler_ctx(&self.sender);
            run_heal(
                TickGap {
                    mono: mono_gap,
                    wall: wall_gap,
                },
                &mut self.state,
                &context,
                &self.rendezvous_params,
            )
            .await;
            maybe_cohost_with_bind(
                &mut self.state,
                &context,
                &CohostArm {
                    policy: self.cohost,
                    params: &self.rendezvous_params,
                    started: self.started,
                },
                &mut self.rendezvous,
                &mut self.rival_probe,
                &mut self.pending_bind,
            )
            .await;
        } else {
            // Stream ended: resubscribe instead of healing a dead topic
            // (see `resubscribe_tick`); the beacon keeps the mesh joinable.
            resubscribe_tick(
                &ResubscribeEnv {
                    gossip: &self.gossip,
                    params: &self.rendezvous_params,
                    parts: &self.parts,
                },
                &mut self.state,
                &mut self.app,
                GossipLink {
                    sender: &mut self.sender,
                    receiver: &mut self.receiver,
                    attempts: &mut self.resubscribe_attempts,
                },
            )
            .await?;
            let context = self.parts.handler_ctx(&self.sender);
            maybe_cohost_with_bind(
                &mut self.state,
                &context,
                &CohostArm {
                    policy: self.cohost,
                    params: &self.rendezvous_params,
                    started: self.started,
                },
                &mut self.rendezvous,
                &mut self.rival_probe,
                &mut self.pending_bind,
            )
            .await;
        }
        Ok(())
    }

    /// A bootstrap rung chosen off-loop (startup probe / beacon self-monitor); apply it cheaply.
    fn rung_change(&mut self, decision: lookup::RungDecision) {
        self.state.idle.ext.rung_change += 1;
        let moved = decision.change == lookup::RungChange::Moved;
        let old_relay = self.rendezvous_params.bootstrap_relay.clone();
        apply_rung_change(
            &mut self.state,
            &mut self.rendezvous_params,
            &mut self.rendezvous,
            decision,
        );
        if self.rendezvous_params.bootstrap_relay != old_relay {
            if let Some(pending) = self.pending_bind.as_mut() {
                pending.mark_stale();
            }
            if !moved {
                self.state.arm_reclaim(Instant::now());
            }
        }
    }

    /// An off-loop probe answered. A probe before a claim goes to the claim path. The probe of the
    /// holder goes to its contest.
    async fn probe_answer(&mut self, purpose: beacon::ProbePurpose, answer: beacon::WhoAnswer) {
        match purpose {
            beacon::ProbePurpose::BeforeClaim(epoch) => {
                self.probe_verdict(epoch, answer).await;
            }
            beacon::ProbePurpose::OfLaterRung => {
                let context = self.parts.handler_ctx(&self.sender);
                apply_later_rung_answer(&mut self.state, &context, answer).await;
            }
            beacon::ProbePurpose::OfHolder => {
                self.state.idle.ext.holder_ask += 1;
                if answer == beacon::WhoAnswer::Ours {
                    self.holder_prober.accept_pending(
                        self.rendezvous_params.bootstrap_relay.as_ref(),
                        &mut self.prober_closes,
                    );
                } else {
                    self.holder_prober.retire(&mut self.prober_closes);
                }
                let context = self.parts.handler_ctx(&self.sender);
                let arm = CohostArm {
                    policy: self.cohost,
                    params: &self.rendezvous_params,
                    started: self.started,
                };
                // The policy after a yield: the creator probes before its next claim.
                self.cohost = apply_holder_answer_with_bind(
                    &mut self.state,
                    &context,
                    &arm,
                    &mut self.rendezvous,
                    &mut self.pending_bind,
                    answer,
                )
                .await;
            }
        }
    }

    /// An off-loop public rendezvous bind finished. Installs the new beacon (or swaps & sheds the
    /// old one for make-before-break `Rebind`), or closes the endpoint if stale.
    fn bind_finished(&mut self, outcome: beacon::BindOutcome) {
        let context = self.parts.handler_ctx(&self.sender);
        let arm = CohostArm {
            policy: self.cohost,
            params: &self.rendezvous_params,
            started: self.started,
        };
        apply_bind_outcome(
            &mut self.state,
            &context,
            &arm,
            &mut self.rendezvous,
            outcome,
        );
    }

    /// The off-loop probe-before-claim answered. Its own arm rather than a poll at the next heal
    /// tick: the probe already cost up to `HEAL_PROBE`, and making a free rendezvous wait out
    /// another 15s interval before anyone binds it would hand back the claim latency this change
    /// was meant to leave untouched.
    async fn probe_verdict(&mut self, epoch: beacon::ClaimEpoch, answer: beacon::WhoAnswer) {
        self.state.idle.ext.probe_verdict += 1;
        let now = Instant::now();
        let is_public = self.rendezvous_params.bind_ports.is_empty();
        let Some(gate) = read_claim_answer(&mut self.state, epoch, answer, is_public, now) else {
            return;
        };
        match gate {
            ClaimGate::WaitForSecondReading => {}
            ClaimGate::ProbeAgain => self.state.takeover.probe_again_after(now),
            ClaimGate::StayPeer => {
                tracing::debug!(target: "habilis_network::beacon", node = %self.parts.endpoint.id().fmt_short(), "public rendezvous already served by a beacon; staying peer");
                note_rival_holds(&mut self.state, &self.parts.handler_ctx(&self.sender));
            }
            ClaimGate::Claim => self.claim_at_our_turn(now).await,
        }
    }

    /// The rendezvous read free. One event starts the probes of many members at once, so they take
    /// turns to claim: this one claims now, or waits for its turn.
    async fn claim_at_our_turn(&mut self, now: Instant) {
        let own = self.parts.endpoint.id();
        let wait = if self.rendezvous_params.bind_ports.is_empty() {
            let spread =
                CLAIM_TURN_STEP.mul_f64(rand::Rng::random_range(&mut rand::rng(), 0.0..=1.0));
            takeover::turn_wait(self.state.members_below(own), spread)
        } else {
            Duration::ZERO
        };
        if wait.is_zero() {
            self.claim_on_free().await;
            return;
        }
        tracing::debug!(
            target: "habilis_network::beacon",
            node = %own.fmt_short(),
            wait_ms = millis_saturating(wait),
            "rendezvous read free: a lower member claims first"
        );
        self.state
            .takeover
            .wait_for_turn(now, SystemTime::now(), wait);
    }

    /// Something of the takeover is due: the probe after a refused one, or our turn to claim.
    async fn takeover_due(&mut self) {
        self.state.idle.ext.deadlines += 1;
        match self
            .state
            .takeover
            .take_due(Instant::now(), SystemTime::now())
        {
            Some(Due::Turn) => {
                if self.state.claims_are_held() || self.rendezvous.is_some() {
                    return;
                }
                if self.state.rival_holder_known() {
                    note_rival_holds(&mut self.state, &self.parts.handler_ctx(&self.sender));
                    return;
                }
                self.claim_on_free().await;
            }
            Some(Due::Probe) => self.walk_to_claim().await,
            None => {}
        }
    }

    /// See [`ends_claim_under_way`].
    fn end_claim_for_the_new_holder(&mut self) {
        if ends_claim_under_way(&mut self.state, self.rival_probe.as_ref()) {
            tracing::debug!(target: "habilis_network::beacon", node = %self.parts.endpoint.id().fmt_short(), "a member holds the rendezvous; staying peer");
            note_rival_holds(&mut self.state, &self.parts.handler_ctx(&self.sender));
        }
    }

    /// Claim the rendezvous, which read free.
    async fn claim_on_free(&mut self) {
        // A door named a holder outside our mesh: it dials us, so no claim for now.
        if self.state.door_links.holds_claim(Instant::now()) {
            return;
        }
        beacon::log_claim_on_free(self.parts.endpoint.id());
        if self.rendezvous_params.answers_jsep() {
            let mut seat = beacon::Seat {
                current: &mut self.rendezvous,
                closing: &mut self.state.beacon_closing,
            };
            if self.pending_bind.is_some() || !beacon::releasable(&mut seat) {
                beacon::log_claim_missed(self.parts.endpoint.id(), beacon::Miss::SlotTaken);
                return;
            }
            self.pending_bind = Some(beacon::spawn_public_bind(
                &self.rendezvous_params,
                self.parts.endpoint.id(),
                beacon::BindKind::Claim,
            ));
        } else {
            let claim = beacon::claim_after_probe(
                &self.rendezvous_params,
                self.parts.endpoint,
                &self.state.address_book,
                beacon::Seat {
                    current: &mut self.rendezvous,
                    closing: &mut self.state.beacon_closing,
                },
                &mut self.state.rungs,
            )
            .await;
            match claim {
                Ok(()) => {
                    // Two joiners that start together both read free twice and claim in the same
                    // instant; the first ask of who serves the rendezvous merges that split.
                    arm_holder_probe(&mut self.state, self.cohost, &self.rendezvous_params);
                    // The new rendezvous never dials us; the reclaim tick re-grafts it.
                    self.state.arm_reclaim(Instant::now());
                    offer_to_the_new_holder(&mut self.state, &self.parts.handler_ctx(&self.sender));
                }
                Err(miss) => beacon::log_claim_missed(self.parts.endpoint.id(), miss),
            }
        }
    }

    /// Walk the rendezvous now and wait for no tick: in the reclaim window, or as at a heal tick.
    async fn walk_to_claim(&mut self) {
        let context = self.parts.handler_ctx(&self.sender);
        let arm = CohostArm {
            policy: self.cohost,
            params: &self.rendezvous_params,
            started: self.started,
        };
        maybe_reclaim(
            &mut self.state,
            &context,
            &arm,
            &mut self.rendezvous,
            &mut self.rival_probe,
            &mut self.pending_bind,
        )
        .await;
        maybe_cohost_with_bind(
            &mut self.state,
            &context,
            &arm,
            &mut self.rendezvous,
            &mut self.rival_probe,
            &mut self.pending_bind,
        )
        .await;
    }

    /// A probe task of the private ladder answered. Its own arm, so that the walk that asked for
    /// it walks again at once and no tick has to wait.
    async fn rung_report(&mut self, report: beacon::RungReport) {
        self.state.idle.ext.rung_report += 1;
        self.state.rungs.note(report, Instant::now());
        self.walk_to_claim().await;
        let context = self.parts.handler_ctx(&self.sender);
        read_ladder_while_unmeshed(
            &mut self.state,
            &self.rendezvous_params,
            self.cohost,
            self.started,
            self.rendezvous.is_some(),
            context.endpoint,
        )
        .await;
    }

    async fn beacon_closed(&mut self) {
        // Each endpoint with the id that was let go of is closed: a beacon that was shed (a yield
        // to a rival, or a rehome), a dead beacon, or a bind that came too late. The id is free of
        // our own corpse, so the re-probe starts now. The reclaim tick below stays as the net.
        self.state.beacon_closing = None;
        self.state.idle.reclaim += 1;
        let context = self.parts.handler_ctx(&self.sender);
        let arm = CohostArm {
            policy: self.cohost,
            params: &self.rendezvous_params,
            started: self.started,
        };
        maybe_reclaim(
            &mut self.state,
            &context,
            &arm,
            &mut self.rendezvous,
            &mut self.rival_probe,
            &mut self.pending_bind,
        )
        .await;
    }

    async fn reclaim(&mut self) {
        self.state.idle.reclaim += 1;
        door_links::expire(&mut self.state, Instant::now());
        let now = Instant::now();
        // A held claim outlasts the window, and the holder may take us only at a later round.
        if self.state.reclaim_until.is_some_and(|until| now < until)
            || self.state.door_links.holds_claim(now)
        {
            self.knock_doors();
        }
        let context = self.parts.handler_ctx(&self.sender);
        let arm = CohostArm {
            policy: self.cohost,
            params: &self.rendezvous_params,
            started: self.started,
        };
        // The ask of who serves the rendezvous rides this ticker and not the heal tick: its deadline
        // comes from the claim of each holder, so the asks of 2 holders are not aligned.
        if self.pending_bind.is_none() {
            start_holder_probe_if_due(
                &mut self.state,
                &arm,
                self.rendezvous.as_ref(),
                &mut self.rival_probe,
                &mut self.holder_prober,
                &mut self.prober_closes,
                context.endpoint.id(),
            )
            .await;
            start_later_rung_probe_if_due(
                &mut self.state,
                &arm,
                self.rendezvous.is_some(),
                &mut self.rival_probe,
                context.endpoint.id(),
            )
            .await;
        }
        maybe_reclaim(
            &mut self.state,
            &context,
            &arm,
            &mut self.rendezvous,
            &mut self.rival_probe,
            &mut self.pending_bind,
        )
        .await;
        read_ladder_while_unmeshed(
            &mut self.state,
            &self.rendezvous_params,
            self.cohost,
            self.started,
            self.rendezvous.is_some(),
            context.endpoint,
        )
        .await;
        retry_join(&mut self.state, &context, self.rendezvous_params.id).await;
        probe::regraft_due(&mut self.state, &context).await;
        probe::refill_isolated(&mut self.state, &context).await;
        webrtc::session_policy::detach_sessions_under_udp(&mut self.state, &context);
    }

    async fn backfill(&mut self) {
        self.state.idle.backfill += 1;
        let context = self.parts.handler_ctx(&self.sender);
        backfill_arm(&mut self.anchors, &mut self.state, &context).await;
    }

    // Counted before the census reads them, so the tick that reports an
    // interval is itself in that interval's numbers.
    async fn digest_round(&mut self) {
        let context = self.parts.handler_ctx(&self.sender);
        gossip::digest_round::advance(&mut self.state, &context, Instant::now()).await;
    }

    async fn state_refresh(&mut self) {
        self.state.idle.state_refresh += 1;
        timers::tick_state_refresh(&mut self.state, self.parts.endpoint, &self.gossip).await;
    }

    async fn linkstate(&mut self) {
        self.state.idle.linkstate += 1;
        let context = self.parts.handler_ctx(&self.sender);
        linkstate_arm(&mut self.state, &context).await;
    }

    async fn session_request(&mut self, request: Driver::Session) {
        self.state.idle.ext.session += 1;
        let context = self.parts.handler_ctx(&self.sender);
        if self
            .app
            .handle_session(request, &mut self.state, &context)
            .await
        {
            self.state.last_sent_at = Instant::now();
        }
    }

    /// A quit from the app (MCP): never hard-exit.
    async fn external_quit(&mut self) {
        let context = self.parts.handler_ctx(&self.sender);
        announce_departure(
            &mut self.state,
            &mut self.app,
            &context,
            QuitParams {
                name: &self.mesh_name,
                leave_label: &self.leave_label,
                exit_on_quit: false,
            },
        )
        .await;
    }

    /// A CLI quit. The result says whether the process exits once the beacon is released.
    async fn quit(&mut self) -> bool {
        let context = self.parts.handler_ctx(&self.sender);
        let exits = announce_departure(
            &mut self.state,
            &mut self.app,
            &context,
            QuitParams {
                name: &self.mesh_name,
                leave_label: &self.leave_label,
                exit_on_quit: self.exit_on_quit,
            },
        )
        .await;
        #[cfg(feature = "host")]
        if exits {
            shutdown::limit_exit();
        }
        exits
    }
}

async fn event_loop<Driver: NodeDriver>(loop_state: EventLoop<Driver>) -> Result<()> {
    let EventLoop {
        sender,
        receiver,
        gossip,
        endpoint,
        mesh: mesh_str,
        name: mesh_name,
        leave_label,
        author,
        sink,
        max_connections,
        state,
        app,
        ipc_rx,
        intervals,
        rendezvous,
        rival_probe,
        rendezvous_params,
        rung_rx,
        knock_rx,
        rung_probe,
        prober_closes,
        rung_reports,
        cohost,
        started,
        external_quit_rx,
        external_req_rx,
        external_msg_tx,
        quit_rx,
        exit_on_quit,
        http_rx,
        unicast_rx,
        chunk_rx,
        fetch_rx,
        lan_contacts,
        direct_rx,
        path_rx,
        send_started_rx,
        relay_refused_rx,
        owned,
        owned_files,
    } = loop_state;

    log_daemon_start(&author);
    // The rendezvous takes no unit of the ceiling: a member at its ceiling may still return to it.
    state.webrtc_admission.set_rendezvous(rendezvous_params.id);
    let wakes = Wakes::of(&state);

    // The surfaced-events ring (`poll`/`fetch` history) lives app-side, fed by
    // the tap the caller attached to `output` before handing it in (both this
    // `output` and the app's own `Output` are clones of that one tapped sink,
    // so events interleave in surfacing order). The loop drives the ring
    // through the app's `drain_surfaced` / poll-deadline hooks — the engine
    // never names the ring's element type.

    // The loop and each per-arm context hold this clone, so they borrow the identity while `state` is mutably borrowed.
    let identity = Arc::clone(&state.identity);
    // Everything a HandlerCtx needs *except* the sender. The ctx itself
    // is built per-arm (`parts.handler_ctx(&sender)`) rather than once out here:
    // a loop-lifetime ctx would borrow `sender` forever, and the
    // resubscribe path must replace `sender`/`receiver` when the gossip
    // stream ends.
    let parts: CtxParts<'_> = CtxParts {
        endpoint: &endpoint,
        mesh: &mesh_str,
        author: &author,
        identity: identity.as_ref(),
        // Computed once for the per-message self-echo compare.
        our_pubkey: identity.author_key(),
        max_connections,
        rendezvous_id: rendezvous_params.id,
        external_msg_tx: external_msg_tx.as_ref(),
        sink: sink.as_ref(),
    };

    // Our own address changes (the home relay arrives after the arrival flood, an
    // interface changes): a `PeerInfo` that was flooded without it is repaired by
    // the next flood, and the watcher keeps only the latest value.
    let mut address_changes = endpoint.watch_addr().stream_updates_only();

    let join_watch = join_watch(cohost, &rendezvous_params, &mesh_str, &mesh_name);

    // A CLI quit sets it: the process exits once the beacon and the endpoints are released.
    let mut lp = Loop {
        parts,
        sender,
        receiver,
        gossip,
        mesh_name,
        leave_label,
        state,
        app,
        ipc_rx,
        intervals,
        rendezvous,
        rival_probe,
        pending_bind: None,
        join_watch,
        holder_prober: beacon::HolderProber::default(),
        rendezvous_params,
        rung_rx,
        knock_rx,
        knocker: beacon::Knocker::default(),
        rung_probe,
        prober_closes,
        rung_reports,
        cohost,
        started,
        external_quit_rx,
        external_req_rx,
        quit_rx,
        exit_on_quit,
        http_rx,
        unicast_rx,
        chunk_rx,
        fetch_rx,
        lan_contacts,
        direct_rx,
        path_rx,
        send_started_rx,
        relay_refused_rx,
        anchors: TickAnchors::now(),
        // Consecutive failed resubscribe attempts (reset on success); at
        // `RESUBSCRIBE_MAX_ATTEMPTS` the gossip actor itself is gone and the daemon shuts down.
        resubscribe_attempts: 0,
        owned,
        owned_files,
    };
    #[cfg(not(target_arch = "wasm32"))]
    watch_own_networks(&mut lp.state).await;
    lp.start().await;
    let mut underlay_changes = underlay_relay_changes(&lp.state);
    let outcome = run_loop(&mut lp, &mut address_changes, &mut underlay_changes, &wakes).await;
    lp.finish(outcome).await
}

/// The daemon's `select!` loop. Returns whether the process exits once the beacon is released:
/// a CLI quit does, and so does the loop's one error exit, which the caller releases before it returns.
async fn run_loop<Driver: NodeDriver>(
    lp: &mut Loop<'_, Driver>,
    address_changes: &mut (impl n0_future::Stream<Item = EndpointAddr> + Unpin),
    underlay_changes: &mut BoxStream<EndpointAddr>,
    wakes: &Wakes,
) -> Result<bool> {
    use n0_future::StreamExt as _;
    let mut exit_after_release = false;
    lp.knock_doors();
    loop {
        // Links come and go in the arms: after each of them, and before the first.
        lp.note_room();
        lp.turn_start().await;
        tokio::select! {
            () = sleep_until_opt(lp.state.ping_round.as_ref().map(|round| round.deadline)) => { lp.ping_deadline(); },
            () = sleep_until_opt(lp.state.ping_round.as_ref().and_then(|round| round.second_probe_at())) => {
                lp.second_probe().await;
            }
            () = sleep_until_opt(lp.app.earliest_poll_deadline()) => { lp.poll_deadline(); },
            () = sleep_until_opt(lp.app.earliest_deadline()) => { lp.expire_deadlines(); },
            () = sleep_until_opt(lp.join_watch.due(lp.state.overlay != Overlay::NeverMeshed)) => { lp.join_check(); },
            ipc_message = recv_opt(&mut lp.ipc_rx.0) => match ipc_message {
                None => { lp.ipc_rx.0 = None; },
                Some(message) => { lp.ipc(message).await; },
            },
            http_req = recv_opt(&mut lp.http_rx.0) => match http_req {
                None => { lp.http_rx.0 = None; },
                Some(request) => { lp.http(request).await; },
            },
            event = lp.receiver.next(), if lp.state.standing.contains(&Standing::GossipOpen) => {
                lp.gossip_event(event).await;
            }
            Some(outcome) = lp.direct_rx.recv() => { lp.direct_outcome(outcome).await; },
            () = wakes.slot_freed.notified() => { lp.top_up_lanes().await; },
            () = wakes.underlay_slot_freed.notified() => {
                lp.state.idle.ext.other += 1;
                #[cfg(feature = "multihop")]
                lp.underlay_round_ended().await;
            }
            () = wakes.offers_due[0].notified() => { lp.retry_offers(); },
            () = wakes.offers_due[1].notified() => { lp.retry_offers(); },
            () = wakes.underlay_session_ended.notified() => {
                lp.state.idle.ext.other += 1;
                #[cfg(feature = "multihop")]
                lp.underlay_round_ended().await;
            }
            () = wakes.route_wake.notified() => {
                // The vector first: a hop that was admitted again is back in our own table, so the
                // pass over the pairs reads the table as it stands.
                #[cfg(feature = "multihop")]
                lp.gate_changed_links().await;
                lp.route_wake();
            }
            () = sleep_until_opt(linkstate_due_at(&lp.state)) => {
                #[cfg(feature = "multihop")]
                lp.linkstate_due().await;
            }
            lan_event = recv_opt(&mut lp.lan_contacts) => match lan_event {
                None => { lp.lan_contacts = None; },
                Some(event) => { lp.lan_event(event).await; },
            },
            Some(address) = address_changes.next() => {
                lp.state.idle.ext.address += 1;
                if lp.state.address_flood_due(&address) {
                    let context = lp.parts.handler_ctx(&lp.sender);
                    gossip::broadcast_peer_info(&mut lp.state, &context).await;
                    lp.state.last_sent_at = Instant::now();
                }
            }
            Some(_) = underlay_changes.next() => { lp.underlay_moved().await; },
            Some(change) = lp.path_rx.recv() => { lp.path_change(change).await; },
            Some(peer) = lp.send_started_rx.recv() => { lp.directed_send_started(peer); },
            Some(refused) = lp.relay_refused_rx.recv() => { lp.relay_refused(refused); },
            frame = recv_opt(&mut lp.unicast_rx) => match frame {
                Some(frame) => { lp.unicast(frame).await; },
                None => { lp.unicast_rx = None; },
            },
            Some(done) = lp.fetch_rx.recv() => { lp.fetch_done(done).await; },
            ask = recv_opt(&mut lp.chunk_rx.0) => match ask {
                Some(ask) => { lp.chunk_ask(ask).await; },
                None => { lp.chunk_rx.0 = None; },
            },
            _ = lp.intervals.prune.tick() => {
                lp.prune();
                lifecycle::end_pending_endpoints(&mut lp.state).await;
            },
            _ = lp.intervals.alive.tick() => { lp.alive().await; },
            _ = lp.intervals.sweep.tick() => {
                lp.sweep().await;
                lifecycle::end_pending_endpoints(&mut lp.state).await;
            },
            _ = lp.intervals.heal.tick() => { lp.heal().await?; },
            _ = lp.intervals.digest_round.tick() => { lp.digest_round().await; },
            Some(decision) = lp.rung_rx.recv() => { lp.rung_change(decision); },
            Some(knock) = lp.knock_rx.recv() => { lp.knocked(knock).await; },
            answer = lp.knocker.answer(), if lp.knocker.is_waiting() => { lp.door_answered(answer); },
            (purpose, answer) = beacon::probe_outcome(&mut lp.rival_probe, &mut lp.prober_closes) => { lp.probe_answer(purpose, answer).await; },
            () = sleep_until_opt(takeover_due_at(&lp.state)) => { lp.takeover_due().await; },
            outcome = beacon::bind_outcome(&mut lp.pending_bind) => { lp.bind_finished(outcome); },
            Some(report) = lp.rung_reports.recv() => { lp.rung_report(report).await; },
            () = closed_opt(&mut lp.state.beacon_closing) => { lp.beacon_closed().await; },
            _ = lp.intervals.reclaim.tick() => { lp.reclaim().await; },
            _ = lp.intervals.backfill.tick() => { lp.backfill().await; },
            _ = lp.intervals.state_refresh.tick() => { lp.state_refresh().await; },
            _ = lp.intervals.linkstate.tick(), if multihop_on(&lp.state) => { lp.linkstate().await; },
            _ = recv_opt(&mut lp.external_quit_rx) => {
                lp.external_quit().await;
                break;
            }
            request = recv_opt(&mut lp.external_req_rx.0) => match request {
                None => { lp.external_req_rx.0 = None; },
                Some(request) => { lp.session_request(request).await; },
            },
            _ = lp.quit_rx.recv() => {
                exit_after_release = lp.quit().await;
                break;
            }
        }
        lp.state.idle.wakeups += 1;
        lp.app.drain_surfaced();
    }
    Ok(exit_after_release)
}

/// Resolve the IPC receiver: reuse a pre-wired channel (MCP / library API) or,
/// for the CLI, spawn the unix-socket listener and own the channel.
/// Returning `Option` keeps the loop's `select!` arm uniform.
///
/// `disabled` is set by the in-process drivers (library API / MCP), which use
/// the typed `session_rx` and bind no socket.
///
/// # Errors
/// The bind of the socket failed.
#[cfg(feature = "host")]
fn spawn_ipc_rx<Cmd: de::DeserializeOwned + Send + 'static>(
    disabled: bool,
    runtime_base: Option<&path::Path>,
    mesh: &MeshId,
    author: &Nickname,
    // the IPC server takes its own clone of the shared sink
    sink: &Arc<dyn NodeSink>,
) -> Result<BoundSocket<Cmd>> {
    // In-process mode (in-process: library API or MCP): no socket. Returning `None` leaves
    // the loop's IPC `select!` arm inert (it pends forever), so the
    // unix-socket listener is never bound — those drivers use the typed
    // `session_rx` instead.
    if disabled {
        return Ok((None, None));
    }
    // No base, no socket: an embedder that configured no runtime root has
    // nowhere to put one. Same inert `select!` arm as the in-process drivers.
    let Some(base) = runtime_base else {
        return Ok((None, None));
    };
    // Bind synchronously here, *before* the caller marks the session ready,
    // so an accepting socket always exists by the time the readiness flag
    // flips. Only the (always-running) accept loop is spawned. A bind
    // failure is fatal: a node that gossips and takes no IPC command cannot be told to leave or to send.
    let (ipc_tx, rx): (
        mpsc::Sender<IpcMessage<Cmd>>,
        mpsc::Receiver<IpcMessage<Cmd>>,
    ) = mpsc::channel(32);
    let serve_sink = Arc::clone(sink);
    // Each bind, the first and each one after a cleaner deleted the socket file, serves into the one channel.
    let spawn_serve: ServeSpawner = Box::new(move |listener| {
        tokio::spawn(ipc::serve(
            listener,
            ipc_tx.clone(),
            Arc::clone(&serve_sink),
        ))
    });
    let kept = KeptSocket::bind(base, mesh, author, spawn_serve)?;
    Ok((Some(rx), Some(kept)))
}

/// When something of the takeover is due, on the clock of the loop's timers.
fn takeover_due_at(state: &EventLoopState) -> Option<TokioInstant> {
    let due = state.takeover.due_at()?;
    Some(TokioInstant::now() + due.saturating_duration_since(Instant::now()))
}

/// Sleep until a ping round's deadline, or pend forever when no round
/// is active. Lets the event loop's `select!` carry a ping-finalize arm
/// that only fires while a round is in flight, without borrowing
/// `state` across the await (the deadline is copied out beforehand).
async fn sleep_until_opt(deadline: Option<TokioInstant>) {
    if let Some(at) = deadline {
        time::sleep_until(at).await;
    } else {
        let forever: future::Pending<()> = future::pending();
        forever.await;
    }
}

/// The watch of a run that starts now. Only the creator of a room co-hosts eagerly: every other
/// member joined. A directory is joined by no user.
fn join_watch(
    cohost: CoHostPolicy,
    params: &beacon::RendezvousParams,
    mesh: &MeshId,
    name: &MeshName,
) -> JoinWatch {
    let joiner = cohost != CoHostPolicy::Eager && !is_directory(mesh, name, &params.lookups);
    JoinWatch::new(TokioInstant::now(), joiner, params.lookups.is_loopback())
}

/// What the cause of a stalled join is read from.
fn stall_facts(lookups: &LookupOpts, endpoint: &Endpoint, state: &EventLoopState) -> StallFacts {
    let relays = endpoint.home_relay_status().get();
    StallFacts {
        uses_relay: lookups.relay_lookup != RelayChoice::Disabled,
        has_relay: relays.iter().any(RelayStatus::is_connected),
        found: state.member_answered(Instant::now()),
        holder: state.door_links.holder_room(Instant::now()),
    }
}

/// The route-wake arm: the gate of the multihop underlay began to refuse a hop, or admitted
/// one that it refused, so the best first hop to a pair on the relay can be another now.
/// The pass dials the pairs whose route changed.
pub(crate) fn route_wake_arm(state: &mut EventLoopState, context: &HandlerCtx<'_>) {
    probe::nudge_climbing_pairs(state, context, true);
}

/// The wake of the multihop handle, which rings when its relay rule starts to refuse a
/// hop and when it admits one that it refused.
#[cfg(feature = "multihop")]
// the wake is the multihop handle's, which the loop and the handle share
fn route_wake_of(state: &EventLoopState) -> Arc<Notify> {
    state.multihop.as_ref().map_or_else(
        // without a handle, a fresh wake that nothing rings
        || Arc::new(Notify::new()),
        habilis_network_iroh_multihop_transport::MultihopHandle::route_wake,
    )
}

/// Without the `multihop` feature there is no multihop transport: the wake never rings.
#[cfg(not(feature = "multihop"))]
// without the feature, a fresh wake that nothing rings
fn route_wake_of(_state: &EventLoopState) -> Arc<Notify> {
    // without the feature, a fresh wake that nothing rings
    Arc::new(Notify::new())
}

/// The wake of each admission table when a wait ends.
#[cfg(feature = "multihop")]
// the handles are shared with the admission tables that ring them
fn offers_due_of(state: &EventLoopState) -> [Arc<Notify>; 2] {
    let lane = state.webrtc_admission.retry_due();
    let underlay = state.underlay_webrtc.as_ref();
    let underlay = underlay.map_or_else(Arc::default, |underlay| underlay.admission.retry_due());
    [lane, underlay]
}

/// Without the `multihop` feature there is no underlay: its wake never rings.
#[cfg(not(feature = "multihop"))]
// the handles are shared with the admission tables that ring them
fn offers_due_of(state: &EventLoopState) -> [Arc<Notify>; 2] {
    [state.webrtc_admission.retry_due(), Arc::default()]
}

/// The wake of the admission table of the multihop underlay, which rings when a round of the
/// underlay ends, whatever its end. It is the table of the underlay, not `webrtc_admission`.
#[cfg(feature = "multihop")]
// the wake is the underlay admission's, which the loop and the underlay share
fn underlay_slot_freed_of(state: &EventLoopState) -> Arc<Notify> {
    state.underlay_webrtc.as_ref().map_or_else(
        // without an underlay, a fresh wake that nothing rings
        || Arc::new(Notify::new()),
        |underlay| underlay.admission.slot_freed(),
    )
}

/// Without the `multihop` feature there is no underlay: the wake never rings.
#[cfg(not(feature = "multihop"))]
// without the feature, a fresh wake that nothing rings
fn underlay_slot_freed_of(_state: &EventLoopState) -> Arc<Notify> {
    // without the feature, a fresh wake that nothing rings
    Arc::new(Notify::new())
}

/// The wake of the `WebRTC` sessions of the multihop underlay, which rings when one ends: a
/// detach of ours, or a close of the far end. A member that a session held is an edge of this
/// node, so its end sends the vector, as a session that attached does (`underlay_round_ended`).
/// A browser has no UDP, so every edge of its own is such a session.
#[cfg(feature = "multihop")]
// the wake is the underlay registry's, which the loop and the sessions share
fn underlay_session_ended_of(state: &EventLoopState) -> Arc<Notify> {
    state.underlay_webrtc.as_ref().map_or_else(
        // without an underlay, a fresh wake that nothing rings
        || Arc::new(Notify::new()),
        |underlay| underlay.handle.session_ended(),
    )
}

/// Without the `multihop` feature there is no underlay: the wake never rings.
#[cfg(not(feature = "multihop"))]
// without an underlay, a fresh wake that nothing rings
fn underlay_session_ended_of(_state: &EventLoopState) -> Arc<Notify> {
    // without an underlay, a fresh wake that nothing rings
    Arc::new(Notify::new())
}

/// Build and emit the `ping_report` for the elapsed round, then clear
/// it. RTT is each pong's local arrival minus the probe broadcast time.
fn finalize_ping_round(state: &mut EventLoopState, sink: &dyn NodeSink) {
    let Some(round) = state.ping_round.take() else {
        return;
    };
    // The ping round only produces the user-facing report below: the multihop
    // transport measures its own links (`MultihopHandle::link_costs`).
    let mut peers: Vec<(Nickname, u64)> = round
        .pongs
        .into_values()
        .map(|pong| (pong.nickname, millis_saturating(pong.rtt)))
        .collect();
    // Two keys of one nickname are two rows, so the RTT breaks the tie and the order is fixed.
    peers.sort_by(|left, right| {
        let by_nickname = left.0.as_str().cmp(right.0.as_str());
        by_nickname.then(left.1.cmp(&right.1))
    });
    // The in-process `ping` request waits on this channel (no event stream to
    // read the report from); the CLI/IPC path leaves it unset and consumes the
    // `ping_report` event below instead.
    if let Some(response) = round.response {
        let _ = response.send(peers.clone());
    }
    // `known` must never be less than the number that responded: a peer can
    // pong and then leave the roster before this ~10s finalize, which would
    // otherwise report responded > known. Clamp so the count stays coherent.
    let known = (state.member_count() - 1).max(peers.len());
    sink.emit(NodeEvent::PingReport { peers, known });
}

/// Per-timer gap anchors; the heal gap also drives the resume-edge hard
/// re-bootstrap. Each timer carries a monotonic anchor AND a wall-clock
/// anchor: on macOS the monotonic clock pauses in lockstep with a
/// sleeping process, so only the wall gap reveals a suspend (see
/// `note_tick_gap` / `run_heal`).
#[derive(Clone, Copy)]
struct TickAnchors {
    alive: Instant,
    sweep: Instant,
    heal: Instant,
    backfill: Instant,
    alive_wall: UnixSecs,
    sweep_wall: UnixSecs,
    heal_wall: UnixSecs,
    backfill_wall: UnixSecs,
}

impl TickAnchors {
    fn now() -> Self {
        let mono = Instant::now();
        let wall = UnixSecs::now();
        Self {
            alive: mono,
            sweep: mono,
            heal: mono,
            backfill: mono,
            alive_wall: wall,
            sweep_wall: wall,
            heal_wall: wall,
            backfill_wall: wall,
        }
    }
}

/// The time-driven maintenance tickers.
struct MaintenanceIntervals {
    prune: time::Interval,
    alive: time::Interval,
    sweep: time::Interval,
    heal: time::Interval,
    /// Fast event-driven failover burst; only does work while
    /// `state.reclaim_until` is open (armed on `NeighborDown`).
    reclaim: time::Interval,
    /// Periodic backfill check (recover slices missed
    /// while partitioned/asleep).
    backfill: time::Interval,
    /// The digest round: the settle ends and the page requests are sent on this tick.
    digest_round: time::Interval,
    state_refresh: time::Interval,
    /// Periodic relay link-state re-broadcast (our own measured links), so peers
    /// keep a fresh routing graph.
    linkstate: time::Interval,
}

/// Outside the reclaim window and before the grace, no walk acts on the reading: a joiner that is
/// not meshed yet applies it itself. The book offers no rung that was not read as ours, so this is
/// how the joiner learns the rung that the beacon binds: the bind check says which rungs are busy
/// at once, a probe reads each new one, and the rung that answers as ours is admitted. A rung that
/// says nothing is asked again, not admitted. It runs on each report of a probe and on each
/// reclaim tick, so the beacon of the mesh is found within a tick of its bind, not after a heal
/// tick.
async fn read_ladder_while_unmeshed(
    state: &mut EventLoopState,
    params: &beacon::RendezvousParams,
    cohost: CoHostPolicy,
    started: Instant,
    holds_beacon: bool,
    endpoint: &Endpoint,
) {
    let meshed = state.overlay.is_meshed();
    let reclaim_open = state
        .reclaim_until
        .is_some_and(|deadline| Instant::now() < deadline);
    let facts = LadderFacts {
        cohost,
        meshed,
        wait: StartupWait::of(started),
        ladder_len: params.bind_ports.len(),
        holds_beacon,
        reclaim_open,
    };
    if reads_ladder_while_unmeshed(facts) {
        beacon::read_ladder(params, endpoint, &state.address_book, &mut state.rungs).await;
    }
}

/// Build the maintenance tickers, eating the first immediate tick on
/// the ones that must wait a full period (we just announced `Joined`).
///
/// Every ticker uses `MissedTickBehavior::Skip`: after the monotonic clock
/// jumps (an App Nap throttle, a SIGSTOP freeze), a default `Burst` ticker
/// fires a catch-up salvo — several backfill checks back-to-back, a
/// heal immediately after the hard re-bootstrap it just ran, a prune replaying
/// its backlog — and poisons the tick-gap telemetry (the burst ticks report a
/// ~0 gap). Each tick here means "do the maintenance now", so a skipped tick is
/// free; `Skip` collapses the salvo to one tick on the next aligned boundary.
async fn build_maintenance_intervals() -> MaintenanceIntervals {
    use n0_future::time::MissedTickBehavior::Skip;

    let mut prune = time::interval(Duration::from_mins(1));
    prune.set_missed_tick_behavior(Skip);
    let mut alive = time::interval(ALIVE_INTERVAL);
    alive.set_missed_tick_behavior(Skip);
    alive.tick().await;
    let mut sweep = time::interval(sweep_interval());
    sweep.set_missed_tick_behavior(Skip);
    sweep.tick().await;
    let mut heal = time::interval(heal_interval());
    heal.set_missed_tick_behavior(Skip);
    heal.tick().await;
    let mut reclaim = time::interval(RECLAIM_INTERVAL);
    reclaim.set_missed_tick_behavior(Skip);
    reclaim.tick().await;
    let mut backfill = time::interval(backfill_interval());
    backfill.set_missed_tick_behavior(Skip);
    backfill.tick().await;
    let mut digest_round = time::interval(DIGEST_ROUND_TICK);
    digest_round.set_missed_tick_behavior(Skip);
    digest_round.tick().await;
    let mut state_refresh = time::interval(STATE_REFRESH);
    state_refresh.set_missed_tick_behavior(Skip);
    state_refresh.tick().await;
    let mut linkstate = time::interval(LINKSTATE_INTERVAL);
    linkstate.set_missed_tick_behavior(Skip);
    linkstate.tick().await;
    MaintenanceIntervals {
        prune,
        alive,
        sweep,
        heal,
        reclaim,
        backfill,
        digest_round,
        state_refresh,
        linkstate,
    }
}

/// `select!`-friendly receive over an optional mpsc channel: yields
/// the next item, `None` once the channel closes, and pends forever
/// when the channel is absent so the arm stays inert for drivers that
/// don't wire it (CLI/MCP). Shared by the ipc / external-quit /
/// external-send arms so the idiom isn't written three ways.
/// Pends while no shed runs; resolves once when the close of the shed beacon is done. A receiver
/// whose sender was dropped also resolves, so a lost close task cannot hold the re-probe back.
async fn closed_opt(rx: &mut Option<oneshot::Receiver<()>>) {
    if let Some(rx) = rx.as_mut() {
        let _ = rx.await;
    } else {
        let forever: future::Pending<()> = future::pending();
        forever.await;
    }
}

async fn recv_opt<T>(rx: &mut Option<mpsc::Receiver<T>>) -> Option<T> {
    match rx.as_mut() {
        Some(rx) => rx.recv().await,
        None => future::pending().await,
    }
}

/// Whether `probe` is one before a claim that started in an old epoch: its answer does not count.
fn is_outdated(state: &EventLoopState, probe: &beacon::RivalProbe) -> bool {
    match probe.purpose {
        beacon::ProbePurpose::BeforeClaim(epoch) => !state.takeover.counts(epoch),
        beacon::ProbePurpose::OfHolder | beacon::ProbePurpose::OfLaterRung => false,
    }
}

/// Stop the dial of a probe before a claim that started in an old epoch: the next probe must not
/// wait for its slot.
pub(super) fn stop_outdated_probe(state: &EventLoopState, probe: Option<&mut beacon::RivalProbe>) {
    if let Some(probe) = probe.filter(|probe| is_outdated(state, probe)) {
        probe.stop_dial();
    }
}

/// Read the answer of a probe before a claim that started in `epoch`: what this member does next. An
/// answer of an old epoch changes nothing and gives `None`. The ports of a private ladder arbitrate
/// at the bind, so only a member of a public mesh waits after a refusal.
pub(super) fn read_claim_answer(
    state: &mut EventLoopState,
    epoch: beacon::ClaimEpoch,
    answer: beacon::WhoAnswer,
    is_public: bool,
    now: Instant,
) -> Option<ClaimGate> {
    if !state.takeover.counts(epoch) {
        return None;
    }
    let probe = if verdict_after_known_holders(beacon::holder_is_there(answer), state) {
        Probe::FoundRival
    } else if is_public && answer.cause() == Some(beacon::Cause::DialOrAlpnRefused) {
        match state.takeover.note_refusal(now) {
            Refusal::TooEarly => Probe::Refused,
            Refusal::LongEnough => Probe::RefusedLongEnough,
        }
    } else {
        Probe::ReadFree
    };
    // A refusal is no holder and no free reading, so it moves no wait of the back-off.
    if matches!(probe, Probe::FoundRival | Probe::ReadFree) {
        let spread = Spread::new(rand::Rng::random_range(&mut rand::rng(), -1.0..=1.0));
        state
            .probe_backoff
            .note_verdict(probe == Probe::FoundRival, now, spread);
    }
    // One free verdict is not enough to claim: one probe can read
    // "free" while a live holder is slow to answer (a lost datagram, a
    // holder in the middle of a bind), and claiming on it stands up a
    // second copy of the id. Two frees in a row (the next reclaim tick
    // re-probes) cut those odds; a genuinely dead beacon costs one
    // extra probe round. This reason is read, not measured.
    let before = if state
        .rendezvous_flags
        .contains(&RendezvousFlag::ProbeReadFree)
    {
        Reading::Free
    } else {
        Reading::NoneKept
    };
    let gate = ClaimGate::after(probe, before);
    // A free reading alone does not end the refusals: the two in turn would never claim.
    if matches!(gate, ClaimGate::StayPeer | ClaimGate::Claim) {
        state.takeover.end_refusals();
    }
    if gate.reading_after() == Reading::Free {
        state.rendezvous_flags.insert(RendezvousFlag::ProbeReadFree);
    } else {
        state
            .rendezvous_flags
            .remove(&RendezvousFlag::ProbeReadFree);
    }
    Some(gate)
}

/// Whether a node that we did not know as a holder ended a claim that was under way: our turn
/// waited, or a probe of before is out, whose answer does not count.
pub(super) fn ends_claim_under_way(
    state: &mut EventLoopState,
    probe: Option<&beacon::RivalProbe>,
) -> bool {
    let Some(ended) = state.takeover.take_holder_came() else {
        return false;
    };
    let is_probe_out = probe.is_some_and(|probe| is_outdated(state, probe));
    ended == Ended::Turn || is_probe_out
}

#[cfg(test)]
mod tests {

    // A cleaner of old temp files deleted the lock file of the member key, and the refresh took the lock again on a new
    // file. The state file of the run holds the first lock, and its drop deletes the state file and the member key.
    // The end of the run must keep the new lock until the state file is gone: a restart that takes the lock in
    // between writes its own state file at the same path, and the old drop would delete it.
    #[cfg(feature = "host")]
    #[test]
    fn the_end_of_a_run_keeps_the_lock_of_the_member_key_while_the_state_file_of_the_run_lives() {
        use crate::daemon::keep_fresh::KeepFresh;
        use crate::daemon::key_lock::KeyLock;
        use crate::daemon::shutdown::OwnedFiles;
        use crate::daemon::state_file::StateFile;
        use crate::protocol::MeshName;
        use std::fs::{self, File};
        use std::sync::Arc;
        use std::time::SystemTime;
        use std::{env, process};
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = env::temp_dir().join(format!("end-key-lock-{}", process::id()));
            drop(fs::remove_dir_all(&dir));
            fs::create_dir_all(&dir).expect("a test folder");
            let state_path = dir.join("nick.state.json");
            let key_lock_path = state_path.with_extension("key.lock");
            let first = File::create(&key_lock_path).expect("the lock file of the member key");
            first.try_lock().expect("the lock is free");
            // shared by the state file and the refresh, as a run shares it
            let original = Arc::new(KeyLock::new(first));
            let mut state: EventLoopState = fresh_state();
            state.state_file = Some(
                StateFile::new(
                    state_path.clone(),
                    &MeshId::from("abcd"),
                    &Nickname::from("nick"),
                    &MeshName::try_new("chat").expect("a name"),
                    &AuthorKey::from([0xab; 32]),
                )
                .key_lock(Some(Arc::clone(&original))),
            );
            state.keep_fresh =
                KeepFresh::new(None, Some(Arc::clone(&original)), Some(&state_path), None);
            drop(original);
            fs::remove_file(&key_lock_path).expect("the cleaner deletes the lock file");
            state.keep_fresh.refresh(SystemTime::now());

            super::release(&mut state, OwnedFiles::default()).await;

            let other = File::open(&key_lock_path).expect("the new lock file");
            let lock_free = other.try_lock().is_ok();
            let state_file_lives = state.state_file.is_some();
            drop(other);
            drop(state);
            drop(fs::remove_dir_all(&dir));
            assert!(
                !(lock_free && state_file_lives),
                "the end of the run let go of the lock of the member key while the state file of the run still lived"
            );
        });
    }
    use std::path::Path;
    use std::time::Duration;

    use tokio::sync::oneshot;

    use n0_future::time;
    use n0_future::time::Instant as TokioInstant;
    use std::sync::Mutex;

    use super::TickAnchors;
    use crate::daemon::claim_gate::ClaimGate;
    use crate::daemon::door_links;
    use crate::daemon::state::{EventLoopState, PingRound};
    use crate::gossip::event::{NodeEvent, NodeSink, SilentSink};
    use crate::protocol::{AuthorKey, MeshId, Message, Nickname, UnixSecs};
    use crate::testing::{self, fresh_state, nick, test_key};
    use crate::util::clock::Instant;
    use crate::util::tuning;
    use crate::{beacon, lifecycle};

    /// One `PingReport` that the engine emitted: the rows and the `known` count.
    #[derive(Debug, PartialEq, Eq)]
    struct Report {
        peers: Vec<(Nickname, u64)>,
        known: usize,
    }

    /// Keeps each `PingReport` that the engine emits.
    #[derive(Default)]
    struct ReportSink(Mutex<Vec<Report>>);

    impl NodeSink for ReportSink {
        fn emit(&self, event: NodeEvent) {
            if let NodeEvent::PingReport { peers, known } = event {
                self.0
                    .lock()
                    .expect("the sink lock")
                    .push(Report { peers, known });
            }
        }
    }

    /// A run keeps its member key at a clean end when it has an owner or a state file that the caller
    /// named, and a run with neither loses it with the run.
    #[cfg(feature = "host")]
    #[test]
    fn a_run_keeps_its_member_key_only_with_an_owner_or_a_named_state_file() {
        let _guard = ::habilis_network_test_tracing::init();
        for (explicit, owner, kept) in [
            (true, false, true),
            (false, true, true),
            (true, true, true),
            (false, false, false),
        ] {
            assert_eq!(
                super::keeps_identity(explicit, owner),
                kept,
                "explicit state file: {explicit}, owner: {owner}"
            );
        }
    }

    /// A run owns the chunk folder under its runtime base, and the control socket only when it bound
    /// one. A run with no runtime base owns neither.
    #[cfg(feature = "host")]
    #[test]
    fn a_run_owns_the_chunk_folder_and_the_socket_that_it_bound() {
        let _guard = ::habilis_network_test_tracing::init();
        let (mesh, author) = (MeshId::from("test"), nick("swift-cedar"));
        let base = Path::new("/runtime-base");

        let bound = super::owned_files(Some(base), &mesh, &author, true);
        let socket = bound.socket.expect("the socket that the run bound");
        let chunks = bound.chunks.expect("the chunk folder of the run");
        assert_eq!(
            socket.file_name().and_then(|name| name.to_str()),
            Some("swift-cedar.ipc.sock"),
            "the control socket of the member"
        );
        assert_eq!(
            chunks.file_name().and_then(|name| name.to_str()),
            Some("swift-cedar.chunks"),
            "the chunk folder of the member"
        );
        assert_eq!(
            socket.parent(),
            chunks.parent(),
            "both are in the runtime folder of the mesh"
        );

        let unbound = super::owned_files(Some(base), &mesh, &author, false);
        assert!(
            unbound.socket.is_none(),
            "a run that bound no socket owns none"
        );
        assert!(unbound.chunks.is_some(), "the chunk folder is the run's");
        assert_eq!(
            super::owned_files(None, &mesh, &author, true),
            super::OwnedFiles::default(),
            "no runtime base, no files"
        );
    }

    /// A state with one peer that was last heard `alive_timeout() + 10 s` ago: due for eviction.
    fn state_with_a_silent_peer() -> EventLoopState {
        let mut state = fresh_state();
        state.peer_for_test("swift-cedar");
        state.surfaced_for_test("swift-cedar");
        let silent = Instant::now()
            .checked_sub(tuning::alive_timeout() + Duration::from_secs(10))
            .expect("the monotonic clock has run past the alive timeout since boot");
        state.heard.insert(test_key("swift-cedar"), silent);
        state
    }

    /// The report lists each peer that answered, and two live keys of one nickname are two peers.
    /// The clamp keeps `known` at least as large as the rows.
    #[test]
    fn the_ping_report_has_a_row_for_each_key_that_answered() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let started = TokioInstant::now();
        let probe = Message::new_ping(&MeshId::from("test"), &nick("us"));
        let (reply, mut report) = oneshot::channel();
        let mut round = PingRound::new(
            &probe,
            started,
            started + Duration::from_secs(10),
            Some(reply),
        );
        for (name, key, millis) in [
            ("twin", test_key("twin#first"), 30),
            ("twin", test_key("twin#second"), 20),
        ] {
            let arrival = started + Duration::from_millis(millis);
            assert!(
                round.record_pong(key, nick(name), &probe.id, arrival),
                "a pong that names the probe is recorded"
            );
        }
        state.arm_ping_round(round);
        let sink = ReportSink::default();

        super::finalize_ping_round(&mut state, &sink);

        let rows = report.try_recv().expect("the round delivers its report");
        let expected = vec![(nick("twin"), 20), (nick("twin"), 30)];
        assert_eq!(
            rows, expected,
            "each key that answered is a row, in a fixed order"
        );
        assert_eq!(
            *sink.0.lock().expect("the sink lock"),
            vec![Report {
                peers: expected,
                known: 2
            }],
            "the event carries the same rows, and `known` is not below the rows that answered"
        );
    }

    /// `known` is the roster that was shown, read from the roster and not from the pongs: a shown
    /// peer that sent no pong is known, and a live peer whose arrival was not shown is not.
    #[test]
    fn the_ping_report_counts_a_shown_peer_that_sent_no_pong_and_not_an_unshown_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        for name in ["answering", "silent", "unshown"] {
            state.peer_for_test(name);
        }
        for name in ["answering", "silent"] {
            state.surfaced_for_test(name);
        }
        let started = TokioInstant::now();
        let probe = Message::new_ping(&MeshId::from("test"), &nick("us"));
        let mut round = PingRound::new(&probe, started, started + Duration::from_secs(10), None);
        assert!(
            round.record_pong(
                test_key("answering"),
                nick("answering"),
                &probe.id,
                started + Duration::from_millis(30)
            ),
            "a pong that names the probe is recorded"
        );
        state.arm_ping_round(round);
        let sink = ReportSink::default();

        super::finalize_ping_round(&mut state, &sink);

        assert_eq!(
            *sink.0.lock().expect("the sink lock"),
            vec![Report {
                peers: vec![(nick("answering"), 30)],
                known: 2
            }],
            "one row for the peer that answered; `known` counts the silent shown peer, not the unshown one"
        );
    }

    /// The answer of a probe of an old epoch changes nothing, whether a hold or a reopen ended the epoch. So one free
    /// answer of the present epoch is the first of the two readings, and not the second.
    #[test]
    fn an_answer_of_an_old_epoch_is_no_reading() {
        let _guard = ::habilis_network_test_tracing::init();
        no_reading_of_an_epoch_that(EventLoopState::forget_rendezvous_verdict);
        no_reading_of_an_epoch_that(|state| {
            let (own, holder) = (testing::endpoint_id(9), testing::endpoint_id(2));
            let held = door_links::note_door_answer(state, own, false, holder);
            assert!(held, "the answer holds the claim");
        });
    }

    fn no_reading_of_an_epoch_that(ends: impl FnOnce(&mut EventLoopState)) {
        let (mut state, now) = (fresh_state(), Instant::now());
        let old = state.takeover.epoch();
        ends(&mut state);
        let present = state.takeover.epoch();
        let free = beacon::WhoAnswer::Unknown(beacon::Cause::NoConnection);
        let refused = beacon::WhoAnswer::Unknown(beacon::Cause::DialOrAlpnRefused);
        let held = beacon::WhoAnswer::Reached(beacon::Cause::NothingToDial);
        for answer in [free, refused, held] {
            let read = super::read_claim_answer(&mut state, old, answer, true, now);
            assert_eq!(read, None, "an old answer was read: {answer:?}");
        }
        let first = super::read_claim_answer(&mut state, present, free, true, now);
        assert_eq!(first, Some(ClaimGate::WaitForSecondReading), "the first");
        for answer in [free, refused, held] {
            let read = super::read_claim_answer(&mut state, old, answer, true, now);
            assert_eq!(read, None, "an old answer was read: {answer:?}");
        }
        let second = super::read_claim_answer(&mut state, present, free, true, now);
        assert_eq!(second, Some(ClaimGate::Claim), "the second");
    }

    /// Control. A punctual sweep tick evicts the peer that is silent past the alive timeout.
    #[test]
    fn a_punctual_sweep_tick_evicts_a_silent_peer() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = state_with_a_silent_peer();
        let mut anchors = TickAnchors::now();

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);

        assert!(
            state.quiet.contains(&test_key("swift-cedar"))
                && !state.peers.contains(&test_key("swift-cedar")),
            "a punctual tick must evict a silent peer"
        );
    }

    /// A sweep tick that comes late on the monotonic clock (the process was starved) gives every
    /// peer a new timeout: the silence is ours.
    #[test]
    fn a_sweep_tick_late_on_the_monotonic_clock_keeps_the_peer() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "maintenance timer stalled");
        let mut state = state_with_a_silent_peer();
        let mut anchors = TickAnchors::now();
        anchors.sweep = Instant::now()
            .checked_sub(tuning::alive_timeout() * 2)
            .expect("the monotonic clock has run past two alive timeouts since boot");

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);

        assert!(
            state.peers.contains(&test_key("swift-cedar"))
                && !state.quiet.contains(&test_key("swift-cedar")),
            "a stalled sweep evicted a peer whose silence is ours"
        );
    }

    /// The monotonic clock stops during a suspend on some hosts, so the quiet TTL on that clock
    /// would hold a quiet peer through a long sleep. The wall-clock time that the monotonic clock
    /// missed counts toward the TTL: a peer quiet for 30 min that sleeps for 40 min is gone.
    #[test]
    fn a_suspend_ages_a_quiet_peer_toward_the_quiet_ttl() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "maintenance timer stalled");
        let mut state = fresh_state();
        let half_hour_ago = Instant::now()
            .checked_sub(Duration::from_mins(30))
            .expect("the monotonic clock has run past 30 min since boot");
        for name in ["swift-cedar", "lost-heron"] {
            state.quiet_for_test(name);
            state.quiet_since.insert(test_key(name), half_hour_ago);
        }
        let mut anchors = TickAnchors::now();
        anchors.sweep_wall = anchors.sweep_wall - Duration::from_mins(40);

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);
        // A live peer whose clock agrees with ours vouches for the sleep: it was a sleep.
        lifecycle::heartbeat::confirm_suspend(&mut state, UnixSecs::now());
        lifecycle::heartbeat::tick_sweep(&mut state, &SilentSink);

        let kept_keys: Vec<AuthorKey> = state.quiet_since.keys();
        let kept: Vec<&AuthorKey> = kept_keys.iter().collect();
        assert!(
            state.quiet.is_empty() && kept.is_empty(),
            "a quiet peer survived 70 min of real silence: {kept:?}"
        );
    }

    /// A live frame whose stamp is 2 h off our clock does not vouch for the stretch: our clock is
    /// the one that is wrong, so the quiet peer keeps its time.
    #[test]
    fn a_frame_that_disagrees_with_our_clock_does_not_vouch_for_a_suspend() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "maintenance timer stalled");
        let mut state = fresh_state();
        let half_hour_ago = Instant::now()
            .checked_sub(Duration::from_mins(30))
            .expect("the monotonic clock has run past 30 min since boot");
        state.quiet_for_test("swift-cedar");
        state
            .quiet_since
            .insert(test_key("swift-cedar"), half_hour_ago);
        let mut anchors = TickAnchors::now();
        anchors.sweep_wall = anchors.sweep_wall - Duration::from_hours(2);

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);
        lifecycle::heartbeat::confirm_suspend(
            &mut state,
            UnixSecs::now() - Duration::from_hours(2),
        );
        lifecycle::heartbeat::tick_sweep(&mut state, &SilentSink);

        assert!(
            state.quiet.contains(&test_key("swift-cedar")),
            "a frame 2 h behind our clock vouched for a wall-clock step"
        );
    }

    /// A vouching frame that comes after the wait is too late: the note lapses after one alive
    /// timeout, so a later frame cannot turn a step that was long ago into a sleep.
    #[test]
    fn a_vouching_frame_after_the_wait_ages_nothing() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "maintenance timer stalled");
        let mut state = fresh_state();
        let half_hour_ago = Instant::now()
            .checked_sub(Duration::from_mins(30))
            .expect("the monotonic clock has run past 30 min since boot");
        state.quiet_for_test("swift-cedar");
        state
            .quiet_since
            .insert(test_key("swift-cedar"), half_hour_ago);
        let mut anchors = TickAnchors::now();
        anchors.sweep_wall = anchors.sweep_wall - Duration::from_hours(2);

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);
        let pending = state
            .clock_evidence
            .suspends
            .pending
            .as_mut()
            .expect("the sweep noted the stretch");
        pending.at = pending
            .at
            .checked_sub(tuning::alive_timeout() * 2)
            .expect("the monotonic clock has run past the wait since boot");
        lifecycle::heartbeat::confirm_suspend(&mut state, UnixSecs::now());
        lifecycle::heartbeat::tick_sweep(&mut state, &SilentSink);

        assert!(
            state.quiet.contains(&test_key("swift-cedar")),
            "a vouching frame after the wait aged a quiet peer"
        );
    }

    /// A step of the wall clock that the monotonic clock did not see looks like a long sleep. No
    /// peer vouches for it, so a quiet peer of 30 min stays: the step must not remove a peer
    /// early.
    #[test]
    fn a_forward_wall_clock_step_does_not_age_a_quiet_peer() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "maintenance timer stalled");
        let mut state = fresh_state();
        let half_hour_ago = Instant::now()
            .checked_sub(Duration::from_mins(30))
            .expect("the monotonic clock has run past 30 min since boot");
        state.quiet_for_test("swift-cedar");
        state
            .quiet_since
            .insert(test_key("swift-cedar"), half_hour_ago);
        let mut anchors = TickAnchors::now();
        anchors.sweep_wall = anchors.sweep_wall - Duration::from_hours(2);

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);

        assert!(
            state.quiet.contains(&test_key("swift-cedar")),
            "a wall-clock step of 2 h removed a peer that was quiet for 30 min"
        );
    }

    /// Control: a punctual sweep leaves a quiet peer of 30 min where it is.
    #[test]
    fn a_punctual_sweep_keeps_a_quiet_peer_inside_the_quiet_ttl() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut state = fresh_state();
        let half_hour_ago = Instant::now()
            .checked_sub(Duration::from_mins(30))
            .expect("the monotonic clock has run past 30 min since boot");
        state.quiet_for_test("swift-cedar");
        state
            .quiet_since
            .insert(test_key("swift-cedar"), half_hour_ago);
        let mut anchors = TickAnchors::now();

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);

        assert!(
            state.quiet.contains(&test_key("swift-cedar")),
            "a quiet peer of 30 min left the roster"
        );
    }

    /// A sweep tick that comes late only on the wall clock (the process was suspended, and the
    /// monotonic clock stopped with it) gives every peer a new timeout too.
    #[test]
    fn a_sweep_tick_late_on_the_wall_clock_keeps_the_peer() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "maintenance timer stalled");
        let mut state = state_with_a_silent_peer();
        let mut anchors = TickAnchors::now();
        anchors.sweep_wall = anchors.sweep_wall - tuning::alive_timeout() * 2;

        super::sweep_arm(&mut anchors, &mut state, &SilentSink);

        assert!(
            state.peers.contains(&test_key("swift-cedar"))
                && !state.quiet.contains(&test_key("swift-cedar")),
            "a suspended sweep evicted a peer whose silence is ours"
        );
    }
    /// The wake for the close of a shed beacon: pending with no shed, ready when the close reports,
    /// ready when the close task is lost.
    async fn wakes_within_a_moment(closing: &mut Option<oneshot::Receiver<()>>) -> bool {
        time::timeout(Duration::from_millis(100), super::closed_opt(closing))
            .await
            .is_ok()
    }

    #[test]
    fn no_shed_does_not_wake_the_loop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            assert!(
                !wakes_within_a_moment(&mut None).await,
                "no shed does not wake the loop"
            );
        });
    }

    #[test]
    fn the_close_of_the_shed_beacon_wakes_the_loop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (done, closed) = oneshot::channel();
            let mut closing = Some(closed);
            assert!(
                !wakes_within_a_moment(&mut closing).await,
                "pends while it closes"
            );

            done.send(()).expect("the receiver is held");

            assert!(
                wakes_within_a_moment(&mut closing).await,
                "the close of the shed beacon wakes the loop"
            );
        });
    }

    #[test]
    fn a_lost_close_task_does_not_hold_the_re_probe_back() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (done, closed): (oneshot::Sender<()>, oneshot::Receiver<()>) = oneshot::channel();
            let mut closing = Some(closed);

            drop(done);

            assert!(
                wakes_within_a_moment(&mut closing).await,
                "a lost close task does not hold the re-probe back"
            );
        });
    }
}

#[cfg(all(test, feature = "host"))]
mod route_wake_tests {
    use crate::daemon::state::Overlay;
    use habilis_network_iroh_multihop_transport::{HandleConfig, MultihopHandle, underlay_secret};
    use iroh::endpoint::presets;
    use iroh::{
        Endpoint, EndpointAddr, EndpointId, RelayConfig, RelayMap, RelayMode, SecretKey,
        TransportAddr,
    };
    use n0_future::StreamExt as _;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time;

    use super::{
        linkstate_arm, linkstate_due, linkstate_now, route_wake_arm, underlay_relay_changes,
    };
    use crate::lookup;
    use crate::lookup::test_relay;
    use crate::testing::{LaneNode, nick};
    use crate::transport::probe::{PathKind, nudge_climbing_pairs};
    use crate::transport::underlay_webrtc::{Allowed, UnderlayWebRtc};
    use crate::transport::{SignalAdmission, UdpTransport};
    use crate::util::tuning;

    use crate::testing;
    async fn multihop_handle() -> MultihopHandle {
        let secret = SecretKey::generate();
        let underlay: Endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(underlay_secret(&secret))
            .relay_mode(RelayMode::Disabled)
            .bind()
            .await
            .expect("bind an underlay");
        MultihopHandle::new(&secret, underlay, HandleConfig::default()).expect("a handle")
    }

    /// One link-state tick of a meshed node with one linked peer, on a handle with `underlay` and
    /// `config`; what the node holds in its own routing view afterwards: the metric of each link
    /// that leaves it.
    async fn own_links_after_a_tick(
        underlay: Endpoint,
        secret: &SecretKey,
        config: HandleConfig,
    ) -> Vec<u32> {
        let node = LaneNode::start().await;
        let context = node.context();
        let mut state = node.state();
        let me = MultihopHandle::new(secret, underlay, config).expect("a handle");
        state.multihop = Some(me.clone());
        state.overlay = Overlay::Meshed;
        state
            .linked_endpoints
            .insert(SecretKey::generate().public());
        linkstate_arm(&mut state, &context).await;
        let own = me.app_id().to_string();
        let view = me.topology_view();
        let costs: Vec<u32> = view
            .edges
            .iter()
            .filter(|edge| edge.from == own)
            .map(|edge| edge.metric)
            .collect();
        state.webrtc_admission.close();
        me.close().await;
        node.endpoint.close().await;
        costs
    }

    async fn loopback_underlay(secret: &SecretKey) -> Endpoint {
        Endpoint::builder(presets::Minimal)
            .secret_key(underlay_secret(secret))
            .relay_mode(RelayMode::Disabled)
            .bind()
            .await
            .expect("bind an underlay")
    }

    /// The cost on the links that a node advertises starts at the floor of its handle, so that a
    /// browser (a handle made with `for_browser`) costs more as a hop in the middle of a route.
    #[test]
    fn the_link_state_arm_advertises_the_link_cost_of_its_handle() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                // The linked peer has no writer yet, so its link has no reading: the floor and the
                // unknown part.
                for (config, expected) in [
                    (HandleConfig::default(), 105),
                    (HandleConfig::for_browser(), 10_105),
                ] {
                    let secret = SecretKey::generate();
                    let underlay = loopback_underlay(&secret).await;
                    assert_eq!(
                        Box::pin(own_links_after_a_tick(underlay, &secret, config)).await,
                        vec![expected],
                        "{config:?}"
                    );
                }
            },
        );
    }

    /// The offers of the underlay that run right after this node sent a vector, to a member that a
    /// session is wanted with. `refusals` notes what the member answered before the vector.
    async fn offers_after_a_vector(refusals: impl FnOnce(&SignalAdmission, EndpointId)) -> usize {
        let node = LaneNode::start().await;
        let context = node.context();
        let mut state = node.state();
        let secret = SecretKey::generate();
        let me = MultihopHandle::new(
            &secret,
            loopback_underlay(&secret).await,
            HandleConfig::default(),
        )
        .expect("a handle");
        // Only the lower underlay id offers.
        let (member, member_underlay) = loop {
            let other = SecretKey::generate();
            let underlay = loopback_underlay(&other).await;
            if underlay.id() > node.endpoint.id() {
                let handle = MultihopHandle::new(&other, underlay.clone(), HandleConfig::default());
                break (handle.expect("a handle"), underlay.id());
            }
            underlay.close().await;
        };
        assert!(
            me.feed_topology(member.link_vector(vec![(me.app_id(), 1)])),
            "the vector of the member is new to us"
        );
        let underlay = UnderlayWebRtc {
            handle: lookup::build_webrtc_handle(node.endpoint.id()),
            admission: SignalAdmission::new(4),
            book: lookup::address_book(&node.endpoint),
            allowed: Allowed::default(),
            endpoint: node.endpoint.clone(),
        };
        refusals(&underlay.admission, member_underlay);
        state.multihop = Some(me.clone());
        state.underlay_webrtc = Some(underlay.clone());
        state.local_udp_transport = UdpTransport::Absent;
        state.overlay = Overlay::Meshed;
        state
            .peer_endpoints
            .insert(nick("bob"), EndpointAddr::new(member.app_id().get()));
        linkstate_arm(&mut state, &context).await;
        assert!(state.last_advertised.is_some(), "the vector went out");
        let offers = underlay.admission.in_flight();
        underlay.admission.close();
        state.webrtc_admission.close();
        member.close().await;
        me.close().await;
        node.endpoint.close().await;
        offers
    }

    /// The vector of this node makes no room at a member that is full: the wait after its refusal
    /// stays, also when it turned us away as not a neighbor before.
    #[test]
    fn a_vector_offers_nothing_to_a_member_that_refused_at_its_cap() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let offers = Box::pin(offers_after_a_vector(|admission, member| {
                    admission.note_not_a_neighbor(member);
                    admission.note_refused(member);
                }))
                .await;
                assert_eq!(offers, 0, "the member is full, whatever vector we sent");
            },
        );
    }

    #[test]
    fn control_a_cap_refusal_with_no_turn_away_keeps_its_wait_after_a_vector() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let offers = Box::pin(offers_after_a_vector(|admission, member| {
                    admission.note_refused(member);
                }))
                .await;
                assert_eq!(offers, 0, "the wait of the refusal runs");
            },
        );
    }

    #[test]
    fn control_a_vector_offers_again_to_a_member_that_turned_us_away_twice() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let offers = Box::pin(offers_after_a_vector(|admission, member| {
                    admission.note_not_a_neighbor(member);
                    admission.note_not_a_neighbor(member);
                }))
                .await;
                assert_eq!(offers, 1, "the vector is what the member lacked");
            },
        );
    }

    /// A change of the links sends the vector at once; a change inside the gap is due at its end and
    /// sends nothing before; a link that came and went inside the gap sends nothing at the end. A
    /// node without a multihop handle sends nothing and has nothing due.
    #[test]
    fn a_change_of_the_links_is_paced_and_a_node_without_multihop_sends_nothing() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let node = LaneNode::start().await;
                let context = node.context();
                let mut state = node.state();
                state.overlay = Overlay::Meshed;
                let (first, second) = (
                    SecretKey::generate().public(),
                    SecretKey::generate().public(),
                );
                state.linked_endpoints.insert(first);
                linkstate_now(&mut state, &context).await;
                assert_eq!(
                    state.last_advertised, None,
                    "a node without a multihop handle sends no vector"
                );
                assert_eq!(state.early_vector.due(), None, "and has nothing due");

                let secret = SecretKey::generate();
                let me = MultihopHandle::new(
                    &secret,
                    loopback_underlay(&secret).await,
                    HandleConfig::default(),
                )
                .expect("a handle");
                state.multihop = Some(me.clone());
                linkstate_now(&mut state, &context).await;
                let sent: Vec<_> = state
                    .last_advertised
                    .iter()
                    .flatten()
                    .map(|(id, _)| *id)
                    .collect();
                assert_eq!(sent, vec![first], "the first change goes out at once");
                assert_eq!(state.early_vector.due(), None, "nothing is due");

                state.linked_endpoints.insert(second);
                linkstate_now(&mut state, &context).await;
                assert_eq!(
                    state.last_advertised.as_ref().map(Vec::len),
                    Some(1),
                    "a change inside the gap does not go out"
                );
                assert!(
                    state.early_vector.due().is_some(),
                    "it is due at the end of the gap"
                );

                state.linked_endpoints.remove(&second);
                linkstate_due(&mut state, &context).await;
                assert_eq!(
                    state.last_advertised.as_ref().map(Vec::len),
                    Some(1),
                    "a link that came and went inside the gap sends nothing"
                );
                assert_eq!(state.early_vector.due(), None, "nothing is due any more");

                state.webrtc_admission.close();
                me.close().await;
                node.endpoint.close().await;
            },
        );
    }

    /// A neighbor dials the underlay at the address of the last vector. A vector that went out
    /// before the underlay had its relay names none, and is sent again once it has one, with the
    /// links unchanged and without waiting for the tick.
    #[test]
    fn a_vector_that_named_no_relay_goes_out_again_once_the_underlay_has_one() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let node = LaneNode::start().await;
                let context = node.context();
                let mut state = node.state();
                state.overlay = Overlay::Meshed;
                state
                    .linked_endpoints
                    .insert(SecretKey::generate().public());
                let (relay, _server) = test_relay::spawn_plain().await.expect("a relay");
                let secret = SecretKey::generate();
                let underlay: Endpoint = Endpoint::builder(presets::Minimal)
                    .secret_key(underlay_secret(&secret))
                    .relay_mode(RelayMode::Custom(RelayMap::empty()))
                    .bind()
                    .await
                    .expect("bind an underlay");
                let me = MultihopHandle::new(&secret, underlay.clone(), HandleConfig::default())
                    .expect("a handle");
                state.multihop = Some(me.clone());
                let mut changes = underlay_relay_changes(&state);
                linkstate_now(&mut state, &context).await;
                let before = state.idle.broadcasts;

                let config = Arc::new(RelayConfig::from(relay.clone())); // The relay actor of iroh shares it.
                underlay.insert_relay(relay, config).await;
                time::timeout(Duration::from_secs(5), changes.next())
                    .await
                    .expect("the loop is told");
                linkstate_now(&mut state, &context).await;
                linkstate_due(&mut state, &context).await;
                time::sleep(tuning::EARLY_VECTOR_GAP).await;
                linkstate_due(&mut state, &context).await;

                assert_eq!(before, 1, "the premise: a vector went out with no relay");
                assert_eq!(state.idle.broadcasts, 2, "and again with it");

                state.webrtc_admission.close();
                me.close().await;
                node.endpoint.close().await;
            },
        );
    }

    /// A vector names the address of the underlay, and a neighbor dials that address. An
    /// underlay with no UDP and no relay yet has none: a vector that names it points nowhere, so
    /// the tick says nothing until the underlay has one.
    #[test]
    fn the_link_state_arm_says_nothing_while_the_underlay_has_no_address() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                // A browser underlay: no UDP socket, and a relay that it has not reached yet, so it
                // binds and has no address. (An endpoint with neither does not bind at all.) The relay
                // here is a listener that never answers.
                let (_silent, relay) = testing::silent_relay_rung();
                let secret = SecretKey::generate();
                let builder = Endpoint::builder(presets::Minimal)
                    .secret_key(underlay_secret(&secret))
                    .relay_mode(RelayMode::custom([relay]));
                let underlay: Endpoint = builder
                    .clear_ip_transports()
                    .bind()
                    .await
                    .expect("bind an underlay with no address yet");
                assert!(underlay.addr().addrs.is_empty(), "the premise: no address");
                assert!(
                    Box::pin(own_links_after_a_tick(
                        underlay,
                        &secret,
                        HandleConfig::default()
                    ))
                    .await
                    .is_empty(),
                    "no link of ours is advertised"
                );
            },
        );
    }

    /// A pair on the relay has the address of its destination dialed. The gate then refuses the destination as
    /// a first hop: the address does not change, because it holds no route. The way through a third member is
    /// taken by the next hop of each node, with no new dial and no wait for the stuck deadline.
    #[test]
    fn a_refused_first_hop_does_not_change_the_address_that_a_pair_on_the_relay_is_dialed_with() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let node = LaneNode::start().await;
                let context = node.context();
                let mut state = node.state();
                let (me, via, dst) = (
                    multihop_handle().await,
                    multihop_handle().await,
                    multihop_handle().await,
                );
                // every link is named by both of its ends
                assert!(
                    me.feed_topology(via.link_vector(vec![(dst.app_id(), 1), (me.app_id(), 1)])),
                    "the route through the third peer is fed to the topology"
                );
                assert!(
                    me.feed_topology(dst.link_vector(vec![(me.app_id(), 1), (via.app_id(), 1)])),
                    "the route through the third peer is fed to the topology"
                );
                assert!(
                    me.feed_topology(me.link_vector(vec![(dst.app_id(), 1), (via.app_id(), 1)])),
                    "the topology carries the route through the third peer"
                );
                state.multihop = Some(me.clone());
                state.note_peer_endpoint(nick("dst"), EndpointAddr::new(dst.app_id().get()));
                state.path_kinds.insert(dst.app_id().get(), PathKind::Relay);

                nudge_climbing_pairs(&mut state, &context, true);
                let dst_key = dst.app_id().get();
                let direct: TransportAddr = state
                    .route_dialed
                    .get(&dst_key)
                    .cloned()
                    .expect("the direct route is dialed");

                me.hold_hop_for_test(dst.app_id());
                route_wake_arm(&mut state, &context);

                let dialed: TransportAddr = state
                    .route_dialed
                    .get(&dst_key)
                    .cloned()
                    .expect("a route is dialed");
                assert_eq!(dialed, direct, "the address of the destination is the same");
                assert_eq!(
                    Some(dialed),
                    me.route_addr(dst.app_id()).map(TransportAddr::Custom),
                    "and it is the address that the handle gives now: a way through the third exists"
                );
                assert_eq!(
                    me.next_hop_of(dst.app_id()),
                    Some(via.app_id()),
                    "the node takes the way through the third peer at once"
                );
                state.webrtc_admission.close();
                me.close().await;
                via.close().await;
                dst.close().await;
                node.endpoint.close().await;
            },
        );
    }
}

#[cfg(all(test, feature = "multihop"))]
mod advertised_changed_tests {
    use std::collections::HashSet;

    use iroh::{EndpointId, SecretKey};

    use super::{advertised_changed, advertised_members};

    fn id(seed: u8) -> EndpointId {
        SecretKey::from_bytes(&[seed; 32]).public()
    }

    /// The links to `members`, each at one cost.
    fn with_cost(members: Vec<EndpointId>) -> Vec<(EndpointId, u32)> {
        members.into_iter().map(|member| (member, 10)).collect()
    }

    #[test]
    fn a_node_that_advertised_nothing_yet_has_a_new_set() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            advertised_changed(None, &[(id(1), 10)]),
            "a node that advertised nothing has a new set"
        );
    }

    /// The links of a node come up 0.1 to 0.4 s apart. The vector of the second one must go
    /// out at once: held back to the tick, the route over its edge would wait 15 s.
    #[test]
    fn a_second_link_that_comes_up_is_a_new_set() {
        let _guard = ::habilis_network_test_tracing::init();
        let first = [(id(1), 10)];
        let both = [(id(1), 10), (id(2), 10)];
        assert!(
            advertised_changed(Some(&first), &both),
            "a second link that comes up is a new set"
        );
    }

    /// A round of the underlay that attached a session adds an edge without a gossip link: the
    /// set changes, and the vector follows the end of the round. Without a change, nothing goes.
    #[test]
    fn a_session_that_attached_is_a_new_set() {
        let _guard = ::habilis_network_test_tracing::init();
        let linked = HashSet::from([id(1)]);
        let before = with_cost(advertised_members(&linked, &[], &HashSet::new()));
        let after = with_cost(advertised_members(&linked, &[id(2)], &HashSet::new()));
        assert!(
            advertised_changed(Some(&before), &after),
            "a session that attached is a new set"
        );
        assert!(
            !advertised_changed(Some(&after), &after),
            "the same set after the attach is not new"
        );
    }

    /// A link that flaps and comes back leaves the set that went out: no second broadcast.
    #[test]
    fn a_link_that_comes_back_is_the_set_that_went_out() {
        let _guard = ::habilis_network_test_tracing::init();
        let both = [(id(1), 10), (id(2), 10)];
        assert!(
            !advertised_changed(Some(&both), &both),
            "a link that comes back does not change the set"
        );
    }
}

#[cfg(all(test, feature = "multihop"))]
mod advertised_members_tests {
    use std::collections::HashSet;

    use iroh::{EndpointId, SecretKey};

    fn id(seed: u8) -> EndpointId {
        SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn sorted(mut members: Vec<EndpointId>) -> Vec<EndpointId> {
        members.sort_unstable();
        members
    }

    /// The route graph of every member is built from these links. A pair whose gossip dial
    /// was refused before its session, or whose gossip link the relay watcher closed, still
    /// has a session on the underlay that carries cells: without its edge, no route to the
    /// member exists, and the pair is locked out until the gossip link comes back.
    #[test]
    fn a_member_with_a_held_session_and_no_gossip_link_is_an_edge() {
        let _guard = ::habilis_network_test_tracing::init();
        let linked = HashSet::from([id(1)]);
        let members = super::advertised_members(&linked, &[id(2)], &HashSet::new());
        assert_eq!(
            sorted(members),
            sorted(vec![id(1), id(2)]),
            "a held session with no gossip link is an edge"
        );
    }

    #[test]
    fn a_member_that_is_linked_and_held_is_one_edge() {
        let _guard = ::habilis_network_test_tracing::init();
        let linked = HashSet::from([id(1)]);
        let members = super::advertised_members(&linked, &[id(1)], &HashSet::new());
        assert_eq!(members, vec![id(1)], "a linked and held member is one edge");
    }

    #[test]
    fn with_no_held_session_the_edges_are_the_gossip_links() {
        let _guard = ::habilis_network_test_tracing::init();
        let linked = HashSet::from([id(1), id(2)]);
        let members = super::advertised_members(&linked, &[], &HashSet::new());
        assert_eq!(
            sorted(members),
            sorted(vec![id(1), id(2)]),
            "with no held session the edges are the gossip links"
        );
    }

    /// A stuck hop is no edge, whether a gossip link or a held session names it: the set that the
    /// next vector is compared with leaves it out too, so the step to stuck is a new set.
    #[test]
    fn a_stuck_hop_is_no_edge_and_its_step_to_stuck_is_a_new_set() {
        let _guard = ::habilis_network_test_tracing::init();
        let linked = HashSet::from([id(1), id(2)]);
        let held = [id(3)];
        let before = super::advertised_members(&linked, &held, &HashSet::new());
        let after = super::advertised_members(&linked, &held, &HashSet::from([id(2), id(3)]));
        assert_eq!(
            after,
            vec![id(1)],
            "the stuck gossip link and the stuck held session are no edge"
        );
        let cost = |members: Vec<EndpointId>| -> Vec<(EndpointId, u32)> {
            members.into_iter().map(|member| (member, 10)).collect()
        };
        assert!(
            super::advertised_changed(Some(&cost(before)), &cost(after)),
            "the step to stuck is a new set, so an early vector goes out"
        );
    }
}

#[cfg(test)]
mod chain_tests {

    use super::EventLoopError;

    use std::io;
    use std::io::ErrorKind;
    #[test]
    fn an_internal_cause_keeps_its_chain() {
        let _guard = ::habilis_network_test_tracing::init();
        let io = io::Error::new(ErrorKind::AddrInUse, "Address already in use");
        let cause = anyhow::Error::new(io).context("bind the endpoint");
        let error = anyhow::Error::new(EventLoopError::internal(cause));
        let text = format!("{error:#}");
        assert!(
            text.contains("Address already in use"),
            "the io cause of EventLoopError is lost: {text}"
        );
    }
}

// The `rung_rx` arm of the loop, with a real node on a local relay. The tests of `apply_rung_change`
// call it with one decision, so they cannot tell a loop that applies each decision from one that
// reads the last decision of the channel only.
#[cfg(all(test, feature = "host", feature = "iroh-test-utils"))]
mod rung_arm_tests {
    use std::time::Duration;

    use iroh::RelayUrl;
    use n0_future::time::{self, Instant as TokioInstant};
    use tokio::sync::mpsc;

    use crate::daemon::node::Node;
    use crate::daemon::setup::{SetupParams, setup_mesh};
    use crate::lookup::{RungChange, RungDecision, test_relay};
    use crate::protocol::meshes::Lookup;
    use crate::{embed, membership};

    fn rung_of(host: &str) -> RelayUrl {
        format!("https://{host}.example/")
            .parse()
            .expect("a test host forms a valid https URL")
    }

    fn moved_to(rung: &RelayUrl) -> RungDecision {
        RungDecision {
            from: None,
            rung: Some(rung.clone()),
            change: RungChange::Moved,
        }
    }

    /// 2 rung decisions that are in the channel when the loop reads it are both applied. A `Moved`
    /// decision registers its rung for joiners and sheds nothing, so the book of the node shows
    /// each rung that the loop applied. A loop that applied only the newest decision of the
    /// channel registers the second rung and never the first.
    ///
    /// The test does not check the order of the 2 decisions: the book merges the rungs, and a
    /// union does not depend on the order. The order rests on the channel and on the one arm. If a
    /// later change makes a `Moved` decision replace the entry of the book, the first assertion
    /// fails with both decisions applied: change the observable, not the loop.
    ///
    /// The decisions are synthetic: production sends a `Moved` decision with the generation of a
    /// monitor, and the arm does not read that field.
    #[test]
    fn two_rung_decisions_in_the_channel_are_both_applied_by_the_loop() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
            let options = membership::JoinOptions::default()
                .lookup(vec![Lookup::Relay])
                .relay_urls(vec![relay.to_string()]);
            let (kind, author) = membership::resolve_kind(&options, None).expect("a kind");
            let config = setup_mesh(
                kind,
                SetupParams::new(author, embed::SilentSink).max_connections(8),
            )
            .await
            .expect("a relay mesh sets up");
            let book = config.transports.address_book.clone();
            let rendezvous = config.rendezvous.rendezvous_params.id;
            // The config holds the receiver, and the channel has no bound: both decisions are in
            // the channel before the loop exists, so its first read finds both, on any runtime.
            let (first, second) = (rung_of("rung-first"), rung_of("rung-second"));
            let rung_tx = &config.rendezvous.rendezvous_params.rung_tx;
            rung_tx
                .send(moved_to(&first))
                .expect("the config holds the channel");
            rung_tx
                .send(moved_to(&second))
                .expect("the config holds the channel");
            let (inbound_tx, _inbound_rx) = mpsc::channel(1);
            let node = Node::spawn(config, membership::MembershipApp::new(inbound_tx), None);

            let registered = || -> Vec<RelayUrl> {
                let Some(info) = book.get_endpoint_info(rendezvous) else {
                    return Vec::new();
                };
                let address = info.into_endpoint_addr();
                address.relay_urls().cloned().collect()
            };
            let deadline = TokioInstant::now() + Duration::from_secs(10);
            while !registered().contains(&second) && TokioInstant::now() < deadline {
                time::sleep(Duration::from_millis(20)).await;
            }
            let rungs = registered();
            node.leave().await.expect("the node leaves");

            assert!(
                rungs.contains(&second),
                "the loop did not apply the last decision: {rungs:?}"
            );
            assert!(
                rungs.contains(&first),
                "the loop skipped the first of 2 decisions that were in the channel (or a `Moved` decision no longer merges into the book): {rungs:?}"
            );
        });
    }
}

/// A run that is refused its claim returns, also when a part of its close does not end.
#[cfg(all(test, unix, feature = "host"))]
mod refused_run_tests {
    use std::future::{self, Future};
    use std::path::PathBuf;
    use std::time::Duration;
    use std::{env, fs, mem, process};

    use iroh::endpoint::Connection;
    use iroh::protocol::{AcceptError, ProtocolHandler, Router};
    use n0_future::time;
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::pause;

    use crate::daemon::node::Node;
    use crate::daemon::setup::{SetupKind, SetupParams, setup_mesh};
    use crate::daemon::shutdown::OwnedEndpoints;
    use crate::daemon::{DriverMode, EventLoopConfig, registry};
    use crate::embed::{AppClass, EventLoopState, HandlerCtx, InboundApp, NodeApp, NodeDriver};
    use crate::protocol::messages::Authored;
    use crate::protocol::{MeshConfig, MeshName, Nickname};
    use crate::util::tuning::{RENDEZVOUS_CLOSE, router_shutdown};
    use crate::{embed, membership};

    const ALPN: &[u8] = b"habilis-test/refused/1";

    /// Its shutdown never ends, and lets the thread go.
    #[derive(Debug, Clone)]
    struct NeverEnds;

    impl ProtocolHandler for NeverEnds {
        fn accept(
            &self,
            _connection: Connection,
        ) -> impl Future<Output = Result<(), AcceptError>> + Send {
            future::ready(Ok(()))
        }

        async fn shutdown(&self) {
            let () = future::pending().await;
        }
    }

    /// Its shutdown ends at once.
    #[derive(Debug, Clone)]
    struct Ends;

    impl ProtocolHandler for Ends {
        fn accept(
            &self,
            _connection: Connection,
        ) -> impl Future<Output = Result<(), AcceptError>> + Send {
            future::ready(Ok(()))
        }
    }

    /// The most that the close of a refused run can take by its own bounds, and a margin.
    fn limit(margin: Duration) -> Duration {
        router_shutdown() + RENDEZVOUS_CLOSE + margin
    }

    /// The config of a run that will be refused: its lock file is gone. Its router has `handler`.
    async fn refused_config(
        test: &str,
        handler: impl ProtocolHandler,
    ) -> (EventLoopConfig, PathBuf) {
        use std::os::unix::fs::PermissionsExt as _;
        let base = env::temp_dir().join(format!("refused-{test}-{}", process::id()));
        drop(fs::remove_dir_all(&base));
        fs::create_dir_all(&base).expect("a test folder");
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).expect("a private folder");
        let nickname = Nickname::try_new("member").expect("a nickname");
        let kind = SetupKind::Create {
            name: MeshName::try_new("refused").expect("a name"),
            config: MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh"),
            advertise: None,
            password: None,
            invite_only: false,
        };
        let params: SetupParams =
            SetupParams::new(nickname.clone(), embed::SilentSink).runtime_base(base.clone());
        let mut config = setup_mesh(kind, params).await.expect("the setup");
        let router = Router::builder(config.endpoints.endpoint.clone())
            .accept(ALPN, handler)
            .spawn();
        drop(mem::replace(&mut config.endpoints.router, router));
        fs::remove_file(registry::daemon_lock_path(
            &base,
            &config.mesh.mesh,
            &nickname,
        ))
        .expect("the lock file of the setup");
        let (quit, quit_rx) = mpsc::channel(1);
        // The sender lives as long as the run: a closed channel is a quit.
        mem::forget(quit);
        config.runtime.driver = DriverMode::InProcess {
            msg_tx: None,
            quit_rx,
        };
        (config, base)
    }

    fn app() -> membership::MembershipApp {
        membership::MembershipApp::new(mpsc::channel(1).0)
    }

    #[test]
    fn a_refused_run_returns_when_a_handler_shutdown_never_ends() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            ::habilis_network_test_tracing::expect_warn(
                "habilis_network::lifecycle",
                "router shutdown did not end",
            );
            let (config, base) = refused_config("never-ends", NeverEnds).await;
            pause();
            let ended = time::timeout(
                limit(Duration::from_secs(1)),
                Box::pin(super::run(config, app(), None, None)),
            )
            .await;
            drop(fs::remove_dir_all(base));
            let ended = ended.expect("the refused run did not return inside its own limits");
            assert!(ended.is_err(), "the run was not refused");
        });
    }

    /// Its requests carry their reply channel, and it never gets to one.
    struct Idle;

    #[async_trait::async_trait]
    impl NodeApp for Idle {
        fn classify(&self, _message: &Authored) -> AppClass {
            AppClass::NONE
        }

        async fn on_app_frame(
            &mut self,
            _frame: InboundApp<'_>,
            _state: &mut EventLoopState,
            _ctx: &HandlerCtx<'_>,
        ) -> bool {
            true
        }
    }

    #[async_trait::async_trait]
    impl NodeDriver for Idle {
        type Session = oneshot::Sender<()>;
        type Http = ();
        type Ipc = ();

        async fn handle_session(
            &mut self,
            _request: Self::Session,
            _state: &mut EventLoopState,
            _context: &HandlerCtx<'_>,
        ) -> bool {
            true
        }
    }

    /// A send gets its place in the channel and puts the request in later. A run that ends between
    /// the 2 must still drop the request: else its reply channel stays open for as long as a sender
    /// lives, and the caller waits for ever.
    #[test]
    fn a_request_that_is_sent_as_the_run_ends_closes_its_reply_channel() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (config, base) = refused_config("late-request", Ends).await;
            pause();
            let node = Node::spawn(config, Idle, None);
            let sender = node.sender();
            let place = sender.reserve().await.expect("the run has not started yet");
            sender.closed().await;
            let (reply, answered) = oneshot::channel();
            // The run must not wait for the place that is held.
            let left = time::timeout(Duration::from_secs(5), node.leave())
                .await
                .expect("the run ends while a place in its channel is held");
            let refused = left.expect_err("the start of the run is refused");
            assert!(
                !refused.to_string().contains("the node was not closed"),
                "the run ended by itself, not by the bound of the leave: {refused}"
            );
            place.send(reply);

            let answer = time::timeout(Duration::from_secs(5), answered).await;

            drop(fs::remove_dir_all(base));
            let answer = answer.expect("the reply channel of the late request was never closed");
            assert!(answer.is_err(), "no loop runs, so nothing answers");
        });
    }

    /// `run` drops its receivers at once when nothing polls it: the node that is dropped or crashes
    /// aborts its task, which can be before the first poll.
    #[test]
    fn a_run_that_drops_before_its_first_poll_closes_the_reply_of_a_late_request() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (mut config, base) = refused_config("unpolled-run", Ends).await;
            // The run that drops unpolled closes nothing, and an endpoint that drops open is an error: so
            // this test closes first what a refused start closes.
            let owned = OwnedEndpoints::new(
                config.endpoints.router.clone(),
                config.endpoints.endpoint_owner,
                &config.transports,
            );
            tokio::join!(
                owned.close(),
                super::release_setup_probes(&mut config.rendezvous)
            );
            pause();
            let (sender, requests) = mpsc::channel(1);
            let place = sender.reserve().await.expect("the channel is open");

            drop(super::run(config, Idle, Some(requests), None));
            let (reply, answered) = oneshot::channel();
            place.send(reply);

            let answer = time::timeout(Duration::from_secs(5), answered).await;
            drop(fs::remove_dir_all(base));
            let answer = answer.expect("the reply channel of the late request was never closed");
            assert!(answer.is_err(), "no loop runs, so nothing answers");
        });
    }
}
