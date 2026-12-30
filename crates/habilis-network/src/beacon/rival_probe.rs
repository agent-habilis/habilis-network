use std::collections::BTreeSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use futures_util::future as future_util;
use iroh::address_lookup::AddressLookupServices;
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayUrl, TransportAddr};
use n0_future::task::JoinHandle;
use tokio::sync::{oneshot, watch};

use crate::lookup::{
    self, EndpointError, EndpointRole, LanService, ProbeAnswer, TransportHandles, TransportOpts,
    await_close, build_endpoint, probe_answer,
};
use crate::protocol::meshes::{LookupOpts, RelayChoice};
use crate::util::clock::Instant;
use crate::util::tuning::{DHT_HOLDER_PROBE, HEAL_PROBE, RENDEZVOUS_CLOSE, heal_interval};

use super::{
    Ask, AskOutcome, Cause, RendezvousParams, WhoAnswer, ask_who, beacon_lookups, rendezvous_addr,
    rung_is_busy,
};

use n0_future::{task, time};
use std::future;
use std::pin::pin;
/// A public probe-before-claim running **off** the event loop.
///
/// The probe answers one question — does a beacon already serve this
/// rendezvous? — and it answers it slowly: a free rendezvous is only
/// provably free once the dial has exhausted its budget, so the common
/// "nobody is home, claim it" case costs the full [`HEAL_PROBE`].
/// Paid inline that was ~5s per heal tick during which the sole event loop
/// polled nothing at all: no gossip, no IPC, and — the reason this exists —
/// no quit. A departure landing in that window missed `Node::leave`'s
/// budget entirely, the caller tore the endpoint down underneath the
/// still-running loop, and the graceful `Left` never went out.
///
/// So the probe rides its own task and publishes its verdict through a
/// channel the loop selects on, exactly as the relay-rung walk does
/// through [`RendezvousParams::rung_tx`]. What stays on the loop is only
/// the bind, which is milliseconds.
/// Why a probe runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbePurpose {
    /// A node that holds no beacon asks whether a holder serves the id, before it claims.
    BeforeClaim,
    /// The holder asks who serves its own rung, and reads whether a rival serves it.
    OfHolder,
    /// The holder asks who serves a later rung of the relay ladder ([`super::LaterRungs`]), and
    /// links to the holder there. It is no contest: each of the two keeps its rung.
    OfLaterRung,
}

impl ProbePurpose {
    /// Whether the probe asks at an address that it names, from a holder.
    fn is_ask_of_holder(self) -> bool {
        match self {
            Self::BeforeClaim => false,
            Self::OfHolder | Self::OfLaterRung => true,
        }
    }
}

/// A single long-lived dialer endpoint reused across steady-state [`ProbePurpose::OfHolder`]
/// probes. Keeping one endpoint avoids binding and closing hundreds of throwaway endpoints during
/// multi-hour runs, while retiring it on any relay rung change or non-`Ours` verdict prevents
/// stale per-id QUIC state from sticking across failovers.
#[derive(Debug, Default)]
pub(crate) struct HolderProber {
    rung: Option<RelayUrl>,
    endpoint: Option<Endpoint>,
    pending: Option<oneshot::Receiver<(Option<RelayUrl>, Endpoint)>>,
}

/// What [`HolderProber::prepare`] hands to a holder probe task: either a cached endpoint to reuse,
/// or a channel to send back a freshly bound healthy endpoint.
pub(crate) enum ProberSlot {
    Reused(Endpoint),
    Bind(oneshot::Sender<(Option<RelayUrl>, Endpoint)>),
}

impl HolderProber {
    /// Prepare a holder probe for `rung`: return [`ProberSlot::Reused`] when the cached endpoint
    /// matches `rung`, or [`ProberSlot::Bind`] so the off-loop probe task can hand a healthy newly
    /// bound endpoint back without stalling the event loop.
    pub(crate) fn prepare(
        &mut self,
        rung: Option<&RelayUrl>,
        closes: &mut Vec<oneshot::Receiver<()>>,
    ) -> ProberSlot {
        if let Some(reused) = self.for_rung(rung, closes) {
            return ProberSlot::Reused(reused);
        }
        self.drain_pending(closes);
        let (tx, rx) = oneshot::channel();
        self.pending = Some(rx);
        ProberSlot::Bind(tx)
    }

    /// Return the cached endpoint if it was bound for `rung`, or retire it into `closes` if the
    /// relay rung changed.
    pub(crate) fn for_rung(
        &mut self,
        rung: Option<&RelayUrl>,
        closes: &mut Vec<oneshot::Receiver<()>>,
    ) -> Option<Endpoint> {
        prune_finished_closes(closes);
        if self.endpoint.is_some() && self.rung.as_ref() != rung {
            self.retire(closes);
        }
        self.endpoint.clone()
    }

    /// Cache `endpoint` for `rung`, retiring any previous endpoint into `closes`.
    pub(crate) fn store(
        &mut self,
        rung: Option<RelayUrl>,
        endpoint: Endpoint,
        closes: &mut Vec<oneshot::Receiver<()>>,
    ) {
        prune_finished_closes(closes);
        if let Some(previous) = self.endpoint.replace(endpoint) {
            closes.push(super::rendezvous::spawn_bounded_close(
                RENDEZVOUS_CLOSE,
                async move {
                    previous.close().await;
                },
            ));
        }
        self.rung = rung;
    }

    /// Adopt the newly bound endpoint handed back by a healthy (`WhoAnswer::Ours`) holder probe if
    /// its relay rung still matches `expected`; otherwise close it bounded in the background.
    ///
    /// The caller has read the verdict `Ours` of that probe, and the probe task sends the endpoint before it sends the
    /// verdict, so the endpoint is in the channel when this reads it: a receiver that is empty here never gets one.
    pub(crate) fn accept_pending(
        &mut self,
        expected: Option<&RelayUrl>,
        closes: &mut Vec<oneshot::Receiver<()>>,
    ) {
        let Some(mut pending) = self.pending.take() else {
            return;
        };
        if let Ok((rung, endpoint)) = pending.try_recv() {
            if rung.as_ref() == expected {
                self.store(rung, endpoint, closes);
            } else {
                prune_finished_closes(closes);
                closes.push(super::rendezvous::spawn_bounded_close(
                    RENDEZVOUS_CLOSE,
                    async move {
                        endpoint.close().await;
                    },
                ));
            }
        }
    }

    /// Close the cached endpoint (and any pending newly bound endpoint) in the background, bounded
    /// by [`RENDEZVOUS_CLOSE`], so the next holder probe starts with a fresh endpoint.
    pub(crate) fn retire(&mut self, closes: &mut Vec<oneshot::Receiver<()>>) {
        prune_finished_closes(closes);
        self.drain_pending(closes);
        self.rung = None;
        if let Some(previous) = self.endpoint.take() {
            closes.push(super::rendezvous::spawn_bounded_close(
                RENDEZVOUS_CLOSE,
                async move {
                    previous.close().await;
                },
            ));
        }
    }

    /// Gracefully close the cached endpoint (and any pending newly bound endpoint) on shutdown,
    /// bounded by [`RENDEZVOUS_CLOSE`].
    pub(crate) async fn close(&mut self) {
        self.rung = None;
        let cached = self.endpoint.take();
        let pending = self.pending.take();
        if let Some(endpoint) = cached {
            await_close(RENDEZVOUS_CLOSE, "holder-probe endpoint", endpoint.close()).await;
        }
        if let Some(mut rx) = pending
            && let Ok((_, endpoint)) = rx.try_recv()
        {
            await_close(RENDEZVOUS_CLOSE, "holder-probe endpoint", endpoint.close()).await;
        }
    }

    fn drain_pending(&mut self, closes: &mut Vec<oneshot::Receiver<()>>) {
        if let Some(mut rx) = self.pending.take()
            && let Ok((_, endpoint)) = rx.try_recv()
        {
            closes.push(super::rendezvous::spawn_bounded_close(
                RENDEZVOUS_CLOSE,
                async move {
                    endpoint.close().await;
                },
            ));
        }
    }
}

fn prune_finished_closes(closes: &mut Vec<oneshot::Receiver<()>>) {
    closes
        .retain_mut(|closed| matches!(closed.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
}

#[derive(Debug)]
#[must_use]
pub(crate) struct RivalProbe {
    /// The answer of the probe. A dropped sender (the task died) reads as `Reached`: someone may be
    /// there, so the member stays a peer (see [`answer_of`]).
    pub(crate) rx: oneshot::Receiver<WhoAnswer>,
    pub(crate) task: JoinHandle<()>,
    /// The throwaway prober endpoints, retained for the same reason `Rendezvous` retains its own:
    /// aborting the task drops the endpoints open, and iroh tears an unclosed endpoint down
    /// ungracefully. The task closes them on the happy path; this is for the departure that cancels
    /// it first. A public probe dials with one endpoint. A private ladder has one endpoint for each
    /// busy rung ([`spawn_ladder_probe`]). Empty when the probe never dialed: an unanswerable target
    /// pre-resolves the verdict without an endpoint, and a ladder with no busy rung is free. It is
    /// empty too for a probe that reads a record and binds its endpoint on its own task, after the
    /// read: that task closes the endpoint itself, and the drop of the probe only cancels it.
    pub(crate) endpoints: Vec<Endpoint>,
    /// Tells the task to stop dialing and go straight to its own close.
    /// `None` when there is no dial to stop.
    pub(crate) cancel: Option<oneshot::Sender<()>>,
    pub(crate) ask: Ask,
    /// When the ask started.
    pub(crate) asked_at: Instant,
    /// Nobody reads the answer ([`Self::void`]).
    pub(crate) void: bool,
    /// Ends when the task has closed its prober, which can be after the answer. `None` when the
    /// close, if there is one, comes before the answer.
    pub(crate) closed: Option<oneshot::Receiver<()>>,
}

impl RivalProbe {
    /// An ask that already has its answer, for a test of who reads it.
    #[cfg(test)]
    pub(crate) fn answered(ask: Ask, answer: WhoAnswer) -> Self {
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(answer);
        Self {
            rx,
            task: task::spawn(future::pending()),
            endpoints: Vec::new(),
            cancel: None,
            ask,
            asked_at: Instant::now(),
            void: false,
            closed: None,
        }
    }

    /// The answer is worth nothing any more: the dial is cancelled and [`probe_outcome`] gives no
    /// verdict. The probe keeps its slot until its task ends, so that a departure still waits for
    /// the close of its endpoint.
    pub(crate) fn void(&mut self) {
        self.void = true;
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
    }

    /// Stop the probe and wait for its endpoint to close gracefully — the
    /// departure counterpart to letting the task finish, and the same bounded
    /// shape as `Rendezvous::shed_and_wait` for the same reason.
    ///
    /// The task closes its own endpoint, so this cancels the dial and waits for
    /// the task rather than aborting it. An abort could land while the task is
    /// already inside `close()`, which cuts that close short, and a second
    /// `close()` returns at once while one is in flight, so nothing would
    /// finish it.
    pub(crate) async fn abort_and_close(mut self) {
        if self.endpoints.is_empty() && self.task.is_finished() {
            // The ask is over, and no endpoint is left to close: a probe that reads a record binds its
            // endpoint in its task, which closes it before it ends.
            return;
        }
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
        await_close(RENDEZVOUS_CLOSE, "rival-probe endpoint", &mut self.task).await;
    }
}

/// A drop that no one asked to close (the daemon task was aborted, as a crash does) cancels the
/// dial and leaves the task to run its own close. An abort would drop the last handle of the
/// prober open. A probe with no dial to cancel has no endpoint, so its task is aborted.
impl Drop for RivalProbe {
    fn drop(&mut self) {
        match self.cancel.take() {
            Some(_cancel) => {}
            // A void probe was cancelled already, and its task may be closing.
            None if self.void => {}
            None => self.task.abort(),
        }
    }
}

/// End the ask that runs, if there is one, so that the next one can start: its dial stops, and its
/// endpoint closes off the loop, which `closes` tracks.
pub(crate) fn end_ask(probe: &mut Option<RivalProbe>, closes: &mut Vec<oneshot::Receiver<()>>) {
    prune_finished_closes(closes);
    if let Some(running) = probe.take() {
        closes.push(super::rendezvous::spawn_bounded_close(
            RENDEZVOUS_CLOSE,
            running.abort_and_close(),
        ));
    }
}

/// Await the outstanding rival probe's verdict, or pend forever when none
/// is running — the [`recv_opt`] shape, so the event loop can give this its
/// own `select!` arm.
///
/// Consumes the probe: one verdict per probe, and clearing the slot is what
/// lets the next tick start a fresh one. A dropped sender (the task was
/// aborted, or panicked) reads as "a rival is there": we could not tell, and
/// claiming blind is the one outcome the probe exists to prevent.
///
/// [`recv_opt`]: crate::daemon::event_loop
/// The prober can still be closing when the answer is there. Its close goes to `closes`, which a
/// departure waits for.
pub(crate) async fn probe_outcome(
    probe: &mut Option<RivalProbe>,
    closes: &mut Vec<oneshot::Receiver<()>>,
) -> AskOutcome {
    let Some(active) = probe.as_mut() else {
        return future::pending().await;
    };
    let (ask, asked_at) = (active.ask, active.asked_at);
    // `&mut Receiver` so a losing `select!` arm drops this future without
    // dropping the receiver — the verdict survives to the next poll.
    let answer = answer_of((&mut active.rx).await);
    let void = active.void;
    prune_finished_closes(closes);
    closes.extend(active.closed.take());
    *probe = None;
    if void {
        // The free slot is all that comes of it.
        return future::pending().await;
    }
    AskOutcome::new(ask, answer, asked_at)
}

/// [`probe_outcome`] for a test that has no loop: it waits for the close of the prober too.
#[cfg(test)]
pub(crate) async fn probe_outcome_closed(probe: &mut Option<RivalProbe>) -> AskOutcome {
    let mut closes = Vec::new();
    let outcome = probe_outcome(probe, &mut closes).await;
    for closed in closes {
        let _ = closed.await;
    }
    outcome
}

/// [`probe_outcome`] for a probe before a claim: whether a holder serves the id.
#[cfg(test)]
pub(crate) async fn probe_verdict(probe: &mut Option<RivalProbe>) -> bool {
    let (_, answer) = probe_outcome_closed(probe).await.into_parts();
    holder_is_there(answer)
}

/// Whether the answer of the ask says that a holder serves the id. A node that holds nothing reads
/// `Rival`, and also `Reached`: a connection that came up is proof that a holder is there, even
/// when it sent no valid frame (a slow beacon), and a claim on the other reading stands up a
/// second holder. Only `Unknown`, where nothing was reached, reads the id as free. `NoWay` is no
/// reading, and not a free one.
pub(crate) fn holder_is_there(answer: WhoAnswer) -> bool {
    matches!(answer, WhoAnswer::Rival(..) | WhoAnswer::Reached(_))
}

/// Read a probe task's outcome. A dropped sender — the task was aborted, or
/// panicked — means we never learned the answer, and "a rival is there" is
/// the safe reading: claiming blind is the duplicate-id collision the probe
/// exists to prevent, while a needless extra tick costs one heal interval.
#[cfg(test)]
pub(crate) fn verdict_of(result: Result<WhoAnswer, oneshot::error::RecvError>) -> bool {
    holder_is_there(answer_of(result))
}

/// The answer of a probe whose task may have ended without one: someone may be there, so `Reached`.
fn answer_of(result: Result<WhoAnswer, oneshot::error::RecvError>) -> WhoAnswer {
    result.unwrap_or(WhoAnswer::Reached(Cause::ProbeTaskEnded))
}

/// Start the probe-before-claim on its own task.
///
/// The prober dials from a **throwaway endpoint**, not the member's `peer`:
/// an ex-holder re-probing after a yield to a rival carries stale
/// per-id connection state for the shared `rendezvous_id` (the link to its
/// own just-dropped beacon — the reused-endpoint-id pathology of
/// iroh-gossip#10), and a dial from it joins that dead state and times out
/// even while the rival's live addresses sit in the address book. A fresh
/// endpoint has no history to get stuck on.
///
/// Which is exactly why it must be handed [`rendezvous_addr`] rather than a
/// bare id. A throwaway endpoint has no address book, and nothing else will
/// fill the gap: endpoints are built on `presets::Minimal`, which wires **no
/// N0 pkarr/DNS** on purpose (see `lookup::build_endpoint`), and mDNS/DHT are
/// `host`-only. So a bare `EndpointAddr::new(id)` is unresolvable in a browser
/// and in any relay-only mesh — the dial times out, the verdict reads "free",
/// and every surviving member claims a duplicate same-id beacon that captures
/// its own bootstrap dial. Probe-before-claim was a no-op exactly where it
/// mattered most; naming the address is what makes it answer its question.
///
/// When there is nothing to name *and* no lookup that could resolve the bare
/// id, the probe cannot answer its question at all, so it does not dial: it
/// pre-resolves the verdict to "held". `gossip::recv::arms_reclaim`'s widened
/// gate leans on the probe never reading "free" blind, and this branch is
/// what makes that structural rather than configurational.
///
/// The endpoint is built here, on the loop, rather than inside the task:
/// it costs milliseconds, and holding it lets a departure close it (see
/// [`RivalProbe::abort_and_close`]). `None` ⇒ the build failed, so we
/// cannot tell and must not claim blind; the next tick retries.
pub(crate) async fn spawn_rival_probe(
    params: &RendezvousParams,
    node: EndpointId,
    ask: Ask,
) -> Option<RivalProbe> {
    if !params.bind_ports.is_empty() {
        return spawn_ladder_probe(params, node, ask).await;
    }
    let target = match rendezvous_addr(params) {
        Some(address) => address,
        // Nothing to name (relay disabled, no ladder). The bare id is a
        // dialable target only while a lookup can resolve it — mDNS/DHT,
        // when the mesh carries them and this build wires them.
        None if bare_id_resolvable(&params.lookups) => EndpointAddr::new(params.id),
        None => {
            tracing::info!(target: "habilis_network::beacon", node = %node.fmt_short(),
                "rival probe has nothing to dial and no lookup to resolve the id; reading the rendezvous as held");
            let (tx, rx) = oneshot::channel();
            // The receiver is held below; this send cannot fail.
            let _ = tx.send(WhoAnswer::Reached(Cause::NothingToDial));
            return Some(RivalProbe {
                rx,
                task: task::spawn(async {}),
                endpoints: Vec::new(),
                cancel: None,
                ask,
                asked_at: Instant::now(),
                void: false,
                closed: None,
            });
        }
    };
    spawn_ask(params, node, Dial::At(target), ask, None, None).await
}

/// Whether the holder of a public rendezvous has a way to ask who serves it: the relay rung that its
/// beacon is homed on, or, with no rung, the record of the id in the DHT. mDNS keeps one entry for
/// each id, so it names no other holder and is no way to ask.
pub(crate) fn holder_can_ask(relay_rung: Option<&RelayUrl>, lookups: &LookupOpts) -> bool {
    relay_rung.is_some() || (cfg!(all(feature = "host", feature = "dht")) && lookups.dht)
}

/// The addresses of a record that the beacon of this member does not have: the addresses of
/// another beacon of the same id. None when every address of the record is its own, or the record is
/// empty.
pub(crate) fn foreign_addresses(
    record: &[TransportAddr],
    own: &BTreeSet<TransportAddr>,
) -> Vec<TransportAddr> {
    let strangers = record.iter().filter(|address| !own.contains(address));
    strangers.cloned().collect()
}

/// Where a probe dials.
pub(crate) enum Dial {
    /// An address that is known: the id with the relay rung of the beacon, or the id alone.
    At(EndpointAddr),
    /// The addresses that the record of the id in the DHT names, less `own`, the addresses of the
    /// beacon of the asker. The record is read through `services`, the lookups of that beacon.
    Record {
        id: EndpointId,
        own: BTreeSet<TransportAddr>,
        services: AddressLookupServices,
    },
}

/// What the record of the id says to a holder: the addresses to dial, or the answer that ends the
/// ask. No record is `Unknown`, and not `Ours`: a holder that no joiner can find must not read as
/// well. A record of its own addresses is `Ours`: nobody else serves the id. The reader of the DHT gives no record
/// for one with no address (`lookup::read_record`), so a record that reaches this function names one.
pub(crate) fn record_verdict(
    record: Option<Vec<TransportAddr>>,
    own: &BTreeSet<TransportAddr>,
) -> Result<Vec<TransportAddr>, WhoAnswer> {
    let Some(record) = record else {
        return Err(WhoAnswer::Unknown(Cause::NoRecord));
    };
    let foreign = foreign_addresses(&record, own);
    if foreign.is_empty() {
        return Err(WhoAnswer::Ours);
    }
    Ok(foreign)
}

/// The newest record of `id` in the DHT, read through the lookups `services`.
fn read_dht_record(
    services: &AddressLookupServices,
    id: EndpointId,
    wait: Duration,
) -> impl Future<Output = Option<Vec<TransportAddr>>> + '_ {
    #[cfg(all(feature = "host", feature = "dht"))]
    {
        lookup::read_record(services, id, wait)
    }
    #[cfg(not(all(feature = "host", feature = "dht")))]
    {
        // `holder_can_ask` is false without the DHT, so no probe names a record.
        let _ = (services, id, wait);
        future::ready(None)
    }
}

/// How a probe builds its throwaway endpoint: the lookups of the mesh, the bind options and the role.
/// It is a value, so that the task of a probe can build the endpoint after it has read a record.
struct ProberSpec {
    lookups: LookupOpts,
    options: TransportOpts,
    role: EndpointRole,
    mesh_relays: RelayChoice,
    lan_service: LanService,
    /// Whether the ask can find a holder with no relay ([`finds_with_no_relay`]).
    finds_with_no_relay: bool,
}

impl ProberSpec {
    fn of(params: &RendezvousParams, purpose: ProbePurpose) -> Self {
        let mut options = params.bind_options;
        // A holder probe on a relay rung must traverse the relay on every probe: keeping IP
        // transports enabled lets `MagicSock` cache our own beacon's local UDP address via
        // `ADD_ADDRESS` during probe 1, blinding subsequent reused probes to a rival on the relay.
        if purpose.is_ask_of_holder() && params.bootstrap_relay.is_some() {
            options.udp = false;
        }
        Self {
            lookups: beacon_lookups(params),
            options,
            role: prober_role(purpose),
            mesh_relays: params.lookups.relay_lookup.clone(),
            lan_service: LanService::Mesh(params.topic_id),
            finds_with_no_relay: finds_with_no_relay(params, purpose),
        }
    }

    /// Whether `prober` has a way to a holder: its relay is connected, or it finds a holder with no relay and has an
    /// address that another host can reach. An endpoint that listens on this host only needs no such address.
    fn has_a_way(&self, prober: &Endpoint) -> bool {
        lookup::relay_is_connected(prober)
            || (self.finds_with_no_relay
                && (lookup::binds_loopback_only(self.options) || is_on_a_network(&prober.addr())))
    }

    async fn bind(&self) -> Result<Endpoint, EndpointError> {
        let handles = TransportHandles {
            options: self.options,
            role: self.role,
            mesh_relays: Some(self.mesh_relays.clone()),
            lan_service: self.lan_service,
            ..TransportHandles::default()
        };
        build_endpoint(&self.lookups, None, None, Vec::new(), handles).await
    }
}

/// Whether the ask of a probe can find a holder with no relay. A probe before a claim finds it through a lookup of the
/// mesh. The ask of a holder goes to the relay rung that it names, or with no rung to the addresses of a record.
pub(crate) fn finds_with_no_relay(params: &RendezvousParams, purpose: ProbePurpose) -> bool {
    if purpose.is_ask_of_holder() {
        params.bootstrap_relay.is_none()
    } else {
        bare_id_resolvable(&params.lookups)
    }
}

/// Whether another host can reach one of the IP addresses of `address`.
pub(crate) fn is_on_a_network(address: &EndpointAddr) -> bool {
    let mut sockets = address.ip_addrs();
    sockets.any(|socket| !socket.ip().is_loopback())
}

/// The budget of the ask of a probe: the read of a record in the DHT has [`DHT_HOLDER_PROBE`], and
/// the ask of an address has [`HEAL_PROBE`]. Clamped to the heal cadence, which tests shorten below
/// the probe cap.
pub(crate) fn probe_budget(dial: &Dial) -> Duration {
    let cap = match dial {
        Dial::At(_) => HEAL_PROBE,
        Dial::Record { .. } => DHT_HOLDER_PROBE,
    };
    cap.min(heal_interval())
}

/// The question of a probe: who serves the id at `dial`? The read of a record and the ask share
/// one budget. `prober` holds the endpoint that the ask dials from. A probe that dials an address
/// has it already. A probe that reads a record binds it only when the record names an address that
/// is not the own: a record of the own addresses is `Ours`, and nothing is dialed.
async fn ask_dial(
    spec: &ProberSpec,
    prober: &mut Option<Endpoint>,
    dial: Dial,
    node: EndpointId,
    budget: Duration,
) -> WhoAnswer {
    let started = Instant::now();
    let target = match dial {
        Dial::At(target) => target,
        Dial::Record { id, own, services } => {
            // A sixth of the budget stays for the bind of the prober and the ask that follow a record.
            let read_wait = budget.saturating_sub(budget / 6);
            let record = read_dht_record(&services, id, read_wait).await;
            match record_verdict(record, &own) {
                Ok(foreign) => EndpointAddr::from_parts(id, foreign),
                Err(answer) => return answer,
            }
        }
    };
    if prober.is_none() {
        match spec.bind().await {
            Ok(bound) => *prober = Some(bound),
            Err(error) => {
                tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), %error, "rival probe endpoint build failed; next tick retries");
                return WhoAnswer::Unknown(Cause::ProberNotBound);
            }
        }
    }
    let Some(endpoint) = prober.as_ref() else {
        return WhoAnswer::Unknown(Cause::ProberNotBound);
    };
    let left = budget.saturating_sub(started.elapsed());
    let answer = ask_who(endpoint, target, node, left).await;
    // Only silence asks for a way. The word of a far side can be back before this side knows that its relay is connected.
    if answer.is_silence() && !spec.has_a_way(endpoint) {
        return WhoAnswer::NoWay;
    }
    answer
}

/// Start the probe of a holder: it asks who serves the id on the rung that its own beacon is homed
/// on, and no other. With no rung it reads the record of the id in the DHT, through `services`, the
/// lookups of its beacon, and asks the address of the record that is not in `own`, the addresses of
/// that beacon. `None` for a private ladder, and when there is nothing to ask (see
/// [`holder_can_ask`]).
#[cfg(test)]
pub(crate) async fn spawn_holder_probe(
    params: &RendezvousParams,
    node: EndpointId,
    ask: Ask,
    own: BTreeSet<TransportAddr>,
    services: AddressLookupServices,
) -> Option<RivalProbe> {
    spawn_holder_probe_with(params, node, ask, own, services, None).await
}

/// Start the probe of a holder with an optional [`ProberSlot`] owned by [`HolderProber`]. When
/// `Some(ProberSlot::Reused(endpoint))`, no new endpoint is bound and the probe task leaves the
/// endpoint open; when `Some(ProberSlot::Bind(tx))`, the task binds off-loop and sends a healthy
/// (`WhoAnswer::Ours`) endpoint back on `tx`.
pub(crate) async fn spawn_holder_probe_with(
    params: &RendezvousParams,
    node: EndpointId,
    ask: Ask,
    own: BTreeSet<TransportAddr>,
    services: AddressLookupServices,
    slot: Option<ProberSlot>,
) -> Option<RivalProbe> {
    if !params.bind_ports.is_empty()
        || !holder_can_ask(params.bootstrap_relay.as_ref(), &params.lookups)
    {
        return None;
    }
    let dial = match params.bootstrap_relay.clone() {
        Some(rung) => Dial::At(EndpointAddr::new(params.id).with_relay_url(rung)),
        None => Dial::Record {
            id: params.id,
            own,
            services,
        },
    };
    let (reused, prober_tx) = match slot {
        Some(ProberSlot::Reused(endpoint)) => (Some(endpoint), None),
        Some(ProberSlot::Bind(tx)) => (None, Some(tx)),
        None => (None, None),
    };
    spawn_ask(params, node, dial, ask, reused, prober_tx).await
}

/// Start a probe that dials `target`.
#[cfg(all(test, feature = "iroh-test-utils"))]
pub(crate) async fn spawn_probe_at(
    params: &RendezvousParams,
    node: EndpointId,
    ask: Ask,
    target: EndpointAddr,
) -> Option<RivalProbe> {
    spawn_ask(params, node, Dial::At(target), ask, None, None).await
}

/// Start the ask of a holder on `rung`, a later rung of the relay ladder than its own. The prober is
/// homed on `rung`, as a holder that is there is.
pub(crate) async fn spawn_later_rung_probe(
    params: &RendezvousParams,
    node: EndpointId,
    ask: Ask,
    rung: RelayUrl,
) -> Option<RivalProbe> {
    let target = EndpointAddr::new(params.id).with_relay_url(rung.clone());
    let there = RendezvousParams {
        bootstrap_relay: Some(rung),
        ..params.clone()
    };
    spawn_ask(&there, node, Dial::At(target), ask, None, None).await
}

/// The role of the prober of a probe. A probe of a holder dials an address that it names, so its prober
/// resolves nothing and wires no lookup: a DHT client for each ask is a bootstrap of the public DHT
/// every 15 s. A probe before a claim has no address to dial, so its prober keeps the lookups of the
/// mesh and resolves the id. The reach of the socket comes from the lookups of the mesh in both.
pub(crate) fn prober_role(purpose: ProbePurpose) -> EndpointRole {
    if purpose.is_ask_of_holder() {
        EndpointRole::Dialer
    } else {
        EndpointRole::Peer
    }
}

/// The throwaway endpoint that a probe asks from.
#[cfg(test)]
pub(crate) async fn build_prober(
    params: &RendezvousParams,
    purpose: ProbePurpose,
) -> Result<Endpoint, EndpointError> {
    ProberSpec::of(params, purpose).bind().await
}

/// The ask of a probe on its own task, from a throwaway or reused endpoint.
async fn spawn_ask(
    params: &RendezvousParams,
    node: EndpointId,
    dial: Dial,
    ask: Ask,
    reused: Option<Endpoint>,
    prober_tx: Option<oneshot::Sender<(Option<RelayUrl>, Endpoint)>>,
) -> Option<RivalProbe> {
    use tracing::Instrument as _;
    let purpose = ask.purpose;
    let spec = ProberSpec::of(params, purpose);
    let rung = params.bootstrap_relay.clone();
    let is_reused = reused.is_some();
    // When reusing a holder prober, no endpoint is bound here. For a fresh `OfHolder` probe, bind
    // lazily inside the spawned task so the event loop never stalls on endpoint bind, and so does an
    // `OfLaterRung` probe. For a
    // `BeforeClaim` probe with `Dial::At`, keep binding here so `endpoints` holds it for drop/close.
    let ready = if let Some(endpoint) = reused {
        Some(endpoint)
    } else if purpose.is_ask_of_holder() {
        None
    } else {
        match dial {
            Dial::At(_) => match spec.bind().await {
                Ok(prober) => Some(prober),
                Err(error) => {
                    tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), %error, "rival probe endpoint build failed; next tick retries");
                    return None;
                }
            },
            Dial::Record { .. } => None,
        }
    };
    if ready.is_some() && !is_reused {
        tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), "rival probe endpoint built");
    }
    let budget = probe_budget(&dial);
    let (tx, rx) = oneshot::channel();
    let endpoints: Vec<Endpoint> = if is_reused {
        Vec::new()
    } else {
        ready.iter().cloned().collect()
    };
    let (cancel, cancelled) = oneshot::channel();
    let (closing, closed): (oneshot::Sender<()>, oneshot::Receiver<()>) = oneshot::channel();
    // The span names the member that probes, so the `connect-probe finished` line of `lookup`,
    // which knows only the throwaway prober, carries it too.
    let probe_span = tracing::info_span!(
        target: "habilis_network::beacon",
        "rival_probe",
        node = %node.fmt_short()
    );
    let task = task::spawn(
        async move {
            let mut prober = ready;
            let (answer, was_cancelled) = tokio::select! {
                answer = ask_dial(&spec, &mut prober, dial, node, budget) => (answer, false),
                // A departure: no one will read the verdict, but a newly bound endpoint
                // must still close below.
                _ = cancelled => (WhoAnswer::Reached(Cause::Cancelled), true),
            };
            // An endpoint that nobody takes over closes below.
            let unowned = if is_reused {
                // Owned by `HolderProber` on the event loop; leave open.
                None
            } else if !was_cancelled
                && purpose == ProbePurpose::OfHolder
                && answer == WhoAnswer::Ours
                && let Some(prober_tx) = prober_tx
                && let Some(bound) = prober.take()
            {
                let returned = prober_tx.send((rung, bound)).err();
                returned.map(|(_, endpoint)| endpoint)
            } else {
                prober.take()
            };
            // The answer goes out before the close, which takes some seconds when the dial reached
            // nobody. A member that waits for it claims on an old reading, beside a member that
            // claimed meanwhile.
            // A closed receiver means the loop moved on (departure, or the
            // beacon arrived another way); the verdict is simply stale.
            let _ = tx.send(answer);
            if let Some(bound) = unowned {
                close_and_tell(bound.close(), closing).await;
            }
        }
        .instrument(probe_span),
    );
    Some(RivalProbe {
        rx,
        task,
        endpoints,
        cancel: Some(cancel),
        ask,
        asked_at: Instant::now(),
        void: false,
        closed: Some(closed),
    })
}

/// Runs `close` to its end, and drops `closing` when it ends or after [`RENDEZVOUS_CLOSE`],
/// whichever comes first. The end of the run waits for that drop, so a slow close cannot hold a
/// departure. The close itself goes on: one that is cut short leaves its endpoint half closed.
pub(super) async fn close_and_tell(close: impl Future<Output = ()>, closing: oneshot::Sender<()>) {
    let mut close = pin!(close);
    let is_closed = time::timeout(RENDEZVOUS_CLOSE, &mut close).await.is_ok();
    drop(closing);
    if !is_closed {
        close.await;
    }
}

/// The probe of a private ladder: one throwaway prober for each busy rung, and a rung that answers
/// as the rendezvous id is a rival. A prober that dials the whole ladder takes the first answer for
/// the answer of the id: another mesh whose ladder shares a rung answers with its own identity, the
/// dial ends on it, and the verdict says "free" while the beacon of this mesh is live on another
/// rung. A rung that nobody holds has no listener to ask, so a ladder with no busy rung is free at
/// once.
async fn spawn_ladder_probe(
    params: &RendezvousParams,
    node: EndpointId,
    ask: Ask,
) -> Option<RivalProbe> {
    use tracing::Instrument as _;
    let rungs: Vec<u16> = params
        .bind_ports
        .iter()
        .copied()
        .filter(|&port| rung_is_busy(port))
        .collect();
    let (tx, rx) = oneshot::channel();
    if rungs.is_empty() {
        let _ = tx.send(WhoAnswer::Unknown(Cause::NoBusyRung));
        return Some(RivalProbe {
            rx,
            task: task::spawn(async {}),
            endpoints: Vec::new(),
            cancel: None,
            ask,
            asked_at: Instant::now(),
            void: false,
            closed: None,
        });
    }
    let lookups = beacon_lookups(params);
    let mut probers = Vec::with_capacity(rungs.len());
    for _ in &rungs {
        match build_endpoint(
            &lookups,
            None,
            None,
            Vec::new(),
            TransportHandles {
                lan_service: LanService::Mesh(params.topic_id),
                ..TransportHandles::default()
            },
        )
        .await
        {
            Ok(prober) => probers.push(prober),
            Err(error) => {
                tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), %error, "rival probe endpoint build failed; next tick retries");
                for built in probers {
                    built.close().await;
                }
                return None;
            }
        }
    }
    tracing::debug!(target: "habilis_network::beacon", node = %node.fmt_short(), rungs = rungs.len(), "rival probe endpoints built");
    let budget = HEAL_PROBE.min(heal_interval());
    let endpoints = probers.clone();
    let id = params.id;
    let (cancel, cancelled) = oneshot::channel();
    let (stop, stopped) = watch::channel(false);
    let probe_span = tracing::info_span!(
        target: "habilis_network::beacon",
        "rival_probe",
        node = %node.fmt_short()
    );
    let task = task::spawn(
        async move {
            let mut rung_reads = Vec::new();
            let paired = probers.into_iter().zip(rungs);
            for (prober, port) in paired {
                rung_reads.push(read_rung(prober, id, port, budget, stopped.clone()));
            }
            let reads = future_util::join_all(rung_reads);
            tokio::pin!(reads);
            let found_rival = tokio::select! {
                answers = &mut reads => answers.contains(&ProbeAnswer::Ours),
                // A departure: no one will read the verdict, but every prober must still close.
                _ = cancelled => {
                    let _ = stop.send(true);
                    reads.await;
                    true
                }
            };
            let answer = if found_rival {
                WhoAnswer::Reached(Cause::RungAnsweredAsId)
            } else {
                WhoAnswer::Unknown(Cause::NoRungAnswered)
            };
            let _ = tx.send(answer);
        }
        .instrument(probe_span),
    );
    Some(RivalProbe {
        rx,
        task,
        endpoints,
        cancel: Some(cancel),
        ask,
        asked_at: Instant::now(),
        void: false,
        closed: None,
    })
}

/// What one rung of a private ladder answers to a prober of its own, and the close of the prober.
/// A stop ends the dial and goes straight to the close.
async fn read_rung(
    prober: Endpoint,
    id: EndpointId,
    port: u16,
    budget: Duration,
    mut stopped: watch::Receiver<bool>,
) -> ProbeAnswer {
    let address = EndpointAddr::new(id).with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
    let answer = tokio::select! {
        answer = probe_answer(&prober, address, budget) => answer,
        _ = stopped.wait_for(|stop| *stop) => ProbeAnswer::NoAnswer,
    };
    prober.close().await;
    answer
}

/// Whether this build can resolve a bare endpoint id under `lookups` — the
/// only condition a probe may dial one. mDNS and DHT are compile-time
/// features and `host`-only, so a browser or a feature-trimmed build
/// resolves nothing regardless of what the mesh id asks for.
fn bare_id_resolvable(lookups: &LookupOpts) -> bool {
    (cfg!(all(feature = "host", feature = "mdns")) && lookups.mdns)
        || (cfg!(all(feature = "host", feature = "dht")) && lookups.dht)
}
