//! The accept side of the unicast plane: the `ProtocolHandler` the Router runs
//! for `UNICAST_ALPN`. It reads one serialized `Message` per bidirectional
//! stream and forwards the raw bytes to the event loop over a bounded channel —
//! doing **no** validation itself, so the shared `gossip::ingest` path stays the
//! single authority on signature, mesh-gate, and dedup.
//!
//! A frame takes two steps, so that a frame that the sender gave up on is never taken. The sender
//! writes the length and the frame and does not finish. The receiver takes a place in its inbox and
//! writes [`HELD`]. The sender then commits by finishing its side, and only then does the receiver
//! hand the frame to its loop and end its side, which is the acknowledgement. A stream that is
//! reset, or a connection that ends, before the commit gives no frame. The phase is the phase of
//! the sender: an error before its commit is "not delivered", and after it "not confirmed".

use std::collections::VecDeque;
use std::fmt::{self, Debug, Formatter};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use iroh::protocol::{AcceptError, ProtocolHandler};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinSet;

use crate::protocol::MeshId;
use crate::protocol::meshes::{FrameMacKey, MeshProof};
use crate::transport::ceiling::EXTRA_IDLE;
use crate::util::consts::{MAX_HELD_FRAMES, MAX_MESSAGE_SIZE, UNPROVEN_CONNECTION_CAP};
use crate::util::tuning::DIRECT_IDLE_BACKSTOP;

use super::acknowledgement::Acknowledgement;
use super::admission::SignalAdmission;
use super::payload_path::{self, PROBE_DEADLINE, PathGate};
use super::webrtc::close_code::{
    IDLE, UNICAST_RELAY_REFUSED, UNPROVEN_EVICTED, UNPROVEN_TIMED_OUT,
};
use super::{LOG_TARGET, PayloadPath};

use n0_future::time as n0future_time;
/// Per-frame read cap: one wire message plus gossip's envelope headroom (the
/// same slack the size assertion reserves). Bounds allocation against a peer
/// that opens a stream and never stops writing.
const MAX_UNICAST_FRAME: usize = MAX_MESSAGE_SIZE + 256;

/// How long a bounded wait for an inbox place may take before the frame is refused (security
/// assessment E7): a frame that fills the inbox transiently (another connection's held frames,
/// soon committed or idle-timed-out) still gets a place once one frees, rather than being refused
/// at the first instant the inbox is full.
const RESERVE_WAIT: Duration = Duration::from_secs(2);

/// How long a newly accepted, unproven connection may send no proof that passes
/// [`UnicastAcceptor::set_connection_check`] before the acceptor closes it (security assessment
/// E7). An endpoint with no mesh credential can never pass the check, so it is closed well before
/// the idle timeout rather than occupying the small unproven pool indefinitely.
const UNPROVEN_GRACE: Duration = Duration::from_secs(5);

/// The code that resets the acknowledgement side of a stream whose frame the receiver did not
/// hold: the inbox is full, or the frame is too long. It is sent only before [`HELD`].
pub(crate) const NOT_TAKEN: u8 = 1;

/// The code with which a sender resets the stream of a frame that it did not commit.
pub(crate) const UNCOMMITTED: u8 = 2;

/// The code with which a receiver resets its side of a stream that it let go without a verdict: its
/// task was cancelled, or it ended early.
pub(crate) const DROPPED: u8 = 3;

/// The byte with which the receiver says that it holds the frame, and a place in its inbox for it.
/// After it, the sender can commit.
pub(crate) const HELD: u8 = 1;

/// One frame that a peer sent on a unidirectional stream, and the endpoint of the connection that
/// carried it. The connection is authenticated, so `from` is the peer that opened the stream.
#[derive(Debug, Clone)]
pub(crate) struct UnicastFrame {
    pub(crate) from: iroh::EndpointId,
    pub(crate) bytes: Bytes,
}

/// The acceptor's check of a unicast connection's own proof at connect (review round 2, R2),
/// injected by the caller that holds the mesh credential. Takes the dialer's endpoint id (the
/// connection's own, QUIC-authenticated `remote_id()`) and the bytes it sent on its proof stream,
/// and says whether they prove the dialer holds the credential — not who the dialer is, the
/// acceptor itself never learns the roster. Shared: every connection the acceptor runs clones it.
pub(crate) type ConnectionProofCheck = Arc<dyn Fn(iroh::EndpointId, &[u8]) -> bool + Send + Sync>;

/// Builds the check [`UnicastAcceptor::set_connection_check`] takes: whether `bytes` is exactly
/// the 32-byte [`MeshProof::connection_proof`] `dialer` owes `acceptor` (this acceptor's own
/// endpoint id) under `mesh`'s credential (and `secret`, the mesh's password-derived key, on a
/// password mesh). Self-contained: this closure needs only `mesh`, `secret` and `acceptor`, which
/// every member already holds, never the roster.
pub(crate) fn connection_proof_check(
    mesh: MeshId,
    secret: Option<FrameMacKey>,
    acceptor: iroh::EndpointId,
) -> ConnectionProofCheck {
    let acceptor = *acceptor.as_bytes();
    // Shared: see [`ConnectionProofCheck`].
    Arc::new(move |dialer: iroh::EndpointId, bytes: &[u8]| {
        let Ok(candidate) = <[u8; 32]>::try_from(bytes) else {
            return false;
        };
        MeshProof::verify_connection_proof(
            &mesh,
            secret.as_ref(),
            dialer.as_bytes(),
            &acceptor,
            &candidate,
        )
    })
}

/// One connection the acceptor has not yet marked proven, in the order it was accepted.
#[derive(Debug)]
struct UnprovenEntry {
    id: u64,
    connection: Connection,
}

/// The acceptor's own small pool of unicast connections that have sent no connection proof yet
/// (security assessment E7, review round 2 R2): an endpoint with no mesh credential can open
/// connections forever but can never pass [`ConnectionProofCheck`], so this bounds how many of
/// them the acceptor keeps at once, apart from [`SignalAdmission`]'s own ceiling of direct connections.
/// [`ProtocolHandler::accept`] runs with `&self`, once per connection and concurrently, so the pool
/// is shared and `Clone`.
#[derive(Debug, Clone)]
struct UnprovenPool {
    // Shared across every clone of the pool, so one connection's `accept` task sees another's register/promote.
    entries: Arc<Mutex<VecDeque<UnprovenEntry>>>,
    // Shared with `entries`, so every clone hands out the next id from the same counter.
    next_id: Arc<AtomicU64>,
    cap: usize,
}

impl UnprovenPool {
    fn new(cap: usize) -> Self {
        Self {
            entries: Arc::new(Mutex::new(VecDeque::new())), // shared: see the field's comment above
            next_id: Arc::new(AtomicU64::new(0)),           // shared: see the field's comment above
            cap,
        }
    }

    /// Registers `connection`, unproven. At the cap, closes the connection accepted least recently
    /// among the still-unproven ones first, to make room: `connection` is never refused a place in
    /// the pool for this alone, whatever a member's own connection does.
    fn register(&self, connection: Connection) -> UnprovenHandle {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut entries = self.entries.lock().expect("unproven pool mutex");
        if entries.len() >= self.cap
            && let Some(victim) = entries.pop_front()
        {
            victim
                .connection
                .close(UNPROVEN_EVICTED.into(), b"unproven pool full");
        }
        entries.push_back(UnprovenEntry { id, connection });
        drop(entries);
        UnprovenHandle {
            pool: self.clone(),
            id,
            active: true,
        }
    }

    /// `id` is no longer in the pool: it proved itself, or its connection already ended.
    fn remove(&self, id: u64) {
        self.entries
            .lock()
            .expect("unproven pool mutex")
            .retain(|entry| entry.id != id);
    }
}

/// The pool's entry for one connection, held by its [`ProtocolHandler::accept`] task. Leaves the
/// pool once ([`Self::promote`]) the connection proves itself, and on drop otherwise: the
/// connection ended, or the task was cancelled, while still unproven. Either way the pool never
/// counts a connection that is gone.
struct UnprovenHandle {
    pool: UnprovenPool,
    id: u64,
    active: bool,
}

impl UnprovenHandle {
    /// The connection proved itself: it leaves the pool and is never evicted from it again.
    fn promote(&mut self) {
        if self.active {
            self.pool.remove(self.id);
            self.active = false;
        }
    }
}

impl Drop for UnprovenHandle {
    fn drop(&mut self) {
        if self.active {
            self.pool.remove(self.id);
        }
    }
}

#[derive(Clone)]
pub(crate) struct UnicastAcceptor {
    tx: mpsc::Sender<UnicastFrame>,
    relay_transport: PayloadPath,
    /// How long an accepted connection may carry no new stream before it is
    /// closed. The time counts from the end of the path check, not from the accept. The dialing
    /// pool has the same timeout, so this is the backstop for a dialer that is gone.
    idle: Duration,
    /// The table whose ceiling the accepted connections count against: a stream that is being
    /// read marks its connection busy.
    admission: SignalAdmission,
    /// Every connection accepted now that has shown no valid frame yet (security assessment E7).
    unproven: UnprovenPool,
    /// [`ConnectionProofCheck`], once [`Self::set_connection_check`] gives it. Unset, no
    /// connection is ever promoted out of [`Self::unproven`]: it stays there until its grace runs
    /// out. Shared, so a clone of the acceptor sees the same check once any clone sets it.
    connection_check: Arc<OnceLock<ConnectionProofCheck>>,
    /// Woken once, by [`Self::set_connection_check`], the instant [`Self::connection_check`] is
    /// set (review round 4, G4): every accept loop blocked in its own `select!` with the check
    /// still unset re-reads it fresh on the very next iteration instead of waiting out its
    /// `sleep(budget)` branch, which could otherwise run past the unproven grace with a valid
    /// proof already sitting unread on the wire. Shared, like [`Self::connection_check`] itself.
    connection_check_set: Arc<Notify>,
    /// Whether this acceptor's own owner always sets [`Self::connection_check`] soon after
    /// construction, even though it is not set yet at the first connection accepted (review
    /// round 3, F5: [`crate::daemon::setup`] builds the acceptor and starts the router before it
    /// knows the mesh id or key, and sets the check right after). `true` for [`Self::new`]'s real
    /// daemon path; `false` for a test (`Self::for_test`, `Self::with_idle_for_test`) that
    /// may genuinely never set one, and means exactly that for its whole run.
    expects_connection_check: bool,
    /// The grace an unproven connection gets before [`accept`](ProtocolHandler::accept) closes
    /// it. Always [`UNPROVEN_GRACE`], except for a test that overrides it with
    /// [`Self::with_unproven_grace_for_test`] (review round 7, L1): no production path ever
    /// calls that, so this stays the real 5 s value for every caller but those tests.
    unproven_grace: Duration,
}

impl Debug for UnicastAcceptor {
    // `connection_check` holds a `dyn Fn`, which has no `Debug`; every other field is shown.
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("UnicastAcceptor");
        debug.field("tx", &self.tx);
        debug.field("relay_transport", &self.relay_transport);
        debug.field("idle", &self.idle);
        debug.field("admission", &self.admission);
        debug.field("unproven", &self.unproven);
        debug.field("connection_check", &self.connection_check.get().is_some());
        debug.field("connection_check_set", &"Notify");
        debug.field("expects_connection_check", &self.expects_connection_check);
        debug.field("unproven_grace", &self.unproven_grace);
        debug.finish()
    }
}

impl UnicastAcceptor {
    /// An acceptor of a peer. The table of the node is part of it: the streams are reported to
    /// it, and the gate reads the other connections of the remote from it.
    pub(crate) fn new(
        tx: mpsc::Sender<UnicastFrame>,
        relay_transport: PayloadPath,
        admission: SignalAdmission,
    ) -> Self {
        Self::with_idle(tx, relay_transport, DIRECT_IDLE_BACKSTOP, admission, true)
    }

    /// [`Self::new`] with a table of its own, for a test that never sets a connection check at
    /// all: unlike the real daemon ([`Self::new`]), that stays true for its whole run.
    #[cfg(test)]
    pub(crate) fn for_test(tx: mpsc::Sender<UnicastFrame>, relay_transport: PayloadPath) -> Self {
        Self::with_idle_for_test(tx, relay_transport, DIRECT_IDLE_BACKSTOP)
    }

    /// [`Self::with_idle`] with a table of its own, for a test that never sets a connection
    /// check at all (see [`Self::for_test`]).
    #[cfg(test)]
    pub(crate) fn with_idle_for_test(
        tx: mpsc::Sender<UnicastFrame>,
        relay_transport: PayloadPath,
        idle: Duration,
    ) -> Self {
        Self::with_idle(tx, relay_transport, idle, SignalAdmission::new(8), false)
    }

    /// How long `peer` may send nothing before its connection closes. A peer whose connection took
    /// no unit (an extra) goes after [`EXTRA_IDLE`], sooner than the timeout of a direct one.
    fn idle_for(&self, peer: iroh::EndpointId) -> Duration {
        if self.admission.is_extra(peer) {
            self.idle.min(EXTRA_IDLE)
        } else {
            self.idle
        }
    }

    /// [`Self::new`] with the idle timeout spelled out, for tests that must not wait the real
    /// one. `expects_connection_check` is [`Self::expects_connection_check`]'s own value: for
    /// the real daemon's own direct test of this constructor, pass what [`Self::new`] would.
    pub(crate) fn with_idle(
        tx: mpsc::Sender<UnicastFrame>,
        relay_transport: PayloadPath,
        idle: Duration,
        admission: SignalAdmission,
        expects_connection_check: bool,
    ) -> Self {
        Self {
            tx,
            relay_transport,
            idle,
            admission,
            unproven: UnprovenPool::new(UNPROVEN_CONNECTION_CAP),
            connection_check: Arc::new(OnceLock::new()), // shared: see the field's comment above
            connection_check_set: Arc::new(Notify::new()), // shared: see the field's comment above
            expects_connection_check,
            unproven_grace: UNPROVEN_GRACE,
        }
    }

    /// Overrides [`Self::unproven_grace`] for a test whose own setup would otherwise race the
    /// real 5 s [`UNPROVEN_GRACE`] under machine load (review round 7, L1). No production
    /// behaviour change: this exists only under `#[cfg(test)]`, and every caller that does not
    /// use it keeps the real grace.
    #[cfg(test)]
    pub(crate) fn with_unproven_grace_for_test(mut self, grace: Duration) -> Self {
        self.unproven_grace = grace;
        self
    }

    /// Sets the check [`accept`](ProtocolHandler::accept) uses to tell whether a connection's own
    /// proof at connect (review round 2, R2) proves it holds the mesh credential: once it does,
    /// the connection leaves [`Self::unproven`] and is never evicted from it again. Settable
    /// once; a second call is a bug in the caller, and is ignored.
    pub(crate) fn set_connection_check(&self, check: ConnectionProofCheck) {
        if self.connection_check.set(check).is_ok() {
            // Review round 4, G4: wakes every accept loop blocked in its own `select!` right
            // now, so each re-reads the check fresh on its next iteration instead of waiting
            // out a `sleep(budget)` that could otherwise run past the unproven grace with a
            // valid proof already sitting unread on the wire. `notify_waiters` (not
            // `notify_one`): every connection's own loop, not just one, needs to wake.
            self.connection_check_set.notify_waiters();
        }
    }
}

/// The receiver's half of one frame, up to the commit. It reads the length and the frame, asks
/// `reserve` for a place for it, says [`HELD`], and waits for the commit. It gives the frame and the
/// place after the commit, and nothing on any fault: a reset of the sender, a lost connection, or
/// bytes after the frame. A frame that is too long, or a full inbox, is reset with [`NOT_TAKEN`]
/// before `HELD`.
async fn receive<Place, Fut>(
    acknowledgement: &mut Acknowledgement,
    recv: &mut RecvStream,
    reserve: impl FnOnce() -> Fut,
) -> Option<(Vec<u8>, Place)>
where
    Fut: Future<Output = Option<Place>>,
{
    let mut prefix = [0u8; 4];
    recv.read_exact(&mut prefix).await.ok()?;
    let length = usize::try_from(u32::from_be_bytes(prefix)).unwrap_or(usize::MAX);
    if length > MAX_UNICAST_FRAME {
        tracing::debug!(target: LOG_TARGET, length, "unicast frame too long; refused");
        acknowledgement.refuse();
        return None;
    }
    let mut frame = vec![0u8; length];
    recv.read_exact(&mut frame).await.ok()?;
    let Some(place) = reserve().await else {
        tracing::debug!(target: LOG_TARGET, "unicast inbox full or closed; frame refused");
        acknowledgement.refuse();
        return None;
    };
    acknowledgement.hold().await.ok()?;
    // The commit is the end of the stream with no byte after the frame.
    if let Err(error) = recv.read_to_end(0).await {
        tracing::debug!(target: LOG_TARGET, %error, "unicast frame not committed; dropped");
        return None;
    }
    Some((frame, place))
}

/// [`receive`] for a test peer that always has room: the frame after the commit, with the end of
/// the stream sent.
#[cfg(test)]
pub(crate) async fn receive_for_test(
    acknowledgement: SendStream,
    mut recv: RecvStream,
) -> Option<Vec<u8>> {
    let mut acknowledgement = Acknowledgement::new(acknowledgement);
    let (frame, ()) = receive(&mut acknowledgement, &mut recv, || async { Some(()) }).await?;
    acknowledgement.deliver();
    Some(frame)
}

impl UnicastAcceptor {
    /// One accepted stream: take a place, hold the frame, wait for the commit, and hand the frame
    /// to the loop. The end of the stream is the acknowledgement, and only a frame that the loop
    /// took gets it. A frame never promotes its connection (review round 2, R2): only
    /// [`ConnectionProofCheck`] does, over [`Connection::accept_uni`], so this returns nothing.
    async fn take_frame(
        tx: mpsc::Sender<UnicastFrame>,
        from: iroh::EndpointId,
        acknowledgement: SendStream,
        mut recv: RecvStream,
    ) {
        let mut acknowledgement = Acknowledgement::new(acknowledgement);
        // The place is reserved before `HELD`, so a full inbox is known before the commit and the
        // hand-over after it cannot fail. The wait is bounded (security assessment E7): a frame
        // that finds the inbox transiently full still gets a place once one frees, within
        // `RESERVE_WAIT`, rather than being refused at the first instant it is full.
        let reserve = move || async move {
            match n0future_time::timeout(RESERVE_WAIT, tx.reserve_owned()).await {
                Ok(Ok(permit)) => Some(permit),
                _ => None,
            }
        };
        let Some((frame, place)) = receive(&mut acknowledgement, &mut recv, reserve).await else {
            return;
        };
        // At the shutdown of the node the loop can be gone, and the place then gives the frame to
        // nobody: the sender hears "delivered" for a frame that no loop takes. It is a race at the
        // end of the node, and the frame was not durable before it either.
        place.send(UnicastFrame {
            from,
            bytes: Bytes::from(frame),
        });
        tracing::debug!(target: LOG_TARGET, "unicast frame accepted");
        acknowledgement.deliver();
    }

    /// One accepted unidirectional stream, read as a connection's own proof at connect (review
    /// round 2, R2): exactly 32 bytes, checked with `check` against this connection's own
    /// (QUIC-authenticated) `remote_id()`. Extra bytes after it, or a stream that never carries
    /// 32 bytes, read as "no proof" rather than an error: the connection stays unproven and keeps
    /// its grace, the same as a dialer that opens no proof stream at all.
    async fn take_connection_proof(
        connection: &Connection,
        mut recv: RecvStream,
        check: &ConnectionProofCheck,
    ) -> bool {
        let mut candidate = [0u8; 32];
        recv.read_exact(&mut candidate).await.is_ok() && check(connection.remote_id(), &candidate)
    }
}

impl ProtocolHandler for UnicastAcceptor {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        // The sender checks its own selected path, but an old build or a
        // hostile peer may not: hold until this side has proof too.
        if !payload_path::refuse_unless_direct_in(
            &connection,
            self.relay_transport,
            PROBE_DEADLINE,
            UNICAST_RELAY_REFUSED,
            &PathGate::Table(self.admission.clone()),
        )
        .await
        {
            payload_path::log_accept_refused("unicast", self.admission.local(), &connection);
            return Ok(());
        }
        // Security assessment E7: every new connection is unproven, in the small pool of
        // `Self::unproven`, until its own proof at connect passes `Self::connection_check`
        // (review round 2, R2).
        //
        // Review round 3, F5: `connection_check` used to be read once, here, before the loop.
        // `daemon::setup` builds this acceptor and starts the router before it knows the mesh id
        // or key, and sets the check only after (the same gap `Self::expects_connection_check`'s
        // own doc names): a connection accepted in that gap captured `None` for its whole life,
        // even once the real check was set moments later, so it kept the full share with no
        // grace forever and never promoted - the opposite of this comment's old claim. The check
        // is now read fresh each pass below, so a connection already in this loop picks up the
        // real one as soon as it is set; `Self::expects_connection_check` (true for the real
        // daemon's own [`Self::new`], false for a test that may genuinely never set one) is what
        // tells this gap apart from that genuine "never" case, below.
        let mut unproven = Some(self.unproven.register(connection.clone()));
        let unproven_deadline = n0future_time::Instant::now() + self.unproven_grace;
        // Each accepted bidirectional stream carries exactly one frame, and its two steps go back
        // and forth on the same stream. The loop works on [`MAX_HELD_FRAMES`] streams at once
        // once promoted, but on just 1 while still unproven with a real chance to prove itself
        // (security assessment R1): an unproven connection's cost is its own small share of the
        // reserve, not a full member's share. A frame never promotes its own connection (review
        // round 2, R2): only a proof read off a unidirectional stream, raced alongside the frame
        // streams below, does. It ends when the peer closes the connection (`accept_bi` errors),
        // or when nothing arrives for the idle timeout: a held frame is no traffic, so a peer
        // that opens streams and never commits is ended by the same rule. Two frames of one
        // sender reach the loop in the order of their commits; a sender that waits for the end
        // of a frame before the next keeps its order.
        let mut streams: JoinSet<()> = JoinSet::new();
        let mut proofs: JoinSet<bool> = JoinSet::new();
        loop {
            while streams.try_join_next().is_some() {}
            while let Some(result) = proofs.try_join_next() {
                if matches!(result, Ok(true))
                    && let Some(mut handle) = unproven.take()
                {
                    handle.promote();
                }
            }
            // Review round 5, J3: enabled before `connection_check` is read, not after — a
            // `set_connection_check` landing in between would otherwise call `notify_waiters`
            // on a waiter not yet registered, and be lost until an unrelated wake (tokio's
            // `Notify` only wakes a waiter already polled or, as here, already `enable`d).
            let notified = self.connection_check_set.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let connection_check = self.connection_check.get().cloned();
            let idle = self.idle_for(connection.remote_id());
            // The grace and the 1-frame cap below bound every connection that has, or will soon
            // have, a real chance to prove itself: this acceptor's own check, set or not yet
            // (`Self::expects_connection_check`), or already set. Only a test's acceptor that
            // never sets one at all (`expects_connection_check: false`) and genuinely never does
            // is exempt, kept at the plain idle timeout and the full share, as before.
            let has_or_awaits_a_check = connection_check.is_some() || self.expects_connection_check;
            let budget = if unproven.is_some() && has_or_awaits_a_check {
                let remaining =
                    unproven_deadline.saturating_duration_since(n0future_time::Instant::now());
                if remaining.is_zero() {
                    tracing::debug!(target: LOG_TARGET, "closing an unproven unicast connection past its grace");
                    connection.close(UNPROVEN_TIMED_OUT.into(), b"unproven");
                    break;
                }
                remaining.min(idle)
            } else {
                idle
            };
            let held_cap = if unproven.is_some() && has_or_awaits_a_check {
                1
            } else {
                MAX_HELD_FRAMES
            };
            let still_unproven = unproven.is_some() && connection_check.is_some();
            tokio::select! {
                // Review round 4, G4: re-registered fresh every iteration, so a check set while
                // this exact `select!` is blocked (the only case that matters: between
                // iterations, the top of the loop above already re-reads it) wakes it onto a
                // fresh iteration, which re-reads `connection_check` and can finally poll
                // `accept_uni` for a proof already sitting on the wire.
                () = &mut notified, if connection_check.is_none() => {}
                _result = streams.join_next(), if streams.len() >= held_cap => {}
                accepted = connection.accept_bi(), if streams.len() < held_cap => {
                    match accepted {
                        Ok((acknowledgement, recv)) => {
                            let remote = connection.remote_id();
                            let busy = self.admission.busy(remote);
                            let tx = self.tx.clone();
                            streams.spawn(async move {
                                let _busy = busy;
                                Self::take_frame(tx, remote, acknowledgement, recv).await;
                            });
                        }
                        Err(_closed) => break,
                    }
                }
                proof_stream = connection.accept_uni(), if still_unproven => {
                    if let Ok(recv) = proof_stream {
                        // Guarded by `still_unproven` above, which requires `connection_check`.
                        let check = connection_check.clone().expect("connection_check is set");
                        let proof_connection = connection.clone();
                        proofs.spawn(async move {
                            Self::take_connection_proof(&proof_connection, recv, &check).await
                        });
                    }
                }
                // Review round 3, F2: with no branch for it, a valid proof's own result only
                // ever got read at the top of the next loop iteration (the drain above), and
                // nothing here woke the loop for that on its own: a connection that sent a
                // valid proof and no frame sat unpromoted until some *other* event (a frame, or
                // the idle sleep) woke the loop regardless. This promotes the instant the
                // spawned check itself resolves, the same promotion the drain above runs.
                result = proofs.join_next(), if !proofs.is_empty() => {
                    if matches!(result, Some(Ok(true)))
                        && let Some(mut handle) = unproven.take()
                    {
                        handle.promote();
                    }
                }
                () = n0future_time::sleep(budget) => {
                    // Review round 4, G3: `budget` above is `remaining.min(idle)` while still
                    // unproven, and `remaining` (bounded by `UNPROVEN_GRACE`, 5 s) is almost
                    // always the smaller of the two, so this branch is what actually closes an
                    // unproven connection that never proves itself — the explicit
                    // `remaining.is_zero()` check above fires only if some other event happens
                    // to land the loop on exactly that boundary. Label it the same way that
                    // check does, not as a generic idle close.
                    if unproven.is_some() && has_or_awaits_a_check {
                        tracing::debug!(target: LOG_TARGET, "closing an unproven unicast connection past its grace");
                        connection.close(UNPROVEN_TIMED_OUT.into(), b"unproven");
                    } else {
                        tracing::debug!(target: LOG_TARGET, "closing an idle accepted unicast connection");
                        connection.close(IDLE.into(), b"idle");
                    }
                    break;
                }
            }
        }
        // A frame or a connection proof that committed before the connection ended still reaches
        // the loop or the promotion, respectively; neither matters once `accept` is returning, so
        // both are only drained here, not awaited for an outcome.
        while streams.join_next().await.is_some() {}
        while proofs.join_next().await.is_some() {}
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::time::Duration;

    use iroh::endpoint::{Connection, ConnectionError, RecvStream, SendStream};
    use iroh::protocol::{AcceptError, ProtocolHandler, Router};

    use super::super::UNICAST_ALPN;
    use super::super::admission::SignalAdmission;
    use super::super::pool::SEND_ANSWER_TIMEOUT;
    use super::{
        ConnectionProofCheck, DIRECT_IDLE_BACKSTOP, EXTRA_IDLE, HELD, IDLE, MAX_HELD_FRAMES,
        PayloadPath, UNCOMMITTED, UNPROVEN_TIMED_OUT, UnicastAcceptor, UnicastFrame,
        connection_proof_check, mpsc,
    };
    use crate::daemon::app::NodeDriver;
    use crate::daemon::handler_ctx::HandlerCtx;
    use crate::daemon::node::{Node, SignalHandling};
    use crate::daemon::setup::{SetupKind, SetupParams, setup_mesh};
    use crate::daemon::state::EventLoopState;
    use crate::gossip::app::{AppClass, InboundApp, NodeApp};
    use crate::gossip::event::{NodeEvent, NodeSink};
    use crate::protocol::meshes::MeshProof;
    use crate::protocol::messages::Authored;
    use crate::protocol::{
        AppFrameParams, AppTag, Identity, Mesh, MeshConfig, MeshId, MeshName, Message, MessageBody,
        MessageKind, Nickname, Password, PresenceSubtype, Seed, SymmetricKey,
    };
    use crate::transport::{SendVerdict, UnicastPool, connection_proof_sender};
    use crate::util::{consts, tuning};
    use crate::{lookup, testing};
    use futures_util::future::join_all;
    use iroh::endpoint::presets;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;
    use tokio::sync::{Notify, oneshot};
    use tokio::{task, time, time as tokio_time};

    /// A reply of 16 shards is the largest burst of frames to one peer.
    const BURST: usize = 16;

    /// Review round 7, L1: the grace the 2 e7 delivery tests below give their own unproven
    /// outsiders, far past the real `UNPROVEN_GRACE`, so a slow setup under machine load loses
    /// margin instead of racing the real 5 s value. The real grace keeps its own dedicated test,
    /// [`g3_the_grace_close_uses_the_unproven_timed_out_code_not_idle`].
    const TEST_UNPROVEN_GRACE: Duration = Duration::from_secs(30);
    /// A server accepting unicast with the given idle timeout, and a client
    /// connected to it.
    async fn connected(
        idle: Duration,
    ) -> (
        Connection,
        Router,
        iroh::Endpoint,
        mpsc::Receiver<UnicastFrame>,
    ) {
        let (tx, frames) = mpsc::channel(8);
        let handler = UnicastAcceptor::with_idle_for_test(tx, PayloadPath::RelayAllowed, idle);
        let (connection, router, client) = connected_to(handler).await;
        (connection, router, client, frames)
    }

    /// A server that runs `handler` for the unicast ALPN, and a client connected to it.
    async fn connected_to<Handler: ProtocolHandler>(
        handler: Handler,
    ) -> (Connection, Router, iroh::Endpoint) {
        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(UNICAST_ALPN, handler)
            .spawn();
        let client = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
        let connection = client
            .connect(server.id(), UNICAST_ALPN)
            .await
            .expect("connect");
        (connection, router, client)
    }

    /// A handler that starts the acceptor only when `start` is notified: a loaded machine starts the
    /// accept task late, after the client has connected.
    #[derive(Debug, Clone)]
    struct LateStart {
        inner: UnicastAcceptor,
        // The test holds the other handle and releases the start; the router holds this one.
        start: Arc<Notify>,
    }

    impl ProtocolHandler for LateStart {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            self.start.notified().await;
            self.inner.accept(connection).await
        }
    }

    async fn advance_secs(seconds: u64) {
        for _ in 0..seconds {
            tokio_time::advance(Duration::from_secs(1)).await;
            task::yield_now().await;
        }
    }

    /// Advance the paused clock in steps of 1 s until the close reaches us. The bound of 5 s is
    /// real time, and the steps are paused time. The accept task arms its idle timer only after
    /// its path check, which a loaded machine delays past a fixed advance, so a fixed advance
    /// can end before the timer exists.
    async fn closed_after_advancing(connection: &Connection) -> bool {
        let started = Instant::now();
        while connection.close_reason().is_none() {
            if started.elapsed() > Duration::from_secs(5) {
                return false;
            }
            advance_secs(1).await;
        }
        true
    }

    /// Wait in real time for the close to reach us. The server closes inside the
    /// paused clock, but the close frame travels over real I/O, so a check right
    /// after `advance_secs` races it.
    async fn closed_soon(connection: &Connection) -> bool {
        let started = Instant::now();
        while connection.close_reason().is_none() {
            if started.elapsed() > Duration::from_secs(5) {
                return false;
            }
            task::yield_now().await;
        }
        true
    }

    /// Send one frame on the wire of this module, by hand: the length and the frame, then `HELD`,
    /// the commit, and the end. It says whether the end came.
    async fn send_by_hand(connection: &Connection, bytes: &[u8]) -> bool {
        let (mut stream, mut held) = connection.open_bi().await.expect("open a stream");
        let length = u32::try_from(bytes.len()).expect("a short frame");
        stream
            .write_all(&length.to_be_bytes())
            .await
            .expect("write the length");
        stream.write_all(bytes).await.expect("write the frame");
        let mut byte = [0u8; 1];
        if held.read_exact(&mut byte).await.is_err() {
            return false;
        }
        stream.finish().expect("commit");
        held.read_to_end(0).await.is_ok()
    }

    /// A frame by hand, up to `HELD`: the length and the frame, and the byte of the receiver. The
    /// stream is not committed. `None` if the receiver did not say `HELD`.
    ///
    /// Review round 6, K3: the wait for `HELD` has its own 10 s timeout. With no bound, a
    /// mutation that drops the acceptor's `HELD` reply (for example, removing its own read of
    /// the reserved place) hangs this call, and every test built on it, for the full default
    /// test harness timeout (900 s) instead of panicking with a cause.
    async fn hold_by_hand(
        connection: &Connection,
        bytes: &[u8],
    ) -> Option<(SendStream, RecvStream)> {
        let (mut stream, mut held) = connection.open_bi().await.expect("open a stream");
        let length = u32::try_from(bytes.len()).expect("a short frame");
        stream.write_all(&length.to_be_bytes()).await.ok()?;
        stream.write_all(bytes).await.ok()?;
        let mut byte = [0u8; 1];
        time::timeout(Duration::from_secs(10), held.read_exact(&mut byte))
            .await
            .unwrap_or_else(|_| panic!("the receiver never answered HELD within 10 s"))
            .ok()?;
        (byte[0] == HELD).then_some((stream, held))
    }

    /// Proves `connection` by hand (review round 2, R2): opens a unidirectional stream, writes
    /// 32 arbitrary bytes, and finishes it — correct under `always_proves`, which ignores the
    /// bytes; a real dialer sends its own [`MeshProof::connection_proof`] instead (see
    /// `r2_a_member_with_the_correct_connection_proof_is_promoted_with_no_frame_sent`). Gives
    /// the acceptor's loop a moment to read the stream and promote before returning: there is no
    /// acknowledgement on this stream (by design: no extra round trip), so a caller has no other
    /// signal that the promotion has landed.
    async fn prove_connection_by_hand(connection: &Connection) {
        let mut proof = connection
            .open_uni()
            .await
            .expect("open a uni stream for the connection proof");
        proof.write_all(&[0u8; 32]).await.expect("write the proof");
        proof.finish().expect("finish the proof stream");
        time::sleep(Duration::from_millis(100)).await;
    }

    /// Closed by the server with its idle reason: not by us, not by QUIC.
    fn closed_by_the_acceptor(connection: &Connection) -> bool {
        matches!(
            connection.close_reason(),
            Some(ConnectionError::ApplicationClosed(ref close))
                if close.reason.as_ref() == b"idle"
                    && close.error_code.into_inner() == u64::from(IDLE)
        )
    }

    #[test]
    fn an_accepted_connection_that_gets_no_stream_is_closed_after_the_idle_timeout() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (connection, router, client, _frames) = connected(Duration::from_secs(8)).await;
            tokio_time::pause();

            advance_secs(6).await;
            assert!(
                connection.close_reason().is_none(),
                "inside the idle timeout"
            );

            assert!(closed_after_advancing(&connection).await, "never closed");
            assert!(
                closed_by_the_acceptor(&connection),
                "{:?}",
                connection.close_reason()
            );

            tokio_time::resume();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A peer whose connection took no unit (an extra) idles out after the extra idle, a minute,
    /// though the timeout of the acceptor is ten times longer. Any other peer keeps the timeout.
    #[test]
    fn an_extra_idles_out_after_the_extra_idle_and_another_peer_keeps_the_timeout() {
        let _guard = ::habilis_network_test_tracing::init();
        let admission = SignalAdmission::new(1);
        admission.note_success(testing::endpoint_id(7));
        let _busy = admission.busy(testing::endpoint_id(7));
        let extra = testing::endpoint_id(8);
        admission.note_success(extra);
        assert!(admission.is_extra(extra), "no unit was free or evictable");
        let (tx, _frames) = mpsc::channel(8);
        let timeout = Duration::from_mins(10);
        let acceptor =
            UnicastAcceptor::with_idle(tx, PayloadPath::RelayAllowed, timeout, admission, false);
        assert_eq!(
            acceptor.idle_for(extra),
            EXTRA_IDLE,
            "an extra goes after the extra idle"
        );
        assert_eq!(
            acceptor.idle_for(testing::endpoint_id(7)),
            timeout,
            "a unit keeps the timeout"
        );
    }

    #[test]
    fn an_accept_task_that_starts_late_still_closes_an_idle_connection() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, _frames) = mpsc::channel(8);
            // Shared by the test, which releases the start, and the handler, which the router owns.
            let start = Arc::new(Notify::new());
            let handler = LateStart {
                inner: UnicastAcceptor::with_idle_for_test(
                    tx,
                    PayloadPath::RelayAllowed,
                    Duration::from_secs(8),
                ),
                start: Arc::clone(&start),
            };
            let (connection, router, client) = connected_to(handler).await;
            tokio_time::pause();

            advance_secs(12).await;
            start.notify_one();
            assert!(closed_after_advancing(&connection).await, "never closed");

            tokio_time::resume();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    #[test]
    fn a_stream_restarts_the_accept_side_idle_timeout() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (connection, router, client, mut frames) = connected(Duration::from_secs(8)).await;
            tokio_time::pause();

            advance_secs(5).await;
            let _sending = {
                let connection = connection.clone();
                task::spawn(async move { send_by_hand(&connection, b"frame").await })
            };
            // Real I/O carries the frame to the acceptor: yield until it lands.
            while frames.try_recv().is_err() {
                task::yield_now().await;
            }

            advance_secs(5).await;
            assert!(
                connection.close_reason().is_none(),
                "five seconds after a stream is inside the timeout"
            );

            advance_secs(7).await;
            assert!(closed_soon(&connection).await, "never closed");
            assert!(
                closed_by_the_acceptor(&connection),
                "{:?}",
                connection.close_reason()
            );

            time::resume();
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// The idle close of an accepted connection is the one backstop of the direct connections.
    #[test]
    fn an_acceptor_closes_an_idle_connection_after_the_one_backstop() {
        let _guard = ::habilis_network_test_tracing::init();
        let (tx, _frames) = mpsc::channel(1);
        assert_eq!(
            UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed).idle,
            DIRECT_IDLE_BACKSTOP,
            "an idle acceptor connection is closed after the one backstop"
        );
    }

    /// A handler that runs the acceptor for every connection but the first. It holds the first
    /// one without reading a stream until the test says that the peer evicted it, and then closes it.
    #[derive(Debug, Clone)]
    struct EvictFirst {
        inner: UnicastAcceptor,
        // Shared by every clone of the handler, one for each connection.
        first: Arc<AtomicBool>,
        // Shared by the test, which waits for the eviction, and the handler.
        evict: Arc<Notify>,
    }

    impl ProtocolHandler for EvictFirst {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            if self.first.swap(false, Ordering::SeqCst) {
                self.evict.notified().await;
                connection.close(0u32.into(), b"evicted");
                return Ok(());
            }
            self.inner.accept(connection).await
        }
    }

    /// The frames that the loop got, after the sends ended.
    async fn frames_taken(frames: &mut mpsc::Receiver<UnicastFrame>) -> usize {
        time::sleep(Duration::from_secs(1)).await;
        let mut taken = 0;
        while frames.try_recv().is_ok() {
            taken += 1;
        }
        taken
    }

    /// Send one frame to a peer that evicts the first connection before it reads the stream, and
    /// say how the send ended and how many frames the loop of the peer got. A warm send finds the
    /// connection in the pool; a cold send dials it through a registration, as `deliver` does.
    async fn send_to_a_peer_that_evicts(warm: bool) -> (anyhow::Result<()>, usize) {
        let (tx, mut frames) = mpsc::channel(8);
        // Shared by the test, which waits for the eviction, and the handler.
        let evict = Arc::new(Notify::new());
        let handler = EvictFirst {
            inner: UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
            // Shared by every clone of the handler, one for each connection.
            first: Arc::new(AtomicBool::new(true)),
            evict: Arc::clone(&evict),
        };
        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(UNICAST_ALPN, handler)
            .spawn();
        let client = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
        let pool = UnicastPool::new(client.clone(), true);
        if warm {
            pool.warm_or_dial(server.id())
                .await
                .expect("a warm connection");
        }

        let sending = {
            let pool = pool.clone();
            let id = server.id();
            task::spawn(async move {
                let frame = bytes::Bytes::from_static(b"frame");
                if warm {
                    pool.dial_or_warm_send(id, frame).await
                } else {
                    pool.send_registered(pool.register_dial(id), id, frame)
                        .await
                }
            })
        };
        // The frame is written and finished by now, and the peer has read nothing.
        time::sleep(Duration::from_millis(300)).await;
        evict.notify_one();
        // The second send takes its own registration while the first one is still held: it must not
        // wait for the dial of the first.
        let verdict = time::timeout(Duration::from_secs(10), sending)
            .await
            .expect("the send ends: it does not wait on its own dial")
            .expect("the send task");

        let taken = frames_taken(&mut frames).await;
        router.shutdown().await.expect("shutdown");
        client.close().await;
        (verdict, taken)
    }

    /// **A send that answers ok was taken by the loop of the peer.** A frame is written on a warm
    /// connection, and the peer closes the connection (an eviction at its ceiling) before it reads
    /// the stream. The send must not answer ok with no frame at the peer: the connection is lost, the
    /// send goes again on a new connection, and the loop gets the frame exactly 1 time.
    #[test]
    fn a_send_that_answers_ok_was_taken_by_the_loop_of_the_peer_also_when_the_peer_evicts_the_connection()
     {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (verdict, taken) = send_to_a_peer_that_evicts(true).await;
            assert!(
                verdict.is_ok(),
                "the peer is there, so the send on a new connection ends ok: {verdict:?}"
            );
            assert_eq!(
                taken, 1,
                "the send answered ok and the loop of the peer got {taken} frames"
            );
        });
    }

    /// **The same on the cold path**, which every directed send takes at the ceiling: no warm
    /// connection, the send dials through a registration, and the peer evicts the connection that
    /// the dial made. The send goes again through a second registration and the loop gets the frame
    /// exactly 1 time.
    #[test]
    fn a_cold_send_that_answers_ok_was_taken_by_the_loop_of_the_peer_also_when_the_peer_evicts_the_connection()
     {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (verdict, taken) = send_to_a_peer_that_evicts(false).await;
            assert!(
                verdict.is_ok(),
                "the peer is there, so the send on a new connection ends ok: {verdict:?}"
            );
            assert_eq!(
                taken, 1,
                "the send answered ok and the loop of the peer got {taken} frames"
            );
        });
    }

    /// **A receiver that is cancelled after it said `HELD` never acknowledges.** A stream that is
    /// dropped finishes by itself, and the finish of the side of the receiver is the
    /// acknowledgement: a task that was cancelled, or that returned early, then told the sender that
    /// the frame was delivered. The side of the receiver is reset unless the frame went to the loop.
    #[test]
    fn a_receiver_that_is_cancelled_after_held_never_acknowledges_the_frame() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            /// Takes a frame as the acceptor does, and cancels it while it waits for the commit.
            #[derive(Debug, Clone)]
            struct CancelWhileHeld(mpsc::Sender<UnicastFrame>);
            impl ProtocolHandler for CancelWhileHeld {
                async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
                    let (acknowledgement, recv) = connection
                        .accept_bi()
                        .await
                        .map_err(AcceptError::from_err)?;
                    let taking = UnicastAcceptor::take_frame(
                        self.0.clone(),
                        connection.remote_id(),
                        acknowledgement,
                        recv,
                    );
                    let _ = time::timeout(Duration::from_millis(300), taking).await;
                    connection.closed().await;
                    Ok(())
                }
            }
            let (tx, mut frames) = mpsc::channel(8);
            let (connection, router, client) = connected_to(CancelWhileHeld(tx)).await;
            let (mut stream, mut held) = connection.open_bi().await.expect("open a stream");
            stream.write_all(&5u32.to_be_bytes()).await.expect("length");
            stream.write_all(b"frame").await.expect("frame");
            let mut byte = [0u8; 1];
            held.read_exact(&mut byte)
                .await
                .expect("the receiver holds the frame");

            // The sender does not commit. The receiver is cancelled after 300 ms.
            let end = time::timeout(Duration::from_secs(5), held.read_to_end(0))
                .await
                .expect("the cancelled receiver ends its side");

            assert!(
                end.is_err(),
                "the receiver was cancelled and its side finished: the sender reads a success"
            );
            assert_eq!(
                frames_taken(&mut frames).await,
                0,
                "no frame reached the loop"
            );
            drop(stream);
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A frame whose send ended with an error never reaches the loop of the peer.** The peer is
    /// there but reads nothing for longer than the send timeout, as a stopped process does: it
    /// never says `HELD`, so the sender never commits, and the send ends "not delivered". The peer
    /// then starts to read: the frame is in its buffers, and it must not take it.
    #[test]
    fn a_frame_whose_send_timed_out_never_reaches_the_loop_of_a_peer_that_reads_late() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, peer, router, client, start, mut frames) = late_peer().await;

            let (verdict, _waited) = send_on_the_paused_clock(&pool, peer).await;
            start.notify_one();
            let taken = frames_taken(&mut frames).await;

            assert!(
                matches!(SendVerdict::of(verdict), SendVerdict::NotDelivered(_)),
                "the peer never held the frame: the sender did not commit, so the verdict is certain"
            );
            assert_eq!(
                taken, 0,
                "the send answered an error, and the peer took the frame later"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// A late peer: a server that starts its acceptor only when `start` is notified, a pool
    /// connected to it, and the frames that it takes.
    async fn late_peer() -> (
        UnicastPool,
        iroh::EndpointId,
        Router,
        iroh::Endpoint,
        // Shared by the test, which starts the peer late, and the handler that waits for it.
        Arc<Notify>,
        mpsc::Receiver<UnicastFrame>,
    ) {
        let (tx, frames) = mpsc::channel(8);
        // Shared by the test, which starts the peer late, and the handler.
        let start = Arc::new(Notify::new());
        let handler = LateStart {
            inner: UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
            start: Arc::clone(&start),
        };
        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(UNICAST_ALPN, handler)
            .spawn();
        let client = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
        let pool = UnicastPool::new(client.clone(), true);
        pool.warm_or_dial(server.id())
            .await
            .expect("a warm connection");
        (pool, server.id(), router, client, start, frames)
    }

    /// Send one frame on a paused clock, and how long the send took on that clock. The open of the
    /// stream and the write of the frame need no network, so the clock jumps only to a timer of the
    /// send when the send waits for its peer. The peer here starts never.
    async fn send_on_the_paused_clock(
        pool: &UnicastPool,
        peer: iroh::EndpointId,
    ) -> (anyhow::Result<()>, Duration) {
        tokio_time::pause();
        let started = tokio_time::Instant::now();
        let verdict = pool
            .dial_or_warm_send(peer, bytes::Bytes::from_static(b"frame"))
            .await;
        (verdict, started.elapsed())
    }

    /// **A send that starts in a failover hole is delivered when the peer holds the frame.** The
    /// path of the hop is dead, and the transport under it needs about 5 s to move to another path,
    /// and up to its path idle timeout (15 s) when nothing tells it that the path is dead. The send
    /// starts at once and the peer holds the frame 4 s later, 1 s past the old wait of 3 s. The wait of
    /// a send for the peer is not shorter than the transport needs, so the frame is delivered once.
    /// The clock is the real one: a paused clock jumps to the next timer while a packet is still on
    /// its way, and on a loaded host it would reach the end of the wait before the peer answers.
    #[test]
    fn a_frame_that_the_peer_holds_after_a_failover_hole_is_delivered_once() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, peer, router, client, start, mut frames) = late_peer().await;

            let send = pool.dial_or_warm_send(peer, bytes::Bytes::from_static(b"frame"));
            let hole = async {
                time::sleep(Duration::from_secs(4)).await;
                start.notify_one();
            };
            let (verdict, ()) = tokio::join!(send, hole);
            let taken = frames_taken(&mut frames).await;

            assert!(
                matches!(SendVerdict::of(verdict), SendVerdict::Delivered),
                "the peer held the frame 4 s after the send started, inside the wait of a send"
            );
            assert_eq!(taken, 1, "the frame arrives once");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A send to a peer that never holds the frame answers "not delivered" after the wait of a
    /// send, and not before, and not never.** It is the cost of a wait that is as long as the
    /// failover of the path: a peer that is gone answers after the whole wait. The time is the paused
    /// clock.
    #[test]
    fn a_send_to_a_peer_that_never_holds_the_frame_ends_after_the_wait_of_a_send() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (pool, peer, router, client, _start, _frames) = late_peer().await;

            let (verdict, waited) = send_on_the_paused_clock(&pool, peer).await;

            assert!(
                matches!(SendVerdict::of(verdict), SendVerdict::NotDelivered(_)),
                "the peer never held the frame, so the verdict is certain"
            );
            assert!(
                waited >= SEND_ANSWER_TIMEOUT,
                "the send ended after {waited:?}, before the wait of a send"
            );
            assert!(
                waited < SEND_ANSWER_TIMEOUT * 2,
                "the send ended after {waited:?}, long after the wait of a send"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A frame that the sender resets after `HELD` never reaches the loop, and its place is free
    /// again.** The sender gave up between `HELD` and the commit. The receiver keeps no frame, and
    /// the inbox, which has one place, takes the next frame.
    #[test]
    fn a_frame_that_the_sender_resets_after_held_never_reaches_the_loop_and_frees_its_place() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(1);
            let (connection, router, client) =
                connected_to(UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed)).await;

            let (mut stream, _held) = hold_by_hand(&connection, b"gave up")
                .await
                .expect("the receiver holds the frame");
            stream.reset(UNCOMMITTED.into()).expect("reset");
            assert_eq!(frames_taken(&mut frames).await, 0, "no commit, no frame");

            assert!(
                send_by_hand(&connection, b"next").await,
                "the place of the frame that was given up is free again"
            );
            assert_eq!(frames_taken(&mut frames).await, 1, "the next frame arrives");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **The receiver holds as many frames as the bound before any of them commits.** With a loop that
    /// handles one stream at a time, the second sender waits for the commit of the first, and a
    /// burst of frames costs one round trip for each. The 17th stream waits until one ends.
    #[test]
    fn the_receiver_holds_as_many_frames_as_the_bound_and_no_more_before_any_commit() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(64);
            let (connection, router, client) =
                connected_to(UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed)).await;

            assert_eq!(
                MAX_HELD_FRAMES, BURST,
                "the bound holds one burst of shards"
            );
            let mut held = Vec::new();
            for index in 0..BURST {
                let frame = format!("frame {index}");
                let both = time::timeout(
                    Duration::from_secs(5),
                    hold_by_hand(&connection, frame.as_bytes()),
                )
                .await
                .expect("the receiver holds this frame before any commit");
                held.push(both.expect("HELD"));
            }
            let beyond = time::timeout(
                Duration::from_millis(500),
                hold_by_hand(&connection, b"one too many"),
            )
            .await;
            assert!(
                beyond.is_err(),
                "the receiver took a stream beyond the bound before any frame ended"
            );

            for (mut stream, mut end) in held {
                stream.finish().expect("commit");
                end.read_to_end(0).await.expect("the end of the frame");
            }
            assert_eq!(
                frames_taken(&mut frames).await,
                BURST,
                "every committed frame reached the loop"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A peer that holds a frame and never commits is ended by the idle rule.** The held frame is
    /// no traffic, so the idle timeout that exists ends the connection, and no frame is taken.
    #[test]
    fn a_peer_that_holds_a_frame_and_never_commits_is_ended_by_the_idle_rule() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (connection, router, client, mut frames) = connected(Duration::from_secs(2)).await;

            let held = hold_by_hand(&connection, b"never committed").await;
            assert!(held.is_some(), "the receiver holds the frame");
            let reason = time::timeout(Duration::from_secs(8), connection.closed())
                .await
                .expect("the idle rule ends the connection");

            assert!(
                matches!(&reason, ConnectionError::ApplicationClosed(close)
                    if close.error_code.into_inner() == u64::from(IDLE)),
                "closed by the idle rule: {reason:?}"
            );
            assert_eq!(frames_taken(&mut frames).await, 0, "no commit, no frame");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// Takes the first frame into the loop, then closes the connection with no end.
    #[derive(Debug, Clone)]
    struct CloseBeforeTheEnd {
        inner: UnicastAcceptor,
        // Shared by every clone of the handler, one for each connection.
        first: Arc<AtomicBool>,
    }
    impl ProtocolHandler for CloseBeforeTheEnd {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            if !self.first.swap(false, Ordering::SeqCst) {
                return self.inner.accept(connection).await;
            }
            take_and_close(&self.inner, &connection).await
        }
    }
    /// Takes the first frame into the loop, closes the connection with no end, and closes
    /// every later connection at once: the second send cannot even hold a frame.
    #[derive(Debug, Clone)]
    struct CloseBeforeTheEndThenRefuse {
        inner: UnicastAcceptor,
        // Shared by every clone of the handler, one for each connection.
        first: Arc<AtomicBool>,
    }
    impl ProtocolHandler for CloseBeforeTheEndThenRefuse {
        async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
            if !self.first.swap(false, Ordering::SeqCst) {
                connection.close(0u32.into(), b"no more frames");
                return Ok(());
            }
            take_and_close(&self.inner, &connection).await
        }
    }
    async fn take_and_close(
        inner: &UnicastAcceptor,
        connection: &Connection,
    ) -> Result<(), AcceptError> {
        let (acknowledgement, mut recv) = connection
            .accept_bi()
            .await
            .map_err(AcceptError::from_err)?;
        let mut acknowledgement = super::Acknowledgement::new(acknowledgement);
        let tx = inner.tx.clone();
        let taken = super::receive(&mut acknowledgement, &mut recv, || async {
            tx.try_reserve_owned().ok()
        })
        .await;
        if let Some((frame, place)) = taken {
            place.send(UnicastFrame {
                from: connection.remote_id(),
                bytes: bytes::Bytes::from(frame),
            });
        }
        connection.close(0u32.into(), b"gone before the end");
        Ok(())
    }

    /// A server that runs `handler`, a client with a pool dialed to it, and the server that the pool
    /// knows. The pool reads the relay as a payload path, so no path wait runs.
    async fn pool_served_by<Handler: ProtocolHandler>(
        handler: Handler,
    ) -> (UnicastPool, iroh::Endpoint, Router, iroh::Endpoint) {
        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(UNICAST_ALPN, handler)
            .spawn();
        let client = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
        let pool = UnicastPool::new(client.clone(), true);
        (pool, server, router, client)
    }

    /// **A frame that the peer took before the connection ended is not confirmed, and one more send
    /// delivers it.** The peer commits to its loop and closes the connection before it ends its
    /// side. The sender had committed and did not hear the end: "not confirmed". The send that
    /// follows a lost connection carries the same bytes, and the loop of the peer drops a copy by
    /// the dedup key (`mark_seen`, see `a_directed_frame_that_arrives_twice_by_unicast_reaches_the_app_once`).
    #[test]
    fn a_frame_that_the_peer_took_before_the_connection_ended_is_not_confirmed_and_one_more_send_delivers_it()
     {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(8);
            let handler = CloseBeforeTheEnd {
                inner: UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                // Shared by every clone of the handler, one for each connection.
                first: Arc::new(AtomicBool::new(true)),
            };
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();
            let client = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
            let pool = UnicastPool::new(client.clone(), true);
            pool.warm_or_dial(server.id())
                .await
                .expect("a warm connection");

            let first = pool
                .send_without_redial(server.id(), bytes::Bytes::from_static(b"frame"))
                .await;
            assert!(
                matches!(SendVerdict::of(first), SendVerdict::Unconfirmed(_)),
                "the sender committed and did not hear the end"
            );

            let second = pool
                .dial_or_warm_send(server.id(), bytes::Bytes::from_static(b"frame"))
                .await;
            assert!(
                second.is_ok(),
                "one more send delivers the frame: {second:?}"
            );
            assert_eq!(
                frames_taken(&mut frames).await,
                2,
                "the loop got the frame from the first send and from the second: it drops one copy by the dedup key"
            );
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A send that failed after its commit is "not confirmed" whatever the second send says.** The
    /// peer takes the frame and closes the connection. The send goes once more, and the second send
    /// cannot even hold a frame: its own fault is certain, but the first frame can be in the loop of
    /// the peer. The result of the whole send must not claim "not delivered".
    #[test]
    fn a_send_whose_first_frame_was_committed_is_not_confirmed_when_the_second_send_fails() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(8);
            let handler = CloseBeforeTheEndThenRefuse {
                inner: UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed),
                // Shared by every clone of the handler, one for each connection.
                first: Arc::new(AtomicBool::new(true)),
            };
            let (pool, server, router, client) = pool_served_by(handler).await;
            pool.warm_or_dial(server.id())
                .await
                .expect("a warm connection");

            let verdict = pool
                .dial_or_warm_send(server.id(), bytes::Bytes::from_static(b"frame"))
                .await;

            assert!(
                matches!(SendVerdict::of(verdict), SendVerdict::Unconfirmed(_)),
                "the first frame was committed and the peer can have it: the verdict cannot be certain"
            );
            assert_eq!(frames_taken(&mut frames).await, 1, "the peer did take it");
            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// **A frame that the loop did not take is not acknowledged.** The inbox of the peer is full,
    /// so the acceptor drops the frame. The send ends with an error, and never with ok.
    #[test]
    fn a_send_to_a_peer_whose_inbox_is_full_ends_with_an_error() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(1);
            tx.try_send(UnicastFrame {
                from: testing::endpoint_id(1),
                bytes: bytes::Bytes::from_static(b"fills the inbox"),
            })
            .expect("fill the inbox");
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();
            let client = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&client), server.addr());
            let pool = UnicastPool::new(client.clone(), true);
            pool.warm_or_dial(server.id())
                .await
                .expect("a warm connection");

            let verdict = pool
                .dial_or_warm_send(server.id(), bytes::Bytes::from_static(b"frame"))
                .await;

            let taken = frames_taken(&mut frames).await;
            assert_eq!(taken, 1, "only the frame that filled the inbox is in it");
            assert!(
                matches!(SendVerdict::of(verdict), SendVerdict::NotDelivered(_)),
                "the send answered ok, or not confirmed, for a frame that the peer never held"
            );
            // The inbox has room again: the frame that was refused does not come after all.
            while frames.try_recv().is_ok() {}
            assert_eq!(
                frames_taken(&mut frames).await,
                0,
                "a refused frame arrived later"
            );
            assert!(
                pool.connection(server.id()).is_some(),
                "a peer that said no is there: its connection stays and no second send follows"
            );

            router.shutdown().await.expect("shutdown");
            client.close().await;
        });
    }

    /// Security assessment E7: the inbox is one channel shared by every inbound connection, with
    /// no per-sender share. A first, unrelated, real connection holds frames of its own
    /// uncommitted (never a synthetic value with no connection behind it: past the E7 fix, the
    /// inbox is sized from the sum of the per-connection hold caps, so no single real connection
    /// can ever fill it alone). A second connection's frame must still be delivered. `proven`
    /// chooses which real connection holds: `false` for one the acceptor never marks proven
    /// (one held frame, its own small share of the reserve); `true` for a proven member, at its
    /// own full hold of [`MAX_HELD_FRAMES`] uncommitted frames.
    async fn a_second_connections_frame_is_still_delivered_when_the_first_fills_the_inbox(
        proven: bool,
    ) {
        let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
        let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
        if proven {
            // Shared: a trivial check that always proves a connection, so the first connection
            // below can promote with no real mesh credential (review round 2, R2).
            let always_proves: ConnectionProofCheck = Arc::new(|_dialer, _bytes| true);
            handler.set_connection_check(always_proves);
        }
        let bind = || async {
            iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint")
        };
        let server = bind().await;
        let router = Router::builder(server.clone())
            .accept(UNICAST_ALPN, handler)
            .spawn();

        let first = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&first), server.addr());
        let first_connection = first
            .connect(server.id(), UNICAST_ALPN)
            .await
            .expect("the first connection connects");
        let hold_count = if proven {
            prove_connection_by_hand(&first_connection).await;
            MAX_HELD_FRAMES
        } else {
            1
        };
        let mut held = Vec::new();
        for frame_index in 0..hold_count {
            let body = format!("the first connection's held frame {frame_index}");
            let both = hold_by_hand(&first_connection, body.as_bytes())
                .await
                .expect("the receiver holds this frame before any commit");
            held.push(both);
        }
        println!(
            "E7 the first connection (proven: {proven}) holds {hold_count} uncommitted frame(s)"
        );

        let bob = bind().await;
        lookup::add_peer_addr(&lookup::address_book(&bob), server.addr());
        let bob_pool = UnicastPool::new(bob.clone(), true);
        bob_pool
            .warm_or_dial(server.id())
            .await
            .expect("a warm connection");

        let verdict = bob_pool
            .dial_or_warm_send(server.id(), bytes::Bytes::from_static(b"bob's frame"))
            .await;
        let outcome = SendVerdict::of(verdict);
        println!(
            "E7 bob's send verdict while the first connection (proven: {proven}) held \
             {hold_count} frame(s): {outcome:?}"
        );

        router.shutdown().await.expect("shutdown");
        bob.close().await;
        drop(held);
        drop(first_connection);
        first.close().await;
        let _ = frames.try_recv();

        assert!(
            matches!(
                outcome,
                SendVerdict::Unconfirmed(_) | SendVerdict::Delivered
            ),
            "a real member's own connection could not deliver its frame while the first \
             connection (proven: {proven}) held {hold_count} frame(s): {outcome:?}"
        );
    }

    #[test]
    fn e7_a_second_connections_frame_is_still_delivered_when_the_first_is_unproven() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            a_second_connections_frame_is_still_delivered_when_the_first_fills_the_inbox(false)
                .await;
        });
    }

    #[test]
    fn e7_a_second_connections_frame_is_still_delivered_when_the_first_is_a_proven_member() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            a_second_connections_frame_is_still_delivered_when_the_first_fills_the_inbox(true)
                .await;
        });
    }

    /// Step 1 of the whole-inbox E7 scenario (review round 6, K1): binds, connects and proves
    /// `tuning::MAX_CONNECTIONS - 1` members against `mesh`, each holding its own full
    /// `MAX_HELD_FRAMES` share before returning, so none of this setup counts against any
    /// outsider grace a caller times afterward.
    async fn set_up_15_full_members(
        server_id: iroh::EndpointId,
        server_addr: iroh::EndpointAddr,
        mesh: &MeshId,
    ) -> (
        Vec<(iroh::Endpoint, Connection)>,
        Vec<(SendStream, RecvStream)>,
    ) {
        let mut members = Vec::new();
        let mut held = Vec::new();
        for member_index in 0..tuning::MAX_CONNECTIONS - 1 {
            let member = iroh::Endpoint::builder(presets::Minimal)
                .relay_mode(iroh::RelayMode::Disabled)
                .bind()
                .await
                .expect("bind a loopback endpoint");
            lookup::add_peer_addr(&lookup::address_book(&member), server_addr.clone());
            let connection = member
                .connect(server_id, UNICAST_ALPN)
                .await
                .expect("a member connects");
            let proof = MeshProof::connection_proof(
                mesh,
                None,
                member.id().as_bytes(),
                server_id.as_bytes(),
            );
            let mut proof_stream = connection
                .open_uni()
                .await
                .expect("open a uni stream for the connection proof");
            proof_stream
                .write_all(&proof)
                .await
                .expect("write the proof");
            proof_stream.finish().expect("finish the proof stream");
            time::sleep(Duration::from_millis(100)).await;
            for frame_index in 0..MAX_HELD_FRAMES {
                let body = format!("member {member_index} frame {frame_index}");
                let both = hold_by_hand(&connection, body.as_bytes())
                    .await
                    .expect("the receiver holds this frame before any commit");
                held.push(both);
            }
            members.push((member, connection));
        }
        (members, held)
    }

    /// Bob, already bound and known to `server`'s address book, proves himself with his own
    /// connection proof against `mesh` (review round 4, G5): opens and warms the connection,
    /// giving the acceptor's loop a moment to read the proof and promote (review round 6, K1)
    /// before any outsider connects, so bob is never counted among the unproven pool.
    async fn connect_and_prove_bob(
        bob: &iroh::Endpoint,
        server: iroh::EndpointId,
        mesh: &MeshId,
    ) -> (UnicastPool, Connection) {
        let bob_pool = UnicastPool::new(bob.clone(), true);
        bob_pool.set_connection_proof(connection_proof_sender(mesh.clone(), None, bob.id()));
        bob_pool
            .warm_or_dial(server)
            .await
            .expect("a warm connection");
        let bob_connection = bob_pool
            .connection(server)
            .expect("bob's pool holds the connection it just warmed");
        time::sleep(Duration::from_millis(100)).await;
        (bob_pool, bob_connection)
    }

    /// Bob holds 2 frames open on his already-proven connection at the same time, with no
    /// commit — the e7 technique this file already uses above, turned on bob's own connection
    /// (review round 5, J2): 1 frame alone does not decide this (an unproven connection
    /// delivers its own 1 frame too), but a 2nd held at the same time does — only a promoted
    /// connection's `held_cap` of [`MAX_HELD_FRAMES`] takes it while the first is still held.
    /// He then commits a real, 3rd frame through the pool's own send path (review round 6,
    /// K1): the `held_cap` probe and an actual delivery are 2 different claims, and this proves
    /// both. Returns whether the 2nd held frame got through, and how the 3rd, committed one
    /// ended.
    async fn bob_holds_two_frames_then_delivers(
        bob_pool: &UnicastPool,
        bob_connection: &Connection,
        server: iroh::EndpointId,
    ) -> (bool, SendVerdict) {
        let (mut first_stream, _first_held) = hold_by_hand(bob_connection, b"bob's frame 0")
            .await
            .expect("bob's first frame always gets through, promoted or not");
        let second = time::timeout(
            Duration::from_millis(500),
            hold_by_hand(bob_connection, b"bob's frame 1"),
        )
        .await
        .ok()
        .flatten();
        let promoted = second.is_some();
        // A plain `drop` finishes a `SendStream` cleanly rather than aborting it, which would
        // itself commit this held, uncommitted probe frame (review round 6, K1: caught by the
        // delivery assertion below, which otherwise read this frame's own bytes back instead of
        // the real 3rd one). `reset` with `UNCOMMITTED`, the same code the rest of this file
        // uses for exactly this, ends it with no commit instead.
        first_stream
            .reset(UNCOMMITTED.into())
            .expect("reset bob's 1st probe frame");
        if let Some((mut second_stream, _second_held)) = second {
            second_stream
                .reset(UNCOMMITTED.into())
                .expect("reset bob's 2nd probe frame");
        }
        let verdict = SendVerdict::of(
            bob_pool
                .dial_or_warm_send(server, bytes::Bytes::from_static(b"bob's committed frame"))
                .await,
        );
        (promoted, verdict)
    }

    /// The one frame delivered to `frames` within a short bound, if any (review round 6, K1):
    /// the loop's own proof, alongside [`SendVerdict::Delivered`], that a commit genuinely
    /// reached the receiver, not only that the sender heard "delivered".
    async fn delivered_frame(frames: &mut mpsc::Receiver<UnicastFrame>) -> Option<UnicastFrame> {
        time::timeout(Duration::from_millis(500), frames.recv())
            .await
            .ok()
            .flatten()
    }

    /// Review round 7, L1: [`consts::UNPROVEN_CONNECTION_CAP`] outsiders with no mesh value at
    /// all, connected concurrently (not one after another: a past sequential version, paced by
    /// its own 100 ms per-outsider wait, cost close to 1.6-2 s of pure dead time before any real
    /// work and, measured flaky at 1 failure in 7 runs, left too little margin against the grace
    /// under machine load), each trying its own full [`MAX_HELD_FRAMES`] share. Returns every
    /// outsider's connection alongside its held streams, and the held count, which must total
    /// exactly `UNPROVEN_CONNECTION_CAP` (1 each) or the real 1-frame unproven cap was not in
    /// force.
    async fn connect_unproven_outsiders(
        server_id: iroh::EndpointId,
        server_addr: iroh::EndpointAddr,
    ) -> (
        Vec<(iroh::Endpoint, Connection)>,
        Vec<(SendStream, RecvStream)>,
        usize,
    ) {
        let setups = join_all((0..consts::UNPROVEN_CONNECTION_CAP).map(|outsider_index| {
            let server_addr = server_addr.clone();
            async move {
                let outsider = iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint");
                lookup::add_peer_addr(&lookup::address_book(&outsider), server_addr);
                let connection = outsider
                    .connect(server_id, UNICAST_ALPN)
                    .await
                    .expect("the outsider connects with no mesh value at all");
                let mut held_on_this_connection = Vec::new();
                for frame_index in 0..MAX_HELD_FRAMES {
                    let body = format!("outsider {outsider_index} frame {frame_index}");
                    // Past the first frame, the acceptor leaves an unproven connection's extra
                    // stream pending rather than refusing it at once (it is closed only once its
                    // grace runs out): a short local timeout stands in for that close, so the
                    // test does not wait out the real grace.
                    let attempt = hold_by_hand(&connection, body.as_bytes());
                    let held_frame = if held_on_this_connection.is_empty() {
                        attempt.await
                    } else {
                        time::timeout(Duration::from_millis(100), attempt)
                            .await
                            .unwrap_or(None)
                    };
                    match held_frame {
                        Some(both) => held_on_this_connection.push(both),
                        None => break,
                    }
                }
                (outsider, connection, held_on_this_connection)
            }
        }))
        .await;
        let mut outsiders = Vec::new();
        let mut held = Vec::new();
        let mut total_held = 0usize;
        for (outsider, connection, held_frames) in setups {
            total_held += held_frames.len();
            held.extend(held_frames);
            outsiders.push((outsider, connection));
        }
        (outsiders, held, total_held)
    }

    /// Review round 6, K1: bob's probe and commit, in both e7 tests below, must land inside the
    /// outsiders' own grace (review round 7, L1: a `#[cfg(test)]` override of
    /// [`UNPROVEN_GRACE`], not the real 5 s value — see [`UnicastAcceptor::with_unproven_grace_for_test`]),
    /// with every outsider connection still open — else the result is the grace giving places
    /// back on its own, a different, genuine property neither test claims.
    fn assert_outsiders_still_in_grace(
        t0: Instant,
        outsiders: &[(iroh::Endpoint, Connection)],
        grace: Duration,
    ) {
        let elapsed = t0.elapsed();
        eprintln!("E7 L1: step 6 elapsed {elapsed:?} (test grace {grace:?})");
        assert!(
            elapsed < grace,
            "setup too slow: outsiders expired, not a result ({elapsed:?} elapsed, grace is \
             {grace:?})"
        );
        for (_outsider, connection) in outsiders {
            assert!(
                connection.close_reason().is_none(),
                "an outsider connection closed before bob's probe ended: setup too slow, not \
                 a result"
            );
        }
    }

    /// Review round 6, K1: the shared final claim of both e7 tests below — bob's `held_cap`
    /// probe held 2 frames at once, and his real, committed 3rd frame was actually delivered,
    /// with the right content. `context` names the scenario in each assertion's message.
    fn assert_bob_delivered(
        bob_promoted: bool,
        verdict: &SendVerdict,
        delivered: Option<UnicastFrame>,
        bob_id: iroh::EndpointId,
        context: &str,
    ) {
        assert!(
            bob_promoted,
            "a real, proven member held only the first of 2 frames sent at once {context}: \
             held_cap stayed at 1 (unproven) rather than MAX_HELD_FRAMES (promoted)"
        );
        assert_eq!(
            *verdict,
            SendVerdict::Delivered,
            "bob's committed 3rd frame was not delivered {context}"
        );
        match delivered {
            Some(frame) => {
                assert_eq!(
                    frame.from, bob_id,
                    "a frame reached the receiver, but not bob's"
                );
                assert_eq!(
                    frame.bytes.as_ref(),
                    b"bob's committed frame",
                    "the delivered frame's bytes are not bob's own"
                );
            }
            None => panic!(
                "the receiver never read bob's committed frame, though the sender heard \
                 {verdict:?}"
            ),
        }
    }

    /// Security assessment E7, the whole-inbox variant, updated for R1 (review round 2): past
    /// R1's fix, an unproven connection holds at most 1 frame, so no outsider with no mesh
    /// value can fill the inbox alone (see `e7_16_unproven_connections_do_not_stop_a_member`
    /// for that case, now capped at [`consts::UNPROVEN_CONNECTION_CAP`]).
    ///
    /// Review round 3, F4: this used to promote every member with a check that is always
    /// true, so the 1-frame unproven cap and the connection proof itself were both out of the
    /// loop; it now installs the real `connection_proof_check` and each member sends a real
    /// `MeshProof::connection_proof`, so both are genuinely exercised.
    ///
    /// Review round 6, K1 decision: review round 5's version held the whole inbox (272 places)
    /// and then freed 2 by hand for bob — but with 0 places free, a refusal of bob is honest
    /// backpressure, not a finding, so the scenario was the fault, not the hand-freeing alone.
    /// The real E7 property is that outsiders at their own cap cannot take a member's place at
    /// the highest honest load that still leaves one free: 15 proven members hold their own
    /// full [`MAX_HELD_FRAMES`] share each (240 places); bob, the 16th member, connects and
    /// proves himself before any outsider does. Only then do [`consts::UNPROVEN_CONNECTION_CAP`]
    /// outsiders connect, each capped at its own 1 frame (16 places): held is 240 + 16 = 256 of
    /// the inbox's 272, exactly `MAX_HELD_FRAMES` places short of full, with nothing freed by
    /// hand or by accident. Bob's `held_cap` probe and his real, committed 3rd frame must both
    /// happen before the outsiders' own `UNPROVEN_GRACE` runs out, with every outsider
    /// connection still open — or the result is the grace giving places back on its own, a
    /// different, genuine property this test does not claim.
    #[test]
    fn e7_outsiders_at_their_cap_and_15_full_members_still_let_the_16th_member_through() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed)
                .with_unproven_grace_for_test(TEST_UNPROVEN_GRACE);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            // Step 1: 15 proven members hold their own full share each; none of this counts
            // against the outsiders' grace below (review round 6, K1).
            let (members, mut held) =
                set_up_15_full_members(server.id(), server.addr(), &mesh).await;

            // Bob is the 16th member: his connection and proof are ready before any outsider
            // connects (review round 6, K1).
            let bob = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&bob), server.addr());
            let (bob_pool, bob_connection) = connect_and_prove_bob(&bob, server.id(), &mesh).await;

            // Step 2: LAST, UNPROVEN_CONNECTION_CAP outsiders connect concurrently, each trying
            // its own full MAX_HELD_FRAMES share; T0 is the instant they start (review round 6,
            // K1) — everything through bob's commit below must finish before T0 + the test's own
            // grace (review round 7, L1).
            let t0 = Instant::now();
            let (outsiders, outsider_held, total_held) =
                connect_unproven_outsiders(server.id(), server.addr()).await;
            held.extend(outsider_held);
            // Step 3: every outsider holds exactly its own 1 frame, no more (review round 7,
            // L1: `==`, not `<=` — if a real reason ever makes `==` unreachable, that reason
            // belongs in this test's own doc comment, not a silently loosened assert).
            assert_eq!(
                total_held,
                consts::UNPROVEN_CONNECTION_CAP,
                "{} connections with no mesh value, each capped at 1 unproven frame, held \
                 {total_held} frames in total: the real 1-frame unproven cap was not in force",
                consts::UNPROVEN_CONNECTION_CAP
            );

            // Step 4: the whole setup holds exactly MAX_HELD_FRAMES places short of the
            // inbox's full cap, with nothing freed by hand or by accident (review round 6, K1).
            println!(
                "E7 K1: {} proven member(s) x {MAX_HELD_FRAMES} held frames + {} unproven \
                 connection(s) x 1 held frame = {} of {}, {MAX_HELD_FRAMES} place(s) free with \
                 nothing freed by hand",
                tuning::MAX_CONNECTIONS - 1,
                consts::UNPROVEN_CONNECTION_CAP,
                held.len(),
                consts::UNICAST_INBOX_CAP
            );
            assert_eq!(
                held.len(),
                consts::UNICAST_INBOX_CAP - MAX_HELD_FRAMES,
                "the setup must leave exactly bob's own share free, no more and no less, or \
                 its outcome proves nothing about this exact scenario"
            );

            // Step 5: bob's held_cap probe, then a real, committed 3rd frame.
            let (bob_promoted, verdict) =
                bob_holds_two_frames_then_delivers(&bob_pool, &bob_connection, server.id()).await;
            let delivered = delivered_frame(&mut frames).await;
            println!(
                "E7 K1: bob held {}/2 frames at once, then committed with verdict {verdict:?}",
                1 + usize::from(bob_promoted)
            );

            // Step 6: all of step 5 happened before the outsiders' own grace, with every
            // outsider connection still open — or this proves the grace gives places back on
            // its own, not this scenario (review round 6, K1).
            assert_outsiders_still_in_grace(t0, &outsiders, TEST_UNPROVEN_GRACE);

            router.shutdown().await.expect("shutdown");
            bob.close().await;
            drop(held);
            for (member, _connection) in members {
                member.close().await;
            }
            for (outsider, _connection) in outsiders {
                outsider.close().await;
            }

            assert_bob_delivered(
                bob_promoted,
                &verdict,
                delivered,
                bob.id(),
                "with outsiders at their own cap and 15 other members at their full share",
            );
        });
    }

    /// Security assessment E7: [`consts::UNPROVEN_CONNECTION_CAP`] endpoints with no mesh value at
    /// all, each holding as many frames as the acceptor lets it (with no commit), must not stop
    /// a real member's own connection from being accepted and its frame delivered: the pool
    /// makes room for the newcomer by closing the unproven connection it has held longest, never
    /// by refusing the newcomer. On the pre-R1 parent this is red: with no per-connection cap, 16
    /// unproven connections x up to [`MAX_HELD_FRAMES`] each can fill the whole inbox alone.
    ///
    /// Review round 3, F4: this set no connection check at all, so `held_cap` fell back to the
    /// full [`MAX_HELD_FRAMES`] rather than the real 1-frame unproven cap this test's own claim
    /// depends on; it now installs the real `connection_proof_check` (the outsiders still send
    /// no proof at all, so they stay genuinely unproven) and asserts the cap it exercises.
    ///
    /// Review round 6, K1: bob's `held_cap` probe is now followed by a real, committed 3rd frame
    /// (asserted delivered), and by the same timing check as the whole-inbox variant above — all
    /// of it inside the outsiders' own `UNPROVEN_GRACE`, with every outsider connection still
    /// open.
    #[test]
    fn e7_16_unproven_connections_do_not_stop_a_member() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed)
                .with_unproven_grace_for_test(TEST_UNPROVEN_GRACE);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            // Bob connects and proves himself first, the same as the whole-inbox variant above
            // (review round 6, K1): his own dial is real pool dial logic, not the raw connect
            // the outsiders below use, and can itself take seconds — none of which should count
            // against the outsiders' own grace, which only bounds what follows.
            let bob = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&bob), server.addr());
            let (bob_pool, bob_connection) = connect_and_prove_bob(&bob, server.id(), &mesh).await;

            let t0 = Instant::now();
            let (outsiders, held, total_held) =
                connect_unproven_outsiders(server.id(), server.addr()).await;
            println!(
                "E7 unproven pool: {} connections with no mesh value held {total_held} frame(s) \
                 in total, with no commit, setup took {:?}",
                consts::UNPROVEN_CONNECTION_CAP,
                t0.elapsed()
            );
            // Review round 7, L1: `==`, not `<=` — every outsider holds exactly its own 1
            // frame, no more and no less.
            assert_eq!(
                total_held,
                consts::UNPROVEN_CONNECTION_CAP,
                "{} connections with no mesh value, each capped at 1 unproven frame, held \
                 {total_held} frames in total: the real 1-frame unproven cap was not in force",
                consts::UNPROVEN_CONNECTION_CAP
            );

            // The inbox has plenty of room left here (`total_held` is well under its
            // `UNICAST_INBOX_CAP`), so, unlike the whole-inbox test above, nothing needs
            // freeing first (review round 5, J2).
            let (bob_promoted, verdict) =
                bob_holds_two_frames_then_delivers(&bob_pool, &bob_connection, server.id()).await;
            let delivered = delivered_frame(&mut frames).await;
            println!(
                "E7 unproven pool: bob held {}/2 frames at once, then committed with verdict \
                 {verdict:?}",
                1 + usize::from(bob_promoted)
            );

            // Review round 6, K1: the same timing check as the whole-inbox variant above — bob's
            // probe and commit must land inside the outsiders' own grace, with every outsider
            // connection still open.
            assert_outsiders_still_in_grace(t0, &outsiders, TEST_UNPROVEN_GRACE);

            router.shutdown().await.expect("shutdown");
            bob.close().await;
            drop(held);
            for (outsider, _connection) in outsiders {
                outsider.close().await;
            }

            assert_bob_delivered(
                bob_promoted,
                &verdict,
                delivered,
                bob.id(),
                "with the unproven pool at its cap of outsiders",
            );
        });
    }

    enum J1Request {
        /// The connection this member's pool holds to the peer of this nickname, if any.
        Connection(Nickname, oneshot::Sender<Option<Connection>>),
    }

    struct J1Store;

    #[async_trait::async_trait]
    impl NodeApp for J1Store {
        fn classify(&self, _message: &Authored) -> AppClass {
            AppClass::BEAT.union(AppClass::VALID)
        }

        async fn on_app_frame(
            &mut self,
            _frame: InboundApp<'_>,
            _state: &mut EventLoopState,
            _ctx: &HandlerCtx<'_>,
        ) -> bool {
            false
        }
    }

    #[async_trait::async_trait]
    impl NodeDriver for J1Store {
        type Session = J1Request;
        type Http = ();
        type Ipc = serde_json::Value;

        async fn handle_session(
            &mut self,
            request: Self::Session,
            state: &mut EventLoopState,
            _context: &HandlerCtx<'_>,
        ) -> bool {
            match request {
                J1Request::Connection(nickname, response) => {
                    let connection = state
                        .peer_endpoint(&nickname)
                        .and_then(|eid| state.unicast_pool.connection(eid));
                    let _ = response.send(connection);
                    false
                }
            }
        }
    }

    /// Records every `joined` presence the engine surfaces: a pared-down copy of
    /// `tests/slice_repair_loopback.rs`'s own `Joined`, kept local here so this in-crate test
    /// needs no new public surface on the engine (review round 5, J1).
    #[derive(Default)]
    struct J1Joined {
        peers: Mutex<Vec<Nickname>>,
        changed: Notify,
    }

    impl NodeSink for J1Joined {
        fn emit(&self, event: NodeEvent) {
            if let NodeEvent::Presence { message, .. } = event
                && let MessageKind::Presence {
                    subtype: PresenceSubtype::Joined,
                } = message.kind
            {
                self.peers
                    .lock()
                    .expect("no poison")
                    .push(message.author.clone());
                self.changed.notify_waiters();
            }
        }
    }

    impl J1Joined {
        async fn wait_for(&self, nick: &Nickname, deadline: Duration) -> bool {
            let seen = || self.peers.lock().expect("no poison").contains(nick);
            let wait = async {
                loop {
                    let changed = self.changed.notified();
                    if seen() {
                        return;
                    }
                    changed.await;
                }
            };
            tokio_time::timeout(deadline, wait).await.is_ok() || seen()
        }
    }

    fn j1_nick(name: &str) -> Nickname {
        Nickname::try_new(name).expect("a valid nickname")
    }

    /// A member of `mesh`, joined through the real [`setup_mesh`] (review round 5, J1's own
    /// condition: no hand-built key, check or sender). The sink is shared: the node holds it,
    /// and the test reads what the node emitted into it.
    async fn j1_spawn_in(
        mesh: &Mesh,
        name: &str,
        password: Option<Password>,
        // shared: the node holds the sink, and the test reads it
    ) -> (Node<J1Store>, Arc<J1Joined>) {
        // shared with the node that emits into it, and read by the test
        let sink = Arc::new(J1Joined::default());
        let config = setup_mesh(
            SetupKind::Join {
                mesh: mesh.clone(),
                password,
            },
            // shared: the node holds the sink, and the test reads it
            SetupParams::new(j1_nick(name), Arc::clone(&sink)).max_connections(16),
        )
        .await
        .expect("setup_mesh on a loopback mesh must not touch the network");
        (
            Node::spawn(config, J1Store, None, SignalHandling::Leave),
            sink,
        )
    }

    /// Security assessment review round 5, J1: the g2_ integration test
    /// (`tests/slice_repair_loopback.rs`) proves only that traffic keeps crossing alice and
    /// bob's pair 7 s in — `broadcast_state_merge`'s writes never name which connection carried
    /// them, so a silent redial, or the gossip plane, could make it pass with no promotion ever
    /// happening. This test is the promotion proof itself, through the real path the brief asks
    /// for: 2 full nodes, `setup_mesh` end to end, on a password mesh, with every key, check and
    /// sender the engine's own code derives — nothing here is hand-built.
    ///
    /// Past the grace, it reaches alice's own already-authenticated connection to bob
    /// (`UnicastPool::connection`, the live `iroh` connection her dialer proved) and opens 2
    /// bi-streams on it by hand, held open with no commit — the e7 technique
    /// (`e7_16_unproven_connections_do_not_stop_a_member`, above). An unproven connection's
    /// `held_cap` of 1 (`Self::accept`) lets only the first stream's `HELD` ack through; a
    /// promoted connection's `held_cap` of [`MAX_HELD_FRAMES`] takes a second at the same
    /// time, while the first is still held. This is a hard cap, not a race: [`receive`] only
    /// turns a `HELD` frame into `Delivered` once the stream's sender finishes it, so a stream
    /// this test never finishes stays held on the acceptor's side for as long as the test keeps
    /// its handle alive.
    #[test]
    fn j1_a_members_connection_on_a_password_mesh_is_genuinely_promoted_past_the_unproven_grace() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            4,
            async {
                // The 2 probe frames below are raw bytes, not a serialized `Message`: bob's
                // real event loop tries to parse every unicast frame it is handed, this one
                // included, and warns when it cannot.
                ::habilis_network_test_tracing::allow_warn(
                    "habilis_network::gossip",
                    "failed to parse inbound gossip message",
                );
                let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
                let mut mesh = Mesh::try_new(
                    Seed::new(rand::random()),
                    MeshName::try_new("j1-promotes-past-grace").expect("a name"),
                    config,
                )
                .expect("a mesh");
                mesh.set_password(Password::new("correct horse battery".to_owned()));
                let password = || Password::new("correct horse battery".to_owned());

                let (alice, _) = j1_spawn_in(&mesh, "alice", Some(password())).await;
                let (bob, bob_saw) = j1_spawn_in(&mesh, "bob", Some(password())).await;
                assert!(
                    bob_saw
                        .wait_for(&j1_nick("alice"), Duration::from_secs(45))
                        .await,
                    "bob never saw alice join"
                );

                // The unproven grace is 5 s (security assessment E7); wait well past it with
                // the connection otherwise idle, then probe it by hand.
                time::sleep(Duration::from_secs(7)).await;

                let (connection_tx, connection_rx) = oneshot::channel();
                alice
                    .send(J1Request::Connection(j1_nick("bob"), connection_tx))
                    .await
                    .expect("the connection lookup reaches alice's loop");
                let connection = connection_rx
                    .await
                    .expect("alice's loop answers the connection lookup");
                // Review round 6, K2: named so a mutation that breaks promotion (for example,
                // the acceptor's connection check deriving a different key than the dialer's
                // proof) reads as its own cause here, not as a bare `None`.
                assert!(
                    connection.is_some(),
                    "alice no longer holds a connection to bob 7 s past the grace: the \
                     connection was not promoted, so the grace closed it"
                );
                let connection = connection.expect("checked above");

                let first = hold_by_hand(&connection, b"j1 probe frame 0")
                    .await
                    .expect("the first held frame always gets through, promoted or not");
                let second = tokio_time::timeout(
                    Duration::from_millis(500),
                    hold_by_hand(&connection, b"j1 probe frame 1"),
                )
                .await
                .ok()
                .flatten();
                let promoted = second.is_some();
                drop(first);
                drop(second);

                alice.leave().await.expect("alice leaves");
                bob.leave().await.expect("bob leaves");

                assert!(
                    promoted,
                    "alice's connection to bob held only the first of 2 frames sent at once, \
                     with no commit, 7 s past the unproven grace: held_cap stayed at 1 \
                     (unproven) rather than MAX_HELD_FRAMES (promoted), so this connection was \
                     never genuinely promoted"
                );
            },
        );
    }

    /// Security assessment R1 (review round 2 of E7): an unproven connection must hold at most
    /// 1 uncommitted frame, its own small share of the reserve, not a full
    /// [`MAX_HELD_FRAMES`] share like a proven member. [`consts::UNPROVEN_CONNECTION_CAP`]
    /// connections with no mesh value each hold as many frames as the code permits; the sum
    /// across all of them must not pass [`consts::UNPROVEN_CONNECTION_CAP`] (1 frame each, at
    /// most), or 16 unproven connections alone would fill up to 256 of the inbox's 272 places.
    #[test]
    fn r1_an_unproven_connection_holds_at_most_one_frame() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
            // A real daemon installs its connection check before accepting any connection: with
            // none at all, every connection is unconditionally unproven forever, a different
            // (and non-attacker-reachable) case the acceptor already special-cases elsewhere.
            // This holds the cap to its real-world condition: a connection that has a check to
            // fail, and does.
            let never_proves: ConnectionProofCheck = Arc::new(|_dialer, _bytes| false);
            handler.set_connection_check(never_proves);
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            let mut outsiders = Vec::new();
            let mut held = Vec::new();
            let mut total_held = 0usize;
            for outsider_index in 0..consts::UNPROVEN_CONNECTION_CAP {
                let outsider = bind().await;
                lookup::add_peer_addr(&lookup::address_book(&outsider), server.addr());
                let connection = outsider
                    .connect(server.id(), UNICAST_ALPN)
                    .await
                    .expect("the outsider connects with no mesh value at all");
                let mut held_on_this_connection = 0usize;
                for frame_index in 0..MAX_HELD_FRAMES {
                    let body = format!("outsider {outsider_index} frame {frame_index}");
                    // Past the first frame, the acceptor leaves an unproven connection's extra
                    // stream pending rather than refusing it at once (it is closed only once
                    // its grace runs out): a short local timeout stands in for that close, so
                    // the test does not wait out the real grace on every one of 16 connections.
                    let attempt = hold_by_hand(&connection, body.as_bytes());
                    let held_frame = if held_on_this_connection == 0 {
                        attempt.await
                    } else {
                        time::timeout(Duration::from_millis(200), attempt)
                            .await
                            .unwrap_or(None)
                    };
                    match held_frame {
                        Some(both) => {
                            held.push(both);
                            held_on_this_connection += 1;
                        }
                        None => break,
                    }
                }
                total_held += held_on_this_connection;
                outsiders.push((outsider, connection));
            }
            println!(
                "R1 unproven: {} connections with no mesh value held {total_held} frame(s) in \
                 total (the cap should be {} x 1)",
                consts::UNPROVEN_CONNECTION_CAP,
                consts::UNPROVEN_CONNECTION_CAP
            );

            router.shutdown().await.expect("shutdown");
            let _ = frames.try_recv();
            drop(held);
            for (outsider, _connection) in outsiders {
                outsider.close().await;
            }

            assert!(
                total_held <= consts::UNPROVEN_CONNECTION_CAP,
                "an unproven connection must hold at most 1 frame each; {} connections held \
                 {total_held} frame(s) in total",
                consts::UNPROVEN_CONNECTION_CAP
            );
        });
    }

    /// Review round 2, R2 (1): a frame with a valid mesh proof — even one captured from a real
    /// member's own frame and replayed verbatim by an outsider on the outsider's own new
    /// connection — must no longer promote the connection it arrives on: only a connection
    /// proof over a unidirectional stream does now. The outsider's connection must stay
    /// unproven (capped to 1 held frame, same as R1), the replayed frame notwithstanding.
    #[test]
    fn r2_a_replayed_member_frame_does_not_promote_the_connection_it_arrives_on() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            // A real member's own frame, with a valid mesh proof, captured for the replay below.
            let member_identity = Identity::generate();
            let params = AppFrameParams::new(
                AppTag::try_new("plain_tag").expect("tag"),
                None,
                None,
                MessageBody::from("a member's own frame"),
            );
            let frame = Message::new_app(&mesh, &Nickname::from("member"), params)
                .sign(&member_identity, None);
            let bytes = frame.serialize().expect("serialize").into_bytes();

            let outsider = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&outsider), server.addr());
            let connection = outsider
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the outsider connects");
            assert!(
                send_by_hand(&connection, &bytes).await,
                "the replayed frame did not commit"
            );

            let mut held = Vec::new();
            let mut held_on_this_connection = 0usize;
            for frame_index in 0..MAX_HELD_FRAMES {
                let body = format!("outsider frame {frame_index}");
                let attempt = hold_by_hand(&connection, body.as_bytes());
                let held_frame = if held_on_this_connection == 0 {
                    attempt.await
                } else {
                    time::timeout(Duration::from_millis(200), attempt)
                        .await
                        .unwrap_or(None)
                };
                match held_frame {
                    Some(both) => {
                        held.push(both);
                        held_on_this_connection += 1;
                    }
                    None => break,
                }
            }
            println!(
                "R2: the outsider's connection, after replaying a member's valid frame, held \
                 {held_on_this_connection} frame(s) (proven would be {MAX_HELD_FRAMES})"
            );

            router.shutdown().await.expect("shutdown");
            drop(held);
            outsider.close().await;
            let _ = frames.try_recv();

            assert_eq!(
                held_on_this_connection, 1,
                "a frame with a valid mesh proof, replayed on a new connection, promoted that \
                 connection to the full {MAX_HELD_FRAMES}-frame share"
            );
        });
    }

    /// Review round 2, R2 (3): a member that sends its own correct connection proof, over a
    /// unidirectional stream, and no frame at all, is promoted — able to hold the full
    /// [`MAX_HELD_FRAMES`] share, not the unproven cap of 1.
    #[test]
    fn r2_a_member_with_the_correct_connection_proof_is_promoted_with_no_frame_sent() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            let member = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&member), server.addr());
            let connection = member
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the member connects");

            let dialer_id = member.id();
            let acceptor_id = server.id();
            let proof = MeshProof::connection_proof(
                &mesh,
                None,
                dialer_id.as_bytes(),
                acceptor_id.as_bytes(),
            );
            let mut proof_stream = connection
                .open_uni()
                .await
                .expect("open a uni stream for the connection proof");
            proof_stream
                .write_all(&proof)
                .await
                .expect("write the proof");
            proof_stream.finish().expect("finish the proof stream");
            time::sleep(Duration::from_millis(100)).await;

            let mut held = Vec::new();
            for frame_index in 0..MAX_HELD_FRAMES {
                let body = format!("member frame {frame_index}");
                let both = hold_by_hand(&connection, body.as_bytes())
                    .await
                    .expect("a promoted member holds its full share");
                held.push(both);
            }
            println!(
                "R2: the member, after sending only its own connection proof and no frame, \
                 held its full {MAX_HELD_FRAMES}-frame share"
            );

            router.shutdown().await.expect("shutdown");
            drop(held);
            member.close().await;
            let _ = frames.try_recv();
        });
    }

    /// Review round 3, F2 (medium): the accept loop's `select!` had no branch for
    /// `proofs.join_next()` — a valid proof's own result was only ever read at the top of the
    /// *next* loop iteration, which nothing woke on its own, so a connection that sent only its
    /// proof and no frame sat unpromoted (with the plain idle sleep as the only branch that
    /// could still fire) until either some unrelated event woke the loop or the [`UNPROVEN_GRACE`]
    /// (5 s) ran out and closed it. A member's own connection proof alone must promote it well
    /// inside that grace, with no frame and no other event required, and 16 fresh outsider
    /// connections afterward must not undo that: a promoted connection is never the unproven
    /// pool's to evict.
    #[test]
    fn f2_a_connection_proof_alone_promotes_with_no_frame_sent_for_6s() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            let member = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&member), server.addr());
            let connection = member
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the member connects");

            let dialer_id = member.id();
            let acceptor_id = server.id();
            let proof = MeshProof::connection_proof(
                &mesh,
                None,
                dialer_id.as_bytes(),
                acceptor_id.as_bytes(),
            );
            let mut proof_stream = connection
                .open_uni()
                .await
                .expect("open a uni stream for the connection proof");
            proof_stream
                .write_all(&proof)
                .await
                .expect("write the proof");
            proof_stream.finish().expect("finish the proof stream");

            // No frame is sent on this connection at any point before this test's own last
            // step, below: only the top-of-loop drain this adds a branch for can read the
            // proof's own result and promote it, with nothing else to wake the loop.
            time::sleep(Duration::from_secs(1)).await;
            assert!(
                connection.close_reason().is_none(),
                "closed within 1 s of sending only the connection proof: {:?}",
                connection.close_reason()
            );

            // 16 fresh outsider connections, each with no mesh value at all, each holding 1
            // frame: enough to fill the unproven pool's own cap and evict its oldest entry. The
            // member's connection must already be out of that pool (promoted on its proof
            // alone), or one of these would evict it.
            let mut outsiders = Vec::new();
            for outsider_index in 0..consts::UNPROVEN_CONNECTION_CAP {
                let outsider = bind().await;
                lookup::add_peer_addr(&lookup::address_book(&outsider), server.addr());
                let outsider_connection = outsider
                    .connect(server.id(), UNICAST_ALPN)
                    .await
                    .expect("the outsider connects");
                let body = format!("outsider {outsider_index}'s own frame");
                let outsider_held = hold_by_hand(&outsider_connection, body.as_bytes()).await;
                outsiders.push((outsider, outsider_connection, outsider_held));
            }
            assert!(
                connection.close_reason().is_none(),
                "a member's connection, promoted on its proof alone, was closed by {} fresh \
                 outsider connections: {:?}",
                consts::UNPROVEN_CONNECTION_CAP,
                connection.close_reason()
            );

            // Past `UNPROVEN_GRACE` (5 s) since the proof was sent, with no frame sent at any
            // point: on the parent, with no branch to read the proof's own result, nothing but
            // this sleep itself ever fires, and it closes the connection right here.
            time::sleep(Duration::from_secs(5)).await;
            assert!(
                connection.close_reason().is_none(),
                "closed as unproven, 6 s after sending only its own connection proof and no \
                 frame at all: {:?}",
                connection.close_reason()
            );

            let mut held = Vec::new();
            for frame_index in 0..MAX_HELD_FRAMES {
                let body = format!("member frame {frame_index}");
                let both = hold_by_hand(&connection, body.as_bytes())
                    .await
                    .expect("a promoted member holds its full share");
                held.push(both);
            }
            println!(
                "F2: a connection proof alone, with no frame sent for 6 s, was never closed as \
                 unproven and still held its full {MAX_HELD_FRAMES}-frame share"
            );

            router.shutdown().await.expect("shutdown");
            drop(held);
            member.close().await;
            for (outsider, _connection, outsider_held) in outsiders {
                drop(outsider_held);
                outsider.close().await;
            }
            let _ = frames.try_recv();
        });
    }

    /// Review round 4, G3 (documentation note, from the brief's 4th one-liner): the grace close
    /// at the bottom of `accept`'s own `select!` closed with the generic `IDLE` code even when
    /// the real reason was the unproven grace running out, not plain idleness; only a loop
    /// iteration that lands exactly on `remaining.is_zero()` (effectively never, since nothing
    /// else wakes the loop between accepting a silent connection and this very sleep) used the
    /// correct `UNPROVEN_TIMED_OUT` code. An unproven connection that is left to its own 5 s
    /// grace, with no proof and no frame at all, must close with that code, not `IDLE`.
    #[test]
    fn g3_the_grace_close_uses_the_unproven_timed_out_code_not_idle() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, _frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            let outsider = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&outsider), server.addr());
            let connection = outsider
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the outsider connects with no proof and no frame at all");

            let reason = time::timeout(Duration::from_secs(8), connection.closed())
                .await
                .expect("the unproven grace closes the connection");
            assert!(
                matches!(&reason, ConnectionError::ApplicationClosed(close)
                    if close.reason.as_ref() == b"unproven"
                        && close.error_code.into_inner() == u64::from(UNPROVEN_TIMED_OUT)),
                "a connection with no proof and no frame, closed past its 5 s unproven grace, \
                 must carry the UNPROVEN_TIMED_OUT code, not a generic idle close: {reason:?}"
            );

            router.shutdown().await.expect("shutdown");
            outsider.close().await;
        });
    }

    /// Review round 3, F5 (low): `daemon::setup` builds this acceptor and starts the router
    /// before it knows the mesh id or key, and calls [`UnicastAcceptor::set_connection_check`]
    /// only after - a connection accepted in that gap used to get the full [`MAX_HELD_FRAMES`]
    /// share with no grace at all, and no path to ever prove itself, since `connection_check`
    /// was read once, before the loop. [`UnicastAcceptor::new`] (`expects_connection_check:
    /// true`) must keep such a connection capped at 1 frame while the check is still unset, the
    /// same as any other unproven connection, and must promote it once a real proof arrives
    /// after the check is finally set.
    #[test]
    fn f5_a_connection_accepted_before_the_check_is_set_is_capped_and_later_promotes() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let admission = SignalAdmission::new(8);
            let handler = UnicastAcceptor::new(tx, PayloadPath::RelayAllowed, admission);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            // No `set_connection_check` call yet: this stands in for the real gap between the
            // router starting to accept and `daemon::setup`'s own call right after `assemble()`.
            let handler_for_router = handler.clone();
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler_for_router)
                .spawn();

            // A disposable connection, dialed and discarded before the check is set: proves the
            // 1-frame cap applies in the gap, with no half-open stream left on the connection
            // this test goes on to reuse below.
            let prober = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&prober), server.addr());
            let prober_connection = prober
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the prober connects before the check is set");
            let prober_first = hold_by_hand(&prober_connection, b"probe 0")
                .await
                .expect("the first frame of a new connection always has a place");
            let prober_second = time::timeout(
                Duration::from_millis(200),
                hold_by_hand(&prober_connection, b"probe 1"),
            )
            .await
            .unwrap_or(None);
            assert!(
                prober_second.is_none(),
                "a connection accepted before the check is set held a 2nd frame: the 1-frame \
                 unproven cap was not in force during the gap"
            );
            drop(prober_first);
            prober.close().await;

            let member = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&member), server.addr());
            let connection = member
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the member connects before the check is set");
            // Held, then committed at once: a frame left open here would sit at the loop's own
            // `streams.join_next()` branch forever, which would starve every other branch below
            // (including the one that re-reads `connection_check`) of a reason to run again.
            let (mut first_stream, mut first_end) = hold_by_hand(&connection, b"frame 0")
                .await
                .expect("the first frame of a new connection always has a place");
            first_stream.finish().expect("commit frame 0");
            first_end.read_to_end(0).await.expect("the end of frame 0");

            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let dialer_id = member.id();
            let acceptor_id = server.id();
            let proof = MeshProof::connection_proof(
                &mesh,
                None,
                dialer_id.as_bytes(),
                acceptor_id.as_bytes(),
            );
            let mut proof_stream = connection
                .open_uni()
                .await
                .expect("open a uni stream for the connection proof");
            proof_stream
                .write_all(&proof)
                .await
                .expect("write the proof");
            proof_stream.finish().expect("finish the proof stream");

            // The proof alone would sit unread: `still_unproven`'s guard, and so whether
            // `accept_uni` is even polled, is only re-evaluated at the top of the loop, which
            // nothing wakes on its own here. A 1st frame, still within the gap's own 1-frame
            // cap, is what wakes it: the loop cycles, re-reads `connection_check` (now set),
            // and from its next cycle on reads the already-buffered proof and promotes.
            let wake = hold_by_hand(&connection, b"wake")
                .await
                .expect("the gap's own 1-frame cap still allows exactly 1 frame here");
            time::sleep(Duration::from_millis(200)).await;

            let mut held = vec![wake];
            for frame_index in 1..MAX_HELD_FRAMES {
                let body = format!("frame {frame_index}");
                let both = hold_by_hand(&connection, body.as_bytes())
                    .await
                    .expect("once the check is set and the proof passes, the full share is held");
                held.push(both);
            }
            println!(
                "F5: a connection accepted before the check was set stayed capped at 1 frame \
                 until the check arrived, then promoted and held its full {MAX_HELD_FRAMES}-frame \
                 share"
            );

            router.shutdown().await.expect("shutdown");
            drop(held);
            member.close().await;
            let _ = frames.try_recv();
        });
    }

    /// Review round 4, G4: [`UnicastAcceptor::set_connection_check`] itself never woke an
    /// accept loop already blocked in its own `select!` (the F5 test above's own comment names
    /// this exactly: "nothing wakes it on its own here", and relies on a 1-frame "wake" to force
    /// a fresh top-of-loop read). A member that dials in the gap, sends its proof and 1 frame
    /// (the gap's own cap), and then sends nothing more has no such wake: the loop's
    /// `still_unproven` guard was read stale at the top of an iteration started before the check
    /// was set, so it never re-polls `accept_uni` for the proof already sitting on the wire, and
    /// the connection sits until the grace deadline closes it — with a valid proof never read.
    #[test]
    fn g4_a_connection_with_no_wake_frame_after_the_check_is_set_still_promotes() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let admission = SignalAdmission::new(8);
            let handler = UnicastAcceptor::new(tx, PayloadPath::RelayAllowed, admission);
            let mesh = MeshId::from("a-mesh-id");
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            // No `set_connection_check` call yet: the same gap F5's own test stands in for.
            let handler_for_router = handler.clone();
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler_for_router)
                .spawn();

            let member = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&member), server.addr());
            let connection = member
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the member connects before the check is set");
            let (mut first_stream, mut first_end) = hold_by_hand(&connection, b"frame 0")
                .await
                .expect("the first frame of a new connection always has a place");
            first_stream.finish().expect("commit frame 0");
            first_end.read_to_end(0).await.expect("the end of frame 0");

            handler.set_connection_check(connection_proof_check(mesh.clone(), None, server.id()));
            let dialer_id = member.id();
            let acceptor_id = server.id();
            let proof = MeshProof::connection_proof(
                &mesh,
                None,
                dialer_id.as_bytes(),
                acceptor_id.as_bytes(),
            );
            let mut proof_stream = connection
                .open_uni()
                .await
                .expect("open a uni stream for the connection proof");
            proof_stream
                .write_all(&proof)
                .await
                .expect("write the proof");
            proof_stream.finish().expect("finish the proof stream");

            // No wake frame at all, unlike F5's test: the member goes quiet right after its
            // proof. Past the 5 s unproven grace with a margin: without G4's fix the connection
            // is closed here, with a valid proof never read.
            time::sleep(Duration::from_secs(6)).await;

            let mut held = Vec::new();
            for frame_index in 0..MAX_HELD_FRAMES {
                let body = format!("frame {frame_index}");
                let within_bound = time::timeout(
                    Duration::from_secs(2),
                    hold_by_hand(&connection, body.as_bytes()),
                )
                .await
                .expect(
                    "set_connection_check must wake the accept loop so the proof, already on \
                     the wire, is read and the connection promoted before the grace closes it",
                );
                held.push(within_bound.expect("HELD"));
            }
            println!(
                "G4: a connection with no wake frame after the check was set still promoted \
                 and held its full {MAX_HELD_FRAMES}-frame share"
            );

            router.shutdown().await.expect("shutdown");
            drop(held);
            member.close().await;
            let _ = frames.try_recv();
        });
    }

    /// Review round 3, F1 (high, regression): on a password mesh, `daemon::setup` built the
    /// acceptor's own check with the raw mesh key, while every dialer (`daemon::event_loop`)
    /// signed and proved with `state.frame_mac_key()`, the mesh key derived through
    /// `EventLoopState::derive_frame_mac_key`: the 2 keys never matched, so no connection of a
    /// password mesh ever promoted (it is red on 115c1acb, adapted to that revision's own
    /// `connection_proof_check(mesh, mesh_key.clone(), ...)` call, with the mesh proof read off
    /// the gate's own "connection proof did not verify" trace instead of the held-cap assertion
    /// below never being reached). This acceptor's own check now goes through the same
    /// `EventLoopState::derive_frame_mac_key` the state's own `frame_mac_key()` does, so the 2
    /// real production sources are exercised here, not a hand re-derivation of either.
    #[test]
    fn f1_a_members_connection_proof_on_a_password_mesh_promotes_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (tx, mut frames) = mpsc::channel(consts::UNICAST_INBOX_CAP);
            let handler = UnicastAcceptor::for_test(tx, PayloadPath::RelayAllowed);
            let mesh = MeshId::from("a-password-mesh-id");
            let mesh_key = SymmetricKey::from([7u8; 32]);
            let member_state = testing::fresh_state_with_mesh_key(mesh_key.clone());
            let bind = || async {
                iroh::Endpoint::builder(presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .bind()
                    .await
                    .expect("bind a loopback endpoint")
            };
            let server = bind().await;
            handler.set_connection_check(connection_proof_check(
                mesh.clone(),
                EventLoopState::derive_frame_mac_key(Some(&mesh_key)),
                server.id(),
            ));
            let router = Router::builder(server.clone())
                .accept(UNICAST_ALPN, handler)
                .spawn();

            let member = bind().await;
            lookup::add_peer_addr(&lookup::address_book(&member), server.addr());
            let connection = member
                .connect(server.id(), UNICAST_ALPN)
                .await
                .expect("the member connects");

            let dialer_id = member.id();
            let acceptor_id = server.id();
            let proof = MeshProof::connection_proof(
                &mesh,
                member_state.frame_mac_key(),
                dialer_id.as_bytes(),
                acceptor_id.as_bytes(),
            );
            let mut proof_stream = connection
                .open_uni()
                .await
                .expect("open a uni stream for the connection proof");
            proof_stream
                .write_all(&proof)
                .await
                .expect("write the proof");
            proof_stream.finish().expect("finish the proof stream");
            time::sleep(Duration::from_millis(100)).await;

            let mut held = Vec::new();
            for frame_index in 0..MAX_HELD_FRAMES {
                let body = format!("member frame {frame_index}");
                let both = hold_by_hand(&connection, body.as_bytes())
                    .await
                    .expect("a promoted member on a password mesh holds its full share");
                held.push(both);
            }
            println!(
                "F1: a member of a password mesh, after sending only its own connection \
                 proof, held its full {MAX_HELD_FRAMES}-frame share"
            );

            router.shutdown().await.expect("shutdown");
            drop(held);
            member.close().await;
            let _ = frames.try_recv();
        });
    }

    /// Review round 2, R4 (superseded here by R2: a password mesh's frame proof binds the
    /// password, but promotion itself no longer runs on a frame at all — see the R2 tests
    /// below). The property R4 fixed stays covered directly on `MeshProof` in
    /// `mesh_proof.rs`'s own `a_proof_with_no_secret_does_not_verify_under_a_secret`.
    ///
    /// R2 (2): `connection_proof_check` is bound to one acceptor endpoint id at construction
    /// (the own id a real daemon passes at [`connection_proof_check`]'s call site). A connection
    /// proof captured from a connection dialed at a *different* acceptor id (the id of a
    /// different endpoint on the same mesh, or of this same endpoint from an earlier run) must
    /// not pass this acceptor's own check: QUIC's own handshake ties the value to the connection
    /// it rode, and the check itself ties it to the acceptor it was made for.
    #[test]
    fn r2_a_connection_proof_made_for_a_different_acceptor_does_not_pass_this_ones_check() {
        let mesh = MeshId::from("a-mesh-id");
        let dialer = testing::endpoint_id(1);
        let acceptor_a = testing::endpoint_id(2);
        let acceptor_b = testing::endpoint_id(3);
        let proof_for_a =
            MeshProof::connection_proof(&mesh, None, dialer.as_bytes(), acceptor_a.as_bytes());

        let check_of_b = connection_proof_check(mesh, None, acceptor_b);
        let passes = check_of_b(dialer, &proof_for_a);
        println!("R2: a proof made for a different acceptor passes this one's check: {passes}");

        assert!(
            !passes,
            "a connection proof the dialer made for a different acceptor passed this \
             acceptor's own check"
        );
    }
}
