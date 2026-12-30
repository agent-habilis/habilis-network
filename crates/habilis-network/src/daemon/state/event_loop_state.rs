#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use super::TestDrop;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use super::TestHold;
use super::card_addresses::{self, CardAddresses};
use super::key_of_error::KeysNamed;
use super::peer_info_flood::PeerInfoFlood;
use super::visit::VisitFacts;
use super::{
    BeaconNote, ClaimReadings, DirectCounts, DirectState, Exposure, FrameOverheads, HealAnchor,
    HeardBook, HolderReading, IdleCounters, JoinAsk, KeyOfError, Latch, LinkLossPlan, MeshChunks,
    MeshSecrets, Overlay, PingRound, ProbeId, QuietBook, Reach, RendezvousFlag, RivalFlag,
    RosterEntry, RosterSnapshot, Standing, StateInit, Syncing, key_of_error, watchdog,
};
#[cfg(feature = "multihop")]
use super::{EarlyVector, ParkedLinkStates};
use crate::daemon::DoorLinks;
use crate::daemon::join_retry::JoinRetry;
use crate::daemon::probe_backoff::ProbeBackoff;
use crate::daemon::reassembly::{ReassemblyStore, ShardCache, ShardIngest};
use crate::daemon::setup::LiveCount;
use crate::daemon::takeover::Takeover;
use crate::transport::SendError;
#[cfg(all(unix, feature = "host"))]
use std::path::PathBuf;

#[cfg(feature = "host")]
use crate::daemon::keep_fresh::KeepFresh;
use crate::daemon::key_lock::KeyLock;
use crate::transport::UdpTransport;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[cfg(feature = "multihop")]
use iroh::RelayUrl;
use iroh::{EndpointAddr, EndpointId};

use super::own_run_gate::{OwnRunGate, own_run_gate};
use super::proof_exchange::ProofExchange;
use super::refusals::{Refusals, Refuser};
use crate::chunk_fetch::{ChunkServeBudget, Fetches};
#[cfg(feature = "host")]
use crate::daemon::state_file::StateFile;
use crate::gossip::NameRefusal;
use crate::gossip::digest_round::DigestRound;
use crate::gossip::outstanding_pulls::OutstandingPulls;
use crate::gossip::serve_budget::ServeBudget;
use crate::lifecycle::AliveClock;
use crate::lifecycle::heartbeat::QUIET_TTL;
use crate::lifecycle::suspend_ledger::SuspendLedger;
use crate::protocol::identity::{Identity, IdentityProof, verify_proof};
use crate::protocol::meshes::Mesh;
use crate::protocol::messages::{Authored, Message, NameHeld, Verified, WireFrame};
use crate::protocol::{AuthorKey, DedupKey, MeshId, Nickname, ShardGroup, SymmetricKey, UnixSecs};
use crate::util::bounded_fifo_set::BoundedFifoSet;
use crate::util::bounded_queue::BoundedQueue;
use crate::util::clock::Instant;
use crate::util::cooldown::Cooldown;
use crate::util::jitter::{self, JitterFraction, Spread};
use crate::util::js_number::JsUint;
use habilis_network_chunks::{Root, chunk_count};
use habilis_network_doc::{ChunkPointer, SliceError, SliceIngest, SliceLimits, SliceStore};
use habilis_network_protocol::ContentHash;
use habilis_network_protocol::digest::{DigestPage, DigestRoot};

use crate::util::tuning::{
    HOLDER_WORD, KNOWN_ENDPOINTS_CAP, LANE_WANTED, PENDING_OUTBOUND_CAP, QUIET_CAP,
    REASSEMBLED_GROUPS_CAP, RECLAIM_WINDOW, REGRAFT_AFTER, RELINK_COOLDOWN, SEEN_IDS_CAP, STARVED,
    UNSUPPORTED_VERSION_CAP, heal_interval,
};

use crate::gossip::lan;
use crate::protocol::crypto;
/// How far the re-graft after a link loss moves either way: 30 % of [`REGRAFT_AFTER`].
const REGRAFT_JITTER: JitterFraction = JitterFraction::new(0.3);

use crate::lookup;
use crate::lookup::AddressBook;
#[cfg(test)]
use crate::testing;
#[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
use crate::transport::redial;
#[cfg(feature = "multihop")]
use crate::transport::underlay_webrtc;
use crate::transport::webrtc::web_rtc_signal_acceptor;
use crate::transport::{graft_backoff, probe, proven_endpoints};
use crate::util::tuning;
use habilis_network_iroh_webrtc_transport::WebRtcHandle;
use tokio::sync::{mpsc, oneshot};

/// A run of live frames of one key, counted for a stamp that proves nothing alone: a stamp before
/// our join (`live_run`) or a stamp at or below the newest on record of a quiet peer (`step_back`). `last` is the stamp of the latest
/// frame that counted, `at` is when it arrived on our clock, and `count` is the number of frames
/// that counted. See `membership_update::note_live_run`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LiveRun {
    pub(crate) last: UnixSecs,
    pub(crate) at: Instant,
    pub(crate) count: u8,
}

/// The keys that said goodbye, in two bounded sets. Any key can sign a goodbye, so the goodbyes of
/// keys that were never peers of ours fill at the pace of the senders. They live apart from the
/// goodbyes of peers, or a flood of them would push the tombstone of a real leaver out of its set.
/// Same bound and same rule as `EventLoopState::quiet`.
#[derive(Debug)]
pub(crate) struct Goodbyes {
    peers: BoundedFifoSet<AuthorKey>,
    strangers: BoundedFifoSet<AuthorKey>,
}

impl Goodbyes {
    /// The keys held in both sets.
    pub(crate) fn len(&self) -> usize {
        self.peers.len() + self.strangers.len()
    }
}

/// How many keys have an endpoint retained in `refused_endpoints`. The map takes the address of any signed
/// `PeerInfo` whose key is not the holder of its nickname, and a member mints keys for free, so a flood of them
/// would fill it until the next sweep. The map holds refused keys only, not the roster, so its cap does not
/// follow the live roster, which can reach `QUIET_CAP` (1024). At the cap the oldest key goes and its endpoint
/// state with it.
pub(crate) const REFUSED_ENDPOINTS_CAP: usize = 256;

/// How many newcomers flood our `PeerInfo` on their own in one `RELINK_COOLDOWN` window.
const NEWCOMER_FLOODS_PER_WINDOW: u8 = 4;
/// The seal keys of unknown signers that wait for a join: 64 at most, and the oldest goes. A member
/// mints keys for free, so the number is small: a real join follows its `PeerInfo` within a second.
/// The cap does not follow `max_authors` on purpose. A mass join of more than 64 keys before their
/// `joined` frames drops the oldest key, and its peer has no seal key until its next `PeerInfo`: a
/// delay of one refresh period, not a leak.
pub(crate) const PENDING_SEAL_KEYS_CAP: usize = 64;
/// How long the seal key of an unknown signer waits for its join, as long as a pending slice.
pub(crate) const PENDING_SEAL_KEY_TTL: Duration = Duration::from_secs(90);
/// The released endpoints that wait for the teardown of the pool: 256 at most.
const TEARDOWN_PENDING_MAX: usize = 256;
/// The orphan endpoints: 1024 at most.
pub(crate) const ORPHANED_ENDPOINTS_MAX: usize = 1024;

impl Default for Goodbyes {
    fn default() -> Self {
        Self {
            peers: BoundedFifoSet::new(QUIET_CAP),
            strangers: BoundedFifoSet::new(QUIET_CAP),
        }
    }
}

/// The slice stores of the two shared-state channels, behind one type so that the store is changed
/// in one place. Each author writes its own slice; a slice is a signed frame.
#[derive(Debug)]
pub(crate) struct ChannelDocs {
    state: SliceStore,
    meta: SliceStore,
}

impl ChannelDocs {
    /// The store of `channel` for this session: its frame overhead, and the page overheads of the session and of the worst session
    /// of the mesh.
    fn store(channel: protocol::Channel, frame: usize, overheads: &FrameOverheads) -> SliceStore {
        SliceStore::new(channel, SliceLimits::default(), frame)
            .with_page_overhead(overheads.page)
            .with_worst_page_overhead(overheads.worst_page)
    }

    fn get(&self, channel: protocol::Channel) -> &SliceStore {
        match channel {
            protocol::Channel::State => &self.state,
            protocol::Channel::Meta => &self.meta,
            _ => unreachable!("a channel added later needs its own store"),
        }
    }

    fn get_mut(&mut self, channel: protocol::Channel) -> &mut SliceStore {
        match channel {
            protocol::Channel::State => &mut self.state,
            protocol::Channel::Meta => &mut self.meta,
            _ => unreachable!("a channel added later needs its own store"),
        }
    }

    /// The JSON view of `channel`: each author's slice under the lowercase hex of its key.
    pub(crate) fn to_json(&self, channel: protocol::Channel) -> serde_json::Value {
        serde_json::Value::Object(self.get(channel).view())
    }

    /// The JSON view of `channel` as the slices were signed: the value of a chunked slice is its pointer.
    pub(crate) fn to_raw_json(&self, channel: protocol::Channel) -> serde_json::Value {
        serde_json::Value::Object(self.get(channel).raw_view())
    }

    /// The value of the slice that `key` holds on `channel`, or an empty object.
    #[cfg(test)]
    pub(crate) fn own_value(
        &self,
        channel: protocol::Channel,
        key: &AuthorKey,
    ) -> serde_json::Map<String, serde_json::Value> {
        match self.get(channel).value(key) {
            Some(serde_json::Value::Object(map)) => map.clone(),
            _ => serde_json::Map::new(),
        }
    }

    /// The value of the slice that `key` holds on `channel`, borrowed, when it holds an object.
    pub(crate) fn own_value_ref(
        &self,
        channel: protocol::Channel,
        key: &AuthorKey,
    ) -> Option<&serde_json::Map<String, serde_json::Value>> {
        self.get(channel).value(key)?.as_object()
    }

    /// Makes the draft of the next write of the own slice `own` on `channel`.
    pub(crate) fn prepare_local(
        &mut self,
        channel: protocol::Channel,
        own: &AuthorKey,
        value: serde_json::Map<String, serde_json::Value>,
        now: Instant,
    ) -> Result<habilis_network_doc::LocalDraft, SliceError> {
        self.get_mut(channel).prepare_local(own, value, now)
    }

    /// Makes the draft of the next write of the own slice `own` on `channel` as a pointer to `value`, which the
    /// caller has chunked.
    pub(crate) fn prepare_pointer(
        &mut self,
        channel: protocol::Channel,
        own: &AuthorKey,
        pointer: ChunkPointer,
        value: serde_json::Map<String, serde_json::Value>,
        now: Instant,
    ) -> Result<habilis_network_doc::LocalDraft, SliceError> {
        self.get_mut(channel)
            .prepare_pointer(own, pointer, value, now)
    }

    /// Makes the draft of the farewell of `own` on `channel`: a tombstone, which spends no token.
    pub(crate) fn prepare_leave(
        &mut self,
        channel: protocol::Channel,
        own: &AuthorKey,
        now: Instant,
    ) -> Result<habilis_network_doc::LocalDraft, SliceError> {
        self.get_mut(channel).prepare_leave(own, now)
    }

    /// Keeps the signed frame of `draft` on `channel`, once the frame is built from the draft body.
    pub(crate) fn commit_local(
        &mut self,
        channel: protocol::Channel,
        draft: habilis_network_doc::LocalDraft,
        frame: &Verified,
        now: Instant,
    ) -> Result<(), SliceError> {
        self.get_mut(channel).commit_local(draft, frame, now)
    }

    /// Whether `key` is in the gone set of `channel`, for the tests that check a release does not forget.
    #[cfg(test)]
    pub(crate) fn is_gone(&self, channel: protocol::Channel, key: &AuthorKey) -> bool {
        self.get(channel).is_gone(key)
    }

    /// Whether a slice of any author, in either channel, names `root`. A member serves the chunks of such a root and
    /// of no other.
    pub(crate) fn names_root(&self, root: Root) -> bool {
        [protocol::Channel::State, protocol::Channel::Meta]
            .into_iter()
            .any(|channel| {
                self.get(channel)
                    .pointers()
                    .any(|pointer| pointer.root() == root)
            })
    }

    /// Keeps the fetched `value` of `pointer` with the slice of `key` on `channel`, and says whether it did.
    ///
    /// # Errors
    ///
    /// The value is not an object, or holds the reserved key.
    pub(crate) fn resolve_pointer(
        &mut self,
        channel: protocol::Channel,
        key: &AuthorKey,
        pointer: ChunkPointer,
        value: serde_json::Value,
    ) -> Result<bool, SliceError> {
        self.get_mut(channel).resolve_pointer(key, pointer, value)
    }

    /// The pointers that wait for their chunks, in both channels, with the channel and the author of each.
    pub(crate) fn unresolved(&self) -> Vec<(protocol::Channel, AuthorKey, ChunkPointer)> {
        let mut waiting = Vec::new();
        for channel in [protocol::Channel::State, protocol::Channel::Meta] {
            for (key, pointer) in self.get(channel).unresolved() {
                waiting.push((channel, key, pointer));
            }
        }
        waiting
    }

    /// Whether the held version of `key` on `channel` is a pointer that waits for its chunks.
    pub(crate) fn is_unresolved(&self, channel: protocol::Channel, key: &AuthorKey) -> bool {
        self.get(channel).is_unresolved(key)
    }

    /// The signed frame that `key` holds on `channel`.
    pub(crate) fn held_frame(
        &self,
        channel: protocol::Channel,
        key: &AuthorKey,
    ) -> Option<&Verified> {
        self.get(channel).frame(key)
    }

    /// The pointers of the chunked values that the slices of every author hold whole, in both channels.
    pub(crate) fn resolved_pointers(&self) -> impl Iterator<Item = ChunkPointer> + '_ {
        let in_channel = |channel| self.get(channel).resolved_pointers().copied();
        [protocol::Channel::State, protocol::Channel::Meta]
            .into_iter()
            .flat_map(in_channel)
    }

    /// The roots of the chunked values that the slices of every author hold whole, in both channels. A sweep of the
    /// chunk store keeps the chunks of these roots. A pointer that waits for its chunks is not one of them.
    pub(crate) fn resolved_roots(&self) -> impl Iterator<Item = Root> + '_ {
        let in_channel = |channel| {
            self.get(channel)
                .resolved_pointers()
                .map(ChunkPointer::root)
        };
        [protocol::Channel::State, protocol::Channel::Meta]
            .into_iter()
            .flat_map(in_channel)
    }

    /// The signed frame of the slice that `key` holds on `channel`, as a wire frame.
    pub(crate) fn own_frame(
        &self,
        channel: protocol::Channel,
        key: &AuthorKey,
    ) -> Option<WireFrame> {
        self.get(channel).frame(key)?.serialize().ok()
    }

    /// The plaintext body of the slice that `key` holds on `channel`, in the shape of a frame body. A
    /// chunked slice has the pointer as its value, as the signed frame has, so the body stays one frame long.
    pub(crate) fn plain_body(
        &self,
        channel: protocol::Channel,
        key: &AuthorKey,
    ) -> Option<protocol::MessageBody> {
        let store = self.get(channel);
        let value: serde_json::Value = match store.pointer(key) {
            Some(pointer) => pointer.to_value(),
            None => store.value(key)?.clone(),
        };
        let body = serde_json::json!({ "version": store.version(key)?, "value": value });
        protocol::MessageBody::try_new(&body.to_string()).ok()
    }

    /// Takes a signed slice frame of `channel` into the store.
    pub(crate) fn ingest(
        &mut self,
        channel: protocol::Channel,
        frame: &Verified,
        live: bool,
        now: Instant,
    ) -> SliceIngest {
        self.get_mut(channel).ingest(frame, live, now)
    }

    /// Holds a signed slice frame of `channel` for an author that is not in the roster yet.
    pub(crate) fn hold(
        &mut self,
        channel: protocol::Channel,
        frame: &Verified,
        now: Instant,
    ) -> Result<(), SliceError> {
        self.get_mut(channel).hold(frame, now)
    }

    /// Drops the slice of `key` on both channels, and puts the key in the gone set.
    pub(crate) fn forget(&mut self, key: &AuthorKey, now: Instant) {
        self.state.forget(key, now);
        self.meta.forget(key, now);
    }

    /// Moves the slice of `key` on both channels into the pending set.
    pub(crate) fn park(&mut self, key: &AuthorKey, now: Instant) {
        self.state.park(key, now);
        self.meta.park(key, now);
    }

    /// Drops the slice of `key` on both channels, and its pending frame. Unlike `forget`, the key is not gone.
    pub(crate) fn release(&mut self, key: &AuthorKey) {
        self.state.release(key);
        self.meta.release(key);
    }

    /// The digest of `channel`.
    pub(crate) fn digest(&self, channel: protocol::Channel) -> DigestRoot {
        self.get(channel).digest()
    }

    /// Whether `root` is the digest of `channel`.
    pub(crate) fn matches(&self, channel: protocol::Channel, root: &ContentHash) -> bool {
        self.get(channel).matches(root)
    }

    /// The keys that `page` lists and `channel` would take.
    pub(crate) fn wanted(&self, channel: protocol::Channel, page: &DigestPage) -> Vec<AuthorKey> {
        self.get(channel).wanted_from(page).collect()
    }

    /// The most pages that a digest of `channel` can have, from any member: a store has at most its author cap of keys, and the
    /// fewest rows that any session has are those of the longest nickname (the rows of a page depend on the nickname of its
    /// session), so a digest has `ceil(cap / fewest rows)` pages at most.
    pub(crate) fn max_pages(&self, channel: protocol::Channel) -> usize {
        self.get(channel).most_pages()
    }

    /// The number of keys that one pull of `channel` carries.
    pub(crate) fn pull_rows(&self, channel: protocol::Channel) -> usize {
        self.get(channel).page_rows()
    }

    /// The signed slice frames of `keys` that `channel` holds, at most one page of them.
    pub(crate) fn serve(&self, channel: protocol::Channel, keys: &[AuthorKey]) -> Vec<Verified> {
        self.get(channel).serve(keys).collect()
    }

    /// The page `index` of the digest of `channel`, when the page exists.
    pub(crate) fn page(&self, channel: protocol::Channel, index: usize) -> Option<DigestPage> {
        self.get(channel).page(index)
    }

    /// The keys that hold a slice on either channel.
    pub(crate) fn held_keys(&self) -> Vec<AuthorKey> {
        self.state
            .held_keys()
            .chain(self.meta.held_keys())
            .collect()
    }

    /// Expires the tombstones, the gone keys and the held frames of both channels at `now`.
    pub(crate) fn expire(&mut self, now: Instant) {
        self.state.expire(now);
        self.meta.expire(now);
    }

    /// Takes the held frame of `key` on `channel` out of the pending set.
    pub(crate) fn take_pending(
        &mut self,
        channel: protocol::Channel,
        key: &AuthorKey,
        now: Instant,
    ) -> Option<Verified> {
        self.get_mut(channel).take_pending(key, now)
    }
}

/// Why a lane session is wanted for a peer, and since when.
#[derive(Debug, Clone, Copy)]
struct LaneWant {
    since: Instant,
    /// Whether a send (or link-loss recovery) asked for the session, so it may evict at the
    /// ceiling. An unprompted pass (graft or routed-pair sweep) sets `false` and never downgrades
    /// `true`.
    demand: bool,
}

/// What the receive path remembers about frames it handled or refused. Each set is bounded.
#[derive(Debug)]
pub(crate) struct ReceiveMemory {
    /// Shard groups already reassembled and surfaced, keyed by their author as the store keys them:
    /// a group uuid is chosen by its author, so another author may reuse it. A body is surfaced once
    /// even if its shard is served again.
    pub(crate) reassembled_groups: BoundedFifoSet<(AuthorKey, ShardGroup)>,
    /// The protocol versions of frames that did not parse, each one named once in an error line.
    /// The set stops at [`UNSUPPORTED_VERSION_CAP`] and evicts nothing, so a sender that makes up
    /// versions cannot get a line for each frame.
    refused_versions: HashSet<String>,
    /// Whether the one line that says that many versions are unknown went out.
    many_versions_told: bool,
}

impl ReceiveMemory {
    /// The error line for a frame of a version that this build does not read, or nothing when the
    /// version was named already or the line for the versions past the cap went out.
    pub(crate) fn refused_version_line(&mut self, version: &str) -> Option<String> {
        if self.refused_versions.contains(version) {
            return None;
        }
        if self.refused_versions.len() < UNSUPPORTED_VERSION_CAP {
            self.refused_versions.insert(version.to_owned());
            return Some(format!(
                "A peer sent protocol version {version}, which this build does not read"
            ));
        }
        if self.many_versions_told {
            return None;
        }
        self.many_versions_told = true;
        Some("Peers sent many unknown versions; this build names the first ones only".to_owned())
    }
}

impl Default for ReceiveMemory {
    fn default() -> Self {
        Self {
            reassembled_groups: BoundedFifoSet::new(REASSEMBLED_GROUPS_CAP),
            refused_versions: HashSet::new(),
            many_versions_told: false,
        }
    }
}

/// What the lifecycle layer keeps about the clocks and the stamps of the peers, beyond
/// `peer_stamp`. Each map follows the roster in the sweep.
#[derive(Debug)]
pub(crate) struct ClockEvidence {
    /// The run of frames of a quiet peer that rise from a stamp below `peer_stamp`, which says
    /// that its clock stepped back. See `membership_update::note_step_back`.
    pub(crate) step_back: HashMap<AuthorKey, LiveRun>,
    /// The run of live frames of each peer whose stamps are behind our join, or behind the goodbye
    /// of an older run of its nickname. A backlog replay and a peer with a slow clock look the same
    /// in one frame. A run of frames of one key, each a time after the one before on both clocks
    /// and at the pace of our clock, shows that the peer sends now.
    pub(crate) live_run: HashMap<AuthorKey, LiveRun>,
    /// The stretches that the wall clock counted and the monotonic clock did not. See `SuspendLedger`.
    pub(crate) suspends: SuspendLedger<Instant>,
    /// The peers that left `quiet` after the quiet TTL. Their dial hint stays, because a peer that
    /// is silent for an hour and then sends again has no reason to send a `PeerInfo`: its links did
    /// not change. Bounded FIFO (cap `QUIET_CAP`), so the hints of one-shot nicknames cannot grow
    /// the map. The sweep drops the hint of the oldest entry that the cap pushes out.
    pub(crate) lapsed_quiet: BoundedFifoSet<AuthorKey>,
    /// The stamp of the newest frame that set the nickname of each key, on the clock of that key.
    /// It is the watermark of the nickname alone: a frame that proves no presence moves it too,
    /// and `peer_stamp` does not follow it.
    pub(crate) name_stamp: HashMap<AuthorKey, UnixSecs>,
}

impl Default for ClockEvidence {
    fn default() -> Self {
        Self {
            step_back: HashMap::new(),
            live_run: HashMap::new(),
            suspends: SuspendLedger::default(),
            lapsed_quiet: BoundedFifoSet::new(QUIET_CAP),
            name_stamp: HashMap::new(),
        }
    }
}

use crate::{beacon, gossip, protocol, transport};
/// All mutable state owned by the event loop.
///
/// Grouped into a single struct so handlers and timer ticks can take
/// `&mut EventLoopState` instead of each borrowing half a dozen
/// independent locals.
///
/// The peer-tracking fields are deliberately one-per-layer (see the
/// Concept Glossary in AGENTS.md): `linked_endpoints` (transport),
/// `peers` (membership roster), `surfaced` (presentation gate),
/// `quiet` (heartbeat-evicted). Never conflate them — they are keyed
/// differently (node id vs nickname) and have different lifetimes.
///
/// # Examples
///
/// The event loop state is the state that the node keeps between events. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::embed::EventLoopState;
///
/// # fn demo(state: &EventLoopState) {
/// let _ = state;
/// # }
/// ```
#[derive(Debug)]
pub struct EventLoopState {
    /// Transport layer: the **live** gossip neighbor links, written only
    /// by `NeighborUp`/`NeighborDown` (a received `PeerInfo` is a dial
    /// hint, not a link). Link *truth* matters: the silent-partition WARN
    /// and the healer's re-bridge gate read this set, and an optimistic
    /// entry for a link that never formed has no `NeighborDown` to remove
    /// it — a permanent ghost that suppressed both (the 2026-06-12
    /// roster-collapse). Bounded by `HyParView`'s `active_view_capacity`.
    /// Distinct from `peers` — links are asymmetric and node-id
    /// keyed; the roster is symmetric and nickname keyed.
    pub(crate) linked_endpoints: HashSet<EndpointId>,
    /// Links, the rendezvous among them, that a new gossip subscription has not named yet. They
    /// still count as linked. The next heal tick takes down those that stay.
    pub(crate) unconfirmed_links: HashSet<EndpointId>,
    /// Endpoints whose dial hint the sweep pruned while they still had a link. The state of such
    /// an endpoint stays for the regraft that follows the link loss. A later sweep drops it once
    /// the link is gone and no nickname binds the endpoint. Bounded by `linked_endpoints`: an entry
    /// leaves at the first sweep that sees no link.
    pub(crate) orphaned_endpoints: BoundedFifoSet<EndpointId>,
    /// Endpoints whose peer sent a confirmed goodbye (`Left` / `Replaced`) while their gossip link
    /// was still draining (`LEFT_PROPAGATION`). When `NeighborDown` lands, these endpoints finish
    /// teardown and call `leave_peers` immediately rather than waiting for the 60s sweep tick.
    pub(crate) departed_endpoints: BoundedFifoSet<EndpointId>,
    /// When `linked_endpoints` last became empty, `None` while it holds a link. The census warns
    /// of a silent partition only when this gap outlasts a heal: see
    /// [`Self::silent_partition_due`].
    zero_links_since: Option<Instant>,
    /// Whether each known peer's data path is direct or relay-only: the
    /// `conn_path` snapshot `NeighborUp` logs, or a probe verdict. Keyed like
    /// `peer_endpoints` and pruned with it (`forget_peer_endpoint`), not on
    /// `NeighborDown`: the verdict describes the pooled connection, which
    /// outlives the gossip link. Feeds the census and the roster; when the
    /// relay is lookup only it is also what the send lanes consult before
    /// carrying payload.
    pub(crate) direct: HashMap<EndpointId, DirectState>,
    /// The number of the last direct-path probe that started, see [`Self::start_probe`].
    last_probe: ProbeId,
    /// Mirrors `TransportPolicy::relay`, set once at loop start.
    pub(crate) relay_transport: transport::PayloadPath,
    /// Where a direct-path probe reports its verdict; the loop's receiver
    /// grafts on it (`transport::probe::on_outcome`). A detached sender until
    /// the real loop installs its channel.
    pub(crate) direct_proven: mpsc::UnboundedSender<probe::DirectOutcome>,
    /// Where a path watcher reports a change of the selected path to a peer
    /// the race covers (`transport::probe::on_path_change`).
    pub(crate) path_changes: mpsc::UnboundedSender<probe::PathChange>,
    /// Where a directed send says that it starts, by the endpoint of its addressee. The send
    /// paths hold only a shared reference to the state, so this is how they reach the loop: the
    /// loop proves the pair or asks for its lane session (`gossip::directed_send_started`). A
    /// detached sender until the real loop installs its channel. A send on a closed channel is
    /// ignored: only a stopping loop closes it, and then nobody is left to ask.
    pub(crate) send_started: mpsc::UnboundedSender<EndpointId>,
    /// How many messages of directed sends the loop has handled. A test reads it to show that the
    /// channel is wired in a real node and that the select arm calls the function.
    pub(crate) sends_started_handled: u64,
    /// The pooled connection that the path watcher of each watched peer follows, and the selected path
    /// that it reported last.
    pub(crate) path_watches: probe::PathWatches,
    /// The multihop route that was last dialed for each pair on the relay, so that a route that
    /// arrives between two alive ticks is dialed once, and a route that was dialed is not dialed
    /// again by a link-state event (the alive tick dials it as the backstop).
    pub(crate) route_dialed: HashMap<EndpointId, iroh::TransportAddr>,
    /// Re-bridge memory: every peer `EndpointId` we've ever linked to,
    /// kept *across* `NeighborDown` (unlike `linked_endpoints`). When a
    /// node loses all links because the rendezvous/relay is unreachable,
    /// the healer re-dials these directly — iroh still holds their cached
    /// addresses — so the re-bridge does not depend on the rendezvous.
    /// Bounded FIFO (cap `KNOWN_ENDPOINTS_CAP`) so it can't grow without limit.
    pub(crate) known_endpoints: BoundedFifoSet<EndpointId>,
    /// The endpoint each signing key proved in its `PeerInfo`: the only
    /// point-to-point target a backfill answer may take, since a
    /// nickname is a label any signer can claim.
    pub(crate) proven_endpoints: proven_endpoints::ProvenEndpoints,
    /// Our own `PeerInfo` proof, made once: it is the same for the session.
    pub(crate) peer_info_proof: Option<String>,
    /// Per-endpoint re-link throttle: caps re-dialing a peer
    /// learned via `PeerInfo` to once per window. Tracked *across*
    /// `NeighborDown` (unlike `linked_endpoints`), so a flapping/unstable peer
    /// is re-linked at most once per `RELINK_COOLDOWN` — the choke that
    /// stops one bad node's flap from amplifying into a mesh-wide connection
    /// storm. Bounded by construction (see [`Cooldown`]).
    pub(crate) relink: Cooldown<EndpointId>,
    /// The last flood of our `PeerInfo`, whatever triggered it. Stamped by
    /// `broadcast_peer_info`; read by the `joined` and `NeighborUp` re-flood gates and by the
    /// periodic refresh.
    pub(crate) peerinfo_flood: Option<PeerInfoFlood>,
    /// The floods that newcomers made in the current window, and when the window began. A newcomer is owed our
    /// address at once, but a member that mints keys would make every member flood once for each key, so a window
    /// holds a few of them (`NEWCOMER_FLOODS_PER_WINDOW`) and the rest are paid together at its end.
    newcomer_floods: Option<(Instant, u8)>,
    /// The latches that this member has set and not yet cleared, see [`Latch`].
    pub(crate) latches: BTreeSet<Latch>,
    /// The address our last `PeerInfo` carried. `None` until the first flood.
    /// Stamped by `broadcast_peer_info`; read by `address_flood_due`.
    pub(crate) last_flooded_addr: Option<EndpointAddr>,
    /// How many `PeerInfo` frames this session sent. The number goes into the frame, so that a receiver knows
    /// the last one.
    pub(crate) peer_infos_sent: u32,
    /// Tests only: the closes of direct connections and the reconnects soon after.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub(crate) redials: redial::Redials,
    /// Since when this node holds fewer than G peers. Cleared as soon as it holds G. See
    /// `note_link_count`.
    pub(crate) below_target_since: Option<Instant>,
    /// How many peers short of G this node was at the last `note_link_count`.
    pub(crate) links_short: usize,
    /// The G of the last `note_link_count`, so that a link transition can refresh the count.
    link_cap: Option<usize>,
    /// The last graft that fell back to a `Join` for a starved node, and the peer that it went to. The stamp
    /// is cleared when that peer closes the dial as relay-only, because a `Join` that reached nobody causes no
    /// churn and must not cost the node its next one.
    pub(crate) join_ask: JoinAsk<Instant, EndpointId>,
    /// The peers that refused a `Neighbor` request, and the wait before they are asked again.
    pub(crate) graft_backoff: graft_backoff::GraftBackoff,
    /// The lane peers that a frame or unprompted pass wants a session for, and since when. Such a
    /// peer is offered a session although nothing was sent over a connection yet.
    lane_wanted: HashMap<EndpointId, LaneWant>,
    /// The proven peers whose gossip link went down, with the time of their quick re-graft.
    regraft_at: HashMap<EndpointId, Instant>,
    /// Tests only: the one inbound frame to drop before the app reads it, as a full queue between
    /// the gossip layer and the loop does. The gossip layer has counted it as delivered.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub(crate) test_drop: Option<TestDrop>,
    /// Tests only: how many frames the hook dropped.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub(crate) test_drops_fired: u32,
    /// Membership layer: the peer roster. Set of the author keys of
    /// other peers, feeding the state file's `peer_count`
    /// (`peers.len() + 1`). Excludes self. Driven by
    /// `joined`/`left` presence messages (they reach every peer
    /// via gossip; `NeighborUp`/`PeerInfo` are asymmetric for
    /// bootstrap links), by implicit heartbeats from any received
    /// message (self-heal for a missed Joined), and by the sweeper's
    /// eviction of peers gone silent past `ALIVE_TIMEOUT`.
    pub(crate) peers: HashSet<AuthorKey>,
    /// Implicit-heartbeat tracker: author key -> last time we heard
    /// anything from that peer. Drives sweep-based eviction.
    pub(crate) heard: HeardBook,
    /// The nickname that each key of the roster last used. The roster is keyed by author key: a
    /// nickname is a label, and two live keys can hold one, so each key is a peer of its own. A key
    /// that is neither a peer, quiet nor lapsed drops its entry in the sweep.
    pub(crate) names: HashMap<AuthorKey, Nickname>,
    /// The key whose `PeerInfo` made each dial hint of `peer_endpoints`. A directed send by
    /// nickname goes to the hint of the last `PeerInfo` under that nickname, whatever key sent it;
    /// the hint leaves with that key, when the key is no longer a peer, quiet or lapsed.
    pub(crate) hint_owner: HashMap<Nickname, AuthorKey>,
    /// The endpoint of a `PeerInfo` that bound no dial hint, because another live key holds the
    /// nickname of its signer. It waits here: the signer takes the nickname over when the other
    /// key leaves, and the sweep releases the endpoint of a signer that left the roster.
    pub(crate) refused_endpoints: HashMap<AuthorKey, EndpointAddr>,
    /// The x25519 key that each known key published in its signed `PeerInfo`. A directed body for
    /// the key is sealed to it. The map holds a key that is a peer, quiet or named, so the roster
    /// bounds it. The key leaves with `forget_key`. When the sweep takes a key off the roster, its
    /// seal key moves to `pending_seal_keys`.
    pub(crate) seal_keys: HashMap<AuthorKey, x25519_dalek::PublicKey>,
    /// The seal key of a signer that is not in the roster, with the time that it came here, oldest
    /// first: a `PeerInfo` came before the `joined` frame of its key, or the sweep took the key off
    /// the roster. The next `PeerInfo` is a refresh period away. The key waits here for the join of
    /// its signer, `PENDING_SEAL_KEYS_CAP` at most, and a key older than `PENDING_SEAL_KEY_TTL` is
    /// dropped when a join looks for its key.
    /// With no join, a stale key stays until the cap pushes it out: the memory is bounded by the cap.
    pending_seal_keys: VecDeque<(AuthorKey, x25519_dalek::PublicKey, Instant)>,
    /// The keys of `refused_endpoints`, oldest first, at most the cap. A key that leaves the map leaves
    /// this set too, so the two hold the same keys and a key has one place, the newest.
    refused_keys: BoundedFifoSet<AuthorKey>,
    /// The newest stamp that we heard from each peer in a frame that proved it was alive, on the
    /// clock of that peer. A quiet peer returns only on a frame stamped after it: two stamps of
    /// one clock compare at any skew between that clock and ours.
    pub(crate) peer_stamp: HashMap<AuthorKey, UnixSecs>,
    /// The records of the stamps of the peers beyond `peer_stamp`: the step back of a clock, the
    /// live frames stamped before our join, and the goodbyes.
    pub(crate) clock_evidence: ClockEvidence,
    /// Bridge from membership back to transport: nickname -> the endpoint id
    /// that nickname last self-advertised in a signed `PeerInfo`. That
    /// signature is the only thing tying a nickname to an endpoint (the
    /// signing key is deliberately not the transport key), so this is the one
    /// place the roster can tell whether a peer is a live link.
    /// This is a store of hints, not the member list: a nickname holds one hint, and two live keys
    /// can share it. The transport plane reads the members through [`Self::member_addresses`].
    /// Last-writer-wins (a restart re-advertises a new endpoint under the same
    /// name). Pruned with `peers`, so it stays bounded by the roster.
    /// Feeds only the derived `reach` boolean in `roster_snapshot` — the node
    /// id never leaves this layer.
    pub(crate) peer_endpoints: HashMap<Nickname, EndpointAddr>,
    /// The mesh's rendezvous endpoint id, once known. Paired with
    /// `rendezvous_linked` so `reach_of` can count the rendezvous link as a
    /// live link to the beacon: the beacon gossips *as* the rendezvous, so a
    /// joiner's only link to it is that pseudo-node link (kept out of
    /// `linked_endpoints` by design). `None` until the loop learns it.
    pub(crate) rendezvous_id: Option<EndpointId>,
    /// The newcomers that wait for this node's own slices, with the time each one was owed them.
    pub(crate) owed_backfill: HashMap<AuthorKey, Instant>,
    /// Heartbeat layer: peers we've evicted as quiet (silent
    /// past `ALIVE_TIMEOUT`) but who may still reappear. Any
    /// message from a nickname in this set triggers a symmetric
    /// `peer_return` event and re-inclusion in `peers`. Bounded FIFO
    /// (cap `QUIET_CAP`): drained on return, so without the cap a churn /
    /// sybil stream of one-shot nicknames would grow it without bound.
    pub(crate) quiet: BoundedFifoSet<AuthorKey>,
    /// Recency companion to `quiet`: author key -> the `last_seen` instant a
    /// quiet peer had when it was evicted, so `roster_snapshot` can still
    /// report how long ago it was last heard (the eviction drops its
    /// `last_seen` entry). Pruned to `quiet`'s membership on every sweep, so
    /// it stays bounded by `QUIET_CAP`; `roster_snapshot` only reads it for
    /// peers currently in `quiet`, so a stale entry never surfaces.
    pub(crate) quiet_since: QuietBook,
    /// The keys that said goodbye. A key is minted per run, so a key that left never speaks again:
    /// anything it signs afterwards is a replay, whatever its timestamp says. Keyed on the key
    /// and not on the nickname, which another run may take.
    ///
    /// Bounded like `quiet`, by the same rule: keys are free, so an unbounded set is
    /// a memory leak under churn. The bound is a second layer, not the first: a replay of a
    /// frame this node still holds is dropped by [`Self::mark_seen`] before membership sees it,
    /// whatever this set holds. What the bound gives up is narrow: a frame of a key that left
    /// more than `QUIET_CAP` departures ago, that this node never held, counts as an arrival
    /// until its author goes quiet.
    pub(crate) left_keys: Goodbyes,
    /// Presentation layer: peers for whom we have *surfaced* an
    /// arrival (synthetic `joined`, real `Presence::Joined`, or
    /// `peer_return`). Gates departure surfacing so a peer whose
    /// join we never showed never produces a `went quiet` / `has left`
    /// line — keeps the join-horizon view symmetric. The roster (`peers`)
    /// stays complete for the backfill and membership; the shown peers
    /// govern what the operator/agent is shown: the rows of the roster
    /// snapshot hold the shown peers and the quiet peers, and
    /// `member_count` counts only the shown peers. A peer that came back from quiet with
    /// frames stamped before our join is held back, and shown as returned when a frame shows it.
    pub(crate) exposure: Exposure,
    /// Deadline clock for `Alive` keepalives, updated solely by `MeshSender::broadcast` after an
    /// own-signed undirected live broadcast succeeds.
    pub(crate) alive_clock: AliveClock,
    /// Wall-clock unix seconds when this daemon started — its join
    /// instant. The node still receives & relays older messages
    /// (the backfill keeps the mesh's set uniform), but messages
    /// stamped before this are never *surfaced* (printed / `poll` /
    /// `fetch` / library API): the operator/agent view starts at join.
    pub(crate) joined_at: UnixSecs,
    /// The steps this member has reached on its way into the mesh.
    pub(crate) standing: BTreeSet<Standing>,
    /// Whether the overlay carries traffic: never meshed, meshed, or degraded by a fault.
    pub(crate) overlay: Overlay,
    /// The rendezvous facts this node holds, see [`RendezvousFlag`].
    pub(crate) rendezvous_flags: BTreeSet<RendezvousFlag>,
    /// What the readings of the public rendezvous said about its beacon.
    pub(crate) holder_reading: HolderReading,
    /// When a node that let go of the rendezvous on purpose wants it again, although it holds
    /// links enough: one period after the release, plus a share from its id. A mesh that split
    /// into islands, each with links enough, has no other reason to visit the rendezvous, which
    /// is the one place where the islands meet. The heal tick pays it as an owed return and sets
    /// the next one a period later ([`Self::pay_periodic_return`]); a link that comes back clears
    /// it, and the next release sets it again.
    pub(crate) rendezvous_return_due: Option<Instant>,
    /// A return to the rendezvous is owed, until this instant, although this
    /// node holds enough links to others. Set when a silent roster peer is
    /// swept on a node that is not linked to it (a partition may have split the
    /// mesh into islands, and the rendezvous is where they meet again) and on a
    /// resume edge (every link is stale). It ends when the link comes back, or
    /// at the deadline: an owed return is a debt with an end.
    pub(crate) rendezvous_comeback_until: Option<Instant>,
    /// A node that came back to the rendezvous does not let go before this
    /// instant, so that the beacon can introduce it to the other island.
    pub(crate) rendezvous_dwell_until: Option<Instant>,
    /// The notes this member keeps about its own beacon claim.
    pub(crate) beacon_notes: BTreeSet<BeaconNote>,
    /// The members that said in their `PeerInfo` that they hold the rendezvous, by the signing
    /// key and the endpoint that key proved. A `PeerInfo` of the same signer without the flag,
    /// or the roster removal of the member, takes it out again. While the word of one of them counts
    /// ([`Self::rival_holder_known`]) and we do not hold the rendezvous, we do not probe to claim it.
    pub(crate) rival_holders: HashMap<AuthorKey, EndpointId>,
    /// The claim of the public rendezvous that this member works towards.
    pub(crate) takeover: Takeover,
    /// How many links to other members make this node release the rendezvous.
    /// A field, not a constant, so a test can set it.
    pub(crate) rendezvous_release_links: usize,
    /// The wait between two rival probes started on the heal tick; see `ProbeBackoff`.
    pub(crate) probe_backoff: ProbeBackoff,
    /// Whether this node runs IP transports (`TransportOpts::ip`, and never
    /// on wasm). The local half of every `WebRTC` lane decision — read from
    /// here, not from the endpoint address, which is empty whenever the relay
    /// link is down.
    pub(crate) local_udp_transport: UdpTransport,
    /// The unicast (point-to-point) connection pool: dials + reuses a QUIC
    /// connection to each addressable peer so a directed message goes
    /// p2p instead of flooding the gossip mesh. Interior-mutable (Arc), so the
    /// send helpers reach it through `&EventLoopState`. `new` installs a
    /// detached pool; the real loop replaces it with an endpoint-backed one.
    /// Independent of `linked_endpoints` by design (unicast can reach a
    /// non-neighbor). See [`crate::transport`].
    pub(crate) unicast_pool: transport::UnicastPool,
    /// The multi-hop transport handle, when the mesh policy registered it
    /// on the peer endpoint. Owns the routing table (fed from received
    /// `LinkState` frames) and the underlay endpoint. `None` when multihop is off
    /// or on a non-peer (beacon/rendezvous) endpoint. See
    /// [`habilis_network_iroh_multihop_transport`].
    #[cfg(feature = "multihop")]
    pub(crate) multihop: Option<habilis_network_iroh_multihop_transport::MultihopHandle>,
    /// The `WebRTC` leg of the multihop underlay: its handle, admission table and
    /// endpoint. `None` when multihop is off. See
    /// [`crate::transport::underlay_webrtc`].
    #[cfg(feature = "multihop")]
    pub(crate) underlay_webrtc: Option<underlay_webrtc::UnderlayWebRtc>,
    /// The link vectors whose author has no endpoint bound in the roster yet, until the binding
    /// is written (see `bind_peer_endpoint`).
    #[cfg(feature = "multihop")]
    pub(crate) parked_link_states: ParkedLinkStates,
    /// The links that this node advertised in its last link vector, whichever arm sent it. A link
    /// that comes up sends a vector only when the set is another one, so that a link that flaps
    /// does not cause a broadcast per flap, and a second link that comes up 100 ms after the
    /// first is not held back until the tick. See `event_loop::linkstate_now`.
    #[cfg(feature = "multihop")]
    pub(crate) last_advertised: Option<Vec<(EndpointId, u32)>>,
    /// The relays of the underlay that the last vector named.
    #[cfg(feature = "multihop")]
    pub(crate) last_advertised_relays: Vec<RelayUrl>,
    /// The pace of the vectors that a change of the links sends between two ticks. See
    /// `event_loop::linkstate_now`.
    #[cfg(feature = "multihop")]
    pub(crate) early_vector: EarlyVector,
    /// The holds that a test places on this node, see [`TestHold`].
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub(crate) test_holds: BTreeSet<TestHold>,
    /// What this node knows of the busy rungs of a private ladder, and the probe tasks that find
    /// out more. The claim walk and the check of the lower rungs read it and never wait.
    pub(crate) rungs: beacon::RungWatch,
    /// What this node already asked of the members it heard on the LAN.
    pub(crate) lan_grafts: lan::LanGrafts,
    /// The `WebRTC` transport handle, when one is registered on this peer's
    /// endpoint. Portable — it is the browser's only direct path, and an
    /// opportunistic extra one for a native peer. `None` on the beacon.
    pub(crate) webrtc: Option<WebRtcHandle>,
    /// Who may start a JSEP round, and how many may run at once.
    ///
    /// `has_session` only flips at *attach*, so without an in-flight record a
    /// membership event and a `PeerInfo` of the same peer both start a
    /// negotiation with the same peer, and the loser fails on duplicate attach
    /// after paying a full gathering budget.
    ///
    /// Shared with the signal *acceptor* on the Router, not owned by the loop,
    /// so the direct-peer ceiling is one number for this node rather than one
    /// per role. See [`crate::transport::SignalAdmission`].
    pub(crate) webrtc_admission: transport::SignalAdmission,
    /// The nudge dials of the offer pass that run now.
    pub(crate) nudges: transport::webrtc::nudge_gate::NudgeGate,
    /// The address book of the member endpoint (`lookup::address_book`): what a dial by id reads.
    /// [`Self::register_addresses`] writes the entry of a member.
    pub(crate) address_book: AddressBook,
    /// The addresses that each endpoint gave in its `PeerInfo` frames. An entry goes with the entry of
    /// the address book.
    pub(crate) card_addresses: HashMap<EndpointId, CardAddresses>,
    /// How far ICE may reach when this peer gathers candidates. Host-only on a
    /// loopback mesh, which promises to make no external network call —
    /// `IceConfig::default()` would query two public STUN servers.
    pub(crate) webrtc_ice: transport::IceProfile,
    /// When `Some(deadline)` and not yet elapsed, the event loop runs
    /// a fast `beacon::ensure` burst (event-driven failover). Armed by
    /// `arm_reclaim`, mostly on `NeighborDown` — the beacon may have just
    /// died — so a survivor claims the freed rendezvous port in ~1s rather
    /// than waiting for the next 15s heal tick.
    pub(crate) reclaim_until: Option<Instant>,
    /// Until this instant the reclaim ticker re-grafts the rendezvous and walks no claim: the
    /// window of a wake, see [`Self::arm_after_wake`].
    pub(crate) wake_until: Option<Instant>,
    /// When the heal tick last ran. An older one than the wake of the process says that the wake is not handled yet.
    pub(crate) heal_anchor: HealAnchor,
    /// The tries of a member that never linked, see [`JoinRetry`].
    pub(crate) join_retry: JoinRetry,
    /// When the holder of the beacon next asks who serves the rendezvous on its own rung (`None`
    /// while it holds nothing, or when the probe does not apply to it).
    pub(crate) next_holder_probe: Option<Instant>,
    /// What the asks before a claim read.
    pub(crate) claim_readings: ClaimReadings,
    /// The asks of the holder on the later rungs of the relay ladder.
    pub(crate) later_rungs: beacon::LaterRungs,
    /// The claim that waits after an answer of a door, and the `Join`s of the knocks. It does not
    /// end with a beacon, as `later_rungs` does.
    pub(crate) door_links: DoorLinks,
    /// When a flag or a sign last brought the next ask forward ([`Self::bring_ask_to_now`]).
    pub(crate) ask_hurried_at: Option<Instant>,
    /// When the member last said that every rung of its ladder is held by another process.
    pub(crate) no_rung_noted_at: Option<Instant>,
    /// The close of the beacon that a yield or a rehome just shed: when it resolves the loop
    /// re-probes the id at once, instead of at the next reclaim tick. `None` when no shed runs.
    pub(crate) beacon_closing: Option<oneshot::Receiver<()>>,
    /// The closes of the doors of the beacons that were shed. Nothing but the end of the run waits
    /// for them.
    pub(crate) doors_closing: Vec<oneshot::Receiver<()>>,
    /// Recently-seen message ids, for duplicate suppression. Gossip
    /// (GRAFT/repair, topology churn, our own re-broadcasts, the rendezvous
    /// double-path) can deliver the same message twice; `mark_seen` drops the
    /// repeat before it reaches the inbound push channel / agent. Bounded
    /// (`SEEN_IDS_CAP`).
    pub(crate) seen: BoundedFifoSet<DedupKey>,
    /// User messages sent before we had a real-peer link (no gossip
    /// path yet — a bare `broadcast` would be a lost one-shot). Drained in
    /// FIFO order once `meshed` flips, each routed through the send decision;
    /// the parsed frame rides beside its wire bytes so the flush never
    /// re-parses what this node just serialized. A bounded FIFO queue (cap
    /// `PENDING_OUTBOUND_CAP`) so the backlog can't grow without limit.
    pub(crate) pending_outbound: BoundedQueue<(Verified, WireFrame)>,
    #[cfg(feature = "host")]
    pub(crate) state_file: Option<StateFile>,
    /// The files of this run that the state refresh keeps fresh. Empty until the run hands them over.
    #[cfg(feature = "host")]
    pub(crate) keep_fresh: KeepFresh,
    /// The lock on the member key of this start, held as long as this node runs. Its state file
    /// holds it too (see [`state_file_holding_the_key_lock`]).
    #[expect(dead_code, reason = "held for the lock it carries, never read")]
    // shared with the loop state's state file, which holds the same lock
    key_lock: Option<Arc<KeyLock>>,
    /// The state path of the member key and the run counter of this start.
    #[cfg(all(unix, feature = "host"))]
    pub(crate) keys_state: Option<PathBuf>,
    /// When advertising (`create --advertise`), the directory's
    /// re-broadcast task reads the live peer count from here.
    /// Mirrors `peer_count` (`peers.len() + 1`), refreshed
    /// alongside every `write_peer_count`. `None` for the common
    /// non-advertising case (no shared counter to maintain).
    pub(crate) live_count: Option<LiveCount>,
    /// What the receive path remembers about frames it handled or refused, each in a bounded set.
    pub(crate) receive_memory: ReceiveMemory,
    /// Partial multipart bodies buffering toward reassembly — dedicated and
    /// byte-budgeted, decoupled from the seen set so its eviction can never
    /// break reassembly. Swept for stale groups on the prune tick.
    pub(crate) reassembly: ReassemblyStore,
    /// Serialized frames of our recent big outbound shard groups —
    /// the only re-serve source for peers' `shard/repair` requests.
    pub(crate) shard_cache: ShardCache,
    /// The shared documents of the `state` and `meta` channels.
    pub(crate) docs: ChannelDocs,
    /// The chunks of the values that are too large for a slice, held for this run.
    pub(crate) chunks: MeshChunks,
    /// This member's signing identity (Ed25519). Shared with the
    /// send path so messages we author are signed before broadcast.
    /// The public key is the durable identity; the nickname is a
    /// non-unique display label.
    pub(crate) identity: Arc<Identity>,
    /// The endpoint that the unicast frame being handled arrived on, while it is handled. Set only
    /// around the handling of a unicast frame, so a proof answer can go back on the same connection.
    pub(crate) unicast_arrival: Option<EndpointId>,
    /// The chunk answers that this node gave in the current window.
    pub(crate) chunk_budget: ChunkServeBudget,
    /// The fetches of the values that the pointers of other members name.
    pub(crate) fetches: Fetches,
    /// The slice pulls that wait for an answer, by holder, channel and author.
    pub(crate) outstanding_pulls: OutstandingPulls,
    /// The digests that differ from ours, until their pages are read.
    pub(crate) digest_round: DigestRound,
    /// The author whose State and Meta frames this node drops after the dedup gate, for the loss tests.
    #[cfg(feature = "iroh-test-utils")]
    pub(crate) drop_slices_from: Option<AuthorKey>,
    /// The author whose Left this node drops after the dedup gate, for the farewell tests.
    #[cfg(feature = "iroh-test-utils")]
    pub(crate) drop_left_from: Option<AuthorKey>,
    /// The answers that this node gives to slice pulls and page requests, per window.
    pub(crate) serve_budget: ServeBudget,
    /// The released endpoints that wait for the teardown of the pool: `TEARDOWN_PENDING_MAX` at most.
    teardown_pending: BoundedFifoSet<EndpointId>,
    /// The identity proofs of the sessions this node verified, and the sessions it asked for one.
    /// Bounded by `QUIET_CAP`: a full book drops its oldest dead session, and refuses a new proof
    /// when every held session is live.
    pub(crate) proofs: ProofExchange,
    pub(crate) refusals: Refusals,
    /// The proof answer of this run that goes by unicast, signed once: each such asker gets this same frame.
    own_answer: Option<Verified>,
    /// The proof requests that this node signed, to show that a path-less ask signs none.
    #[cfg(test)]
    pub(crate) proof_requests_signed: AtomicU64,
    /// For each proof request that was sent: the dial address that the pool remembered for its endpoint.
    #[cfg(test)]
    pub(crate) ask_dial_addrs: Vec<Option<EndpointAddr>>,
    /// The run number of this start, which the proof of this session names.
    run: u64,
    /// The newest run of our own member that this node has reported as superseding it.
    newest_own_run_seen: u64,
    /// The key that survives a restart. It signs the proof of this session and nothing else.
    pub(crate) member_identity: Option<Arc<Identity>>,
    /// When the last *verified* inbound gossip message arrived — the
    /// starvation watchdog's signal. Keyed on messages, not neighbor
    /// events: the roster-collapse showed links can look alive (or flap)
    /// while no traffic flows, and traffic is what membership feeds on.
    pub(crate) last_inbound_at: Instant,
    /// When the watchdog last ran a starvation recovery, if ever.
    /// Paired with `recovery_trips` to back off repeated attempts so a
    /// legitimately-last-survivor node settles into a sparse retry
    /// instead of warning every threshold period.
    pub(crate) last_recovery_at: Option<Instant>,
    /// Consecutive starvation recoveries without any inbound in between
    /// (drives the backoff; reset by `note_inbound`).
    pub(crate) recovery_trips: u32,
    /// Active ping round, if one is in flight. Armed by the
    /// `Ping` IPC command, filled by inbound `Pong`s, and finalized
    /// into a `ping_report` when its `deadline` elapses. One at a time:
    /// a fresh ping replaces any in-flight round. Boxed to keep the
    /// rarely-set round off the hot event-loop future's stack size.
    pub(crate) ping_round: Option<Box<PingRound>>,
    /// The raw mesh password when the mesh is password-protected (`None`
    /// otherwise). Handed to the blob server on its first offload so every
    /// blob ticket inherits the same password — a scraped ticket then can't be
    /// redeemed without it. Kept out of logs (`Password` redacts its `Debug`).
    pub(crate) mesh_password: Option<crypto::Password>,
    /// The invite-only **creator's** mesh (secrets and all), retained so the
    /// `invite` IPC command can mint. `Some` only on the creator; set from
    /// `EventLoopConfig` after construction, so `new` defaults it to `None`
    /// and the many test call sites need no new argument.
    pub(crate) mint_mesh: Option<Mesh>,
    /// Symmetric key for broadcast-chat app bodies on a passworded
    /// mesh, `derive_secret(mesh_key, "broadcast")` — domain-separated from
    /// the state/meta doc keys. `None` ⇒ chat stays plaintext. Wiped on drop.
    pub(crate) broadcast_key: Option<SymmetricKey>,
    /// Where the event loop's wakeups went since the last census.
    pub(crate) idle: IdleCounters,
}

/// The state file of this start, holding the lock on the member key: the cleanup of that file
/// deletes the member key and the run counter, so the lock has to outlive the cleanup (see
/// [`StateFile::key_lock`]).
#[cfg(feature = "host")]
fn state_file_holding_the_key_lock(
    state_file: Option<StateFile>,
    // shared with the loop state, which holds the same lock for as long as this node runs
    key_lock: Option<Arc<KeyLock>>,
) -> Option<StateFile> {
    state_file.map(|file| file.key_lock(key_lock))
}

/// Whether `now`, our own address, says that this node is on another network than at `before`: its IP addresses are
/// others, or it has a relay and had none. A move from one relay to another says nothing of the network. A dial and a
/// `WebRTC` round take the relay of the peer, so one that failed does not succeed for that.
fn is_another_network(before: &EndpointAddr, now: &EndpointAddr) -> bool {
    let has_relay = |address: &EndpointAddr| address.relay_urls().next().is_some();
    !before.ip_addrs().eq(now.ip_addrs()) || (!has_relay(before) && has_relay(now))
}

/// A draw in `-1.0..=1.0` for the jitter of one wait.
fn join_retry_spread() -> Spread {
    Spread::new(rand::Rng::random_range(&mut rand::rng(), -1.0..=1.0))
}

impl EventLoopState {
    /// The shared state of `channel` as JSON.
    #[must_use]
    pub fn view(&self, channel: protocol::Channel) -> serde_json::Value {
        self.docs.to_json(channel)
    }

    /// The shared state of `channel` as the slices were signed: the value of a chunked slice is its pointer. It shows what
    /// travels, to debug the sync. The `view` shows the whole values.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use habilis_network::embed::EventLoopState;
    /// use habilis_network::protocol::Channel;
    ///
    /// # fn demo(state: &EventLoopState) {
    /// let _signed = state.raw_view(Channel::State);
    /// # }
    /// ```
    #[must_use]
    pub fn raw_view(&self, channel: protocol::Channel) -> serde_json::Value {
        self.docs.to_raw_json(channel)
    }

    /// The bytes that the chunks of the values held whole take, as the chunk store keeps them.
    pub(crate) fn held_chunk_bytes(&self) -> u64 {
        let pointers = self.docs.resolved_pointers();
        pointers
            .map(|pointer| self.chunks.stored_size(pointer))
            .sum()
    }

    /// The authors of `channel` whose new version is not whole yet, for the `syncing` list of a state read.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use habilis_network::embed::EventLoopState;
    /// use habilis_network::protocol::Channel;
    ///
    /// # fn demo(state: &EventLoopState) {
    /// let _waiting = state.syncing(Channel::State);
    /// # }
    /// ```
    pub fn syncing(&self, channel: protocol::Channel) -> impl Iterator<Item = Syncing> + '_ {
        let in_channel = self
            .docs
            .unresolved()
            .into_iter()
            .filter(move |(waiting_channel, ..)| *waiting_channel == channel);
        in_channel.map(move |(_, author, pointer)| {
            let key = String::from_utf8_lossy(&author.hex()).into_owned();
            let chunks = chunk_count(self.chunks.stored_size(pointer));
            let refused = self.fetches.refusal(channel, &author, pointer);
            Syncing::new(key, pointer.root().to_hex(), 0, chunks).refused(refused)
        })
    }

    /// Build a fresh event-loop state. `now` is passed explicitly so
    /// tests can pin a deterministic instant. `secrets` is taken by value (not
    /// `&MeshSecrets`) so its `key` is dropped (zeroized) here once the
    /// per-channel keys are derived, rather than lingering in the caller.
    #[expect(
        clippy::too_many_lines,
        reason = "the proof and the member-key lock are four fields over the limit; the constructor is split later"
    )]
    pub(crate) fn new(init: StateInit, now: Instant) -> Self {
        let MeshSecrets {
            password: mesh_password,
            key: mesh_key,
        } = init.secrets;
        // Per-channel keys, domain-separated from each other and from every other seed-derived
        // secret. `None` (passwordless): the docs and the broadcast chat stay plaintext.
        let [state_key, meta_key, broadcast_key, chunk_key] = Self::channel_keys(mesh_key.as_ref());
        Self {
            linked_endpoints: HashSet::new(),
            orphaned_endpoints: BoundedFifoSet::new(ORPHANED_ENDPOINTS_MAX),
            departed_endpoints: BoundedFifoSet::new(ORPHANED_ENDPOINTS_MAX),
            unconfirmed_links: HashSet::new(),
            zero_links_since: None,
            direct: HashMap::new(),
            last_probe: ProbeId::default(),
            relay_transport: transport::PayloadPath::DirectOnly,
            direct_proven: mpsc::unbounded_channel().0,
            path_changes: mpsc::unbounded_channel().0,
            send_started: mpsc::unbounded_channel().0,
            sends_started_handled: 0,
            path_watches: probe::PathWatches::default(),
            route_dialed: HashMap::new(),
            known_endpoints: BoundedFifoSet::new(KNOWN_ENDPOINTS_CAP),
            proven_endpoints: proven_endpoints::ProvenEndpoints::new(KNOWN_ENDPOINTS_CAP),
            peer_info_proof: None,
            relink: Cooldown::new(RELINK_COOLDOWN),
            peerinfo_flood: None,
            newcomer_floods: None,
            latches: BTreeSet::new(),
            last_flooded_addr: None,
            peer_infos_sent: 0,
            below_target_since: None,
            links_short: 0,
            link_cap: None,
            #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
            redials: redial::Redials::default(),
            join_ask: JoinAsk::Never,
            graft_backoff: graft_backoff::GraftBackoff::default(),
            lane_wanted: HashMap::new(),
            regraft_at: HashMap::new(),
            #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
            test_drop: None,
            #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
            test_drops_fired: 0,
            peers: HashSet::new(),
            heard: HeardBook::default(),
            peer_endpoints: HashMap::new(),
            rendezvous_id: None,
            owed_backfill: HashMap::new(),
            quiet: BoundedFifoSet::new(QUIET_CAP),
            quiet_since: QuietBook::default(),
            names: HashMap::new(),
            hint_owner: HashMap::new(),
            refused_endpoints: HashMap::new(),
            seal_keys: HashMap::new(),
            pending_seal_keys: VecDeque::new(),
            refused_keys: BoundedFifoSet::new(REFUSED_ENDPOINTS_CAP),
            peer_stamp: HashMap::new(),
            clock_evidence: ClockEvidence::default(),
            left_keys: Goodbyes::default(),
            exposure: Exposure::default(),
            alive_clock: AliveClock::new(init.keys.session.author_key()),
            joined_at: UnixSecs::now(),
            standing: BTreeSet::from([Standing::GossipOpen]),
            overlay: Overlay::NeverMeshed,
            rendezvous_flags: BTreeSet::from([RendezvousFlag::AnswersJsep]),
            holder_reading: HolderReading::default(),
            rendezvous_return_due: None,
            rendezvous_comeback_until: None,
            rendezvous_dwell_until: None,
            beacon_notes: BTreeSet::new(),
            rival_holders: HashMap::new(),
            takeover: Takeover::default(),
            rendezvous_release_links: tuning::RENDEZVOUS_RELEASE_LINKS,
            probe_backoff: ProbeBackoff::default(),
            local_udp_transport: UdpTransport::Present,
            unicast_pool: transport::UnicastPool::disconnected(),
            #[cfg(feature = "multihop")]
            multihop: None,
            #[cfg(feature = "multihop")]
            underlay_webrtc: None,
            #[cfg(feature = "multihop")]
            parked_link_states: ParkedLinkStates::default(),
            #[cfg(feature = "multihop")]
            last_advertised: None,
            #[cfg(feature = "multihop")]
            last_advertised_relays: Vec::new(),
            #[cfg(feature = "multihop")]
            early_vector: EarlyVector::new(tuning::EARLY_VECTOR_GAP),
            #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
            test_holds: BTreeSet::new(),
            rungs: beacon::RungWatch::detached(),
            lan_grafts: lan::LanGrafts::default(),
            webrtc: None,
            webrtc_admission: init.webrtc_admission,
            nudges: transport::webrtc::nudge_gate::NudgeGate::default(),
            address_book: init.address_book,
            card_addresses: HashMap::new(),
            webrtc_ice: init.webrtc_ice,
            reclaim_until: None,
            wake_until: None,
            heal_anchor: HealAnchor::now(),
            join_retry: JoinRetry::default(),
            next_holder_probe: None,
            claim_readings: ClaimReadings::default(),
            later_rungs: beacon::LaterRungs::default(),
            door_links: DoorLinks::default(),
            ask_hurried_at: None,
            no_rung_noted_at: None,
            beacon_closing: None,
            doors_closing: Vec::new(),
            seen: BoundedFifoSet::new(SEEN_IDS_CAP),
            pending_outbound: BoundedQueue::new(PENDING_OUTBOUND_CAP),
            #[cfg(feature = "host")]
            state_file: state_file_holding_the_key_lock(
                init.state_file,
                init.keys.key_lock.clone(),
            ),
            #[cfg(feature = "host")]
            keep_fresh: KeepFresh::default(),
            key_lock: init.keys.key_lock,
            #[cfg(all(unix, feature = "host"))]
            keys_state: init.keys.keys_state,
            live_count: None,
            receive_memory: ReceiveMemory::default(),
            reassembly: ReassemblyStore::default(),
            shard_cache: ShardCache::default(),
            chunks: init.chunks.key(chunk_key),
            docs: ChannelDocs {
                state: ChannelDocs::store(
                    protocol::Channel::State,
                    init.overheads.state,
                    &init.overheads,
                )
                .with_key(state_key),
                meta: ChannelDocs::store(
                    protocol::Channel::Meta,
                    init.overheads.meta,
                    &init.overheads,
                )
                .with_key(meta_key),
            },
            identity: init.keys.session,
            unicast_arrival: None,
            outstanding_pulls: OutstandingPulls::default(),
            digest_round: DigestRound::default(),
            #[cfg(feature = "iroh-test-utils")]
            drop_slices_from: None,
            #[cfg(feature = "iroh-test-utils")]
            drop_left_from: None,
            serve_budget: ServeBudget::default(),
            chunk_budget: ChunkServeBudget::default(),
            // the event loop replaces the sender with one whose receiver it reads
            fetches: Fetches::new(mpsc::unbounded_channel().0),
            teardown_pending: BoundedFifoSet::new(TEARDOWN_PENDING_MAX),
            proofs: ProofExchange::with_cap(QUIET_CAP),
            refusals: Refusals::default(),
            own_answer: None,
            #[cfg(test)]
            proof_requests_signed: AtomicU64::new(0),
            #[cfg(test)]
            ask_dial_addrs: Vec::new(),
            run: init.keys.run,
            newest_own_run_seen: 0,
            member_identity: init.keys.member,
            last_inbound_at: now,
            last_recovery_at: None,
            recovery_trips: 0,
            ping_round: None,
            mesh_password,
            mint_mesh: None,
            broadcast_key,
            idle: IdleCounters::default(),
        }
    }

    /// The keys of the `state` channel, the `meta` channel, the broadcast chat and the chunks of a large value.
    fn channel_keys(mesh_key: Option<&SymmetricKey>) -> [Option<SymmetricKey>; 4] {
        [
            b"state-doc".as_slice(),
            b"meta-doc",
            b"broadcast",
            b"chunks",
        ]
        .map(|label| mesh_key.map(|key| key.derive(label)))
    }

    /// The number of members of the mesh as this node counts them: the peers whose arrival was
    /// shown, and this node. A peer known only from a frame older than our join is in the roster
    /// for the backfill, but it is not counted: it can be a ghost that never surfaced. Every
    /// surface that shows a count (the state file, the live counter, the roster snapshot) reads it
    /// here.
    #[must_use]
    pub fn member_count(&self) -> usize {
        let shown = self
            .peers
            .iter()
            .filter(|peer| self.exposure.is_surfaced(peer));
        shown.count() + 1
    }

    /// The number of peers in the roster: each live key, without this node. [`NameRefusal::peers`] is this
    /// number, and 1 more when the other node of our nickname refuses too.
    #[must_use]
    pub fn roster_peers(&self) -> usize {
        self.peers.len()
    }

    /// Write `member_count` to the state file, if configured, carrying the current
    /// `ready` flag, and mirror the count into the advertise counter, if present. No-op for
    /// neither.
    pub(crate) fn write_peer_count(&self) {
        let count = self.member_count();
        #[cfg(feature = "host")]
        if let Some(sf) = self.state_file.as_ref() {
            sf.write(count, self.standing.contains(&Standing::Ready));
        }
        if let Some(live) = self.live_count.as_ref() {
            live.store(count, Ordering::Relaxed);
        }
    }

    /// The nickname of every peer that is in the roster and not quiet, shown or not, in no set
    /// order. Two live keys under one nickname are two peers, so a nickname can appear twice. The
    /// rows of [`Self::roster_snapshot`] list the peers whose arrival was shown, so a peer that is
    /// live and not shown yet (known from the backlog, or from a slow clock) is in this list and
    /// not in the rows. A reader that has to tell an absent peer from a live one that is not shown
    /// yet reads this list. A quiet peer and a peer that left are not in it.
    pub fn live_nicknames(&self) -> impl Iterator<Item = &Nickname> {
        let live = self.peers.iter();
        live.filter(|key| !self.quiet.contains(key))
            .filter_map(|key| self.names.get(key))
    }

    /// Snapshot the roster: the active peers whose arrival was shown, and the quiet evictees,
    /// sorted most-recently-seen first. A peer that is live and not shown yet (known from the
    /// backlog, or from a slow clock) is left out, and so is the count that goes with it (see
    /// `member_count`); [`Self::live_nicknames`] lists it. Backs a consumer's roster
    /// surfaces (the MCP `mesh_info` roster, the FFI, the netplay fan-out, agent-share) and the
    /// task sender's target picker / nickname validation.
    #[must_use]
    pub fn roster_snapshot(&self) -> RosterSnapshot {
        let now = Instant::now();
        let secs_since = |seen: &Instant| now.duration_since(*seen).as_secs();
        let heard_at = |key: &AuthorKey| -> Option<&Instant> { self.heard.real(key) };
        let lane = |key: &AuthorKey| transport::lane_for(key, self);
        let member_of = |key: &AuthorKey, nick: &Nickname| self.proofs.member_of(key, nick);
        let shown = self
            .peers
            .iter()
            .filter(|key| self.exposure.is_surfaced(key));
        // One row per key: two live keys under one nickname are two rows.
        let mut peers: Vec<RosterEntry> = shown
            .filter_map(|key| {
                let nick = self.names.get(key)?;
                Some(RosterEntry {
                    key: *key,
                    nickname: nick.clone(),
                    member: member_of(key, nick),
                    // Active peers: when they were really heard. A stall forgiveness moves
                    // `last_seen`, not `heard`.
                    last_seen_secs_ago: heard_at(key)
                        .map(|heard| JsUint::saturating(secs_since(heard))),
                    quiet: false,
                    reach: self.reach_of(key),
                    transport: lane(key),
                })
            })
            .chain(self.quiet.iter().filter_map(|key| {
                let nick = self.names.get(key)?;
                Some(RosterEntry {
                    key: *key,
                    nickname: nick.clone(),
                    member: member_of(key, nick),
                    // Quiet peers: their last-heard instant, retained in
                    // `quiet_since` (the eviction drops `last_seen`). A quiet
                    // peer has no live link, so it is always `Gossip`.
                    last_seen_secs_ago: self
                        .quiet_silence(key, now)
                        .map(|silence| JsUint::saturating(silence.as_secs())),
                    quiet: true,
                    reach: Reach::Gossip,
                    transport: lane(key),
                })
            }))
            .collect();
        // Most-recently-seen first; unknown recency (no heartbeat yet) sorts last.
        peers.sort_by_key(|entry| entry.last_seen_secs_ago.map_or(u64::MAX, JsUint::get));
        let own: Option<&Identity> = self.member_identity.as_deref();
        let own_member: Option<AuthorKey> = own.map(Identity::author_key);
        RosterSnapshot {
            peers,
            count: JsUint::saturating_usize(self.member_count()),
            own_member,
            live: self.live_nicknames().cloned().collect(),
        }
    }

    /// Whether a directed send to `key` is proven relay-only on a mesh whose relay is lookup only,
    /// with no warm connection, no multihop route, no active or in-flight `WebRTC` session, and no
    /// untried `WebRTC` lane that could rescue the pair.
    ///
    /// When this returns `true`, it still notifies the event loop (`send_started`) so the loop can
    /// mark `lane_session_wanted` if applicable, allowing a consumer to fail the send immediately
    /// instead of waiting out the full path budget.
    pub async fn is_unrescuable_relay_only(&self, key: &AuthorKey) -> bool {
        if self.relay_transport.relay_allowed() {
            return false;
        }
        let Some(eid) = transport::directed_endpoint(key, self) else {
            return false;
        };
        if self.direct.get(&eid) != Some(&DirectState::RelayOnly) {
            return false;
        }
        if self.unicast_arrival == Some(eid) || self.unicast_pool.has_warm(eid).await {
            return false;
        }
        if probe::route_to(self, eid).is_some() {
            return false;
        }
        let webrtc_active = self
            .webrtc
            .as_ref()
            .is_some_and(|handle| handle.has_session(&eid));
        if webrtc_active || self.webrtc_admission.negotiating(eid) {
            return false;
        }
        let untried_webrtc = self.webrtc.is_some()
            && !self.webrtc_admission.has_failed_round(&eid)
            && !self.webrtc_admission.on_refusal_cooldown(&eid);
        if untried_webrtc {
            return false;
        }
        let _ = self.send_started.send(eid);
        true
    }

    /// `Direct` only when the address that a send to this key dials is a
    /// live link right now; otherwise `Gossip`. A live link is a neighbor in
    /// `linked_endpoints`, or the rendezvous itself when we're linked to it —
    /// the beacon gossips *as* the rendezvous, so a joiner's only link to the
    /// beacon is that one. A peer we haven't yet seen a `PeerInfo` from (or
    /// whose link dropped) reads `Gossip` and flips to `Direct` once its next
    /// advertisement lands.
    ///
    /// The address is the one of [`address_of`](Self::address_of): the dial hint when the key made
    /// it, else the endpoint the key proved or retained. A second live key of a nickname owns no
    /// hint, and reads the link of its own endpoint.
    fn reach_of(&self, key: &AuthorKey) -> Reach {
        let linked: bool = self.address_of(key).is_some_and(|endpoint| {
            self.linked_endpoints.contains(&endpoint.id)
                || (self.rendezvous_id == Some(endpoint.id)
                    && self.rendezvous_flags.contains(&RendezvousFlag::Linked))
        });
        if linked { Reach::Direct } else { Reach::Gossip }
    }

    /// `true` if we re-dialed `peer` within the last
    /// `RELINK_COOLDOWN` of `now`, so the caller should skip re-linking
    /// it again. Breaks the flap → re-dial loop that otherwise
    /// turns one unstable peer into a mesh-wide CPU storm.
    pub(crate) fn relink_on_cooldown(&self, peer: EndpointId, now: Instant) -> bool {
        self.relink.on_cooldown(&peer, now)
    }

    /// Record a re-link of `peer` at `now`.
    pub(crate) fn note_relink(&mut self, peer: EndpointId, now: Instant) {
        self.relink.note(peer, now);
    }

    /// Whether a `NeighborUp` at `now` re-floods our `PeerInfo`: once per
    /// window since any flood, whichever neighbor brings it. A key per neighbor
    /// let every new link flood again, and every flood is answered by a graft
    /// from each peer that hears it. A flapping link floods once per window too.
    pub(crate) fn neighbor_up_refloods_peerinfo(&self, now: Instant) -> bool {
        self.peerinfo_flood
            .is_none_or(|flood| now.duration_since(flood.at) >= RELINK_COOLDOWN)
    }

    /// Record how many peers this node holds out of `max_connections` (G). Below G starts the
    /// clock of a starved node, and G stops it. `linked_endpoints` holds peers only: the link to the
    /// rendezvous is kept in `rendezvous_flags` (`RendezvousFlag::Linked`), never in the set.
    pub(crate) fn note_link_count(&mut self, max_connections: usize, now: Instant) {
        self.link_cap = Some(max_connections);
        self.links_short = max_connections.saturating_sub(self.linked_endpoints.len());
        if self.links_short > 0 {
            self.below_target_since.get_or_insert(now);
        } else {
            self.below_target_since = None;
        }
    }

    /// Count again after a link transition, with the G of the last count, so that the clock does not
    /// keep the timestamp of a shortfall that a link ended between 2 counts.
    fn refresh_link_count(&mut self) {
        if let Some(max_connections) = self.link_cap {
            self.note_link_count(max_connections, Instant::now());
        }
    }

    /// A frame is held for the lane peer `peer` at `now`: its session is wanted on demand.
    pub(crate) fn want_lane_session(&mut self, peer: EndpointId, now: Instant) {
        let window = LANE_WANTED;
        self.lane_wanted
            .retain(|_, want| now.saturating_duration_since(want.since) < window);
        self.lane_wanted.insert(
            peer,
            LaneWant {
                since: now,
                demand: true,
            },
        );
    }

    /// An unprompted pass (graft or routed-pair sweep) wants a lane session for `peer` at `now`.
    /// Never downgrades or renews an unexpired demand want for `peer`.
    pub(crate) fn want_unprompted_lane_session(&mut self, peer: EndpointId, now: Instant) {
        let window = LANE_WANTED;
        self.lane_wanted
            .retain(|_, want| now.saturating_duration_since(want.since) < window);
        if self.lane_wanted.get(&peer).is_some_and(|want| want.demand) {
            return;
        }
        self.lane_wanted.insert(
            peer,
            LaneWant {
                since: now,
                demand: false,
            },
        );
    }

    /// Whether a lane session is wanted for `peer` within the last `LANE_WANTED`.
    pub(crate) fn lane_session_wanted(&self, peer: EndpointId, now: Instant) -> bool {
        self.lane_wanted
            .get(&peer)
            .is_some_and(|want| now.saturating_duration_since(want.since) < LANE_WANTED)
    }

    /// Whether a send (or link-loss recovery) asked for `peer`'s lane session within the last
    /// `LANE_WANTED`. Only a demanded session may evict at the ceiling.
    pub(crate) fn lane_session_demanded(&self, peer: EndpointId, now: Instant) -> bool {
        self.lane_wanted.get(&peer).is_some_and(|want| {
            want.demand && now.saturating_duration_since(want.since) < LANE_WANTED
        })
    }

    /// A proven pair lost its gossip link: what follows is one plan, from the verdict of the pair, the path that it
    /// reads and the relink cooldown (see [`LinkLossPlan`]). A pair that reads as the relay races a session: the
    /// address to offer it to is returned, now, and the session is marked wanted. A path comes from
    /// [`Self::pair_path_kind`]: the watcher's report if there is one, else the admission table, which is the source
    /// for a pair that only gossips. A loss that nobody can read (no kind) is left to the retry tick, or re-grafted.
    ///
    /// A pair that is not relay is planned for a re-graft at `now` plus [`REGRAFT_AFTER`] with a jitter of 30 %
    /// either way (`spread` in `-1.0..=1.0`). A peer on its relink cooldown is left to the heal tick, so a
    /// flapping pair does not dial every second, and a pair that reads as the relay is not re-grafted: its graft
    /// follows the attach, and a dial over the relay would arm the graft backoff for nothing. Both ends plan, so
    /// their grafts can cross: the tie-break pinned in the fork (51ec92d) keeps one of the two links, and the
    /// relink cooldown (10 s) paces what is left.
    pub(crate) fn on_link_loss(
        &mut self,
        peer: EndpointId,
        now: Instant,
        spread: Spread,
    ) -> Option<EndpointAddr> {
        let plan = LinkLossPlan::of(
            self.direct.get(&peer) == Some(&DirectState::Direct),
            self.pair_path_kind(peer),
            self.relink_on_cooldown(peer, now),
        );
        match plan {
            LinkLossPlan::Regraft => {
                let after = jitter::jittered(REGRAFT_AFTER, REGRAFT_JITTER, spread);
                self.regraft_at.insert(peer, now + after);
                None
            }
            LinkLossPlan::RelayRace => {
                let address = self.member_address_of(peer)?;
                self.want_lane_session(peer, now);
                Some(address)
            }
            LinkLossPlan::Leave => None,
        }
    }

    /// Whether a re-graft of `peer` is planned. Tests read the plan of a link loss through it.
    #[cfg(test)]
    pub(crate) fn regraft_planned(&self, peer: EndpointId) -> bool {
        self.regraft_at.contains_key(&peer)
    }

    /// The peers whose planned re-graft is due at `now` and that are still unlinked.
    pub(crate) fn take_regrafts_due(&mut self, now: Instant) -> Vec<EndpointId> {
        let due: Vec<EndpointId> = self
            .regraft_at
            .iter()
            .filter(|(_, at)| now >= **at)
            .map(|(peer, _)| *peer)
            .collect();
        for peer in &due {
            self.regraft_at.remove(peer);
        }
        due.into_iter()
            .filter(|peer| !self.linked_endpoints.contains(peer))
            .collect()
    }

    /// The session of `peer` attached: it is no longer wanted.
    pub(crate) fn clear_lane_wanted(&mut self, peer: EndpointId) {
        self.lane_wanted.remove(&peer);
    }

    /// A direct path to `peer` is proven. This is new information, so a refusal of the peer
    /// before it no longer holds the graft that follows. The proof says that the pair is
    /// reachable, not that the peer has room: one more ask per attach is the price.
    pub(crate) fn note_path_proven(&mut self, peer: EndpointId) {
        self.note_path_known(peer);
        self.graft_backoff.reset(peer);
    }

    /// A graft goes to `peer` whose direct path is already known (a probe proved it before, or the
    /// relay may carry the payload). This is no new information, so the refusal of the peer stays:
    /// the fallback of a starved node reads it, and a graft that dropped it would send a
    /// `Neighbor` request to a full peer again and again.
    pub(crate) fn note_path_known(&mut self, peer: EndpointId) {
        self.direct.insert(peer, DirectState::Direct);
        self.clear_lane_wanted(peer);
    }

    /// Whether a graft at `now` falls back to a `Join` for a starved node: it has held fewer
    /// than G peers for `STARVED`, and the last fallback is `STARVED` old. A node that is 1 peer
    /// short asks only if a peer refused it within `STARVED` (`GraftBackoff::has_refusal`): without a refusal
    /// its `Neighbor` requests can still bring the link, and a `Join` would make a full peer drop
    /// a neighbor for nothing. A node that is 2 or more peers short asks with or without one.
    /// A `true` stamps the fallback.
    pub(crate) fn starved_join_due(&mut self, now: Instant) -> bool {
        let due = self.starved_join_ready(now);
        if due {
            self.join_ask = JoinAsk::stamp(now);
        }
        due
    }

    /// The `Join` that [`Self::starved_join_due`] stamped goes to `peer`.
    pub(crate) fn note_join_target(&mut self, peer: EndpointId) {
        self.join_ask = self.join_ask.aimed(peer);
    }

    /// `peer` closed a gossip link with us with the relay-refused code: the pair has no
    /// direct path now. A peer that reads `Direct` becomes `RelayOnly`, so that the next retry
    /// probes it and sends it no graft. A peer that is linked now is newer proof than an old close,
    /// and a peer that is `Pending` or `RelayOnly` already reads as unproven. When `peer` is the
    /// target of the pending `Join`, that `Join` reached nobody, so its stamp is cleared.
    pub(crate) fn note_relay_refused(&mut self, peer: EndpointId) -> probe::RefusalEffect {
        if self.linked_endpoints.contains(&peer) {
            return probe::RefusalEffect {
                outcome: "ignored: linked",
                stamp_cleared: false,
            };
        }
        let outcome = match self.direct.get_mut(&peer) {
            Some(verdict @ DirectState::Direct) => {
                *verdict = DirectState::RelayOnly;
                "demoted"
            }
            Some(DirectState::Pending(_)) => "ignored: pending",
            Some(DirectState::RelayOnly) => "ignored: relay-only",
            None => "ignored: unknown",
        };
        let (join_ask, stamp_cleared) = self.join_ask.refused_by(peer);
        self.join_ask = join_ask;
        probe::RefusalEffect {
            outcome,
            stamp_cleared,
        }
    }

    /// [`Self::starved_join_due`] without the stamp: whether a fallback would be due at `now`.
    ///
    /// A node is starved when it held fewer than G peers for `STARVED`, or when it has no member
    /// neighbor and a `Neighbor` request of it was read as refused (`GraftBackoff::has_refusal`):
    /// a node with no neighbor has nobody to wait for once a peer has refused it. A refusal counts
    /// for `STARVED` after it was read, so a node that was refused and then got a neighbor and
    /// lost its last one asks with a `Join` at once, and that `Join` can make up to
    /// 1 + 2(G - 1) peers drop a link. The ask is paced by `STARVED` as for any starved node.
    pub(crate) fn starved_join_ready(&self, now: Instant) -> bool {
        let window = STARVED;
        let refused = self.graft_backoff.has_refusal(now);
        let alone_and_refused = self.linked_endpoints.is_empty() && refused;
        let starved = alone_and_refused
            || self
                .below_target_since
                .is_some_and(|since| now.duration_since(since) >= window);
        let waited = self
            .join_ask
            .waited(now, window, |now, at| now.duration_since(at));
        let stuck = self.links_short >= 2 || refused;
        starved && waited && stuck
    }

    /// Whether a graft leaves `peer` alone at `now`: it refused a `Neighbor` request and its
    /// wait runs. A starved node whose fallback is due asks every peer, because a `Join` is not
    /// refused. A peer with a direct path gets the graft at once, the graft sets the relink
    /// cooldown and stamps the fallback, so the dial is once per window. A peer with no direct
    /// path gets no graft and no cooldown: it is probed on each pass, as any relay-only peer is,
    /// until the fallback goes out.
    pub(crate) fn graft_blocked(&self, peer: EndpointId, now: Instant) -> bool {
        self.graft_backoff.is_blocked(&peer, now) && !self.starved_join_ready(now)
    }

    /// Read which `Neighbor` requests were refused. Every alive tick.
    pub(crate) fn settle_graft_backoff(&mut self, now: Instant) {
        let spread = Spread::new(rand::Rng::random_range(&mut rand::rng(), -1.0..=1.0));
        let linked = &self.linked_endpoints;
        for (peer, wait) in self
            .graft_backoff
            .settle(now, |peer| linked.contains(peer), spread)
        {
            tracing::info!(target: "habilis_network::transport", %peer, wait_secs = wait.as_secs(), "no link after a Neighbor request: read as a refusal, the peer waits");
        }
    }

    /// Remember that a `NeighborUp` was held back by the flood window.
    ///
    /// The flood is paid at the first alive tick after the window ends. In a burst of
    /// new neighbors a neighbor can wait for our `PeerInfo` up to one window (10 s)
    /// plus one alive tick (30 s), that is 40 s.
    pub(crate) fn defer_peerinfo(&mut self) {
        self.latches.insert(Latch::PeerInfoDeferred);
    }

    /// Whether a held-back `PeerInfo` flood is due at `now`: the window since the
    /// last flood has ended. Taking it clears the mark.
    pub(crate) fn take_deferred_peerinfo(&mut self, now: Instant) -> bool {
        let due = self.latches.contains(&Latch::PeerInfoDeferred)
            && self.neighbor_up_refloods_peerinfo(now);
        if due {
            self.latches.remove(&Latch::PeerInfoDeferred);
        }
        due
    }

    /// Whether our own address, `current`, differs from the one our last `PeerInfo`
    /// carried. The window of the `NeighborUp` and `joined` gates damps link storms;
    /// a changed address (the home relay arriving after the arrival flood, an
    /// interface change) is not one, and no later flood would repair it. Before the
    /// first flood there is nothing to repair: the arrival flood takes the current
    /// address. `EndpointAddr` holds its addresses in a set, so only a gained or
    /// lost address counts, not their order.
    pub(crate) fn address_flood_due(&self, current: &EndpointAddr) -> bool {
        self.last_flooded_addr
            .as_ref()
            .is_some_and(|flooded| flooded != current)
    }

    /// The endpoint published `current` as its own address. Whether it is due a flood, see [`Self::address_flood_due`].
    /// Another network also ends the wait after each failed round, see [`is_another_network`].
    pub(crate) fn note_own_address(&self, current: &EndpointAddr) -> bool {
        let flooded = self.last_flooded_addr.as_ref();
        if flooded.is_some_and(|flooded| is_another_network(flooded, current)) {
            self.note_network_changed();
        }
        self.address_flood_due(current)
    }

    /// The network of this node changed: no failed dial of before holds, and no dial that runs now speaks for the
    /// peers of later.
    fn note_network_changed(&self) {
        self.unicast_pool.note_network_changed();
    }

    /// Whether our `PeerInfo` is due for a refresh at `now`. It is due for a meshed node that has
    /// flooded before, when the refresh period has passed since the last flood, whatever caused
    /// that flood. The period is [`tuning::peerinfo_refresh_period`] for the live members,
    /// lengthened by the spread that the last flood drew. No frame repairs a missed `PeerInfo`;
    /// only the flood of its sender does.
    pub(crate) fn peerinfo_refresh_due(&self, now: Instant) -> bool {
        if !self.overlay.is_meshed() {
            return false;
        }
        let Some(flood) = self.peerinfo_flood else {
            return false;
        };
        let members = self.peers.len().saturating_add(1);
        let period = tuning::peerinfo_refresh_period(members).mul_f64(flood.spread);
        now.duration_since(flood.at) >= period
    }

    /// Whether a `joined` received at `now` re-floods our `PeerInfo`. A first sighting (`enters_roster`) does while
    /// the burst of its window lasts (`NEWCOMER_FLOODS_PER_WINDOW`): the newcomer linked to the rendezvous, so no
    /// `NeighborUp` on this loop will send it our address. The newcomers beyond the burst wait for the end of the
    /// window, when one flood serves them all (the caller defers it). A re-announce floods only once per window
    /// since any flood: one newcomer makes every member re-announce, and a per-trigger key would let each member
    /// flood once per re-announce it hears (N²).
    pub(crate) fn joined_refloods_peerinfo(&mut self, enters_roster: bool, now: Instant) -> bool {
        if enters_roster {
            return self.newcomer_may_flood(now);
        }
        self.peerinfo_flood
            .is_none_or(|flood| now.duration_since(flood.at) >= RELINK_COOLDOWN)
    }

    /// Whether a newcomer seen at `now` has a flood of its own: the window of the newcomers holds at most
    /// `NEWCOMER_FLOODS_PER_WINDOW`, and a window that is `RELINK_COOLDOWN` old is a new one. A `true` takes a place.
    pub(crate) fn newcomer_may_flood(&mut self, now: Instant) -> bool {
        let (start, floods) = match self.newcomer_floods {
            Some((start, floods)) if now.duration_since(start) < RELINK_COOLDOWN => (start, floods),
            Some(_) | None => (now, 0),
        };
        let has_place = floods < NEWCOMER_FLOODS_PER_WINDOW;
        self.newcomer_floods = Some((start, floods + u8::from(has_place)));
        has_place
    }

    /// Drop `nick`'s dial hint and, with it, the path verdict keyed on that
    /// endpoint. The two share a key space: the verdict describes the pooled
    /// connection, which outlives a gossip link but not the peer.
    pub(crate) fn forget_peer_endpoint(&mut self, nick: &str) -> Option<EndpointAddr> {
        let address = self.peer_endpoints.remove(nick)?;
        self.hint_owner.remove(nick);
        // Another nickname can bind the same endpoint (a node that restarted under a new name).
        // A linked endpoint keeps its proof for the regraft after a link loss.
        if !self.endpoint_is_bound(address.id) {
            self.release_unbound_endpoint(address.id);
        }
        Some(address)
    }

    /// Whether a dial hint of any nickname names `endpoint`.
    pub(crate) fn endpoint_is_bound(&self, endpoint: EndpointId) -> bool {
        let retained = self.refused_endpoints.values();
        let hinted = self.peer_endpoints.values();
        hinted.chain(retained).any(|address| address.id == endpoint)
    }

    /// Drop the state of an endpoint that no nickname binds any more. A linked endpoint keeps its
    /// proof, direct path and backoff for the regraft after the link loss. The path watch goes:
    /// nothing names this endpoint, and a stale entry nudges it on each tick. A later sweep drops
    /// the rest.
    pub(crate) fn release_unbound_endpoint(&mut self, endpoint: EndpointId) {
        if self.linked_endpoints.contains(&endpoint) {
            self.path_watches.end(endpoint);
            self.insert_orphan(endpoint);
        } else {
            self.forget_endpoint_state(endpoint);
        }
    }

    /// The endpoints that were released since the last call, for the teardown of the pool: the loop passes them on
    /// to `end_unbound_endpoints`, which keeps the shared-binding check.
    pub(crate) fn take_teardown_pending(&mut self) -> Vec<EndpointId> {
        let released: Vec<EndpointId> = self.teardown_pending.iter().copied().collect();
        self.teardown_pending = BoundedFifoSet::new(TEARDOWN_PENDING_MAX);
        released
    }

    /// A new dial of `endpoint` starts: what it puts in the pool is its own, so no teardown that an
    /// earlier release queued may close it.
    pub(crate) fn keep_from_teardown(&mut self, endpoint: EndpointId) {
        self.teardown_pending.remove(&endpoint);
        self.orphaned_endpoints.remove(&endpoint);
    }

    /// Put `endpoint` in the orphan set. A full set drops one orphan, an orphan that is NOT linked if there is one (the
    /// oldest of them all otherwise), and
    /// the state of the dropped orphan goes with it (`drop_endpoint_state`): no eviction leaves state that no sweep
    /// finds again, whether the orphan lost its link after it came in (it waits for the next sweep), or the endpoints
    /// that are linked outnumber the cap (`--max-connections` has no upper limit), unless a nickname or a retained key binds
    /// the endpoint again by then. The pooled connection of the dropped orphan waits in the teardown
    /// queue, and falls back to the idle sweep of the pool only when that queue is full.
    fn insert_orphan(&mut self, endpoint: EndpointId) {
        if self.orphaned_endpoints.len() >= ORPHANED_ENDPOINTS_MAX
            && !self.orphaned_endpoints.contains(&endpoint)
        {
            let unlinked: Option<EndpointId> = self
                .orphaned_endpoints
                .iter()
                .find(|orphan| !self.linked_endpoints.contains(*orphan))
                .copied();
            let victim: Option<EndpointId> =
                unlinked.or_else(|| self.orphaned_endpoints.oldest().copied());
            if let Some(dropped) = victim {
                self.orphaned_endpoints.remove(&dropped);
                // The same check as every caller of `forget_endpoint_state` and the drain of the teardown make: an
                // endpoint that a nickname or a retained key binds again keeps ALL its state (address, proof,
                // backoff, rival flag, direct path, watches, kinds, pool address): it is not an orphan any more.
                if !self.endpoint_is_bound(dropped) {
                    self.drop_endpoint_state(dropped);
                    // The pooled connection and the dial cooldown of the dropped orphan need the
                    // async pool, which this path cannot call: the loop closes them from the
                    // teardown queue, as it does for every other endpoint that nothing binds. A
                    // full queue leaves them to the idle sweep of the pool, and the orphan does not
                    // go back into the set that just dropped it.
                    if self.teardown_pending.len() < TEARDOWN_PENDING_MAX {
                        self.teardown_pending.insert(dropped);
                    }
                }
            }
        }
        self.orphaned_endpoints.insert(endpoint);
    }

    /// Drop every state that is keyed by `endpoint`: the backoff, the proof, the rival flag, the
    /// direct state, the path state and the address of the endpoint, in the pool and in the book.
    pub(crate) fn forget_endpoint_state(&mut self, endpoint: EndpointId) {
        self.drop_endpoint_state(endpoint);
        // Sync code released it (the heartbeat prune, the capacity drop of the retained endpoints) and cannot call
        // the async pool: the loop closes its pooled connection and its cooldown later (`take_teardown_pending`).
        // Only here, when nothing links the endpoint any more: a linked one keeps its pool and its multihop origin
        // until its link ends (`drop_orphaned_endpoint_state`). A full queue does not drop the endpoint: it waits in
        // the orphan set, and the sweep that follows the drain queues it again. The set holds at most the endpoints
        // that the maps of the hints and of the retained endpoints could release, which are capped.
        if self.teardown_pending.len() >= TEARDOWN_PENDING_MAX
            && !self.teardown_pending.contains(&endpoint)
        {
            self.insert_orphan(endpoint);
        } else {
            self.teardown_pending.insert(endpoint);
        }
    }

    /// Clear reconnect state for an endpoint whose peer sent a confirmed goodbye (`Signed` or
    /// `Replaced`). Runs immediately on `Left` even while the gossip link is still draining
    /// (`LEFT_PROPAGATION`), so `NeighborDown` 500ms later cannot regraft or relay-race back to
    /// the dead endpoint, and `heal::rebridge_known` will not re-dial it.
    pub(crate) fn clear_departed_reconnect_state(&mut self, endpoint: EndpointId) {
        self.known_endpoints.remove(&endpoint);
        self.clear_reconnect_state(endpoint);
    }

    /// Whatever makes this node dial `endpoint`, offer it a session or graft it: its address in the pool and in the
    /// book, its direct state, and each step that is planned for it.
    fn clear_reconnect_state(&mut self, endpoint: EndpointId) {
        self.direct.remove(&endpoint);
        self.regraft_at.remove(&endpoint);
        self.route_dialed.remove(&endpoint);
        self.clear_lane_wanted(endpoint);
        self.card_addresses.remove(&endpoint);
        self.address_book.forget(endpoint);
        self.unicast_pool.forget_addr(endpoint);
    }

    /// Keep the address that `signer` gave for its endpoint in the `PeerInfo` with this `number`, whose
    /// proof the caller checked. The relay list knows the rungs of the rendezvous, so nothing is kept for it.
    pub(crate) fn note_card_address(
        &mut self,
        signer: AuthorKey,
        number: u32,
        address: EndpointAddr,
    ) {
        let endpoint = address.id;
        if self.rendezvous_id == Some(endpoint) {
            return;
        }
        let holder = self.proven_endpoints.holder_of(endpoint);
        let cards = self.card_addresses.entry(endpoint).or_default();
        cards.note(signer, number, address, holder);
    }

    /// The session `key` ended, so a dial does not try its address any more if another session of the endpoint gave
    /// one.
    pub(crate) fn forget_card_addresses_of(&mut self, key: AuthorKey) {
        let cards = self.card_addresses.iter_mut();
        let changed = cards.filter_map(|(id, cards)| cards.end_session(key).then_some(*id));
        let changed: Vec<EndpointId> = changed.collect();
        for endpoint in changed {
            self.register_addresses(endpoint);
        }
    }

    /// Whether `signer` sent the `PeerInfo` with this `number` before the one whose address is kept for
    /// `endpoint`.
    pub(crate) fn peer_info_is_late(
        &self,
        signer: AuthorKey,
        endpoint: EndpointId,
        number: u32,
    ) -> bool {
        let cards = self.card_addresses.get(&endpoint);
        cards.is_some_and(|cards| cards.is_late(signer, number))
    }

    /// The address of `endpoint` that its sources give now. The addresses that the endpoint gave go
    /// first, then its record on the LAN. A dial hint of the app names an endpoint with no proof, so it
    /// counts only for an endpoint that gave no address.
    fn address_of_sources(&self, endpoint: EndpointId) -> EndpointAddr {
        let hint = match self.card_addresses.get(&endpoint) {
            Some(_) => None,
            None => self.member_address_of(endpoint),
        };
        let given = self.card_addresses.get(&endpoint);
        let holder = self.proven_endpoints.holder_of(endpoint);
        let given = given.into_iter().flat_map(|cards| cards.in_order(holder));
        let on_lan = self.lan_grafts.record_of(&endpoint);
        card_addresses::joined(endpoint, given.chain(&hint).chain(on_lan))
    }

    /// Whether the pool holds the address of `endpoint` that its sources give now. The pool can drop its
    /// address while the sources stay, so a frame that names nothing new can still have work to do.
    pub(crate) fn address_is_registered(&self, endpoint: EndpointId) -> bool {
        self.unicast_pool
            .remembers_address(&self.address_of_sources(endpoint))
    }

    /// Write the address of `endpoint` into the address book and the pool, in place of what they hold,
    /// and give it back. The entry of the rendezvous belongs to the relay list, which knows its rungs, so it
    /// stays.
    pub(crate) fn register_addresses(&mut self, endpoint: EndpointId) -> EndpointAddr {
        let address = self.address_of_sources(endpoint);
        if self.rendezvous_id == Some(endpoint) {
            return address;
        }
        self.unicast_pool.note_addr(&address);
        lookup::replace_peer_addr(&self.address_book, address.clone());
        // The task of an offer adds the address of its session to the book after the attach, so a session
        // that is attached now is added again here: the write above can have taken its address out.
        let attached = |handle: &WebRtcHandle| handle.has_session(&endpoint);
        if self.webrtc.as_ref().is_some_and(attached) {
            web_rtc_signal_acceptor::register_session_addr(&self.address_book, endpoint);
        }
        address
    }

    /// Drop sync state for an endpoint whose confirmed departure finished on `NeighborDown`,
    /// without queuing it in `teardown_pending` (the caller tears down its pool immediately).
    pub(crate) fn drop_departed_endpoint_state(&mut self, endpoint: EndpointId) {
        self.drop_endpoint_state(endpoint);
    }

    /// The state of `endpoint` that sync code can drop: what makes this node reconnect, its backoff, proof, rival
    /// flag, path watch and kind, and what its `WebRTC` rounds said. It queues no teardown of the pool. The relink
    /// cooldown stays: it limits how often an endpoint that comes and goes is dialed, so a release must not end it.
    fn drop_endpoint_state(&mut self, endpoint: EndpointId) {
        self.clear_reconnect_state(endpoint);
        self.webrtc_admission.forget_pace(endpoint);
        self.nudges.forget(&endpoint);
        self.graft_backoff.reset(endpoint);
        self.proven_endpoints.forget_endpoint(endpoint);
        self.forget_rival_holder(endpoint);
        self.path_watches.end(endpoint);
        self.webrtc_admission.forget_refusal(endpoint);
        self.departed_endpoints.remove(&endpoint);
    }

    /// Drop everything the roster keeps about `key`, which left: its place in the roster, its
    /// stamps and runs, its claim to the rendezvous, its name, and every dial hint that its
    /// `PeerInfo` made, under each nickname it used. Returns the address of each hint that went.
    /// Tests only: the gap of zero links began at `since`, so a test need not wait for a heal.
    #[cfg(test)]
    pub(crate) fn start_zero_links_gap_at(&mut self, since: Instant) {
        self.zero_links_since = Some(since);
    }

    pub(crate) fn forget_key(&mut self, key: AuthorKey) -> Vec<EndpointAddr> {
        self.peers.remove(&key);
        self.proofs.forget(&key);
        self.heard.remove(&key);
        self.peer_stamp.remove(&key);
        self.quiet.remove(&key);
        self.quiet_since.end(&key);
        self.exposure.forget(&key);
        self.clock_evidence.step_back.remove(&key);
        self.clock_evidence.live_run.remove(&key);
        self.clock_evidence.lapsed_quiet.remove(&key);
        self.proven_endpoints.forget_trust(&key);
        self.forget_card_addresses_of(key);
        self.seal_keys.remove(&key);
        self.pending_seal_keys
            .retain(|(waiting, _, _)| *waiting != key);
        self.rival_holders.remove(&key);
        self.names.remove(&key);
        self.clock_evidence.name_stamp.remove(&key);
        // The endpoint that was retained for this key goes with it, and comes back with the hints: the caller
        // tears the endpoints down, and `end_unbound_endpoints` keeps the shared-binding check.
        let retained: Option<EndpointAddr> = self.refused_endpoints.get(&key).cloned();
        self.release_refused_endpoint(&key);
        let mut left_hints = self.forget_hints_of(key);
        left_hints.extend(retained);
        self.rebind_refused_endpoints();
        left_hints
    }

    /// Drop every dial hint that `key` made, under each nickname it used, and return the address
    /// of each. A key that renamed owns a hint under each nickname it used.
    pub(crate) fn forget_hints_of(&mut self, key: AuthorKey) -> Vec<EndpointAddr> {
        // The owned nicknames are read before any hint goes, since a removal changes the owner map.
        let owned_hints = self.hint_owner.iter().filter(|(_, owner)| **owner == key);
        let owned: Vec<Nickname> = owned_hints.map(|(nickname, _)| nickname.clone()).collect();
        let forget = |nickname: &Nickname| self.forget_peer_endpoint(nickname.as_str());
        owned.iter().filter_map(forget).collect()
    }

    /// Whether `key` is not live and another live peer uses `nickname`. A late `PeerInfo` of a
    /// lapsed or pruned key can pass the staleness test, and it must not bind a nickname that a
    /// live peer holds: a directed send would reach the old node until that peer sends its own.
    pub(crate) fn nickname_is_taken_by_live_other(
        &self,
        nickname: &Nickname,
        key: AuthorKey,
    ) -> bool {
        let mut users = self.peers.iter().filter_map(|other| self.names.get(other));
        !self.peers.contains(&key) && users.any(|name| name == nickname)
    }

    /// The address a directed send to `key` dials, from the first source that has one:
    /// - the dial hint under the nickname of `key`, when `key` made it;
    /// - the endpoint that `key` proved in its `PeerInfo`;
    /// - the endpoint of a `PeerInfo` of `key` that bound no hint, because another live key holds
    ///   the nickname.
    ///
    /// Sets the author whose State and Meta frames this node drops after the dedup gate, or none. A test of
    /// the repair of a lost frame sets it, so that the frame is seen by the dedup gate and then lost.
    #[cfg(feature = "iroh-test-utils")]
    pub fn drop_slices_from(&mut self, author: Option<AuthorKey>) {
        self.drop_slices_from = author;
    }

    /// Sets the author whose Left this node drops after the dedup gate, or none.
    #[cfg(feature = "iroh-test-utils")]
    pub fn drop_left_from(&mut self, author: Option<AuthorKey>) {
        self.drop_left_from = author;
    }

    /// A quiet key keeps its address, so a peer that returns keeps its route. A key that left the
    /// roster has none. An endpoint that another key proved is not an address of `key`: a process
    /// that restarts keeps its endpoint and makes a new key, and until the old key times out, its
    /// hint still names the endpoint of the new process.
    pub(crate) fn address_of(&self, key: &AuthorKey) -> Option<EndpointAddr> {
        let hint = self.names.get(key).and_then(|nickname| {
            let owned = self.hint_owner.get(nickname) == Some(key);
            if owned {
                self.peer_endpoints.get(nickname).cloned()
            } else {
                None
            }
        });
        let proven = self.proven_endpoints.trusted(key).map(EndpointAddr::new);
        let retained = self.refused_endpoints.get(key).cloned();
        let address: EndpointAddr = hint.or(proven).or(retained)?;
        let holder = self.proven_endpoints.trusted_signer(address.id);
        holder
            .is_none_or(|signer| signer == *key)
            .then_some(address)
    }

    /// The dial address of each member of the roster: one for each key that is a peer or quiet,
    /// as [`address_of`](Self::address_of) gives it, and the hint of a nickname that no key of the
    /// roster uses yet. A lapsed key (quiet past the quiet TTL) keeps its hint for its return, but
    /// it is not dialed: a peer that is gone for good would be dialed for ever, at an address that
    /// another program can own by then (habilis-network#69). A nickname is a label that two live keys can share, so a list
    /// by nickname holds one row where the roster holds two members. Two members never share an
    /// endpoint here: a row appears once for each endpoint.
    pub(crate) fn member_addresses(&self) -> Vec<EndpointAddr> {
        let mut seen: HashSet<EndpointId> = HashSet::new();
        let mut addresses: Vec<EndpointAddr> = self.member_address_stream().collect();
        addresses.retain(|address| seen.insert(address.id));
        addresses
    }

    /// The dial address of the member whose endpoint is `endpoint`, if the roster has one. It
    /// builds no list: the walk stops at the first row that names the endpoint.
    pub(crate) fn member_address_of(&self, endpoint: EndpointId) -> Option<EndpointAddr> {
        self.member_address_stream()
            .find(|address| address.id == endpoint)
    }

    /// The rows of [`Self::member_addresses`] before the removal of repeats: the address of each
    /// key that is not lapsed, then the hint of each nickname that no key owns yet.
    fn member_address_stream(&self) -> impl Iterator<Item = EndpointAddr> + '_ {
        // A lapsed key that came back is a peer again, and it is dialed.
        let gone_for_good = |key: &AuthorKey| {
            self.clock_evidence.lapsed_quiet.contains(key)
                && !self.peers.contains(key)
                && !self.quiet.contains(key)
        };
        let dialed = self.names.keys().filter(move |key| !gone_for_good(key));
        let by_key = dialed.filter_map(|key| self.address_of(key));
        let unowned = self
            .peer_endpoints
            .iter()
            .filter(|(nickname, _)| !self.hint_owner.contains_key(*nickname));
        by_key.chain(unowned.map(|(_, address)| address.clone()))
    }

    /// The key that a send by nickname goes to: the one live key that uses `nickname`, as
    /// [`key_of`](Self::key_of) gives it, or, when no live key uses it, the one quiet key that
    /// does, because a peer that went quiet may return and was sent to before a frame named a key.
    /// Two quiet keys are as ambiguous as two live keys.
    ///
    /// # Errors
    /// [`KeyOfError::Unknown`] when no key of the roster uses the nickname, and
    /// [`KeyOfError::Ambiguous`] when two or more live keys, or two or more quiet keys with no
    /// live key, do.
    pub fn addressee_key(&self, nickname: &Nickname) -> Result<AuthorKey, KeyOfError> {
        let live = self.live_keys_named(nickname);
        let quiet = self.quiet_keys_named(nickname);
        key_of_error::sole_live_else_quiet(KeysNamed { live, quiet })
    }

    /// The keys of the live peers: not the quiet ones, and not a key that left. Two live keys
    /// that share a nickname are two entries. An app that tracks peers by key reads the live set
    /// here, as [`live_nicknames`](Self::live_nicknames) gives it by name.
    pub fn live_keys(&self) -> impl Iterator<Item = &AuthorKey> {
        self.peers.iter()
    }

    /// The nickname that the roster holds for `key`, live or quiet. A quiet peer may return and a
    /// line about it still prints its name, so unlike [`nickname_of`](Self::nickname_of) this
    /// keeps answering for a quiet key. A key that left the roster has none: `forget_key` drops
    /// it, and an app that wants the name of a departed key keeps what `on_peer_left` gave it.
    #[must_use]
    pub fn known_nickname_of(&self, key: &AuthorKey) -> Option<Nickname> {
        self.names.get(key).cloned()
    }

    /// Whether `key` is a member we can still reach: a live peer, a quiet peer that may return, or
    /// a key with an address to dial. A directed frame to any other key has no one to wait for.
    pub(crate) fn knows_key(&self, key: &AuthorKey) -> bool {
        self.peers.contains(key) || self.quiet.contains(key) || self.address_of(key).is_some()
    }

    /// Whether the dial hint of `nickname` was made by a key other than `key` that is live. A quiet
    /// or gone owner does not hold it against a live key: the nickname answers there now.
    pub(crate) fn hint_is_held_by_other(&self, nickname: &Nickname, key: AuthorKey) -> bool {
        self.hint_owner
            .get(nickname)
            .is_some_and(|owner| *owner != key && self.peers.contains(owner))
    }

    /// How long the quiet peer `key` has been silent at `now`, suspends included.
    pub(crate) fn quiet_silence(&self, key: &AuthorKey, now: Instant) -> Option<Duration> {
        self.quiet_since.silence(key, now)
    }

    /// The live keys that use `nickname`.
    fn live_keys_named<'a>(
        &'a self,
        nickname: &'a Nickname,
    ) -> impl Iterator<Item = AuthorKey> + 'a {
        let named = self
            .peers
            .iter()
            .filter(|key| self.names.get(*key) == Some(nickname));
        named.copied()
    }

    /// The quiet keys that use `nickname`.
    fn quiet_keys_named<'a>(
        &'a self,
        nickname: &'a Nickname,
    ) -> impl Iterator<Item = AuthorKey> + 'a {
        let named = self
            .quiet
            .iter()
            .filter(|key| self.names.get(*key) == Some(nickname));
        named.copied()
    }

    /// The keys of the roster, live or quiet, that use `nickname`.
    pub(crate) fn keys_named(&self, nickname: &Nickname) -> Vec<AuthorKey> {
        let roster = self.peers.iter().chain(self.quiet.iter());
        roster
            .filter(|key| self.names.get(*key) == Some(nickname))
            .copied()
            .collect()
    }

    /// Whether a live peer of the roster uses `nickname`. Two live keys under one nickname are two
    /// peers, so this asks whether at least one of them is there.
    #[must_use]
    pub fn is_peer(&self, nickname: &str) -> bool {
        self.peers.iter().any(|key| {
            self.names
                .get(key)
                .is_some_and(|name| name.as_str() == nickname)
        })
    }

    /// Whether two or more live peers use `nickname`. A directed send names a nickname, so it
    /// cannot tell which of them it means.
    pub(crate) fn nickname_is_ambiguous(&self, nickname: &Nickname) -> bool {
        self.key_of(nickname) == Err(KeyOfError::Ambiguous)
    }

    /// The one live key that uses `nickname`. A nickname is a label, so the lookup names a key
    /// only when the answer is certain. A quiet key is no live key, so it neither is the answer
    /// nor makes the nickname ambiguous.
    ///
    /// # Errors
    /// [`KeyOfError::Unknown`] when no live key uses the nickname, and [`KeyOfError::Ambiguous`]
    /// when two or more do.
    pub fn key_of(&self, nickname: &Nickname) -> Result<AuthorKey, KeyOfError> {
        key_of_error::sole(self.live_keys_named(nickname))
    }

    /// The nickname that a live key uses now, or `None` for a quiet key and for a key we never
    /// saw.
    #[must_use]
    pub fn nickname_of(&self, key: &AuthorKey) -> Option<Nickname> {
        if !self.peers.contains(key) {
            return None;
        }
        self.names.get(key).cloned()
    }

    /// Remember that `key` said goodbye. A key is minted per run, so it never speaks again.
    pub(crate) fn note_left(&mut self, key: AuthorKey) {
        self.left_keys.peers.insert(key);
    }

    /// Remember that `key`, which is no peer of ours, said goodbye.
    pub(crate) fn note_stranger_left(&mut self, key: AuthorKey) {
        self.left_keys.strangers.insert(key);
    }

    pub(crate) fn key_said_goodbye(&self, key: AuthorKey) -> bool {
        self.left_keys.peers.contains(&key) || self.left_keys.strangers.contains(&key)
    }

    /// Whether `key` is in the roster: a live peer, a quiet peer, or a key that lapsed quiet and may
    /// return.
    pub(crate) fn in_roster(&self, key: &AuthorKey) -> bool {
        self.peers.contains(key)
            || self.quiet.contains(key)
            || self.clock_evidence.lapsed_quiet.contains(key)
    }

    /// Whether a frame at `at` is past the join horizon, so the app shows it.
    pub(crate) fn is_surfaceable(&self, at: UnixSecs) -> bool {
        at >= self.joined_at
    }

    /// Whether the store keeps the slice of `key`: the own key, a live peer, and a quiet peer. A key that lapsed
    /// quiet can return, but it keeps no slice: its frames wait in the pending set, and its slice comes back by the
    /// digest round when it returns.
    pub(crate) fn keeps_slice(&self, key: &AuthorKey) -> bool {
        *key == self.identity.author_key() || self.peers.contains(key) || self.quiet.contains(key)
    }

    /// Drops the slices of every key that is out of the slice gate, so a key that lapsed quiet loses its slice here.
    /// While one node holds a slice that another has released, their roots differ and the digest round reads pages and
    /// pulls nothing, which costs answers only. This happens for up to one sweep interval, because nodes lapse a key at
    /// different times, and for longer in an asymmetric partition, until the holder that still hears the key lapses it
    /// too.
    pub(crate) fn release_strangers(&mut self) {
        let held = self.docs.held_keys();
        let strangers: Vec<AuthorKey> = held
            .into_iter()
            .filter(|key| !self.keeps_slice(key))
            .collect();
        for key in &strangers {
            self.docs.release(key);
        }
    }

    /// A new gossip subscription replaced the old one, which can have dropped a `NeighborDown`.
    /// The new one names each present neighbor with a `NeighborUp`.
    pub(crate) fn await_link_confirmation(&mut self, rendezvous: EndpointId) {
        self.unconfirmed_links.clone_from(&self.linked_endpoints);
        if self.rendezvous_flags.contains(&RendezvousFlag::Linked) {
            self.unconfirmed_links.insert(rendezvous);
        }
    }

    /// A `NeighborDown` for `peer`: the gossip link is gone, the path verdict
    /// stays. It describes the pooled unicast connection, which outlives the
    /// link; erasing it parked every directed frame on a link flap until the
    /// alive tick re-probed (about 40 s with the relink cooldown).
    ///
    /// An endpoint that nothing names is the exception: nothing else would ever drop its records,
    /// and ids are free. The sweep drops them, unless a nickname binds it by then.
    pub(crate) fn unlink(&mut self, peer: EndpointId) {
        self.linked_endpoints.remove(&peer);
        let named = self.endpoint_is_bound(peer) || self.member_address_of(peer).is_some();
        if !named && self.rendezvous_id != Some(peer) {
            self.insert_orphan(peer);
        }
        if self.linked_endpoints.is_empty() {
            self.zero_links_since.get_or_insert_with(Instant::now);
        }
        self.webrtc_admission.set_neighbors(&self.linked_endpoints);
        self.refresh_link_count();
    }

    /// Whether the census calls the state a silent partition: a meshed member that knows
    /// `roster_len` peers has held no link for longer than
    /// [`silent_partition_after`](crate::util::tuning::silent_partition_after). A shorter gap is
    /// a heal on its way, or a link closed on purpose.
    pub(crate) fn silent_partition_due(&self, roster_len: usize, now: Instant) -> bool {
        self.overlay.is_meshed()
            && roster_len > 0
            && self.linked_endpoints.is_empty()
            && self.zero_links_since.is_some_and(|since| {
                now.saturating_duration_since(since) >= tuning::silent_partition_after()
            })
    }

    /// Whether a reclaim tick asks another known peer for a link: the fast reclaim window is
    /// open and this member held links and lost every one. A low priority request is refused by
    /// a peer whose view is full, and the peers that were lost are full first; waiting for the
    /// heal tick would leave the member alone for up to a heal interval.
    pub(crate) fn isolated_refill_due(&self, now: Instant) -> bool {
        self.linked_endpoints.is_empty()
            && self.zero_links_since.is_some()
            && self.fast_window_open(now)
    }

    /// Whether a reclaim tick asks with the starved `Join` of a node that lost every link: the
    /// fallback is ready (see [`Self::starved_join_ready`]). The fast window of
    /// [`Self::isolated_refill_due`] is 1 heal period long at most, and the fallback comes 20 s after the
    /// first ask, so the window does not hold it.
    pub(crate) fn isolated_join_due(&self, now: Instant) -> bool {
        self.linked_endpoints.is_empty()
            && self.zero_links_since.is_some()
            && self.starved_join_ready(now)
    }

    /// A gossip link to `peer` is up.
    pub(crate) fn link(&mut self, peer: EndpointId) {
        // The link is here: no `Join` waits for it any more.
        self.later_rungs.join_wanted.remove(&peer);
        self.door_links.linked(peer);
        if self.rendezvous_id != Some(peer) {
            self.door_links.end_hold();
        }
        self.linked_endpoints.insert(peer);
        self.zero_links_since = None;
        self.regraft_at.remove(&peer);
        self.graft_backoff.reset(peer);
        self.webrtc_admission.set_neighbors(&self.linked_endpoints);
        self.refresh_link_count();
    }

    /// A member's `PeerInfo` read: `flag.held` says it holds the rendezvous. A flag from a
    /// proven sender is remembered whether we hold the rendezvous or not. When we hold it too and
    /// the sender has a lower id, our next ask of who serves the rendezvous comes now
    /// ([`Self::bring_ask_to_now`]): the answer decides, as for every ask. A flag is a report, and it
    /// can be old, so it never makes a holder yield by itself.
    pub(crate) fn note_rival_beacon_flag(
        &mut self,
        own: EndpointId,
        signer: AuthorKey,
        sender: EndpointId,
        flag: RivalFlag,
        now: Instant,
    ) {
        if !flag.held {
            self.rival_holders.remove(&signer);
            return;
        }
        if !flag.proven || sender == own {
            return;
        }
        if self.rival_holders.insert(signer, sender) != Some(sender) {
            // What was read before this holder came says nothing once it leaves. A flag repeats
            // with each `PeerInfo`, so only the first one counts.
            self.claim_readings = ClaimReadings::default();
            self.takeover.holder_came();
        }
        // It is in the mesh: no `Join` waits for it any more.
        self.later_rungs.join_wanted.remove(&sender);
        self.door_links.take_join(sender);
        if !self
            .rendezvous_flags
            .contains(&RendezvousFlag::HostsRendezvous)
        {
            return;
        }
        if (beacon::Contest { own, rival: sender }).own_yields() {
            self.bring_ask_to_now(now);
        }
    }

    /// A sign that another group of this mesh may exist: a member that we do not know linked to
    /// our beacon, or the LAN named a member that we are not linked to. The next ask of who serves
    /// the rendezvous comes now ([`Self::bring_ask_to_now`]), so a split is read within one ask.
    pub(crate) fn note_second_group_sign(&mut self, now: Instant) {
        if self
            .rendezvous_flags
            .contains(&RendezvousFlag::HostsRendezvous)
        {
            self.bring_ask_to_now(now);
        }
    }

    /// Bring the next ask of who serves the rendezvous to `now`, at most once per ask period: a
    /// flag arrives with every `PeerInfo` of a holder (each change, and each refresh, 5 minutes or
    /// more apart) and a burst of arrivals is a burst of signs, and none of them may ask again and
    /// again. Nothing moves where no ask is armed, or where it is due already.
    fn bring_ask_to_now(&mut self, now: Instant) {
        let Some(due) = self.next_holder_probe else {
            return;
        };
        if due <= now
            || self
                .ask_hurried_at
                .is_some_and(|at| now.saturating_duration_since(at) < heal_interval())
        {
            return;
        }
        self.ask_hurried_at = Some(now);
        self.next_holder_probe = Some(now);
    }

    /// How many live members have a lower endpoint id than `own`: the turn of this member to claim
    /// the rendezvous. Only a proven id counts, as only a proven holder is believed.
    pub(crate) fn members_below(&self, own: EndpointId) -> usize {
        // A member that restarted has two keys and one endpoint for a while: it counts once.
        let below: HashSet<EndpointId> = self
            .peers
            .iter()
            .filter_map(|key| {
                self.proven_endpoints
                    .trusted(key)
                    .or_else(|| self.proven_endpoints.get(key))
            })
            .filter(|endpoint| *endpoint < own)
            .collect();
        below.len()
    }

    /// Whether some member is known to hold the rendezvous: it said so, and its word counts.
    pub(crate) fn rival_holder_known(&self, now: Instant) -> bool {
        let mut holders = self.rival_holders.iter();
        holders.any(|(key, holder)| self.word_counts(key, *holder, now))
    }

    /// Whether the word of the member `key` at `holder`, that it holds the rendezvous, counts at `now`: while we have a
    /// link to it, and for [`HOLDER_WORD`] after its last frame. Its next frame makes the word count again.
    fn word_counts(&self, key: &AuthorKey, holder: EndpointId, now: Instant) -> bool {
        let lately = |at: &Instant| now.saturating_duration_since(*at) < HOLDER_WORD;
        self.linked_endpoints.contains(&holder) || self.heard.real(key).is_some_and(lately)
    }

    /// Remember whether a holder is known at `now`, for the next reclaim tick. When the word of the
    /// last one ended since the tick before, by a goodbye, by a `PeerInfo` without the flag or by its
    /// age, a new arbitration starts: no reading from before it counts, and the reclaim window opens
    /// for the first ask of a claim. In the window of a wake that waits for the end of the window
    /// ([`Self::arm_after_wake`]).
    pub(crate) fn note_known_holder(&mut self, now: Instant) {
        if self.rival_holder_known(now) {
            self.rendezvous_flags.insert(RendezvousFlag::HolderKnown);
        } else if !self.just_woke(now) && self.rendezvous_flags.remove(&RendezvousFlag::HolderKnown)
        {
            self.claim_readings = ClaimReadings::default();
            self.takeover.reset();
            self.arm_reclaim(now);
        }
    }

    /// Whether `endpoint` is in our mesh, as a neighbor or as a member that says that it holds the
    /// rendezvous.
    pub(crate) fn holder_is_in_mesh(&self, endpoint: EndpointId) -> bool {
        self.linked_endpoints.contains(&endpoint)
            || self
                .rival_holders
                .values()
                .any(|holder| *holder == endpoint)
    }

    /// Whether a link to a member is up now. The one to the rendezvous does not count.
    pub(crate) fn has_member_link(&self) -> bool {
        self.linked_endpoints
            .iter()
            .any(|peer| Some(*peer) != self.rendezvous_id)
    }

    /// Open the fast `beacon::ensure` burst.
    pub(crate) fn arm_reclaim(&mut self, now: Instant) {
        self.open_reclaim_until(now + RECLAIM_WINDOW);
    }

    /// Keep the reclaim window open until `end` at least; the only writer of [`Self::reclaim_until`].
    fn open_reclaim_until(&mut self, end: Instant) {
        self.reclaim_until = self.reclaim_until.max(Some(end));
        self.probe_backoff.reset();
    }

    /// The member started: open the fast window, and arm the tries that follow it for a member
    /// that never linked.
    pub(crate) fn arm_after_start(&mut self, now: Instant) {
        self.arm_reclaim(now);
        self.join_retry.start(now, join_retry_spread());
    }

    /// The process woke: the same, with a window that walks no claim. The relay can still be away,
    /// and a probe that finds holders with no relay then reads the rendezvous as free: at the pace
    /// of the fast window, a second reading would claim it in seconds. A claim window that is open,
    /// or that a lost link opens later, claims as ever. The window lasts for a heal period, because
    /// a network can take longer than [`RECLAIM_WINDOW`] to come back.
    pub(crate) fn arm_after_wake(&mut self, now: Instant) {
        self.wake_until = Some(now + heal_interval());
        self.join_retry.start(now, join_retry_spread());
    }

    /// Whether a reclaim tick at `now` asks before a claim: each one in the reclaim window, and the next one after a
    /// first free reading that this window gave.
    pub(crate) fn reclaim_asks_at(&self, now: Instant) -> bool {
        self.reclaim_until.is_some_and(|end| now < end) || self.claim_readings.second_is_due
    }

    /// Whether `now` is in the window of a wake ([`Self::arm_after_wake`]).
    pub(crate) fn just_woke(&self, now: Instant) -> bool {
        self.wake_until.is_some_and(|until| now < until)
    }

    /// Whether the reclaim ticker works fast at `now`: in a claim window or in the window of a
    /// wake.
    pub(crate) fn fast_window_open(&self, now: Instant) -> bool {
        self.just_woke(now) || self.reclaim_until.is_some_and(|until| now < until)
    }

    /// Whether a member that never linked has a try due at `now`.
    pub(crate) fn join_retry_due(&mut self, now: Instant) -> bool {
        if self.overlay != Overlay::NeverMeshed {
            self.join_retry.stop();
            return false;
        }
        self.join_retry.take_due(now, join_retry_spread())
    }

    /// Whether a test holds this node's claims back (`Beacons::HoldClaims`).
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub(crate) fn claims_are_held(&self) -> bool {
        self.test_holds.contains(&TestHold::Claims)
    }

    /// Whether a test holds this node's claims back: never, outside a test build.
    #[cfg(not(all(feature = "iroh-test-utils", not(target_arch = "wasm32"))))]
    pub(crate) fn claims_are_held(&self) -> bool {
        let _ = self;
        false
    }

    /// Whether this node should hold, or come back to, the rendezvous link:
    /// while it has fewer than [`Self::rendezvous_release_links`] links to
    /// others, while a return is owed, and always on the node that hosts it.
    /// Every graft and offer to the rendezvous is gated on this one answer.
    pub(crate) fn rendezvous_wanted(&self) -> bool {
        self.visit_facts().wanted(Instant::now())
    }

    /// What the decisions about the visit to the rendezvous read.
    fn visit_facts(&self) -> VisitFacts<Instant> {
        let flags = &self.rendezvous_flags;
        VisitFacts {
            hosts: flags.contains(&RendezvousFlag::HostsRendezvous),
            linked: flags.contains(&RendezvousFlag::Linked),
            released: flags.contains(&RendezvousFlag::Released),
            comeback_until: self.rendezvous_comeback_until,
            dwell_until: self.rendezvous_dwell_until,
            links: self.linked_endpoints.len(),
            release_links: self.rendezvous_release_links,
        }
    }

    /// A live holder of the rendezvous was read, and it is not us: a ladder walk answered "ours",
    /// or a probe found a beacon, of the member `named` if the answer said whose it is. If no
    /// member of our mesh is known to host it, the holder is outside our mesh, and a node that
    /// let go of the rendezvous on purpose would never learn of it: it owes a return, which the heal tick pays with a join. Nothing is owed while we host
    /// it, while we still hold the link, while we want the rendezvous anyway (so a joiner under
    /// the release count gets no longer visit), or while a holder of our own mesh is known: that
    /// is the healthy case. An answer that names a member of our mesh owes nothing either, also one
    /// whose word does not count any more: that holder is not outside our mesh. The answer records
    /// no holder.
    ///
    /// Owing makes [`Self::rendezvous_wanted`] true, so the next read owes nothing more: the debt
    /// is paid by the link, or it runs out after its window and the next read owes it once again.
    pub(crate) fn note_holder_outside_mesh(&mut self, named: Option<EndpointId>, now: Instant) {
        let names_a_member = named.is_some_and(|holder| self.holder_is_in_mesh(holder));
        if names_a_member
            || self.rendezvous_flags.contains(&RendezvousFlag::Linked)
            || self.rendezvous_wanted()
            || self.rival_holder_known(now)
        {
            return;
        }
        tracing::info!(
            target: "habilis_network::gossip",
            links = self.linked_endpoints.len(),
            "a holder of the rendezvous that no member of our mesh hosts: owe a return"
        );
        self.owe_rendezvous_return(now);
        // The graft is the reclaim ticker's: it re-grafts within `RECLAIM_INTERVAL`, where
        // the heal tick would come round up to a heal interval later.
        self.arm_reclaim(now);
    }

    /// The claim of `endpoint` to hold the rendezvous is void: the member is gone, or silent.
    /// A holder that crashes never sends a `PeerInfo` without the flag, so the flag is dropped
    /// with the member, whatever else is remembered of it.
    pub(crate) fn forget_rival_holder(&mut self, endpoint: EndpointId) {
        self.rival_holders.retain(|_, holder| *holder != endpoint);
    }

    /// A return to the rendezvous is owed from now, for
    /// [`RENDEZVOUS_COMEBACK`](crate::util::tuning::RENDEZVOUS_COMEBACK).
    pub(crate) fn owe_rendezvous_return(&mut self, now: Instant) {
        self.rendezvous_comeback_until = Some(now + tuning::RENDEZVOUS_COMEBACK);
    }

    /// The periodic return, if it fell due, is owed like any other return: for a bounded time,
    /// and the next one is set one period later. A visit that finds no link is then wanted for
    /// the comeback window and no longer, and a member does not graft and offer at every tick for
    /// ever. Called on the heal tick.
    pub(crate) fn pay_periodic_return(&mut self, now: Instant, local: EndpointId) {
        if self.rendezvous_return_due.is_some_and(|due| now >= due) {
            self.owe_rendezvous_return(now);
            self.rendezvous_return_due = Some(now + super::rendezvous_return_after(local));
        }
    }

    /// The rendezvous link came up. If a return was owed, it is paid, and the
    /// visit lasts its dwell time at least.
    pub(crate) fn note_rendezvous_link_up(&mut self, now: Instant) {
        self.rendezvous_flags.insert(RendezvousFlag::Linked);
        self.rendezvous_flags.remove(&RendezvousFlag::Released);
        // A link: the tries of a member that had none are over.
        self.join_retry.stop();
        let periodic_visit = self
            .rendezvous_return_due
            .take()
            .is_some_and(|due| now >= due);
        let owed_visit = self.rendezvous_comeback_until.take().is_some();
        self.rendezvous_dwell_until =
            (owed_visit || periodic_visit).then(|| now + tuning::RENDEZVOUS_DWELL);
    }

    /// Whether this node holds the rendezvous link, has not let go of it yet, is
    /// not its host, has links enough to others, and has stayed as long as a
    /// visit lasts: it lets go.
    /// Checked wherever a link comes up and on the heal tick, because a node
    /// that came back to a mesh whose links are all up would otherwise wait for
    /// a link event that never comes.
    pub(crate) fn should_release_rendezvous(&self, now: Instant) -> bool {
        self.visit_facts().should_release(now)
    }

    /// The release, once gossip has been told to leave the rendezvous
    /// (`GossipSender::leave_peers`). The leave ends the link by itself, if
    /// gossip held one: `Ok` from `leave_peers` only says that the command
    /// reached the gossip actor. So this does not wait for a close to be seen:
    /// it marks the release at once, before the `NeighborDown` that follows is
    /// read, so that one reads as a choice.
    pub(crate) fn mark_rendezvous_released(&mut self, local: EndpointId) {
        self.rendezvous_flags.insert(RendezvousFlag::Released);
        self.rendezvous_return_due = Some(Instant::now() + super::rendezvous_return_after(local));
        tracing::info!(
            target: "habilis_network::gossip",
            local = %local.fmt_short(),
            links = self.linked_endpoints.len(),
            "enough links to members: released the rendezvous"
        );
    }

    /// The rendezvous arbitration was reopened or settled, so the previous
    /// probe's free reading describes a world that is gone. Pairing it with
    /// one fresh reading claims on what is effectively a single probe, which
    /// is the rival copy the two-verdict rule exists to stop.
    ///
    /// The same goes for a refusal of our offers: after a failover the
    /// rendezvous keeps its id, and the old holder's "at my cap" is not the new
    /// holder's.
    pub(crate) fn forget_rendezvous_verdict(&mut self) {
        self.claim_readings = ClaimReadings::default();
        self.holder_reading.note_free();
        self.takeover.reset();
        self.probe_backoff.reset();
        if let Some(rendezvous) = self.rendezvous_id {
            self.webrtc_admission.forget_refusal(rendezvous);
        }
    }

    /// Somebody else now holds the rendezvous identity, or nobody does: a signalling round to it
    /// that was started against the previous holder cannot find the new one, and holds the slot for
    /// the whole round deadline. End it, so that the next offer is made at once.
    pub(crate) fn cancel_rendezvous_round(&self) {
        if let Some(rendezvous) = self.rendezvous_id {
            self.webrtc_admission.cancel_round(rendezvous);
        }
    }

    /// [`Self::cancel_rendezvous_round`] for a beacon that is no other one than before: a round that reached the
    /// rendezvous reached that beacon, and stays.
    pub(crate) fn cancel_unreached_rendezvous_round(&self) {
        if let Some(rendezvous) = self.rendezvous_id {
            self.webrtc_admission.cancel_unreached_round(rendezvous);
        }
    }

    /// A direct-path probe of `peer` starts: the one place that writes a `Pending` mark. The mark ends with the result
    /// of this probe, with a link, with an outage, or with the endpoint.
    pub(crate) fn start_probe(&mut self, peer: EndpointId) -> ProbeId {
        self.last_probe = self.last_probe.next();
        self.direct
            .insert(peer, DirectState::Pending(self.last_probe));
        self.last_probe
    }

    /// Whether a direct-path probe of `peer` runs, or its result waits to be read: the mark of that probe says it.
    pub(crate) fn probe_in_flight(&self, peer: EndpointId) -> bool {
        matches!(self.direct.get(&peer), Some(DirectState::Pending(_)))
    }

    /// Whether something is out that can prove a path to `peer`: a probe (its mark) or a session round (the
    /// admission table). A session round writes no mark, so a reader of the mark alone misses it.
    pub(crate) fn seeks_path(&self, peer: EndpointId) -> bool {
        self.probe_in_flight(peer) || self.webrtc_admission.negotiating(peer)
    }

    /// Forget the ask of the later relays, and every `Join` that waits for it. It goes where the
    /// member lets go of its beacon: an answer that comes after is dropped, and a proven path
    /// sends no `Join`.
    pub(crate) fn end_later_rung_asks(&mut self) {
        self.later_rungs = beacon::LaterRungs::default();
    }

    /// Whether a remote endpoint that is not our own beacon proved itself lately, or we hold
    /// a link to the beacon of another holder. The path verdicts in `direct` are no evidence:
    /// `Pending` is set before any dial, and a dial that nobody answers ends `RelayOnly`.
    pub(crate) fn member_answered(&self, now: Instant) -> bool {
        // `Linked` can outlive the beacon that it was set for, so a node that ever began to bind
        // one does not read it: it may then say `NobodyAnswered` where `NoPath` is true.
        let others_beacon = self.rendezvous_flags.contains(&RendezvousFlag::Linked)
            && !self.webrtc_admission.began_beacon();
        others_beacon || self.webrtc_admission.saw_answer(now)
    }

    /// Record `message` as seen and report whether it was *already* seen.
    /// `true` => this is a duplicate delivery the caller must drop. Keys on
    /// the author-bound `Message::dedup_key`, so a forgery reusing a
    /// victim's id hashes to a different key and cannot suppress the genuine
    /// message. Delegates to the bounded [`BoundedFifoSet`], inverting its
    /// "was newly inserted" answer into "was a duplicate".
    ///
    /// The seen set alone is the dedup: a frame that the bounded set has forgotten is delivered again.
    pub(crate) fn mark_seen(&mut self, message: &Verified) -> bool {
        let key = message.dedup_key();
        !self.seen.insert(key)
    }

    /// Try to reassemble the sharded body the `trigger` shard belongs to:
    /// buffer it in the dedicated [`reassembly`](Self::reassembly) store and,
    /// when it completes its group (and the group has not been surfaced
    /// before), return the synthesized logical `Message` — a surfacing view
    /// whose `id` is the group, so sender and receivers name it alike.
    pub(crate) fn reassemble(&mut self, trigger: &Verified) -> Option<Authored> {
        let shard = trigger.shard.as_ref()?;
        let group = (trigger.key(), shard.group.clone());
        // A guard for a caller that did not check the gate in recv.rs: a completed group is not surfaced twice.
        if self.receive_memory.reassembled_groups.contains(&group) {
            return None;
        }
        let ShardIngest::Complete(logical) = self.reassembly.ingest(trigger, Instant::now()) else {
            return None;
        };
        self.receive_memory.reassembled_groups.insert(group);
        Some(*logical)
    }

    /// Record a `conn_path` reading for `peer`; a reading that proves nothing
    /// leaves what was known — a probe verdict or a gated link — in place. The reading never downgrades what is known
    /// (see [`DirectState::after_reading`]): it fills a peer with no state and promotes a relay-only link to direct.
    ///
    /// When the relay is lookup only, a `Relay` reading is one of those: the
    /// lanes never ride the relay, so what admitted this peer was the accept
    /// gate or the probe, and `conn_path` cannot see which path iroh selected
    /// underneath. Demoting on it would stop every payload lane to a peer that
    /// is proven direct. `gossip::recv` gates its own call for this reason;
    /// the census tick in `daemon::timers` does not, so the gate lives here.
    pub(crate) fn observe_path(&mut self, peer: EndpointId, summary: gossip::PathSummary) {
        if !self.relay_transport.relay_allowed() && summary == gossip::PathSummary::Relay {
            return;
        }
        let known = self.direct.get(&peer).copied();
        if let Some(state) = DirectState::after_reading(known, summary)
            && known != Some(state)
        {
            self.direct.insert(peer, state);
        }
    }

    /// How many linked peers sit in each [`DirectState`], for the census.
    pub(crate) fn direct_counts(&self) -> DirectCounts {
        let mut counts = DirectCounts::default();
        for state in self.direct.values() {
            match state {
                DirectState::Direct => counts.direct += 1,
                DirectState::RelayOnly => counts.relay_only += 1,
                DirectState::Pending(_) => counts.pending += 1,
            }
        }
        counts
    }

    /// Whether a gossip broadcast can reach anyone right now. `meshed` is the
    /// strict answer (a real-peer link), but it is stricter than the overlay:
    /// a node whose only neighbor is the rendezvous relay already exchanges
    /// presence over that link, and a peer behind the same relay (a browser
    /// tab, say) may never form a direct link at all. The slice frames of the shared state
    /// are small and sent by the backfill, so they ride the relay link too. User content keeps waiting on `meshed`.
    /// A degraded node is excluded: its overlay is suspected dead, and the
    /// relay link alone is no proof it recovered.
    pub(crate) fn overlay_reachable(&self) -> bool {
        self.overlay.is_meshed()
            || (self.rendezvous_flags.contains(&RendezvousFlag::Linked)
                && !self.overlay.is_degraded())
    }

    /// Mark the mesh degraded: a fault path (starvation recovery, hard
    /// resume edge) found a meshed overlay suspect, so outbound user content buffers in
    /// `pending_outbound` instead of broadcasting into a dead overlay.
    /// `note_inbound` undoes it on the first proof of live traffic. A member that never meshed has no
    /// overlay to suspect and stays as it is; the resume edge clears `RendezvousFlag::Linked` next to it, so such a
    /// member does not read the stale link to the rendezvous as an overlay that carries traffic
    /// ([`Self::overlay_reachable`]).
    pub(crate) fn note_degraded(&mut self) {
        self.overlay = self.overlay.faulted();
    }

    /// An outage was found: the process was frozen (the resume edge), or no traffic came in for long (the starvation
    /// recovery). What the node measured of its peers before it is void. The overlay is suspect. No proof of a direct
    /// path holds: a send must not trust it, and the re-bridge that follows proves the path again. No `Pending` mark
    /// holds: its probe dialed the network of before, and the member is probed again at once. No relink cooldown holds,
    /// so that the re-bridge can ask each linked member: a later pass asks no linked member. No refusal of a graft
    /// holds: it is read from the silence of a peer, and in an outage each peer is silent. No wait after a failed round
    /// holds: the round took the paths of before.
    ///
    /// A `RelayOnly` verdict proves no path, so it stays, and `webrtc::retry::held_back` reads it. The heal tick of a
    /// node with no link is no outage edge: it re-bridges too, and it needs the proofs that are fresh.
    pub(crate) fn note_outage(&mut self) {
        self.note_degraded();
        self.relink.clear();
        self.graft_backoff.clear();
        self.note_network_changed();
        self.direct
            .retain(|_, verdict| *verdict == DirectState::RelayOnly);
    }

    /// Record an admitted inbound gossip message: refresh the starvation
    /// watchdog's signal and disarm its backoff. Called after dedup and the
    /// roster gate: a replayed copy and a refused session prove nothing. Also
    /// the moment a *degraded* node turns healthy again: inbound traffic
    /// is proof of a live path, so `meshed` is restored (the caller
    /// flushes `pending_outbound` on the flip). A fresh joiner that has
    /// never meshed is NOT flipped here — pre-mesh, relayed traffic can
    /// arrive before the overlay can carry our outbound, so the first
    /// real-peer `NeighborUp` keeps that job. Returns `true` on the
    /// degraded→meshed edge.
    pub(crate) fn note_inbound(&mut self, now: Instant) -> bool {
        self.last_inbound_at = now;
        self.recovery_trips = 0;
        self.last_recovery_at = None;
        let (overlay, healed) = self.overlay.inbound();
        self.overlay = overlay;
        if healed {
            // A node that held no link has had no unlink to start the gap that the census counts.
            // A gap that already runs keeps its start.
            if self.linked_endpoints.is_empty() {
                self.zero_links_since.get_or_insert(now);
            }
            return true;
        }
        false
    }

    /// Should the heal tick run a starvation recovery *now*? True only
    /// when this node has been part of a mesh (`announced`) and knows at
    /// least one real peer to re-dial, yet has received **nothing** for
    /// over `threshold` — the roster-collapse signature, keyed on
    /// traffic rather than the (fallible) link view. Repeated trips back
    /// off 1-2-4-8× so a genuinely-last-survivor node retries sparsely.
    /// Deliberately NOT gated on `meshed`: recovery clears `meshed`, so
    /// that gate would disarm the watchdog after a single attempt.
    pub(crate) fn starvation_due(&self, now: Instant, threshold: Duration) -> bool {
        if !self.standing.contains(&Standing::Announced) || self.known_endpoints.is_empty() {
            return false;
        }
        let since_recovery = self.last_recovery_at.map(|at| now.duration_since(at));
        watchdog::due(
            now.duration_since(self.last_inbound_at),
            since_recovery,
            self.recovery_trips,
            threshold,
        )
    }

    /// Record that a starvation recovery ran at `now` (arms the backoff).
    pub(crate) fn note_recovery(&mut self, now: Instant) {
        self.recovery_trips = self.recovery_trips.saturating_add(1);
        self.last_recovery_at = Some(now);
    }
}

// ── Consumer surface ───────────────────────────────────────────────────────
//
// The application driver (`NodeApp` / `NodeDriver`) is handed `&mut
// EventLoopState` on every hook, but it is not a free-for-all: the fields are
// crate-private and each thing an app legitimately needs is a named method.
// Two reasons. The types are the smaller one — several fields are
// `pub(crate)` collections in private modules, so a consumer could touch the
// field but never name it. The larger one is that a bare field says nothing
// about the invariant around it, and the channel store below is the example:
// every consumer that wanted a document wrote the same `match channel` first.
impl EventLoopState {
    /// This member's signing identity.
    #[must_use]
    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    /// The address book of the member endpoint: one per endpoint, made by
    /// `lookup::address_book`. Write to it with `add_peer_addr`.
    #[must_use]
    pub fn address_book(&self) -> &AddressBook {
        &self.address_book
    }

    /// The roster, as a set of nicknames. Two live keys of one nickname are one nickname here;
    /// [`Self::member_count`] counts the keys. See [`Self::roster_snapshot`] for the richer
    /// per-peer view.
    #[must_use]
    pub fn peers(&self) -> HashSet<&Nickname> {
        self.peers
            .iter()
            .filter_map(|key| self.names.get(key))
            .collect()
    }

    /// A peer's last known endpoint id, if one has been learned.
    #[must_use]
    pub fn peer_endpoint(&self, nickname: &Nickname) -> Option<EndpointId> {
        self.peer_endpoints
            .get(nickname.as_str())
            .map(|address| address.id)
    }

    /// Whether this member has meshed (has at least one gossip neighbour).
    #[must_use]
    pub fn is_meshed(&self) -> bool {
        self.overlay.is_meshed()
    }

    /// Whether the gossip topic is currently open for broadcast.
    #[must_use]
    pub fn is_gossip_open(&self) -> bool {
        self.standing.contains(&Standing::GossipOpen)
    }

    /// The multi-hop transport handle, when the mesh policy registered one.
    #[cfg(feature = "multihop")]
    #[must_use]
    pub fn multihop(&self) -> Option<&habilis_network_iroh_multihop_transport::MultihopHandle> {
        self.multihop.as_ref()
    }

    /// The Argon2id-derived broadcast key, for a password-protected mesh.
    #[must_use]
    pub fn broadcast_key(&self) -> Option<&SymmetricKey> {
        self.broadcast_key.as_ref()
    }

    /// The raw mesh password, retained for blob-ticket keying.
    #[must_use]
    pub fn mesh_password(&self) -> Option<&crypto::Password> {
        self.mesh_password.as_ref()
    }

    /// The creator's invite-minting mesh; `Some` only on the creator of an
    /// invite-only mesh.
    #[must_use]
    pub fn mint_mesh(&self) -> Option<&Mesh> {
        self.mint_mesh.as_ref()
    }

    /// Arm a ping round, replacing any already in flight.
    pub(crate) fn arm_ping_round(&mut self, round: PingRound) {
        self.ping_round = Some(Box::new(round));
    }

    /// Sender-side cache of serialized shard frames, for answering repair
    /// requests.
    pub fn shard_cache_mut(&mut self) -> &mut ShardCache {
        &mut self.shard_cache
    }

    /// Receiver-side partial-body store.
    pub fn reassembly_mut(&mut self) -> &mut ReassemblyStore {
        &mut self.reassembly
    }

    /// The selected path of a pair: the path watcher's last report if it has one,
    /// else any live connection of the admission table (see
    /// [`crate::transport::probe::pair_kind`]).
    pub(crate) fn pair_path_kind(&self, peer: EndpointId) -> Option<probe::PathKind> {
        probe::pair_kind(
            self.path_watches.kind(peer),
            self.webrtc_admission.selected_kind(peer),
        )
    }

    /// Record a peer's endpoint address, learned from its published card.
    ///
    /// The whole address, not just the id: the retry pass has to know whether a
    /// peer advertises IP, and rebuilding a bare address from the id there made
    /// every native peer look like a browser.
    ///
    /// The card names a nickname and no key. The hint belongs to the one key that answers to the
    /// nickname; with no such key yet it has no owner; with two live keys the card does not say
    /// which one it is, so it binds no hint.
    pub fn note_peer_endpoint(&mut self, nickname: Nickname, endpoint: EndpointAddr) {
        let keys = KeysNamed {
            live: self.live_keys_named(&nickname),
            quiet: self.quiet_keys_named(&nickname),
        };
        let owner = match key_of_error::sole_live_else_quiet(keys) {
            Ok(only) => Some(only),
            Err(KeyOfError::Unknown) => None,
            Err(_ambiguous) => return,
        };
        let id = endpoint.id;
        let changed = self
            .peer_endpoints
            .get(&nickname)
            .is_some_and(|before| *before != endpoint);
        self.store_peer_endpoint(owner, nickname, endpoint);
        // A peer at a new address is not the peer that refused.
        if changed {
            self.graft_backoff.reset(id);
            if self.rendezvous_id == Some(id) {
                self.probe_backoff.reset();
            }
        }
    }

    /// Keep the endpoint of a `PeerInfo` of `key` that bound no dial hint, for the day `key` is
    /// the only live key of its nickname.
    pub(crate) fn retain_refused_endpoint(&mut self, key: AuthorKey, endpoint: EndpointAddr) {
        let id = endpoint.id;
        // The oldest key goes out for a new one at the cap, and its endpoint is released.
        if let Some(oldest) = self.refused_keys.insert_evicting(key)
            && let Some(address) = self.refused_endpoints.remove(&oldest)
        {
            self.release_if_unowned(address.id);
        }
        let displaced = self.refused_endpoints.insert(key, endpoint);
        if let Some(old) = displaced
            && old.id != id
        {
            self.release_if_unowned(old.id);
        }
    }

    /// Give up the retained endpoint of `key`. Its state goes with it, unless a nickname binds the
    /// endpoint or another retained endpoint names it.
    pub(crate) fn release_refused_endpoint(&mut self, key: &AuthorKey) -> Option<EndpointId> {
        let address = self.refused_endpoints.remove(key)?;
        self.refused_keys.remove(key);
        self.release_if_unowned(address.id);
        Some(address.id)
    }

    /// Drop the state of `endpoint` unless a dial hint or a retained endpoint names it.
    fn release_if_unowned(&mut self, endpoint: EndpointId) {
        if !self.endpoint_is_bound(endpoint) {
            self.release_unbound_endpoint(endpoint);
        }
    }

    /// Place the endpoint that `key` published under `nickname`: as the dial hint of the nickname,
    /// or, when another key holds it, as the endpoint retained for `key`. A key that said
    /// goodbye never speaks again, so what it published is a replay and binds nothing. Another
    /// key under the same nickname binds no hint while the key that made the hint is in the
    /// roster, or while another live key holds the nickname: a directed send must not reach a
    /// node that only borrowed the label. One rule for a `PeerInfo` and for a meta card.
    pub(crate) fn place_endpoint(
        &mut self,
        key: AuthorKey,
        nickname: &Nickname,
        endpoint: EndpointAddr,
    ) {
        if self.key_said_goodbye(key) {
            return;
        }
        self.departed_endpoints.remove(&endpoint.id);
        let held = self.hint_is_held_by_other(nickname, key)
            || self.nickname_is_taken_by_live_other(nickname, key);
        if held {
            self.retain_refused_endpoint(key, endpoint);
        } else {
            self.bind_peer_endpoint(key, nickname.clone(), endpoint);
            self.release_refused_endpoint(&key);
        }
    }

    /// The x25519 key that `key` published in its `PeerInfo`, which a directed body for `key` is
    /// sealed to. `None` before the first `PeerInfo` of the key, and for a key that left.
    #[must_use]
    pub fn seal_key_of(&self, key: &AuthorKey) -> Option<&x25519_dalek::PublicKey> {
        self.seal_keys.get(key)
    }

    /// Keep the seal key that the signed `PeerInfo` of `key` names. A key that said goodbye never
    /// speaks again, so its `PeerInfo` is a replay and binds nothing. A member mints keys for free,
    /// so only a key that is a peer, quiet or named is kept: the roster bounds the map. The key of an
    /// unknown signer waits in a small queue for the join of its signer
    /// ([`Self::apply_pending_seal_key`]). A newer `PeerInfo` of a key replaces its key.
    pub(crate) fn note_seal_key(
        &mut self,
        key: AuthorKey,
        seal: x25519_dalek::PublicKey,
        now: Instant,
    ) {
        if self.key_said_goodbye(key) {
            return;
        }
        self.pending_seal_keys
            .retain(|(waiting, _, _)| *waiting != key);
        let known =
            self.peers.contains(&key) || self.quiet.contains(&key) || self.names.contains_key(&key);
        if known {
            self.seal_keys.insert(key, seal);
            return;
        }
        self.hold_seal_key(key, seal, now);
    }

    /// Put `seal` in the queue of the keys that wait for the join of their signer. The oldest one
    /// leaves when the queue is full.
    fn hold_seal_key(&mut self, key: AuthorKey, seal: x25519_dalek::PublicKey, now: Instant) {
        while self.pending_seal_keys.len() >= PENDING_SEAL_KEYS_CAP {
            self.pending_seal_keys.pop_front();
        }
        self.pending_seal_keys.push_back((key, seal, now));
    }

    /// The seal key of each key in `left`, which left the roster with no goodbye, waits from `now`
    /// for the return of its signer. A signer can come back with a frame that carries no seal key,
    /// and its next `PeerInfo` is a refresh period away.
    pub(crate) fn hold_seal_keys_of(&mut self, left: &[AuthorKey], now: Instant) {
        for key in left {
            if let Some(seal) = self.seal_keys.remove(key) {
                self.hold_seal_key(*key, seal, now);
            }
        }
    }

    /// Keep the seal key that waited for `key` to join, if it is still fresh at `now`. The admission
    /// of a key to the roster calls this. A key that waited longer than the TTL is dropped, and so
    /// is every other that did.
    pub(crate) fn apply_pending_seal_key(&mut self, key: AuthorKey, now: Instant) {
        self.pending_seal_keys
            .retain(|(_, _, came)| now.saturating_duration_since(*came) <= PENDING_SEAL_KEY_TTL);
        let waiting = self
            .pending_seal_keys
            .iter()
            .position(|(held, _, _)| *held == key);
        if let Some(place) = waiting
            && let Some((_, seal, _)) = self.pending_seal_keys.remove(place)
        {
            self.seal_keys.insert(key, seal);
        }
    }

    /// How many seal keys wait for the join of their signer.
    pub(crate) fn pending_seal_key_count(&self) -> usize {
        self.pending_seal_keys.len()
    }

    /// Bind the endpoint that the meta card of `key` names as its dial hint, as the `PeerInfo` of
    /// the key does, so a send to the key is deliverable before the `PeerInfo` comes. The rule is
    /// the one of a `PeerInfo`: a second live key of a nickname gets the endpoint retained for it,
    /// and a send to that key dials it. A key with no name in the roster, and a key that said
    /// goodbye, bind nothing.
    pub fn note_key_endpoint(&mut self, key: AuthorKey, endpoint: EndpointAddr) {
        let Some(nickname) = self.names.get(&key).cloned() else {
            return;
        };
        self.place_endpoint(key, &nickname, endpoint);
    }

    /// Bind the retained endpoint of each key that is now the only live key of its nickname, with
    /// the flow of a `PeerInfo`, and drop the retained value.
    pub(crate) fn rebind_refused_endpoints(&mut self) {
        let refused = self.refused_endpoints.keys();
        let live = refused.filter(|key| self.peers.contains(*key));
        let waiting: Vec<(AuthorKey, Nickname)> = live
            .filter_map(|key| Some((*key, self.names.get(key)?.clone())))
            .collect();
        for (key, nickname) in waiting {
            if self.nickname_is_ambiguous(&nickname) || self.hint_is_held_by_other(&nickname, key) {
                continue;
            }
            if let Some(address) = self.refused_endpoints.remove(&key) {
                self.refused_keys.remove(&key);
                self.bind_peer_endpoint(key, nickname, address);
            }
        }
    }

    /// Write the binding of `nickname` to its endpoint, made by `key`: a `PeerInfo`
    /// (`handle_peer_info`) comes here.
    pub(crate) fn bind_peer_endpoint(
        &mut self,
        key: AuthorKey,
        nickname: Nickname,
        endpoint: EndpointAddr,
    ) {
        self.store_peer_endpoint(Some(key), nickname, endpoint);
    }

    /// The one place that writes a dial hint. `owner` is the key that made it, if known.
    fn store_peer_endpoint(
        &mut self,
        owner: Option<AuthorKey>,
        nickname: Nickname,
        endpoint: EndpointAddr,
    ) {
        let bound_id = endpoint.id;
        match owner {
            Some(key) => self.hint_owner.insert(nickname.clone(), key),
            None => self.hint_owner.remove(&nickname),
        };
        let replaced = self.peer_endpoints.insert(nickname, endpoint);
        // The endpoint that the nickname left has no name now, unless another nickname binds it.
        // The sweep drops only the bindings that it removes, so it never sees this one.
        if let Some(old) = replaced
            && old.id != bound_id
            && !self.endpoint_is_bound(old.id)
        {
            self.release_unbound_endpoint(old.id);
        }
    }

    /// Record that `signer` proved `endpoint`, and feed the vector of `signer` that waited for the
    /// proof, now and not at the next tick.
    pub(crate) fn note_proven_endpoint(
        &mut self,
        signer: AuthorKey,
        endpoint: EndpointId,
        stamp: UnixSecs,
    ) {
        let linked = self.linked_endpoints.clone();
        let roster = &self.peers;
        self.proven_endpoints
            .insert(signer, endpoint, stamp, &linked, |holder| {
                roster.contains(holder)
            });
        // The table can refuse a replay of an older stamp, so the trust follows what it holds.
        self.promote_stored_proof(signer);
    }

    /// Trust the proof that the table holds for `signer`, if `signer` is in the roster, and feed
    /// the vector that waited for it. A proof can come before its signer is admitted, and then no
    /// further `PeerInfo` is due: the admission calls this. Anyone can mint keys, so only a key of
    /// the roster is trusted, and the roster bounds the map.
    pub(crate) fn promote_stored_proof(&mut self, signer: AuthorKey) {
        let in_roster = self.peers.contains(&signer) || self.quiet.contains(&signer);
        if in_roster && let Some(endpoint) = self.proven_endpoints.get(&signer) {
            self.proven_endpoints.trust(signer, endpoint);
        }
        #[cfg(feature = "multihop")]
        self.feed_parked_link_state(&signer);
    }

    /// Feed the link vector that waited for the proof of `signer`, with the check that a vector
    /// that arrives after its proof goes through: the origin must be the proven endpoint. The
    /// underlay is ticked when the vector changed the topology, as at any other receipt.
    #[cfg(feature = "multihop")]
    fn feed_parked_link_state(&mut self, signer: &AuthorKey) {
        // The vector stays parked until the signer is trusted: a proof can come before the roster.
        let Some(proven) = self.proven_endpoints.trusted(signer) else {
            return;
        };
        let Some(vector) = self.parked_link_states.take(signer) else {
            return;
        };
        if vector.origin().get() != proven {
            tracing::debug!(target: "habilis_network::gossip",
                "dropping parked multihop link-state: its origin is not the endpoint its signer proved"
            );
            return;
        }
        let Some(handle) = self.multihop.as_ref() else {
            return;
        };
        let updated = handle.feed_topology(vector);
        tracing::debug!(target: "habilis_network::gossip",
            updated,
            "multihop link-state received after its binding"
        );
        if updated {
            underlay_webrtc::tick_now(self);
        }
    }

    /// Mark the gossip topic closed without a real stream end — how the
    /// adversarial suite makes the heal arm's resubscribe path observable.
    /// Feature-gated: no production caller may forge this.
    #[cfg(feature = "adversarial")]
    pub fn sever_gossip(&mut self) {
        self.standing.remove(&Standing::GossipOpen);
    }

    /// Tests only: drop the next inbound frame that `what` names, once, before the app reads it.
    /// The frame is named, not counted, so that no other frame can take the drop.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub fn drop_inbound(&mut self, what: TestDrop) {
        self.test_drop = Some(what);
    }

    /// Tests only: how many frames [`Self::drop_inbound`] has dropped.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    #[must_use]
    pub fn inbound_drops_fired(&self) -> u32 {
        self.test_drops_fired
    }

    /// Tests only: whether the roster trusts the endpoint that `peer` proved in its `PeerInfo`.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    #[must_use]
    pub fn endpoint_is_proven(&self, peer: &Nickname) -> bool {
        let named = self.names.iter().find(|(_, name)| *name == peer);
        named.is_some_and(|(key, _)| self.proven_endpoints.trusted(key).is_some())
    }

    /// Tests only: forget the proof that `peer` signs for its endpoint (the `PeerInfo` proof of
    /// `transport::proven_endpoints`). A backfill request of an asker whose endpoint is not proven is
    /// answered on gossip, as it is for a late joiner before its `PeerInfo` arrives.
    #[cfg(all(feature = "iroh-test-utils", not(target_arch = "wasm32")))]
    pub fn forget_endpoint_proof(&mut self, peer: &Nickname) {
        if let Some(endpoint) = self.peer_endpoints.get(peer).map(|address| address.id) {
            self.proven_endpoints.forget_endpoint(endpoint);
        }
    }

    /// Frames queued for send while the topic was closed.
    pub fn pending_outbound_mut(&mut self) -> &mut BoundedQueue<(Verified, WireFrame)> {
        &mut self.pending_outbound
    }
}

/// A build with the `multihop` feature and no `host` (a browser) holds the multihop handle in its
/// state, as a host build does. This item does not compile without it.
#[cfg(all(feature = "multihop", not(feature = "host")))]
const _: fn(&EventLoopState) -> Option<&habilis_network_iroh_multihop_transport::MultihopHandle> =
    EventLoopState::multihop;

/// Roster fixtures for the tests. A nickname names one key: the key that a frame of the test
/// already registered under it, or else the key of [`crate::testing::test_key`].
#[cfg(test)]
impl EventLoopState {
    /// The key that `nickname` names in this state.
    pub(crate) fn key_named(&self, nickname: &str) -> AuthorKey {
        let named = self
            .names
            .iter()
            .find(|(_, name)| name.as_str() == nickname);
        named.map_or_else(|| testing::test_key(nickname), |(key, _)| *key)
    }

    /// [`Self::key_named`], and record the name of the key.
    pub(crate) fn name_key(&mut self, nickname: &str) -> AuthorKey {
        let key = self.key_named(nickname);
        let name = Nickname::try_new(nickname).expect("a test nickname is valid");
        self.names.insert(key, name);
        key
    }

    pub(crate) fn peer_for_test(&mut self, nickname: &str) {
        let key = self.name_key(nickname);
        self.peers.insert(key);
    }

    pub(crate) fn surfaced_for_test(&mut self, nickname: &str) {
        let key = self.name_key(nickname);
        self.exposure.surface(key);
    }

    pub(crate) fn quiet_for_test(&mut self, nickname: &str) {
        let key = self.name_key(nickname);
        self.quiet.insert(key);
    }

    pub(crate) fn last_seen_for_test(&mut self, nickname: &str, at: Instant) {
        let key = self.name_key(nickname);
        self.heard.insert(key, at);
    }

    pub(crate) fn quiet_since_for_test(&mut self, nickname: &str, at: Instant) {
        let key = self.name_key(nickname);
        self.quiet_since.insert(key, at);
    }

    pub(crate) fn peer_stamp_for_test(&mut self, nickname: &str, stamp: UnixSecs) {
        let key = self.name_key(nickname);
        self.peer_stamp.insert(key, stamp);
    }
}

impl EventLoopState {
    /// The proof that this session speaks as `nickname` on `mesh` in run `run`. A node with no
    /// member key has none.
    #[must_use]
    pub(crate) fn own_proof(
        &self,
        nickname: &Nickname,
        mesh: &MeshId,
        run: u64,
    ) -> Option<IdentityProof> {
        let member = self.member_identity.as_ref()?;
        Some(member.prove(
            &self.identity.author_key(),
            nickname.as_ref(),
            mesh.as_ref(),
            JsUint::saturating(run),
        ))
    }

    /// The `joined` frame this node announces: signed by the session key, with the proof of the
    /// session in the body.
    pub(crate) fn own_joined(&self, mesh: &MeshId, nickname: &Nickname) -> Verified {
        let joined = match self.own_proof(nickname, mesh, self.run) {
            Some(proof) => Message::new_joined_with_proof(mesh, nickname, &proof),
            None => Message::new_joined(mesh, nickname),
        };
        joined.sign(&self.identity)
    }

    /// The request to send for an `alive` frame whose session this node holds no proof for. It asks
    /// for a member of the roster and for a session that claims a bound nickname, since the proof is
    /// the way in. A stranger under a free nickname is not asked. The asks of sessions outside the
    /// roster are limited to 4 open for each nickname, so a flood of forged keys under one bound
    /// nickname replaces its own asks and no other.
    #[cfg(test)]
    pub(crate) fn proof_request_for(
        &self,
        alive: &Verified,
        own: &Nickname,
        mesh: &MeshId,
    ) -> Option<Verified> {
        self.asks_for_proof(alive, own)
            .then(|| self.proof_request_to(&alive.key(), &alive.author, own, mesh))
    }

    /// The signed request for the proof of `session`, which claims `nickname`. When a member holds that
    /// nickname, the request names it, and so tells the session that this node refuses it.
    pub(crate) fn proof_request_to(
        &self,
        session: &AuthorKey,
        nickname: &Nickname,
        own: &Nickname,
        mesh: &MeshId,
    ) -> Verified {
        #[cfg(test)]
        self.proof_requests_signed.fetch_add(1, Ordering::Relaxed);
        let claims: bool = self.claims_bound_nickname(session, nickname, own);
        let holder: Option<iroh::PublicKey> =
            claims.then(|| self.holder_of(nickname, own)).flatten();
        let held: Option<NameHeld> =
            holder.map(|by| NameHeld::new(by, self.silence_of(by, Instant::now())));
        match held {
            Some(held) => Message::new_held_name_request(mesh, own, *session, &held),
            None => Message::new_proof_request(mesh, own, *session),
        }
        .sign(&self.identity)
    }

    /// The member that holds `nickname`: our own member for our own nickname.
    fn holder_of(&self, nickname: &Nickname, own: &Nickname) -> Option<iroh::PublicKey> {
        if nickname == own {
            return self.member_identity.as_ref().map(|member| member.public());
        }
        self.proofs
            .bound_to(nickname, |session| self.session_is_held(session))
    }

    /// How long `member` has been silent, in seconds: `None` when a session of it is in the roster, or
    /// when this node holds none that is quiet.
    fn silence_of(&self, member: iroh::PublicKey, now: Instant) -> Option<JsUint> {
        let sessions = self.proofs.sessions_of(member);
        if sessions.iter().any(|session| self.peers.contains(session)) {
            return None;
        }
        let silences = sessions
            .iter()
            .filter_map(|session| self.quiet_since.silence(session, now));
        let least = silences.min()?;
        Some(JsUint::saturating(least.as_secs()))
    }

    /// Note a request of a peer that says that another member holds our nickname. Gives the refusal when
    /// it is news ([`Refusals::news`]). A request of a session that is neither in the roster nor a claimant of our
    /// nickname says nothing, and neither does a request that comes after the goodbye of its session.
    pub(crate) fn note_name_held(
        &mut self,
        request: &Verified,
        held: NameHeld,
        own: &Nickname,
        now: Instant,
    ) -> Option<NameRefusal> {
        let key = request.key();
        let from = if self.peers.contains(&key) {
            Refuser::Peer(key)
        } else if request.author == *own && !self.key_said_goodbye(key) {
            Refuser::Twin
        } else {
            return None;
        };
        let held_before = self.name_refusal_at(own, now).is_some();
        let silent_secs: Option<u64> = held
            .silent_secs
            .map(|silent| silent.get().min(QUIET_TTL.as_secs()));
        self.refusals.note(from, silent_secs, now);
        let after = self.name_refusal_at(own, now)?;
        self.refusals
            .news(held_before, after.by_a_peer)
            .then_some(after)
    }

    /// The peers that refuse our nickname `own` now: `None` when none does.
    #[must_use]
    pub fn name_refusal(&self, own: &Nickname) -> Option<NameRefusal> {
        self.name_refusal_at(own, Instant::now())
    }

    fn name_refusal_at(&self, own: &Nickname, now: Instant) -> Option<NameRefusal> {
        let tally = self
            .refusals
            .tally(now, |session| self.peers.contains(session))?;
        let twin = usize::from(tally.twin_refuses);
        Some(NameRefusal {
            nickname: own.clone(),
            refused_by: tally.peers_that_refuse + twin,
            peers: self.roster_peers() + twin,
            by_a_peer: tally.peers_that_refuse > 0,
            silent_secs: tally.silent_secs,
        })
    }

    /// Whether a frame of a session that this node holds no proof for asks for one now: the session is in
    /// the roster or claims a bound nickname, and its retry clock lets a request go. It does not sign
    /// anything, so a caller that has no path to send over can ask first and pay nothing.
    #[cfg(test)]
    pub(crate) fn asks_for_proof(&self, alive: &Verified, own: &Nickname) -> bool {
        self.asks_for_session(&alive.key(), &alive.author, own)
    }

    /// `asks_for_proof` for a session named by its key and its nickname.
    pub(crate) fn asks_for_session(
        &self,
        key: &AuthorKey,
        nickname: &Nickname,
        own: &Nickname,
    ) -> bool {
        // A session of a bound nickname with no proof is no peer yet, and it is asked as well: the
        // proof is the way in. So is a session that claims OUR nickname (`own`): only its proof shows that it is another
        // member, which this node then refuses and tells. The start `joined` of the claimant, which a node that was not
        // yet its neighbor misses, is sent once.
        let asked_for = self.peers.contains(key)
            || nickname == own
            || self
                .proofs
                .is_bound(nickname, |session| self.session_is_held(session));
        if !asked_for {
            return false;
        }
        // A session with the proof of another member is asked again while it claims a held name: the
        // request is how it learns that this node refuses it.
        let now = Instant::now();
        let names_another = |holder| self.proofs.proves_another(key, holder);
        let refused_by_proof: bool = self.claims_bound_nickname(key, nickname, own)
            && self.holder_of(nickname, own).is_some_and(names_another)
            && self.proofs.may_retry(key, now);
        refused_by_proof || self.proofs.wants_proof(key, now)
    }

    /// The sessions whose ask waits for a warm path and may be tried now, with their nicknames. With an
    /// `arrived` endpoint, only those whose address is that endpoint: a frame that came from it shows
    /// that a connection to it is up. Only the sessions that are returned are marked as tried: the asks at
    /// another endpoint keep their free first try.
    pub(crate) fn deferred_asks_to_try(
        &mut self,
        arrived: Option<EndpointId>,
    ) -> Vec<(AuthorKey, Nickname)> {
        let now = Instant::now();
        let mut due = Vec::new();
        for (key, nickname) in self.proofs.deferred_due(now) {
            let at_endpoint = arrived.is_none_or(|endpoint| {
                self.address_of(&key).map(|address| address.id) == Some(endpoint)
            });
            // A session that the roster refused is not in `names`: its ask keeps the nickname that it
            // claimed. A session that no roster entry or binding names any more is dropped by the ask
            // itself (`asks_for_session`).
            if at_endpoint {
                due.push((key, nickname));
            }
        }
        for (key, _) in &due {
            self.proofs.mark_deferred_tried(key, now);
        }
        due
    }

    /// Record the dial address that the pool remembers for `endpoint`, as a proof request goes to it.
    #[cfg(test)]
    pub(crate) fn note_ask_dial_address(&mut self, endpoint: EndpointId) {
        let remembered = self.unicast_pool.remembered_address(endpoint);
        self.ask_dial_addrs.push(remembered);
    }

    /// The request for the proof of `session` went out: its retry clock starts. A request that
    /// did not go out, for lack of a warm path, is not noted, so the next alive frame asks again.
    pub(crate) fn note_proof_request_sent(
        &mut self,
        session: &AuthorKey,
        claimed: Option<&Nickname>,
    ) {
        let (peers, quiet) = (&self.peers, &self.quiet);
        self.proofs
            .note_asked(session, Instant::now(), claimed, |asked| {
                peers.contains(asked) || quiet.contains(asked)
            });
    }

    /// The answer to a proof request: a signed `joined` frame with the proof of this session, if
    /// the request is for this node and the answers of the last minute are under the cap.
    pub(crate) fn proof_answer(
        &mut self,
        request_to: &AuthorKey,
        asker: &AuthorKey,
        own: &Nickname,
        mesh: &MeshId,
        now: Instant,
    ) -> Option<Verified> {
        if *request_to != self.identity.author_key() {
            return None;
        }
        // A node with no member key answers nothing: a slot of the cap spent here would count a
        // refusal for an answer that this node could never send.
        self.member_identity.as_ref()?;
        if !self.proofs.may_answer(asker, now, self.peers.len()) {
            return None;
        }
        if let Some(held) = &self.own_answer {
            return Some(held.clone());
        }
        let proof = self.own_proof(own, mesh, self.run)?;
        let frame = Message::new_joined_with_proof(mesh, own, &proof).sign(&self.identity);
        self.own_answer = Some(frame.clone());
        Some(frame)
    }

    /// Whether `session`, which is not a live peer, claims a nickname that a member of the roster holds by its proof
    /// (a restart of that member, or an intruder), or OUR nickname `own`, which is bound to this node. Such an ask has a
    /// reserve in the budget of the proof requests: at most 4 for each nickname in a window.
    pub(crate) fn claims_bound_nickname(
        &self,
        session: &AuthorKey,
        nickname: &Nickname,
        own: &Nickname,
    ) -> bool {
        let (peers, quiet) = (&self.peers, &self.quiet);
        !peers.contains(session)
            && (nickname == own
                || self.proofs.is_bound(nickname, |held| {
                    peers.contains(held) || quiet.contains(held)
                }))
    }

    /// Whether `session` is in the roster, live or quiet. A quiet peer may return, so it still
    /// holds its nickname; a session that left or timed out holds nothing.
    pub(crate) fn session_is_held(&self, session: &AuthorKey) -> bool {
        self.peers.contains(session) || self.quiet.contains(session)
    }

    /// Hold the proof in the body of a `joined` frame, if it verifies for the author of the frame.
    /// A frame with an empty or bad body holds none. A proof of another member under our own
    /// nickname is not held: the nickname of this node is bound to its member.
    ///
    /// `claimant_enters` says that the sender of the frame is in the roster, or is about to be put there by this
    /// frame. Then the proof is ACTIVE: it binds the nickname, replaces the older sessions of its member, and ends
    /// the sessions of other members under the nickname. When it is false (an old copy of the frame, that proves no
    /// presence; a quiet session) the proof is kept PENDING: valid and inactive. It binds nothing, replaces nothing
    /// and ends nothing, and it admits its own session; it is activated when that session proves presence
    /// ([`Self::activate_pending_proof`]). A replay of an old signed frame changes nothing in the roster.
    pub(crate) fn note_joined_proof(
        &mut self,
        message: &Verified,
        mesh: &MeshId,
        own: &Nickname,
        claimant_enters: bool,
    ) {
        let Some(proof) = message.joined_proof() else {
            return;
        };
        let key = message.key();
        let ours = self.member_identity.as_ref().map(|member| member.public());
        if message.author == *own && ours.is_some_and(|ours| proof.identity != ours) {
            return;
        }
        // Read before the proof is held: holding it drops the older sessions of the same member from the
        // book (a newer run replaces them, and they end with a `left` line), and they must not read as
        // sessions of another member.
        let intruders: Vec<AuthorKey> =
            self.sessions_of_other_members(&key, &message.author, proof.identity);
        let refused_before = self.proofs.bound_refused();
        let to_verify = proof;
        let (peers, quiet) = (&self.peers, &self.quiet);
        let bound = self.proofs.accept_live(
            &key,
            &message.author,
            mesh,
            proof,
            claimant_enters,
            |session| peers.contains(session) || quiet.contains(session),
        );
        if self.proofs.bound_refused() > refused_before
            && verify_proof(&to_verify, &key, message.author.as_ref(), mesh.as_ref())
        {
            // Another member holds the name, so this proof, which is signed by its member, is refused for
            // now. The frame is not kept as seen: when the holder leaves and the same frame comes again
            // (the unicast answer of a member is one frame for its whole run), it must be read again and not
            // dropped as a duplicate. A proof that is not signed by its member keeps its key, so its
            // copies are dropped as duplicates and cost a lookup. One key leaves a bounded set.
            self.seen.remove(&message.dedup_key());
        }
        if bound {
            // The proof is active (its sender is live), and the nickname is bound to its member here: a
            // session of another member that was admitted while no proof bound it (or went quiet under it)
            // does not keep the name.
            self.proofs.evict(intruders);
        }
    }

    /// The sessions under `nickname` in the roster (live or quiet) that do not belong to `member`, apart from
    /// `key`: the sessions that a proof of `member` for `nickname` displaces.
    fn sessions_of_other_members(
        &self,
        key: &AuthorKey,
        nickname: &Nickname,
        member: iroh::PublicKey,
    ) -> Vec<AuthorKey> {
        let named: Vec<AuthorKey> = self.keys_named(nickname);
        let others = named.into_iter().filter(|other| {
            let proof = self.proofs.proof_of(other);
            other != key && proof.is_none_or(|proof| proof.identity != member)
        });
        others.collect()
    }

    /// Activate the pending proof of the sender of `message`, which is admitted and live now (the caller checked
    /// both): the proof binds its nickname, replaces the older sessions of its member, and ends the sessions of
    /// other members, as a proof of a live sender does. The pending proof is used only for the nickname that it
    /// names: a frame of the same session under another nickname leaves it pending.
    pub(crate) fn activate_pending_proof(&mut self, message: &Verified, mesh: &MeshId) {
        let key = message.key();
        let Some(proof) = self.proofs.take_pending(&key, &message.author) else {
            return;
        };
        let intruders: Vec<AuthorKey> =
            self.sessions_of_other_members(&key, &message.author, proof.identity);
        let (peers, quiet) = (&self.peers, &self.quiet);
        let bound = self
            .proofs
            .accept_live(&key, &message.author, mesh, proof, true, |session| {
                peers.contains(session) || quiet.contains(session)
            });
        if bound {
            self.proofs.evict(intruders);
        }
    }

    /// The run of a session of our own member that is newer than ours, when this frame is the first to show
    /// it: a newer run of this member is active elsewhere, so this node is superseded. It is admitted as
    /// before, and the caller says so once for each run number.
    pub(crate) fn newer_run_of_our_member(
        &mut self,
        message: &Verified,
        own: &Nickname,
    ) -> Option<u64> {
        let ours = self
            .member_identity
            .as_ref()
            .map(|member| member.public())?;
        let key = message.key();
        if message.author != *own || key == self.identity.author_key() {
            return None;
        }
        let proved: Option<u64> = self
            .proofs
            .proof_for(&key, own)
            .filter(|proof| proof.identity == ours)
            .map(|proof| proof.run.get());
        if let OwnRunGate::Superseded(run) =
            own_run_gate(self.run, self.newest_own_run_seen, proved)
        {
            self.newest_own_run_seen = run;
            return Some(run);
        }
        None
    }

    /// Make this state a later run of the member of `older`.
    #[cfg(test)]
    pub(crate) fn follows(&mut self, older: &EventLoopState) {
        self.member_identity.clone_from(&older.member_identity);
        self.run = older.run.saturating_add(1);
    }

    /// The run number of a newer run of our member that is active elsewhere, when one was shown: this run is
    /// then superseded, and it must send nothing more.
    #[must_use]
    pub fn superseded_by(&self) -> Option<u64> {
        (self.newest_own_run_seen > self.run).then_some(self.newest_own_run_seen)
    }

    /// The refusal of a send after a newer run of our member replaced this run. The run left the network, so a frame
    /// that it buffers, or gives to a closed topic, reaches nobody. Each send entry of the engine answers with it,
    /// and an application asks it before a command that acts as the member. The goodbye of the run does not pass
    /// here.
    ///
    /// # Errors
    /// [`SendError::Superseded`] on a superseded run.
    pub fn refuse_if_superseded(&self) -> Result<(), SendError> {
        match self.superseded_by() {
            Some(newer_run) => Err(SendError::Superseded { newer_run }),
            None => Ok(()),
        }
    }

    /// Whether the run of the session `key`, which speaks as our own nickname, passes the gate. The pending proof counts: the
    /// session of a newer run of our member shows it.
    fn admits_own_run(&self, key: &AuthorKey, own: &Nickname) -> bool {
        let ours = self.member_identity.as_ref().map(|member| member.public());
        let proved_run: Option<u64> = self
            .proofs
            .proof_for_admission(key, own)
            .filter(|proof| Some(proof.identity) == ours)
            .map(|proof| proof.run.get());
        own_run_gate(self.run, self.newest_own_run_seen, proved_run) != OwnRunGate::Refuse
    }

    /// Whether the frames of this session reach the roster. A session that claims a nickname that
    /// another member holds, with no proof of that member, does not. Our own nickname is held by
    /// our member key. A refusal is counted.
    pub(crate) fn admits_session(&mut self, message: &Verified, own: &Nickname) -> bool {
        let key = message.key();
        if message.author == *own {
            // A session of our member is a peer only when its run is not older than the run live here: a
            // replay of an older run must not enter the roster beside it.
            let ours_here = key == self.identity.author_key();
            // The proofs are read only for a session that is not ours here and has a member key to be judged by.
            let admitted =
                ours_here || self.member_identity.is_none() || self.admits_own_run(&key, own);
            if !admitted {
                self.proofs.note_gate_refused();
            }
            return admitted;
        }
        let (peers, quiet) = (&self.peers, &self.quiet);
        self.proofs.admits(&key, &message.author, |session| {
            peers.contains(session) || quiet.contains(session)
        })
    }
}

#[cfg(test)]
mod slice_surface_tests {
    use super::ChannelDocs;
    use crate::gossip::digest_round::{Pages, RootVerdict};
    use crate::protocol::{Channel, Identity, MeshId, Message, Nickname, SymmetricKey};
    use crate::util::clock::Instant;
    use habilis_network_doc::{SliceLimits, SliceStore};

    fn keyed_store(channel: Channel) -> SliceStore {
        SliceStore::new(
            channel,
            SliceLimits::default(),
            habilis_network_doc::frame_overhead(
                channel,
                &MeshId::from("test"),
                &Nickname::from("alice"),
            ),
        )
        .with_key(Some(SymmetricKey::from([3u8; 32])))
    }

    /// The rows of a page depend on the nickname of its session, so the most pages that a digest has are counted with the
    /// fewest rows, those of the longest nickname, and not with the rows of this session: an honest holder with a longer nickname
    /// than ours, at the author cap, makes more pages than our own rows allow, and its root is not impossible.
    #[test]
    fn a_holder_with_a_longer_nickname_at_the_author_cap_is_not_impossible() {
        let mesh = MeshId::from("test");
        let ours = Nickname::from("a");
        let longest = Nickname::from("😀".repeat(32).as_str());
        let cap = SliceLimits::default().max_authors;
        let store = |nickname: &Nickname| {
            let limits = SliceLimits::default();
            let overhead = habilis_network_doc::frame_overhead(Channel::State, &mesh, nickname);
            let page = habilis_network_doc::page_frame_overhead(&mesh, nickname);
            SliceStore::new(Channel::State, limits, overhead).with_page_overhead(page)
        };
        let holder_rows = store(&longest).page_rows();
        let our_rows = store(&ours).page_rows();
        let worst = habilis_network_doc::page_frame_overhead(&mesh, &longest);
        let docs = ChannelDocs {
            state: store(&ours).with_worst_page_overhead(worst),
            meta: store(&ours).with_worst_page_overhead(worst),
        };
        let holder_pages = cap.div_ceil(holder_rows);

        assert!(
            holder_rows < our_rows,
            "the longer nickname leaves fewer rows: {holder_rows} against {our_rows}"
        );
        assert!(
            holder_pages > cap.div_ceil(our_rows),
            "the premise: the holder has more pages than our own rows allow"
        );
        let most = docs.max_pages(Channel::State);
        assert_eq!(
            RootVerdict::of(
                false,
                Pages {
                    total: holder_pages,
                    most
                }
            ),
            RootVerdict::Differs,
            "an honest holder at the cap, with the longest nickname, is read"
        );
        assert_eq!(
            RootVerdict::of(
                false,
                Pages {
                    total: most + 1,
                    most
                }
            ),
            RootVerdict::Impossible,
            "one page more than any session can have is not"
        );
        assert!(
            most < cap,
            "a page lists more than one key, so the bound is under the author cap"
        );
    }

    /// A sealed meta write is stored sealed, and its plain body is the value that was written.
    #[test]
    fn a_sealed_slice_reads_back_as_plain_text() {
        let mut docs = ChannelDocs {
            state: keyed_store(Channel::State),
            meta: keyed_store(Channel::Meta),
        };
        let identity = Identity::generate();
        let mesh = MeshId::from("test");
        let alice = Nickname::try_new("alice").expect("a valid nickname");
        let own = identity.author_key();
        let now = Instant::now();
        let value = serde_json::json!({"status": "busy"})
            .as_object()
            .cloned()
            .expect("an object");
        let draft = docs
            .prepare_local(Channel::Meta, &own, value, now)
            .expect("a draft that fits");
        let frame = Message::new_channel_event(&mesh, &alice, draft.body().clone(), Channel::Meta)
            .sign(&identity);
        docs.commit_local(Channel::Meta, draft, &frame, now)
            .expect("the sealed slice is committed");

        let plain = docs
            .plain_body(Channel::Meta, &own)
            .expect("the slice has a plain body");
        assert!(
            plain.as_str().contains(r#""status":"busy""#),
            "the surfaced body is the plain value, not the ciphertext: {}",
            plain.as_str()
        );
    }
}
