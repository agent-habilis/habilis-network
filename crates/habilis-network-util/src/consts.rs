//! The wire contracts: values every member of a mesh must agree on
//! bit-for-bit, plus the local caps derived from them.
//!
//! **The split with [`crate::tuning`] is by who may change a value.** Nothing
//! here is tunable — changing one changes what this build can interoperate
//! with, so it changes for everyone or for no one. A knob that only affects
//! this process's timing, capacity or policy belongs in `tuning` instead,
//! next to the accessor that reads it.

use std::time::Duration;

use crate::tuning::MAX_CONNECTIONS;

// The runtime base for per-mesh files is per-user and computed at runtime —
// see [`crate::runtime_base`] / [`crate::ensure_runtime_base`]. It is a
// uid-scoped, `0700` directory, so other local users cannot traverse it and
// read per-member logs.

// Mesh ids and tickets carry no sigil and no `://` separator: both are bare
// Base58Check, told apart by the kind byte inside the payload (see
// `protocol::meshes`, `blob::ticket`, `invite::ticket`). Being pure ASCII, an
// id drops into a path, a URL, or a shell word verbatim.

/// Default lifetime of a minted invite ticket when `--ttl` is omitted (24h).
/// A finite window by default so a forgotten invite stops admitting; the
/// creator can override, and `--ttl none`/`0` mints a no-expiry invite.
pub const INVITE_DEFAULT_TTL: Duration = Duration::from_hours(24);

/// Maximum size in bytes of a serialized mesh message. A network-wide
/// wire contract (must be uniform across members), so it lives here.
///
/// Kept below iroh-gossip's `DEFAULT_MAX_MESSAGE_SIZE` (4096) minus its
/// ~39-byte wire header: a message larger than gossip's payload budget
/// is silently dropped by the gossip layer (it never propagates and the
/// sender gets no error), so our cap must stay under it. A compile-time
/// assertion in the binary guards that relationship against the live
/// gossip constant; the value is hardcoded here rather than derived from
/// iroh-gossip's (so this module pulls in no dependency).
pub const MAX_MESSAGE_SIZE: usize = 3840;

/// Sanity ceiling on a shard header's advertised `total`. **Not** a memory
/// guard — the reassembly store never allocates by `total` and is bounded by
/// its byte budgets — just a tripwire that rejects an absurd header at
/// `Message::parse`. Sized with ~2x headroom over the most shards a
/// budget-respecting body can need ([`REASSEMBLY_GROUP_MAX_BYTES`] divided by
/// a worst-case per-shard body budget; pinned by a unit test in
/// `protocol::messages::shard`).
pub const MAX_SHARD_TOTAL: u32 = 65_536;

/// Upper bound on a logical (possibly multipart) body the daemon will accept
/// from a caller — a **local input + surfacing bound, not a wire bound** (the
/// wire is bounded by the reassembly byte budgets below). Enforced by the
/// stdin/IPC readers and the send path; anything larger belongs on the blob
/// channel ([`MAX_BLOB_BYTES`], disk-streamed). Generous, but a bound: the
/// daemon buffers a full input line and every peer's surfaced ring holds full
/// bodies, and a gossip-fallback of one such body already floods
/// `MAX_LOGICAL_BODY_BYTES / MAX_MESSAGE_SIZE` (~18k) frames to every peer.
pub const MAX_LOGICAL_BODY_BYTES: usize = 64 * 1024 * 1024; // 64 MiB

/// Ceiling applied to an already-**sealed** directed body (task legs, RPC).
/// Sealing base58-encodes the payload (~1.37× inflation), so checking a
/// sealed body against the raw input ceiling would silently shrink the
/// documented limit to ~46 `MiB` for directed sends only; 1.5× headroom keeps
/// the caller-facing ceiling uniform at [`MAX_LOGICAL_BODY_BYTES`].
pub const MAX_SEALED_BODY_BYTES: usize = MAX_LOGICAL_BODY_BYTES + MAX_LOGICAL_BODY_BYTES / 2;

// ── Shard reassembly budgets ──────────────────────────────────────
//
// The reassembly store buffers *partial* multipart bodies until every shard
// arrives. Its bounds are byte budgets (not shard counts), expressed as
// multiples of [`MAX_LOGICAL_BODY_BYTES`] so they scale with the input
// ceiling: sealing (base58) + JSON escaping inflate a body ~1.5×, hence the
// 2× per-group headroom.

/// Ceiling for one partial group's buffered bytes — a sealed max-size body
/// fits; anything claiming more is a crafted stream and the group is dropped.
pub const REASSEMBLY_GROUP_MAX_BYTES: usize = 2 * MAX_LOGICAL_BODY_BYTES;

/// Per-author (pubkey) budget across that author's partial groups. A hostile
/// peer exhausts only its own budget; breaching it evicts that author's
/// stalest incomplete group rather than anyone else's.
pub const REASSEMBLY_AUTHOR_BUDGET_BYTES: usize = 3 * MAX_LOGICAL_BODY_BYTES;

/// Global backstop across all authors — pubkeys are free (Sybil), so the
/// per-author budget alone is not a bound. Breaching it drops the incoming
/// shard's group (fail closed, never balloon).
pub const REASSEMBLY_TOTAL_BUDGET_BYTES: usize = 6 * MAX_LOGICAL_BODY_BYTES;

/// A partial group that gained no **new** shard for this long is reaped
/// (swept on the 1-minute prune tick). Only progress refreshes the clock —
/// a duplicate slot does not, so an attacker can't keepalive a dead group
/// with resends — and a slow-but-live transfer is never reaped mid-flight.
pub const REASSEMBLY_STALE: Duration = Duration::from_mins(5);

/// Per-author (pubkey) ceiling on orphan channel changes buffered awaiting
/// their dependencies. Counted rather than weighed because
/// [`MAX_MESSAGE_SIZE`] already bounds one frame, so a count *is* a byte
/// bound and states the limit in the unit the attack is measured in.
///
/// Generous against honest backfill, which can carry many changes of one author at once.
pub const DOC_PENDING_AUTHOR_MAX: usize = 128;

/// Global backstop across all authors — pubkeys are free (Sybil), so the
/// per-author ceiling alone is not a bound. Breaching it refuses the incoming
/// orphan rather than evicting across authors, which would let one hostile
/// stream flush a joiner's honest backfill.
pub const DOC_PENDING_TOTAL_MAX: usize = 512;

/// Entry budget of the same store. The byte budget counts size, so blobs of a
/// few bytes would grow the map without a limit. 4096 entries leave 1 `MiB` per
/// blob inside `MAX_BLOB_STORE_BYTES`, so a normal blob never meets this cap,
/// and the map holds at most about 4 `MiB`. The oldest blob goes first, the same
/// as under the byte budget.
#[cfg(feature = "host")]
pub const MAX_BLOB_STORE_ENTRIES: usize = 4096;

/// Content groups that one blob entry records as owners. The same file offloaded for many calls
/// shares one entry, so its owner set would grow with each group. A group past the cap is not
/// recorded and marks the entry overflowed: the blob then stays when the recorded owners are
/// released, for the calls that are not recorded, and the store budget (`MAX_BLOB_STORE_ENTRIES`
/// and `MAX_BLOB_STORE_BYTES`) removes it later, oldest first. The budget can also remove a blob
/// that still has live owners when the store is full; a fetch of it then fails cleanly. 64 owners
/// of about 60 bytes each hold about 4 `KiB` per entry.
#[cfg(feature = "host")]
pub const MAX_BLOB_OWNERS: usize = 64;

/// Hard ceiling on a partial group's lifetime regardless of activity. The
/// idle TTL alone lets a hostile stream pin its buffered bytes forever by
/// trickling one shard per window; this bounds any single group's pin to an
/// hour (generous — a budget-respecting transfer completes in seconds to
/// minutes).
pub const REASSEMBLY_MAX_GROUP_LIFETIME: Duration = Duration::from_hours(1);

/// Fixed overhead one buffered shard charges on top of its body bytes — the
/// map nodes, cloned keys, and (for shard 0) the retained envelope clone.
/// Charging body bytes alone undercounts a tiny-shard flood by an order of
/// magnitude, letting real memory blow past the budgets the store enforces.
pub const REASSEMBLY_SLOT_OVERHEAD_BYTES: usize = 512;

/// Minimum total charge for one buffered shard, so a flood of 1-byte crafted
/// shards across millions of groups still pays for the ~KB of real state each
/// one occupies (envelope clone + map/key overhead).
pub const REASSEMBLY_SLOT_MIN_CHARGE_BYTES: usize = 2048;

/// How long a big (unlogged) partial group may sit without progress before
/// the receiver asks the author to re-send its missing shards (`shard/repair`
/// over the gossip RPC). Checked on the 1-minute prune tick; with the 300s
/// idle TTL this yields several repair rounds before the group is reaped.
pub const REASSEMBLY_REPAIR_IDLE: Duration = Duration::from_mins(1);

/// Max missing indexes one repair request names (and the serve side honors) —
/// bounds both the request body and the resend burst; a wider gap heals over
/// successive rounds.
pub const REASSEMBLY_REPAIR_MAX_IDXS: usize = 64;

/// Byte budget of the sender-side shard cache: the serialized frames of recent outbound groups,
/// kept so a receiver's `shard/repair` request can be served. Every group is cached, and this cache
/// is the only re-serve source for a shard. Whole-group FIFO eviction; sized to hold one max-size
/// group.
pub const SHARD_CACHE_BUDGET_BYTES: usize = REASSEMBLY_GROUP_MAX_BYTES;

/// Largest single file the blob channel will offload. Streamed from disk on
/// both ends (never buffered whole), so this is a disk-bound per-blob ceiling,
/// not a memory cap — a generous limit that stops a hostile ticket from
/// claiming an absurd `size`.
pub const MAX_BLOB_BYTES: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB

/// Spool-disk budget for one peer's blob store (`<nick>.blobs/`). Snapshotting a
/// new blob that would push the store past this unlinks the oldest spooled
/// blobs to make room — a hard cap, so it can drop a still-referenced blob under
/// pressure (the fetch then fails cleanly rather than corrupting).
///
/// `host`-only with the spool itself: only a producer writes blobs to disk.
#[cfg(feature = "host")]
pub const MAX_BLOB_STORE_BYTES: u64 = 4 * 1024 * 1024 * 1024; // 4 GiB

/// How many frames of one connection the `UNICAST_ALPN` acceptor holds at once, uncommitted,
/// whether the connection is proven or not (security assessment E7: a connection is proven once
/// one of its frames passes the signature and the mesh proof). The loop of the connection takes
/// no new stream while it holds this many, which is back pressure by a rule and not by a timer.
pub const MAX_HELD_FRAMES: usize = 16;

/// Most unicast connections the acceptor holds unproven at once (security assessment E7): an
/// endpoint with no mesh credential cannot sign a valid proof, so it can open connections forever
/// but can never become proven. Below this cap a newcomer is accepted; at the cap the least
/// recently accepted unproven connection is closed to make room, so an unbounded flood of
/// connections never grows past this cap, whatever a member's own connection does. A connection
/// that stays unproven past its grace closes on its own too. This is the reserve
/// [`UNICAST_INBOX_CAP`] adds on top of every proven connection's own [`MAX_HELD_FRAMES`] share.
pub const UNPROVEN_CONNECTION_CAP: usize = 16;

/// Capacity of the unicast inbound channel — frames the `UNICAST_ALPN` acceptor
/// forwards to the event loop for `gossip::ingest`. Bounded so a peer flooding a
/// unicast stream can't back-pressure the loop. Sized so that every one of
/// `MAX_CONNECTIONS` proven connections (the most the node holds direct) can fill its
/// [`MAX_HELD_FRAMES`] hold at once, plus a reserve of [`UNPROVEN_CONNECTION_CAP`]: a flood of
/// unproven connections, each held at the acceptor's own small pool cap, can fill only that
/// reserve, never a proven member's share. A frame whose place does not free within the
/// acceptor's bound (security assessment E7) is refused.
pub const UNICAST_INBOX_CAP: usize = MAX_CONNECTIONS * MAX_HELD_FRAMES + UNPROVEN_CONNECTION_CAP;

const _: () = assert!(
    UNICAST_INBOX_CAP >= MAX_CONNECTIONS * MAX_HELD_FRAMES + UNPROVEN_CONNECTION_CAP,
    "the unicast inbox must always have room for every proven connection's own hold, plus the \
     unproven reserve, or an unproven flood can starve a proven member (security assessment E7)"
);

/// Max bytes for one IPC command line: a full logical body in a JSON envelope
/// (mesh id, nickname, keys). The body travels JSON-escaped inside the line
/// — worst case every char doubles (quotes/backslashes/newlines) — so budget
/// **2×** the raw ceiling plus envelope headroom, or an escape-heavy body
/// within the documented limit is refused at the socket.
///
/// `host`-only with the IPC listener — a browser binds no socket.
#[cfg(feature = "host")]
pub const MAX_IPC_COMMAND_BYTES: usize = 2 * MAX_LOGICAL_BODY_BYTES + 2 * MAX_MESSAGE_SIZE;

/// Max bytes for one IPC response line. A rendered event carries the body
/// **twice** (the raw field plus the `display` re-render), each JSON-escaped
/// (worst case 2× the raw bytes), so one event can render to ~**4×** its raw
/// body plus envelope — the response cap must clear that for a max-size body
/// or the event could never be polled and the client's cursor would wedge on
/// it forever. `poll` batches byte-aware against this bound
/// (`EventLoopState::poll_since`), returning the oldest prefix that fits;
/// the client re-polls for the rest.
#[cfg(feature = "host")]
pub const MAX_IPC_RESPONSE_BYTES: usize = 5 * MAX_LOGICAL_BODY_BYTES;

// ── Password KDF (wire contract) ──────────────────────────────────
//
// Argon2id cost parameters for `--password` stretching. A NETWORK-WIDE WIRE
// CONTRACT: every member derives the stretched key with these exact params
// (the derivation feeds the mesh topic/rendezvous and the ticket handshake
// token), so changing any value strands every existing passworded mesh and
// ticket. 19 MiB / t=2 / p=1 is the OWASP Argon2id recommendation — ~50-100ms
// per stretch, paid once at create/join/handshake, never per message.

/// Argon2id memory cost in `KiB` (19 `MiB`).
pub const PASSWORD_KDF_M_COST_KIB: u32 = 19_456;

/// Argon2id iteration count.
pub const PASSWORD_KDF_T_COST: u32 = 2;

/// Argon2id lane count.
pub const PASSWORD_KDF_P_COST: u32 = 1;

// ── Daemon tuning defaults ────────────────────────────────────────
//
// Behavioural knobs, as constants: an experiment is an *edit + commit* (under
// version control, with history), never an ephemeral shell var. Each is the default
// for the matching hidden CLI flag (`--alive-timeout-secs`, …) that the
// subprocess test suite passes to run with short timings; production reads the
// const. See `habilis_network::util::tuning`.

// A public `EagerProbed` beacon holder (topic joiner, directory advertiser)
// periodically *sheds* its beacon and re-runs probe-before-claim, because two
// members that claimed inside each other's probe window both hold the same
// `rendezvous_id` and each captures its own bootstrap dial — a split that
// nothing else repairs (see `daemon::event_loop::shed_rival_beacon_if_due`).

// QUIC keep-alive / idle timeout are intentionally left at iroh's
// holepunch-tuned transport defaults (~1s keep-alive, 15s direct / 30s relay
// idle); see `lookup::build_endpoint`. A prior override (5s keep-alive, 10s
// idle) fought iroh's QUIC-multipath tuning and drove connection-churn — a
// per-connection memory leak. The sleep-wake reliability tests therefore freeze
// a peer past iroh's 15s direct-path idle to force a link death.
