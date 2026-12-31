//! The dedicated buffer of partial multipart bodies, and its synthesis.

use super::budget_plan::{self, BudgetPlan, Budgets, Held};
use super::byte_ledger::ByteLedger;
use super::group_rules::{self, AskState, GroupFacts, GroupFate, ShardFacts, ShardStep};
use super::slot_map::{self, SlotFill, SlotMap};
use super::{Reaped, RepairTicket, ShardIngest};

use std::collections::{BTreeMap, HashMap};
use std::ops::RangeInclusive;
use std::time::Duration;
use std::{iter, mem};

use crate::messages::{Authored, Verified};
use crate::{AuthorKey, Message, MessageBody, MessageId, MessageKind, ShardGroup};
use habilis_network_util::clock::Instant;
use habilis_network_util::consts::{
    REASSEMBLY_ASK_IDLE, REASSEMBLY_ASK_MAX_RANGES, REASSEMBLY_ASK_MAX_SHARDS,
    REASSEMBLY_AUTHOR_BUDGET_BYTES, REASSEMBLY_SLOT_MIN_CHARGE_BYTES,
    REASSEMBLY_SLOT_OVERHEAD_BYTES, REASSEMBLY_TOTAL_BUDGET_BYTES,
};

/// What one buffered shard costs against the byte budgets: its body plus the
/// per-slot overhead (map nodes, keys, the shard-0 envelope clone), floored so
/// a 1-byte crafted shard still pays for the ~KB of state it occupies.
///
/// # Examples
///
/// Every slot pays a floor charge, and a larger body pays more.
///
/// ```
/// use habilis_network_protocol::reassembly::slot_charge;
///
/// assert!(slot_charge(0) > 0);
/// assert!(slot_charge(4096) > slot_charge(1));
/// ```
#[must_use]
pub fn slot_charge(body_len: usize) -> usize {
    (body_len + REASSEMBLY_SLOT_OVERHEAD_BYTES).max(REASSEMBLY_SLOT_MIN_CHARGE_BYTES)
}

/// `tracing` target for reassembly (matches the owning gossip plane).
const LOG_TARGET: &str = "habilis_network::gossip";

/// One in-flight multipart body: the buffered shard bodies slotted by `idx`.
///
/// `slots` is a `BTreeMap`, never a `total`-sized allocation — a crafted
/// `total` must cost the sender shards, not us memory. `header` is the idx-0
/// shard, the envelope template `synthesize_logical` builds the view from.
#[derive(Debug, Clone)]
pub(super) struct PartialGroup {
    total: u32,
    /// Kind pinned at the first shard; a later shard of a different kind is a
    /// crafted stream and is dropped.
    kind: MessageKind,
    slots: BTreeMap<u32, String>,
    header: Option<Verified>,
    pub(super) bytes: usize,
    /// Last **progress** (a new slot filled) — duplicates don't refresh it,
    /// so resends can't keepalive a dead group past the idle TTL.
    last_seen: Instant,
    /// Birth instant, for the absolute lifetime ceiling.
    created_at: Instant,
    /// When we last asked the author to re-send missing shards, if ever.
    ask: Option<Ask>,
}

/// The last ask of a partial group.
#[derive(Debug, Clone)]
struct Ask {
    at: Instant,
    /// The ranges that the ask named, in order.
    ranges: Vec<RangeInclusive<u32>>,
    size: u32,
    came: u32,
    gained: bool,
    silent: u32,
}

impl Ask {
    /// Counts the shard `index` that the group gained after this ask.
    fn count(&mut self, index: u32) {
        self.gained = true;
        let at = self.ranges.partition_point(|range| *range.end() < index);
        if self
            .ranges
            .get(at)
            .is_some_and(|range| range.contains(&index))
        {
            self.came += 1;
        }
    }
}

/// How many shards one range names.
fn one_range_count(range: &RangeInclusive<u32>) -> u32 {
    range.end() - range.start() + 1
}

/// How many shards `ranges` name.
fn shard_count(ranges: &[RangeInclusive<u32>]) -> u32 {
    ranges.iter().map(one_range_count).sum()
}

impl PartialGroup {
    /// When the group next asks its author.
    fn due(&self) -> Instant {
        let held = u32::try_from(self.slots.len()).unwrap_or(u32::MAX);
        let behind = self
            .slots
            .last_key_value()
            .is_some_and(|(highest, _)| group_rules::holes_behind(held, *highest));
        let (from, state) = match &self.ask {
            None if behind => (self.created_at, AskState::NotAsked),
            None => (self.last_seen, AskState::NotAsked),
            Some(ask) => (
                if behind {
                    ask.at
                } else {
                    self.last_seen.max(ask.at)
                },
                AskState::Asked {
                    size: ask.size,
                    came: ask.came,
                    gained: ask.gained,
                    silent: ask.silent,
                },
            ),
        };
        let delay: Duration = group_rules::ask_delay(state);
        from + delay
    }
}

/// Groups are keyed by `(author key, group)`: only the signer fills its own slots, so a
/// crafted shard carrying a victim's group id forms a separate,
/// never-completing set and can't inject a slice into the victim's body.
type GroupKey = (AuthorKey, ShardGroup);

/// The two byte limits that a shard is admitted under.
const BUDGETS: Budgets = Budgets {
    author: REASSEMBLY_AUTHOR_BUDGET_BYTES,
    total: REASSEMBLY_TOTAL_BUDGET_BYTES,
};

/// The dedicated buffer partial multipart bodies reassemble in — decoupled
/// from the seen set so its eviction can never break reassembly, and
/// bounded by **byte budgets** (per group, per author, global) plus a
/// stale-group TTL instead of a shard-count cap. "Unbounded message size" is
/// achieved by budgeted, evictable buffering, never an unbounded collection.
///
/// # Examples
///
/// A new store holds no group.
///
/// ```
/// use std::time::Instant;
///
/// use habilis_network_protocol::reassembly::ReassemblyStore;
///
/// let mut store = ReassemblyStore::default();
/// assert_eq!(store.sweep_stale(Instant::now()).count(), 0);
/// ```
#[derive(Debug, Default, Clone)]
pub struct ReassemblyStore {
    pub(super) groups: HashMap<GroupKey, PartialGroup>,
    pub(super) ledger: ByteLedger<HashMap<AuthorKey, usize>>,
    /// The tickets of the groups that completed, until the next [`Self::take_asks`].
    completed: Vec<RepairTicket>,
    /// When each group was last said to be complete once more, for those of the last idle time.
    told_again: HashMap<GroupKey, Instant>,
    /// No group is due before this. It can be early, after a group gained or went.
    wake: Option<Instant>,
}

impl ReassemblyStore {
    /// Buffer one shard; when it completes its group, synthesize and return
    /// the logical message and free the group's budget. The caller keys
    /// surfacing-once separately (`reassembled_groups`). A message with no shard header, or one whose
    /// total or index is out of bounds, is dropped: a `Verified` shard always has its author key.
    ///
    /// # Panics
    /// Never. Two reads can name a panic and neither can fire: the group that just completed is by construction still
    /// stored, and a complete group has its header, because a group is complete only when its slot 0 is filled and the
    /// ingest that fills slot 0 sets the header in the same step.
    pub fn ingest(&mut self, shard_msg: &Verified, now: Instant) -> ShardIngest {
        let Some(shard) = shard_msg.shard.as_ref().filter(|shard| shard.in_bounds()) else {
            return ShardIngest::Dropped;
        };
        let key: GroupKey = (shard_msg.key(), shard.group.clone());
        let charge = slot_charge(shard_msg.body.as_str().len());

        let held = self.groups.get(&key);
        let facts = held.map(|group| GroupFacts {
            total: group.total,
            kind: &group.kind,
            bytes: group.bytes,
        });
        let slot_filled = held.is_some_and(|group| group.slots.has(shard.index));
        let incoming = ShardFacts {
            total: shard.total,
            kind: &shard_msg.kind,
            charge,
        };
        match group_rules::shard_step(facts, &incoming, slot_filled) {
            ShardStep::Drop => return ShardIngest::Dropped,
            ShardStep::EvictGroup => {
                self.evict(&key);
                tracing::warn!(
                    target: LOG_TARGET,
                    group = %key.1,
                    "partial shard group exceeded its byte budget; dropped"
                );
                return ShardIngest::Dropped;
            }
            ShardStep::Admit => {}
        }

        if !self.admit(&key, charge) {
            return ShardIngest::Dropped;
        }

        let group: &mut PartialGroup =
            self.groups
                .entry(key.clone())
                .or_insert_with(|| PartialGroup {
                    total: shard.total,
                    kind: shard_msg.kind.clone(),
                    slots: BTreeMap::new(),
                    header: None,
                    bytes: 0,
                    last_seen: now,
                    created_at: now,
                    ask: None,
                });
        group.last_seen = now;
        group.bytes += charge;
        let fill = slot_map::fill_slot(
            &mut group.slots,
            group.total,
            shard.index,
            shard_msg.body.as_str(),
        );
        if shard.index == 0 {
            group.header = Some(shard_msg.clone());
        }
        self.ledger.charge(key.0, charge);
        if fill == SlotFill::Buffered
            && let Some(ask) = group.ask.as_mut()
        {
            ask.count(shard.index);
        }

        if fill != SlotFill::Complete {
            let due = group.due();
            self.wake_by(due);
            return ShardIngest::Buffered;
        }
        let group_id = &key.1;
        let complete = self.evict(&key).expect("just-completed group is stored");
        let total = complete.total;
        match synthesize_logical(complete, group_id) {
            Some(logical) => {
                self.completed.push(RepairTicket {
                    author: key.0,
                    group: group_id.clone(),
                    held: total,
                    total,
                    missing: Vec::new(),
                });
                ShardIngest::Complete(Box::new(logical))
            }
            None => ShardIngest::Dropped,
        }
    }

    /// Reap partial groups that made no progress for `REASSEMBLY_STALE`
    /// or outlived `REASSEMBLY_MAX_GROUP_LIFETIME` outright (a trickle
    /// of one shard per idle window must not pin its bytes forever). It returns
    /// the groups that it dropped, each with why. A group that stalled gives
    /// [`Reaped::Stale`], also when it is past the lifetime.
    pub fn sweep_stale(
        &mut self,
        now: Instant,
    ) -> impl Iterator<Item = (AuthorKey, ShardGroup, Reaped)> + use<> {
        let stale: Vec<(GroupKey, PartialGroup)> = self
            .groups
            .extract_if(|_, group| {
                let idle = now.duration_since(group.last_seen);
                let age = now.duration_since(group.created_at);
                group_rules::group_fate(idle, age) != GroupFate::Keep
            })
            .collect();
        for (key, group) in &stale {
            self.release(key.0, group);
        }
        stale.into_iter().map(move |((author, group_id), group)| {
            let idle = now.duration_since(group.last_seen);
            let age = now.duration_since(group.created_at);
            let why = if group_rules::group_fate(idle, age) == GroupFate::Expired {
                Reaped::Expired
            } else {
                Reaped::Stale
            };
            (author, group_id, why)
        })
    }

    /// Make room for `charge` under the author and global budgets, by the plan of [`budget_plan::plan`]. The
    /// author budget evicts *that author's* stalest incomplete groups (a hostile peer exhausts only itself); a
    /// breach that no eviction of the author's fixes refuses the newcomer, and evicts nothing.
    fn admit(&mut self, key: &GroupKey, charge: usize) -> bool {
        let held = Held {
            author: self.ledger.held_by(&key.0),
            total: self.ledger.total,
        };
        let plan = budget_plan::plan(BUDGETS, held, charge, || self.stalest_first(&key.0, key));
        match plan {
            BudgetPlan::Admit { evict } => {
                for victim in &evict {
                    self.evict(victim);
                    tracing::warn!(
                        target: LOG_TARGET,
                        group = %victim.1,
                        "author reassembly budget breached; stalest partial group evicted"
                    );
                }
                true
            }
            BudgetPlan::RefuseAuthor => {
                tracing::warn!(
                    target: LOG_TARGET,
                    group = %key.1,
                    "author reassembly budget exhausted by one group; dropped"
                );
                false
            }
            BudgetPlan::RefuseTotal => {
                tracing::warn!(
                    target: LOG_TARGET,
                    group = %key.1,
                    "global reassembly budget breached; incoming shard group dropped"
                );
                false
            }
        }
    }

    /// The groups of `author` other than `except` with the bytes each is charged, the least recently touched first,
    /// one at a time: each step scans for the stalest group not yielded yet, so a breach that evicts `k` groups
    /// allocates for `k` keys and a shard that breaches nothing never runs it.
    fn stalest_first<'store>(
        &'store self,
        author: &'store AuthorKey,
        except: &'store GroupKey,
    ) -> impl Iterator<Item = (GroupKey, usize)> + 'store {
        let mut yielded: Vec<GroupKey> = Vec::new();
        iter::from_fn(move || {
            let candidates = self
                .groups
                .iter()
                .filter(|(key, _)| key.0 == *author && *key != except && !yielded.contains(key));
            let (key, group) = candidates.min_by_key(|(_, group)| group.last_seen)?;
            yielded.push(key.clone());
            Some((key.clone(), group.bytes))
        })
    }

    /// The partial groups that the store holds, and the bytes that they are charged.
    #[must_use]
    pub fn size(&self) -> (usize, usize) {
        (self.groups.len(), self.ledger.total)
    }

    /// Accounting snapshot `(groups, total_bytes, max_author_bytes)` for the
    /// adversarial suite's budget tripwires.
    #[cfg(feature = "adversarial")]
    #[must_use]
    pub fn stats(&self) -> (usize, usize, usize) {
        let groups = self.groups.len();
        (
            groups,
            self.ledger.total,
            self.ledger.authors.values().copied().max().unwrap_or(0),
        )
    }

    fn wake_by(&mut self, due: Instant) {
        self.wake = Some(self.wake.map_or(due, |wake| wake.min(due)));
    }

    /// Says once more that the group is complete, in the next [`Self::take_asks`]: its author still
    /// sends shards of it, so it did not hear. It says so at most once in
    /// `REASSEMBLY_ASK_IDLE` for a group.
    pub fn complete_again(
        &mut self,
        author: AuthorKey,
        group: ShardGroup,
        total: u32,
        now: Instant,
    ) {
        self.told_again
            .retain(|_, at| now.saturating_duration_since(*at) < REASSEMBLY_ASK_IDLE);
        let key = (author, group);
        if self.told_again.contains_key(&key) {
            return;
        }
        self.completed.push(RepairTicket {
            author,
            group: key.1.clone(),
            held: total,
            total,
            missing: Vec::new(),
        });
        self.told_again.insert(key, now);
    }

    /// When [`Self::take_asks`] may next give the ask of a partial group, or `None` when no partial
    /// group waits. It costs nothing: the time can be early, and that call then gives nothing.
    #[must_use]
    pub fn next_ask_at(&self) -> Option<Instant> {
        if self.groups.is_empty() {
            return None;
        }
        self.wake
    }

    /// What is due at `now`: one ticket for each group that completed since the last call, and one
    /// ask for each partial group whose time has come. A call with nothing due costs nothing, so a
    /// caller can make one after each arrival.
    pub fn take_asks(&mut self, now: Instant) -> impl Iterator<Item = RepairTicket> {
        let mut tickets = mem::take(&mut self.completed);
        if self.next_ask_at().is_none_or(|due| due > now) {
            return tickets.into_iter();
        }
        let mut wake: Option<Instant> = None;
        for ((author, group_id), group) in &mut self.groups {
            if group.due() <= now {
                let missing = slot_map::missing_ranges(
                    group.slots.keys().copied(),
                    group.total,
                    REASSEMBLY_ASK_MAX_SHARDS,
                    REASSEMBLY_ASK_MAX_RANGES,
                );
                let silent = match &group.ask {
                    Some(ask) if !ask.gained => ask.silent.saturating_add(1),
                    Some(_) | None => 0,
                };
                group.ask = Some(Ask {
                    at: now,
                    size: shard_count(&missing),
                    ranges: missing.clone(),
                    came: 0,
                    gained: false,
                    silent,
                });
                tickets.push(RepairTicket {
                    author: *author,
                    group: group_id.clone(),
                    held: u32::try_from(group.slots.len()).unwrap_or(group.total),
                    total: group.total,
                    missing,
                });
            }
            let due = group.due();
            wake = Some(wake.map_or(due, |other| other.min(due)));
        }
        self.wake = wake;
        tickets.into_iter()
    }

    /// Remove a group and release its budget.
    fn evict(&mut self, key: &GroupKey) -> Option<PartialGroup> {
        let group = self.groups.remove(key)?;
        self.release(key.0, &group);
        Some(group)
    }

    fn release(&mut self, author: AuthorKey, group: &PartialGroup) {
        self.ledger.release(author, group.bytes);
    }
}

/// Build the logical-message surfacing view from a completed group: shard 0's
/// envelope (kind/author/pubkey/mesh/ts), the concatenated body, the group as
/// `id`, and no `shard` (the view is not a wire message; the shards are).
/// `None` only when the concatenated body fails
/// validation — fail closed rather than surface a malformed body.
fn synthesize_logical(group: PartialGroup, group_id: &ShardGroup) -> Option<Authored> {
    // Sized up front: this runs on every completed multipart body, and the
    // total is already known from the slots.
    let mut body = String::with_capacity(group.slots.values().map(String::len).sum());
    for slot in group.slots.values() {
        body.push_str(slot);
    }
    let body = MessageBody::try_new(&body).ok()?;
    // A complete group has its shard 0, and the shard 0 that fills its slot sets the header in the same step.
    let header = group
        .header
        .expect("a complete group has the header that its shard 0 set");
    Some(synthesize_from(&header, body, group_id))
}

/// The shared synthesis step: `envelope` (a shard-0 frame) becomes the logical
/// view with the concatenated `body`, the group as `id`, and no `shard`.
#[must_use]
/// # Panics
/// If the envelope carries no shard header; callers only pass shard messages.
///
/// # Examples
///
/// It builds the logical message of a completed group. `ShardGroup` is in the private shard module, so this is not compiled.
///
/// ```ignore
/// use habilis_network_protocol::identity::Identity;
/// use habilis_network_protocol::messages::{AppTag, BuildMsgParams, MessageBody, build_msg_bytes};
/// use habilis_network_protocol::meshes::MeshId;
/// use habilis_network_protocol::Nickname;
///
/// use habilis_network_protocol::{Mesh, MeshConfig, MeshName, Seed};
///
/// let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
/// let mesh = Mesh::try_new(Seed::new([4u8; 32]), MeshName::try_new("chat").expect("a name"), config)
///     .expect("a mesh");
///
/// let id = MeshId::try_new(&mesh.to_string()).expect("a valid id");
/// let identity = Identity::generate();
/// let author = Nickname::try_new("alice").expect("a nickname");
/// let tag = AppTag::try_new("chat").expect("a tag");
/// let body = MessageBody::try_new("hello").expect("a body");
/// let params = BuildMsgParams::new(tag, &id, &author, body);
/// let (_frame, verified) = build_msg_bytes(params, &identity).expect("a message builds");
///
/// // The ShardGroup of the shard header.
/// let authored = synthesize_from(&verified, MessageBody::try_new("hello").expect("a body"), &group);
/// ```
pub fn synthesize_from(header: &Verified, body: MessageBody, group_id: &ShardGroup) -> Authored {
    let mut envelope = Message::clone(header);
    envelope.id =
        MessageId::try_new(group_id.as_str()).expect("a shard group is a valid message id");
    envelope.body = body;
    envelope.shard = None;
    Authored::new(envelope, header.key())
}

#[cfg(test)]
impl PartialGroup {
    /// Whether a slot of the group is still empty, for the tests: ingest frees a group the moment it is complete.
    pub(super) fn lacks_a_shard(&self) -> bool {
        (self.slots.filled() as u64) < u64::from(self.total)
    }
}
