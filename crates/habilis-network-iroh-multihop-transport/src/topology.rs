//! Link-state dissemination: a peer's advertised **link-vector** (the links it
//! measures itself, plus its own underlay dial address) and the assembly of many
//! peers' vectors into the routing [`Graph`] that each node reads its next hops from.
//!
//! Each origin advertises only its *own* outbound links and its own underlay
//! address, carrying a monotonic `seq` so a newer vector supersedes an older one
//! (last-writer-wins per origin). Every node folds the freshest vector from each
//! origin into one metric-weighted graph and runs Dijkstra locally.

use std::collections::{HashMap, HashSet};

use habilis_network_util::js_number::JsUint;
use iroh::{EndpointAddr, SecretKey};
use iroh_base::Signature;
use n0_future::time::{Duration, Instant, SystemTime};
use serde::{Deserialize, Serialize};

use crate::admission::{Admission, Limits, Skew};
use crate::app_id::{AppId, UnderlayId};
use crate::graph::{self, Graph, Link};
use crate::hop_budget::HopBudget;
use crate::link_metric::LinkMetric;
use crate::next_hop;
use crate::next_hop::NextHop;
use crate::origin_state::{Expiry, OriginState, Sequenced};
/// How long a vector stays without a newer one, unless the handle says otherwise.
pub(crate) const DEFAULT_VECTOR_MAX_AGE: Duration = Duration::from_secs(45);

/// How far ahead of our wall clock the `seq` of a vector may be: the clock of its origin runs fast. A node with a
/// fast clock still routes, so the bound is wide (a clock that is minutes off is common, one that is hours off is
/// broken). It also bounds the memory of a removed origin, which is kept until the wall clock passes its `seq` by
/// the max age: at most this bound and the max age after the removal, per origin.
///
/// The price: an origin whose fast clock is then corrected, a node that restarts after a clock step, has its last
/// vector remembered as the highest `seq` of its removal, and every new vector of it is refused until the
/// corrected clock passes that `seq`, for up to this bound. Only the origin does this to itself.
pub(crate) const MAX_CLOCK_AHEAD: Duration = Duration::from_mins(10);

/// Milliseconds since the Unix epoch: what a vector's `seq` counts. A clock past the bound that a JSON integer holds exactly (a date
/// 285 000 years out) reads as the bound, so no `seq` that this node makes is one that a reader refuses.
pub(crate) fn wall_clock_ms() -> u64 {
    let since = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let millis = since.map_or(0, |since| {
        u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
    });
    JsUint::saturating(millis).get()
}

/// What a link-vector signature covers, so a signature made for anything else
/// with the same key can never be replayed as one.
pub(crate) const LINK_VECTOR_DOMAIN: &[u8] =
    b"habilis-network-iroh-multihop-transport link-vector v1\0";

/// One peer's advertised view of its **own** outbound links plus how to dial its
/// multihop underlay — the gossiped payload. `seq` orders successive vectors
/// from the same `origin`; it is the origin's wall-clock time in milliseconds,
/// so a restart does not start again at 1 and lose to the vectors it sent
/// before, and a vector more than the max age behind the wall clock, or more than the clock-ahead bound ahead of it, is refused.
///
/// Signed by the origin's own key. The `origin` field is the verifying key, so
/// the proof needs nothing else: a node cannot advertise an underlay address, or
/// a link, in another peer's name.
///
/// # Examples
///
/// A link vector is signed by its origin, and its origin is the key that signed it.
///
/// ```
/// use habilis_network_iroh_multihop_transport::{AppId, LinkVector};
/// use habilis_network_util::js_number::JsUint;
/// use iroh_base::{EndpointAddr, SecretKey};
///
/// let secret = SecretKey::from_bytes(&[1u8; 32]);
/// let vector = LinkVector::signed(&secret, JsUint::from(1_u32), EndpointAddr::new(secret.public()), Vec::new());
/// assert_eq!(vector.origin(), AppId::new(secret.public()));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkVector {
    pub(crate) origin: AppId,
    /// The wall clock in milliseconds at the time of making: at most the bound of a JSON integer in `JavaScript`, which a reader refuses past.
    pub(crate) seq: JsUint,
    /// How to reach this origin's multihop **underlay** endpoint. A hop with no
    /// advertised underlay address cannot be dialed, so any route through it is
    /// dropped.
    pub(crate) underlay: EndpointAddr,
    pub(crate) links: Vec<(AppId, LinkMetric)>,
    /// The origin's signature over every field above.
    #[serde(rename = "sig")]
    pub(crate) signature: Signature,
}

pub(crate) fn signing_bytes(
    origin: &AppId,
    seq: u64,
    underlay: &EndpointAddr,
    links: &[(AppId, LinkMetric)],
) -> Vec<u8> {
    let mut bytes = LINK_VECTOR_DOMAIN.to_vec();
    bytes.extend(
        postcard::to_allocvec(&(origin, seq, underlay, links)).expect("a link vector serializes"),
    );
    bytes
}

impl LinkVector {
    /// Build a vector from this node's direct neighbours and their measured
    /// costs, signed with `secret`, whose public key becomes the origin.
    /// `underlay` is our own underlay [`EndpointAddr`], advertised so peers can
    /// route through us.
    #[must_use]
    pub fn signed(
        secret: &SecretKey,
        seq: JsUint,
        underlay: EndpointAddr,
        links: Vec<(AppId, u32)>,
    ) -> Self {
        let origin = AppId::new(secret.public());
        let links: Vec<(AppId, LinkMetric)> = links
            .into_iter()
            .map(|(id, cost)| (id, LinkMetric::new(cost)))
            .collect();
        let signature = secret.sign(&signing_bytes(&origin, seq.get(), &underlay, &links));
        Self {
            origin,
            seq,
            underlay,
            links,
            signature,
        }
    }

    /// The endpoint id that made this vector and signed it.
    #[must_use]
    pub fn origin(&self) -> AppId {
        self.origin
    }

    /// Whether the origin signed exactly these fields.
    /// Whether this vector lists a usable link to `other`.
    fn names_usably(&self, other: AppId) -> bool {
        self.links
            .iter()
            .any(|(to, metric)| *to == other && metric.is_usable())
    }

    fn is_signed_by_origin(&self) -> bool {
        let bytes = signing_bytes(&self.origin, self.seq.get(), &self.underlay, &self.links);
        self.origin.get().verify(&bytes, &self.signature).is_ok()
    }
}

/// The received link-vectors, kept freshest-per-origin — the routing table's raw
/// material. The next hop of a cell is read from them: they are folded into a graph on demand.
///
/// # Examples
///
/// A topology accepts a signed link vector from a member.
///
/// ```
/// use std::time::Duration;
///
/// use habilis_network_iroh_multihop_transport::{LinkVector, Topology};
/// use habilis_network_util::js_number::JsUint;
/// use iroh_base::{EndpointAddr, SecretKey};
///
/// let secret = SecretKey::from_bytes(&[1u8; 32]);
/// let vector = LinkVector::signed(&secret, JsUint::from(1_u32), EndpointAddr::new(secret.public()), Vec::new());
/// let mut topology = Topology::with_max_age(Duration::from_secs(60));
/// assert!(topology.ingest_at(vector, tokio::time::Instant::now(), 1));
/// ```
#[derive(Debug)]
pub struct Topology {
    /// Every origin that is held or gone. A removed or expired origin is remembered with the highest `seq` held
    /// for it: a vector at or below it is refused until the wall clock has left it more than the max age behind
    /// (and one max age has passed since the removal on the monotonic clock), so the last vector of a peer that left
    /// cannot come back as if new (a late joiner gets it again at its next advertisement).
    origins: HashMap<AppId, OriginState<LinkVector, Instant>>,
    max_age: Duration,
    /// When a vector last refused for its age was reported in the log.
    last_skew_report: Option<Instant>,
    /// Raised each time the held vectors change, so a value that was computed from the graph can tell that it is
    /// stale without reading the graph.
    generation: u64,
}

impl Default for Topology {
    fn default() -> Self {
        Self::with_max_age(DEFAULT_VECTOR_MAX_AGE)
    }
}

impl Sequenced for LinkVector {
    fn seq(&self) -> u64 {
        self.seq.get()
    }
}

impl Topology {
    /// An empty table whose vectors live for `max_age` without a newer one.
    ///
    /// The age is also how old a vector may be when it arrives, and the least time that a
    /// removed origin is remembered. It trades two things: a short age drops a
    /// peer that only missed a tick or two under load, and a long one keeps the
    /// routes of a crashed peer. A peer's clock more than `max_age` behind ours
    /// has its vectors refused, and one more than `MAX_CLOCK_AHEAD` (ten minutes) ahead of it too.
    #[must_use]
    pub fn with_max_age(max_age: Duration) -> Self {
        Self {
            origins: HashMap::new(),
            max_age,
            last_skew_report: None,
            generation: 0,
        }
    }

    /// The number of changes that the held vectors have had: it rises when a vector is taken in or removed, and
    /// never when a vector is refused or only renewed in place.
    #[must_use]
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether to report a vector refused for its age now: once per max age. A
    /// peer with a wrong clock sends a vector every 15 s, so without this limit
    /// it is one line each time, and the limit is global so that a flood of keys
    /// cannot grow it.
    fn should_report_skew(&mut self, now: Instant) -> bool {
        if self
            .last_skew_report
            .is_some_and(|at| now.duration_since(at) < self.max_age)
        {
            return false;
        }
        self.last_skew_report = Some(now);
        true
    }

    /// Ingest a received vector, keeping it only if its origin signed it, its `seq` is within the max age behind our
    /// wall clock and the clock-ahead bound before it, it is above what we removed for that origin,
    /// and it is newer (`seq`) than what we hold. Returns whether the store
    /// changed.
    pub fn ingest(&mut self, vector: LinkVector) -> bool {
        self.ingest_at(vector, Instant::now(), wall_clock_ms())
    }

    /// [`ingest`](Self::ingest) at a given time, for the age-out. Only a newer
    /// vector is fresh: a peer that has gone cannot be kept alive by a copy of
    /// its last vector turning up again.
    pub fn ingest_at(&mut self, vector: LinkVector, now: Instant, wall_ms: u64) -> bool {
        if !vector.is_signed_by_origin() {
            return false;
        }
        let skew_ms = wall_ms.abs_diff(vector.seq.get());
        let limits = Limits {
            max_age: self.max_age,
            max_ahead: MAX_CLOCK_AHEAD,
        };
        let standing = OriginState::standing(self.origins.get(&vector.origin), |held| {
            held.underlay == vector.underlay && held.links == vector.links
        });
        let admission = Admission::of(
            vector.seq.get(),
            Skew::between(vector.seq.get(), wall_ms),
            limits,
            standing,
        );
        if admission == Admission::Skewed && self.should_report_skew(now) {
            tracing::warn!(
                origin = %vector.origin.fmt_short(),
                skew_secs = skew_ms / 1000,
                max_age_secs = self.max_age.as_secs(),
                "link-state refused: the sender's clock is behind ours by more than the max \
                 age or ahead of ours by more than the clock-ahead bound, so it is no hop and no destination until the \
                 clocks agree"
            );
        }
        if !admission.is_taken() {
            return false;
        }
        // A vector that only renews the one held (the same address and links, a newer seq) keeps its age
        // fresh and changes no route: the generation stays, and the next hops cached for it stay.
        if admission == Admission::Change {
            self.generation += 1;
        }
        self.origins.insert(
            vector.origin,
            OriginState::Held {
                vector,
                received: now,
            },
        );
        true
    }

    /// Drop an origin's advertised links (e.g. when the peer leaves the mesh) and
    /// remember its highest `seq`. Returns whether anything was removed.
    pub fn remove(&mut self, origin: AppId) -> bool {
        self.remove_at(origin, Instant::now())
    }

    fn remove_at(&mut self, origin: AppId, now: Instant) -> bool {
        let Some(gone) = self
            .origins
            .get(&origin)
            .and_then(|state| state.removed(now))
        else {
            return false;
        };
        self.generation += 1;
        self.origins.insert(origin, gone);
        true
    }

    /// Drop every vector whose newest version arrived more than the max age
    /// before `now`: the peer crashed, or left without a word, and its edges must
    /// not stay in the graph. Also forgets the memory of a removal when the wall clock has left its `seq` more than
    /// the max age behind and the removal is more than the max age old.
    /// Returns how many vectors were dropped.
    pub fn expire_older_than(&mut self, now: Instant, wall_ms: u64) -> usize {
        let max_age = self.max_age;
        let mut expired = 0;
        let mut forgotten: Vec<AppId> = Vec::new();
        let mut removed: Vec<AppId> = Vec::new();
        for (origin, state) in &self.origins {
            let age = now.saturating_duration_since(*state.since());
            match state.expiry(age, wall_ms, max_age) {
                Expiry::Keep => {}
                Expiry::Remove => removed.push(*origin),
                Expiry::Forget => forgotten.push(*origin),
            }
        }
        for origin in &removed {
            self.remove_at(*origin, now);
            expired += 1;
        }
        for origin in &forgotten {
            self.origins.remove(origin);
        }
        expired
    }

    /// Whether a vector of `origin` was held and removed, and the memory of it is kept: the peer
    /// left, or its vector expired.
    #[must_use]
    pub fn is_gone(&self, origin: AppId) -> bool {
        matches!(self.origins.get(&origin), Some(OriginState::Gone { .. }))
    }

    /// The vector held for `origin`, if it is held.
    fn vector_of(&self, origin: &AppId) -> Option<&LinkVector> {
        self.origins.get(origin).and_then(OriginState::vector)
    }

    /// Every vector held.
    fn held(&self) -> impl Iterator<Item = &LinkVector> {
        self.origins.values().filter_map(OriginState::vector)
    }

    /// The underlay address an origin advertised, for dialing a hop through it.
    pub(crate) fn underlay_of(&self, origin: AppId) -> Option<EndpointAddr> {
        self.vector_of(&origin)
            .map(|vector| vector.underlay.clone())
    }

    /// The application id of the origin whose advertised underlay endpoint is
    /// `underlay_id`, if we hold a vector from it.
    #[must_use]
    pub fn app_id_of(&self, underlay_id: UnderlayId) -> Option<AppId> {
        let mut held = self.held();
        let vector = held.find(|vector| UnderlayId::new(vector.underlay.id) == underlay_id)?;
        Some(vector.origin)
    }

    /// The next hop of a cell at `node` for `dst`, from the vectors that we hold, with the hops that are stuck
    /// removed and the hops in wait behind the others: see [`next_hop::next_hop`]. No cell came from anywhere
    /// here (`from` is applied by the caller). Only a path of at most `budget` links counts: the link to the
    /// neighbor, and at most one fewer from it.
    pub(crate) fn next_hop(
        &self,
        node: AppId,
        dst: AppId,
        stuck: &HashSet<AppId>,
        waiting: &HashSet<AppId>,
        budget: HopBudget,
    ) -> NextHop {
        let Some(beyond) = budget.after_first_link() else {
            return NextHop::Unreachable;
        };
        let graph = self.graph();
        // A neighbor with no vector has no underlay address: this node cannot dial it, so it is no candidate
        // until its vector is here.
        let links = graph.links_of(node).iter();
        let known = links.filter(|(neighbor, _)| self.vector_of(neighbor).is_some());
        let dialable: Vec<(AppId, LinkMetric)> = known.copied().collect();
        next_hop::next_hop(
            &dialable,
            &graph.distances_within(dst, beyond),
            next_hop::GateView { waiting, stuck },
            None,
        )
    }

    /// A JSON-serializable snapshot of the routing graph from `self_id`'s point
    /// of view — every metric-labelled edge assembled from the held vectors, plus
    /// which node is "us". Backs the `topology` IPC query.
    #[must_use]
    pub fn view(&self, self_id: AppId) -> TopologyView {
        let edges: Vec<TopologyEdge> = self
            .held()
            .flat_map(|vector| {
                vector.links.iter().map(move |(to, metric)| TopologyEdge {
                    from: vector.origin.to_string(),
                    to: to.to_string(),
                    metric: metric.get(),
                })
            })
            .collect();
        TopologyView {
            self_id: self_id.to_string(),
            edges,
        }
    }

    /// The directed, metric-weighted graph assembled from every held vector.
    ///
    /// A link `a -> b` is an edge only when both ends name it: the vector of `a` lists `b`, and the vector of `b`
    /// lists `a` ([`graph::usable_link`]). A member that lists a link to a peer that does not list it back would draw
    /// that peer's cells and drop them until its vector expires, so a lone claim adds no edge. A link comes up when
    /// the second of the two vectors arrives, not the first.
    fn graph(&self) -> Graph {
        let mut graph = Graph::default();
        for vector in self.held() {
            for (neighbor, metric) in &vector.links {
                let named_back = self
                    .vector_of(neighbor)
                    .is_some_and(|other| other.names_usably(vector.origin));
                if graph::usable_link(metric.is_usable(), named_back) {
                    graph.insert_link(Link {
                        from: vector.origin,
                        to: *neighbor,
                        cost: *metric,
                    });
                }
            }
        }
        graph
    }
}

/// A node's-eye view of the routing graph, ready to serialize to JSON for the
/// `topology` IPC query.
///
/// # Examples
///
/// A view of the topology serializes for a caller that prints it.
///
/// ```
/// use std::time::Duration;
///
/// use habilis_network_iroh_multihop_transport::{AppId, Topology};
/// use iroh_base::SecretKey;
///
/// let topology = Topology::with_max_age(Duration::from_secs(60));
/// let view = topology.view(AppId::new(SecretKey::from_bytes(&[1u8; 32]).public()));
/// fn assert_serialize<T: serde::Serialize>(_: &T) {}
/// assert_serialize(&view);
/// ```
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct TopologyView {
    /// This node's own endpoint id (hex) — the graph's "you".
    pub self_id: String,
    /// The links of the graph, one per edge.
    pub edges: Vec<TopologyEdge>,
}

/// One directed, metric-labelled edge in a [`TopologyView`].
///
/// # Examples
///
/// The topology view builds an edge, and a caller outside the crate has no other way to make one, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_iroh_multihop_transport::TopologyEdge;
///
/// # fn demo(edge: &TopologyEdge) -> TopologyEdge {
/// edge.clone()
/// # }
/// ```
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct TopologyEdge {
    /// The endpoint id at one end, in hex.
    pub from: String,
    /// The endpoint id at the other end, in hex.
    pub to: String,
    /// The routing cost of the link.
    pub metric: u32,
}

#[cfg(test)]
mod fuzz {
    use std::fs;
    use std::path::Path;

    use n0_future::time::{Duration, Instant};

    use super::{LinkVector, Topology, signing_bytes};

    /// What the reader of a link vector must hold for any bytes: a text that parses as a vector is judged without a panic (its signature
    /// is checked by an origin that is any key, and `signing_bytes` holds an `expect` on a value that came off the wire), the parsed
    /// vector writes and reads back as itself, and a topology that is offered it keeps it only if it is signed.
    fn check_link_vector(bytes: &[u8]) {
        let read: Result<LinkVector, serde_json::Error> = serde_json::from_slice(bytes);
        let Ok(vector) = read else {
            return;
        };
        let signed = vector.is_signed_by_origin();
        let _ = signing_bytes(
            &vector.origin,
            vector.seq.get(),
            &vector.underlay,
            &vector.links,
        );

        let written = serde_json::to_vec(&vector).expect("a vector that was read serializes");
        let again: LinkVector =
            serde_json::from_slice(&written).expect("a vector that was written reads back");
        assert_eq!(again, vector, "a vector reads back as itself");

        let mut topology = Topology::with_max_age(Duration::from_secs(60));
        let kept = topology.ingest_at(vector.clone(), Instant::now(), vector.seq.get());
        assert!(
            !kept || signed,
            "a topology kept a vector that its origin did not sign"
        );
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn link_vector_holds_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_link_vector(bytes));
    }

    /// The golden vector is the seed: its text goes through the property, and so does every prefix of it.
    #[test]
    fn link_vector_holds_for_the_golden_vector() {
        let _guard = ::habilis_network_test_tracing::init();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/link-vector.json");
        let text = fs::read(path).expect("the fixture reads");
        check_link_vector(&text);
        for end in 0..text.len() {
            check_link_vector(&text[..end]);
        }
    }
}

#[cfg(test)]
mod tests {
    use n0_future::time::{Duration, Instant};

    use std::collections::{HashMap, HashSet};

    use habilis_network_util::js_number::JsUint;

    use super::{LinkVector, Topology};
    use crate::app_id::{AppId, UnderlayId};
    use crate::cell::MAX_CELL_HOPS;
    use crate::hop_budget::HopBudget;
    use crate::next_hop::NextHop;
    use iroh::{EndpointAddr, SecretKey};

    use crate::link_metric;

    /// A clock that reads earlier than the last report (a browser clock, or a test that passes a time out of
    /// order) does not panic: the report is held back, as inside the max age.
    #[test]
    fn a_skew_report_with_an_earlier_clock_does_not_panic() {
        let _guard = ::habilis_network_test_tracing::init();
        let later = Instant::now() + Duration::from_secs(10);
        let earlier = Instant::now();
        let mut topology = Topology::with_max_age(Duration::from_secs(45));

        assert!(
            topology.should_report_skew(later),
            "the first report goes out"
        );
        assert!(
            !topology.should_report_skew(earlier),
            "a time before the last report is inside the max age"
        );
    }
    fn eid(seed: u8) -> AppId {
        AppId::new(SecretKey::from_bytes(&[seed; 32]).public())
    }

    /// The key behind an id the tests made with `eid`.
    fn secret_of(origin: AppId) -> SecretKey {
        (0..=u8::MAX)
            .map(|seed| SecretKey::from_bytes(&[seed; 32]))
            .find(|secret| secret.public() == origin.get())
            .expect("the id was made by `eid`")
    }

    fn vector(origin: AppId, seq: u64, links: &[(AppId, u32)]) -> LinkVector {
        let seq = JsUint::new(seq).expect("a test seq within the bound");
        LinkVector::signed(
            &secret_of(origin),
            seq,
            EndpointAddr::new(origin.get()),
            links.iter().map(|(to, cost)| (*to, *cost)).collect(),
        )
    }

    /// Ingest a vector as if it arrived when its own clock said it was made.
    fn ingest(store: &mut Topology, vector: LinkVector) -> bool {
        let wall = vector.seq.get();
        store.ingest_at(vector, Instant::now(), wall)
    }

    /// The links of a mesh whose members all name each other: every link `a -> b` that `b` does not name back gets
    /// `b -> a` at the same cost, and a member that only others name gets a vector. A link is an edge only when
    /// both ends name it, so a test that wants a link builds both ends.
    fn symmetric(links: Vec<(AppId, Vec<(AppId, u32)>)>) -> Vec<(AppId, Vec<(AppId, u32)>)> {
        let mut by_origin: Vec<(AppId, Vec<(AppId, u32)>)> = links;
        let mut claims: Vec<(AppId, AppId, u32)> = Vec::new();
        for (from, out) in &by_origin {
            for (to, cost) in out {
                claims.push((*from, *to, *cost));
            }
        }
        for (from, to, cost) in claims {
            let held = by_origin.iter().position(|(origin, _)| *origin == to);
            let Some(entry) = held else {
                by_origin.push((to, vec![(from, cost)]));
                continue;
            };
            if !by_origin[entry].1.iter().any(|(named, _)| *named == from) {
                by_origin[entry].1.push((from, cost));
            }
        }
        by_origin
    }

    /// Ingest the vectors of a mesh whose members name each other (see `symmetric`).
    fn ingest_symmetric(store: &mut Topology, links: Vec<(AppId, Vec<(AppId, u32)>)>) {
        for (origin, out) in symmetric(links) {
            assert!(
                ingest(store, vector(origin, 1, &out)),
                "a vector of the mesh is taken"
            );
        }
    }

    fn secs(count: u64) -> Duration {
        Duration::from_secs(count)
    }

    /// The generation rises when a vector is taken in, and not when a vector is refused: a value computed from the
    /// graph is stale exactly when the generation moved.
    #[test]
    fn the_generation_rises_when_a_vector_is_taken_in_and_not_when_it_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let mut store = Topology::default();
        let start = store.generation();

        assert!(
            ingest(&mut store, vector(na, 7_000, &[(nb, 1)])),
            "the first vector is taken in"
        );
        let after_first = store.generation();
        assert!(
            !ingest(&mut store, vector(na, 7_000, &[(nb, 1)])),
            "the same seq"
        );
        assert!(
            !ingest(&mut store, vector(na, 6_000, &[(nb, 1)])),
            "an older seq"
        );
        let after_refused = store.generation();
        assert!(
            ingest(&mut store, vector(na, 8_000, &[])),
            "a newer vector is taken in"
        );
        let after_newer = store.generation();

        assert!(after_first > start, "a vector that was taken in");
        assert_eq!(after_refused, after_first, "refused vectors change nothing");
        assert!(
            after_newer > after_refused,
            "a newer vector replaces the old"
        );
    }

    /// A removal and an expiry both change the graph, so both raise the generation: a next hop that was cached
    /// from the vector of a hop that left is not used again.
    #[test]
    fn the_generation_rises_when_a_vector_is_removed_or_expires() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc) = (eid(1), eid(2), eid(3));
        let start = Instant::now();
        let mut store = Topology::default();
        assert!(
            store.ingest_at(vector(na, 7_000, &[(nc, 1)]), start, 7_000),
            "the vector of na is taken in"
        );
        assert!(
            store.ingest_at(vector(nb, 7_000, &[(nc, 1)]), start, 7_000),
            "the vector of nb is taken in"
        );

        let before_remove = store.generation();
        assert!(store.remove(na), "the vector of na was held");
        let after_remove = store.generation();
        assert!(!store.remove(na), "nothing left to remove");
        let after_second_remove = store.generation();
        assert_eq!(
            store.expire_older_than(start + secs(46), 53_000),
            1,
            "the vector of nb expires"
        );
        let after_expiry = store.generation();

        assert!(after_remove > before_remove, "a removal");
        assert_eq!(
            after_second_remove, after_remove,
            "a removal of nothing changes nothing"
        );
        assert!(after_expiry > after_second_remove, "an expiry");
    }

    #[test]
    fn a_vector_that_claims_another_origin_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        // Mallory broadcasts a vector as the victim and points the victim's
        // underlay at her own address: every route through the victim would
        // then go to her.
        let (victim, mallory, other) = (eid(1), eid(9), eid(2));
        let mut store = Topology::default();
        let mut forged = vector(mallory, 1, &[(other, 1)]);
        forged.origin = victim;
        forged.underlay = EndpointAddr::new(mallory.get());
        assert!(
            !ingest(&mut store, forged),
            "a vector the origin did not sign is refused"
        );
        assert!(
            store.view(other).edges.is_empty(),
            "a vector that claims another origin leaves the view empty"
        );
    }

    #[test]
    fn a_vector_changed_after_signing_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc) = (eid(1), eid(2), eid(3));
        let mut store = Topology::default();
        let mut tampered = vector(na, 1, &[(nb, 10)]);
        tampered.links.push((nc, link_metric::LinkMetric::new(1)));
        assert!(
            !ingest(&mut store, tampered),
            "a tampered vector is refused"
        );
        let mut moved = vector(na, 1, &[(nb, 10)]);
        moved.underlay = EndpointAddr::new(nc.get());
        assert!(
            !ingest(&mut store, moved),
            "the underlay address is signed too"
        );
        assert!(
            ingest(&mut store, vector(na, 1, &[(nb, 10)])),
            "the untampered vector is accepted"
        );
    }

    /// A refusal is reported again when a whole max age has passed since the last report, not a nanosecond before.
    #[test]
    fn a_refusal_is_reported_again_exactly_at_the_max_age() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut store = Topology::default();
        let max_age = store.max_age;
        let start = Instant::now();
        assert!(store.should_report_skew(start), "the first is reported");

        assert!(
            !store.should_report_skew(start + max_age - Duration::from_nanos(1)),
            "a nanosecond before the max age is silent"
        );
        assert!(
            store.should_report_skew(start + max_age),
            "the max age itself is reported"
        );
    }

    #[test]
    fn a_vector_refused_for_its_age_is_reported_once_per_max_age() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut store = Topology::default();
        let start = Instant::now();
        assert!(store.should_report_skew(start), "the first is reported");
        assert!(
            !store.should_report_skew(start + secs(15)),
            "the same peer every 15 s is one line"
        );
        assert!(
            store.should_report_skew(start + secs(46)),
            "reported again after the max age"
        );
        // The refusal itself does not depend on the report.
        let (na, nb) = (eid(1), eid(2));
        assert!(
            !store.ingest_at(vector(na, 1_000, &[(nb, 1)]), start, 1_000 + 46_000),
            "a vector 46 s behind our clock is refused"
        );
    }

    #[test]
    fn a_stale_vector_ages_out() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let start = Instant::now();
        let mut store = Topology::default();
        assert!(
            store.ingest_at(vector(na, 1_000, &[(nb, 1)]), start, 1_000),
            "a stale vector is accepted at its time"
        );
        assert!(
            store.ingest_at(vector(nb, 1_000, &[(na, 1)]), start, 1_000),
            "the second stale vector is accepted at its time"
        );
        // `na` speaks again, `nb` has crashed and says nothing.
        let later = start + secs(46);
        assert!(
            store.ingest_at(vector(na, 41_000, &[(nb, 1)]), start + secs(40), 41_000),
            "a newer vector is accepted after the stale ones"
        );
        assert_eq!(
            store.expire_older_than(later, 47_000),
            1,
            "one old vector expires"
        );
        assert!(
            store
                .view(na)
                .edges
                .iter()
                .all(|edge| edge.from == na.to_string()),
            "no edge of the crashed peer is left"
        );
        assert_eq!(
            store.next_hop(na, nb, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Unreachable,
            "its underlay is gone too, so it is no next hop"
        );
    }

    #[test]
    fn a_copy_of_an_old_vector_does_not_keep_a_gone_peer_alive() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let start = Instant::now();
        let mut store = Topology::default();
        assert!(
            store.ingest_at(vector(na, 7_000, &[(nb, 1)]), start, 7_000),
            "a copy of an old vector is accepted"
        );
        assert!(
            !store.ingest_at(vector(na, 7_000, &[(nb, 1)]), start + secs(46), 7_000),
            "same seq is not fresh"
        );
        assert_eq!(
            store.expire_older_than(start + secs(46), 53_000),
            1,
            "a copy of an old vector expires nothing new"
        );
    }

    #[test]
    fn a_vector_that_was_expired_does_not_come_back() {
        let _guard = ::habilis_network_test_tracing::init();
        // The peer's last vector arrives again after the age-out, through
        // a replay of an old frame: it must not read as new.
        let (na, nb) = (eid(1), eid(2));
        let start = Instant::now();
        let mut store = Topology::default();
        assert!(
            store.ingest_at(vector(nb, 7_000, &[(na, 1)]), start, 7_000),
            "an expired vector is accepted again when it returns"
        );
        assert_eq!(
            store.expire_older_than(start + secs(46), 53_000),
            1,
            "the returned vector expires nothing at the first window"
        );
        assert!(
            !store.ingest_at(vector(nb, 7_000, &[(na, 1)]), start + secs(46), 30_000),
            "the same vector again is refused"
        );
        // Tombstones are kept for one max age, then forgotten.
        assert_eq!(
            store.expire_older_than(start + secs(92), 99_000),
            0,
            "the returned vector expires at the second window"
        );
    }

    #[test]
    fn a_vector_more_than_the_clock_ahead_bound_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network_iroh_multihop_transport::topology",
            "ahead of ours by more than the clock-ahead bound",
        );
        let (na, nb) = (eid(1), eid(2));
        let mut store = Topology::default();
        let wall = 1_000_000;
        assert!(
            store.ingest_at(vector(na, wall + 600_000, &[(nb, 1)]), Instant::now(), wall),
            "a vector exactly the bound ahead is inside it"
        );
        assert!(
            !store.ingest_at(vector(nb, wall + 660_000, &[(na, 1)]), Instant::now(), wall),
            "a vector 11 min ahead of our clock is refused"
        );
    }

    #[test]
    fn a_peer_five_minutes_fast_keeps_routing() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let start = Instant::now();
        let mut store = Topology::default();
        let wall = 1_000_000;
        let fast = |offset: u64| vector(nb, wall + 300_000 + offset, &[(na, 1)]);
        assert!(
            store.ingest_at(fast(0), start, wall),
            "a vector from a clock 5 min fast is taken"
        );
        assert!(
            store.ingest_at(fast(15_000), start + secs(15), wall + 15_000),
            "its next vector is taken too"
        );
        assert_eq!(
            store.expire_older_than(start + secs(30), wall + 30_000),
            0,
            "a peer that keeps sending is not expired"
        );
        assert_eq!(store.view(na).edges.len(), 1, "its link is routed");
    }

    /// A member that lists a link to a peer that does not list it back draws that peer's cells (its claim is the
    /// only word for the link) and drops them until its vector expires: the link is taken when both ends name it.
    #[test]
    fn a_link_that_only_one_end_names_is_no_edge() {
        let _guard = ::habilis_network_test_tracing::init();
        let (us, liar, honest, dst) = (eid(1), eid(2), eid(3), eid(4));
        let mut store = Topology::default();
        let wall = 1_000_000;
        // We reach both. The liar says it reaches `dst` at cost 1, and `dst` does not list it. The honest hop
        // and `dst` list each other, at a dearer cost.
        for origin in [
            vector(us, wall, &[(liar, 1), (honest, 1)]),
            vector(liar, wall, &[(us, 1), (dst, 1)]),
            vector(honest, wall, &[(us, 1), (dst, 5)]),
            vector(dst, wall, &[(honest, 5)]),
        ] {
            assert!(
                store.ingest_at(origin, Instant::now(), wall),
                "a vector is taken"
            );
        }

        let hop = store.next_hop(us, dst, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN);

        assert_eq!(
            hop,
            NextHop::Forward(honest),
            "the link of the liar to a peer that does not name it back is no edge"
        );
    }

    /// The clock of a peer that runs ahead of ours stamps its last vector with a `seq` that the wall clock has not
    /// reached. The memory of its removal must last until the wall clock passes that `seq` by the max age, or any
    /// holder of the vector can replay it, and the peer that left is back in the graph.
    #[test]
    fn a_vector_of_a_peer_with_a_fast_clock_does_not_come_back_after_it_left() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let start = Instant::now();
        let mut store = Topology::default();
        let wall_at_start = 100_000;
        let ahead = vector(nb, wall_at_start + 40_000, &[(na, 1)]);
        assert!(
            store.ingest_at(ahead.clone(), start, wall_at_start),
            "a vector 40 s ahead of our clock is inside the max age"
        );
        assert!(store.remove_at(nb, start + secs(1)), "the peer leaves");
        assert_eq!(
            store.expire_older_than(start + secs(47), 147_000),
            0,
            "the memory of the removal is forgotten one max age after it"
        );

        assert!(
            !store.ingest_at(ahead, start + secs(47), wall_at_start + 47_000),
            "the last vector of the peer that left came back, 7 s after the wall clock reached its seq"
        );
    }

    /// Our wall clock steps forward by an hour and back: the step must not make the removal forgotten at once. The memory
    /// of a removal is kept until one max age has also passed on the monotonic clock, so the last vector of the peer
    /// that left, replayed once the clock is back, is still refused.
    #[test]
    fn a_step_of_our_wall_clock_does_not_forget_a_removal_early() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let start = Instant::now();
        let mut store = Topology::default();
        let wall = 100_000;
        let last = vector(nb, wall, &[(na, 1)]);
        assert!(
            store.ingest_at(last.clone(), start, wall),
            "the vector is taken"
        );
        assert!(store.remove_at(nb, start), "the peer leaves");

        assert_eq!(
            store.expire_older_than(start + secs(1), wall + 3_600_000),
            0,
            "an hour on the wall clock and a second on the monotonic one forget nothing"
        );

        assert!(
            !store.ingest_at(last, start + secs(2), wall + 2_000),
            "the replay is refused once the wall clock is back"
        );
    }

    #[test]
    fn a_vector_of_a_peer_that_left_does_not_come_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let mut store = Topology::default();
        assert!(
            ingest(&mut store, vector(nb, 7_000, &[(na, 1)])),
            "a vector of a peer that left is accepted again"
        );
        assert!(store.remove(nb), "Left removes the vector");
        assert!(
            !ingest(&mut store, vector(nb, 7_000, &[(na, 1)])),
            "refused after Left"
        );
        assert!(
            ingest(&mut store, vector(nb, 8_000, &[(na, 1)])),
            "a newer vector from the same peer is accepted"
        );
    }

    #[test]
    fn a_node_whose_vector_expired_returns_with_its_next_one() {
        let _guard = ::habilis_network_test_tracing::init();
        // A node that missed ticks under load is expired by every peer. Its
        // next vector must bring it back, not be held off by the tombstone.
        let (na, nb) = (eid(1), eid(2));
        let start = Instant::now();
        let mut store = Topology::default();
        assert!(
            store.ingest_at(vector(nb, 1_000, &[(na, 1)]), start, 1_000),
            "a node whose vector expired is accepted with its next vector"
        );
        assert_eq!(
            store.expire_older_than(start + secs(46), 47_000),
            1,
            "the expired vector is counted once"
        );
        assert!(
            store.ingest_at(vector(nb, 47_000, &[(na, 1)]), start + secs(47), 47_000),
            "the next vector from the node is accepted"
        );
        assert_eq!(
            store.view(na).edges.len(),
            1,
            "the node has one edge after its next vector"
        );
    }

    #[test]
    fn a_vector_older_than_the_max_age_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network_iroh_multihop_transport::topology",
            "link-state refused: the sender's clock is behind ours",
        );
        // The replay a member with old vectors can try after a restart, or
        // against a late joiner.
        let (na, nb) = (eid(1), eid(2));
        let mut store = Topology::default();
        assert!(
            !store.ingest_at(
                vector(nb, 1_000, &[(na, 1)]),
                Instant::now(),
                1_000 + 45_001
            ),
            "a vector older than the max age is refused"
        );
        assert!(
            store.ingest_at(
                vector(nb, 1_000, &[(na, 1)]),
                Instant::now(),
                1_000 + 45_000
            ),
            "a vector older than the max age is refused at its time"
        );
    }

    #[test]
    fn after_a_restart_the_first_new_vector_wins() {
        let _guard = ::habilis_network_test_tracing::init();
        // seq is wall-clock milliseconds, so a node that restarts with the same
        // key does not start again at 1 and lose to what it sent before.
        let (na, nb) = (eid(1), eid(2));
        let mut store = Topology::default();
        assert!(
            ingest(&mut store, vector(nb, 100_000, &[(na, 1)])),
            "after a restart the first new vector wins"
        );
        assert!(
            ingest(&mut store, vector(nb, 100_050, &[(na, 5)])),
            "the first vector after the restart is above the last one before it"
        );
        assert_eq!(
            store.view(na).edges[0].metric,
            5,
            "after a restart the edge keeps the new metric"
        );
    }

    #[test]
    fn newer_vector_supersedes_older() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let mut store = Topology::default();
        assert!(
            ingest(&mut store, vector(na, 2_000, &[(nb, 10)])),
            "a newer vector supersedes the older one"
        );
        assert!(
            !ingest(&mut store, vector(na, 1_000, &[(nb, 1)])),
            "an older vector is refused once a newer one is held"
        );
        assert!(
            ingest(&mut store, vector(na, 3_000, &[(nb, 1)])),
            "a newer-still vector supersedes the held one"
        );
    }

    /// Each node of a chain picks the next node of the chain as its next hop, from its own table.
    #[test]
    fn each_node_of_a_chain_picks_the_next_node_as_its_next_hop() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc, nd) = (eid(1), eid(2), eid(3), eid(4));
        let mut store = Topology::default();
        ingest_symmetric(
            &mut store,
            vec![
                (na, vec![(nb, 1)]),
                (nb, vec![(nc, 1)]),
                (nc, vec![(nd, 1)]),
                (nd, vec![]),
            ],
        );
        let none = HashSet::new();
        assert_eq!(
            store.next_hop(na, nd, &none, &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Forward(nb),
            "na reaches nd through nb"
        );
        assert_eq!(
            store.next_hop(nb, nd, &none, &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Forward(nc),
            "nb reaches nd through nc"
        );
        assert_eq!(
            store.next_hop(nc, nd, &none, &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Forward(nd),
            "nc is next to nd"
        );
    }

    #[test]
    fn a_known_underlay_maps_to_its_app_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let (alice, bob) = (eid(1), eid(2));
        let (alice_underlay, bob_underlay) = (eid(101), eid(102));
        let mut store = Topology::default();
        for (origin, underlay) in [(alice, alice_underlay), (bob, bob_underlay)] {
            let signed = LinkVector::signed(
                &secret_of(origin),
                JsUint::from(1),
                EndpointAddr::new(underlay.get()),
                Vec::new(),
            );
            ingest(&mut store, signed);
        }
        let underlay = |id: AppId| UnderlayId::new(id.get());
        assert_eq!(
            store.app_id_of(underlay(bob_underlay)),
            Some(bob),
            "a known underlay maps to bob's app id"
        );
        assert_eq!(
            store.app_id_of(underlay(alice_underlay)),
            Some(alice),
            "a known underlay maps to alice's app id"
        );
        assert_eq!(
            store.app_id_of(underlay(eid(103))),
            None,
            "an unknown underlay"
        );
        assert_eq!(
            store.app_id_of(underlay(bob)),
            None,
            "the key of an app endpoint is not an underlay id"
        );
    }

    /// A link is an edge only when both ends name it, so the destination has a vector of its own (it names the link
    /// back), and a neighbor that has no vector cannot be dialed and is no next hop.
    #[test]
    fn a_member_with_no_vector_is_no_destination_and_no_next_hop() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc) = (eid(1), eid(2), eid(3));
        let mut store = Topology::default();
        ingest_symmetric(&mut store, vec![(na, vec![(nb, 1)]), (nb, vec![(nc, 1)])]);
        assert_eq!(
            store.next_hop(na, nc, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Forward(nb),
            "a destination that names its link back is reached through nb"
        );
        let mut alone = Topology::default();
        ingest(&mut alone, vector(na, 1, &[(nb, 1)]));
        ingest(&mut alone, vector(nb, 1, &[(nc, 1)]));
        assert_eq!(
            alone.next_hop(na, nc, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Unreachable,
            "a destination that has no vector names nothing back: its link is no edge"
        );
        let mut neighbor = Topology::default();
        ingest(&mut neighbor, vector(na, 1, &[(nb, 1)]));
        assert_eq!(
            neighbor.next_hop(na, nb, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Unreachable,
            "a neighbor with no vector cannot be dialed, so it is no next hop"
        );
    }

    #[test]
    fn prefers_the_cheaper_direct_over_the_chain() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc, nd) = (eid(1), eid(2), eid(3), eid(4));
        let mut store = Topology::default();
        ingest_symmetric(
            &mut store,
            vec![
                (na, vec![(nb, 1), (nd, 1)]),
                (nb, vec![(nc, 1)]),
                (nc, vec![(nd, 1)]),
                (nd, vec![]),
            ],
        );
        assert_eq!(
            store.next_hop(na, nd, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Forward(nd),
            "the cheaper direct hop wins over the chain"
        );
    }

    /// The refused set removes only the neighbors of this node from the choice. A neighbor that this node refuses
    /// still counts as a node on the way of another neighbor: A refuses X, and A > H > X > D is still a way.
    #[test]
    fn a_refused_neighbor_is_still_a_node_on_the_way_of_another_neighbor() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nx, nh, nd) = (eid(1), eid(2), eid(3), eid(4));
        let mut store = Topology::default();
        ingest_symmetric(
            &mut store,
            vec![
                (na, vec![(nx, 1), (nh, 1)]),
                (nh, vec![(nx, 1)]),
                (nx, vec![(nd, 1)]),
                (nd, vec![]),
            ],
        );

        assert_eq!(
            store.next_hop(na, nd, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN),
            NextHop::Forward(nx),
            "control: with nothing refused the direct neighbor is the best"
        );
        assert_eq!(
            store.next_hop(
                na,
                nd,
                &HashSet::from([nx]),
                &HashSet::new(),
                HopBudget::ORIGIN
            ),
            NextHop::Forward(nh),
            "a refused x is no next hop of a, and it is still on the way of h"
        );
        let distances = store
            .graph()
            .distances_within(nd, HopBudget::ORIGIN.links());
        assert_eq!(
            distances.get(&nh).map(|cost| cost.get()),
            Some(2),
            "the distance of h reads the table, which the refused set does not change"
        );
    }

    /// A refused neighbor is removed before the choice: the other arm of a diamond takes over at once.
    #[test]
    fn a_refused_arm_of_a_diamond_gives_way_to_the_other() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc, nd) = (eid(1), eid(2), eid(3), eid(4));
        let mut store = Topology::default();
        ingest_symmetric(
            &mut store,
            vec![
                (na, vec![(nb, 1), (nc, 1)]),
                (nb, vec![(nd, 1)]),
                (nc, vec![(nd, 1)]),
                (nd, vec![]),
            ],
        );
        let first = store.next_hop(na, nd, &HashSet::new(), &HashSet::new(), HopBudget::ORIGIN);
        let NextHop::Forward(arm) = first else {
            panic!("a way exists: {first:?}");
        };
        let other = if arm == nb { nc } else { nb };
        assert_eq!(
            store.next_hop(
                na,
                nd,
                &HashSet::from([arm]),
                &HashSet::new(),
                HopBudget::ORIGIN
            ),
            NextHop::Forward(other),
            "the other arm of the diamond takes over"
        );
    }

    /// What a link costs to a native node, and what a browser advertises for its own links
    /// (decision D5: a route avoids a browser as a hop). They are the values of
    /// `HandleConfig::default()` and `HandleConfig::for_browser()`, and the guard in `lib.rs`
    /// pins the relation between them. The cost is data in the signed vector: nothing in the
    /// route search knows what a browser is.
    const NATIVE_COST: u32 = crate::NATIVE_LINK_FLOOR;
    const BROWSER_COST: u32 = crate::BROWSER_LINK_FLOOR + crate::NATIVE_LINK_FLOOR;

    /// The neighbor that `src` picks as the next hop of a cell for `dst`, with no neighbor refused.
    fn first_hop(store: &Topology, src: AppId, dst: AppId) -> Option<AppId> {
        match store.next_hop(
            src,
            dst,
            &HashSet::new(),
            &HashSet::new(),
            HopBudget::ORIGIN,
        ) {
            NextHop::Forward(neighbor) => Some(neighbor),
            NextHop::TurnedBack | NextHop::Unreachable => None,
        }
    }

    /// The cost of the cheapest path from `src` to `dst`.
    fn best_cost(store: &Topology, src: AppId, dst: AppId) -> Option<u32> {
        let distances = store
            .graph()
            .distances_within(dst, HopBudget::ORIGIN.links());
        distances.get(&src).map(|cost| cost.get())
    }

    /// `src` reaches `dst` by three native hops (`n1`, `n2`, `dst`), or by one browser hop (`tab`)
    /// whose own links cost `tab_cost`.
    fn native_and_browser_routes(tab_cost: u32) -> (Topology, [AppId; 5]) {
        let [src, n1, n2, dst, tab] = [1, 2, 3, 4, 5].map(eid);
        let mut store = Topology::default();
        for (origin, links) in symmetric(vec![
            (src, vec![(n1, NATIVE_COST), (tab, NATIVE_COST)]),
            (n1, vec![(n2, NATIVE_COST)]),
            (n2, vec![(dst, NATIVE_COST)]),
            (tab, vec![(dst, tab_cost)]),
            (dst, vec![]),
        ]) {
            assert!(
                ingest(&mut store, vector(origin, 1, &links)),
                "a native and a browser vector are accepted together"
            );
        }
        (store, [src, n1, n2, dst, tab])
    }

    #[test]
    fn a_three_hop_native_path_beats_a_one_hop_browser_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let (store, [src, n1, n2, dst, tab]) = native_and_browser_routes(BROWSER_COST);
        assert_eq!(
            first_hop(&store, src, dst),
            Some(n1),
            "a three-hop native path beats a one-hop browser path"
        );
        assert_eq!(
            best_cost(&store, src, dst),
            Some(3 * NATIVE_COST),
            "the best cost is the native path's cost"
        );
        assert_eq!(
            store.next_hop(
                src,
                dst,
                &HashSet::from([n1]),
                &HashSet::new(),
                HopBudget::ORIGIN
            ),
            NextHop::Forward(tab),
            "the browser way is still a way: it takes over when the native neighbor is refused"
        );
        let _ = n2;

        // The cost is what decides: a tab that advertises the native cost wins by its length.
        let (cheap_tab, [from, _, _, to, cheap]) = native_and_browser_routes(NATIVE_COST);
        assert_eq!(
            first_hop(&cheap_tab, from, to),
            Some(cheap),
            "the cheap tab is the best next hop"
        );
    }

    #[test]
    fn without_the_native_route_the_route_goes_through_the_browser() {
        let _guard = ::habilis_network_test_tracing::init();
        let [alice, bob, carol, tab] = [1, 2, 3, 4].map(eid);
        let mut store = Topology::default();
        for (origin, links) in symmetric(vec![
            (alice, vec![(carol, NATIVE_COST), (tab, NATIVE_COST)]),
            (carol, vec![(bob, NATIVE_COST)]),
            (tab, vec![(bob, BROWSER_COST)]),
            (bob, vec![]),
        ]) {
            assert!(
                ingest(&mut store, vector(origin, 1, &links)),
                "without the native route the route goes through the browser"
            );
        }
        assert_eq!(
            first_hop(&store, alice, bob),
            Some(carol),
            "the way from alice to the browser is found"
        );

        assert!(store.remove(carol), "carol leaves: her vector is gone");
        assert_eq!(
            first_hop(&store, alice, bob),
            Some(tab),
            "the way through the browser has the browser's hop"
        );
        assert_eq!(
            best_cost(&store, alice, bob),
            Some(NATIVE_COST + BROWSER_COST),
            "the browser hop costs its in-edge and its out-edge"
        );
    }

    #[test]
    fn a_browser_pays_nothing_as_a_destination() {
        let _guard = ::habilis_network_test_tracing::init();
        let [src, dst] = [1, 2].map(eid);
        // The last edge into it is advertised by its predecessor.
        for (name, last_cost) in [("native", NATIVE_COST), ("browser", BROWSER_COST)] {
            let mut store = Topology::default();
            for (origin, links) in [
                (src, vec![(dst, NATIVE_COST)]),
                (dst, vec![(src, last_cost)]),
            ] {
                assert!(
                    ingest(&mut store, vector(origin, 1, &links)),
                    "a browser pays nothing as a destination"
                );
            }
            assert_eq!(
                best_cost(&store, src, dst),
                Some(NATIVE_COST),
                "{name} destination"
            );
        }
    }

    #[test]
    fn the_cost_of_a_source_changes_no_choice() {
        let _guard = ::habilis_network_test_tracing::init();
        let [src, hop, dst, other] = [1, 2, 3, 4].map(eid);
        // Every route starts with one of the edges of the source, so the choice is the same
        // whatever those edges cost.
        for (name, cost) in [("native", NATIVE_COST), ("browser", BROWSER_COST)] {
            let mut store = Topology::default();
            for (origin, links) in symmetric(vec![
                (src, vec![(hop, cost), (other, cost)]),
                (hop, vec![(dst, NATIVE_COST)]),
                (other, vec![(hop, NATIVE_COST), (dst, 3 * NATIVE_COST)]),
                (dst, vec![]),
            ]) {
                assert!(
                    ingest(&mut store, vector(origin, 1, &links)),
                    "the cost of a source changes no choice"
                );
            }
            assert_eq!(first_hop(&store, src, dst), Some(hop), "{name} source");
        }
    }

    /// The cost of a browser's links is inside its signature: another node cannot make a browser
    /// look native, nor a native look like a browser.
    #[test]
    fn a_changed_cost_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let [tab, dst] = [1, 2].map(eid);
        let mut store = Topology::default();
        let mut cheaper = vector(tab, 1, &[(dst, BROWSER_COST)]);
        cheaper.links[0].1 = link_metric::LinkMetric::new(NATIVE_COST);
        assert!(!ingest(&mut store, cheaper), "a lowered cost");
        let mut dearer = vector(tab, 1, &[(dst, NATIVE_COST)]);
        dearer.links[0].1 = link_metric::LinkMetric::new(BROWSER_COST);
        assert!(!ingest(&mut store, dearer), "a raised cost");
        assert!(
            ingest(&mut store, vector(tab, 1, &[(dst, BROWSER_COST)])),
            "a changed browser cost is refused"
        );
    }

    /// Where a cell ends when every node on its way picks the next hop from the same table: `search` is the
    /// budget each node searches with, given the forwards that the cell has left.
    #[derive(Debug, PartialEq, Eq)]
    enum Walk {
        /// Delivered after this many links.
        Delivered(u8),
        /// Dropped with no forward left, after this many links.
        OutOfForwards(u8),
        /// Dropped by a node that found no next hop, after this many links.
        NoNextHop(u8),
        /// Dropped because the best next hop was the hop the cell came from, after this many links.
        TurnedBack(u8),
    }

    /// The way of one cell, by the rules of the forwarder: the origin sends it with `MAX_CELL_HOPS` forwards
    /// left, a relay that holds it with `hops_left` forwards searches within that many links and sends it on with
    /// one fewer, and a relay that holds it with none drops it.
    fn walk(store: &Topology, src: AppId, dst: AppId, search: impl Fn(u8) -> HopBudget) -> Walk {
        let none = HashSet::new();
        let (mut at, mut budget, mut links) = (src, HopBudget::ORIGIN, 0_u8);
        let mut came_from: Option<AppId> = None;
        // The forwards that the cell carries when it leaves `at`.
        let mut hops_left = MAX_CELL_HOPS;
        loop {
            let picked = store.next_hop(at, dst, &none, &none, search(budget.links()));
            let next = match picked.unless_from(came_from) {
                NextHop::Forward(next) => next,
                NextHop::TurnedBack => return Walk::TurnedBack(links),
                NextHop::Unreachable => return Walk::NoNextHop(links),
            };
            links += 1;
            if next == dst {
                return Walk::Delivered(links);
            }
            if hops_left == 0 {
                return Walk::OutOfForwards(links);
            }
            (came_from, at, budget) = (Some(at), next, HopBudget::relayed(hops_left));
            hops_left -= 1;
        }
    }

    /// The route search keeps to the forwards a cell has: a cheap way of ten links and a dear way of two links lead
    /// to the destination. A search with no bound takes the cheap way, and the cell runs out of forwards on it; the
    /// bounded search takes the way that the cell can finish.
    #[test]
    fn a_cell_takes_the_cheapest_way_that_its_forwards_can_finish() {
        let _guard = ::habilis_network_test_tracing::init();
        let src = eid(1);
        let dst = eid(2);
        let dear = eid(3);
        let chain: Vec<AppId> = (10..19).map(eid).collect();
        let mut store = Topology::default();
        let mut way = vec![src];
        way.extend(chain.iter().copied());
        way.push(dst);
        let mut links: HashMap<AppId, Vec<(AppId, u32)>> = HashMap::new();
        for pair in way.windows(2) {
            links.entry(pair[0]).or_default().push((pair[1], 5));
        }
        links.entry(src).or_default().push((dear, 500));
        links.entry(dear).or_default().push((dst, 500));
        links.entry(dst).or_default();
        let mesh = symmetric(links.into_iter().collect());
        for (origin, out) in mesh {
            assert!(
                ingest(&mut store, vector(origin, 1, &out)),
                "every vector of the mesh is accepted"
            );
        }
        let unbounded = walk(&store, src, dst, |_| HopBudget::relayed(u8::MAX));
        let bounded = walk(&store, src, dst, HopBudget::relayed);
        eprintln!(
            "MEASURE cheap_way_links=10 dear_way_links=2 unbounded={unbounded:?} bounded={bounded:?}"
        );
        assert_eq!(
            unbounded,
            Walk::OutOfForwards(MAX_CELL_HOPS + 1),
            "with no bound the cell takes the ten links and runs out of forwards"
        );
        assert_eq!(
            bounded,
            Walk::Delivered(2),
            "within the bound the cell takes the dear way and arrives"
        );
    }

    /// A vector that only renews the one held (a newer seq, the same links) changes no route: the generation
    /// stays, so the next hops cached for it stay. A vector with other links raises it.
    #[test]
    fn a_renewal_with_the_same_links_keeps_the_generation() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let mut store = Topology::default();
        assert!(
            ingest(&mut store, vector(na, 1, &[(nb, 10)])),
            "the first vector"
        );
        let first = store.generation();
        assert!(
            ingest(&mut store, vector(na, 2, &[(nb, 10)])),
            "a renewal is taken in"
        );
        assert_eq!(store.generation(), first, "a renewal keeps the generation");
        assert!(
            ingest(&mut store, vector(na, 3, &[(nb, 20)])),
            "a vector with another cost"
        );
        assert!(
            store.generation() > first,
            "another cost raises the generation"
        );
    }
}
