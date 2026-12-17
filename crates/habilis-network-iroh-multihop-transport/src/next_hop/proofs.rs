//! Kani proofs of the choice of the next hop, on `u8` nodes and arrays.

use crate::graph::DistanceMap;
use crate::link_metric::LinkMetric;
use crate::next_hop::{self, NextHop};

/// Nodes are `0..NODES`.
const NODES: usize = 3;
/// The most links of this node.
const LINKS: usize = 3;

/// The distances to the destination by node.
struct DistanceArray([Option<LinkMetric>; NODES]);

impl DistanceMap<u8> for DistanceArray {
    fn get(&self, node: &u8) -> Option<LinkMetric> {
        self.0[usize::from(*node)]
    }

    fn insert(&mut self, node: u8, distance: LinkMetric) {
        self.0[usize::from(node)] = Some(distance);
    }
}

/// What a node knows when it chooses: its links, the distances of the nodes, and its gate.
struct Table {
    neighbors: [(u8, LinkMetric); LINKS],
    count: usize,
    distances: DistanceArray,
    waiting: [bool; NODES],
    stuck: [bool; NODES],
}

/// A symbolic table: up to `LINKS` usable links to nodes `0..NODES`, a distance for each node that is
/// none or usable, and a symbolic gate.
fn any_table() -> Table {
    let count: usize = kani::any();
    kani::assume(count <= LINKS);
    let mut neighbors = [(0_u8, LinkMetric::ZERO); LINKS];
    for neighbor in &mut neighbors[..count] {
        let node: u8 = kani::any();
        let link = LinkMetric::new(kani::any());
        kani::assume(usize::from(node) < NODES && link.is_usable());
        *neighbor = (node, link);
    }
    let mut distances = DistanceArray([None; NODES]);
    for slot in &mut distances.0 {
        let present: bool = kani::any();
        let distance = LinkMetric::new(kani::any());
        kani::assume(distance.is_usable());
        *slot = present.then_some(distance);
    }
    Table {
        neighbors,
        count,
        distances,
        waiting: [kani::any(), kani::any(), kani::any()],
        stuck: [kani::any(), kani::any(), kani::any()],
    }
}

impl Table {
    /// The links of this node.
    fn links(&self) -> &[(u8, LinkMetric)] {
        &self.neighbors[..self.count]
    }

    /// The choice of the rule for a cell that came from `from`.
    fn choose(&self, from: Option<u8>) -> NextHop<u8> {
        next_hop::choose_hop(
            self.links(),
            &self.distances,
            |node| self.waiting[usize::from(*node)],
            |node| self.stuck[usize::from(*node)],
            from,
        )
    }

    /// The cost of the link at `index`, when it is a candidate: not stuck, with a path to the destination,
    /// and a cost that stays usable. A cost that saturates is no path, so it makes no candidate.
    fn candidate_cost(&self, index: usize) -> Option<LinkMetric> {
        let (neighbor, link) = self.neighbors[index];
        if self.stuck[usize::from(neighbor)] {
            return None;
        }
        let cost = link.add(self.distances.get(&neighbor)?);
        cost.is_usable().then_some(cost)
    }

    /// Whether `node` is a candidate through some link, and no link of a candidate goes before it: a
    /// candidate in wait never goes before one that admits, and inside a tier the lower cost goes first,
    /// and for an equal cost the lower node.
    fn is_first_candidate(&self, node: u8) -> bool {
        for chosen in 0..self.count {
            let Some(chosen_cost) = self.candidate_cost(chosen) else {
                continue;
            };
            if self.neighbors[chosen].0 != node {
                continue;
            }
            let mut first = true;
            for other in 0..self.count {
                let Some(other_cost) = self.candidate_cost(other) else {
                    continue;
                };
                let other_node = self.neighbors[other].0;
                let node_waits = self.waiting[usize::from(node)];
                let other_waits = self.waiting[usize::from(other_node)];
                let in_the_same_tier = node_waits == other_waits;
                let after_the_tier = node_waits && !other_waits;
                let cost_goes_first =
                    chosen_cost < other_cost || (chosen_cost == other_cost && node <= other_node);
                if after_the_tier || (in_the_same_tier && !cost_goes_first) {
                    first = false;
                }
            }
            if first {
                return true;
            }
        }
        false
    }

    /// How many candidate links lead to a node other than `node`.
    fn candidates_besides(&self, node: u8) -> usize {
        let mut found = 0;
        for index in 0..self.count {
            if self.candidate_cost(index).is_some() && self.neighbors[index].0 != node {
                found += 1;
            }
        }
        found
    }

    /// Some link has a distance whose sum with the link reaches the unusable cost.
    fn has_saturating_link(&self) -> bool {
        for (neighbor, link) in self.links() {
            let Some(distance) = self.distances.get(neighbor) else {
                continue;
            };
            if !self.stuck[usize::from(*neighbor)] && !link.add(distance).is_usable() {
                return true;
            }
        }
        false
    }
}

/// There is no choice exactly when no unstuck neighbor has a usable cost. A neighbor that is chosen is
/// such a candidate, and no candidate goes before it.
#[kani::proof]
#[kani::unwind(4)]
fn the_choice_is_the_first_candidate_of_the_rule() {
    let table = any_table();

    let chosen = next_hop::best_neighbor(
        table.links(),
        &table.distances,
        |node| table.waiting[usize::from(*node)],
        |node| table.stuck[usize::from(*node)],
    );

    let mut some_candidate = false;
    for index in 0..table.count {
        some_candidate |= table.candidate_cost(index).is_some();
    }
    assert_eq!(
        chosen.is_some(),
        some_candidate,
        "a neighbor is chosen exactly when an unstuck neighbor has a usable cost"
    );
    if let Some(node) = chosen {
        assert!(
            table.is_first_candidate(node),
            "the chosen neighbor is a candidate that no other candidate goes before"
        );
    }
    kani::cover!(
        table.has_saturating_link(),
        "a neighbor whose link and distance reach the unusable cost"
    );
    kani::cover!(
        chosen.is_some_and(|node| table.waiting[usize::from(node)]),
        "a neighbor in wait is chosen when none admits"
    );
    kani::cover!(
        chosen.is_some_and(|node| !table.waiting[usize::from(node)])
            && table.count == 2
            && table.waiting[usize::from(table.neighbors[0].0)]
            && table.candidate_cost(0).is_some(),
        "a neighbor that admits is chosen over a candidate in wait"
    );
}

/// A cell that came from `from` is never sent back to it, a stuck neighbor is never chosen, and the
/// choice with `from` is the choice without `from`, turned back when it is `from`: so a cache that keys
/// the choice without `from` is exact.
#[kani::proof]
#[kani::unwind(4)]
fn the_choice_with_from_is_the_choice_without_from_turned_back() {
    let table = any_table();
    let has_origin: bool = kani::any();
    let origin: u8 = kani::any();
    kani::assume(usize::from(origin) < NODES);
    let from = has_origin.then_some(origin);

    let with_from = table.choose(from);
    let without_from = table.choose(None);

    assert_eq!(
        with_from,
        without_from.unless_from(from),
        "the choice with the origin is the choice without it, turned back when it is the origin"
    );
    if let NextHop::Forward(node) = with_from {
        assert!(
            Some(node) != from,
            "a cell never goes back to the hop that it came from"
        );
        assert!(
            !table.stuck[usize::from(node)],
            "a stuck neighbor is never chosen"
        );
    }
    kani::cover!(
        with_from == NextHop::TurnedBack && table.candidates_besides(origin) >= 1,
        "the best neighbor is the origin of the cell although another candidate exists, and it is not taken"
    );
    kani::cover!(
        matches!(with_from, NextHop::Forward(_)),
        "a neighbor is chosen"
    );
}
