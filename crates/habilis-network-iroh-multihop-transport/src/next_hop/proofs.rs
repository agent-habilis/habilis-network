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

/// The key of a neighbor in the rule: in wait or not, the cost, the node. `None` when the neighbor is no
/// candidate: stuck, no path to the destination, or a path whose cost saturates, which is no path.
fn candidate_key(
    entry: (u8, LinkMetric),
    distances: &DistanceArray,
    waiting: &[bool; NODES],
    stuck: &[bool; NODES],
) -> Option<(u8, LinkMetric, u8)> {
    let (neighbor, link) = entry;
    let distance = distances.get(&neighbor)?;
    let cost = link.add(distance);
    if stuck[usize::from(neighbor)] || !cost.is_usable() {
        return None;
    }
    Some((u8::from(waiting[usize::from(neighbor)]), cost, neighbor))
}

/// The choice is the lowest key of the candidates, and none when there is no candidate.
#[kani::proof]
#[kani::unwind(5)]
fn the_choice_is_the_lowest_key_of_the_candidates() {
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
    let waiting: [bool; NODES] = [kani::any(), kani::any(), kani::any()];
    let stuck: [bool; NODES] = [kani::any(), kani::any(), kani::any()];

    let chosen = next_hop::best_neighbor(
        &neighbors[..count],
        &distances,
        |node| waiting[usize::from(*node)],
        |node| stuck[usize::from(*node)],
    );

    let mut lowest: Option<(u8, LinkMetric, u8)> = None;
    let mut dropped_for_saturation = false;
    for entry in &neighbors[..count] {
        let key = candidate_key(*entry, &distances, &waiting, &stuck);
        if let Some(found) = key {
            lowest = Some(lowest.map_or(found, |known| known.min(found)));
        }
        let saturated: bool = distances
            .get(&entry.0)
            .is_some_and(|distance| !entry.1.add(distance).is_usable());
        dropped_for_saturation |= saturated && !stuck[usize::from(entry.0)];
    }
    let chosen_is_candidate: bool = chosen.is_none_or(|node| {
        neighbors[..count].iter().any(|entry| {
            entry.0 == node && candidate_key(*entry, &distances, &waiting, &stuck).is_some()
        })
    });
    assert!(
        chosen_is_candidate,
        "a neighbor that is stuck, has no path, or whose path cost saturates is never chosen"
    );
    assert_eq!(
        chosen,
        lowest.map(|key| key.2),
        "the rule takes the lowest key of the candidates: admitting before waiting, then the cost, then the node"
    );
    kani::cover!(
        dropped_for_saturation,
        "a neighbor whose link and distance sum past the unusable cost"
    );
    kani::cover!(
        chosen.is_some_and(|node| waiting[usize::from(node)]),
        "a neighbor in wait is chosen when none admits"
    );
}

/// A cell that came from `from` is never sent back to it, a stuck neighbor is never chosen, and the
/// choice with `from` is the choice without `from`, turned back when it is `from`: so a cache that keys
/// the choice without `from` is exact.
#[kani::proof]
#[kani::unwind(5)]
fn the_choice_with_from_is_the_choice_without_from_turned_back() {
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
    let waiting: [bool; NODES] = [kani::any(), kani::any(), kani::any()];
    let stuck: [bool; NODES] = [kani::any(), kani::any(), kani::any()];
    let has_origin: bool = kani::any();
    let origin: u8 = kani::any();
    kani::assume(usize::from(origin) < NODES);
    let from = has_origin.then_some(origin);

    let with_from = next_hop::choose_hop(
        &neighbors[..count],
        &distances,
        |node| waiting[usize::from(*node)],
        |node| stuck[usize::from(*node)],
        from,
    );
    let without_from = next_hop::choose_hop(
        &neighbors[..count],
        &distances,
        |node| waiting[usize::from(*node)],
        |node| stuck[usize::from(*node)],
        None,
    );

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
            !stuck[usize::from(node)],
            "a stuck neighbor is never chosen"
        );
    }
    kani::cover!(
        with_from == NextHop::TurnedBack,
        "the best neighbor is the origin of the cell"
    );
    kani::cover!(
        matches!(with_from, NextHop::Forward(_)),
        "a neighbor is chosen"
    );
}
