//! Kani proofs of the bounded distance search, on `u8` nodes and an array instead of a `HashMap`.

use crate::graph;
use crate::link_metric::LinkMetric;

/// Nodes are `0..NODES`, and the destination is node 0.
const NODES: usize = 3;
/// The most links of a proof graph.
const LINKS: usize = 3;
/// The bound of the search in links: the longest simple path of the proof graph.
const BOUND: u8 = 2;

/// The distances by node.
#[derive(Clone, Copy)]
struct DistanceArray([Option<LinkMetric>; NODES]);

impl graph::DistanceMap<u8> for DistanceArray {
    fn get(&self, node: &u8) -> Option<LinkMetric> {
        self.0[usize::from(*node)]
    }

    fn insert(&mut self, node: u8, distance: LinkMetric) {
        self.0[usize::from(node)] = Some(distance);
    }
}

/// A symbolic graph of `count` usable links `(from, to, cost)` between the nodes, as `insert_link`
/// keeps them. Costs run over the whole `u32` range, so the sums reach the saturation.
fn any_links() -> ([(u8, u8, LinkMetric); LINKS], usize) {
    let count: usize = kani::any();
    kani::assume(count <= LINKS);
    let mut links = [(0, 0, LinkMetric::ZERO); LINKS];
    for link in &mut links[..count] {
        let from: u8 = kani::any();
        let to: u8 = kani::any();
        let cost = LinkMetric::new(kani::any());
        kani::assume(usize::from(from) < NODES && usize::from(to) < NODES);
        kani::assume(cost.is_usable());
        *link = (from, to, cost);
    }
    (links, count)
}

/// The distances of the search toward node 0 over the first `count` of `links`.
fn search(links: &[(u8, u8, LinkMetric); LINKS], count: usize) -> DistanceArray {
    let mut best = DistanceArray([None; NODES]);
    graph::DistanceMap::insert(&mut best, 0, LinkMetric::ZERO);
    graph::bounded_distances(
        BOUND,
        &links[..count].iter().copied(),
        best,
        DistanceArray([None; NODES]),
    )
}

/// Every distance the search returns is usable, and the destination is at zero.
#[kani::proof]
#[kani::unwind(6)]
fn every_distance_is_usable_and_the_destination_is_zero() {
    let (links, count) = any_links();

    let distances = search(&links, count);

    for entry in &distances.0 {
        if let Some(distance) = entry {
            assert!(
                distance.is_usable(),
                "a node listed as reachable cannot have the unusable cost as its distance"
            );
        }
    }
    assert_eq!(
        distances.0[0],
        Some(LinkMetric::ZERO),
        "staying at the destination costs nothing"
    );
    let saturating_path = count == 2
        && links[0].0 == 1
        && links[0].1 == 2
        && links[1].0 == 2
        && links[1].1 == 0
        && links[0].2.add(links[1].2) == LinkMetric::INFINITE;
    kani::cover!(
        saturating_path,
        "a path of two usable links whose sum saturates"
    );
}

/// The cheaper of `known` and `cost`.
fn cheaper(known: Option<LinkMetric>, cost: LinkMetric) -> Option<LinkMetric> {
    Some(known.map_or(cost, |kept| kept.min(cost)))
}

/// The cost of the cheapest simple path from `node` to node 0, counting only the sums that stay usable:
/// the direct links, and the paths through the one other node. `None` when no such path exists.
fn cheapest_path(
    links: &[(u8, u8, LinkMetric); LINKS],
    count: usize,
    node: u8,
) -> Option<LinkMetric> {
    let mut cheapest: Option<LinkMetric> = None;
    for first in &links[..count] {
        if first.0 != node {
            continue;
        }
        if first.1 == 0 {
            cheapest = cheaper(cheapest, first.2);
            continue;
        }
        for second in &links[..count] {
            let through_the_other_node = first.1 != node && second.0 == first.1 && second.1 == 0;
            let sum = first.2.add(second.2);
            if through_the_other_node && sum.is_usable() {
                cheapest = cheaper(cheapest, sum);
            }
        }
    }
    cheapest
}

/// Each node has the cost of its cheapest usable simple path, and no distance exactly when it has none.
#[kani::proof]
#[kani::unwind(6)]
fn each_distance_is_the_cheapest_usable_path() {
    let (links, count) = any_links();

    let distances = search(&links, count);

    for node in 1..3 {
        assert_eq!(
            distances.0[usize::from(node)],
            cheapest_path(&links, count, node),
            "the search and the enumeration of the simple paths must agree on the distance, or on its absence"
        );
    }
}
