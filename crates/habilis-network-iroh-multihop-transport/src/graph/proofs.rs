//! Kani proofs of the bounded distance search, on `u8` nodes and an array instead of a `HashMap`.

use crate::graph;
use crate::link_metric::LinkMetric;

/// Nodes are `0..NODES`, and the destination is node 0.
const NODES: usize = 3;
/// The most links of a proof graph.
const LINKS: usize = 3;
/// The largest bound of the search that a harness tries: the longest simple path of the proof graph.
/// On three nodes round 2 is the fixpoint, and the one-round harness covers each later round.
const MAX_BOUND: u8 = 2;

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

/// A symbolic distance of a node: none, or a cost that may be the unusable one when `usable` is false.
fn any_distance(usable: bool) -> Option<LinkMetric> {
    let present: bool = kani::any();
    if present {
        let cost = LinkMetric::new(kani::any());
        kani::assume(!usable || cost.is_usable());
        Some(cost)
    } else {
        None
    }
}

/// The distances of the search toward node 0 over the first `count` of `links`, within `bound` links.
fn search(links: &[(u8, u8, LinkMetric); LINKS], count: usize, bound: u8) -> DistanceArray {
    let mut best = DistanceArray([None; NODES]);
    graph::DistanceMap::insert(&mut best, 0, LinkMetric::ZERO);
    graph::bounded_distances(
        bound,
        &links[..count].iter().copied(),
        best,
        DistanceArray([None; NODES]),
    )
}

/// The cheaper of `known` and `cost`.
fn cheaper(known: Option<LinkMetric>, cost: LinkMetric) -> Option<LinkMetric> {
    Some(known.map_or(cost, |kept| kept.min(cost)))
}

/// The cost of the cheapest simple path of at most `bound` links from `node` to node 0, counting only
/// the sums that stay usable. Node 0 is at zero. Of the other nodes, none has a path when `bound` is 0,
/// the direct links are the paths of one link, and the paths through the one other node are the paths
/// of two links. `None` when no such path exists.
fn cheapest_path(
    links: &[(u8, u8, LinkMetric); LINKS],
    count: usize,
    node: u8,
    bound: u8,
) -> Option<LinkMetric> {
    if node == 0 {
        return Some(LinkMetric::ZERO);
    }
    let mut cheapest: Option<LinkMetric> = None;
    for first in &links[..count] {
        if first.0 != node {
            continue;
        }
        if first.1 == 0 {
            if bound >= 1 {
                cheapest = cheaper(cheapest, first.2);
            }
            continue;
        }
        for second in &links[..count] {
            let through_the_other_node = first.1 != node && second.0 == first.1 && second.1 == 0;
            let sum = first.2.add(second.2);
            if bound >= 2 && through_the_other_node && sum.is_usable() {
                cheapest = cheaper(cheapest, sum);
            }
        }
    }
    cheapest
}

/// Each node has the cost of its cheapest usable simple path of at most `bound` links, and no distance
/// exactly when it has none. The destination is at zero.
#[kani::proof]
#[kani::unwind(4)]
fn each_distance_is_the_cheapest_usable_path_within_the_bound() {
    let (links, count) = any_links();
    let bound: u8 = kani::any();
    kani::assume(bound <= MAX_BOUND);

    let distances = search(&links, count, bound);

    for node in 0..3 {
        assert_eq!(
            distances.0[usize::from(node)],
            cheapest_path(&links, count, node, bound),
            "the search and the enumeration of the simple paths within the bound must agree on the distance, or on its absence"
        );
    }
    let dearer_direct_link_over_cheaper_detour = bound == 1
        && count == 3
        && links[0].0 == 1
        && links[0].1 == 0
        && links[1].0 == 1
        && links[1].1 == 2
        && links[2].0 == 2
        && links[2].1 == 0
        && links[1].2.add(links[2].2).is_usable()
        && links[1].2.add(links[2].2) < links[0].2;
    kani::cover!(
        dearer_direct_link_over_cheaper_detour,
        "a bound of one link takes the dearer direct link over the cheaper path of two links"
    );
}

/// The distance of `node` after one round, from its rules alone: the previous distance, or the cost of a
/// link to a node with a previous distance when that sum is usable and cheaper.
fn after_one_round(
    previous: &DistanceArray,
    links: &[(u8, u8, LinkMetric); LINKS],
    count: usize,
    node: u8,
) -> Option<LinkMetric> {
    let mut best = previous.0[usize::from(node)];
    for link in &links[..count] {
        if link.0 != node {
            continue;
        }
        if let Some(rest) = previous.0[usize::from(link.1)] {
            let through = link.2.add(rest);
            if through.is_usable() {
                best = cheaper(best, through);
            }
        }
    }
    best
}

/// One round of the search from any valid state gives the Bellman equation for every node. A valid
/// state has the destination at zero and only usable distances, and the scratch map holds anything.
#[kani::proof]
#[kani::unwind(4)]
fn one_round_gives_the_bellman_equation() {
    let (links, count) = any_links();
    let previous = DistanceArray([
        Some(LinkMetric::ZERO),
        any_distance(true),
        any_distance(true),
    ]);
    let scratch = DistanceArray([
        any_distance(false),
        any_distance(false),
        any_distance(false),
    ]);

    let after = graph::bounded_distances(1, &links[..count].iter().copied(), previous, scratch);

    for node in 0..3 {
        assert_eq!(
            after.0[usize::from(node)],
            after_one_round(&previous, &links, count, node),
            "a round must give the cheaper of the previous distance and each usable link to a reached node"
        );
    }
    let saturating_sum = count >= 1
        && previous.0[usize::from(links[0].1)]
            .is_some_and(|rest| !links[0].2.add(rest).is_usable());
    kani::cover!(
        saturating_sum,
        "a link to a reached node whose sum saturates"
    );
}

/// A link is an edge only when both ends name it: a lone claim, from either end, adds no edge, and the verdict
/// does not depend on which end is asked about.
#[kani::proof]
fn a_lone_claim_adds_no_edge_and_two_claims_add_one() {
    let a_names_b: bool = kani::any();
    let b_names_a: bool = kani::any();

    let edge = graph::usable_link(a_names_b, b_names_a);

    assert_eq!(edge, a_names_b && b_names_a, "an edge needs both ends");
    assert_eq!(
        edge,
        graph::usable_link(b_names_a, a_names_b),
        "the verdict is the same from either end"
    );
    if a_names_b != b_names_a {
        assert!(!edge, "a lone claim adds no edge");
    }
    kani::cover!(edge, "a link that both ends name is reachable");
    kani::cover!(
        a_names_b && !b_names_a,
        "a lone claim of the first end is reachable"
    );
    kani::cover!(
        !a_names_b && b_names_a,
        "a lone claim of the second end is reachable"
    );
}
