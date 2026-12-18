//! The link-state graph as a metric-weighted directed graph, assembled from
//! peers' gossiped link-vectors, and the distances over it: the cost of the
//! cheapest path of at most a given number of links from each node to one
//! destination. A node uses them to pick the next hop of a cell from its own table.

use std::collections::HashMap;
use std::hash::Hash;
use std::mem;

use crate::app_id::AppId;
use crate::link_metric::LinkMetric;

/// A directed, metric-weighted view of the link-state graph: for each node, its
/// outbound links `(neighbour, cost)`. Nodes are keyed by their stable `AppId`.
#[derive(Debug, Default, Clone)]
pub(crate) struct Graph {
    adj: HashMap<AppId, Vec<(AppId, LinkMetric)>>,
}

/// A directed link `from -> to` and what it costs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Link {
    pub(crate) from: AppId,
    pub(crate) to: AppId,
    pub(crate) cost: LinkMetric,
}

/// Whether the link between two members is an edge: both ends name it, and the end that is asked about has a
/// usable cost. A claim of one end alone adds nothing.
pub(crate) fn usable_link(a_names_b: bool, b_names_a: bool) -> bool {
    a_names_b && b_names_a
}

impl Graph {
    /// Record a usable directed link `from -> to`. An unusable
    /// ([`LinkMetric::INFINITE`]) cost is dropped — an unusable link is the same
    /// as an absent one.
    pub(crate) fn insert_link(&mut self, link: Link) {
        let Link { from, to, cost } = link;
        if cost.is_usable() {
            self.adj.entry(from).or_default().push((to, cost));
        }
    }

    /// The outbound links of `node`: each neighbor and what the link costs. Empty for a node with none.
    pub(crate) fn links_of(&self, node: AppId) -> &[(AppId, LinkMetric)] {
        self.adj.get(&node).map_or(&[], Vec::as_slice)
    }

    /// For each node that can reach `dst` in at most `links` links, the total cost of its cheapest such
    /// path (the cost of `dst` itself is zero). A node that no such path leaves toward `dst` is absent.
    /// A directed link `a -> b` makes `a` reach `dst` only when `b` does.
    ///
    /// The bound is the point: a cell crosses a limited number of links, and the cheapest path with no
    /// bound can be longer than that, so a cell that took it would be dropped on the way although a
    /// shorter path exists. Bellman-Ford in `links` rounds: round `k` holds the cheapest path of at
    /// most `k` links, for a cost of `links` times the number of links of the graph.
    pub(crate) fn distances_within(&self, dst: AppId, links: u8) -> HashMap<AppId, LinkMetric> {
        bounded_distances(
            links,
            &self
                .adj
                .iter()
                .flat_map(|(from, edges)| edges.iter().map(move |(to, cost)| (*from, *to, *cost))),
            HashMap::from([(dst, LinkMetric::ZERO)]),
            HashMap::new(),
        )
    }
}

/// The distances found so far, by node: the one thing the search needs from its map.
pub(crate) trait DistanceMap<Node> {
    /// The distance of `node`, if it has one.
    fn get(&self, node: &Node) -> Option<LinkMetric>;

    /// Set the distance of `node`.
    fn insert(&mut self, node: Node, distance: LinkMetric);
}

impl<Node: Eq + Hash> DistanceMap<Node> for HashMap<Node, LinkMetric> {
    fn get(&self, node: &Node) -> Option<LinkMetric> {
        HashMap::get(self, node).copied()
    }

    fn insert(&mut self, node: Node, distance: LinkMetric) {
        HashMap::insert(self, node, distance);
    }
}

/// The rounds of the bounded search over `edges` as `(from, to, cost)`. `best` holds the destination at
/// zero when the search starts and `next` is an empty map of the same kind. The core knows nothing of
/// `AppId` or `HashMap`, so a proof runs it on small integers and an array.
fn bounded_distances<Node, Map>(
    links: u8,
    edges: &(impl Iterator<Item = (Node, Node, LinkMetric)> + Clone),
    mut best: Map,
    mut next: Map,
) -> Map
where
    Node: Copy,
    Map: DistanceMap<Node> + Clone,
{
    // Round `k` reads only round `k - 1` (`best`) and writes `next`, so it does not depend on the
    // order of the edges; a round that changes nothing ends the search, as no later round can.
    for _ in 0..links {
        next.clone_from(&best);
        let mut changed = false;
        for (from, to, cost) in edges.clone() {
            let Some(rest) = best.get(&to) else {
                continue;
            };
            let through = cost.add(rest);
            // A saturated sum is the unusable cost: no path, the same as a link that `insert_link` drops.
            if through.is_usable() && next.get(&from).is_none_or(|known| through < known) {
                next.insert(from, through);
                changed = true;
            }
        }
        if !changed {
            break;
        }
        mem::swap(&mut best, &mut next);
    }
    best
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;

    use crate::app_id::AppId;

    use super::{Graph, Link, LinkMetric};

    /// A bound that the small graphs of these tests never reach.
    const ANY: u8 = 16;

    fn eid(seed: u8) -> AppId {
        AppId::new(SecretKey::from_bytes(&[seed; 32]).public())
    }

    /// A bidirectional link `left <-> right` of equal cost each way.
    fn link(graph: &mut Graph, left: AppId, right: AppId, cost: u32) {
        let cost = LinkMetric::new(cost);
        graph.insert_link(Link {
            from: left,
            to: right,
            cost,
        });
        graph.insert_link(Link {
            from: right,
            to: left,
            cost,
        });
    }

    /// The distances to the destination follow the cheaper way, one cost for each node, zero for the destination.
    #[test]
    fn distances_to_a_destination_take_the_cheaper_way() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc, nd) = (eid(1), eid(2), eid(3), eid(4));
        let mut graph = Graph::default();
        // na - nb - nd costs 2 + 3 = 5. na - nc - nd costs 1 + 1 = 2.
        link(&mut graph, na, nb, 2);
        link(&mut graph, nb, nd, 3);
        link(&mut graph, na, nc, 1);
        link(&mut graph, nc, nd, 1);

        let distances = graph.distances_within(nd, ANY);

        assert_eq!(
            distances.get(&nd),
            Some(&LinkMetric::ZERO),
            "the destination"
        );
        assert_eq!(
            distances.get(&nc),
            Some(&LinkMetric::new(1)),
            "nc is one link away"
        );
        assert_eq!(
            distances.get(&nb),
            Some(&LinkMetric::new(3)),
            "nb has the one way"
        );
        assert_eq!(
            distances.get(&na),
            Some(&LinkMetric::new(2)),
            "na takes the cheaper way through nc"
        );
    }

    /// Two usable links whose costs reach `u32::MAX` give no distance: a sum that saturates is the unusable
    /// cost, and a node that only the unusable cost reaches is absent, as with `insert_link`.
    /// The counterexample that Kani found: costs `u32::MAX - 2` and 4.
    #[test]
    fn a_path_whose_cost_saturates_gives_no_distance() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc) = (eid(1), eid(2), eid(3));
        let mut graph = Graph::default();
        // na -> nb -> nc.
        for (from, to, cost) in [(na, nb, u32::MAX - 2), (nb, nc, 4)] {
            graph.insert_link(Link {
                from,
                to,
                cost: LinkMetric::new(cost),
            });
        }

        let distances = graph.distances_within(nc, ANY);

        assert_eq!(
            distances.get(&nb),
            Some(&LinkMetric::new(4)),
            "nb reaches nc over one link"
        );
        assert!(
            !distances.contains_key(&na),
            "the sum of the two links saturates, so na has no usable path"
        );
    }

    /// The graph is directed: a node that only has a link INTO the way to the destination reaches it, and a node
    /// that only receives a link from it does not.
    #[test]
    fn distances_follow_the_direction_of_the_links() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc) = (eid(1), eid(2), eid(3));
        let mut graph = Graph::default();
        // na -> nb -> nc, and nothing back.
        for (from, to) in [(na, nb), (nb, nc)] {
            graph.insert_link(Link {
                from,
                to,
                cost: LinkMetric::new(1),
            });
        }

        let toward_end = graph.distances_within(nc, ANY);
        let toward_start = graph.distances_within(na, ANY);

        assert_eq!(
            toward_end.get(&na),
            Some(&LinkMetric::new(2)),
            "na reaches nc over nb"
        );
        assert_eq!(
            toward_end.get(&nb),
            Some(&LinkMetric::new(1)),
            "nb reaches nc"
        );
        assert!(!toward_start.contains_key(&nb), "nb has no link toward na");
        assert!(!toward_start.contains_key(&nc), "nc has no link toward na");
    }

    /// An unusable link is the same as an absent one, and the links of a node are those that leave it.
    #[test]
    fn an_unusable_link_is_no_distance_and_links_of_lists_the_outbound_links() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb) = (eid(1), eid(2));
        let mut graph = Graph::default();
        graph.insert_link(Link {
            from: na,
            to: nb,
            cost: LinkMetric::INFINITE,
        });
        graph.insert_link(Link {
            from: nb,
            to: na,
            cost: LinkMetric::new(4),
        });

        assert!(
            !graph.distances_within(nb, ANY).contains_key(&na),
            "the unusable link gives no distance"
        );
        assert_eq!(
            graph.distances_within(na, ANY).get(&nb),
            Some(&LinkMetric::new(4)),
            "the usable link gives its cost"
        );
        assert_eq!(
            graph.links_of(nb),
            &[(na, LinkMetric::new(4))],
            "the links of nb leave nb"
        );
        assert!(
            graph.links_of(na).is_empty(),
            "the unusable link is not listed"
        );
    }

    /// A path of more links than the bound is not a path: a node reaches the destination only by a
    /// way within the bound, even a dearer one, and not at all when no way fits.
    #[test]
    fn a_path_of_more_links_than_the_bound_is_not_a_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let (na, nb, nc, nd, ne) = (eid(1), eid(2), eid(3), eid(4), eid(5));
        let mut graph = Graph::default();
        // na - nb - nc - nd - ne costs 4 in 4 links; na - ne costs 50 in 1 link.
        link(&mut graph, na, nb, 1);
        link(&mut graph, nb, nc, 1);
        link(&mut graph, nc, nd, 1);
        link(&mut graph, nd, ne, 1);
        link(&mut graph, na, ne, 50);
        assert_eq!(
            graph.distances_within(ne, 4).get(&na),
            Some(&LinkMetric::new(4)),
            "four links fit: the cheap long way"
        );
        assert_eq!(
            graph.distances_within(ne, 3).get(&na),
            Some(&LinkMetric::new(50)),
            "three links do not: the dear direct way"
        );
        assert_eq!(
            graph.distances_within(nd, 0).get(&na),
            None,
            "no link: only the destination reaches itself"
        );
    }
}

#[cfg(kani)]
mod proofs;
