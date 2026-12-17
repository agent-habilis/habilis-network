---
default: major
---

# Multihop: measured link costs, and link vectors that go out when a link goes

A multihop link now costs the floor of its node plus what its writer measured on it: the round trip of the selected direct path, raised by its loss. `MultihopHandle::link_costs` gives the costs, and `CostRefresh` says whether the link-state tick measures again or a vector between two ticks keeps the costs that went out. The floors are `NATIVE_LINK_FLOOR` (5), `NATIVE_LINK_MAX` (1 000) and `BROWSER_LINK_FLOOR` (10 000), in place of `DEFAULT_LINK_COST` and `BROWSER_HOP_FACTOR`, which are removed.

A node sends its link vector at once, at most one per second, when a gossip link goes, an underlay session ends, or a hop becomes stuck, and not only at the next 15 s tick. The link-state tick runs only on a node with a multihop handle. `TopologyGraph` names the stuck hops, and `WebRtcHandle::session_ended` rings when a live session ends.
