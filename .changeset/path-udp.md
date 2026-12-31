---
default: major
---

# The direct connection is named `udp`

Breaking: the path label `ip` is now `udp`, the name the mesh transport option
already has. It changes in the topology snapshot, in the `path` of `peers`, in
`PathLabel`, `PathKind` and `Rung`, in the test hooks (`block_udp_to`,
`cut_udp_to`) and in the census log fields (`idle_net_recv_udp`,
`net_udp_added`). Mesh ids do not change.
