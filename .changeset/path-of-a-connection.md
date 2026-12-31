---
default: major
---

# A peer with an open connection has a path

Breaking: the path label `unknown` is gone. `peer_path` and the `path` of a
topology snapshot link are absent (`null` in JSON) only when no connection to the
peer is open. Both read the same open connections, so they agree, and a peer that
only gossips has a path as soon as it is a neighbor.

A peer that is `pinned` could read `multihop` while its frames went over `udp`.
The `path` of a link is now what frames take: a pinned peer that opened a
connection to this node may read `udp`, with no `via`.
