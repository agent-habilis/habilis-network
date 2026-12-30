---
default: major
---

# A peer with an open connection has a path

Breaking: the path label `unknown` is gone. `peer_path` and the `path` of a
topology snapshot link are absent (`null` in JSON) only when no connection to the
peer is open. Both read the same open connections, so they agree, and a peer that
only gossips has a path as soon as it is a neighbor.
