---
default: major
---

# Remove the gossip transport

Multihop reaches a peer with no direct path, at a lower cost to the mesh than frames that every member of the gossip topic carries. The `gossip` transport, its crate and its rung are gone, and a mesh id that has the gossip bit set is now refused as an unknown transport.
