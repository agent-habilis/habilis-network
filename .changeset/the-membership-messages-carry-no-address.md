---
default: patch
---

# The membership messages carry no address

A node tells its address only in its signed `PeerInfo`. The membership messages of the gossip carry no address, and a node takes none from them.
