---
default: patch
---

# The rendezvous keeps its links, and it answers a peer that it evicted

The rendezvous of a public mesh now knows its gossip neighbors, so it never gives the place of a linked member to a newcomer. When it is full, it takes the place of a peer with no gossip link, and it answers the next offer of that peer. A member that joins finds the rendezvous linked to the mesh.
