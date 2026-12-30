---
default: patch
---

# The rendezvous reaches each member that its node knows

The node that serves the rendezvous of a mesh knows the address of each member from its signed `PeerInfo`. The rendezvous reads the address book of that node, so it reaches the same members.
