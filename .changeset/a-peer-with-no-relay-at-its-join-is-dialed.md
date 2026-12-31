---
default: patch
---

# A peer that joins before it has a relay is dialed again

Such a peer sent an address record with no address, and each node kept it in place of a good address from another peer. The dial then failed with "No addressing information". Data with no address now changes nothing. A path that the transport gave up also no longer logs `could not close last open path`. A peer on an older version keeps the fault for itself in the mesh, so update all nodes, the relay server and the web builds together.
