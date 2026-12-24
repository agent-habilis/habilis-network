---
default: patch
---

# The forks of iroh move to their newest fixes

The workspace pins a newer commit of the iroh fork, and of the forks of `iroh-gossip` and the address lookups that follow it. With it, the relay addr of a remote outlives its actor by a grace, a close waits for its answers for 1 s at the most, and a remote has a max of paths and of relays.
