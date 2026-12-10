---
default: patch
---

# A late busy guard no longer ends the busy mark of a new connection

The guard of a send or a stream on a closed connection decremented the busy count of the next connection of the same peer, so an admission could evict a peer with a stream in flight. The guard now carries the generation of its ceiling entry, and the ceiling ignores the end of a mark of another generation.
