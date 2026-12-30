---
default: patch
---

# A node reads the rendezvous again only after every old beacon is closed

When a node closed 2 beacons in a row, it waited for the second close only. It could then probe the rendezvous while the first beacon still answered, and read the id as held. A quit did not wait for the first close either. The node now waits for both, and it no longer stops its event loop for a close when it claims the rendezvous again.
