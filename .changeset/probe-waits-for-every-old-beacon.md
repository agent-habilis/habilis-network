---
default: patch
---

# The early probe after a close waits for every old beacon

A node probes the rendezvous early, right after it closed a beacon. When it closed 2 in a row, that probe started after the second close only, and could read the id as held by the first. A quit did not wait for each close either. The early probe and a quit now wait for all of them, also for a beacon that a re-home closed, a dead one, and one that was bound too late. A probe on a timer can still start while a close is pending. The node also no longer stops its event loop for a close when it claims the rendezvous again.
