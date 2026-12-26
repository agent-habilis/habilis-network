---
default: patch
---

# What the ended WebRTC rounds with a peer said is one state

A node kept 4 separate records of the rounds with a peer that ended with no session: the refusals at the cap, the turn-aways as not a neighbor, the failures, and the peers that rest after a failure. They did not always agree. One value for each peer replaces them, with one function for all its changes.

- A failed round no longer leaves an entry for the life of the process: the entry goes when the endpoint is released, or after 5 minutes with no round.
- A link vector that a node sends no longer ends the wait that a peer at its connection cap earned.
- A round that was given up for a new holder of the rendezvous no longer makes the first offer to the new holder wait.
- An endpoint that is released keeps no planned re-graft and no wanted session.
- A member that refused at its connection cap no longer takes the place of another member when a round ends.
