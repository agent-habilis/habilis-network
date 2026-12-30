---
default: patch
---

# A tick gives its places to the offers that start a round

A pass of the alive tick offers at most 4 WebRTC sessions at once to the members that need one. It gave places to members that it could not offer to: a member that refused at its connection cap and whose wait runs, a member whose round runs already, a pair that is pinned to multihop, and a pair whose offer the other side makes. When such members took every place, no round started, and the other members waited for the next tick, 30 seconds later. Only a member that this node can offer to takes a place now.
