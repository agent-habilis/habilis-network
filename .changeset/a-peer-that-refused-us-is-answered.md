---
default: patch
---

# Two members no longer offer WebRTC sessions in a tight loop

On a mesh with no payload on the relay, a member whose offer was refused fast offered again at once, up to hundreds of times each second. Two changes end it. A member that was refused at the connection cap of a peer now answers the offers of that peer: the wait of 30 s to 5 min is only for its own offers. And a member whose round failed is offered again 1 s after the failure, not at the end of the failed round.
