---
default: patch
---

# A session round is with one beacon, and a peer has one round

The answer of a beacon now names the beacon, by a number that it draws when it is bound. A node that waits for its first link ends its round with the rendezvous only when the rendezvous has another beacon, and it offers to that beacon at once. A node answers the newest offer of a peer: it gives an older answer to the same peer up. A side that gives a round up tells the other side, and that side ends the round at once.
