---
default: patch
---

# A session round is with one beacon

The answer of a beacon now names the beacon, by a number that it draws when it is bound. A node that waits for its first link ends its round with the rendezvous only when the rendezvous has another beacon, and it offers to that beacon at once. The frame that names a beacon grows from 32 to 40 bytes. A node of 0.12.0 and a node of this version do not read that frame of each other.
