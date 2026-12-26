---
default: patch
---

# The seal key of a key that left the roster waits in a bounded queue

The daemon holds the seal key that each known key published. The sweep of the roster removed the name and the clock data of a key that left, and it did not remove its seal key. A daemon that stayed in a room with many short sessions held 1 entry more for each session that the sweep removed. The sweep now moves that seal key to the queue of the keys that wait for their signer. The queue holds 64 keys at most, and a key waits there for 90 seconds. A signer that comes back in that time has its seal key at once.

The price: a signer that comes back later, with a frame that carries no seal key, has no seal key until its next `PeerInfo`. Before this change it kept the key for the life of the daemon. A sweep that moves 64 keys or more at one time pushes the older waiting keys out of the queue.
