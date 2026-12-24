---
default: patch
---

# The address of a member is the last one that it told

A member tells its address in its `PeerInfo`, with a proof of the key of its endpoint. A node now keeps the last address of a member and dials that one. When a member moves, its next `PeerInfo` replaces the address that it left, so a dial does not try an address that is not in use any more.

The mesh can bring 2 `PeerInfo` frames in another order than the member sent them. So the body of a `PeerInfo` has a new key, `number`: the count of the frame in its session. A node drops a `PeerInfo` that is older than the last one of the same session. A node of an earlier release ignores the key. It sends no number, so a node keeps the addresses that it told beside each other, up to a max of each kind.
