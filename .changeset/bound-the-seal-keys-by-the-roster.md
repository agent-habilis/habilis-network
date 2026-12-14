---
default: patch
---

# Bound the seal keys by the roster

The seal key of a `PeerInfo` was kept for each signer that had a nickname, which is each signer of a frame, and only a signed goodbye removed it. The map grew by one entry for each new key. A seal key is now kept only for a key in the roster (a peer, quiet or lapsed), the key of another signer waits in the bounded queue for its join, and the sweep drops the seal key of a key that left the roster.
