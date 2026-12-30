---
default: patch
---

# A cell for a neighbor that left is no warning

The multihop forwarder drops a cell whose next hop left between the choice and the send, and it says so in a debug line. The count of dropped cells holds it.
