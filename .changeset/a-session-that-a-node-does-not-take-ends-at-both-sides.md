---
default: patch
---

# A session that a node does not take ends at both sides

When a node already holds a session with a peer and does not take a second one, it closes the second one. The peer then ends it at once and can offer again.
