---
default: patch
---

# A new session keeps its place until its first link

A node at its ceiling of direct connections no longer ends a session that waits for its first gossip link. The session is held above the ceiling, up to twice the ceiling. A connection in use goes after a session that carries nothing.
