---
default: patch
---

# 2 sessions of 1 nickname learn of each other with no link between them

A node asks a session for the proof of its member over a warm path: a pooled connection, or a linked neighbour. A mesh does not give each 2 members such a path. When the session claims the nickname of the node itself and no path to it is open, the request now goes on the mesh, and the answer to it comes back on the mesh. So each of the 2 learns that the name is shared, and an older run of a member learns that a newer run is active. Each other request waits for a path, as before.
