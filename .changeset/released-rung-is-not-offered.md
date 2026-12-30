---
default: patch
---

# A node no longer offers a rung that it released or that answered as another mesh

A node of a mesh with no relay could offer a port of the ladder as its own for some seconds after it released that port, when a check from before the release answered late. It could also offer a port that had just answered as another mesh. A joiner that dialed such a port met the wrong beacon. Both readings now take the port out of the offer at once.
