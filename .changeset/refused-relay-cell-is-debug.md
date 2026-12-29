---
default: patch
---

# A cell that a mesh refuses because it came over the relay is a debug line, not a warning

The first cells of a hop can come before its connection has a direct path. A mesh whose transport list has no `relay` refuses them, which is normal, and nobody has to act on it. The counter of refused cells is unchanged.
