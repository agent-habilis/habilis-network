---
default: patch
---

# A run that departs says so in the registry

A daemon that begins to end, or a replaced run that begins to leave the mesh, adds a line to its lock file. `DaemonRecord::departure` reads it: a reader can tell such a daemon from one that does not answer, for as long as the step may take.
