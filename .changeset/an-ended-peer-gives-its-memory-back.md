---
default: patch
---

# An ended peer gives its memory back

iroh runs 1 task for each peer that a node talks to. `n0-watcher` 1.0.1 frees the memory of such a task when it ends, and the workspace now asks for that version.
