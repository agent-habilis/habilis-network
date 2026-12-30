---
default: patch
---

# An offered session becomes an extra at the connection ceiling

At the cap a session that another node offers takes no direct unit and evicts nobody: it becomes an extra, up to twice the cap, and closes after one minute with no use.
