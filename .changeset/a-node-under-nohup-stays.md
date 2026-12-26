---
default: patch
---

# A node that starts under `nohup` stays when its terminal closes

A node that starts with SIGHUP ignored keeps it ignored. Ctrl-C, SIGTERM and SIGQUIT stop it.
