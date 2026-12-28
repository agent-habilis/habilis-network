---
default: patch
---

# A node that starts under `nohup` stays when its terminal closes

A node that starts with SIGHUP ignored keeps it ignored. While a node runs, Ctrl-C, SIGTERM and SIGQUIT stop it. Before and after the run, a signal that the process ignored when it started stays ignored.
