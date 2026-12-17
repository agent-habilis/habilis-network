---
default: patch
---

# A start that ends before its loop closes the probes of its setup

A start that the daemon lock refuses, that has no quit channel, or whose chunk store does not open, now stops the relay ladder walk of its setup and waits for the closes of the endpoints that read the busy rungs, at the same time as it closes its own endpoints, as the end of a run does. Before, it left those closes to tasks that nobody waited for, so a process that ended right after could cut one off, and iroh could log "Endpoint dropped without calling `Endpoint::close`". A start whose chunk store does not open also closes its own endpoints now, where before it dropped them open. Every close keeps its bound.
