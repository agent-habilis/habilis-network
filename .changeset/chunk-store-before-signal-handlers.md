---
default: patch
---

# A start whose chunk store does not open leaves the termination signals alone

A node that handles the termination signals (`SignalHandling::Handle`) opens its chunk store before it registers the handlers for SIGTERM, SIGINT, SIGHUP and SIGQUIT. Before, the handlers came first, and a start that then failed on its chunk store left them registered for the rest of the process, because tokio does not restore the default action. An embedder that went on after the failure no longer ended on SIGTERM. The state file is still written after the handlers, so a signal while it exists takes the graceful shutdown that removes it.
