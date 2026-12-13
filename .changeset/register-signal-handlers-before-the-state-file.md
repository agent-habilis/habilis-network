---
default: patch
---

# Register the signal handlers before the state file is written

A daemon that got SIGTERM, SIGHUP or SIGINT while it started, after it wrote its state file and before its handlers were in, ended with the default action and left the state file of a dead process behind. The handlers are now registered before the state file exists, so a signal at any point after that takes the graceful shutdown, which removes the file. A failure to register a handler is now an error of the start, not a daemon that ignores signals; for an embedder that asks the loop to handle signals, this includes a Tokio runtime built without its signal driver (`enable_io` or `enable_all`).
