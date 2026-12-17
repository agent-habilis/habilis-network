---
default: patch
---

# The daemon lock is released explicitly

The lock of the one live daemon of a nickname on a mesh now unlocks when the daemon drops it, and does not rely on closing the file. A copy of the descriptor that a child process holds between fork and exec no longer keeps the lock after the daemon ends, so a restart of the same nickname in that moment is no longer refused as "another daemon already runs". A daemon that is killed, or that ends with `process::exit`, runs no drop, so a child in that gap can still hold the lock for a moment.
