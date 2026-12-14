---
default: patch
---

# The member key lock is released explicitly

The lock of the member key of a state file now unlocks when its last holder drops, and does not rely on closing the file. A copy of the descriptor that a child process holds between fork and exec no longer keeps the lock after the daemon drops it, so a restart on the same state file in that moment is no longer refused as "another daemon still runs". This fixes 3 flaky `daemon::setup` tests. A daemon that is killed, or that ends with `process::exit`, runs no drop, so a child in that gap can still hold the lock for a moment.
