---
default: patch
---

# The member key lock is released explicitly

The lock of the member key of a state file now unlocks when its last holder drops, and does not rely on closing the file. A copy of the descriptor that a child process holds between fork and exec no longer keeps the lock after the daemon is gone, so a restart on the same state file in that moment is no longer refused as "another daemon still runs". This fixes 2 flaky `daemon::setup` tests.
