---
default: patch
---

# FreeGuard releases its registry lock explicitly

`FreeGuard` now unlocks its registry lock when it drops, and does not rely on closing the file. A copy of the descriptor that a child process holds between spawn and exec no longer keeps the lock after the guard is gone. This fixes a flaky registry test.
