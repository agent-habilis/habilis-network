---
default: patch
---

# A daemon writes the reply of an IPC command before it exits

The exit of a daemon waits until each command that its control socket took has its reply written, for
1 s at most. A client can no longer read an empty or a cut reply because the daemon left right after
it did the command.
