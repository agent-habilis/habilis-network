---
default: patch
---

# A daemon whose runtime runs no task ends by itself

A CLI daemon reads its quit signals, watches its owner and answers its IPC in tasks of one runtime. When one task never returned to the runtime, none of them ran: the daemon answered nothing, used a full CPU, did not end on SIGTERM, and stayed after its owner ended. Only SIGKILL ended it.

A watch on a thread of its own now reads a beat of the runtime each second. After 30 reads in sequence with no beat, it writes one error line and aborts the process, so the system keeps a crash report with the stack of the held thread. The watch counts its own reads, not time: a daemon that was stopped, or a machine that slept, is not ended. Only `DriverMode::Cli` has the watch. An in-process node never ends its host.
