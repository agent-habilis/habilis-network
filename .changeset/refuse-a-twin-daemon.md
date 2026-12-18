---
default: patch
---

# A start refuses with `SetupError::DaemonRuns` while a daemon of its nickname answers on its control socket or holds its daemon lock, and `runtime::ipc::daemon_answers` asks the same question

`SetupError::DaemonRuns` has a `holder` field of the type `DaemonHolder`:
`Socket` when the socket answered, `Process(pid)` when the lock file names a
live daemon, and `Lock(path)` when a process holds the lock and the lock file
names no live daemon. A run that meets a held lock ends with
`EventLoopError::Setup(SetupError::DaemonRuns { .. })`, and a `Node` caller
gets it inside `SendError::EventLoop`.
