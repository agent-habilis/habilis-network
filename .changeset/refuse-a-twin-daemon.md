---
default: patch
---

# A start refuses with `SetupError::DaemonRuns` while a daemon of its nickname answers on its control socket or holds its daemon lock, and `runtime::ipc::daemon_answers` asks the same question

`SetupError::DaemonRuns` has a `pid` field: the pid that the lock file of the
live daemon names, or `None` when only the socket answered.
