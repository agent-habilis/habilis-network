---
default: patch
---

# A start refuses with `SetupError::DaemonRuns` while a daemon of its nickname answers on its control socket or holds its daemon lock, and `runtime::ipc::daemon_answers` asks only whether a daemon answers on the control socket

`setup_mesh` gives `Err(SetupError::DaemonRuns { mesh, nickname, holder })`.
It checks the control socket first, then it takes the daemon lock before
the member key, the endpoint and any file of the member. The run holds
that lock until it ends.

`SetupError::DaemonRuns` has a `holder` field of the type `DaemonHolder`:
`Socket` when the socket answered, `Process(pid)` when the lock file names a
live daemon, and `Lock(path)` when a process holds the lock and the lock file
names no live daemon.

`runtime::ipc::daemon_answers` gives `false` for a daemon that holds its lock
and has no socket (an in-process driver, or a socket that a cleaner deleted).
The lock refuses that start.

A start waits up to 30 s for the locks folder of the runtime base, which
another start or the end of a run holds for a few file steps. Past that
wait, `setup_mesh` gives `Err(SetupError::LocksFolderHeld { folder, waited })`.

The end of a daemon waits up to `tuning::LOCKS_FOLDER_END_WAIT` (2 s) for
the locks folder, and leaves its files past it. `tuning::NODE_LEAVE` counts
that wait, so it grows from 22.5 s to 24.5 s.

`runtime::wait_daemon_lock` follows the lock path: a run that makes its
lock file again after a cleaner of old temp files deleted it lets go of
the old file, and the wait goes on with the file at the path.

A run checks that the path of its lock file still names the file that setup
locked, before it makes a shared file. If a cleaner deleted the lock file
between the setup and the run, the run ends with an error and makes no file.
The run does that check while it holds the locks folder, and it holds the
folder until it made its chunk folder and bound its control socket. A start
takes a new lock file only while it holds that folder, so no start can take
the lock file between the check and those steps. The run now binds its
control socket before the rendezvous starts, not after.

A wait for the locks folder never takes it after its cap: a take after a
late wake of the runtime lets go at once. The last try of a wait comes at
the cap, not one step before it.
