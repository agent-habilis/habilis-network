---
default: patch
---

# A start refuses with `SetupError::DaemonRuns` while a daemon of its nickname answers on its control socket or holds its daemon lock, and `runtime::ipc::daemon_answers` asks only whether a daemon answers on the control socket

`setup_mesh` gives `Err(SetupError::DaemonRuns { mesh, nickname, holder })`.
It checks the control socket first, then it takes the daemon lock before
the member key, the endpoint and any file of the member. Once it holds the
locks folder, it checks the control socket again, before it takes the lock:
a run can bind its socket while the start waits for the folder. The run
holds that lock until it ends.

The drop of the daemon lock cuts the record in the lock file: a setup that
fails after it took the lock, and a run that ends, leave no record that
names a live process. A daemon that dies leaves its record, which names a
process that is gone.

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
the old file, and the wait goes on with the file at the path. If the path
names no file, the wait ends only when the record in the file that it holds
names no live process: it looks at the path again each 20 ms until then.

A run checks that the path of its lock file still names the file that setup
locked, before it makes a shared file. If a cleaner deleted the lock file
between the setup and the run, the run ends with an error and makes no file.
The error is `DaemonRuns` only when a process holds the lock of the file at
the path; else it says that no daemon holds it, and the caller sets up the
mesh again.
The run does that check while it holds the locks folder, and it holds the
folder until it made its chunk folder and bound its control socket. A start
takes a new lock file only while it holds that folder, so no start can take
the lock file between the check and those steps. The run now binds its
control socket before the rendezvous starts, not after. A quit (a signal or
a leave) that comes while the run waits for the locks folder ends the run at
once: it closes the endpoints of its setup and gives no error.

A wait for the locks folder never takes it after its cap: a take after a
late wake of the runtime lets go at once. The last try of a wait comes at
the cap, not one step before it.
