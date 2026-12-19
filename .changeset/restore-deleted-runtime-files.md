---
default: patch
---

# A live daemon makes its lock files, its member key, its run counter and its tracing log again when a cleaner of old temp files deletes them, and it leaves its socket and chunk folder at its end when another process holds its lock

The files of a live daemon under the runtime base, and what keeps each one.
`<state>` is the state file path without its extension.

- `locks/<mesh16>-<nick>.lock`: kept fresh, restored.
- `<state>.key.lock`: kept fresh, restored.
- `<state>.key`: kept fresh, restored.
- `<state>.run`: kept fresh, restored.
- `<state>.run.lock`: kept fresh; safe to lose (only a start uses it).
- `<state>.run.tmp`: safe to lose (it lives only while a start writes).
- `<state>.json`: rewritten each 10 s.
- `<nick>.tracing.log`: rewritten (census lines each 10 s), restored. A
  line checks at most once each 1 s that the path still names the open log.
  If the path names no file, the sink makes the log again at its path. A
  file, a FIFO or a link that another process put at the path gets no
  line, and the sink checks again later. The lines between the delete
  and that check are lost: at most 1 s of lines. The start opens the log
  without a wait and takes only a regular file: a FIFO or a device at the
  path sends the log to stderr. A rotation whose rename to `<log>.1`
  fails keeps the open log and tries again later.
- `<nick>.ipc.sock`: restored while this daemon holds its daemon lock (the
  cleaner skips a socket).
- `<nick>.chunks/` chunk, map and bind files: kept fresh (walk each hour).
- `<nick>.chunks/` empty folders: safe to lose (a write makes them again).
- blob spool files that the ledger names: kept fresh (walk each hour).
- blob spool files of an earlier run: safe to lose.
- `<mesh16>/` mesh folder: safe to lose (a start makes it again).
- `locks/` folder: safe to lose (never empty while its lock file lives).

The loss: the cleaner deletes a file whose times are all 3 days old. After
a sleep of the machine of 3 days or more, the cleaner can run before the
first walk of the chunk folder or the blob spool. It can then delete chunk
files and spool files, and the daemon does not make these files again.
