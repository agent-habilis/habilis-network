---
default: patch
---

# A live daemon makes its lock files, its member key and its run counter again when a cleaner of old temp files deletes them, and it leaves its socket and chunk folder at its end when a twin holds its lock

The files of a live daemon under the runtime base, and what keeps each one.
`<state>` is the state file path without its extension.

- `locks/<mesh16>-<nick>.lock`: kept fresh, restored.
- `<state>.key.lock`: kept fresh, restored.
- `<state>.key`: kept fresh, restored.
- `<state>.run`: kept fresh, restored.
- `<state>.run.lock`: kept fresh; safe to lose (only a start uses it).
- `<state>.run.tmp`: safe to lose (it lives only while a start writes).
- `<state>.json`: rewritten each 10 s.
- `<nick>.tracing.log`: rewritten (census lines each 10 s).
- `<nick>.ipc.sock`: restored (the cleaner skips a socket).
- `<nick>.chunks/` chunk, map and bind files: kept fresh (walk each hour).
- `<nick>.chunks/` empty folders: safe to lose (a write makes them again).
- blob spool files that the ledger names: kept fresh (walk each hour).
- blob spool files of an earlier run: safe to lose.
- `<mesh16>/` mesh folder: safe to lose (a start makes it again).
- `locks/` folder: safe to lose (never empty while its lock file lives).
