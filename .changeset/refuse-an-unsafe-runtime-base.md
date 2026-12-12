---
default: patch
---

# Refuse an unsafe runtime base in the IPC client and the daemon registry

A client (`send`, `active_socket_paths`) and the daemon registry now refuse a runtime base that is a link, a file, a folder of another user, or a folder that group or others can write to (mode `& 0o022`). The daemon already refused a link, a file, and a folder of another user, and tightens a folder that others can open to `0700`; a client cannot repair a base, so it refuses one that group or others can write. `send` returns `IpcError::UnsafeRuntimeBase`. A folder of the user that others can only read (`0755`) is still accepted. Three cases are refused now that were not before: a client run under another user (for example `sudo` with the runtime dir variable set), a base that was made world-writable by hand, and a base that `create_dir_all` made under umask `002` (the default on Fedora and RHEL), which is `0775` until a daemon tightens it to `0700`. A normal daemon start is not affected.
