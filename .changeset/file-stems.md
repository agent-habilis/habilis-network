---
default: major
---

# File names hold no raw id or nickname

The folder of a mesh is 16 characters of a hash of its whole id, and a file of a member is named by
its nickname only when that name is safe on every file system, else by its readable part and a hash.
On macOS, `Alice` and `alice` no longer share their files. `mesh_prefix` is gone: `FileStem` makes
the names, and `mesh_runtime_dir` and `log_file_path` take it. The files of an older release are not
read, and they stay until the runtime base goes.
