---
default: major
---

# File names hold no raw id or nickname

The folder of a mesh is 16 characters of a hash of its whole id, and a file of a member is named by
its nickname only when that name is safe on every file system, else by its readable part and a hash.
On macOS, `Alice` and `alice` no longer share their files. `mesh_prefix` is gone: `FileStem` makes
the names, and `mesh_runtime_dir` and `log_file_path` take it. The folders and file names under the
runtime base change, so stop a running daemon before the upgrade. Old files stay until the base goes.
