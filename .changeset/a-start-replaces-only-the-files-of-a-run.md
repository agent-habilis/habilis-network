---
default: major
---

# A start replaces only the files of a run

A start takes a state path only if each file that its run will write or remove there is absent, empty, or was written by an earlier run. If not, the start fails before its first write, the error names the file, and the file stays as it is. A state path with the name of a companion file (`.key`, `.key.lock`, `.run`, `.run.lock`, `.run.tmp`) is refused. `SetupError::ForeignFile` carries the refused file. `runtime::state_file::check_state_path`, `check_state_file` and `check_own_file` give an app the same checks for the files at and beside the state path.
