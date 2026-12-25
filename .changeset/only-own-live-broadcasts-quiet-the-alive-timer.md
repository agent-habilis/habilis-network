---
default: major
---

# Only own live broadcasts quiet the alive timer

Only an undirected broadcast of a live kind that the node signed (an undirected application frame, `Alive`, `Joined`, or `Ping`) quiets its alive timer; an idle node sends `Alive` each 30 s.

Breaking changes in the Rust API:

- `NodeDriver::handle_session` and `NodeDriver::handle_ipc` return `()` instead of `bool`.
