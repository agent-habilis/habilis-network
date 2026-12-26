---
default: major
---

# The close of the router has 1 time limit

The close of the router had a time limit that a program could change, and only the tests of the engine changed it. It is now the constant `ROUTER_SHUTDOWN`, and the limit of the whole leave is the constant `NODE_LEAVE`. A node behaves as before.

Breaking changes in the Rust API of `habilis-network-util`:

- `Tuning::router_shutdown`, the field and its setter, is gone.
- `tuning::router_shutdown()` is gone. Use `tuning::ROUTER_SHUTDOWN`.
- `tuning::node_leave()` is gone. Use `tuning::NODE_LEAVE`.
- `tuning::ROUTER_SHUTDOWN_LOADED` is gone, with no replacement.
