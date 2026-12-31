---
default: minor
---

# An application can add fields to the state file while its node runs

`EventLoopState::set_discovery` (with the `host` feature) adds fields to what the state file of
the run publishes. `NodeDriver::init_state_file` gives only what the application knows at the
start.
