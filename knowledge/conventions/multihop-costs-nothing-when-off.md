---
type: Convention
title: Multihop costs nothing when it is off
description: Run every part of the multihop machinery only when state.multihop holds a handle, so a mesh without that transport pays nothing.
tags:
  - multihop
  - transport
  - performance
status: draft
generated:
  by: claude-code/2.1.355
  at: "2027-01-02T01:46:25Z"
---

# Convention

Link vectors, their timers and limiters, and the reads of path statistics for a link cost run only when the node uses multihop as a transport.

The test is `state.multihop` in `crates/habilis-network/src/daemon/event_loop.rs`. It holds a handle only when the transports of the mesh include `multihop` and the node has a direct path. The field does not exist without the `multihop` feature, for example on wasm32.

# Why

A mesh that does not use multihop must not wake, send or measure anything for it.

# What to do

- Keep new state and timers behind the handle, and check the handle at the call site. `multihop_on` and `linkstate_due_at` are examples.
- Do not read connection statistics for a link cost from the connections of gossip or of the application.
- Add a test that a mesh without multihop sends nothing and arms no timer for the new part.
