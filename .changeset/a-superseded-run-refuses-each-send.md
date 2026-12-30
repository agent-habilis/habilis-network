---
default: major
---

# A superseded run refuses each send

A run that a newer run of its member replaced left the network, but its send entries still answered `Ok`: a frame went to a closed topic, or waited in a buffer that nothing flushes. Each send entry now answers with the new `SendError::Superseded { newer_run }`: `send_app`, `broadcast_state_merge`, `deliver`, `deliver_to` and `start_ping_round`. `deliver_in_background` and `deliver_to_in_background` answer `false`. `EventLoopState::refuse_if_superseded` gives the same refusal, for a command of an application that acts as the member.

Breaking changes in the Rust API:

- `ops::start_ping_round` returns `Result<(), SendError>`.
- `ops::broadcast_msg` and `ops::unicast_farewell` are not public any more. They answer nothing, so they cannot refuse, and the goodbye of the run needs them.
