---
default: major
---

# Two opens to one producer no longer cut each other

A stream node that opens two streams of one producer at the same time, or close behind each other, now makes one data channel: the second open waits for the first and takes its result. Before, one open failed with "already negotiating", or the second one cut the reader of the first. This is a breaking change of the Rust API: `habilis_network::net::direct::dial_signal` is no longer public. Use `SessionDialer::ensure_session`.

Closing a stream node now ends its data channels: it stops the offers and the answers that still run, and detaches every session; the task that drove a session stops within 1 s. Before, an offer that a dropped `open` left behind, and every attached session, stayed after `StreamNode::close`. A call that waits for an offer while the node closes gets an error. `SessionDialer::close` is new.
