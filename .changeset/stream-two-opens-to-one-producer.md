---
default: major
---

# Two opens to one producer no longer cut each other

A stream node that opens two streams of one producer at the same time, or close behind each other, now makes one data channel: the second open waits for the first and takes its result. Before, one open failed with "already negotiating", or the second one cut the reader of the first. This is a breaking change of the Rust API: `habilis_network::net::direct::dial_signal` is no longer public. Use `SessionDialer::ensure_session`.
