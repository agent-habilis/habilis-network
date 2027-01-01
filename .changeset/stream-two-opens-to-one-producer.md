---
default: patch
---

# Two opens to one producer no longer cut each other

A stream node that opens two streams of one producer at the same time, or close behind each other, now makes one data channel: the second open waits for the first and uses its session. Before, one open failed with "already negotiating", or the second one cut the reader of the first. `habilis_network::net::direct` has `SessionDialer` in place of `dial_signal`.
