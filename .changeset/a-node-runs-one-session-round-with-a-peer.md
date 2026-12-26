---
default: major
---

# A node runs one session round with a peer, for each caller

`net::direct::dial_signal` is gone, and `net::direct::open_session` takes its place. It takes the `SignalAdmission` of the node, the same one that its `WebRtcSignalAcceptor` has. A call that finds a round with the peer waits for its end and takes what it came to, the session or the error, so 2 streams that open to one node at one time both get their data channel.

`net::EndpointError` is `Clone`, and its causes are `Arc` in place of `Box`, because each caller of one round gets the same error.
