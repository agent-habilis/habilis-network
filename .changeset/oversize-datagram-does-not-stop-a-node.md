---
default: patch
---

# A large UDP datagram does not stop a node on macOS

One UDP datagram of more than 1472 bytes on the port of a node stopped its event loop on macOS. The receive loop of `noq-udp` 1.1.0 did not end after a datagram that did not fit its buffer, until the next datagram of a normal size arrived on the same socket. Any host that reached the port could send one, with no key. `noq-udp` is now 1.4.1, which drops such a datagram.
