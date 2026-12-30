---
default: patch
---

# A send to a relay with a full queue is dropped and counted

The pins of iroh, iroh-gossip and the address lookups move. The socket does not wait for a relay: a send to a relay whose queue is full is dropped and counted, and QUIC sends the data again. A change of the local network ends the wait before the next dial of a relay. A try for a direct path needs a local address, and the first local address starts a try at once.
