---
default: patch
---

# A datagram for a relay connection that just closed for idleness is sent, not dropped

iroh closes a connection to a relay that is not the home relay after 60 s without traffic. A datagram sent in that moment was lost, with a warning. It now opens the connection again. A relay handshake that the peer abandons is a debug line in the relay server, not a warning.
