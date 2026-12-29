---
default: patch
---

# A relay connection survives a slow answer to a regular ping

iroh gave each ping to a relay 3 times the last round trip to answer, and at least 500 ms. A short stall of the relay or of the peer closed a good connection, with a `Ping timeout` warning. Only the check after a network change uses that short time now, and a regular ping keeps its whole timeout. A relay connection that is lost soon after it opens is also opened again at once, not after a wait.
