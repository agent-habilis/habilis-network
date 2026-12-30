---
default: patch
---

# A network change the system does not report is still seen

The route monitor of iroh now reads the state of the network again when the system could have lost a report. Two warnings of normal cases are gone: a dial that times out stays at `debug` until a node was alone for more than 60 s, and a relay packet of a closed endpoint is logged at `debug`.
