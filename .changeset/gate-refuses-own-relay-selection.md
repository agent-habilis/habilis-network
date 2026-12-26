---
default: patch
---

# The payload gate refuses a connection that selected its relay path

With the relay lookup only, the gate admitted a connection that had an open direct path when another connection of the same remote read a direct path as selected. That rule is for a connection that selected no path of its own. It also admitted a connection whose own selection was the relay: each connection reads the selection on its own path events, so for a moment after a direct path goes the two disagree, and a send in that moment rode the relay. The gate now refuses a connection that selected its relay path, whatever the other connections read.
