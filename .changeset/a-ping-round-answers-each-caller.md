---
default: patch
---

# A ping round answers each caller

A ping that started while a round was in flight replaced that round, and the caller of the replaced round got no answer. A node that left with a round in flight also gave its caller no answer. A ping now joins the round in flight: it sends no probe, each caller gets the rows of the round, and the round is reported once. When the event loop ends, the round in flight is finalized with the pongs that it has.
