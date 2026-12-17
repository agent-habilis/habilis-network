---
default: patch
---

# A rung probe reads silence only after the probe time

A probe of a private ladder rung that could not dial (no endpoint, or a dial that failed at once) reported "no answer" at once. A member that is not meshed reads the ladder again on every probe report and asks a silent rung again, so it asked in a loop, and while its reclaim window was open it also re-grafted the rendezvous on each pass. A probe now reports silence only once `RENDEZVOUS_PROBE` (1 s) has passed since it was asked, the time that a real silent rung takes.
