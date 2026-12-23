---
default: patch
---

# A probe of a relay makes 1 request

A member probes each relay of its ladder to find one that answers. The probe also ran the captive portal check of iroh, whose result nothing reads. That was 1 more request to each relay, and 1 warning `probe timed out` in the log for each relay that stays silent. The probe now makes only the request that measures the relay.
