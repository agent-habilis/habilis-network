---
default: minor
---

# The default relay ladder is nyc-relay1 only

The default ladder had 7 relays: 3 of the project and the 4 public ones of n0. It is now `nyc-relay1.agent-habilis.com` alone. A default mesh has no fallback relay: a member that this relay refuses, or that cannot reach it, finds the mesh by mDNS or the DHT only. The relay connection is tried again until it is accepted. A mesh that names its own relays does not change.

A member of an older release that is on another relay is found by a member of this release only through a member on `nyc-relay1`, mDNS or the DHT.
