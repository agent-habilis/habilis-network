---
default: minor
---

# The default relays are 3 relays of the project

The default list had 7 relays: 3 of the project and the 4 public ones of n0. It is now `nyc-relay1.agent-habilis.com`, `ams-relay1.agent-habilis.com` and `sfo-relay1.agent-habilis.com`, all 3 direct: no relay of n0 and no relay behind a tunnel. A member that none of them accepts finds the mesh by mDNS or the DHT only, and the relay connection is tried again until one accepts it. A mesh that names its own relays does not change.

A member of an older release can be on a relay that is not in the new list. A member of this release finds it through a member on a shared relay, mDNS or the DHT.
