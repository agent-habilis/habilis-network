---
default: minor
---

# The default relays are 3 relays of the project

The default list had 7 relays: 3 of the project and the 4 public ones of n0. It is now `nyc-relay1.agent-habilis.com`, `ams-relay1.agent-habilis.com` and `sfo-relay1.agent-habilis.com`, all 3 direct: no relay of n0 and no relay behind a tunnel. A member that none of them accepts finds the mesh by mDNS or the DHT only, and the relay connection is tried again until one accepts it. A mesh that names its own relays does not change.

A member of an older release can be on a relay that is not in the new list. A member of this release finds it through a member on a shared relay, mDNS or the DHT.

The beacon and the joiner meet on the first relay of the list that answers, `nyc-relay1.agent-habilis.com`. While it is down or full, members of an older release and of this one can fail to find each other, or form 2 groups, until it is back. A browser and a mesh that uses relays only have no mDNS and no DHT to join them.

A custom list that names `nyc-relay2` or `slz-relay1` now starts about 3 s later. They are behind a tunnel, which answers no QUIC address discovery, and they are no longer on the default list, which said so.
