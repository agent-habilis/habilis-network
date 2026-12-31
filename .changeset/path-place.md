---
default: major
---

# The topology snapshot says where the far end of a path is

Breaking: `PeerLink::paths` is now a `Vec<PeerLinkPath>`, and each entry of `paths` in the JSON
is an object, not a label.

Each entry of the `paths` of a peer is an object with `path`, `rtt_ms` and `place`: `local` (this computer),
`network` (a link-local address, or one in the subnet of an own interface) or `internet`.
The relay is always `internet`. A route through other members has no place, and a browser
names no place for a direct path. The address itself is in no output. A VPN that gives an
interface a single address (a /32) reads `internet`, and a VPN or a carrier that gives it a
wide subnet reads `network` for every address in that subnet.
