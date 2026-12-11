---
default: minor
---

# Wire format for the tailscale lookup

`LookupOpts` gains `tailscale`, and `Lookup` gains `Tailscale`. The lookup flags set bit `0b1_0000` for it, and the mesh config sets feature bit `0b0100` (`FEATURE_TAILSCALE`, no payload) beside it. The two bits must agree, so one id has one encoding. An older build refuses an id with tailscale with "unsupported mesh feature flags" instead of joining an empty topic. Ids without tailscale keep their bytes. `LookupOpts::decode_from` now refuses an unknown lookup bit instead of dropping it.
