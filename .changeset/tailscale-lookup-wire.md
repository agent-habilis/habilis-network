---
default: minor
---

# Wire format for the tailscale lookup

`LookupOpts` gains `tailscale`, and `Lookup` gains `Tailscale`. The lookup flags set bit `0b1_0000` for it, and the mesh config sets feature bit `0b0100` (`FEATURE_TAILSCALE`, no payload) beside it. The two bits must agree, so one id has one encoding. An older build refuses a mesh id with tailscale with "unsupported mesh feature flags" instead of joining an empty topic. Ids without tailscale keep their bytes. `LookupOpts::decode_from` now refuses an unknown lookup bit instead of dropping it.

Breaking before 1.0: `A2aTicket`, `BlobTicket` and `StreamHash` carry `LookupOpts` on its own, with no feature byte. An older consumer drops bit `0b1_0000` of a ticket and reads a tailscale-only ticket as loopback. Upgrade both sides of a ticket together.

`AdvertiseRequiresReachable` is now an enum (`Loopback`, `TailnetOnly`). It was already `#[non_exhaustive]`, so no caller breaks. `validate_advertise` refuses a mesh whose only lookup is tailscale in the public directory `global`.

`setup_mesh` refuses a mesh with the tailscale lookup, with `SetupError::Config` and "the tailscale lookup is not implemented yet", until the lookup lands. `StreamNode::bind`, `StreamNode::bind_for` and the blob `fetch` refuse it with the same text.
