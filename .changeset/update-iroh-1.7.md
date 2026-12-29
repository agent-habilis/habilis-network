---
default: major
---

# Move to iroh 1.7

`habilis_network::iroh` is now `iroh` 1.7.0 (it was 1.0.3), and gossip is `iroh-gossip` 0.103.0. A crate that shares an endpoint or another `iroh` type with `habilis-network` uses the re-exported `iroh`.

`RelayChoice::Custom` holds `Vec<url::Url>`, not `Vec<RelayUrl>`, because iroh 1.7 adds a `/` to the path of a `RelayUrl` and the URL is part of the id of a mesh. A caller that builds this value from a `RelayUrl` adds `.into()`.

A blob fetch no longer waits for the close of an endpoint that it gave up. A process that exits right after a fetch calls `habilis_network::ops::blob::finish_closes(bound)` first, so that those closes send their close frames.

On the wire, a gossip connection that the relay may not carry closes with code 12 in place of 4, which `iroh-gossip` 0.103 uses for another purpose. An older peer that gets 12 does not know it as a relay refusal and can dial the gossip link again over the relay, and this build reads a 4 of an older peer as an ordinary close.
