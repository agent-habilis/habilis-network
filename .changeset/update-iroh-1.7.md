---
default: major
---

# Move to iroh 1.7

`habilis_network::iroh` is now `iroh` 1.7.0 (it was 1.0.3). A crate that shares an endpoint or another `iroh` type with `habilis-network` uses the re-exported `iroh`. The re-exported `iroh_mdns_address_lookup` and `iroh_mainline_address_lookup` move from 0.4.0 to 0.6.1.

`habilis_network::runtime::MdnsHandle` is now a type of `habilis-network`, not an alias of `iroh_mdns_address_lookup::MdnsAddressLookup`, so it does not have the methods of that type.

`RelayChoice::Custom` holds `Vec<url::Url>`, not `Vec<RelayUrl>`, because iroh 1.7 adds a `/` to the path of a `RelayUrl` and the URL is part of the id of a mesh. A caller that builds this value from a `RelayUrl` adds `.into()`. A `RelayUrl` of iroh 1.7 already has the added `/`, so a mesh id built from it differs from one built from the plain text: a caller that wants the same id as before parses the text as a `Url`.

A blob fetch no longer waits for the close of an endpoint that it gave up. A process that exits right after a fetch calls `habilis_network::ops::blob::finish_closes(bound)` first, so that those closes send their close frames.

On the wire, a gossip connection that the relay may not carry closes with code 12 in place of 4, which `iroh-gossip` 0.103 uses for another purpose. An older peer that gets 12 does not know it as a relay refusal and can dial the gossip link again over the relay, and this build reads a 4 of an older peer as an ordinary close.

The mDNS service name is `habilisnetv1`, not the default `irohv1` of iroh, so that the LAN carries no record of other iroh programs to a member. A member of 0.11 and a member of this version do not find each other by mDNS. A mesh with mDNS as its only lookup needs one version on all members. A mesh with a relay or the DHT still links.
