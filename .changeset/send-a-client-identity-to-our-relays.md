---
default: minor
---

# Send the app and the engine version to our own relays

`set_client_identity` sets the name and the version of the app. Call it once at startup, before the first endpoint. The engine adds its own version and sends both to the relays of `agent-habilis.com`, as the auth token of the relay connection: `agent-gossip/0.21.0 habilis-network/0.9.5`. A browser sends it too. A relay of n0, a custom relay and an `http` relay get nothing. A dial to the relay of a peer that is not in the relay map of the endpoint carries no token.

New public API in `habilis-network` and `habilis-network-iroh-webrtc-transport`: `set_client_identity`, `ClientIdentity` and `InvalidClientIdentity`. `habilis-network-iroh-webrtc-transport` also has `with_client_identity`, for an app that builds its own relay map.
