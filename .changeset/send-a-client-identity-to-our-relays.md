---
default: minor
---

# Send a client identity to our own relays

`set_client_identity` sets the identity that the engine sends to the relays of `agent-habilis.com`, as the `User-Agent` of the relay `WebSocket` upgrade (`<name>/<version>`). Call it once at startup, before the first endpoint. A relay of n0, a custom relay and an `http` relay get no identity. Native builds only.

The rule lives in `habilis-network-iroh-webrtc-transport`, beside the relay ladder, so an app that builds its own endpoint takes the same rule: `set_client_identity`, `ClientIdentity` (the type that `iroh` re-exports) and `endpoint_builder` (the `Minimal` endpoint builder that sends the identity). `habilis-network` re-exports `set_client_identity` and `ClientIdentity`.
