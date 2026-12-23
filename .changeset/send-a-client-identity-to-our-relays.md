---
default: minor
---

# Send a client identity to our own relays

`set_client_identity` sets the identity that the engine sends to the relays of `agent-habilis.com`, as the `User-Agent` of the relay `WebSocket` upgrade (`<name>/<version>`). Call it once at startup, before the first endpoint. A relay of n0, a custom relay and an `http` relay get no identity. Native builds only.

The rule lives in `habilis-network-iroh-webrtc-transport`, beside the relay ladder: `set_client_identity`, `ClientIdentity` (the type that `iroh` re-exports), `with_client_identity` and `endpoint_builder`. `set_client_identity` only stores the identity. An endpoint sends it only if its builder went through `with_client_identity(builder)`, or came from `endpoint_builder(preset)` (`Endpoint::builder(preset)` with it applied). An app that builds its own endpoint must call one of the two on its builder. `habilis-network` re-exports all four.
