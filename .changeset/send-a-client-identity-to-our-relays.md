---
default: minor
---

# Send a client identity to our own relays

`set_client_identity` sets the identity that the engine sends to the relays of `agent-habilis.com`, as the `User-Agent` of the relay `WebSocket` upgrade (`<name>/<version>`). Call it once at startup, before the first endpoint. A relay of n0, a custom relay and an `http` relay get no identity. Native builds only.

New public API in `habilis-network`: `set_client_identity` and `ClientIdentity` (the type that `iroh` re-exports).
