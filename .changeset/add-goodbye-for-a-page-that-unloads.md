---
default: minor
---

# Add `Mesh.goodbye()` so a page that unloads says goodbye at once

A page cannot wait on a timer in `pagehide`, so `leave()` never sent its `Left` there. `Mesh.goodbye()` (TypeScript) and `MeshPeer.goodbye()` (wasm) send it with no grace and no wait. The call is terminal, safe after `leave()`, and safe to repeat. A page that comes back from the back/forward cache must open a new mesh.

New public API in `habilis-network`: `Node::goodbye_handle`, `GoodbyeHandle` (with `GoodbyeHandle::now`) and `GoodbyeOutcome` (`Queued`, `AlreadyLeaving`). `MeshBackend` gains a `goodbye()` method.

Every shutdown now hands the `Left` to gossip first. The tombstones of the leaver follow it by gossip and then by unicast, in place of the unicast mirror that went before the `Left`.

The `Left` is a race against the end of the page: the browser can end the page about 3 ms after `pagehide`, before the first packet leaves. About 8 in 100 reloads on an idle machine lose it, and the other peers then drop the key at its alive timeout, 90 to 100 seconds after the last frame.
