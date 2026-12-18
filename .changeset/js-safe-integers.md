---
default: major
---

# Every JSON integer that crosses the wire or the API is a plain JavaScript number

An integer in JSON above 2^53 - 1 (`Number.MAX_SAFE_INTEGER`) loses its low bits in `JSON.parse`. Every integer that the engine writes or reads as JSON, between peers and to JavaScript, is now at most that bound. The types are `habilis_network_util::js_number::{JsUint, JsInt}` (re-exported as `protocol::js_number`): a counter stops or saturates at the bound, a hash that names something is masked to 53 bits, and a reader refuses a value above it. Honest values keep their bytes.

Breaking, in the Rust API:

- `habilis-network-netplay`: `StateCell::checksum()` returns `Option<JsUint>` (was `Option<u128>`); `save` still takes `Option<u128>`, folds its two 64-bit halves and keeps the low 53 bits. `Event::Desync` and `RollbackError::ChecksumMismatch` carry `JsUint` (were `u128`). `Epoch::new` saturates, and `SessionId::new` masks, at 2^53 - 1. The tags are `rb_input_2` and `rb_lobby_2` (`ROLLBACK_TAG`, `LOBBY_TAG`): builds with the old tags ignore each other's frames.
- `habilis-network-protocol`: `IdentityProof.run` and the `run` of `Identity::prove` are `JsUint`; `Ad.peers`, `Listing.peers` and `MessageKind::SlicePageRequest { index }` are `JsUint` (were `usize`).
- `habilis-network-iroh-multihop-transport`: `LinkVector::signed` takes the `seq` as a `JsUint`.
- `habilis-network-doc`: a slice value that holds an integer token beyond 2^53 - 1 is refused, `SliceError::UnsafeInteger` at a local write and malformed at ingest. Floats pass.
- `habilis-network`: the fields that JavaScript reads are `JsUint`: `RosterEntry.last_seen_secs_ago`, `RosterSnapshot.count`, `Syncing.have` and `of`, `MembershipEvent::Quiet.last_seen_secs_ago`, `NetworkCapability.preferred_relay_latency_ms`, `TopologyGraph.turned_back`, `no_next_hop` and `hop_limit`, the five counts of `TopologySnapshot`, `DaemonRecord.start` (and `DaemonRecord::new`), and `JoinOptions.max_connections`. Counts saturate at the bound; `JoinOptions.max_connections` above it is refused; a daemon record whose process start is above it is not written.
- A reader refuses what an older build could write above the bound: a slice version, a digest row version, index and total, a message timestamp, a link-vector `seq`, an ad count, a proof run. Builds that exchange such a value split on it; no honest build writes one.

Breaking, in the TypeScript packages: the `fork` event type is removed from `MeshEvent` (no engine code sends it). `parseSafeJson` checks the engine's fields where JavaScript reads engine JSON, and `mesh.state.merge` rejects a patch with an integer that would reach the engine above the bound, before it is sent.
