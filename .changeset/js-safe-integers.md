---
default: major
---

# Every JSON integer that crosses the wire or the API is a plain JavaScript number

An integer in JSON that is above 2^53 - 1 (`Number.MAX_SAFE_INTEGER`) loses its low bits in `JSON.parse`. Every integer that the engine writes or reads as JSON, between peers and to JavaScript, is now at most that bound: a counter stops or saturates at the bound, a hash that names something is masked to 53 bits, and a reader refuses a value above it. Honest values keep their bytes. The types are `habilis_network_util::js_number::{JsUint, JsInt}` (`protocol::js_number` re-exports them).

Breaking, in the Rust API:

- `habilis-network-netplay`: `StateCell::checksum()` returns `Option<u64>` (the low 53 bits of the checksum that the game saved, which may still be a `u128`). `Event::Desync` and `RollbackError::ChecksumMismatch` carry `u64` where they carried `u128`, so a game that matches the old fields stops compiling. A game whose checksum keeps its state in the high half must mix the halves before it saves. `Epoch::new` saturates, and `SessionId::new` masks, at 2^53 - 1. The netplay tags are `rb_input_2` and `rb_lobby_2` (`ROLLBACK_TAG`, `LOBBY_TAG`): builds with the old tags ignore each other's frames.
- The engine refuses an integer above the bound in the data that an app hands it (the shared state, a merge document).
- A reader refuses what an older build wrote above the bound: a slice version, a digest row version, index and total, a message timestamp, a link-vector `seq`, an ad count, a proof run. Mixed builds that exchange such a value split on it.

Breaking, in the API that JavaScript reads: the counters of the roster, the topology, the syncing list, the membership events, the capability and the state file saturate at the bound; `JoinOptions.max_connections` above it is refused; a daemon record whose process start is above it is not written and reads as no record.

Breaking, in the TypeScript packages: the `fork` event type is removed from `MeshEvent` (no engine code sends it), `parseSafeJson` reads a document and refuses an unsafe integer, and `mesh.state.merge` rejects a patch with an unsafe integer before it is sent.

The fields that JavaScript reads are `JsUint` (`util::js_number`) and no longer `u64` or `usize` with a serde attribute: `RosterEntry.last_seen_secs_ago` (an `Option`), `RosterSnapshot.count`, `Syncing.have` and `of`, `MembershipEvent::Quiet.last_seen_secs_ago`, `NetworkCapability.preferred_relay_latency_ms` (an `Option`), `TopologyGraph.turned_back`, `no_next_hop` and `hop_limit`, the five counts of `TopologySnapshot`, `DaemonRecord.start` (and `DaemonRecord::new`), and `JoinOptions.max_connections`. A caller reads one with `get()` or `to_usize()` and builds one with `JsUint::saturating`, `saturating_usize` or `new`.
