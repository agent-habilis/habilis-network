## 0.9.0 (2026-12-18)

### Breaking Changes

#### Every JSON integer that crosses the wire or the API is a plain JavaScript number

An integer in JSON above 2^53 - 1 (`Number.MAX_SAFE_INTEGER`) loses its low bits in `JSON.parse`. Every integer that the engine writes or reads as JSON, between peers and to JavaScript, is now at most that bound. The types are `habilis_network_util::js_number::{JsUint, JsInt}` (re-exported as `protocol::js_number`): a counter stops or saturates at the bound, a hash that names something is masked to 53 bits, and a reader refuses a value above it. Honest values keep their bytes.

Breaking, in the Rust API:

- `habilis-network-netplay`: `StateCell::checksum()` returns `Option<JsUint>` (was `Option<u128>`); `save` still takes `Option<u128>`, folds its two 64-bit halves and keeps the low 53 bits. `Event::Desync` and `RollbackError::ChecksumMismatch` carry `JsUint` (were `u128`). `Epoch::new` saturates, and `SessionId::new` masks, at 2^53 - 1. The tags are `rb_input_2` and `rb_lobby_2` (`ROLLBACK_TAG`, `LOBBY_TAG`): builds with the old tags ignore each other's frames.
- `habilis-network-protocol`: `IdentityProof.run` and the `run` of `Identity::prove` are `JsUint`; `Ad.peers`, `Listing.peers` and `MessageKind::SlicePageRequest { index }` are `JsUint` (were `usize`).
- `habilis-network-iroh-multihop-transport`: `LinkVector::signed` takes the `seq` as a `JsUint`.
- `habilis-network-doc`: a slice value that holds an integer token beyond 2^53 - 1 is refused, `SliceError::UnsafeInteger` at a local write and malformed at ingest. Floats pass.
- `habilis-network`: the fields that JavaScript reads are `JsUint`: `RosterEntry.last_seen_secs_ago`, `RosterSnapshot.count`, `Syncing.have` and `of`, `MembershipEvent::Quiet.last_seen_secs_ago`, `NetworkCapability.preferred_relay_latency_ms`, `TopologyGraph.turned_back`, `no_next_hop` and `hop_limit`, the five counts of `TopologySnapshot`, `DaemonRecord.start` (and `DaemonRecord::new`), and `JoinOptions.max_connections`. Counts saturate at the bound; `JoinOptions.max_connections` above it is refused; a daemon record whose process start is above it is not written.
- A reader refuses what an older build could write above the bound: a slice version, a digest row version, index and total, a message timestamp, a link-vector `seq`, an ad count, a proof run. Builds that exchange such a value split on it; no honest build writes one.

Breaking, in the TypeScript packages: the `fork` event type is removed from `MeshEvent` (no engine code sends it). `parseSafeJson` checks the engine's fields where JavaScript reads engine JSON, and `mesh.state.merge` rejects a patch with an integer that would reach the engine above the bound, before it is sent.

### Fixes

#### Two bugs found by the golden vectors: an unjoinable mesh id, and two texts for one identity proof

`Mesh::try_new` and `Mesh::for_topic` built a mesh from a config that `validate` refuses (mDNS on, the relay lookup off, the relay carrying payload), and its id did not parse back: both refuse such a config now. `IdentityProof::decode` read `+5`, `05` and `005` as the run 5, and capitals in the key or the signature: one proof had several texts, and decode now gives the proof only when the text is the one that encode makes of it.

## 0.8.6 (2026-12-18)

### Fixes

#### A peer that is gone for good is not dialed any more

A peer that ended without a goodbye (a crash, a kill, a host that went away) was dialed for ever at its last address. The fill of the active view and the probes dialed it while this node held a link, and the re-bridge of the known endpoints dialed it on every heal tick while the node held none. The operating system can give that port to another program, which then gets the dials. Once such a peer is quiet for more than the quiet TTL (1 hour), the fill, the probes and the re-bridge stop dialing it, and an idle `WebRTC` session to it is detached. It keeps its dial hint, so it is reached again when it comes back. The known endpoints keep only endpoints that are linked or that a peer or a quiet key uses, which also drops the endpoint of a ghost or of a late `PeerInfo` of a gone key. The cost: a node with no link for more than the quiet TTL comes back only through the rendezvous. A peer that left with a goodbye was already forgotten at once.

## 0.8.5 (2026-12-18)

### Features

- Move the toolchain to nightly-2026-08-21 (the nightly of Kani 0.68) and the MSRV to 1.100

## 0.8.4 (2026-12-17)

### Fixes

#### A start that ends before its loop closes the probes of its setup

A start that the daemon lock refuses, that has no quit channel, or whose chunk store does not open, now stops the relay ladder walk of its setup and waits for the closes of the endpoints that read the busy rungs, at the same time as it closes its own endpoints, as the end of a run does. Before, it left those closes to tasks that nobody waited for, so a process that ended right after could cut one off, and iroh could log "Endpoint dropped without calling `Endpoint::close`". A start whose chunk store does not open also closes its own endpoints now, where before it dropped them open. Every close keeps its bound.

## 0.8.3 (2026-12-17)

### Fixes

#### A rung probe reads silence only after the probe time

A probe of a private ladder rung that could not dial (no endpoint, or a dial that failed at once) reported "no answer" at once. A member that is not meshed reads the ladder again on every probe report and asks a silent rung again, so it asked in a loop, and while its reclaim window was open it also re-grafted the rendezvous on each pass. A probe now reports silence only once `RENDEZVOUS_PROBE` (1 s) has passed since it was asked, the time that a real silent rung takes.

## 0.8.2 (2026-12-17)

### Fixes

#### The Node loader of habilis-network-ffi reads C strings

On Node, `habilis-network-ffi` read every C string from the library (the mesh id, name and nickname, the version, the last error) with `koffi.decode(pointer, 'char *')`, which reads a pointer stored at the string's address and follows it. Every `create` and `join` on Node ended the process with an access violation (SIGSEGV on macOS). It now reads the NUL-terminated string at the address with `koffi.decode(pointer, 'char', -1)`. Bun and Deno are not affected.

## 0.8.1 (2026-12-17)

### Fixes

#### The daemon lock is released explicitly

The lock of the one live daemon of a nickname on a mesh now unlocks when the daemon drops it, and does not rely on closing the file. A copy of the descriptor that a child process holds between fork and exec no longer keeps the lock after the daemon ends, so a restart of the same nickname in that moment is no longer refused as "another daemon already runs". A daemon that is killed, or that ends with `process::exit`, runs no drop, so a child in that gap can still hold the lock for a moment.

## 0.8.0 (2026-12-17)

### Breaking Changes

#### Multihop: measured link costs, and link vectors that go out when a link goes

A multihop link now costs the floor of its node plus what its writer measured on it: the round trip of the selected direct path, raised by its loss. `MultihopHandle::link_costs` gives the costs, and `CostRefresh` says whether the link-state tick measures again or a vector between two ticks keeps the costs that went out. The floors are `NATIVE_LINK_FLOOR` (5), `NATIVE_LINK_MAX` (1 000) and `BROWSER_LINK_FLOOR` (10 000), in place of `DEFAULT_LINK_COST` and `BROWSER_HOP_FACTOR`, which are removed.

A node sends its link vector at once, at most one per second, when a gossip link goes, an underlay session ends, or a hop becomes stuck, and not only at the next 15 s tick. The link-state tick runs only on a node with a multihop handle. `TopologyGraph` names the stuck hops, and `WebRtcHandle::session_ended` rings when a live session ends.

### Fixes

#### An invite keeps its whole ttl

The expiry of an invite is the first whole second at least its ttl after the mint. It was the whole second of the mint plus the ttl in whole seconds, so an invite minted late in a second lost up to a second of its ttl, and a one-second invite could expire a millisecond after it was minted.

## 0.7.5 (2026-12-16)

### Fixes

#### The member key lock is released explicitly

The lock of the member key of a state file now unlocks when its last holder drops, and does not rely on closing the file. A copy of the descriptor that a child process holds between fork and exec no longer keeps the lock after the daemon drops it, so a restart on the same state file in that moment is no longer refused as "another daemon still runs". This fixes 3 flaky `daemon::setup` tests. A daemon that is killed, or that ends with `process::exit`, runs no drop, so a child in that gap can still hold the lock for a moment.

## 0.7.4 (2026-12-16)

### Fixes

#### Remove dependencies that no code uses

18 dependency entries that no source file of their crate names are removed: `web-time`, `argon2`, `chacha20poly1305`, `insta` and `divan` from `habilis-network`; `anyhow` from `habilis-network-chunks`, `-stream`, `-wasm` and `-bench-wasm`; `chacha20poly1305`, `proptest` and `insta` from `habilis-network-doc`; `serde_json`, `anyhow`, `proptest` and `insta` from `habilis-network-logging`; `tracing` from `habilis-network-stream`; and `n0-error` from the tests of `habilis-network-iroh-webrtc-transport`. `Cargo.lock` drops 5 packages that only `divan` pulled in. No code changes, and no public item, feature or re-export changes: none of the 18 was optional or named in a feature, and `habilis-network` still re-exports `x25519_dalek`.

## 0.7.3 (2026-12-14)

### Fixes

#### FreeGuard releases its registry lock explicitly

`FreeGuard` now unlocks its registry lock when it drops, and does not rely on closing the file. A copy of the descriptor that a child process holds between spawn and exec no longer keeps the lock after the guard is gone. This fixes a flaky registry test.

## 0.7.2 (2026-12-14)

### Fixes

#### Register the signal handlers before the state file is written

A daemon that got SIGTERM, SIGHUP or SIGINT while it started, after it wrote its state file and before its handlers were in, ended with the default action and left the state file of a dead process behind. The handlers are now registered before the state file exists, so a signal at any point after that takes the graceful shutdown, which removes the file. A handler that the operating system refuses to register is now an error of the start, not a daemon that ignores that signal.

## 0.7.1 (2026-12-12)

### Fixes

#### Refuse an unsafe runtime base in the IPC client and the daemon registry

A client (`send`, `active_socket_paths`) and the daemon registry now refuse a runtime base that is a link, a file, a folder of another user, or a folder that group or others can write to (mode `& 0o022`). The daemon already refused a link, a file, and a folder of another user, and tightens a folder that others can open to `0700`; a client cannot repair a base, so it refuses one that group or others can write. `send` returns `IpcError::UnsafeRuntimeBase`. A folder of the user that others can only read (`0755`) is still accepted. Three cases are refused now that were not before: a client run under another user (for example `sudo` with the runtime dir variable set), a base that was made world-writable by hand, and a base that `create_dir_all` made under umask `002` (the default on Fedora and RHEL), which is `0775` until a daemon tightens it to `0700`. A normal daemon start is not affected.

## 0.7.0 (2026-12-11)

### Breaking Changes

#### Remove the gossip transport

Multihop reaches a peer with no direct path, at a lower cost to the mesh than frames that every member of the gossip topic carries. The `gossip` transport, its crate and its rung are gone, and a mesh id that has the gossip bit set is now refused as an unknown transport.

## 0.6.1 (2026-12-05)

### Features

#### Add automated tag and GitHub Release workflow

Releases are now declared by markdown change files under `.changeset/` and cut automatically on merge to `main` via `knope`, bumping the workspace version, updating `CHANGELOG.md` and all workspace/example `Cargo.lock` files, and creating the `v<version>` tag and GitHub Release.
