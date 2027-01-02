## 0.16.0 (2027-01-02)

### Breaking Changes

#### Ids and tickets are URL-safe Base64, not Base58

A mesh id, an invite, a blob ticket, a stream hash and the seal key of a `PeerInfo` are written in
the URL-safe Base64 alphabet with no padding. The checksum stays. An id or a ticket starts with `A`,
so a command line never reads it as a flag. A Base58 id is not read: make a new one. The text of a
mesh id is signed in each message and invite, so the wire version is `19.0`: a member of another
version says "unsupported protocol version".
The `base58check` module is `base64check`, and `Base58Error` is `Base64Error`.

#### File names hold no raw id or nickname

The folder of a mesh is 16 characters of a hash of its whole id, and a file of a member is named by
its nickname only when that name is safe on every file system, else by its readable part and a hash.
On macOS, `Alice` and `alice` no longer share their files. `mesh_prefix` is gone: `FileStem` makes
the names, and `mesh_runtime_dir` and `log_file_path` take it. The folders and file names under the
runtime base change, so stop a running daemon before the upgrade. Old files stay until the base goes.

#### Sealed bodies are Base64, not Base58

Seal and open took time with the square of the length of the body, because the sealed bytes were
Base58: about 2 minutes for a directed body of 200 KB, on the 1 thread of a daemon. The fields of a
directed envelope and the `d` of a sealed `state` or `meta` body are now URL-safe Base64 with no
padding, and the envelope version is `x25519-chacha20poly1305/2`. `seal_error::base58_bound` is gone:
`base64url::encoded_len` gives the length of a text. A build of the old version and one of this version
do not read the sealed bodies of each other: update all members of a mesh.

## 0.15.0 (2027-01-01)

### Breaking Changes

#### The topology snapshot says where the far end of a path is

Breaking: `PeerLink::paths` is now a `Vec<PeerLinkPath>`, and each entry of `paths` in the JSON
is an object, not a label.

Each entry of the `paths` of a peer is an object with `path`, `rtt_ms` and `place`: `local` (this computer),
`network` (a link-local address, or one in the subnet of an own interface) or `internet`.
The relay is always `internet`. A route through other members has no place, and a browser
names no place for a direct path. The address itself is in no output. A VPN that gives an
interface a single address (a /32) reads `internet`, and a VPN or a carrier that gives it a
wide subnet reads `network` for every address in that subnet.

## 0.14.0 (2026-12-31)

### Breaking Changes

#### Observer members, and every open path of a link

A node can join as an observer: it carries the mesh as any member does, sends
and answers directed requests, and writes nothing in the application. The other
members name it as an observer in their roster. A link of the topology snapshot
names the author key of its peer, every path kind that is open to it, and the
round trip.

Breaking: `MeshSender::broadcast` now returns `Result<(), SendError>`, and it
fails with `SendError::Observer` for an observer.

#### A peer with an open connection has a path

Breaking: the path label `unknown` is gone. `peer_path` and the `path` of a
topology snapshot link are absent (`null` in JSON) only when no connection to the
peer is open. Both read the same open connections, so they agree, and a peer that
only gossips has a path as soon as it is a neighbor.

A peer that is `pinned` could read `multihop` while its frames went over `udp`.
The `path` of a link is now what frames take: a pinned peer that opened a
connection to this node may read `udp`, with no `via`.

#### The direct connection is named `udp`

Breaking: the path label `ip` is now `udp`, the name the mesh transport option
already has. It changes in the topology snapshot, in the `path` of `peers`, in
`PathLabel`, `PathKind` and `Rung`, in the test hooks (`block_udp_to`,
`cut_udp_to`) and in the census log fields (`idle_net_recv_udp`,
`net_udp_added`). Mesh ids do not change.

## 0.13.1 (2026-12-31)

### Fixes

#### A gossip link that a node dials carries nothing over the relay

On a mesh whose relay is for lookup only, the end that dialed a gossip link gave
it to the gossip layer at once, and gossip frames could cross the relay until the
link was closed 15 s later. The dial now waits for a direct path, as the end that
accepts does.

## 0.13.0 (2026-12-30)

### Breaking Changes

#### A directory reports the listing that its cap removes

A directory holds at most 256 listings. When a new mesh pushed out the stalest one, no change said so, and the list of a reader grew past the cap. `Listings::note` now returns an iterator of changes in place of an `Option`, and `ListingChange` has a `Lost` variant for the listing that went.

A caller changes 2 things. Loop over the result of `note` (`for change in listings.note(body, now)`), where it matched on `Some(change)` before. Handle `ListingChange::Lost(mesh)` as a listing that ended, the same as an id that `expire` returns.

### Fixes

#### A multihop cell with bytes after it is refused

A node took a multihop frame that held more bytes than its cell, and ignored the rest. The frame of a cell now holds the cell and nothing else: after a frame that holds other bytes, the node stops the stream of that neighbor, and the neighbor opens a new connection for its next cell. No released writer adds bytes, so members of different releases still understand each other.

#### Messages through a third member arrive again after a path fault

A node could stop taking the cells of a neighbor while the neighbor saw a direct path and kept sending. Messages through a third member were then lost for the life of that connection. After at least 5 s of refused cells the node now closes such a connection, and the neighbor opens a new one, which gives the messages another chance to arrive. There is no new wire, so members of different releases still understand each other. The repair is on the side that receives.

#### The early probe after a close waits for every old beacon

A node probes the rendezvous early, right after it closed a beacon. When it closed 2 in a row, that probe started after the second close only, and could read the id as held by the first. A quit did not wait for each close either. The early probe and a quit now wait for all of them, also for a beacon that a re-home closed, a dead one, and one that was bound too late. A probe on a timer can still start while a close is pending. The node also no longer stops its event loop for a close when it claims the rendezvous again.

#### A token with a relay URL in another spelling is refused

A blob ticket or a stream hash with a custom relay had more than 1 text: `https://relay.example` and `https://relay.example/` decoded to the same ticket. Such a token is now refused: only the text that a writer makes decodes, as for a mesh id. No released writer makes another text.

#### A node no longer offers a rung that it released or that answered as another mesh

A node of a mesh with no relay could offer a port of the ladder as its own for some seconds after it released that port, when a check from before the release answered late. It could also offer a port that had just answered as another mesh. A joiner that dialed such a port met the wrong beacon. Both readings now take the port out of the offer at once.

## 0.12.0 (2026-12-30)

### Breaking Changes

#### Move to iroh 1.7

`habilis_network::iroh` is now `iroh` 1.7.0 (it was 1.0.3). A crate that shares an endpoint or another `iroh` type with `habilis-network` uses the re-exported `iroh`. The re-exported `iroh_mdns_address_lookup` and `iroh_mainline_address_lookup` move from 0.4.0 to 0.6.1.

`habilis_network::runtime::MdnsHandle` is now a type of `habilis-network`, not an alias of `iroh_mdns_address_lookup::MdnsAddressLookup`, so it does not have the methods of that type.

`RelayChoice::Custom` holds `Vec<url::Url>`, not `Vec<RelayUrl>`, because iroh 1.7 adds a `/` to the path of a `RelayUrl` and the URL is part of the id of a mesh. A caller that builds this value from a `RelayUrl` adds `.into()`. A `RelayUrl` of iroh 1.7 already has the added `/`, so a mesh id built from it differs from one built from the plain text: a caller that wants the same id as before parses the text as a `Url`.

A blob fetch no longer waits for the close of an endpoint that it gave up. A process that exits right after a fetch calls `habilis_network::ops::blob::finish_closes(bound)` first, so that those closes send their close frames.

On the wire, a gossip connection that the relay may not carry closes with code 12 in place of 4, which `iroh-gossip` 0.103 uses for another purpose. An older peer that gets 12 does not know it as a relay refusal and can dial the gossip link again over the relay, and this build reads a 4 of an older peer as an ordinary close.

The mDNS service name is `habilisnetv1`, not the default `irohv1` of iroh, so that the LAN carries no record of other iroh programs to a member. A member of 0.11 and a member of this version do not find each other by mDNS. A mesh with mDNS as its only lookup needs one version on all members. A mesh with a relay or the DHT still links.

After a WebRTC offer to a peer, a node waits 1 s before the mesh offers to that peer again. The wait doubles with each offer, up to 30 s. It starts again at 1 s after a session that lived for at least 20 s, and when the last wait ended at least 30 s ago. An offer that the peer makes does not wait, and neither does a call of `open_session`.

iroh 1.7 logs a failed relay connection and a failed probe of a relay at `debug`, not at `warn`. To see these lines, set `RUST_LOG=iroh=debug`. The browser reads no `RUST_LOG`: give the option `log: 'iroh=debug'` to `create`, `join` or `bindStreams`. The first call on a page sets the filter, and a later one does not change it.

### Features

#### Add `Mesh.goodbye()` so a page that unloads says goodbye at once

A page cannot wait on a timer in `pagehide`, so `leave()` never sent its `Left` there. `Mesh.goodbye()` (TypeScript) and `MeshPeer.goodbye()` (wasm) send it with no grace and no wait. The call is terminal, safe after `leave()`, and safe to repeat. A page that comes back from the back/forward cache must open a new mesh.

New public API in `habilis-network`: `Node::goodbye_handle`, `GoodbyeHandle` (with `GoodbyeHandle::now`) and `GoodbyeOutcome` (`Queued`, `AlreadyLeaving`). `MeshBackend` gains a `goodbye()` method.

Every shutdown now hands the `Left` to gossip first. The tombstones of the leaver follow it by gossip and then by unicast, in place of the unicast mirror that went before the `Left`.

The `Left` is a race against the end of the page: the browser can end the page about 3 ms after `pagehide`, before the first packet leaves. About 8 in 100 reloads on an idle machine lose it, and the other peers then drop the key at its alive timeout, 90 to 100 seconds after the last frame.

## 0.11.4 (2026-12-29)

### Fixes

#### A relay connection survives a slow answer to a regular ping

iroh gave each ping to a relay 3 times the last round trip to answer, and at least 500 ms. A short stall of the relay or of the peer closed a good connection, with a `Ping timeout` warning. Only the check after a network change uses that short time now, and a regular ping keeps its whole timeout. A relay connection that is lost soon after it opens is also opened again at once, not after a wait.

## 0.11.3 (2026-12-29)

### Fixes

#### Members take turns to take over a lost beacon, so two of them seldom claim it together

When the holder of a public rendezvous left, two members could claim it in the same instant, or one could claim it while the last holder was still closing. The relay then served only one of the two. Now the members take turns by endpoint id, a new holder ends the claims of the others, and one refused dial no longer counts as a free rendezvous: only refusals for 5 s do. Two members that do not know each other can still claim together, and the later contest leaves one. A member also acts on the answer of its probe at once, and no longer 3 s later. A takeover can come up to 8 s later when the members with the lowest ids cannot claim.

#### A cell that a mesh refuses because it came over the relay is a debug line, not a warning

The first cells of a hop can come before its connection has a direct path. A mesh whose transport list has no `relay` refuses them, which is normal, and nobody has to act on it. The counter of refused cells is unchanged.

#### A datagram for a relay connection that just closed for idleness is sent, not dropped

iroh closes a connection to a relay that is not the home relay after 60 s without traffic. A datagram sent in that moment was lost, with a warning. It now opens the connection again. A relay handshake that the peer abandons is a debug line in the relay server, not a warning.

## 0.11.2 (2026-12-28)

### Fixes

#### A peer over multihop hears a leave

A leave closed the application and the multihop underlay at the same moment. The close of an application connection over multihop travels through the underlay, so it was dropped when the underlay closed first, and the peer waited for its close timer at its own leave: 9 to 13 s were seen. The underlay now closes after the application, or after 4 s when the application takes longer. The bound of a whole leave is unchanged, and so is a node without multihop.

## 0.11.1 (2026-12-28)

### Fixes

#### A joiner links at once when the first relay of the list is full, stopped or out of its reach

A joiner that the first relay refused, or could not reach, took the next relay, found nobody there and claimed the rendezvous: two groups, joined after a minute or more. The holder of the beacon now keeps a small endpoint, a door, on every relay of the list. A new member knocks on all of them at once, and the holder dials it back. In the tests on local relays the join went from 35 to 65 s to under 1 s, with 1 group all the way.

A holder at its connection ceiling says so in the answer of its door, and the joiner that waits there reads the join reason `holder_full`, not `no_path`. That is a report up to 60 s old, so a reason that stays is still worth a look at the firewall and NAT.

A holder pays 1 idle relay connection for each relay of the list. A holder with no doors is joined as before. A mesh with a single relay, with no relay, or on the loopback ports is unchanged.

## 0.11.0 (2026-12-27)

### Breaking Changes

#### An in-process node registers no signal handler

`Node::spawn` takes no `SignalHandling` any more, and the type is gone. A node that ran in-process with `SignalHandling::Handle` registered handlers for ctrl-c, SIGTERM, SIGHUP and SIGQUIT, and a handler stays for the rest of the process. The process then caught those signals while the node ran and after it ended, in any way: a leave, a failed start, a refused claim. A program that embeds a node now owns its signals: to leave the mesh on ctrl-c or SIGTERM, it listens for them itself and calls `Node::leave`. A caller that passed `SignalHandling::Leave` drops the argument.

A CLI run (`DriverMode::Cli`) still takes the graceful shutdown on these signals. Once every CLI run of the process is over, a signal takes its default action again, so a process whose run failed to start, or was refused its claim, still ends on SIGTERM.

## 0.10.7 (2026-12-26)

### Fixes

#### A directed message is not stuck on a connection with no allowed path

A path that is not a relay is dropped after 15 s of silence, the connection lives on, and nothing opens the path again. Each directed send took that pooled connection again and was refused, so in a browser tab that came back from a freeze they failed for about 30 s. The send now closes such a connection and dials once more. It does not dial again for that peer for 10 s when the new connection has no allowed path either. The longest time of one send, `LONGEST_SEND_CALL`, grows by 10 s.

A dial that stood still while the process was frozen no longer starts the 10 s cooldown of the peer.

## 0.10.6 (2026-12-26)

### Fixes

#### A member repairs faster after a wake, and before it has any link

A process that woke from a suspend opens a 6 s repair window at the heal tick that notices the wake, where it waited for the tick after it. A member that never linked tries again about 1, 2, 4 and 8 s after that window, so a mesh that appears late is found sooner.

## 0.10.5 (2026-12-26)

### Features

#### A joiner says why it has no link to a member

A node that joined by id, invite or topic and has no link to a member after 20 s now sends `NodeEvent::JoinStalled` with a `JoinStall` cause: `NoRelay`, `NoPath` or `NobodyAnswered`. It sends it again only when the cause changes, and never after the first link. The creator of a room, a loopback mesh and a directory mesh never send it. The JSON of the membership API has it as `{"kind":"join_stalled","cause":"no_relay","text":"…"}`, and `MeshEvent` of `habilis-network-api` has a `join_stalled` kind. When and how a node joins does not change.

`NodeEvent`, `MembershipEvent` and `JoinStall` are `#[non_exhaustive]`, so no Rust consumer breaks. A TypeScript consumer that matches every `MeshEvent` kind needs an arm for `join_stalled`.

The C ABI has no event channel, so a C caller does not get the event.

## 0.10.4 (2026-12-26)

### Fixes

#### A browser tab takes a message sent to it alone without a panic

The acceptor of unicast frames spawned on Tokio's `JoinSet`, which panics in a browser. The first frame sent to a tab alone, a proof request about when the link comes up, stopped the tab's unicast plane: no directed message reached it, while broadcasts went on, so the tab looked connected. Native nodes are not changed.

## 0.10.3 (2026-12-26)

### Fixes

#### The payload gate refuses a connection that selected its relay path

With the relay lookup only, the gate admitted a connection that had an open direct path when another connection of the same remote read a direct path as selected. That rule is for a connection that selected no path of its own. It also admitted a connection whose own selection was the relay: each connection reads the selection on its own path events, so for a moment after a direct path goes the two disagree, and a send in that moment rode the relay. The gate now refuses a connection that selected its relay path, whatever the other connections read.

## 0.10.2 (2026-12-25)

### Fixes

#### Adopting a file refuses a rewrite of the same size during the read

`DiskOrigin::adopt` compared only the size of what it read with the described size. A rewrite of the same size while it read gave a row that mixed the two versions: its root named neither, so it could never be served, and its coverage still said complete. `adopt` now takes the stat of the file before and after the read, and refuses with `ChunkError::Malformed` when they differ.

## 0.10.1 (2026-12-25)

### Fixes

#### A full relay does not split a mesh

A relay that is full keeps its clients and refuses new ones. A joiner that it refuses opens a second group on the next available relay. The holder of the rendezvous asks one later relay each minute, at most, who holds it there, and links to a holder that is outside its mesh, so the two groups become one mesh. No time is promised: an ask can miss, and on a mesh whose relay carries no payload the link also waits for a direct path. `docs/architecture.md` describes the order of the asks.

## 0.10.0 (2026-12-25)

### Breaking Changes

#### The relay ladder is now the relay list

A member picks the fastest relay for itself, so the relays are a list and not a ladder. The wire format and the behavior do not change with the names.

| Old | New |
|---|---|
| `RENDEZVOUS_RELAY_LADDER` | `DEFAULT_RELAY_LIST` |
| `DefaultRung`, `RungPath` | `DefaultRelay`, `RelayPath` |
| `RelayLadder`, `RelayLadderError` | `RelayList`, `RelayListError` |
| `net::relay_ladder`, `net::probe_ladder` | `net::relay_list`, `net::probe_relay_list` |

The error texts about a custom list say "relay list" where they said "relay ladder".

### Features

#### The default relays are 3 relays of the project

The default list had 7 relays: 3 of the project and the 4 public ones of n0. It is now `nyc-relay1.agent-habilis.com`, `ams-relay1.agent-habilis.com` and `sfo-relay1.agent-habilis.com`, all 3 direct: no relay of n0 and no relay behind a tunnel. A member that none of them accepts finds the mesh by mDNS or the DHT only, and the relay connection is tried again until one accepts it. A mesh that names its own relays does not change.

A member of an older release can be on a relay that is not in the new list. A member of this release finds it through a member on a shared relay, mDNS or the DHT.

The beacon and the joiner meet on the first relay of the list that answers, `nyc-relay1.agent-habilis.com`. While it is down or full, members of an older release and of this one can fail to find each other, or form 2 groups, until it is back. A browser and a mesh that uses relays only have no mDNS and no DHT to join them.

A custom list that names `nyc-relay2` or `slz-relay1` now starts about 3 s later. They are behind a tunnel, which answers no QUIC address discovery, and they are no longer on the default list, which said so.

#### A member uses the relay that is the fastest for it

A member timed no relay: it took the first one of the list that answered, so nearly every member was on one relay. It now times a relay connection to each relay of the list before it connects to one, and takes the fastest one that accepts it. A full relay refuses the connection, so a member does not pick it. A direct relay comes before one behind a tunnel, and another relay than the first one is taken only when it is clearly faster.

An endpoint gets its relay at the same time as before when the process already measured the list, and about 1 s later when it did not. With the first relay down, it no longer waits 10 s on it, and a kept choice whose relay refuses a probe, or leaves it unanswered for 2 s, is not waited for either: the process measures again.

An endpoint leaves its relay for a faster one only if it is a member of a mesh, whose peers learn the new address. Every other endpoint keeps its relay until that relay fails, so that a ticket or a stream hash stays true: `build_peer_endpoint`, `build_peer_webrtc`, stream nodes, blob servers and injected endpoints. `TransportHandles` has a new field, `home: HomePolicy`, and an injected endpoint that serves a mesh member can set it to `FollowFastest`.

One process measures a list once, and its endpoints share the result for 5 minutes. An endpoint measures again when its relay fails, and a member of a mesh every 5 minutes (plus or minus a fifth, so that members do not measure together), so it takes a relay that came back and leaves one that got slow. It does not leave a relay that still holds it because a probe of it got no answer. The first measurement after a failure starts 0 to 2 s after the 2 failed reads. While the measurements move nothing, the waits between them are 40, 80, 120, 120 s and so on, each plus or minus a fifth. A measurement that hangs ends after 30 s. It has no return rounds. The periodic measurement waits for every relay, so a slow one is left too. On a macOS machine that slept, a result can count as fresh for up to 5 minutes of awake time.

The rendezvous does not change: it stays on the first relay of the list that answers, so a joiner finds the mesh by the mesh id alone. The address of a member names its relay, so members on different relays reach each other.

## 0.9.6 (2026-12-24)

### Features

#### Send the app and the engine version to our own relays

`set_client_identity` sets the name and the version of the app. Call it once at startup, before the first endpoint. The engine adds its own version and sends both to the relays of `agent-habilis.com`, as the auth token of the relay connection: `agent-gossip/0.21.0 habilis-network/0.9.5`. A browser sends it too. A relay of n0, a custom relay and an `http` relay get nothing. A dial to the relay of a peer that is not in the relay map of the endpoint carries no token.

New public API in `habilis-network` and `habilis-network-iroh-webrtc-transport`: `set_client_identity`, `ClientIdentity` and `InvalidClientIdentity`. `habilis-network-iroh-webrtc-transport` also has `with_client_identity`, for an app that builds its own relay map.

## 0.9.5 (2026-12-23)

### Fixes

#### A large UDP datagram does not stop a node on macOS

One UDP datagram of more than 1472 bytes on the port of a node stopped its event loop on macOS. The receive loop of `noq-udp` 1.1.0 did not end after a datagram that did not fit its buffer, until the next datagram of a normal size arrived on the same socket. Any host that reached the port could send one, with no key. `noq-udp` is now 1.4.1, which drops such a datagram.

## 0.9.4 (2026-12-22)

### Fixes

#### A shared chunk is served when its first file gives other bytes

`DiskOrigin::get` stopped at the first file that still matched its stat. When that file had changed under a stable stat, its bytes failed the re-hash and `get` gave `None`, though a second adopted file still held the chunk. It now passes over that file to the next owner. A file that went or shrank between its stat and the read is passed over too, instead of failing with a store error.

## 0.9.3 (2026-12-21)

### Fixes

#### A file adopt retries an interrupted read

`DiskOrigin::adopt` failed with a store error when a read of the file was interrupted (`ErrorKind::Interrupted`), though the file was readable. It now retries the read, as `read_exact` does.

## 0.9.2 (2026-12-20)

### Fixes

#### A blob ticket and a stream hash each have one text

`BlobTicket::decode` and `StreamHash::decode` read the address inside them as free JSON, so the same ticket or hash with its address spaced out, its keys in another order, or a key the reader ignores decoded too, and wrote back a different text. Both now refuse an address that is not the exact JSON their encoder writes.

The address encoder now writes each socket as a reader gets it back: the IPv6 flow label, which the text of a socket does not carry, is set to 0, so two sockets that differ only in it are written once. Every ticket and hash this library wrote still decodes, except one whose address held two sockets of the same IPv6 address and port with a flow label other than 0 on one of them: the encoder now writes such sockets once or in another order, so the old text is refused and the ticket or hash is made again. A flow label other than 0 is rare.

## 0.9.1 (2026-12-19)

### Fixes

#### A live daemon keeps its runtime files fresh, so that a cleaner of old temp files does not take them while the machine is awake

A refresh each 10 s and a walk of the chunk folder and the blob spool each
hour keep the times of the files new. After a sleep of the machine of 3 days
or more, the cleaner can run before the first walk, and it can then delete
chunk files and spool files (see the restore of deleted runtime files).

#### A start refuses with `SetupError::DaemonRuns` while a daemon of its nickname answers on its control socket or holds its daemon lock, and `runtime::ipc::daemon_answers` asks only whether a daemon answers on the control socket

`setup_mesh` gives `Err(SetupError::DaemonRuns { mesh, nickname, holder })`.
It checks the control socket first, then it takes the daemon lock before
the member key, the endpoint and any file of the member. Once it holds the
locks folder, it checks the control socket again, before it takes the lock:
a run can bind its socket while the start waits for the folder. The run
holds that lock until it ends.

The drop of the daemon lock cuts the record in the lock file: a setup that
fails after it took the lock, and a run that ends, leave no record that
names a live process. A daemon that dies leaves its record, which names a
process that is gone.

`SetupError::DaemonRuns` has a `holder` field of the type `DaemonHolder`:
`Socket` when the socket answered, `Process(pid)` when the lock file names a
live daemon, and `Lock(path)` when a process holds the lock and the lock file
names no live daemon.

`runtime::ipc::daemon_answers` gives `false` for a daemon that holds its lock
and has no socket (an in-process driver, or a socket that a cleaner deleted).
The lock refuses that start.

A start waits up to 30 s for the locks folder of the runtime base, which
another start or the end of a run holds for a few file steps. Past that
wait, `setup_mesh` gives `Err(SetupError::LocksFolderHeld { folder, waited })`.

The end of a daemon waits up to `tuning::LOCKS_FOLDER_END_WAIT` (2 s) for
the locks folder, and leaves its files past it. `tuning::NODE_LEAVE` counts
that wait, so it grows from 22.5 s to 24.5 s.

`runtime::wait_daemon_lock` follows the lock path: a run that makes its
lock file again after a cleaner of old temp files deleted it lets go of
the old file, and the wait goes on with the file at the path. If the path
names no file, the wait ends only when the record in the file that it holds
names no live process: it looks at the path again each 20 ms until then.

A run checks that the path of its lock file still names the file that setup
locked, before it makes a shared file. If a cleaner deleted the lock file
between the setup and the run, the run ends with an error and makes no file.
The error is `DaemonRuns` only when a process holds the lock of the file at
the path; else it says that no daemon holds it, and the caller sets up the
mesh again.
The run does that check while it holds the locks folder, and it holds the
folder until it made its chunk folder and bound its control socket. A start
takes a new lock file only while it holds that folder, so no start can take
the lock file between the check and those steps. The run now binds its
control socket before the rendezvous starts, not after. A quit (a signal or
a leave) that comes while the run waits for the locks folder ends the run at
once: it closes the endpoints of its setup and gives no error.

A wait for the locks folder never takes it after its cap: a take after a
late wake of the runtime lets go at once. The last try of a wait comes at
the cap, not one step before it.

#### A live daemon makes its lock files, its member key, its run counter and its tracing log again when a cleaner of old temp files deletes them, and it leaves its socket and chunk folder at its end when another process holds its lock

The files of a live daemon under the runtime base, and what keeps each one.
`<state>` is the state file path without its extension.

- `locks/<mesh16>-<nick>.lock`: kept fresh, restored.
- `<state>.key.lock`: kept fresh, restored.
- `<state>.key`: kept fresh, restored.
- `<state>.run`: kept fresh, restored.
- `<state>.run.lock`: kept fresh; safe to lose (only a start uses it).
- `<state>.run.tmp`: safe to lose (it lives only while a start writes).
- `<state>.json`: rewritten each 10 s.
- `<nick>.tracing.log`: rewritten (census lines each 10 s), restored. A
  line checks at most once each 1 s that the path still names the open log.
  If the path names no file, the sink makes the log again at its path. A
  file, a FIFO or a link that another process put at the path gets no
  line, and the sink checks again later. The lines between the delete
  and that check are lost: at most 1 s of lines. The start opens the log
  without a wait and takes only a regular file: a FIFO or a device at the
  path sends the log to stderr. A rotation whose rename to `<log>.1`
  fails keeps the open log and tries again later.
- `<nick>.ipc.sock`: restored while this daemon holds its daemon lock (the
  cleaner skips a socket).
- `<nick>.chunks/` chunk, map and bind files: kept fresh (walk each hour).
- `<nick>.chunks/` empty folders: safe to lose (a write makes them again).
- blob spool files that the ledger names: kept fresh (walk each hour).
- blob spool files of an earlier run: safe to lose.
- `<mesh16>/` mesh folder: safe to lose (a start makes it again).
- `locks/` folder: safe to lose (never empty while its lock file lives).

The loss: the cleaner deletes a file whose times are all 3 days old. After
a sleep of the machine of 3 days or more, the cleaner can run before the
first walk of the chunk folder or the blob spool. It can then delete chunk
files and spool files, and the daemon does not make these files again.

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
