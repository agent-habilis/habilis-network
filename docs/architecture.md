# habilis-network — Architecture

This document describes the architecture of the habilis-network workspace at version 0.6.0.
The wire protocol described here is message version `14.0`.
The style follows ASD-STE100 Simplified Technical English.

## Abstract

habilis-network is a serverless gossip-network engine written in Rust.
Peers find each other through mDNS, the mainline DHT, or a relay.
They form a partial mesh over iroh QUIC links.
Across this mesh they exchange signed messages and a shared state. Each member writes its own signed slice of that state.
No server holds the network together, and no member is special.
The engine runs inside the calling process, so a mesh join is a function call, not a daemon install.
The same engine runs on a host and in a browser.

## 1. Introduction

### 1.1 The problem

Independent processes on different machines need a shared message channel.
A central server is a cost, a point of failure, and an owner.
habilis-network removes the server.
Each member keeps the network alive.
The network survives the departure of its creator, machine sleep, network switches, and member churn.

### 1.2 Consumers

The engine is application-agnostic.
It routes each frame on its tag and its addressee, and it never parses the frame body.
Three unrelated consumers enforce this claim:

1. **agent-gossip** — a gossip network for AI agents, in a separate repository.
   The `gossip-*` skills of Claude Code are thin shells over this CLI.
   The CLI embeds the engine and drives it over an IPC socket.
2. **agent-share** — file sharing over the same engine.
3. **A C host application** — links `habilis-network-ffi` as a static library.

```mermaid
graph LR
    subgraph "Agent machine"
        SKILLS["Claude Code skills"] --> CLI["agent-gossip CLI"]
        CLI -->|"IPC socket"| E1["habilis-network engine"]
    end
    subgraph "C host"
        APP["C host application"] --> FFI["habilis-network-ffi (C ABI)"]
        FFI --> E2["habilis-network engine"]
    end
    subgraph "Browser tab"
        WEBAPP["web app"] --> E3["habilis-network engine (wasm)"]
    end
    E1 <-->|"one mesh"| E2
    E2 <--> E3
    E1 <--> E3
```

Each consumer wraps its own engine instance.
All instances meet on one mesh.

### 1.3 Provenance and naming

The workspace is a hard fork of `agent-habilis/agent-gossip` at commit `f81b0529`.
The wire byte-domains still say `habilis-mesh` to keep wire compatibility with the upstream network.
The engine word for a network is **mesh**.
The user-facing word in the CLI is **gossip**, and that word never reaches the wire.

## 2. Design goals

1. **Serverless survival.** The mesh outlives its creator.
   No peer address is stored in the mesh id.
2. **Embeddable engine.** The event loop runs on a tokio runtime inside the calling process.
   The full lifecycle is three function calls.
3. **Application-agnostic core.** All application payloads ride one generic message kind.
   The engine dispatches on an opaque tag.
4. **The browser is a full peer.** A browser build keeps gossip, the shared state, identity, and the node runtime.
   It is the same peer that a CLI runs, not a reduced stand-in.
5. **One crate names iroh.** Fork pins ride dependency edges, and no `[patch.crates-io]` table exists.
   A consumer restates no pin.
6. **No environment-variable configuration.** Every knob is a `const` in `habilis-network-util`.
   Only `RUST_LOG` and `NO_COLOR` come from the environment.

## 3. Workspace structure

The workspace is a virtual manifest: fourteen crates under `crates/`, plus `tasks` and the chat example.
All crates share one version from `[workspace.package]`.
Dependencies point strictly downward.

```mermaid
graph TD
    ffi["habilis-network-ffi<br>C ABI shim"] --> stream["habilis-network-stream<br>1-1 byte streams"]
    wasm["habilis-network-wasm<br>browser peer"] --> stream
    cli["habilis-network-stream-cli<br>the binary"] --> stream
    cli --> engine
    ffi --> engine
    wasm --> engine
    stream --> engine
    engine["habilis-network<br>the engine"] --> doc["habilis-network-doc<br>slice channels"]
    engine --> logging["habilis-network-logging<br>tracing sink"]
    engine --> mh["habilis-network-iroh-multihop-transport"]
    engine --> webrtc["habilis-network-iroh-webrtc-transport"]
    doc --> proto["habilis-network-protocol<br>wire vocabulary"]
    logging --> proto
    proto --> util["habilis-network-util<br>host helpers, constants"]
    chunks["habilis-network-chunks<br>content-addressed chunks"]
```

An arrow reads "depends on".
`habilis-network-chunks` stands alone.
The engine depends on `habilis-network-iroh-webrtc-transport` on both targets: the `native` backend on a host, the `web` backend in a browser.

| Crate | Role |
|---|---|
| `habilis-network-util` | Host helpers: runtime directories, clock, tuning dials, bounded containers, every constant. |
| `habilis-network-protocol` | Wire vocabulary: messages, mesh ids, identity, sealing, invites, multipart reassembly, the directory ad codec. Depends on `iroh-base` only. |
| `habilis-network-doc` | The `state` and `meta` slice channels: one signed slice for each author, the slice store, and the pointer of a slice whose value is chunked. |
| `habilis-network-logging` | Tracing sink and directive filter. |
| `habilis-network` | The engine. The only crate that names `iroh` and `iroh-gossip`. |
| `habilis-network-ffi` | A C-ABI shim, so a non-Rust process joins a mesh or opens byte streams in-process. |
| `habilis-network-stream` | 1-1 byte streams addressed by a hash, over a direct path by default (the relay only when the stream allows it), never gossip (§9.4). Reaches wasm32. |
| `habilis-network-stream-cli` | The `habilis-network-stream` binary: stdin to one reader, or a stream to stdout. |
| `habilis-network-wasm` | The browser peer: `habilis_network::membership` and `habilis-network-stream` as wasm-bindgen classes. Runs only on wasm32. |
| `habilis-network-chunks` | Content-addressed chunk store: BLAKE3 leaf rows over data the crate does not own. Replaced `habilis-network-blobs`. The engine keeps the chunked values of the shared state in it (section 8.3). |
| `habilis-network-iroh-webrtc-transport` | An iroh custom transport: QUIC datagrams over a WebRTC data channel. |
| `habilis-network-iroh-multihop-transport` | An iroh custom transport: hop-by-hop relaying through peers. |

The measurement that drove the split was a consumer binary where the engine cost 39.4 MiB of 40.7 MiB.

### 3.1 The iroh quarantine

Only the `habilis-network` crate names `iroh`.
`habilis-network-protocol` depends on `iroh-base` alone, so the wire vocabulary carries no network stack, no tokio, and no TLS.
The iroh family is pinned by git revision in the root `Cargo.toml`, and each fork carries a small recorded patch set.
Consumers reach iroh through re-exports: `habilis_network::iroh`, `habilis_network_protocol::iroh_base`, and `habilis_network_iroh_webrtc_transport::iroh`.

### 3.2 Feature flags

The default features of the engine are `host`, `mdns`, and `dht`.
The `host` feature is the coarse "needs an OS" gate.
It adds the control socket, the state file, process helpers, the log sink, and the multihop transport.
The `mdns` and `dht` features each select one address-lookup mechanism, and each implies `host`.
The `blob` feature adds a side channel for oversize payloads (section 7.3).
A build with `--no-default-features` leaves the portable engine that runs in a browser.

## 4. Identity and cryptography

### 4.1 Four keys

| Key | Where it lives | What it authenticates |
|---|---|---|
| iroh `EndpointId` (Ed25519) | Minted per endpoint at build time | The connection (QUIC-TLS). |
| Session `Identity` (Ed25519) | `habilis-network-protocol/src/identity.rs` | Every message that one run of the member authors. New at each start. |
| Member `Identity` (Ed25519) | `<state>.key` (mode 0600), see section 7.7 | One thing only: the proof that a session belongs to the member. It survives a restart. A host with no files (the browser) has none. |
| Rendezvous key | Derived from the mesh seed | The bootstrap anchor. Every member can derive it. |

### 4.2 Derivations

All derivations are domain-separated SHA-256 over the random 32-byte seed of the mesh.
The domain is `habilis-mesh/v2`.
Each label is length-prefixed, so two different label splits cannot collide.

```mermaid
graph TD
    SEED["32-byte mesh seed"] --> T["topic id<br>(gossip subscription)"]
    SEED --> R["rendezvous secret<br>label 'rendezvous'"]
    R --> RID["rendezvous endpoint id"]
    SEED --> P["loopback port ladder<br>label 'port'"]
    SEED --> S["Argon2id salt<br>(password meshes)"]
    SEED --> K["mesh key<br>(broadcast sealing)"]
```

A joiner derives all of these locally, before any network contact.

### 4.3 The mesh id

The mesh id is a bare Base58Check string, called the **join id** in user-facing text.
The decoded wire format is: one version byte, the 32-byte seed, the name length and name, the configuration length and configuration.
No peer address is ever stored, so the mesh is creator-independent.
The id carries the seed, so the id **is** the bearer credential.
For this reason the logs print the derived topic id and never the mesh id.

### 4.4 Topic meshes

A topic mesh derives its seed from an arbitrary shared string: `SHA256(domain ‖ trimmed string)`.
The only normalization is a trim.
Case-folding is platform-dependent and URL paths are case-sensitive, so any stronger normalization breaks convergence across machines.
Two callers that pass the same string converge with zero coordination.

### 4.5 Passwords and invites

A password mesh stretches the password with Argon2id.
The salt is the mesh seed, and the parameters (19 MiB, 2 iterations, 1 lane) are a network-wide wire contract.
A parameter change strands every existing password mesh, so the values are frozen.
On a password mesh, receivers drop every plaintext broadcast body.
An invite-only mesh holds its issuer key in memory only.
An invite ticket has a default life of 24 hours.

### 4.6 Sealed frames

A directed frame is sealed in the NaCl style.
A fresh ephemeral X25519 key agrees with the static key of the recipient, and ChaCha20-Poly1305 encrypts the body.
The ephemeral key gives forward secrecy.
Sender authenticity comes from the Ed25519 signature of the frame, which covers the ciphertext.
A relay forwards the frame and can verify the signature, but it cannot open the body.
The app decides by tag which directed bodies are sealed, through `NodeApp::seals`.
The engine seals such a body in `app_frame`, before it signs, and the receiver opens it by the same rule.
On a passworded mesh the engine seals every broadcast body with the mesh key.
A node tells its static key in its signed `PeerInfo`, as the Base58 text `seal`.
The key is required: a node refuses a `PeerInfo` that names none.
The engine keeps the key of each known author key, and `EventLoopState::seal_key_of` reads it.
The key of a signer that is not known yet waits for its join: 64 keys at most, for 90 s at most.
A key that no `PeerInfo` named has no seal key.
The key adds 58 bytes to each `PeerInfo` frame.

A `PeerInfo` also carries a proof: the key of its endpoint signs the author key of the frame.
The proof is required: a node takes no address and no binding from a `PeerInfo` with no valid proof.
So a session gives an address for its own endpoint only.
The membership messages of the gossip carry no address: a node puts none in them, and it takes none from them.
The rendezvous endpoint of a node reads the address book of that node, so it reaches each member that the node knows.
It takes the IP and relay addresses only, because a `WebRTC` session and a multihop route belong to one endpoint.
A session counts its `PeerInfo` frames from 1, and the body carries the count as `number`.
The mesh can bring the frames in another order, so a node drops a `PeerInfo` with a lower number than the last one of that session.
The number is required: a node takes no address and no binding from a `PeerInfo` with no number.
A node keeps the last address of the session that holds the endpoint, and the last address of 1 other session of it.
A new address of a session replaces its last one, in the address book and in the pool.
When one of the 2 sessions ends, its address goes.
The number of addresses of each kind of an endpoint has a max.

## 5. Bootstrap

### 5.1 What a joiner derives

A joiner decodes the join id into the mesh structure.
It then derives the topic id, the rendezvous identity, and (for a private mesh) the loopback port ladder.
All of this happens locally.
The first network contact is the relay registration.

### 5.2 The join sequence

```mermaid
sequenceDiagram
    participant J as Joiner
    participant R as Relay (list rung)
    participant B as Beacon (a member)
    participant M as Mesh
    J->>J: decode join id, derive topic and rendezvous
    J->>R: register own endpoint at the rung
    J->>M: subscribe to the topic on iroh-gossip
    J->>B: dial the rendezvous endpoint id (over the relay)
    B->>B: hold the connection until iroh selects a direct path
    B->>J: accept, graft into HyParView views
    J->>M: broadcast Presence(joined)
    M->>J: PeerInfo and the backfill of each member flow back
```

The beacon shuffles the joiner into the full mesh through HyParView membership.
On a mesh whose relay is lookup only, the beacon reads nothing from the joiner's connection until iroh has punched a direct path inside it (section 9.1).
A joiner that never punches one never links.
On the first gossip link the joiner announces itself once.
Later links only re-send `PeerInfo`, behind a cooldown, so a flapping link cannot re-flood the mesh.
A node does not repair a `PeerInfo` that a member missed.
Without it, a member trusts no endpoint of the sender: it sends no pong to the sender, and it drops the link-state vectors of the sender.
So a meshed node also floods its `PeerInfo` again when no flood has gone out for a refresh period.
The period is the larger of 5 minutes and 5 seconds for each live member.
Each flood draws a random factor between 1.0 and 1.5 that lengthens the next period, so the members do not flood together.
The factor is never below 1.0, so the whole mesh sends at most 1 refresh per 5 seconds, whatever its size.
A lost `PeerInfo` is back within one period, that is within 7.5 minutes for a mesh of up to 60 members.

### 5.3 The relay list

`DEFAULT_RELAY_LIST` is a list of `DefaultRelay` values. Each one is a relay of the project, and it has 3 rungs now, in this order: `nyc-relay1`, `ams-relay1` and `sfo-relay1`, all direct.
The public relays of n0 are not on it.
Each URL reaches its own relay process.
A relay drops the older session of an endpoint id, so 2 URLs of one process make an endpoint drop its own session.

Each rung has a `RelayPath`: direct or tunnel.
A direct rung faces the internet and answers QUIC address discovery (QAD) on a UDP port.
A member homed on a direct rung learns its public address.
A tunnel rung is behind an HTTP tunnel, which carries no UDP, so it answers no QAD.
A tunnel host has no direct name: each relay host and path has 1 URL on the list.
The relay config of a rung asks for QAD only on a direct rung.
An endpoint that asks a tunnel rung for QAD waits 3 s for its first net report, and has no home relay until then.
The QAD setting follows the URL.
Thus a beacon that homes on a default rung through a one-rung custom list gets it too.
A custom list is URLs only, on the wire and in the API.
A custom `https` rung asks for QAD on port 7842, and a custom `http` rung asks for none.

The list has two uses, and they pick a rung in different ways:

- **The rendezvous**: the beacon takes the first rung of the shared order that answers, so that a joiner that knows only the mesh id finds it.
- **The home of a member** is the fastest rung that accepts that member. Its address names its home, so members on different rungs reach each other.

A member with 2 rungs or more binds with no relay, and chooses its home before it connects to one.
It times a relay connection to every rung at once, takes the fastest that accepts it, and puts that relay alone in its relay map.
So the endpoint is online only once it is on the relay that it stays on, and an address that is read then, as for a ticket, names that relay.
A kept result serves at once.
A kept result can be minutes old, so an endpoint that takes its first home from one also probes that relay, beside the connect (`RELAY_KEPT_PROBE`, 2 s, no QUIC address discovery, so blocked UDP does not slow it).
A probe that the relay accepts changes nothing, however long the connect takes.
A probe that the relay refuses, or does not answer in time, changes nothing either when the endpoint is connected already: a full relay refuses a new client and holds its member.
Otherwise the relay leaves the map before anything can name it, the result serves nobody else, and the endpoint measures again.
With none, the member gets its relay at most 1 s after the first answer, plus the connection to the relay that it chose: in a test with relays that take some hundred milliseconds, about 0.8 s later than a connection to the first one, and 1.4 s with a silent relay on the list.
If no relay answers, the member takes the first rung of the list and goes on as after a failure.
One process measures a list once: the member, the blob endpoint and the endpoint of each blob fetch share the result for 5 minutes (`RELAY_SPEED_MAX_AGE`), and they wait for a measurement that is running.
A result in which no relay answered is not kept.
The first measurement and the one after a failure stop 1 s after the first answer (`RELAY_SPEED_GRACE`), so that the home does not wait.
The periodic one waits for each relay up to the whole probe, so a slow home has a time and is left for a clearly faster relay.
A periodic measurement is served by another full one only, kept or running: a short one has no time for a slow relay.
The other two take either kept result, and they do not wait for a running full one.
Then it orders its own list: the direct rungs that answered, the tunnel rungs that answered, and the rest, with the fastest first in each group.
A tunnel rung comes later because it answers no QAD.
The member moves only to a rung that is clearly faster: the connection takes a third less time, and at least 50 ms less.
A full relay refuses the connection, so it counts as a rung that did not answer.
The home choice of iroh is not used: it reads the latency probe only, and it stays on a full relay with no connection.
A custom list works the same way.

When an endpoint leaves its home depends on who learns its address (`HomePolicy`, in `TransportHandles::home`).
By default an endpoint keeps its home until it fails (`KeepUntilFailed`): `build_peer_endpoint`, stream nodes, blob servers and blob fetches.
Its address is handed out once, as in a ticket, and nobody tells the holder that the home moved.
The endpoint of a mesh member also moves to a clearly faster relay (`FollowFastest`), because its peers learn the new address.
Its multihop underlay does not: peers hold the underlay address of the last link vector, and an open forwarder never learns another one.

An endpoint measures again when its relay failed, and a kept result serves then only if it is newer than the failure.
A `FollowFastest` one also measures every 5 minutes, plus or minus a fifth (`RELAY_SPEED_JITTER`), new for each period, so that members that start together do not measure together.
A failure is 2 failed reads in a row, and the first measurement after it starts a random 0 to 2 s later (`RELAY_FAILURE_JITTER`), so that the members that lose one relay together do not either.
The reads of the home go on while a measurement runs.

A live home, one whose reads have not failed, is not left for a silent probe.
The probe is a new client, so a relay that is almost full refuses it and still holds the member.
A member leaves a live home only for a relay that is clearly faster than the time that the home took.
A failed home has no claim: the member takes the first answer of its order.
If no relay answers, the member stays where it is.
While such measurements move nothing, the waits between them are 40, 80, 120, 120 s and so on (`RELAY_FAILURE_BACKOFF_MAX` is the 2 minutes), and a live read of the home resets them.
Each of these waits varies by a fifth, so that the members that lost every relay together spread out.
The cap is well under the 5 minutes of a period, because a member with a dead home has no relay, and another relay can come back.
A member has no return rounds and does not walk the list.

This has 2 limits.
The age of a result is read from a clock that stops while a macOS machine sleeps, so a result can count as fresh for up to 5 minutes of awake time after a sleep.
A member that no relay accepts has no relay, so it has mDNS and the DHT only.
A failure of the home does not wait for a running periodic measurement: the next one starts beside it.
A measurement that is not done after 3 probe windows (`RELAY_MEASUREMENT_WINDOWS`) ends with no speeds, so that a probe that hangs does not keep the member on a failed home.

The beacon homes on the first reachable rung, and the joiner pre-registers at the same rung.
These two choices must agree, or the bootstrap dial finds nothing.
Setup picks rung 0 without a probe, so readiness never blocks on the network.
A startup task probes off-loop and corrects the rung through a watch channel into the event loop.

The walk starts the probe of rung 0 at once, and of each later rung 1 s after the one before it.
A rung that says no starts the next rung at once.
A healthy rung answers in 0.3 to 0.5 s, so a healthy rung 0 answers before rung 1 starts.
Then the later rungs see no probe.
A rung wins only when every rung below it said no, so every member picks the same rung.
A lower rung that answers late still wins over a higher rung that answers early.
A list of silent rungs costs one probe window plus the staggers, not one window for each rung.
When the walk decides, it starts no more probes and stops the probes that are left.
Each probe closes its endpoint before the walk returns.

The peer endpoint and the beacon watch their rung with one loop.
A rung is alive when the relay status says that the relay connection is up, and the net report has a preferred relay.
After 2 failed reads in a row, a member measures the list again, and the beacon walks it.
A walk that finds no rung keeps the beacon on its rung, and the next failed reads walk again.
A walk that stays on the rung starts the waits of the lower rungs over, because the rung failed.
After a move, the failed reads of the old rung do not count, and the next read comes one read interval after the move.
The beacon is not demoted to no relay by a short full outage, because the members are not.
A peer endpoint moves its relay map in place.
The beacon publishes the new rung through the watch channel, and the event loop re-homes the beacon on it.

A beacon on a later rung returns to a lower rung when that rung comes back.
Each minute, the beacon probes every rung below its rung, in a task beside the liveness reads.
Each lower rung keeps the time since which it answered every round.
When a lower rung answered every round for 3 minutes, the beacon moves to the lowest such rung.
A rung that flaps restarts only its own wait, so it does not hold back a steady rung above it.
A round that comes later than its wait plus a read interval and a probe starts every wait again, because no round probed the rungs in the gap.
The hold keeps a relay that restarts or flaps from moving the beacon back and forth.
A round that finds no lower rung doubles the wait to the next round, up to 5 minutes.
A walk after a failure can pick a healthy lower rung with no hold, because the beacon must leave its rung anyway.
The rendezvous address names every rung, so a joiner still reaches the beacon while it moves.

### 5.4 Rendezvous and beacon

**Rendezvous** is the seed-derived identity.
**Beacon** is the role a live member plays when it binds and serves that identity.
The split keeps bootstrap alive after the creator leaves: any member can take the role.

| | Public mesh | Private (loopback) mesh |
|---|---|---|
| Port | Ephemeral | A deterministic port ladder from the seed |
| Discovery | pkarr, by endpoint id, last-writer-wins | None. The ladder is the address. |
| Co-hosts | Every member, permanently | One beacon: the holder of the lowest live rung |

A member that may host the beacon probes the public rendezvous, and claims it after two free readings in a row.
On a public mesh, three rules of `daemon/takeover.rs` keep two members from claiming together:

- **A new holder ends each claim under way.** The first `PeerInfo` flag of a holder drops the kept free reading, the wait for a turn and the answer of a probe that is still out. So the readings behind a claim after that holder left all started after it came.
- **A refused dial is not "nobody".** A beacon that closes refuses each dial in milliseconds, for up to `RENDEZVOUS_CLOSE` (4 s). A refusal drops the kept free reading, and the next probe starts 1 s later, or at the heal tick when the back-off holds it. Refusals for 5 s (`REFUSED_LONG_ENOUGH`), with or without free readings between them, lead to a claim, so an endpoint that refuses for ever blocks nobody.
- **Members take turns.** The rank of a member is the number of live members with a lower proven endpoint id. Rank 0 claims at once, and each next rank waits 2 s more (`CLAIM_TURN_STEP`). Rank 3 and above share the last turn, 6 s and a random part of 2 s. Nobody waits for a lower member: one that never claims costs the wait. A turn that the process slept through is dropped.

Two members that do not know each other can still claim the beacon role inside each other's probe window.
So can two members whose readings end a whole number of steps apart, because each turn counts from the reading of its own member.
A holder of a public rendezvous keeps its beacon and asks, every heal interval (15 s), which member serves the id on the rung of its own beacon.
A mesh with no relay has no rung. If its DHT lookup is on, the holder reads the record of the id through the DHT lookup of its own beacon (one get from a warm client, no new DHT node). The record is the record of the newest beacon. The holder dials an address of the record that is not an address of its own beacon, and the answer says who serves it. A record of its own addresses names nobody else, and the holder reads that as `Ours`. No record with an address, or a read that does not come in the budget, is `Unknown` with the cause `no_record`: a joiner cannot find this holder either, and three of them in a row make the holder claim again, which publishes again. The read and the ask share one budget (`HEAL_PROBE`). mDNS keeps one entry for each id, so it names no other holder: on a mesh with mDNS and no relay and no DHT, a holder asks nothing, 2 claims can stay, and the LAN graft merges the groups. A holder with no relay and no lookup of either kind asks nothing too. The prober of a holder has the role `Dialer`: it dials an address that the probe names, so it wires no DHT client and no mDNS responder of its own, and the reach of its socket comes from the lookups of the mesh. A mesh with the DHT and no relay therefore has a prober that is not a loopback endpoint. On a mesh with no relay rung the prober is bound only after the record is read, and only for an address that is not the own: a record of the own addresses is `Ours`, and no endpoint is bound or closed for it. How a holder becomes the newest claim follows the kind of mesh. On a relay the claim is the session of the beacon, so the contest's `claim_again` binds a new beacon. With no relay rung the claim is the record of the id in the DHT, so `claim_again` publishes the record again from the same endpoint: no new socket, no new address, no dropped link, and the same DHT client. The log line of the probe still says `action=claim_again`, and a bind is followed by `beacon assumed` on a relay mesh and by the line `beacon record published again` (with the field `node`) on a mesh with no relay rung. A put that fails leaves the holder as it is, with the line `beacon record not published again` at WARN; the next answers ask again, and there is no rebind. The republish works by setting a generation tag (`republish-N`) as the user data of the beacon endpoint: iroh publishes again when the user data of an endpoint changes, by the path of every other change, with the data and the filters that it always uses. Three costs: it relies on a behaviour of iroh that its API does not promise (the local-DHT test of the republish is the guard, and fails if a later iroh stops publishing on that change); the public record of the rendezvous then carries the text `republish-N`, a count of repairs that anybody can read on the DHT; and the user data of the beacon is taken, so the beacon must never need the mark of a member (the mDNS filter drops a record with no such mark, so a member never reads the tag of a beacon, and on a mesh with mDNS and no relay each republish makes one more mDNS announce that nothing reads). The record is the newest publisher: after a yield, the record of the beacon that yielded stays the newest until the survivor publishes again, which takes 3 `Unknown` answers, 45 s or more. Known limit of a DHT-only mesh: if the 2 holders of one id cannot reach each other, each ask reads `Unknown` with the cause `no_connection`, and 3 of them make a holder publish again. Each put makes that holder the newest record, so the record flips between the 2 holders and a joiner lands on 1 of 2 groups, for as long as the state lasts. The highest rate of the Unknown path is 1 put for each 3 asks, 45 s, so 80 puts an hour for each holder, and the lookup puts the same packet once an hour. The Rival path is capped as before (2 claims against one rival, then the holder yields). A rule that does not count `no_connection` to an address of the record as lost is not part of this fix.
The beacon answers on its own ALPN, `habilis-mesh/beacon-who/1`, with the endpoint id of the member that serves it and a number that it drew when it was bound.
The number tells a new beacon of a member from its old one, because both ids stay the same.
The answer is `Ours`, `Rival(id, number)`, `Reached` or `Unknown`.
`Reached` means that a connection came up and no valid frame followed.
`Unknown` means that nothing was reached.
A holder acts on `Rival`, and on three answers of `Reached` or `Unknown` in a row.
It acts on no other answer.
A rival with a lower id keeps the rendezvous, so the holder yields.
A rival with a higher id loses it, so the holder claims again: it binds a new beacon, and then closes the old one.
After two claims against the same rival, the holder yields to it, so a relay that keeps the older claim cannot hold two groups apart for ever.
Three answers of `Reached` or `Unknown` in a row also make it claim again.
Two answers of `Ours` in a row end a contest.
A contest belongs to one beacon and ends with it. Only a claim again gives it to the next beacon.
The model in `beacon/holder_contest.rs` ends a contest of k holders within k + 2 asks, on each rule that a relay can use to pick the claim that it serves.
A flag from a proven holder with a lower id brings the next ask to now.

**A member that holds nothing asks only while it knows no holder.**
A holder says in its `PeerInfo` that it holds the rendezvous.
Its word counts while the member has a link to it, and for 45 s after its last frame (`HOLDER_WORD`).
When the word of the last known holder ends, the member asks at once who serves the rendezvous.
It claims after 2 free answers in a row, and the second ask starts at the next reclaim tick.
The reclaim window (`RECLAIM_WINDOW`) says when the first of the 2 asks can start, and the second one follows it after the window too, however long the first one took.
An ask gives an answer only if its prober had a way to a holder: its relay is connected, or a lookup of the mesh finds a holder with no relay (mDNS or the DHT) and the prober has an address that another host can reach.
With no way the ask is no reading (`no_way`). It claims nothing and moves no wait, and the count of free answers starts again. A holder that reads it keeps its beacon and the counts of its contest.
Only an ask that hears no word of the far side can have no way: a refusal proves one, also when it comes before the relay counts as connected.
Each ask ends in one of these ways:

| End of the ask | Answer | Before a claim | For a holder |
|---|---|---|---|
| The beacon names another member | `Rival` | Held | The contest |
| The beacon names the member that asks | `Ours` | Free | Its count of `Ours` |
| A connection with no valid frame | `Reached` | Held | 1 of 3 to claim again |
| The far side ended the dial | `Unknown`, `dial_or_alpn_refused` | Refused | 1 of 3 to claim again |
| The dial failed on this side, with a way | `Unknown`, `dial_failed` | Refused | 1 of 3 to claim again |
| No word in the time of the ask, with a way | `Unknown`, `no_connection` | Free | 1 of 3 to claim again |
| No word, and no way | `NoWay` | No reading | No count |
| The state that asked is over, or the node leaves | None | Nothing | Nothing |

`Held` ends the row of refusals and makes the wait of the next heal tick longer.
`Free` ends that wait, and the second one in a row claims.
`Refused` keeps the wait, drops a free reading before it, and brings the next ask 1 s later.
A member that holds nothing reads `Ours` from its own old beacon, which it gave up and which is not closed yet: no other member holds the rendezvous, so the reading is free.
A dial fails on this side when the id has no address: the mesh has no relay rung, and no lookup found the holder.
Such an ask ends before the time that a holder has for its answer, so it is not a free reading: only 5 s of them lead to a claim. A socket that sends nothing ends no dial, so it is silence.

An ask ends when 2 times are over: 5 s from its start (`HEAL_PROBE`), and 4 s for the answer of the holder from the connection of its relay (`HOLDER_ANSWER`).
So in a mesh with the relay only, no ask leads to a claim while the relay is away. With mDNS or the DHT beside it a member can claim then, and the contest ends a second holder when the relay is back.
A member that has no link yet claims only after its grace (`cohost_grace`), whichever tick starts its asks.
The grace gives the members that have links the time to claim first.
The asks of each of them start and end at times of their own, and a member with no link learns of their claim only from its next ask.
With no grace it can claim close to one of them, and the mesh then has 2 holders until the contest ends.
An answer that names a member of the mesh owes no return to the rendezvous.

**An answer counts only for the state that its ask started for.**
An answer comes up to seconds after its ask, and it goes to one of three states: the free readings before a claim, the contest of the holder, or the asks of the later relays.
Each state has a generation (`lookup::Generation`), a state that starts anew has a new one, and the ask carries the generation of its state (`beacon/ask.rs`).
The event loop drops the answer of an ask from another generation, and it ends such an ask at once so that the next one can start.

**A holder keeps a door on every relay of the list.**
A door is a small endpoint with an identity of its own for each relay, derived from the seed of the mesh and the relay URL, so only a holder of the seed can compute it (`beacon/doors.rs`).
It has 1 relay, no IP transport, no lookup, and small limits: 1 stream, windows of 1 KiB, 16 open connections and 32 attempts at once.
A member with no link to another one knocks on every door at once, from its own endpoint, at its start, in its reclaim window and on its heal tick (`beacon/knocker.rs`). A member that stays alone knocks at longer and longer waits, up to 1 round each 40 s, so that the next answer of a door comes before the last one stops counting for the join reason of §6.5, and a new loss of its links starts at the short one, never sooner than 3 s after the last round. While the answer of a door holds its claim, at most 30 s, and no answer of another holder makes that longer, the rounds stay 3 s apart, so a holder that has no room yet takes it soon after.
The knock is 1 byte on `habilis-mesh/door/1`, which says whether the joiner needs a `WebRTC` lane, and the answer is 33 bytes: the endpoint id of the holder, then 1 byte that says whether it has a free connection (0) or is at its connection ceiling (1). A byte that a joiner does not know reads as free, so a later version can add one. The holder says what its links are at the time of the answer. A door whose own slots are all taken closes the connection instead: that is a busy door and not a full holder.
The holder then dials the joiner over every relay of the list: the direction is from the holder to the home of the joiner.
That is no guarantee of a link: until iroh 1.6, a relay of the list that refuses a node can, after a while, also stop what that node sends through the other relays (§6.5).
The link is a `Neighbor` request below the connection ceiling, and at the ceiling at most 1 `Join` in 15 s.
A joiner takes 1 knock that leads to a dial in 15 s, and a node at most 8 at once and 1 more each second.
An answer that names a holder outside the mesh of the joiner holds its claim of the rendezvous back for 30 s, once for each holder, so that no second group forms.
A hold starts the free readings anew, so a claim after it needs 2 free answers from after its start.
The hold ends at a link to a member. When the holder dies after its answer and before the link, the hold ends after its 30 s, and the claim window opens at once.
What a knock made, its address and its dial, is taken back when no link comes in 30 s.
A knock keeps to the limits of the `WebRTC` lanes of the members and evicts nobody, neither at its start nor when its round ends: with no room left by then, the new session is given up.
When the joiner's own offer replaces the round of the door, that round is one of a member like any other, and can evict as before the doors.
A knock that leads to no dial costs the joiner nothing: no cooldown, and no place in the budget of the node.
**Known limit:** a holder on a lookup-only mesh at its direct ceiling makes no probe for a knock, so the door does not link that joiner. It joins as it did before the doors.
A holder keeps in its address book the address of the last 32 joiners that knocked and were new to it.
With no answer the joiner claims as it did before, so a holder with no doors is joined as before.
A mesh on the loopback port ladder, one with no relay and one with a single relay have no door.

**A holder also looks at the later relays of the relay list.**
A relay that is full keeps its clients and refuses new ones.
Its clients stay on it, and the beacon too.
A joiner that it refuses takes the next relay of the list that accepts it, finds nobody there, and claims the rendezvous on that relay.
The joiner cannot reach the first relay, so only the holder on that relay can find the joiner.
At most once a minute, a holder asks one later relay which member serves the id there (`beacon/later_rungs.rs`).
The relay after the one of its beacon gets every other ask, and the relays after that one take turns on the asks between.
With only one relay after its own, every ask goes to that one.
A holder on the last relay of the list asks nobody.
A holder never asks an earlier relay, because a beacon on a later relay returns to an earlier one by itself (section 5.3).
When the answer is a member outside the mesh, the holder links to it, and the two groups are one mesh.
The answer names that member and no address.
Its beacon is on the relay that was asked, and the member itself homes on its fastest relay, which can be another one, so the holder dials it with every relay of the list, which the members of a mesh share: iroh sends the first packets of a connection to each of them.
The link is a `Join`, which a member with a full view accepts too.
On a mesh whose relay carries no payload, the link waits for a direct path.
The holder probes the member over UDP first, and when that finds no direct path, the member can be a browser, so the next answer about it offers a `WebRTC` session.
An offer that fails is followed by a probe again at the answer after it, so probes and offers take turns.
With no `WebRTC` on the holder, every answer probes.
The first ask comes at least 60 s after the holder claimed: the wait starts at its first reclaim tick, and a probe that still runs delays the ask.
A first probe that misses waits for the next ask of the same relay.
That ask comes at least 2 minutes later for the relay after its own, at least 1 minute later when it is the only later relay, and later still for the others when there are 3 or more later relays.
The probe has 3 s to connect, and it can fail on a path that works: in the tests, the sends of a member that a full relay refuses were held while it dialled that relay, and the dial over the second relay took 13 s.
So on such a mesh no time is promised for the link.
A node at its connection ceiling starts no probe there.
A probe that started before can still end well, and then the `Join` that waits for it goes out, also at a full view.
The ask, and every `Join` that waits for it, end where the holder lets go of its beacon.
The relays of the list also stay in its address book for that holder.
This is no contest: both holders stay, because the next joiner that the full relay refuses needs the one on the later relay.
When the full relay has room again, the beacon on the later relay returns to it, and the contest leaves one holder.
A sign of a second group brings the next ask to now too.
Two things are a sign: a member that links to the beacon and that the holder does not know, and a LAN member that the holder is not linked to.
Flags and signs share one limit: the ask moves once per heal interval, so a burst of arrivals does not ask again and again.
A flag never makes a holder yield by itself: the answer of the ask decides.
A holder on another relay than the rival reads `Ours` and stays.
The return of a beacon (section 5.3) then brings the later one back, and the two holders meet on one relay.
A loopback mesh has no ask armed, so a sign changes nothing for it. The creator of a public mesh asks like every other holder: it is the oldest holder, so it is the one that can read a joiner that claimed after it. A creator that yielded probes before its next claim, as any claimant does.
The ask costs one throwaway endpoint for each heal interval (240 an hour), and it never rebinds the beacon.
The old rule shed and rebound the beacon on a timer, and a rebind is the suspected road into a `recvmsg` spin.
A permanently alone topic peer made about 138 rebinds an hour before the ramp existed, and about 8 an hour with the 300 s cap.
Measured on a local relay: a lone topic peer ran for 1 hour (1 run) and used about 20.9 s of CPU, with no spin, 37 to 39 file descriptors and 12 to 14 UDP sockets.
The number of asks in that run is not known: its log holds no beacon line, so none were counted. A topic peer arms an ask every 15 s by the code, so about 240 are expected.
The old rule ran for 20 minutes (1 run) and used about 6.4 s of CPU (about 19 s an hour), with 37 file descriptors and 12 UDP sockets.
The cost of the ask was measured apart, in 3 runs of a lone served holder (100, 300 and 1000 asks, the 300 at a load of up to 96): every ask read `Ours`, and the file descriptors went from 20 to 24 or 25 in each run, the same rise for 100 asks and for 1000.
The UDP sockets were not counted in those 3 runs.
A local relay has no loss and no fault, so the rate of `Unknown` on a real relay is not known from that data.
A claim again binds a new endpoint with a new `WebRTC` handle, so a browser tab that negotiates with the old beacon loses the round.
A round is with one beacon. A member with no link reads the rendezvous again and again, and each answer names the beacon: the same beacon ends nothing, and another one ends the round, detaches the session that has no link yet, and gets an offer at once.
A tab whose rendezvous link drops offers again at once too, and on the next heal tick.
A joiner that claims on an old free reading holds a newer claim than the members that claimed before it.
The relay serves the newer claim, so only an older holder can read it, and it reads it at its next ask.
Let P be the heal interval (15 s).
An older holder asks at most P after the relay serves the claim, and the action of its answer applies at most `HEAL_PROBE` (5 s) after the relay of the prober is connected. An ask that gets no answer is not later than that: the answer goes out before the prober closes. A close in the middle of a handshake drains for about 3 s, and the end of the run waits at most `RENDEZVOUS_CLOSE` for it.
The model in `beacon/holder_contest.rs` counts periods of P.
The period model takes it that the relay serves a claim in the period of the claim.
Under that condition, for 2 holders it ends the contest within 4 periods (60 s), on each relay rule that it tries.
If the relay serves a claim 16 ticks or more after the bind, the 4 periods do not hold.
A holder can act on the answer of the period before: a probe has a budget, and a claim takes time.
Then all holders can yield, each on an answer that the yield of the other has made old.
Nobody holds the rendezvous for 2 periods (30 s, `RECLAIM_PERIODS` in the model), and the first member that claims holds it, so it is not always the holder with the lowest id.
The bound is then 7 periods (105 s) for 2 holders.
These bounds are read from the model. No host has measured them.
A scratch model with ticks of 1 s, which is not in the repository, read 30 ticks for 2 holders that claim together, and 33 ticks when the relay serves a claim 4 ticks late and the 2 claims are 3 ticks apart.
When the relay serves a claim 14, 16 or 20 ticks late, the scratch model reads up to 52, 61 and 65 ticks for 2 holders, and up to 82, 91 and 94 ticks for 3, and an old answer adds up to 2 to 4 ticks for 2 holders and 4 to 6 ticks for 3.
On a relay that serves the newest claim, the lowest id wins in each case, and no case has nobody holding the rendezvous.
On a relay that alternates between the newest and the oldest claim (`Flip`, not measured), some of these cases do not end.
The ask timer starts when the bind returns (`arm_holder_probe` in `daemon/cohost_arm.rs`), and the relay serves the claim later, by a delay that no host has measured.
No log line marks that moment, so no host value of that delay exists.
The 2 log lines `rendezvous read free twice: claiming` and `beacon assumed` of one node bound the local bind only.
The log line of a holder probe has the fields `node`, `kind`, `cause`, `rival` and `action`, each one word, and `-` for a field that does not apply.
The INFO line has a `kind` of `rival`, `reached`, `unknown` or `no_way`.
An answer of `ours` writes the DEBUG line `holder probe: ours` and no other.
The 16 words of `cause` are `dial_or_alpn_refused`, `dial_failed`, `no_connection`, `no_frame`, `frame_wrong_length`, `frame_not_an_id`, `no_stream`, `frame_not_read`, `prober_not_bound`, `probe_task_ended`, `cancelled`, `no_busy_rung`, `rung_answered_as_id`, `no_rung_answered`, `nothing_to_dial` and `no_record`.
A claim writes `rendezvous read free twice: claiming` at its start. It ends with `beacon assumed`, or with `rendezvous claim ended with no beacon` and a `cause` of `slot_taken` or `no_bind`.
A test pins each word and each line as written, because the soak counters and the analysers parse them.
Each mesh has its own mDNS service: `hn1` and 12 characters that follow from its topic (`lookup/lan_service.rs`).
The nodes of an mDNS service answer for each other.
The endpoints that belong to no mesh, as a blob server and a stream node, share the service `hn1-no-mesh`.
An injected endpoint speaks in the service of each of its meshes, and in none while it has no mesh.
On a LAN, a member that sees a member of its mesh asks it to be a neighbor, at most 8 times a minute (`MAX_LAN_GRAFTS_PER_MINUTE` in `gossip/lan.rs`).
The mDNS record does not change again, so no event comes for a request that was refused or lost.
A member that was asked and is still not a neighbor is asked again from the heal tick: after `RETRY_FIRST` (60 s), then every `RETRY_STEADY` (300 s).
A neighbor is not asked again, and a repeated request counts against the cap of 8.
The rendezvous endpoint never authors application messages, and it is never a directed target.
It accepts no unicast, so a member cannot probe it for a direct path; its accept gate is what keeps its link off the relay.
A member holds the rendezvous link only while it needs it.
Once it has three links to other members it tells gossip to leave the rendezvous.
The beacon then learns that the member left on purpose, keeps no claim on it and does not dial it back.
Gossip closes the link itself. Once the link is closed and the rendezvous is not wanted, the heal tick detaches the `WebRTC` session. A close from the member's side would reach the beacon as a lost connection.
This frees a direct-peer slot and a place in the beacon's gossip view for the next joiner.
It comes back in four cases:

- It has fewer than three links (`RENDEZVOUS_RELEASE_LINKS`).
- For two minutes (`RENDEZVOUS_COMEBACK`) after the sweep removed a silent roster peer, because a partition may have split the mesh and the rendezvous is where the islands meet again.
- For the same two minutes after a ladder walk or a probe read a holder of the rendezvous that no member of its mesh is known to host.
A member says that it hosts the rendezvous in its `PeerInfo`, and only a proven sender is believed.
The flag is dropped when the member goes silent or leaves, because a holder that crashes never says it again.
- When its periodic return falls due: `RENDEZVOUS_PERIODIC_RETURN` (600 s) after it let go, plus up to half of that from its endpoint id, so that n members do not come back together. The heal tick pays it like an owed return: it is wanted for `RENDEZVOUS_COMEBACK` (120 s) and no longer, and the next one is due a period later.
The value is the Tuning field `rendezvous_periodic_return`.

A node that came back for the second, third or fourth case stays `RENDEZVOUS_DWELL` (30 s), then lets go again.
The member that hosts the beacon keeps its link, so that the beacon's view is never empty: a joiner is introduced to the mesh through that view, and without it the mesh splits into islands that never meet.
The beacon's admission table knows the gossip neighbors of the beacon, so at its cap it evicts none of them.
It never evicts the member that hosts the beacon, from the first session of that member on, and that session takes no unit.
It answers the next offer of a peer that it evicted, because it can be the only way into the mesh for a joiner.

### 5.5 The loopback ladder

A private mesh has a ladder of eight loopback ports, derived from the seed.
The lowest live rung wins: the beacon is the member that holds the first rung that no other mesh holds.
The walk of a member reads the ladder from rung 0, and it never waits:

- It tries to bind the rung. A rung that binds is the beacon.
- A rung that does not bind is read from the verdict map of the member. A probe task dials the rung from a throwaway endpoint, with no lookups, and reports one of four answers: `Ours` (the beacon of this mesh), `Foreign` (another service: the verifier of the dialer rejected the key of the listener, iroh says that the identity differs, or the listener closed the dial because it serves no protocol of it; only the router of a rendezvous accepts on it, and the router sets its protocols before its first accept, so a beacon of this software never sends that close), `Refused` (a listener answered and ended the dial without proving an identity or another service: another close, a refusal, a reset, a version mismatch, or an alert of the dialer that is not about the key) or `NoAnswer` (a timeout, or nothing to dial).
- `Ours` is a holder that is not this member. The member stays a peer.
- `Foreign` binds the next rung at once.
- `Refused` and `NoAnswer` bind nothing in that walk. A rung that has said nothing, or has refused, in two reports that are at least `RECLAIM_WINDOW` (6 s) apart is read as foreign. One report alone is not a window, however late the walk reads it.
- A busy rung with no fresh reading gets one probe task, one attempt of `RENDEZVOUS_PROBE` (1 s). All busy rungs are probed in parallel, so eight silent rungs resolve in one window, and the event loop never waits for a probe.
- A reading is fresh for one heal tick (`HEAL_INTERVAL`, 15 s). The time of the first silence is kept across probes, and it restarts after a gap of three heal ticks.
- A watch of silence starts at the first report of silence and ends once, at the first report that comes a whole `RECLAIM_WINDOW` later. If it started before the end of a reclaim window, its end gives one claim: the member binds the next free rung then, and does not wait for a heal tick.
- When every rung is read as foreign, or as silent for the whole window, no member can serve the rendezvous. The member logs a warning and gives its sink one `NodeEvent::Info` that names the number of ports. It repeats both after `NO_RUNG_REPEAT` (300 s) and not before.

A holder checks the ladder at every heal tick:

- A holder above rung 0 asks whether a lower rung answers as `Ours`. It sheds its beacon on that answer only. A rung that says nothing, refuses, or is free is not an answer. After the shed, its next walk reads that rung as the holder. If no member of its mesh is known to host the rendezvous, the member then owes a return to it (section 5.4).
- A holder asks whether its own rung still answers as `Ours`. It sheds its beacon on the second consecutive reading that is not `Ours`, never on the first, and then claims again. The check does not see a beacon whose endpoint answers while its gossip is wedged.
- The holder of rung 0 is never asked to yield: the lowest live rung wins.

A loopback mesh has no periodic ask. The two checks above are its repair of a second beacon, which can stand up when a host is too loaded to answer.

## 6. The engine at run time

### 6.1 Three calls

The full lifecycle of a node is three calls:

1. `Params::resolve()` turns user input into a resolved parameter set.
2. `setup_mesh(kind, params)` builds everything and returns an opaque `EventLoopConfig`.
3. `Node::spawn(...)` starts the event loop, or `run(...)` when the consumer owns the task.

`SetupKind` has three variants: `Create`, `Join`, and `Topic`.
Create mints the seed and stretches the password, because the salt is the seed.
Topic setup makes the first peer claim the beacon eagerly, because a topic mesh has no distinguished creator.

### 6.2 Driver modes

`DriverMode` is the single branch between the two ways to drive a node.
`Cli` binds the control socket, registers the termination signal handlers, and exits the process on quit.
`InProcess` takes typed requests over channels and returns cleanly.
It registers no signal handler: the program that embeds the node owns the signals of its process, and calls `Node::leave` when it wants a graceful leave.
A browser node and an embedded node are always `InProcess`.

### 6.3 The event loop

The engine is one `tokio::select!` loop in `crates/habilis-network/src/daemon/event_loop.rs`.
The loop does three kinds of work: it reacts to external inputs, it runs time-driven maintenance, and it shuts down cleanly.

```mermaid
flowchart LR
    subgraph Inputs
        G["gossip events"]
        U["unicast frames"]
        I["IPC commands"]
        S["session requests"]
        W["relay rung watch"]
        Q["quit signals"]
    end
    subgraph Timers
        T1["alive / sweep"]
        T2["heal / reclaim"]
        T3["backfill retry"]
        T4["state refresh"]
        T5["link-state"]
    end
    L["one select! loop"]
    Inputs --> L
    Timers --> L
    L --> H["app hooks (NodeDriver)"]
    L --> E["sink events (NodeSink)"]
    L --> N["network sends"]
```

Gossip frames and unicast frames funnel into the same ingest path, so validation is identical on both planes.
Each loop iteration ends with a drain of surfaced app events.
**Repair between heal ticks.**
The heal tick runs every 15 s.
A faster reclaim ticker (400 ms) repairs in a window of 6 s (`RECLAIM_WINDOW`), and of 1 heal period after a wake.
The window opens at the start of the loop, on a lost link, and when the heal tick sees that the process woke from a stall or a suspend.
A suspend stops the ticker of the heal tick too, so the reclaim ticker reads the wall clock against the last heal tick (`daemon/state/heal_anchor.rs`), and runs the heal tick at once after a suspend.
The window of a wake re-grafts only, and walks no claim: the relay can still be away, a probe of a mesh with mDNS or the DHT then reads the rendezvous as free, and 2 such readings at the pace of the window would claim a second beacon.
Claims after a wake stay on the heal tick, which walks none in the window either, and the verdict of a probe before a claim that was in flight through the freeze is not read.
A link that is lost after the wake opens a claim window, as at any other time.
The end of the word of a holder opens one too, but not before the window of the wake is over.
A member that never linked has no link to lose, so after that first window of a start or a wake it tries the rendezvous again after about 1, 2, 4 and 8 s, each wait with a random spread of a fifth either way (`daemon/join_retry.rs`).
A try grafts the rendezvous as the heal tick does, and claims nothing.
It offers a WebRTC session only where the member already offers off the heal tick and holds none: a try never reads a session as stale and never arms the offer fallback.
The 4 tries end at the first link, the one to the rendezvous included, and do not repeat by themselves, so a member that stays alone does 4 tries more for each start or wake, and no more work after them.

On exit the loop sheds the rendezvous endpoint with an orderly QUIC close.
Peers then see an immediate neighbor-down event instead of an idle timeout.

### 6.4 State layers

`EventLoopState` is layered, and only specific events write each layer:

- **Transport layer** — live gossip links and remembered endpoints. Only neighbor-up and neighbor-down events write the link set. Cooldowns make sure that a flapping peer cannot start a mesh-wide connection storm.
- **Membership layer** — the roster, keyed by author key, with the nickname of each key, last-seen times and self-advertised endpoints. A member key binds the nickname that it proved (section 7.7). A nickname that no member key proved is a label, so two live keys can use it.
- **Heartbeat layer** — the quiet set for peers past the keepalive window.
- **Presentation layer** — the surfaced subset of the roster, behind the join-horizon gate.

### 6.5 A joiner that has no link

A node that joins by id, by invite or by topic says why when it has no link to a member 20 seconds after its start.
The sink gets `NodeEvent::JoinStalled` with a `JoinStall` cause.
A link to the rendezvous is not a link to a member.

The first cause that holds is the one that it gives:

| Cause | When it holds | What to check |
| --- | --- | --- |
| `NoRelay` | The mesh looks for members through a relay, and this node has no relay connection. | The network, the firewall and the relay address. |
| `HolderFull` | In the last 60 seconds a door answered (§5.4), and the last answer said that its holder was at its connection ceiling. | Nothing at first: the node keeps trying. If this stays, the firewall and NAT too, because a blocked path can hide behind an old report. |
| `NoPath` | In the last 60 seconds a remote endpoint proved itself: a handshake with it completed, in either direction, whatever closed the connection after it. A link to the beacon of another holder also counts, while it lasts. Once this node has begun to bind a beacon, the rendezvous identity no longer counts in either way. | The firewall and NAT, or let the relay carry data. |
| `NobodyAnswered` | Neither of the above. | That a member is online, and that the id or the topic is right. On a topic this is normal, because the node can be the first one. |

Four limits of the hint are known.
Until iroh 1.6, a relay of the list that refuses connections stops, after a while, what this node sends through the other relays too.
The doors then give no more answers, so `HolderFull` ends 60 seconds after the last one.
A joiner that has taken a beacon of its own knocks no more, so `HolderFull` ends 60 seconds after the last answer of a door.
An endpoint outside the mesh that completes a handshake counts too, and a peer that refuses the protocol during the handshake does not.

The node reads the cause again 5 seconds later and then every 15 seconds, and it sends the event again only when the cause changes.
The first link to a member ends the watch, and a linked node does not wake for it.
The creator of a room, a loopback mesh and a directory mesh have no watch.
A user does not join a directory, and an empty one is normal.
The event changes nothing else: the node joins and retries as before.

The membership API carries it as JSON, so the `wasm` package shows it too:

```json
{"kind":"join_stalled","cause":"no_relay","text":"No link to a member yet: this node has no relay connection. Check the network, the firewall and the relay address."}
```

The C ABI has no event channel, so a C caller does not get it.

## 7. Message plane

### 7.1 The wire envelope

A message is compact one-line JSON.
The envelope carries a version, an id, a kind, the mesh id, the author nickname, a timestamp, the body, the author public key, and a detached Ed25519 signature.
On the wire these are two text fields, `pubkey` and `sig`.
In memory they are one optional pair, `Message::signer`, so a message has both or neither.
The parser rejects a key with no signature and a signature with no key.
The signature covers the canonical form of the message with the key and signature fields empty.
Unknown keys must be ignored, which leaves room for extension.

The parser gates on an **exact** version match, `18.0`.
A frame of another version is refused by its version, also when the frame fails to parse on a field that the version changed.
A `13.0` peer and a `14.0` peer drop every frame of each other.
Version `13.0` made the recipient of a directed frame an author key: `to` holds 64 lowercase hex digits, and a nickname there is a parse error.
The `to` field is part of the signed kind, so the signature binds the recipient.
Version `17.0` made the shared state one signed slice for each author.
A `16.0` peer sends an automerge change in a `state` or `meta` frame, so a `17.0` build refuses its frames by version.
Version `18.0` added the digest kinds `SliceRoot`, `SlicePull`, `SlicePageRequest` and `SlicePage`, and removed the resend trailer.
A `17.0` peer carries no digest kind, so an `18.0` build refuses its frames by version.
The crypto byte-domains are mixed into every signature and derivation transcript.
A silent domain change makes verification fail invisibly, and the exact gate turns that into a loud rejection.

### 7.2 Message kinds

| Kind | Purpose |
|---|---|
| `App { tag, to, corr }` | Every application payload. The engine dispatches on the opaque tag. |
| `Presence { joined \| left \| alive }` | Arrival, departure, keepalive. |
| `PeerInfo` | A signed card with the self-advertised endpoint and the seal key. |
| `Ping`, `Pong { to, probe }` | Reachability rounds. A pong names the ping it answers. |
| `ProofRequest { to }` | Unicast, or the mesh between 2 sessions of 1 nickname with no path. A node asks one session, named by its author key, for the proof of its member. The session answers with its `joined` frame. |
| `State` | One signed slice of its author on the `state` channel. |
| `Meta` | One signed slice of its author on the `meta` channel. The shape is the same as `State`. By convention it holds the metadata of the mesh. |
| `SliceRoot { to }` | Unicast to one linked neighbour. It holds the root of the digest of each channel: a hash and the number of pages (section 7.5). |
| `SlicePageRequest { to, channel, index }` | Unicast. A node asks a neighbour for one page of the digest of one channel. |
| `SlicePage { to, channel, page }` | Unicast. The answer to a page request. A page lists rows of an author key, a version and a content hash. |
| `SlicePull { to, channel, keys }` | Unicast. A node asks a neighbour for the slices of the listed author keys. The neighbour answers with the original signed slice frames. |
| `LinkState` | The multihop link vector. Ephemeral. |

### 7.3 Size budgets

`MAX_MESSAGE_SIZE` is 3840 bytes, under the iroh-gossip limit of 4096 minus its header.
Gossip drops an oversize message silently, so the engine enforces the budget before send.
A compile-time assertion in `crates/habilis-network/src/gossip/mod.rs` ties the two constants together.
A logical body can reach 64 MiB through sharding (section 7.6).
Bulk transfer is not the job of gossip, because gossip re-broadcasts every frame.
Oversize payloads go over the `blob` side channel, point to point, on their own ALPN.

### 7.4 Two planes, one ingest path

The send decision is one function with three outcomes:

```mermaid
flowchart LR
    M["outbound message"] --> D{"sole addressee?"}
    D -->|no| B["Broadcast: iroh-gossip"]
    D -->|yes| K{"endpoint known?"}
    K -->|yes| UC["Unicast: QUIC stream on habilis-mesh/unicast/2"]
    K -->|no| UN["Undeliverable"]
```

A broadcast rides gossip.
A directed message rides the unicast QUIC channel only, and gossip never carries it.
A directed message names one author key, not a nickname.
The endpoint of that key is the first source that has one:
- the dial hint that the key made;
- the endpoint that the key proved in its `PeerInfo`;
- the endpoint that the key sent while another live key held its nickname.

A quiet key keeps its endpoint, because a quiet peer can return.
An endpoint that another key has proved is not an address of the old key.
The engine can pass a directed frame of another key to `NodeApp::on_app_frame`.
An app must act on it only if `to` is its own key (`HandlerCtx::our_pubkey`).
Another key that uses the same nickname must not act on it.
A relay forwards a directed frame of another key and keeps no copy of it.
No backfill carries a directed frame.
The engine keeps no log of messages and no log of tasks.
A member with no link yet keeps its broadcasts and sends them at its first link.
A member that had a link and has none now gives its broadcasts to gossip.
Gossip offers a message to a new neighbour for 30 s (`message_cache_retention` of the `iroh-gossip` fork).
So a broadcast of a member that lost all its links reaches the others only if a link is back within about 30 s, and the send reports no error.
A directed send that cannot go returns an error to the caller.
The bytes are the same canonical message on both planes.
The receive path is one pipeline for both planes:

```mermaid
flowchart LR
    IN["gossip event or unicast frame"] --> P["parse + version gate"]
    P --> SE["self-echo drop"] --> RATE["rate check"] --> OBS["lifecycle observe"]
    OBS --> GATE["mesh gate + decrypt"] --> DD["cross-transport dedup"]
    DD --> SH["shard reassembly"] --> UNSEAL["unseal directed body"]
    UNSEAL --> DIS["dispatch by kind"]
    DIS --> APPH["NodeApp::on_app_frame"] --> SINK["NodeSink::emit"]
```

Signature verification, the mesh gate, and dedup are identical on both planes because the planes share this path.

### 7.5 Backfill of a newcomer

A member sends its own slice of each channel to a newcomer.
The frame is the original signed frame of the member, so the newcomer checks the signature of the author.
One frame goes for each channel that the member wrote.
A member owes the backfill to a peer that joins and to a peer that returns from quiet.
A send that finds no path keeps the peer owed.
The retry tick sends again.
A peer stays owed for 90 s at most.
A proof answer to the newcomer opens a path, so the slices go at once, with a dial back.
The backfill starts a newcomer. The digest round repairs the loss that comes after it.
The sync is pull-only. A node never pushes a slice that it thinks a peer lacks.
A node sends a frame again only when a peer asks for it: with a pull (below) or with a shard repair (section 7.6).

The digest round has four steps:
- On each backfill tick (10 s), the node sends one `SliceRoot` frame by unicast to each linked neighbour. Gossip does not carry it.
- If the root of a neighbour differs from the root of the node, the node waits. The wait is about 1 s plus a random delay of up to 500 ms. The live frames in flight land in this time. Then the node compares the roots again. If they agree now, the round ends.
- If the roots still differ, the node reads the digest of the neighbour page by page. It reads at most one neighbour on each channel at a time. For each page it sends a `SlicePageRequest`, and the neighbour answers with a `SlicePage`. The node asks for the next page 1.25 s after a page, because a page costs the neighbour two answers.
- For each page, the node sends one `SlicePull` with all the keys of the page that it would take. The node would take a key in these cases:
  - The store lacks the key.
  - The store holds the key at a lower version.
  - The version is the same, and the hash on the page is lower.

  The node pulls no gone key. It pulls no key of which the store keeps no slice (see section 8.1).

The round takes a root or a page only if it comes by unicast from a roster peer.
It takes a page only if the node asked for it, from the same connection, within 5 s.
A request that gets no answer within 5 s ends. The next root of that neighbour starts the reading again.

A page holds as many rows as fit one message: `MAX_MESSAGE_SIZE` less the page overhead of the session, divided by 160 bytes for a row, and at least 1 row.
A pull holds the keys of one page, so it never holds more keys than a page has rows.
A page is never sealed, so a sealed store and a plain store of one session have the same row count.
The row count depends on the mesh id and the nickname of the session, so two nodes can page with different counts.
A pull holds the keys of one page of the holder. The holder serves at most one of its pages, so the counts do not have to agree.
A neighbour that gets a pull looks up the first rows of distinct keys and ignores the rest. The asker pulls the rest at its next round.

A node limits the answers that it gives, so one peer cannot take the whole service:
- A node gives at most 8 answers to one endpoint on one channel in a window of 5 s. A `SlicePull` and a `SlicePageRequest` each count as one answer. A request to another key, or for a page that the node does not have, spends no answer.
- A node gives at most 32 answers in a window of 5 s, whoever asks.
- The count is by endpoint, not by author key. An author key costs nothing to make, so a key would let one peer take every answer of a window.
- A request over the budget gets no answer. The asker asks again at its next round.

A node limits the pulls that it has open:
- A node has at most 8 times the row count of open pulls for one neighbour, and at most 1024 open pulls in all.
- An open pull ends when the slice arrives, or after 5 s. A key whose pull ended can be pulled again at once.

### 7.6 Multipart bodies

Bodies above the frame budget split into shards.
The reassembly store budgets by bytes, never by shard counts, so a forged total costs the sender shards, not the receiver memory.
Only new shards refresh the staleness clock, so resends cannot keep a dead group alive.
Large groups repair through a directed shard-repair request that a sender-side cache serves.

### 7.7 Member key and nickname

A node holds two keys.
The session key is new at each start. It signs the frames, it names the slice of its node, and it seals the directed frames.
The seed of the member key is stored in `<state>.key` (mode 0600) and does not change. The member key of a mesh is derived from the seed and the mesh id, so one state path shows another member key on each mesh, and no two meshes are linked by the key. It signs one thing: the proof of a session.
The proof is a signature over the session key, the nickname, the mesh and the run number. The run number is the time of the start in microseconds, or 1 more than the last run of the path (`<state>.run`) when the clock is not past it.
A lock file `<state>.key.lock` is an OS lock that the node holds for its whole life. A second start on the same state path fails and names the file. A start that finds a holder that ends waits for it, 15 s at the most: the holder says so in the lock file as the first step of its shutdown, or the owner that the lock file names is gone. The line of the lock file is `<pid> <start>`, then `owner <pid> <start>` for a run with an owner, then `replaced` for a run that a newer run of its member replaced, then `ends`; it is all that a start reads about the holder. A node that leaves removes its state file. It keeps the key file and the run file when the run has an owner (`set_owner_pid`) or a state file that the caller named; a run with neither removes them with the state file. The run counter has its own lock file, `<state>.run.lock`, which a start holds for one read and one write of the counter. A start that finds it held tries again every 50 ms. The wait ends with an error when the counter file has not been written for 2 s, and in any case after 30 s. The write is read from the modification time of the counter file, with no link followed, so a file system with a coarse clock (FAT keeps 2 s) shows a write late, which the cap of 30 s bounds.
The state folder must be private to the user. If another user owns it (root excepted), or if its group or other users can write it and it has no sticky bit (as `/tmp` has), the start fails and names the folder, because another user could remove the key file, the run file or the lock while they are held. A folder that only the group can write is refused too, because a trusted group cannot be known: a folder at mode 0775 needs `chmod g-w`. The folders above the state folder are not checked. The state folder is checked by its path, and the files in it are opened by their path, so a folder above it that others can write without the sticky bit can swap the checked folder between the check and the open. This is a known limit: the fix would open the files relative to a handle of the folder that is opened with no link followed.
The `joined` frame carries the proof.
A node that holds a session with no proof asks the session for it with a `ProofRequest`, addressed to the session key, and the session answers with its `joined` frame.
The ask goes when the node admits the session: on its `joined` frame that has no proof, on the `PeerInfo` that gives its address, and on its `alive` frame.
The request needs a warm path to the session: a pooled connection, or a linked neighbour (the send dials it in the background). A node signs no request for an address that has no such path.
The exception is a session that claims the nickname of the node itself: with no such path, its request goes on the mesh, so the 2 sessions learn of each other with no link between them.
The answer to a request that came from the mesh, of a session of that nickname, goes on the mesh when no unicast goes to it.
The ask budget counts each request on the mesh under 1 destination, and the answer cap counts the answers.
Each other ask that finds no warm path waits. A bounded map holds the waiting asks (64 at most: a new one takes the place of the oldest, and a session whose ask was dropped is asked again at its next `alive` frame). An ask waits 30 s at most.
The ask goes when a path comes up: when the gossip link to the endpoint of the session comes up, when a frame arrives from that endpoint on a unicast connection, or at the 10 s sweep tick, which is the fallback. A session that has no gossip link and no connection of ours can still dial us: for a frame that arrives on its unicast connection, the ask goes by a dial back in the background, as for a linked neighbour, and the limits of the retry stay. A node with no waiting ask pays one comparison.
A session is asked once for each wait (30 s, then 60 s, then 120 s, then every 10 minutes for as long as the session is visible and has no proof), whatever number of frames come. A node sends at most 8 proof requests to one endpoint for each 10 s window, and the count is made before the request is signed: a peer that makes fresh session keys cannot set off a signature and a task for each key. In all, the requests after the first of an endpoint stop when 64 requests were sent in the window. The first request to an endpoint in a window is exempt from that limit, so one peer that uses all of the 64 cannot starve the other endpoints; the first requests have a limit of their own, 256 for each window. So a window holds at most 256 first requests plus the requests after them up to the 64, whatever the number of endpoints that have a path to the node (a link, a warm connection, or the endpoint that just sent a unicast frame). A session that claims OUR nickname (another member with its own key) is asked for its proof too, on any frame that it sends (a claimant that is chatty sends no `alive`, so its `PeerInfo` and its app frames count), by the same path and under the same budgets (its requests count in the 4 open asks for a nickname and in the reserve below): its answer is the frame that tells this node that another member holds the nickname, and the start `joined` of the claimant, which a node that is not yet its neighbor misses, is sent only once. The requests for a session that claims a bound nickname (a restart of the member that holds the name, or an intruder) have a reserve of their own: 64 for each window, outside the shared 256 and the 64, and at most 4 for each nickname, while the endpoint is under its 8 requests; so they go even when an attacker has used the shared budgets and filled the table. When the table holds only live counts, such a request goes out untracked (it counts in the reserve and in the work in all), and no live count is dropped for it. The limit of the reserve: an attacker that claims 16 bound nicknames with 4 fresh sessions each uses the whole reserve in a window, and the restart of another bound nickname waits for the next window (its request comes again then; no nickname is lost). The limit of the shared budget: an attacker that keeps more than 256 endpoints with a path asking in every window delays the requests for new members under free nicknames, which wait in the map below; it costs the attacker a connection for each endpoint. The count of an endpoint is kept for its whole window: the table holds 256 endpoints, drops only a count that is outside its window, and a request from an endpoint that the full table does not track waits in the map below. An ask over the budget waits in the same map as the asks that wait for a path, and goes when the window has moved.
A member signs its answer once for each run, and each asker by unicast gets that same frame. The member holds that frame once, so the answers of a join wave do not spread through the mesh as new frames.
A calm mesh carries no proof bytes beyond the `joined` frames. A host with no files (the browser) holds no member key and sends no proof.

A stable member is the same node that starts again on the same state path: a leave and a join on that path keep the seed and the run counter, so the member key of a mesh is the same, and the run number is higher.
The member does not depend on the process that runs it. An agent that restarts is a new process with a new owner, and it takes the same key from the same path, with a higher run number. The key lock allows one live node for each path on one machine. A key file that is copied to a second machine makes two nodes one member, and the newer run takes it. The older node reads the proof of the newer run, records that run as its own count, says the goodbye of its own session, leaves the network and sends nothing more: it emits `NodeEvent::Superseded` and answers only its app, until a quit or the end of its session. Its state file has `superseded_by` (the number of the newer run) and a `peer_count` of 0, so that its app still finds it and no reader shows it as a member. After that run ends, the file also says that it is not ready. A replaced run removes nothing at its state path, neither when it ends nor with no owner and no named state file: the member lives on in the newer run. So the last start wins: a later start on the older path counts from the recorded run and takes the member back. Two copies of one path get the same run only when neither clock is past the recorded run, and then neither node is told: do not start two nodes from one path at the same time.
A member is stable for as long as its files live: the default runtime base is under `/tmp`, so a reboot, or a sweep of `/tmp`, ends it. The seed stays readable by every process of the same user for as long as the file lives, and a copy of it lets a process sign a higher run and end the session of the real node. The key links the runs of a node: the key of a mesh is derived per mesh, so two meshes are not linked by it, and a caller that wants two runs not to be linked uses two state paths.
One runtime base holds one live daemon for each mesh and nickname. The chunk folder, the control socket and the tracing log are named by the mesh and the nickname alone, so a start takes the lock `<runtime base>/locks/<mesh folder>-<nickname>.lock` before it creates any file, and a second start of the same pair is refused at once with the pid of the holder, whatever state file it names. A start that comes right after a leave meets no holder, because the leave waits for the daemon to end (`wait_daemon_lock`). The key lock of a state file refuses at once too.
The locks folder is a registry of the daemons. It has mode 700 and nothing removes its files: it stays until the runtime base goes (a reboot, or a sweep of `/tmp`), one small file for each mesh and nickname that was used. The daemon writes one line of JSON into its lock file after it took the lock: `{"pid":N,"start":N,"mesh":"<mesh id>","nickname":"<nickname>","state_file":"<absolute path>"}`. `start` is the start of the process (`ProcessStart`), and `state_file` is the real state file, or the default path of the pair when the run has none. `habilis_network::runtime` gives `registry` (the lock files), `read_record` and `DaemonRecord::state` (Live, Gone or Unknown, from the pid and the start, with no lock), and `wait_daemon_lock` (blocks until the daemon of a lock file ends). The record is a hint, and a reader takes no lock. A clean stop removes the socket and the chunk folder of the daemon. After a crash the next start of the same pair cleans its member: it unlinks the stale socket, clears the chunk folder, and writes its state file again; a restart with another state file leaves the old state file where it was.
A roster row shows the member key as `member`, and the snapshot shows our own as `own_member`. A row shows a member key only when a proof that the node verified for exactly that session, and for the nickname of the row, is held as active. A pending proof, a proof for another nickname, and no proof show `null`. `null` means that no proof was verified, and it never shows a key that a peer wrote in a card or in the meta document.
What the binding covers: a nickname is protected only while a session of its holder is in the roster. After the holder leaves, the name is free again for any member, so a reader that must keep the name for one member pins the member key for each nickname: the pinned key then refuses another member under that name, also after a leave.

A nickname is bound to the member key that proved it, while a session of that member is in the roster, live or quiet.
- A session that claims a bound nickname with no proof of that member is not admitted. Its presence, ping, pong and link-state frames are dropped. Its data frames are stored and relayed and change no roster entry.
- A second member with another member key gets the join error: its proof is not held, and a node that holds the name does not admit its session. That node asks the session for its proof with a request that names the holder, and so tells it that it is refused.
- The node of the second member raises `NicknameHeld` when a first peer refuses it. When only the other node of the nickname refused at first, it raises it once more at the first refusal of a member, because that one says which node must change. `name_refusal` gives the number of peers that refuse it at that moment. A refusal that is not said again ends after the alive timeout. A request counts only for the session key that it names, and each run has a new session key. A peer of an older version does not say it.
- A nickname that no member key proved is free. A session with no proof is admitted and binds nothing, so two live keys can still use it.
- When the proof of a member binds the nickname at a node, every session under it that belongs to another member, live or quiet, is ended at that node at once, and before the arrival of the member is shown. A session that was shown ends with a `left` line, so every `joined` that was shown gets its `left`. If the member that proved the name was shown already, its `joined` is shown again once, after all the `left` lines that its proof caused, so a reader that keys by nickname does not take the name for gone. A session that was never shown ends with none. The session said no goodbye, so its later frames are not stale, and the node admits them again.
- The first proof that a node processes binds the name, so the order of the proofs decides at each node, and the order of the frames does not. The binding is per node and not global: two nodes can bind one nickname to two members.
- A proof whose sender is not live ends no session, binds no nickname and replaces no run: it is kept pending (see above). So a replay of an old signed `joined` frame, which proves no presence, ends none. When its session is admitted and live, the proof is activated, and then the sessions of other members under the nickname end.
- A node with no member key (a browser) proves nothing, so any member with a key that proves its nickname ends that node at every observer.
- An ended session is no goodbye: its later frames go through the admission again, and are admitted when the member that holds the name is gone.
- A proof that is refused because another member holds the name, and whose signature is valid, does not mark its frame as seen: when the holder has left and the same frame comes again, it is read again. A proof whose signature is not valid keeps its mark, so its copies are dropped as duplicates.
- A second session of a bound nickname is gone at an observer at most one sweep tick (10 s) after a path to it comes up, and at once when the gossip link comes up.

A member holds one session, the newest. A proof with a higher run replaces the older sessions of the member, in the proof book and in the roster, as a goodbye does, when its sender is live: it is in the roster after the frame, and it is heard live. A session is heard live after a frame that is stamped at or after our join, or after a run of 3 frames at the pace of our clock (a sender whose clock is behind ours). A proof of a sender that is not live, such as an old copy of a frame that a relay hands out, or the proof of a quiet session, is kept PENDING: valid (its signature was checked, and a forged one is never kept) and inactive. A pending proof binds no nickname, replaces no session and ends none, and it counts only for the admission of its own session (in the gate of our own nickname too, where it also lets a newer run of our own member be reported as superseding this node): when that session is admitted and live, the proof is activated and does what a proof of a live sender does. A quiet peer whose clock stepped back returns after a run of rising frames, and its proof is activated right after the frame that completes the run. The pending proofs have two classes of 32 at most, the oldest dropped when a class is full: the proofs of a member that already holds the nickname, with a run above every run of that member in the book (the sender can only be a restart of that member, and nobody else can sign its proofs: an old copy of the frame of a past run is not above, and goes to the other class), and all the others. In the class of the holders each member has 4 proofs at most and keeps its highest runs, so one member cannot push out the restart proof of another, however many valid proofs it signs for its own nickname; a full class drops the lowest run of the member that has the most. The limit of that isolation: the class holds 32 proofs, so when 32 different members that hold a name have one pending proof each, a proof of one more member takes the place of one of them (they tie, so the victim is any of them) and that member waits for its fresh `joined` frame. An attacker would need 32 members that hold names in the mesh, each with a valid proof, to do it. The limit of that rule: when a member already has 4 pending proofs, a new proof with a run not above the lowest of them is refused. A proof of a lower run cannot be told from an old copy of the frame of a past run, since both are valid signatures of the member, and accepting it would let a replay push out the real newest run. A member that restored an older run counter and has 4 higher pending proofs relies on the fresh `joined` frame that its new session sends at its start: that frame takes the live path, which does not use the pending proofs. So a flood of proofs that an attacker signs for its own nicknames cannot push out the proof of a restart. A dropped proof comes again with a valid `joined` frame of its session (the answer to our request, its arrival, or its re-announce): an `alive` frame carries no proof, and a request that finds no path waits for one. A duplicate `joined` frame gives a proof back to a session that lost it, when the proof passes the acceptance checks: an ACTIVE proof for a live session, and a PENDING proof for any other session (a quiet one, or one that the nickname gate refused). A session that said goodbye gets nothing. A proof with a run that is not higher than a session of the member in the roster is a late copy: the active proof book does not hold it. If its sender is not live it can stay pending, and it admits its session.
The proof book holds 1024 sessions at most. When it is full, the oldest session that is not in the roster goes first, and a book of sessions in the roster refuses the new proof.

## 8. Shared state: one signed slice for each author

Each mesh carries two channels of shared state, `state` and `meta`.
A channel holds one slice for each author.
A slice is the last signed frame of its author.
Its body is `{"version": <number>, "value": <object or null>}`. A `null` value is the tombstone of a member that leaves (section 8.2).
The key of a slice is the author key.
The view of a channel is a JSON object that maps the lowercase hex of each author key to the value of its slice: `{"<hex>": {...}}`.

A member writes only its own slice and reads every slice.
A local write is an RFC 7386 JSON merge.
The engine applies the merge to the own value, raises the version by 1, signs the frame, and broadcasts it.
The store takes the key from the frame and never from the body, so no frame writes the slice of another author.
A frame with a higher version replaces the slice.
A frame with a lower version is stale, and the store drops it.
Two frames can have the same version and other content.
The frame with the lower content hash wins.
On a passworded mesh the body is sealed with the channel key, and the store opens it before it reads the slice.
Authenticity is the job of the engine.

The store has four caps:
- A slice and its frame must fit the wire limit, `MAX_MESSAGE_SIZE` (3840 bytes). The cap of a body is that limit minus the frame overhead of the session, which holds the envelope, the mesh id and the nickname. A value that does not fit is not refused: the engine cuts it into chunks, and the slice holds a pointer to them (section 8.3).
- The encoded value of a slice is 1 MiB at most (`SLICE_VALUE_MAX_BYTES`), on both channels. The cap applies to the whole value after the merge, so a patch that makes the value larger than the cap is refused, and a shrink, a replace and a tombstone always work. The refusal is the error `ValueTooLarge`, and its text says to store the data as a blob and to put the ticket in the value.
- The encoded value of a slice has 32768 structure units at most (`SLICE_VALUE_UNITS_MAX`), on both channels. A unit is one `{`, `[` or `,` outside a string, so a document has at most one node more than it has units. The byte cap does not bound the memory of the parsed value: nested small objects take up to 97 times their encoded size, and the parsed value takes up to 486 bytes for each unit. This cap holds one value to about 13 MB (12 times the byte cap). Like the byte cap, it applies to the whole value after the merge, and the refusal is the error `ValueTooComplex`, with the same advice. The cap is a constant, not a setting of the store: every member must refuse the same pointers, and a change of it needs a bump of the wire version (`messages::VERSION`).
- A channel holds 1024 authors at most. This is the cap of the live roster.
- An author has a burst of 5 versions, and then 1 version for each write interval (1 s). An arrival has a burst of 10, so the jitter of a network does not refuse an honest version. A write or an arrival past the rate limit is refused with the error `RateLimited`. Every arrival of a key that the store keeps is charged, a replay from the gossip cache too. A frame that answers a pull takes no token. A slice that waits in the pending set is charged when it is applied (section 8.1).

The caps bound the memory of the slice frames.
In the worst case, a slice frame takes 3840 bytes.
A full store of 1024 authors takes 3.75 MiB for each channel, so 7.5 MiB for the two channels.
The pending set can hold the same, so the worst case is 15 MiB in all.
A normal slice is about 300 bytes, so a normal full store takes about 600 KiB.
A chunked value is held whole in memory, as a JSON value, beside its slice frame. The cap on the encoded value does not bound that memory: a parsed JSON value takes between 1 and about 100 times its encoded size, by its shape, and the cap on the structure units holds that to about 12 times (section 11).

### 8.1 The roster gate

A slice of a key that the store keeps enters the store at once.
The store keeps the own key, the live peers and the quiet peers.
The own key is never a stranger: its slice always enters.
The roster is the live peers, the quiet peers and the lapsed peers.
A quiet peer past `QUIET_TTL` is lapsed. It stays in the roster and can still return, but the store keeps no slice of it.
A slice of any other key waits in the **pending set**: a key that is not in the roster, and a lapsed key.
The pending set holds the newest slice of each key.
It holds as many keys as the author cap of the channel, 1024 by default.
When the set is full, the keys that waited for 90 s go first, and then the key that arrived first.
A pending slice expires after 90 s, the alive timeout. A newer version of the same key restarts the wait.
The sweep tick expires the pending slices.
When the key joins the roster or returns to it, the engine applies the pending slice, and the rate limit charges it then.
So a flood of fresh keys that are not in the roster cannot fill the store.
A pending slice is in no view and in no backfill.
A frame of a key that said a signed goodbye is dropped. It does not wait in the pending set.

### 8.2 The end of a session

A member that leaves sends its tombstone before its `Left`.
The tombstone is a slice with the value `null` at the next version, on each channel.
It goes once by gossip, and by unicast to each live peer that the member can dial.
A peer that gets it keeps the key in its slot with the `null` value, and the view leaves the key out.
A peer that misses the `Left` still removes the slice of that member from its view, by the tombstone.
A peer that missed the `Left` moves the key to the gone set after the tombstone TTL (10 minutes).
A peer that gets the `Left` moves the key to the gone set at once.

A key that said a signed goodbye, or whose run a newer run replaced, goes to the **gone set**.
The engine removes its slice, and the store refuses a slice of that key until the gone TTL ends.
The gone TTL starts when the key goes to the gone set.
The default of the gone TTL is 2 hours.
The gone set holds as many keys as the author cap, 1024 by default. When it is full, the oldest key goes first.
It must stay above the quiet TTL (1 hour) plus the alive timeout, so a peer that missed the goodbye cannot bring back the old slice.
A new run of a member replaces the older session of that member after the proof of the new run binds, so the view holds one slice for each member.
A session that lost its nickname to another member can return.
The engine parks its slice in the pending set, and it does not add the key to the gone set.
The pending TTL applies to that slice.
A lapsed key is not gone, because it can return.
The sweep releases its slice, and its frames wait in the pending set.
When the key returns, its pending frame applies, and the digest round pulls the rest.

### 8.3 Large values: a pointer in the slice, the bytes in chunks

A slice stays one signed frame. A value that does not fit one frame travels as chunks, outside gossip.

**The pointer.** The slice holds `{"$chunks": {"root": "<hex>", "size": <bytes>, "units": <count>}}` in place of the value. The count `units` is required, and the counting rule is part of the protocol: the structure units of the encoded bytes of the value, as in the cap above. The key `$chunks` is reserved: an app write that holds it is refused with the error `Reserved`, and a received slice that holds it next to another key is refused. The root commits to the ordered hashes of the chunks, and each chunk is 64 KiB addressed by `blake3` of its bytes. The author signs the slice, the slice names the root, the root names the chunks, and each chunk proves itself, so the bytes need no trust in the peer that sends them. A pointer that names more bytes than the value cap, or more units than the unit cap, is refused when it arrives, before any chunk is asked for. Every member with the same constants refuses the same pointer, so an honest author gets the same answer from all of them.

**The write.** The engine applies the merge patch (RFC 7386) to the whole own value, so the patch works on the value and not on the pointer. A value that fits one frame stays inline, as before. A value that does not fit is cut into chunks, the chunks and their map go into the chunk store, and the slice carries the pointer. The store keeps the whole value with the pointer, so the next patch and the own view use the whole value.

**The chunk store.** Each run of a mesh has its own chunk store, empty at the start: a restarted peer is a new author, so the bytes never outlive the run. A host keeps it in a folder under the runtime directory, and a build with no runtime directory keeps it in memory. The browser build keeps it in memory. On a passworded mesh the value is sealed with a key that the mesh key derives with the label `chunks` before it is cut, so the chunks, in the store and on the wire, are ciphertext. The pointer names the size of the value, and the stored size is 28 bytes more with the seal.

**The chunk plane.** A member asks another for chunks on the ALPN `habilis-mesh/chunks/1`, on the member endpoint. One stream carries one request and one answer. A request is the map of a root (the size and the hash of each chunk), or one chunk of a root. An answer is the map, the bytes of the chunk, or one absent byte.
- A node answers only a member whose endpoint a member proved, and only for a root that a live slice of any author names. A request that fails for any reason, or that is over the budget, gets the same absent byte, so a probe learns nothing.
- Each node gives at most 40 answers to one endpoint and 160 in all in a window of 5 s. An endpoint has 4 streams open at most, a stream lasts 10 s at most, and a request is 64 bytes at most.
- The asker reads a map up to the bytes that the pointer allows, and checks it against the root before it asks for any chunk. It reads each chunk up to the length that the map gives it, and checks it against its leaf. It asks the author first, then the members that it knows, at most 4 holders. A holder that fails is not asked again in that fetch, so a stalled author costs one deadline.

**The fetch.** A node fetches the value of every pointer that it holds: the slice arrives by gossip, backfill or the digest round, and the node starts the fetch. A pointer is not shown when it arrives. The view keeps the last complete version of the author until the new value is whole, and leaves the author out if the pointer is its first version, so a reader never sees a pointer or a mix of two versions. When the value is whole the engine opens it, keeps it with the slice, keeps the chunks so that this node serves them in turn, and shows the change once, with the whole value. The node counts the units of the opened bytes before it parses them, and refuses the bytes if the count is not the count in the pointer, in either direction. This guards against an author that signs a low count, and the parse never runs on bytes with more units than the cap. A fetch that failed starts again after 5 s. A value that the node refuses because it does not open, is not an object, or holds the reserved key starts again after 60 s. A refusal for the units never starts again: the bytes of a root do not change. A node fetches 4 values at once at most.

**The pin policy and the budget.** A sweep of the chunk store keeps the chunks of the roots of the slices whose value is held whole, whoever the author is, and frees the others. A newer version, a tombstone, a goodbye or a lapse of the author frees its chunks at the next sweep, on an own write, at the end of a fetch, and on the sweep tick. A node holds 256 MiB of chunks at most (`CHUNK_STORE_BUDGET_BYTES`). A value that would pass the budget is not fetched, and its author keeps showing the last complete version until room comes back.

**Reading.** `EventLoopState::view` gives the whole values. `raw_view` gives the slices as they were signed, with the pointers. `syncing` lists the authors whose new value is not whole yet, each with its key, the root, and the chunks held and the chunks that the value has. When the node refused the bytes of the value, the entry also has `refused` with the reason, and the node emits one `Info` event for the first refusal of a pointer. A refusal is not silent: the digest round sees the same version on every member, so only this entry and the event show that one member does not show the value.

## 9. Transports

### 9.1 The base

iroh QUIC is the base transport: direct paths, hole punching, and relay fallback.
Transport *capability* is deliberately **not** part of the mesh id.
The lookup options are mixed into the topic id, so members provably agree on where to rendezvous.
Which transports a node can use stays local and per-peer, and each pair reconciles through ICE and iroh path selection.
A browser can therefore join a mesh a CLI created.
Two custom transports extend the reach of the base.

Transport *policy* is part of the mesh id, beside the lookups.
`MeshConfig::transport` says what the relay may carry.
By default the relay also carries payload, as the last path (`relay` is in the default `transport` list, and a mesh with no relay lookup leaves it out).
Without `relay` in the list, the relay is lookup only: it carries the bootstrap dial, JSEP signalling, and the NAT-traversal frames of a new connection, and no payload.
The one exception is a gossip connection that loses its direct path: its frames can ride the relay until it is closed (below).
The rest of this paragraph describes that lookup-only mode.
A payload lane (gossip graft, unicast, blob) sends to a peer only after iroh selected a non-relay path to it, or a WebRTC session is attached.
A gossip graft waits for that proof (`transport::probe`), so a pair never dials a link through the relay.
The accept side holds too: every inbound gossip, unicast and blob connection is held, unread, until iroh selects a direct path on it, and closed with a coded reason if none arrives in `PROBE_DEADLINE` (`transport::payload_path::refuse_unless_direct`).
The rendezvous link is gated the same way on the beacon, so no gossip frame ever crosses the relay.
The gate checks the path once, so every gossip connection is watched afterwards, the ones this node accepted and the ones iroh-gossip dials for it (the endpoint hook starts that watch): one whose selected path stays on the relay for `PROBE_DEADLINE`, the wait of the accept gate, is closed with the same coded reason.
A pair that cannot hole-punch and has no WebRTC session stays unlinked for payload.
`transport.relay_transport = true`, the default, lets payload fall back to the relay.
The policy is in the id so that every member enforces the same rule; one relaying member would undo the saving for everyone it links.

Every create surface names three mesh-wide choices apart, because they are three concepts.
`lookup` (`--lookup mdns,dht,relay` on a CLI, `lookup: ['relay']` in JSON and TypeScript) says how members find each other.
Only the beacon publishes the rendezvous to the DHT, under its own key, and a peer never publishes.
With a relay lookup the record holds the relay URL and no IP address.
A mesh with no relay lookup (`dht` alone, or `dht` with `mdns`) has no relay URL, so the beacon publishes its addresses, with no filter: **a DHT-only gossip puts every address of the beacon in the public DHT**, its private LAN addresses too, under a key that only the holders of the mesh id can compute.
`transport` (`--transport udp,webrtc,multihop,relay`, `transport: ['udp', 'webrtc', 'multihop', 'relay']`) says what payload may ride; it needs `udp` or `webrtc`, `multihop` needs one of the two next to it, and `udp,webrtc,multihop,relay` is the default (`relay` is dropped from the default when there is no relay lookup).
`relay_urls` (`--relay-url`, `relayUrls`) says which relay, and nothing about its role.
`habilis_network_protocol::Lookup` and `Transport` are the entries of the first two lists, and `MeshConfig::resolve` is the one place that knows all three.
The two rules that need two of them live there and nowhere else: a list needs `relay` among the lookups, and so does letting the relay carry payload.
A config that breaks either is rejected before any network, along with a custom list that would not survive the wire (`MeshConfig::validate`).
Per-node capability is a different thing and stays out of the id: `TransportOpts` in the engine, `paths` on a create surface, says whether *this* node has IP, WebRTC or a relay transport at all.
The policy is validated end to end by `cargo task e2e --suite mesh`: a real native peer and a real browser tab on a local relay, swept over the policy, the native transport set, and the join mode.

### 9.2 WebRTC transport

`habilis-network-iroh-webrtc-transport` carries QUIC datagrams over a WebRTC data channel.
One data channel serves one remote peer, and one QUIC datagram rides one binary SCTP message, with no extra framing.
The channel is negotiated unreliable and unordered, because QUIC above it owns loss recovery and congestion control.
One crate holds two mutually exclusive backends over one shared protocol half.
The `native` backend drives sans-io str0m on tokio and gathers STUN candidates itself.
The `web` backend uses the `RTCPeerConnection` of the browser.

The mesh's transport list decides which paths exist (`udp`, `webrtc`, `relay`; section 9.1).
A pair where one end or both ends have no UDP, as a browser has none, always negotiates a WebRTC session (`transport::webrtc::needs_webrtc_lane`).
A pair with UDP on both ends races the two when the list has both.
The lower id offers a WebRTC round while the UDP punch runs, and the pair keeps whichever path iroh selects.
UDP is faster (section 11), so a session that attaches after UDP won is detached at once, and no round starts once UDP is selected.

A path watcher on the offerer's pooled connection follows the selected path to each such peer (`transport::probe`):

- UDP lost (relay or nothing selected for longer than 500 ms): the pair races again, and its frames park until a direct path is back.
- UDP back while a session exists: the session is detached, and the far side drops its half at once (a DTLS close).
- While a pair rides WebRTC, a nudge each alive tick (a connection that completes and closes at once) makes iroh try the UDP punch again and re-run path selection; iroh alone retries only every 60 s.

A pair that only gossips has no pooled connection.
On a mesh whose relay is lookup only, each connection therefore reports when it takes a direct path, when it leaves one, and when it got none in its first 5 s (`transport::probe::watch_pair`).
When no connection of the pair has a direct path any more, the node offers a session at once, 1 time for each loss.
A direct path that comes back proves the pair again.

A live connection gains a path only when another connection to the peer completes, which is why the graft follows the attach event and the watcher nudges.

Signaling is vanilla ICE, with no trickle.
Candidates ride inside the SDP, so gathering completes before an envelope goes out.
In the mesh, the iroh relay is the signaling rendezvous.

```mermaid
sequenceDiagram
    participant O as Offerer (lower endpoint id)
    participant R as iroh relay
    participant A as Answerer
    O->>O: gather ICE candidates into the SDP
    O->>R: connect on "habilis-mesh/webrtc-signal/1"
    R->>A: forward the connection
    O->>A: SignalEnvelope::Offer
    A->>O: SignalEnvelope::Answer
    Note over O,A: the short-lived connection closes
    O-->>A: data channel "iroh" opens
    O-->>A: QUIC handshake over the channel
```

Over the authenticated relay stream the receiver ignores the claimed endpoint id and trusts the TLS-proven remote id.
The lower endpoint id offers, and one shared admission table caps in-flight sessions for both roles.
An answerer that holds a session with the offerer keeps it until the offerer acknowledged the answer, for the deadline of the exchange (20 s) at most, and the pair holds one place of the table the whole time.
A node that has no link to a member offers too after 1 s, whatever its id: the other end can be at its cap, and then it offers nothing.
TURN is refused by policy: the project relays through its own iroh relay instead.
A custom path selector ranks direct IP first, then WebRTC, then multihop, then relay: one ladder (`Rung` in `habilis-network-iroh-transport-util`) that both selectors take, so the order does not depend on the transport list.
The default iroh selector skips paths with no RTT sample, and a fresh WebRTC path always is one.
Without the custom selector, the connection settles on the relay for its whole life.

### 9.3 Multihop transport

`habilis-network-iroh-multihop-transport` reaches peers through relaying peers when no direct path exists.
Each node broadcasts a link vector, and every node folds the freshest vectors into one metric-weighted graph.
A node sends its vector every link-state tick (`LINKSTATE_INTERVAL`, 15 s), and at once when the relay of its underlay is another than in the last vector, or when its links change: a gossip link that comes up or goes, an underlay session that attaches or ends, and a hop that becomes stuck or is admitted again.
An early vector goes out only when the set of links is another one than the last vector had, and at most one goes out per `EARLY_VECTOR_GAP` (1 s): a change inside the gap goes out at its end with the set as it stands, so a link that came and went inside it sends nothing.
Only a node with a multihop handle sends vectors, so on any other node the tick does not run and no early vector is ever due.
Measured on loopback (`habilis-network/tests/link_loss_advertised_loopback.rs`): a hop that became stuck left the graph of a third member 0 to 126 ms after, against 6.9 to 10.1 s when the node waited for its next tick.
The next hop of a cell is computed by each node from its own table: the cost of a neighbor is its link plus its distance to the destination, and the distance counts only paths that the cell's forwards can finish.
A cell that starts at a node may cross `MAX_CELL_HOPS + 1` links (9), and a relay that holds it with `hops_left` forwards may cross that many (`HopBudget`), so the distance of a neighbor is that of the cheapest path of at most one link fewer: Bellman-Ford over the links of the graph, one round per link.
Without the bound, measured costs can make a path of ten links the cheapest, and a cell on it runs out of forwards although a shorter path exists; a node's next hop is cached per destination and budget.
Measured on a table with a way of ten links at cost 50 and a way of two links at cost 1 000 (`a_cell_takes_the_cheapest_way_that_its_forwards_can_finish`): an unbounded search sent the cell on the ten links, where it ran out of forwards after nine; the bounded search delivered it in two.
The gate of the node puts each neighbor in one of three states. A neighbor that admits cells is taken before a neighbor that waits for a direct path, whatever the cost. A neighbor that waited for the whole deadline (`relay_stuck_after`, 20 s) is stuck: it is no candidate and it leaves the link vector. An equal cost goes to the lowest app id, and a cell never goes back to the hop that it came from.
The cells for a neighbor in wait stay in the bounded queue of its writer and go out when a direct path is selected. At the deadline they are dropped and counted. A queue that is full drops the cell and counts it, with a debug line.
The address of a peer is its application id and nothing more: no route is stored in iroh, so none can go stale.

The cost of a link is the floor of the node that advertises it plus a measured part (`MultihopHandle::link_costs`, `link_estimate.rs`).
The floor is `HandleConfig::link_cost`: `NATIVE_LINK_FLOOR` (5) for a native node, and `BROWSER_LINK_FLOOR` (10 000) more for a browser (`HandleConfig::for_browser`), so a route avoids a browser as a hop.
The measured part comes from the writer of the link: once a second it reads the selected direct path of its underlay connection, which must have carried a datagram back (before that the round trip is the initial guess of QUIC).
It is the smoothed round trip in milliseconds, rounded up to 5 ms, raised by `1 / (1 - loss)²` as ETX does, with the loss averaged over samples of at least 16 datagrams and capped at 75 %.
Every number is an integer.
A link with no reading in twice the age of a vector costs an unknown part of 100; the estimate outlives its writer for that long, so a slow link that went idle keeps its cost and traffic does not come back to it.
A native link costs at most `NATIVE_LINK_MAX` (1 000).
The tick measures the links again (`CostRefresh::Measure`), and a cost moves only when the measure leaves a band of 5, or of a fifth of the cost that went out; a vector between two ticks keeps the costs that went out (`CostRefresh::Keep`), so a measure that moves sends no broadcast of its own.
The band is applied where the cost is made and never in the route search: a node-local stickiness there could leave two nodes each routing through the other, which the turned-back rule drops.
The graph is directed: the link into a node carries the cost of its neighbor, and the links out of it carry its own cost.
A browser therefore costs once as a hop in the middle of a route, and nothing as the source or the destination of a route.
A deliverable route has at most 9 links (the source, 8 forwards, the destination), so the longest native route costs 9 000, and one browser hop costs at least 10 010 (5 into the browser, 10 005 out of it).
A native route wins whenever one exists, and a route through a browser is used when no native route does; the test `a_route_through_a_browser_costs_more_than_any_native_route` fails when a constant breaks the relation.
The cost is part of the signed vector, so another node cannot change it, but a node can advertise any cost for itself.
Only a link that carries cells has a writer, so only such a link is measured: a slow link that is in use is left for an idle one once its cost passes the unknown part, and two idle links are not compared.
Measured on loopback with a proxy that adds 75 ms each way in front of one of two relays (`tests/measured_cost.rs`): with fixed costs the tie kept the slow relay, with an echo of 79 to 88 ms; with measured costs the route moved to the fast relay at the first tick after the reading, with an echo of 0.9 to 8.7 ms.

```mermaid
flowchart LR
    A["A (source)"] -->|"cell: dst=C, src=A, hops_left=8"| B["B (relay)"]
    B -->|"cell: hops_left=7"| C["C (destination)"]
    C -->|"cell: dst=A, src=C"| B
    B --> A
```

The unit of forwarding is a cell: a length prefix and a postcard body with the destination, the source, the forwards left, and the packet.
A node that holds a cell delivers it if it is for the node, drops it if no forward is left, and else sends it to the next hop that its own table gives.
A cell is dropped, and counted, when no neighbor reaches the destination (`no_next_hop`), when the best neighbor is the hop it came from (`turned_back`), or when it has no forward left or claims more than the limit of 8 (`hop_limit`).
The source of a cell is a claim, and QUIC protects the connection: a forged source costs a dropped packet.
The underlay endpoint accepts a connection from any peer that can dial it and speaks the forward protocol, and the limit of forwards bounds the work that a stranger can make.
QUIC runs end to end, so relays forward opaque, already-encrypted packets.
The transport owns a dedicated underlay endpoint, because the application endpoint cannot recursively carry itself.
A reply goes to the source of the cell, by the table of each node on the way: the destination needs the vector of the sender, which a node sends at once when a link comes up.
A forwarder dials a next hop only at the address of the vector that the hop signed, and a neighbor that has no vector yet is no candidate.
iroh names a path by the bytes of its address, so the address holds the destination only: one peer is one address and one path for the whole life of the pair.
A relay also never dials an address that a cell carries.
Between the death of a link and the agreement of the tables, cells that pass the node at that link are lost unless that node has another neighbor toward the destination; that node switches at once, because that neighbor admits and the other one waits.
Known limit: a neighbor that keeps its connection alive and reads nothing stalls the writer of its hop. The hop stays in the state admit, the queue fills, and the cells for it are dropped and counted.
Known limit: while two links to one node are down at once, cells can be turned back between two nodes that each hold a vector that names the other way. The loss is bounded by `relay_stuck_after`, each cell is counted (`turned_back`), and QUIC above sends it again.

### 9.4 Byte streams

`habilis-network-stream` carries bytes from one producer to one consumer.
It uses no gossip: the bytes ride the `habilis-network/stream/1` ALPN.
By default they ride a direct path: QUIC over IP, or a WebRTC data channel when one end is a browser.
A stream created with `transport: ['udp', 'webrtc', 'relay']` lets them fall back to the relay when no direct path exists; the node must then also name `relay` among its lookups, which a browser always does.

A producer creates a stream and gets a hash.
The hash holds a random 16-byte id, a 32-byte secret, the lookups, the relay policy, and the address of the producer.
The first consumer that presents the id and the secret gets the stream.
A wrong secret reads the same as an unknown id, so the refusal tells an attacker nothing.

The relay policy comes from the hash.
With a policy that has no `relay` transport, the producer refuses a consumer whose only path is the relay.
When one end has no IP path, the consumer negotiates the WebRTC lane over the relay before it connects, because iroh does not move a live connection onto a transport added later.
QUIC flow control paces the producer to the consumer.
The close of a producer succeeds when the consumer acknowledged each byte and the end of the stream, or when the consumer closes with `DONE` and the reason `done`.
A reader sends that reason only after it read the end.
The close fails when the connection ends in another way.
The wait has no limit of its own: a silent consumer ends it at the idle timeout of the connection.

Either end closes the connection with one of five codes. The reader sends `DONE` at the end of the stream, and a consumer whose own probe finds only the relay sends `RELAY_REFUSED`:

| Code | Meaning |
|---|---|
| 0 `DONE` | With the reason `done`: the stream ended normally. With no reason: the consumer dropped its reader. |
| 1 `UNKNOWN` | No open stream has this hash: never created, closed, or abandoned. |
| 2 `TAKEN` | Another consumer holds the stream. |
| 3 `RELAY_REFUSED` | The only path is the relay, and the policy refuses it. |
| 4 `ABANDONED` | The producer dropped the stream before it closed it. |

The same stream is reachable from Rust, from C (`habilis_network_stream_*`), from the browser (`bindStreams` in `packages/habilis-network-wasm`), from the `habilis-network-stream` binary, and from the stream web page.

## 10. Embedding the engine

### 10.1 The facade

The public surface of the engine is grouped by consumer role, not by internal topology:

| Module | Contents |
|---|---|
| `habilis_network::protocol` | The value types (re-export of `habilis-network-protocol`). |
| `habilis_network::embed` | The seams a consumer implements. |
| `habilis_network::runtime` | Start and stop: setup, node, parameters. |
| `habilis_network::ops` | What a hook can do: broadcast, send, merge state. |
| `habilis_network::net` | The quarantined iroh corner: endpoints, probes, transport handles, the direct-path gate. |
| `habilis_network::membership` | A mesh in a few calls: `join`, then whole text messages (`msg`) in and out. |
| `habilis_network::util` | Host helpers (re-export of `habilis-network-util`). |

### 10.2 The seam traits

```mermaid
flowchart TB
    subgraph Consumer
        DRV["NodeDriver impl<br>(timers, IPC, sessions)"]
        SNK["NodeSink impl<br>(event surface)"]
    end
    subgraph Engine
        LOOP["event loop"]
    end
    LOOP -->|"validated frames"| DRV
    DRV -->|"ops::send_app, broadcast"| LOOP
    LOOP -->|"NodeEvent"| SNK
```

`NodeApp` is the inbound seam.
The engine hands the app each frame after parse, signature verification, the mesh gate, dedup, reassembly, and unseal.
The app declares per-frame wire policy in `classify` and reacts in `on_app_frame`.
`NodeDriver` extends `NodeApp` with the timers, session channels, and lifecycle hooks of the application.
Everything except `classify` and `on_app_frame` has a default body.
`NodeSink` is the outbound event surface, one `emit` call per node event.
The example `crates/habilis-network/examples/mesh_peer.rs` is the smallest embedding, near 40 lines of seam.

### 10.3 The IPC socket

With the `host` feature, a CLI-driven node binds a Unix socket, with newline-delimited JSON in both directions.
The socket is a full control plane with no in-band authentication.
The protection is filesystem permissions: a uid-scoped `0700` runtime directory and a `0600` socket.
The bind happens before the node reports ready, so a client that observes readiness always connects.
The socket module compiles out on wasm32, and a browser binds nothing.

### 10.4 The C ABI

`habilis-network-ffi` exposes opaque handles and blocking calls, declared in `include/habilis_network.h`.
A mesh handle (`habilis_network_mesh_*`) sends and receives whole text messages and reads the shared state as JSON.
A send names a nickname (`habilis_network_msg_send`) or an author key (`habilis_network_msg_send_to_key`).
A nickname names its one live member, whether or not a member key proved it. If no live member uses the nickname, it names the one quiet member that does, because a quiet member can return.
A send refuses a nickname that two or more live members use, or that two or more quiet members use when no live member does. An author key names exactly one member, and it is the way to reach a member whose nickname is shared.
A receive with `habilis_network_msg_recv` gives the key of the author in `habilis_network_msg.key`.
The struct has 144 bytes on a 64-bit target and no size field, so a caller built with an older header must be rebuilt.
A stream node (`habilis_network_streams_*`, `habilis_network_stream_*`) creates and opens byte streams (§9.4).
Panics stop at the boundary through `catch_unwind`.
For this reason the release profile keeps unwinding and does not set `panic = "abort"`.

### 10.5 The browser build

A build with `--no-default-features` keeps gossip, the shared state, the protocol types, address lookup, and the whole node runtime.
It loses the control socket, the state file, process helpers, and the log sink.
Portability rests on two shims: `web-time` for the clock and `n0-future` for timers and task spawn.
A dedicated test guards the shims, because `tokio::time` compiles for wasm32 and then panics at run time.

## 11. Evaluation and limits

Measured numbers from the `chat-webrtc` example workspace:

- Native-to-native over the WebRTC data channel moves about 6 times less throughput, at 36 times the latency, than the hole-punched iroh path.
- Browser-to-native transfers measured 4 to 19 MB/s.

Measured with the `habilis-network-stream` binary on one machine (2026-09-27), 1 GiB from `head -c 1G /dev/zero` into the producer, 2 runs each:

- Native to native, release build, over a direct path: 99 to 101 MB/s.
- Native to the stream page in Chrome, over its WebRTC data channel: 10.6 to 11.0 MB/s once the page has opened (the open took 1.6 to 2.1 s). The producer was the e2e suite's debug build, so this is a floor.

Capacity ceilings:

- `max_connections` (default 16) is the one cap on the direct connections of a node: gossip neighbors, WebRTC sessions and unicast connections together.
  At the cap a dial or an offer that this node makes unprompted, and a session that another node offers, evict nobody: they become extras.
  A node also holds inbound connections and sessions above the cap, and sessions that wait for their first gossip link, up to twice the cap in all. They close after 1 minute with no use.
  It is also the size of the HyParView active view, raised from the iroh-gossip default of 5.
  A mesh of 17 members or fewer forms a full mesh with zero membership churn.
- Each live link costs about 0.5 MB of resident memory, and broadcast amplification grows with the square of the mesh size.

What the engine is not:

- It is not a general-purpose networking library, and it is not published to crates.io.
- It is not a bulk-transfer system.
  Gossip re-broadcasts every frame, so a payload past the value cap of 1 MiB goes over the `blob` channel or not at all. A value of up to 1 MiB in the shared state travels as chunks (section 8.3).
- A chunked value is held whole in memory as a parsed JSON value. Measured with a counting allocator on a value that encodes to about 1 MiB, before the cap on the structure units: one long string takes 1.0 times its encoded size, 20 000 short entries 3.2 times, an array of a million numbers 16 times, an array of tiny objects 83 times (87 MB for one author), and nested small objects 97 times (93 MB). The parsed value takes up to 486 bytes for each structure unit. The cap of 32768 units holds the worst shape (nested small objects) to 12.7 MB, 12 times the byte cap, and an array of tiny objects to 10.9 MB. This is the bound of one value. The total for a member is still the sum over 1024 authors and 2 channels, so the memory of a member is not bounded by these caps alone.
- The identity of a session is not durable.
  A restart mints a new session key. Only the member key, which signs the proof, survives a restart.

## 12. References

In this repository:

- `README.md` — workspace overview, build and test commands.
- `crates/habilis-network/README.md` — the subsystem table, the seam traits, and the tracing-target rules.
- `crates/habilis-network-iroh-webrtc-transport/examples/chat-webrtc/README.md` — the browser-to-terminal chat and its two-endpoint workaround.
- `AGENTS.md` — the concept glossary, the layer invariants, the logging pins, and the rules for newtypes.
- Per-crate READMEs under `crates/*/README.md`.

Referenced from code but kept upstream: `docs/mesh-hash.md` and `docs/history-integrity.md`.
