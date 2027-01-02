# Wire changes

A pull request that edits or deletes a fixture under a crate's `wire-vectors/` adds a line here naming the file and saying why
(AGENTS.md, Newtypes > Wire format). `scripts/wire-vectors/` fails CI otherwise. A new fixture needs no line. One line for each change,
newest last: the date, the file, the reason.
2026-12-18 crates/habilis-network-netplay/wire-vectors/constants.txt: the tags of the rollback frames carry the wire number (`rb_input_2`, `rb_lobby_2`), because the session id is masked to 53 bits and the checksum is 53 bits, so a build of the old wire must not read a frame of this one. The slash form of the design does not fit an app tag, which is letters, digits and underscore.
2026-12-18 crates/habilis-network-netplay/wire-vectors/constants.txt: the session id that every peer derives for the fixed players is the FNV-1a hash masked to 53 bits (3235584211987174, from 8136736511243102950, which is the same hash below the mask), because a session id is a JSON integer that a JavaScript number holds exactly.
2026-12-18 crates/habilis-network-netplay/wire-vectors/message-checksum-above-u64.json: renamed message-checksum-at-the-bound.json, and the checksum is 9007199254740991, the largest integer that a JavaScript number holds, in place of a 113-bit number that no JavaScript number holds: the checksum of the wire is the low 53 bits of the game's.
2026-12-18 crates/habilis-network-protocol/wire-vectors/digest-v1-page-whole.json: the longest version is 2^53 - 1 (a JS number holds no more), so the row of u64::MAX is now at the bound and the page hash changes.
2026-12-18 crates/habilis-network-protocol/wire-vectors/digest-v1-page-last-of-two.json: the same: the last row is at version 2^53 - 1, so the page hash changes.
2026-12-18 crates/habilis-network-protocol/wire-vectors/digest-v1-page-hash.hex: the same: the third row is at version 2^53 - 1, so the hash of the rows changes.
2026-12-18 crates/habilis-network/wire-vectors/daemon-record-escaped-path.json: the start of the process is 2^53 - 1 (js_int::MAX_SAFE_INTEGER), not u64::MAX: a JSON integer above the bound is not a plain JavaScript number, and the registry record refuses to write or read one.
2026-12-19 crates/habilis-network/wire-vectors/webrtc-close-codes.txt: the close code of a gossip connection whose path may not carry payload is 12, not 4, because 4 is `CLOSE_RETIRED` of upstream iroh-gossip 0.103 (the change is in `webrtc/close_code.rs` of the iroh 1.7 update). Interop: an older peer that closes with 4 is read by this build as an ordinary close, not as a relay refusal, and an older peer that gets 12 does not know it as a relay refusal (`is_relay_refusal` tests the one code), so it does not stamp the refusal and can dial the gossip link again over the relay.
2026-12-29 crates/habilis-network/src/lookup/mdns.rs: the mDNS service name is `habilisnetv1`, not the default `irohv1` of iroh, so that the LAN carries no record of other iroh programs to a member. A member of 0.11 and a member of this version do not find each other by mDNS: a mesh with mDNS as its only lookup needs one version on all members, and one with a relay or the DHT still links.
2026-12-30 crates/habilis-network/wire-vectors/topology-path-labels.json: the label "unknown" is gone. A peer with an open connection has a path, and a peer with none has `"path":null`, so no word stands for no reading. The label goes only to the local application.
2026-12-30 crates/habilis-network/wire-vectors/topology-path-labels.json: the label of the direct connection is "udp", not "ip": one word for the transport option and the path it gives. The snapshot goes only to the local application, so no peer is affected.
2026-12-30 crates/habilis-network/wire-vectors/topology-snapshot.json: the same: `path` of a peer reads "udp". The snapshot goes only to the local application, so no peer is affected.
2026-12-30 crates/habilis-network/wire-vectors/topology-snapshot-paths.json: the same: `path` and `paths` read "udp". The snapshot goes only to the local application, so no peer is affected.
2026-12-30 crates/habilis-network/wire-vectors/webrtc-close-codes.txt: a new code, `signal-crossed` 13: the node with the lower id refuses a crossed offer with it, because its own offer to that peer runs. Interop with 0.12.0: a node of 0.12.0 that gets 13 reads it as a failed offer, as it reads the code 2 that it got before. A node of 0.12.0 closes a crossed offer with 2, and this build reads that as a failed offer, as before.
2026-12-31 crates/habilis-network/wire-vectors/topology-snapshot-paths.json: each entry of `paths` is an object (`path`, `rtt_ms`, `place`), not a label. The snapshot goes only to the local application, so no peer is affected.
2026-12-31 crates/habilis-network-protocol/wire-vectors/seal-envelope-v1-directed.json: replaced by seal-envelope-v2-directed.json: the fields of a sealed directed body are URL-safe Base64 with no padding, not Base58, and the envelope version is x25519-chacha20poly1305/2. A member of the old version and one of this version do not open the directed bodies of each other.
2026-12-31 crates/habilis-network-doc/wire-vectors/doc-sealed-body-v1-enc.json: replaced by doc-sealed-body-v2-enc.json: the `d` of a sealed state or meta body is URL-safe Base64 with no padding, not Base58. A member of the old version and one of this version do not open the sealed bodies of each other.
2026-12-31 crates/habilis-network-protocol/wire-vectors/directory-ad-v1-body.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/directory-mesh-v1-id.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/invite-v2-fields.txt: a ticket is Base64, the mesh id that it holds and signs is Base64 too.
2026-12-31 crates/habilis-network-protocol/wire-vectors/invite-v2-signed-password.txt: a ticket is Base64, the mesh id that it holds and signs is Base64 too.
2026-12-31 crates/habilis-network-protocol/wire-vectors/invite-v2-signed-plain.txt: a ticket is Base64, the mesh id that it holds and signs is Base64 too.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-custom-ladder.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-dht.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-invite-only.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-loopback.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-mdns-dht.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-mdns.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-no-relay-transport.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-passworded.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/mesh-id-v2-public.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-signed-app.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-signed-ext.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-signed-pong.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-signed-presence.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-signed-shard.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-signed-slice-pull.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-signed-state.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-canonical-v18-unsigned-app.hex: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-content-hash-v18-signed-app.txt: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-content-hash-v18-signed-ext.txt: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-content-hash-v18-signed-shard.txt: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-content-hash-v18-unsigned-app.txt: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-app-broadcast.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-app-directed-corr-req.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-app-directed-corr-resp.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-app-directed-uncorrelated.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-link-state.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-meta.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-peer-info.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-ping.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-pong.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-presence-alive.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-presence-joined.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-presence-left.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-proof-request.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-shard.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-signed-app.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-signed-ext.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-signed-pong.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-signed-presence.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-signed-shard.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-signed-slice-pull.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-signed-state.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-slice-page-request.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-slice-page.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-slice-pull.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-slice-root.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-state.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-timestamp-above-bound.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-protocol/wire-vectors/message-v18-unsigned-app.json: the mesh id in the message is Base64, so the signed bytes, the hash and the signature change with it.
2026-12-31 crates/habilis-network-stream/wire-vectors/stream-hash.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/blob-ticket.txt: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/daemon-record-escaped-path.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/daemon-record.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/ipc-reply-ok-msg.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/join-options-mesh.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/join-options-observer.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/membership-event-ready.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/peer-info-body-member.json: the seal key is URL-safe Base64, 43 characters.
2026-12-31 crates/habilis-network/wire-vectors/peer-info-body-observer.json: the seal key is URL-safe Base64, 43 characters.
2026-12-31 crates/habilis-network/wire-vectors/peerinfo-endpoint-proof-v1-signature.hex: the proof signs the text of the mesh id, which is Base64.
2026-12-31 crates/habilis-network/wire-vectors/state-file-bare.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network/wire-vectors/state-file-full.json: ids and tickets are URL-safe Base64, not Base58.
2026-12-31 crates/habilis-network-protocol/wire-vectors/seal-envelope-v1-directed.json: replaced by seal-envelope-v2-directed.json: the fields of a sealed directed body are URL-safe Base64 with no padding, not Base58, and the envelope version is x25519-chacha20poly1305/2. A member of the old version and one of this version do not open the directed bodies of each other.
2026-12-31 crates/habilis-network-doc/wire-vectors/doc-sealed-body-v1-enc.json: replaced by doc-sealed-body-v2-enc.json: the `d` of a sealed state or meta body is URL-safe Base64 with no padding, not Base58. A member of the old version and one of this version do not open the sealed bodies of each other.
2026-12-31 crates/habilis-network-doc/wire-vectors/doc-channel-digest-v1-root.json: the frames of the digest sign the mesh id, whose text is Base64.
