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
2026-12-24 crates/habilis-network/wire-vectors/key-file-new.hex: the 8 bytes after the seed held the start time of the owner process. They are written as 0 and not read now, because the lock on the key lock file says who holds the key. A release up to 0.9.5 still reads the same seed and last run from such a file.
2026-12-24 crates/habilis-network/wire-vectors/lan-member-tag.txt: deleted, `lan-member-mark.txt` takes its place. The user data of a member held a hash that names the mesh. The mDNS service is now one for each mesh (`lan-service.txt`), so the record holds a fixed mark, `hn1:member`.
2026-12-25 crates/habilis-network/wire-vectors/beacon-who-frame.hex: the answer names the beacon too, by 8 bytes after the id of the member: a number that the beacon drew when it was bound.
