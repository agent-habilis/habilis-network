# Wire changes

A pull request that edits or deletes a fixture under a crate's `wire-vectors/` adds a line here naming the file and saying why
(AGENTS.md, Newtypes > Wire format). `scripts/wire-vectors/` fails CI otherwise. A new fixture needs no line. One line for each change,
newest last: the date, the file, the reason.

2026-12-18 crates/habilis-network-protocol/wire-vectors/digest-v1-page-whole.json: the longest version is 2^53 - 1 (a JS number holds no more), so the row of u64::MAX is now at the bound and the page hash changes.
2026-12-18 crates/habilis-network-protocol/wire-vectors/digest-v1-page-last-of-two.json: the same: the last row is at version 2^53 - 1, so the page hash changes.
2026-12-18 crates/habilis-network-protocol/wire-vectors/digest-v1-page-hash.hex: the same: the third row is at version 2^53 - 1, so the hash of the rows changes.
