# Wire changes

A pull request that edits or deletes a fixture under a crate's `wire-vectors/` adds a line here naming the file and saying why
(AGENTS.md, Newtypes > Wire format). `scripts/wire-vectors/` fails CI otherwise. A new fixture needs no line. One line for each change,
newest last: the date, the file, the reason.
2026-12-18 crates/habilis-network-netplay/wire-vectors/constants.txt: the tags of the rollback frames carry the wire number (`rb_input_2`, `rb_lobby_2`), because the session id is masked to 53 bits and the checksum is 53 bits, so a build of the old wire must not read a frame of this one. The slash form of the design does not fit an app tag, which is letters, digits and underscore.
