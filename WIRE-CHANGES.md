# Wire changes

A pull request that edits or deletes a fixture under a crate's `wire-vectors/` adds a line here naming the file and saying why
(AGENTS.md, Newtypes > Wire format). `scripts/wire-vectors/` fails CI otherwise. A new fixture needs no line. One line for each change,
newest last: the date, the file, the reason.
