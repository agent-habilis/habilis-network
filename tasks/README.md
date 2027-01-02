# tasks

The workspace task runner. Run `cargo task <task>` from anywhere in the
workspace.

Three jobs:

- The quality gate. Everything `.github/workflows/ci.yml` runs lives in
  `src/gate.rs` as data (`STEPS`), so you can run the gate locally with
  `cargo task ci` and narrow it to one crate with `-p`, or to what your diff
  touches with `--changed` (the crates that own a changed file, plus every crate
  that depends on them; a root file or `tasks/` selects the whole workspace).
  With `--changed`, cargo builds the whole workspace and compiles only what
  the diff made stale. The selected crates decide which test programs run.
- `cargo task e2e`. The browser tests of the WebRTC crate need a long
  preamble, and each step fails without naming its cause. The runner does
  the preamble and names the causes.
- `cargo task benchmark`. Bulk throughput over the transports: habilis-network over
  WebRTC in every pairing (Chrome↔Chrome, Chrome↔native, Safari
  Technology Preview↔native, STP↔Chrome, native↔native) against plain iroh
  and a bare data channel. Results and their reading are
  in `docs/perf/benchmark.md`.

If the gate and the workflow disagree, the workflow wins: CI is what
gates the branch.

## The property tests

`cargo task property` runs the tests with `prop_` in their name. It fails if a
package that `-p` names holds none. A `--changed` selection that holds none
passes and runs nothing.

## A new checkout

`cargo task warm <checkout>` gives a new checkout of this repository a copy of
this target folder without the builds of the crates of the repository. The new
checkout builds its own crates and no dependency.

Never copy `target` by hand. Cargo trusts the age of a file, so a copied build of
a crate of the repository can count as fresh. A test then runs the code of the
other checkout, and can be green where it must be red.

One control (2026-12-30, macOS, 1 run of each):

- `cargo clippy --workspace --all-targets` took 72.9 s with no target folder
  and 35.9 s after `warm`. It built 437 units and 19 units.
- `warm` took 11.7 s, with the build of the task runner. With it, the first
  result of the new checkout came after 47.6 s.
- With a plain copy, a test that was planted in the new checkout did not run,
  and the result was green. After `warm`, the test ran and was red.
