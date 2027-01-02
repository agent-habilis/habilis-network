# Decision

* [Mutation testing stays small](mutation-testing-stays-small.md) - The pull request job is bounded and report-only, and full sweeps run by hand, because a full sweep found test gaps but no bugs.
* [No fuzzing](no-fuzzing.md) - Fuzz targets were tried for the wire parsers and dropped: too much added complexity for a low return.
* [When to add a Kani proof](when-to-add-a-kani-proof.md) - Add a proof where a bug is suspected or a core is critical, not to raise the count: each harness costs CI time on every run of main.
