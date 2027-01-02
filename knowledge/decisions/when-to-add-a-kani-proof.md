---
type: Decision
title: When to add a Kani proof
description: "Add a proof where a bug is suspected or a core is critical, not to raise the count: each harness costs CI time on every run of main."
tags:
  - kani
  - quality-gates
  - ci
status: draft
generated:
  by: claude-code/2.1.355
  at: "2027-01-02T01:46:25Z"
---

# Decision

Add a proof for a critical pure core, or where you suspect a bug. Do not add one that restates the code or proves a truth table. `AGENTS.md` has the rules for writing a proof, in "Kani".

# Why

The first sweeps found real bugs, and the later ones had diminishing returns. `cargo task kani` runs every harness on each push to `main`, so a proof of low value costs time forever.

# What to do

- Prefer to make an existing weak proof stronger.
- If a harness takes more than about 30 s, make its symbolic domain smaller.
- A refactor that extracts a pure core for a proof is welcome, if production runs that core for its real decision. It must add no unreachable arm, no extra branch and no cost on a hot path.
