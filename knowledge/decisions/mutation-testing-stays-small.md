---
type: Decision
title: Mutation testing stays small
description: The pull request job is bounded and report-only, and full sweeps run by hand, because a full sweep found test gaps but no bugs.
tags:
  - tests
  - quality-gates
  - ci
status: draft
generated:
  by: claude-code/2.1.355
  at: "2027-01-02T01:46:25Z"
---

# Decision

Keep the mutants job of a pull request bounded and report-only, and keep the full sweep manual. Do not plan more sweeps as routine work. `AGENTS.md` has the commands and the rules, in "Mutants".

# Why

The first full sweep, in December 2026, ran about 1,700 mutants. It found roughly 200 gaps in the tests and no bug in the product. Mutation testing measures how strong the tests are. It does not look for faults, so it must not take much CI time.

# What to do

If you change the job, check that it still ends inside its budget. To look for bugs, write a test for the suspected fault instead.
