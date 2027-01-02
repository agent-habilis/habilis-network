---
type: Decision
title: No fuzzing
description: "Fuzz targets were tried for the wire parsers and dropped: too much added complexity for a low return."
tags:
  - tests
  - quality-gates
status: draft
generated:
  by: claude-code/2.1.355
  at: "2027-01-02T01:46:25Z"
---

# Decision

This project has no fuzz targets and no fuzz corpus. Do not propose them again without a new reason, such as a parser bug that the other gates could not have found.

# Why

Fuzzing of the wire parsers was built in December 2026 and closed without a merge ([#133](https://github.com/agent-habilis/habilis-network/pull/133)). The cost of one more toolchain, its corpus and its CI time was high for the few faults that it found.

# What covers the parsers instead

- Golden wire vectors pin the encoded form of each frame.
- Kani proves properties of the small pure cores.
- Unit tests check the boundaries and the error variants.
