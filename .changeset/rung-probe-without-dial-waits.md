---
default: patch
---

# A rung probe that cannot dial reports silence after the probe time

A probe of a private ladder rung whose throwaway endpoint could not be built reported "no answer" at once. A member that is not meshed reads the ladder again on every probe report, so it asked again at once, in a loop that also re-grafted the rendezvous on every pass. Such a probe now reports after `RENDEZVOUS_PROBE` (1 s), the time that a real silent rung takes. The test hook that makes a member read every rung as silence takes the same path, so the Matrix test `a_start_burst_on_a_host_that_answers_late_binds_no_second_rung` no longer meets a flood of re-grafts.
