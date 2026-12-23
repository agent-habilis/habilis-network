---
default: patch
---

# A node that restarts on the same state path is the same member

A run with an owner (`set_owner_pid`) kept its member key only for that owner process. An agent that restarted was a new process, so it got a new member key, and a peer that still held its nickname refused all its messages. The owner no longer changes the key: the lock on `<state>.key.lock` alone decides who has it. A later session that joins with the same nickname in the same gossip on the same machine is the same member. The last start wins: the run of a start is the microseconds of the wall clock, or 1 more than the last run when the clock is not past it. So when a copy of the state file starts on a second machine, the later start takes the member. The older node emits `NodeEvent::Superseded`, says goodbye for its own session, leaves the network and sends nothing more.

The error of a held state file no longer offers another nickname, which does not help for a state file that the caller named. The key file keeps its layout: the 8 bytes that held the start time of the owner are written as 0.

Known limits of the order of starts. For copies of 1 state file on 2 machines, the order comes from their clocks: a machine whose clock is far ahead wins over a later start on a right clock. 2 starts in the same microsecond are still a tie, and the peers hold the one that came first. A copy on an older release counts by 1, so it loses against a copy of this release that started earlier. A run now tells a peer when its daemon started.
