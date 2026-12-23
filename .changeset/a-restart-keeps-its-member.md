---
default: patch
---

# A node that restarts on the same state path is the same member

A run with an owner (`set_owner_pid`) kept its member key only for that owner process. An agent that restarted was a new process, so it got a new member key, and a peer that still held its nickname refused all its messages. The owner no longer changes the key: the lock on `<state>.key.lock` alone decides who has it. A later session that joins with the same nickname in the same gossip on the same machine is the same member. If a copy of the state file starts on a second machine, the newer run takes the member. The older node emits `NodeEvent::Superseded`, says goodbye for its own session, leaves the network and sends nothing more.

The error of a held state file no longer offers another nickname, which does not help for a state file that the caller named. The key file keeps its layout: the 8 bytes that held the start time of the owner are written as 0.
