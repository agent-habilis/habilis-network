---
default: patch
---

# Refuse a link vector whose seq is ahead of the clock

A link vector with a `seq` ahead of the wall clock was never too old, so a copy of the last vector of a peer that left came back after its tombstone ended. A vector whose `seq` is more than the max age ahead of the clock is now refused, and a tombstone lives for two max ages, which covers the time that a copy of an accepted vector still passes the age check.
