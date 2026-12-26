---
default: patch
---

# A member repairs faster after a wake, and before it has any link

A process that woke from a suspend opens the 6 s repair window at once, where it waited for the next heal tick. A member that never linked tries again about 1, 2, 4 and 8 s after that window, so a mesh that appears late is found sooner.
