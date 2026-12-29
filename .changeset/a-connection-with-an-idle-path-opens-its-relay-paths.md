---
default: patch
---

# A connection whose only path is idle opens its relay paths

The pins of iroh, noq and net-tools move. When the only path of a connection is idle, the client now opens a path to each relay address that it knows and has no path to, and the idle path ends only when another path is established. A path that does not open is abandoned after the path idle timeout, and gives its place to another path. The waits before each check for a direct path are 5, 10, 20 and 40 s, then 60 s.
