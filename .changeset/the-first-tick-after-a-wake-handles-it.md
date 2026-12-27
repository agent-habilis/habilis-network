---
default: patch
---

# The first tick after a wake handles the wake

The first maintenance tick after a sleep of the process opens the window of the wake, which lasts for 1 heal period. In that window a member tries the rendezvous again at a fast pace. It asks nobody who serves the rendezvous before the window is over, unless it lost a link.
