---
default: patch
---

# The WebRTC sessions of an endpoint end with its last handle

When an endpoint is closed and its last handle is gone, each of its WebRTC sessions closes too, and the far side of each session hears it at once.
