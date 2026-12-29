---
default: patch
---

# A netplay session no longer fails at the last frame numbers

`P2PSession::publish_checksum` failed when the last confirmed frame was 2147483644 or higher, which is the last multiple of the checksum interval (4) that a frame number holds. At 60 frames in a second, a session gets there after 414 days. A debug build panicked with an overflow. In a release build the frame number wrapped, so the loop never ended and its list grew until the memory was full. The list of due frames now ends at the last multiple.
