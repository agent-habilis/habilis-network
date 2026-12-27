---
default: major
---

# A test of a crash ends the process

`Node::crash` and `abort_sessions` of the WebRTC transport are removed. They were hooks for tests, behind the features `iroh-test-utils` and `test-hooks`. A test of a crash runs the member in a process of its own and kills that process.
