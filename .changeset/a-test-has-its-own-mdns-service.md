---
default: patch
---

# A test can use its own mDNS service name

The tuning of a process has a new field for tests, `mdns_service`. A node announces itself in that mDNS service and reads it. The default is unchanged. The tests that need two members to hear each other over mDNS now use a new name for each run.
