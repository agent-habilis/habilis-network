---
default: patch
---

# A live daemon makes its lock files, its member key and its run counter again when a cleaner of old temp files deletes them, and it leaves its socket and chunk folder at its end when a twin holds its lock
