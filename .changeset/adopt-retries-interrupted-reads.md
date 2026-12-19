---
default: patch
---

# A file adopt retries an interrupted read

`DiskOrigin::adopt` failed with a store error when a read of the file was interrupted (`ErrorKind::Interrupted`), though the file was readable. It now retries the read, as `read_exact` does.
