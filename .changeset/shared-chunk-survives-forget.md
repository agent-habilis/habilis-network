---
default: patch
---

# A chunk that two served files share still answers when one of them goes

`DiskOrigin` resolved each chunk address to the first file adopted that held it. When that file was forgotten, the address was dropped, and when it changed on disk, the address answered nothing, though a second served file still held the same bytes. Each address now lists every served file that holds it, in the order they were adopted: the first that still holds the bytes answers.
