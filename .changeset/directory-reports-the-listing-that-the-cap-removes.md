---
default: major
---

# A directory reports the listing that its cap removes

A directory holds at most 256 listings. When a new mesh pushed out the stalest one, no change said so, and the list of a reader grew past the cap. `Listings::note` now returns an iterator of changes in place of an `Option`, and `ListingChange` has a `Lost` variant for the listing that went.

A caller changes 2 things. Loop over the result of `note` (`for change in listings.note(body, now)`), where it matched on `Some(change)` before. Handle `ListingChange::Lost(mesh)` as a listing that ended, the same as an id that `expire` returns.
