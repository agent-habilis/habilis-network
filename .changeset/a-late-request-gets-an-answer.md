---
default: major
---

# A request that is sent as a run ends does not leave its caller waiting

A request that reached the loop's channel just as the run ended could stay there, with its reply channel open, for as long as a sender of the channel lived. The caller then waited for ever. The run now closes each of these channels and drops such a request, so the caller gets the error of a closed channel. On a native target, a run that is dropped outside a tokio runtime, or while its runtime shuts down, cannot do this for a send that is not complete yet.

With mDNS on, an address lookup that starts just as the mDNS reader ends now ends too, where its stream could stay open for ever.

`NodeDriver::Session` and `NodeDriver::Http` are now `'static`. A driver with a borrowed type there changes it to an owned type.
