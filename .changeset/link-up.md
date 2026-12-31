---
default: minor
---

An app hears of each gossip link to a peer through `NodeApp::on_link_up`, and reads how many it has with `EventLoopState::linked_peers`. The rendezvous is no peer and does not count. `EventLoopState::reaches_a_peer` also is true when the only way to a live member is through the rendezvous, and `on_link_up` is called for that link then.
