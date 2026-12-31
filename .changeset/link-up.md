---
default: minor
---

An app hears of each gossip link to a peer through `NodeApp::on_link_up`, and reads how many it has with `EventLoopState::linked_peers`. The rendezvous is no peer: it gives no call and does not count.
