---
default: minor
---

An app hears of each gossip link to a peer through `NodeApp::on_link_up`, reads how many it has with `EventLoopState::linked_peers`, and asks with `EventLoopState::reaches_a_peer` whether what it broadcasts reaches a peer. The rendezvous is no peer and does not count.
