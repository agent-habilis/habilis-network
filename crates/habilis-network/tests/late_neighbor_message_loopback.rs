//! A broadcast that is sent right after the members joined reaches all of them.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::Duration;

use habilis_network::membership::{self, Membership, Messaging, Request};
use habilis_network::net::{Bind, test_relay};
use habilis_network::protocol::Lookup;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time;

struct Member {
    membership: Membership,
    _events: UnboundedReceiver<String>,
}

async fn open(nick: &str, options: membership::JoinOptions) -> Member {
    let (sink, events) = membership::json_sink();
    let options = options.bind(Bind::Loopback).nick(Some(nick.to_owned()));
    let membership = membership::join(&options, sink)
        .await
        .expect("open a member");
    Member {
        membership,
        _events: events,
    }
}

/// The sender holds the broadcast until its first link. A member that links after that one gets it
/// too: gossip offers the messages that it still holds to each new neighbor.
#[test]
fn a_broadcast_right_after_the_joins_reaches_every_member() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run_multi_thread(guard, 4, async {
        let (relay, _server) = test_relay::spawn_plain().await.expect("local relay");
        let creator = open(
            "creator",
            membership::JoinOptions::default()
                .lookup(vec![Lookup::Relay])
                .relay_urls(vec![relay.to_string()]),
        )
        .await;
        let mesh = creator.membership.node.mesh_id().to_string();
        let joiner = || membership::JoinOptions::default().mesh(Some(mesh.clone()));
        let mut others = Vec::new();
        for index in 1..5 {
            others.push(open(&format!("member-{index}"), joiner()).await);
        }

        let body = membership::msg_body("early").expect("fits one frame");
        creator
            .membership
            .request(|reply| {
                Request::Messaging(Messaging::Send {
                    to: None,
                    body,
                    reply,
                })
            })
            .await
            .expect("the creator runs")
            .expect("the broadcast is accepted");

        let mut deaf = Vec::new();
        let deadline = time::Instant::now() + Duration::from_secs(8);
        for (index, member) in others.iter_mut().enumerate() {
            let heard = time::timeout_at(deadline, async {
                while let Some(message) = member.membership.inbound.recv().await {
                    if !message.directed && message.text == "early" {
                        return true;
                    }
                }
                false
            })
            .await
            .unwrap_or(false);
            if !heard {
                deaf.push(index + 1);
            }
        }

        others.push(creator);
        for member in others {
            let _ = member.membership.node.leave().await;
        }
        assert!(
            deaf.is_empty(),
            "members {deaf:?} never heard the broadcast"
        );
    });
}
