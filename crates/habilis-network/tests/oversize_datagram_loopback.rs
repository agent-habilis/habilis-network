//! A node goes on after a UDP datagram that is larger than the receive buffer of its endpoint.
//!
//! Any host that reaches the port can send such a datagram, with no key. On macOS the receive loop of
//! `noq-udp` before 1.4.1 did not end after one: it held the thread until a datagram that fits arrived
//! on the same socket.

#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::net::{Ipv4Addr, UdpSocket};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use habilis_network::membership::{self, Inspect, JoinOptions, Request};
use habilis_network::net::Bind;
use tokio::time;

/// One byte more than the receive buffer of an endpoint: 1500 bytes less the IP and UDP headers.
const OVERSIZE: usize = 1473;

/// How long the node may take to answer after the datagram. It answers in milliseconds.
const ANSWER_DEADLINE: Duration = Duration::from_secs(10);

/// The node runs on one thread, so a receive loop that does not end stops the event loop too.
#[test]
fn a_node_answers_after_a_datagram_larger_than_its_receive_buffer() {
    let guard = habilis_network_test_tracing::init();
    habilis_network_test_tracing::run(guard, async {
        let (sink, _events) = membership::json_sink();
        let member = membership::join(&JoinOptions::default().bind(Bind::Loopback), sink)
            .await
            .expect("open a member");
        let ports = member.node.bound_ports().to_vec();
        assert!(!ports.is_empty(), "the member has a port to send to");

        let sender = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("a socket");
        for port in &ports {
            sender
                .send_to(&[0; OVERSIZE], (Ipv4Addr::LOCALHOST, *port))
                .expect("the datagram leaves");
        }
        let (answered, answer) = mpsc::channel();
        let watchdog = thread::spawn(move || {
            let in_time = answer.recv_timeout(ANSWER_DEADLINE).is_ok();
            // A datagram that fits ends the loop, so a regression fails this test and does not hang it.
            for port in ports {
                let _ = sender.send_to(&[0], (Ipv4Addr::LOCALHOST, port));
            }
            in_time
        });

        // The endpoint reads the datagram while this task waits.
        time::sleep(Duration::from_millis(200)).await;
        let roster = member
            .request(|reply| Request::Inspect(Inspect::Peers { reply }))
            .await;
        let _ = answered.send(());
        let in_time = watchdog.join().expect("the watchdog ends");
        let _ = member.node.leave().await;
        assert!(roster.is_ok(), "the loop answers: {roster:?}");
        assert!(
            in_time,
            "the node did not answer within {ANSWER_DEADLINE:?} of a datagram of {OVERSIZE} bytes"
        );
    });
}
