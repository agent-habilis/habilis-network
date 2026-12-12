//! Security assessment probes, part 2, that need a real network peer and so do not fit the
//! in-process harness of `gossip::recv::dedup_counter_tests::security_assessment`. Each test
//! asserts the secure behaviour: a red test proves the claim.
#![cfg(all(feature = "host", feature = "iroh-test-utils"))]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use habilis_network::iroh;
use habilis_network::net::{add_peer_addr, address_book};
use habilis_network::protocol::{
    AppFrameParams, AppTag, Identity, Mesh, MeshConfig, MeshId, MeshName, Message, MessageBody,
    Nickname, Password, Seed,
};
use iroh::endpoint::presets;
use iroh::protocol::Router;
use iroh_gossip::api::Event;
use iroh_gossip::net::{GOSSIP_ALPN, Gossip};
use iroh_gossip::proto;
use n0_future::StreamExt;
use tokio::time::timeout;

/// A fresh seed, distinct per call in one process.
fn fresh_seed(tag: u8) -> Seed {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_nanos();
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(&nanos.to_le_bytes());
    bytes[16] = tag;
    Seed::new(bytes)
}

/// A bare endpoint with no discovery of its own: it finds a peer only through what the test
/// itself registers in its address book. Gossip is wired as its only accept protocol.
async fn bare_gossip_node() -> (Router, Gossip, iroh::Endpoint) {
    let secret = iroh::SecretKey::generate();
    let endpoint = iroh::Endpoint::builder(presets::Minimal)
        .secret_key(secret)
        .bind()
        .await
        .expect("bind a loopback endpoint");
    let _book = address_book(&endpoint);
    let own_endpoint = endpoint.clone();
    let gossip = Gossip::builder().spawn(own_endpoint.clone());
    let own_gossip = gossip.clone();
    let router = Router::builder(own_endpoint)
        .accept(GOSSIP_ALPN, own_gossip)
        .spawn();
    (router, gossip, endpoint)
}

/// `bytes` as lowercase hex.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Neither the mesh id text, nor the raw seed in any of its 3 common encodings, appears
/// anywhere in `frame`'s raw wire bytes: a wire change that put either in cleartext, even
/// outside the `mesh` field, would still leak the join credential to the outsider who reads it.
fn assert_no_mesh_secret_on_the_wire(frame: &[u8], mesh: &Mesh, mesh_seed: &Seed) {
    let haystack = String::from_utf8_lossy(frame);
    let mesh_text = mesh.to_string();
    assert!(
        !haystack.contains(mesh_text.as_str()),
        "the mesh id text appeared, verbatim, in the raw wire bytes of a frame"
    );
    let raw = mesh_seed.as_bytes();
    assert!(
        !bytes_contain(frame, raw),
        "the raw seed bytes appeared, byte for byte, in the raw wire bytes of a frame"
    );
    let seed_hex = hex(raw);
    assert!(
        !haystack.to_lowercase().contains(&seed_hex),
        "the seed appeared hex-encoded in the raw wire bytes of a frame"
    );
    let seed_b58 = bs58::encode(raw).into_string();
    assert!(
        !haystack.contains(&seed_b58),
        "the seed appeared base58-encoded in the raw wire bytes of a frame"
    );
}

/// Whether `needle` occurs anywhere inside `haystack`, byte for byte.
fn bytes_contain(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty()
        || haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

/// E6: an outsider with only the topic id and one member's address, and no `Mesh` value, joins
/// the gossip overlay and reads the member's `mesh` field off the wire.
async fn outsider_reads_the_mesh_field(mesh: &Mesh) -> (String, String, Vec<u8>) {
    let mesh_id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
    let topic = proto::TopicId::from_bytes(*mesh.topic_id().as_bytes());

    let (member_router, member_gossip, member_endpoint) = bare_gossip_node().await;
    let member_addr = member_endpoint.addr();
    let member_id = member_endpoint.id();

    let (outsider_router, outsider_gossip, outsider_endpoint) = bare_gossip_node().await;
    // The only fact the outsider is given: one member's address. No `Mesh`, no `Seed`.
    add_peer_addr(&address_book(&outsider_endpoint), member_addr);

    let member_topic = member_gossip
        .subscribe(topic, vec![])
        .await
        .expect("the member opens its own topic");
    let (member_send, _member_recv) = member_topic.split();

    let outsider_topic = outsider_gossip
        .subscribe(topic, vec![member_id])
        .await
        .expect("the outsider subscribes with only an id and an address");
    let (_outsider_send, mut outsider_recv) = outsider_topic.split();

    timeout(Duration::from_secs(10), outsider_recv.joined())
        .await
        .expect("the outsider's join does not time out")
        .expect("the outsider joins the swarm with no proof of membership");

    let identity = Identity::generate();
    let params = AppFrameParams::new(
        AppTag::try_new("plain_tag").expect("tag"),
        None,
        None,
        MessageBody::try_new("not for outsiders").expect("body"),
    );
    let frame = Message::new_app(&mesh_id, &nick("alice"), params).sign(&identity);
    let bytes = frame.serialize().expect("serialize").into_bytes();

    let received = loop {
        member_send
            .broadcast(bytes.clone())
            .await
            .expect("the member broadcasts");
        let event = timeout(Duration::from_secs(2), outsider_recv.next()).await;
        if let Ok(Some(Ok(Event::Received(message)))) = event {
            break message.content;
        }
    };

    let parsed = Message::parse(&received).expect("the outsider parses the real wire bytes");

    member_router.shutdown().await.ok();
    outsider_router.shutdown().await.ok();

    (parsed.mesh.to_string(), mesh.to_string(), received.to_vec())
}

fn nick(text: &str) -> Nickname {
    Nickname::try_new(text).expect("a valid test nickname")
}

/// E6, plain mesh: the outsider reconstructs the exact mesh id from the wire.
#[tokio::test]
async fn e6_plain_mesh_outsider_reads_the_full_mesh_id_off_the_wire() {
    let _guard = habilis_network_test_tracing::init();
    let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
    let mesh_seed = fresh_seed(1);
    let mesh = Mesh::try_new(
        mesh_seed,
        MeshName::try_new("e6-plain").expect("a name"),
        config,
    )
    .expect("a mesh");

    let (seen, real, wire_bytes) = outsider_reads_the_mesh_field(&mesh).await;
    println!("E6 plain: outsider saw mesh id {seen}");

    assert_ne!(
        seen, real,
        "the outsider, with only a topic id and one member's address, read the full mesh id \
         (the join credential) off the wire"
    );
    assert_no_mesh_secret_on_the_wire(&wire_bytes, &mesh, &mesh_seed);
}

/// E6, password mesh: a password changes nothing about the `mesh` field.
#[tokio::test]
async fn e6_password_mesh_outsider_reads_the_full_mesh_id_off_the_wire() {
    let _guard = habilis_network_test_tracing::init();
    let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
    let mesh_seed = fresh_seed(2);
    let mut mesh = Mesh::try_new(
        mesh_seed,
        MeshName::try_new("e6-pw").expect("a name"),
        config,
    )
    .expect("a mesh");
    mesh.set_password(Password::new("secret".to_owned()));

    let (seen, real, wire_bytes) = outsider_reads_the_mesh_field(&mesh).await;
    println!("E6 password: outsider saw mesh id {seen}");

    assert_ne!(
        seen, real,
        "a password did not stop the mesh id from leaking off the wire"
    );
    assert_no_mesh_secret_on_the_wire(&wire_bytes, &mesh, &mesh_seed);
}

/// E6, invite mesh: the issuer key changes nothing about the `mesh` field either.
#[tokio::test]
async fn e6_invite_mesh_outsider_reads_the_full_mesh_id_off_the_wire() {
    let _guard = habilis_network_test_tracing::init();
    let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback mesh");
    let mesh_seed = fresh_seed(3);
    let mut mesh = Mesh::try_new(
        mesh_seed,
        MeshName::try_new("e6-invite").expect("a name"),
        config,
    )
    .expect("a mesh");
    mesh.set_invite();

    let (seen, real, wire_bytes) = outsider_reads_the_mesh_field(&mesh).await;
    println!("E6 invite: outsider saw mesh id {seen}");

    assert_ne!(
        seen, real,
        "an invite-only mesh still put its full mesh id on the wire in clear"
    );
    assert_no_mesh_secret_on_the_wire(&wire_bytes, &mesh, &mesh_seed);
}
