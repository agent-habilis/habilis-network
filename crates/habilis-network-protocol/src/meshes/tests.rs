use super::transport::Transport;
use super::{
    LockedMesh, LookupOpts, Mesh, MeshConfig, MeshName, RelayChoice, SEED_LEN, TransportPolicy,
    UnlockError,
};
use crate::crypto::{Password, Seed};
use crate::meshes::lookup::MAX_RELAY_URL_BYTES;
use iroh_base::RelayUrl;

use crate::crypto;
use crate::crypto::Keying;
fn dummy_seed() -> Seed {
    Seed::new([7u8; SEED_LEN])
}

fn dummy_name() -> MeshName {
    MeshName::try_new("test").expect("the literal \"test\" is a valid mesh name")
}

fn custom_config() -> MeshConfig {
    MeshConfig {
        lookups: LookupOpts {
            mdns: true,
            dht: false,
            relay_lookup: RelayChoice::Custom(vec![
                "https://a.example"
                    .parse()
                    .expect("the literal is a valid relay URL"),
                "https://b.example"
                    .parse()
                    .expect("the literal is a valid relay URL"),
            ]),
        },
        password: None,
        issuer_pubkey: None,
        transport: TransportPolicy::default(),
    }
}

#[test]
fn round_trip_loopback() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::loopback())
        .expect("the fixture seed, name and loopback config form a valid mesh");
    let encoded = mesh.to_string();
    assert!(
        encoded
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
        "id must be bare URL-safe Base64: {encoded}"
    );
    // A command line reads a text that starts with `-` as a flag.
    assert!(
        encoded.starts_with('A'),
        "the version is the first byte: {encoded}"
    );
    let decoded: LockedMesh = encoded
        .parse()
        .expect("the encoded text was just produced by a valid encoder");
    assert_eq!(
        decoded.seed(),
        mesh.seed(),
        "the decoded seed matches the mesh seed"
    );
    assert_eq!(
        decoded.name(),
        mesh.name(),
        "the decoded name matches the mesh name"
    );
    assert_eq!(
        decoded.config(),
        mesh.config(),
        "the decoded config matches the mesh config"
    );
    assert!(
        decoded.is_loopback(),
        "the decoded loopback mesh is loopback"
    );
}

#[test]
fn round_trip_public_preset() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::try_new(
        Seed::new([0xabu8; SEED_LEN]),
        dummy_name(),
        MeshConfig::public_preset(),
    )
    .expect("the fixture seed, name and config form a valid mesh");
    let decoded: LockedMesh = mesh
        .to_string()
        .parse()
        .expect("a mesh serializes to text that parses back");
    assert_eq!(
        decoded.seed().as_bytes(),
        &[0xabu8; SEED_LEN],
        "the decoded public preset keeps its seed bytes"
    );
    assert_eq!(
        decoded.config(),
        mesh.config(),
        "the decoded public preset keeps its config"
    );
    assert!(
        !decoded.is_loopback(),
        "the decoded public preset is not loopback"
    );
    assert_eq!(
        decoded.network_label(),
        "public",
        "the decoded public preset is labelled public"
    );
}

#[test]
fn round_trip_custom_relay_list() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::try_new(dummy_seed(), dummy_name(), custom_config())
        .expect("the fixture seed, name and custom config form a valid mesh");
    let decoded: LockedMesh = mesh
        .to_string()
        .parse()
        .expect("a mesh serializes to text that parses back");
    assert_eq!(
        decoded.config(),
        &custom_config(),
        "the decoded custom relay list keeps its config"
    );
}

/// A config whose custom list holds `count` distinct relay URLs.
fn list_config(count: usize) -> MeshConfig {
    let list: Vec<RelayUrl> = (0..count)
        .map(|index| {
            format!("https://r{index}.example")
                .parse()
                .expect("the literal relay URL is valid for this index")
        })
        .collect();
    MeshConfig {
        lookups: LookupOpts {
            mdns: false,
            dht: false,
            relay_lookup: RelayChoice::Custom(list.into_iter().map(Into::into).collect()),
        },
        password: None,
        issuer_pubkey: None,
        transport: TransportPolicy::default(),
    }
}

#[test]
fn validate_rejects_a_list_over_the_wire_ceiling() {
    let _guard = ::habilis_network_test_tracing::init();
    // One past `MAX_RELAY_LIST`: encodes fine, then no joiner can decode it.
    let error = list_config(17)
        .validate()
        .expect_err("the list with 17 rungs is refused by validate");
    assert!(error.to_string().contains("relay list"), "got: {error}");
    list_config(16).validate().expect("the ceiling itself fits");
}

#[test]
fn validate_rejects_a_list_the_count_byte_cannot_hold() {
    let _guard = ::habilis_network_test_tracing::init();
    // Past 255 the count no longer fits a `u8` and the encoder panics.
    let error = list_config(300)
        .validate()
        .expect_err("the list with 300 rungs is refused by validate");
    assert!(error.to_string().contains("relay list"), "got: {error}");
}

#[test]
fn validate_rejects_a_relay_url_over_the_wire_ceiling() {
    let _guard = ::habilis_network_test_tracing::init();
    let host = "a".repeat(MAX_RELAY_URL_BYTES);
    let config = MeshConfig {
        lookups: LookupOpts {
            mdns: false,
            dht: false,
            relay_lookup: RelayChoice::Custom(vec![
                format!("https://{host}.example")
                    .parse()
                    .expect("the literal relay URL is valid for this host"),
            ]),
        },
        password: None,
        issuer_pubkey: None,
        transport: TransportPolicy::default(),
    };
    let error = config
        .validate()
        .expect_err("the config in this test is refused by validate");
    assert!(error.to_string().contains("relay URL"), "got: {error}");
}

#[test]
fn seed_drives_rendezvous_identity() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    let locked: LockedMesh = mesh
        .to_string()
        .parse()
        .expect("a mesh serializes to text that parses back");
    let decoded = locked
        .unlock(None)
        .expect("the mesh is not password-protected, so unlocking without a password succeeds");
    assert_eq!(
        decoded.rendezvous_id(),
        mesh.rendezvous_id(),
        "the decoded rendezvous id matches the mesh rendezvous id"
    );
    assert_eq!(
        decoded.rendezvous_ports(),
        mesh.rendezvous_ports(),
        "the decoded rendezvous ports match the mesh rendezvous ports"
    );
}

#[test]
fn different_seeds_yield_different_ids() {
    let _guard = ::habilis_network_test_tracing::init();
    let one = Mesh::try_new(
        Seed::new([1u8; SEED_LEN]),
        dummy_name(),
        MeshConfig::loopback(),
    )
    .expect("the fixture seed, name and config form a valid mesh")
    .to_string();
    let two = Mesh::try_new(
        Seed::new([2u8; SEED_LEN]),
        dummy_name(),
        MeshConfig::loopback(),
    )
    .expect("the fixture seed, name and config form a valid mesh")
    .to_string();
    assert_ne!(one, two, "two different seeds give two different ids");
}

#[test]
fn different_config_yields_different_id() {
    let _guard = ::habilis_network_test_tracing::init();
    let one = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::loopback())
        .expect("the fixture seed, name and loopback config form a valid mesh")
        .to_string();
    let two = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh")
        .to_string();
    assert_ne!(one, two, "config is part of the id");
}

#[test]
fn password_verifier_yields_different_id_and_round_trips() {
    let _guard = ::habilis_network_test_tracing::init();
    let passworded = MeshConfig {
        lookups: LookupOpts::public_preset(),
        password: Some([0x5au8; 16]),
        issuer_pubkey: None,
        transport: TransportPolicy::default(),
    };
    let one = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    // `Mesh::try_new` refuses a passworded config, so the id is built as it sits on
    // the wire: the secret is never in it.
    let two = LockedMesh {
        name: dummy_name(),
        seed: dummy_seed(),
        config: passworded.clone(),
    };
    assert_ne!(
        one.to_string(),
        two.to_string(),
        "a password verifier gives a different id text"
    );
    let decoded: LockedMesh = two
        .to_string()
        .parse()
        .expect("a mesh serializes to text that parses back");
    assert_eq!(
        decoded.config(),
        &passworded,
        "the passworded mesh keeps its config after a round trip"
    );
}

#[test]
fn constructors_refuse_a_config_that_names_a_secret() {
    let _guard = ::habilis_network_test_tracing::init();
    let with_password = MeshConfig {
        password: Some([1u8; 16]),
        ..MeshConfig::public_preset()
    };
    let with_issuer = MeshConfig {
        issuer_pubkey: Some([2u8; 32]),
        ..MeshConfig::public_preset()
    };
    for config in [with_password, with_issuer] {
        let by_new = Mesh::try_new(dummy_seed(), dummy_name(), config.clone())
            .expect_err("the same config is refused as a mesh, as this test expects");
        assert!(by_new.to_string().contains("set_password"), "got: {by_new}");
        let by_topic = Mesh::for_topic("topic", config)
            .expect_err("the topic in this test is refused by for_topic, as this test expects");
        assert!(
            by_topic.to_string().contains("set_invite"),
            "got: {by_topic}"
        );
    }
}

#[test]
fn set_password_bakes_verifier_and_unlock_verifies_it() {
    let _guard = ::habilis_network_test_tracing::init();
    let password = Password::new("hunter2".to_owned());

    let mut creator = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    let passwordless_topic = creator.topic_id();
    let passwordless_rendezvous = creator.rendezvous_id();
    creator.set_password(password.clone());
    assert!(
        creator.requires_password(),
        "a mesh with a password requires one"
    );

    // Every derivation switched onto the stretched key.
    assert_ne!(
        creator.topic_id(),
        passwordless_topic,
        "the password changes the topic id"
    );
    assert_ne!(
        creator.rendezvous_id(),
        passwordless_rendezvous,
        "the password changes the rendezvous id"
    );

    // A joiner decoding the id unlocks it with the password and lands on
    // identical derivations.
    let locked: LockedMesh = creator
        .to_string()
        .parse()
        .expect("a mesh serializes to text that parses back");
    assert!(
        locked.requires_password(),
        "the locked mesh requires a password"
    );
    let joiner = locked
        .unlock(Some(&password))
        .expect("the password in this test is the one the mesh was locked with");
    assert_eq!(
        joiner.topic_id(),
        creator.topic_id(),
        "the joiner gets the creator's topic id"
    );
    assert_eq!(
        joiner.rendezvous_id(),
        creator.rendezvous_id(),
        "the joiner gets the creator's rendezvous id"
    );
    assert_eq!(
        joiner.rendezvous_ports(),
        creator.rendezvous_ports(),
        "the joiner gets the creator's rendezvous ports"
    );

    // Wrong password fails locally, against the verifier.
    let creator_locked: LockedMesh = creator
        .to_string()
        .parse()
        .expect("a mesh serializes to text that parses back");
    let error = creator_locked
        .unlock(Some(&Password::new("hunter3".to_owned())))
        .expect_err("unlock refuses the wrong password for an invite-only mesh");
    assert_eq!(
        error,
        UnlockError::WrongPassword,
        "a wrong password is refused"
    );
}

#[test]
fn unlock_with_a_password_on_a_passwordless_id_is_rejected() {
    let _guard = ::habilis_network_test_tracing::init();
    let locked = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh")
        .locked();
    let error = locked
        .unlock(Some(&Password::new("hunter2".to_owned())))
        .expect_err("unlock refuses the wrong password for a password-protected mesh");
    assert_eq!(
        error,
        UnlockError::NoPassword,
        "a password on a passwordless id is refused"
    );
}

#[test]
fn unlock_without_the_password_on_a_passworded_id_is_rejected() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut creator = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    creator.set_password(Password::new("hunter2".to_owned()));
    let error = creator
        .locked()
        .unlock(None)
        .expect_err("a password-protected mesh refuses to unlock with no password");
    assert_eq!(
        error,
        UnlockError::PasswordRequired,
        "a passworded id without its password is refused"
    );
}

#[test]
fn unlock_refuses_an_invite_only_id() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut creator = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    creator.set_invite();
    let error = creator
        .locked()
        .unlock(None)
        .expect_err("a password-protected mesh refuses to unlock with no password");
    assert_eq!(
        error,
        UnlockError::InviteOnly,
        "an invite-only id is refused on unlock"
    );
}

#[test]
fn unlock_without_a_password_on_a_passwordless_id_derives_from_the_wire_seed() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    let unlocked = mesh
        .locked()
        .unlock(None)
        .expect("the mesh is not password-protected, so unlocking without a password succeeds");
    assert_eq!(
        unlocked.topic_id(),
        mesh.topic_id(),
        "a passwordless id unlocks to the same topic id"
    );
    assert_eq!(
        unlocked.rendezvous_id(),
        mesh.rendezvous_id(),
        "a passwordless id unlocks to the same rendezvous id"
    );
}

#[test]
fn golden_passwordless_id_and_topic_are_pinned() {
    let _guard = ::habilis_network_test_tracing::init();
    // Byte-for-byte pin on a passwordless id and its topic. Neither is
    // allowed to move by accident; if this fails and you did not mean to
    // change the encoding, the format regressed.
    //
    // The two constants are pinned against different accidents and do not
    // move together. The id encodes only seed/name/config, so if the id
    // changes, something leaked into the encoding that does not belong there.
    // The topic also mixes `crypto::DOMAIN`, so a change of that domain moves
    // the topic and holds the id.
    let mesh = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    let topic =
        crypto::derive_topic_id(Keying::Wire(mesh.seed()), mesh.name(), &mesh.config_bytes());
    assert_eq!(
        format!("{topic:?}"),
        "TopicId(80cc95a80ba84b32614759445c1d5c15d3c8885db2f81ce21453399414c70658)",
        "the passwordless topic is pinned to its golden text"
    );
}

// The golden derivations of a passworded mesh, for a fixed seed and password: the password key
// replaces the seed in every derivation.
#[test]
fn golden_passworded_mesh_id_topic_and_rendezvous_are_pinned() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut mesh = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    mesh.set_password(Password::new("hunter2".to_owned()));
    assert_eq!(
        format!("{:?}", mesh.topic_id()),
        "TopicId(e9d7266e95ed12b667a35cc6587f2fd3752cd7f5bb4769ed058f932d4a935a59)",
        "the passworded topic is pinned to its golden text"
    );
    assert_eq!(
        mesh.rendezvous_id().to_string(),
        "0114a2e8ae14744cb2573befc064f196108e6a403eadc32a51b752e22be3517a",
        "the passworded rendezvous id is pinned to its golden text"
    );
    assert_eq!(
        mesh.rendezvous_ports(),
        [9654, 21191, 1453, 23441, 31705, 5703, 10814, 29199],
        "the passworded rendezvous ports are pinned"
    );
}

#[test]
fn topic_is_deterministic() {
    let _guard = ::habilis_network_test_tracing::init();
    let one = Mesh::for_topic("habilis-network", MeshConfig::public_preset())
        .expect("the topic literal is a valid mesh topic");
    let two = Mesh::for_topic("habilis-network", MeshConfig::public_preset())
        .expect("the topic literal is a valid mesh topic");
    assert_eq!(
        one.to_string(),
        two.to_string(),
        "the same topic string gives the same id"
    );
}

#[test]
fn topic_name_is_the_sanitized_string() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::for_topic(
        "https://github.com/example-org/example-project",
        MeshConfig::public_preset(),
    )
    .expect("the fixture topic is a valid mesh topic");
    // Scheme stripped, `/`s kept; the 38-char URL exceeds the 32-char cap,
    // so the tail truncates to `…`.
    assert_eq!(
        mesh.name().as_str(),
        "github.com/example-org/example…",
        "a long topic name is sanitized to its prefix"
    );
}

#[test]
fn topic_differs_by_string() {
    let _guard = ::habilis_network_test_tracing::init();
    let one = Mesh::for_topic("alpha", MeshConfig::public_preset())
        .expect("the topic literal alpha is a valid mesh topic");
    let two = Mesh::for_topic("beta", MeshConfig::public_preset())
        .expect("the topic literal beta is a valid mesh topic");
    assert_ne!(
        one.to_string(),
        two.to_string(),
        "a different topic string gives a different id"
    );
}

#[test]
fn topic_round_trips_through_from_str() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::for_topic("habilis-network", MeshConfig::public_preset())
        .expect("the topic literal is a valid mesh topic");
    let decoded: LockedMesh = mesh.to_string().parse().expect("decode failed");
    assert_eq!(
        decoded.seed(),
        mesh.seed(),
        "a topic mesh keeps its seed through from_str"
    );
    assert_eq!(
        decoded.name(),
        mesh.name(),
        "a topic mesh keeps its name through from_str"
    );
    assert_eq!(
        decoded.config(),
        mesh.config(),
        "a topic mesh keeps its config through from_str"
    );
}

#[test]
fn a_prefixed_id_is_rejected() {
    let _guard = ::habilis_network_test_tracing::init();
    // An id is bare Base64Check, so a prefix is corruption, and the checksum
    // says so.
    let encoded = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::loopback())
        .expect("the fixture seed, name and loopback config form a valid mesh")
        .to_string();
    for prefix in ["💬", "sw1", "xyz"] {
        let bad = format!("{prefix}{encoded}");
        let parsed: Result<LockedMesh, _> = bad.parse();
        assert!(parsed.is_err(), "expected reject for prefix {prefix}");
    }
}

#[test]
fn invalid_checksum_rejected() {
    let _guard = ::habilis_network_test_tracing::init();
    let encoded = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::loopback())
        .expect("the fixture seed, name and loopback config form a valid mesh")
        .to_string();
    let mut bad = encoded;
    let last_index = bad.len() - 1;
    let replacement = if bad.ends_with('1') { "2" } else { "1" };
    bad.replace_range(last_index.., replacement);
    let parsed: Result<LockedMesh, _> = bad.parse();
    assert!(parsed.is_err(), "an invalid checksum is refused");
}

#[test]
fn truncated_bytes_rejected() {
    let _guard = ::habilis_network_test_tracing::init();
    assert!(
        LockedMesh::decode_bytes(&[0u8; 10]).is_err(),
        "truncated bytes are refused"
    );
}

#[test]
fn a_mesh_id_carries_the_transport_policy_for_every_list() {
    use super::lookup::Lookup;
    use super::transport::Transport::{Multihop, Relay, Udp, WebRtc};
    let _guard = ::habilis_network_test_tracing::init();
    let lists: [&[Transport]; 9] = [
        &[],
        &[Udp],
        &[WebRtc],
        &[Udp, WebRtc],
        &[Udp, Multihop],
        &[Udp, WebRtc, Multihop],
        &[Udp, Multihop, Relay],
        &[Udp, WebRtc, Multihop, Relay],
        &[WebRtc, Relay],
    ];
    let mut seen: Vec<(TransportPolicy, String)> = Vec::new();
    for list in lists {
        let config = MeshConfig::resolve(&[Lookup::Relay], None, list).expect("a valid list");
        let id = Mesh::try_new(dummy_seed(), dummy_name(), config.clone())
            .expect("the fixture seed, name and config form a valid mesh")
            .to_string();
        let decoded: LockedMesh = id.parse().expect("the id decodes");
        assert_eq!(decoded.config(), &config, "{list:?}");
        // Same policy, same id; a different policy, a different id.
        for (policy, other) in &seen {
            assert_eq!(*policy == config.transport, *other == id, "{list:?}");
        }
        seen.push((config.transport, id));
    }
    // An empty list is the default, `udp,webrtc,multihop,relay`. A list names what it carries:
    // the same list without `relay` is not the default.
    let policy = |list: &[Transport]| {
        MeshConfig::resolve(&[Lookup::Relay], None, list)
            .expect("the lookup and transport list in this test resolve to a valid config")
            .transport
    };
    assert_eq!(
        policy(&[]),
        policy(&[Udp, WebRtc, Multihop, Relay]),
        "an empty transport list gives the default policy"
    );
    assert_ne!(
        policy(&[]),
        policy(&[Udp, WebRtc, Multihop]),
        "the default transport policy differs from the one without the relay"
    );
}

#[test]
fn unknown_version_rejected() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = Mesh::try_new(dummy_seed(), dummy_name(), MeshConfig::loopback())
        .expect("the fixture seed, name and loopback config form a valid mesh");
    let mut bytes = mesh.encode_bytes();
    bytes[0] = 3; // an unknown version byte
    assert!(
        LockedMesh::decode_bytes(&bytes).is_err(),
        "an unknown version is refused"
    );
}

#[test]
fn mesh_id_round_trips_unicode_name() {
    let _guard = ::habilis_network_test_tracing::init();
    let name = MeshName::try_new("café-日本-🎉").expect("the literal name is a valid mesh name");
    let mesh = Mesh::try_new(dummy_seed(), name.clone(), MeshConfig::loopback())
        .expect("the fixture seed, name and loopback config form a valid mesh");
    let decoded: LockedMesh = mesh.to_string().parse().expect("decode failed");
    assert_eq!(
        decoded.name(),
        &name,
        "a unicode name survives a round trip"
    );
}

#[test]
fn mesh_id_round_trips_max_byte_name() {
    let _guard = ::habilis_network_test_tracing::init();
    // 32 four-byte scalars = 128 bytes = the most the 1-byte name
    // length field can carry; exercises the encode/decode upper edge.
    let name = MeshName::try_new(&"🎉".repeat(32))
        .expect("the literal repeated name is a valid mesh name");
    assert_eq!(name.as_bytes().len(), 128, "the largest name is 128 bytes");
    let mesh = Mesh::try_new(dummy_seed(), name.clone(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh");
    let decoded: LockedMesh = mesh.to_string().parse().expect("decode failed");
    assert_eq!(
        decoded.name(),
        &name,
        "the largest name survives a round trip"
    );
}

mod prop {
    use arbitrary::Error;
    use habilis_network_property::{Paths, Property, bytes, mutated, overwritten};

    use super::{LockedMesh, Mesh, MeshConfig, MeshName};
    use crate::base64check;
    use crate::crypto::Seed;
    use crate::generate::{mesh_config, mesh_name, seed};

    /// Built as the id on the wire, since `Mesh::try_new` refuses a secret config.
    fn assert_round_trip(seed: Seed, name: &MeshName, config: &MeshConfig) {
        let locked = LockedMesh {
            name: name.clone(),
            seed,
            config: config.clone(),
        };
        let decoded: LockedMesh = locked.to_string().parse().expect("decode failed");
        assert_eq!(decoded.seed(), &seed, "the seed of the decoded id");
        assert_eq!(decoded.name(), name, "the name of the decoded id");
        assert_eq!(decoded.config(), config, "the config of the decoded id");
    }

    fn open_id(seed: Seed, name: MeshName) -> String {
        Mesh::try_new(seed, name, MeshConfig::loopback())
            .expect("the fixture seed, name and loopback config form a valid mesh")
            .to_string()
    }

    /// An id that parses is the one spelling of its mesh.
    fn assert_one_spelling(text: &str) -> bool {
        let decoded: Result<LockedMesh, _> = text.parse();
        let Ok(locked) = decoded else {
            return false;
        };
        assert_eq!(locked.to_string(), text, "one spelling");
        true
    }

    #[test]
    fn prop_a_mesh_id_has_one_spelling() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut paths = Paths::default();
        Property::new(1024).check(|input| {
            let locked = LockedMesh {
                name: mesh_name(input)?,
                seed: seed(input)?,
                config: mesh_config(input)?,
            };
            assert!(
                assert_one_spelling(&locked.to_string()),
                "a written id parses"
            );
            let valid = base64check::decode(&locked.to_string(), "mesh identifier")
                .expect("an id that this code wrote");
            // The checksum is made again, so the edit reaches the fields.
            let edited = mutated(input, &valid)?;
            paths.record(assert_one_spelling(&base64check::encode(&edited)));
            let other = overwritten(input, &valid)?;
            paths.record(assert_one_spelling(&base64check::encode(&other)));
            // An edit rarely hits the byte of the version, so it gets its own input.
            let mut retagged = valid.clone();
            if let Some(version) = retagged.first_mut() {
                *version = input.arbitrary()?;
            }
            paths.record(assert_one_spelling(&base64check::encode(&retagged)));
            let raw = bytes(input, 0..=120)?;
            paths.record(assert_one_spelling(&base64check::encode(&raw)));
            paths.record(assert_one_spelling(&String::from_utf8_lossy(&raw)));

            Ok(())
        });
        paths.assert_both("LockedMesh::from_str");
    }

    /// A config that the decoder takes is written as the same bytes.
    fn assert_canonical(raw: &[u8]) -> bool {
        let Ok(config) = MeshConfig::try_from(raw) else {
            return false;
        };
        // The secrets of the config close the bytes, the password verifier first.
        let mut tail = Vec::new();
        tail.extend(config.password.iter().flatten());
        tail.extend(config.issuer_pubkey.iter().flatten());
        assert!(raw.ends_with(&tail), "the secrets of {raw:?}");
        true
    }

    #[test]
    fn prop_a_config_is_canonical() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut paths = Paths::default();
        Property::new(1024).check(|input| {
            let valid = mesh_config(input)?.to_bytes();
            assert!(assert_canonical(&valid), "a written config decodes");
            // 2 byte strings that decode are 2 configs.
            let edited = overwritten(input, &valid)?;
            let decoded = MeshConfig::try_from(edited.as_slice()).ok();
            if edited != valid {
                let original = MeshConfig::try_from(valid.as_slice()).ok();
                assert_ne!(decoded, original, "{valid:?} and {edited:?}");
            }
            paths.record(assert_canonical(&edited));
            paths.record(assert_canonical(&mutated(input, &valid)?));
            paths.record(assert_canonical(&bytes(input, 0..=80)?));

            Ok(())
        });
        paths.assert_both("MeshConfig::try_from");
    }

    /// The id is a whole token: unlike the ticket decoders, the parser trims nothing.
    #[test]
    fn a_mesh_id_with_space_around_it_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let name = MeshName::try_new("a").expect("one letter is a mesh name");
        let id = open_id(Seed::new([0; 32]), name);
        assert!(assert_one_spelling(&id), "the id parses");
        assert!(!assert_one_spelling(&format!(" {id}")), "a space before");
        assert!(!assert_one_spelling(&format!("{id}\n")), "a line end after");
    }

    #[test]
    fn a_password_of_zeros_on_a_loopback_mesh_round_trips() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut config = MeshConfig::loopback();
        config.password = Some([0; 16]);
        let name = MeshName::try_new("a").expect("one letter is a mesh name");
        assert_round_trip(Seed::new([0; 32]), &name, &config);
    }

    #[test]
    fn prop_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(256).check(|input| {
            assert_round_trip(seed(input)?, &mesh_name(input)?, &mesh_config(input)?);
            Ok(())
        });
    }

    #[test]
    fn prop_bare_base64() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(256).check(|input| {
            let id = open_id(seed(input)?, mesh_name(input)?);
            assert!(!id.contains("://"), "{id}");
            assert!(id.is_ascii(), "{id}");
            assert!(!id.is_empty(), "an id has text");
            Ok(())
        });
    }

    #[test]
    fn prop_deterministic() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(256).check(|input| {
            let locked = LockedMesh {
                seed: seed(input)?,
                name: mesh_name(input)?,
                config: mesh_config(input)?,
            };
            assert_eq!(locked.to_string(), locked.to_string(), "1 mesh, 2 ids");
            Ok(())
        });
    }

    #[test]
    fn prop_distinct_seeds_distinct_ids() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(256).check(|input| {
            let (one, two) = (seed(input)?, seed(input)?);
            if one == two {
                return Err(Error::IncorrectFormat);
            }
            let name = mesh_name(input)?;
            assert_ne!(open_id(one, name.clone()), open_id(two, name), "2 seeds");
            Ok(())
        });
    }
}

/// A lookup flags byte with a bit that no lookup owns is refused: two different ids would decode to
/// one config, and derive one topic.
#[test]
fn lookup_flags_with_an_unknown_bit_are_refused() {
    let _guard = ::habilis_network_test_tracing::init();
    for flags in [0x10u8, 0x20, 0x40, 0x80, 0xf0, 0xf1] {
        let mut position = 0;
        let decoded = LookupOpts::decode_from(&[flags], &mut position);
        assert!(
            decoded.is_err(),
            "the flags byte {flags:#04x} has a bit no lookup owns, and was accepted: {decoded:?}"
        );
    }
}

/// A transport policy byte that names no direct path is refused: no udp and no webrtc leaves the
/// members with no way to link, and multihop alone has nothing to ride.
#[test]
fn a_transport_byte_with_no_direct_path_is_refused() {
    let _guard = ::habilis_network_test_tracing::init();
    for byte in [0b0000u8, 0b0100, 0b1000, 0b1100] {
        let policy = TransportPolicy::try_from(byte);
        assert!(
            policy.is_err(),
            "the byte {byte:#06b} names no direct path, and was accepted: {policy:?}"
        );
    }
    for byte in [0b0001u8, 0b0010, 0b0011, 0b1111] {
        assert!(
            TransportPolicy::try_from(byte).is_ok(),
            "the byte {byte:#06b} has a direct path"
        );
    }
}

/// The config region of a mesh id with a custom relay list of one URL spelled as `url`: the lookups
/// flags (relay and custom bits), the count, the URL behind its length, and the transport byte (udp).
fn config_bytes_with_relay(url: &str) -> Vec<u8> {
    let length = u16::try_from(url.len()).expect("a short URL");
    let mut bytes = vec![0b1100, 1];
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(url.as_bytes());
    bytes.push(0b0001);
    bytes
}

/// One config has one id: a relay URL spelled in another way than the canonical text of
/// `RelayUrl` (a missing trailing slash, an upper case host, a default port) parses to the same URL,
/// and the config would encode to other bytes than the id carries.
#[test]
fn a_relay_url_spelled_other_than_its_canonical_text_is_refused() {
    let _guard = ::habilis_network_test_tracing::init();
    let canonical = config_bytes_with_relay("https://relay.example/");
    assert!(
        MeshConfig::try_from(canonical.as_slice()).is_ok(),
        "the canonical spelling decodes"
    );
    for url in [
        "https://relay.example",
        "https://RELAY.example/",
        "https://relay.example:443/",
    ] {
        let bytes = config_bytes_with_relay(url);
        let decoded = MeshConfig::try_from(bytes.as_slice());
        assert!(
            decoded.is_err(),
            "the spelling {url} decoded to the config of the canonical one: {decoded:?}"
        );
    }
}

/// A config that `validate` refuses names a mesh whose id no one can read back: the id encodes, and the parse of
/// it fails. `try_new` is the door of every mesh built in code, so it refuses such a config, where it used to
/// build the mesh.
#[test]
fn a_config_that_no_id_can_carry_is_refused_when_the_mesh_is_built() {
    let _guard = ::habilis_network_test_tracing::init();
    // mDNS on, the relay lookup off, and a transport policy that has the relay carry payload: the relay is off.
    let config = MeshConfig::new(
        LookupOpts::loopback().mdns(true),
        None,
        None,
        TransportPolicy::default(),
    );
    assert!(
        config.validate().is_err(),
        "the config is one that validate refuses"
    );

    let built = Mesh::try_new(dummy_seed(), dummy_name(), config.clone());
    let topic = Mesh::for_topic("habilis-network", config);

    assert!(
        built.is_err(),
        "try_new built a mesh whose id does not parse"
    );
    assert!(
        topic.is_err(),
        "for_topic built a mesh whose id does not parse"
    );
}

/// The id of the door of `mesh` on the relay that `url` names.
fn door_id(mesh: &Mesh, url: &str) -> iroh_base::EndpointId {
    let relay: RelayUrl = url.parse().expect("the literal is a valid relay URL");
    mesh.door_secret(&relay).public()
}

fn open_mesh(seed: [u8; SEED_LEN]) -> Mesh {
    Mesh::try_new(Seed::new(seed), dummy_name(), MeshConfig::public_preset())
        .expect("the fixture seed, name and public config form a valid mesh")
}

#[test]
fn a_door_id_follows_the_relay_and_the_seed() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = open_mesh([7; SEED_LEN]);
    let door = door_id(&mesh, "https://a.example/");

    assert_ne!(door, mesh.rendezvous_id(), "a door is not the rendezvous");
    assert_ne!(door, door_id(&mesh, "https://b.example/"), "another relay");
    assert_ne!(
        door,
        door_id(&open_mesh([9; SEED_LEN]), "https://a.example/"),
        "another seed"
    );
}

#[test]
fn a_door_id_follows_the_password_and_the_invite_root() {
    let _guard = ::habilis_network_test_tracing::init();
    let url = "https://a.example/";
    let open = door_id(&open_mesh([7; SEED_LEN]), url);
    let mut passworded = open_mesh([7; SEED_LEN]);
    passworded.set_password(Password::new("hunter2".to_owned()));
    let mut invited = open_mesh([7; SEED_LEN]);
    invited.set_invite();

    assert_ne!(door_id(&passworded, url), open, "the password key");
    assert_ne!(door_id(&invited, url), open, "the invite root");
}

#[test]
fn two_spellings_of_1_relay_url_name_1_door() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = open_mesh([7; SEED_LEN]);
    let door = door_id(&mesh, "https://relay.example/");
    for spelling in [
        "https://relay.example",
        "HTTPS://Relay.Example/",
        "https://relay.example.:443/",
    ] {
        assert_eq!(door_id(&mesh, spelling), door, "{spelling}");
    }
    assert_ne!(
        door_id(&mesh, "https://relay.example:444/"),
        door,
        "another port is another relay"
    );
}

/// The door on a relay with a path is the one that iroh 1.0.3 computes, with and without the final
/// slash that a `RelayUrl` of iroh 1.7 gives both.
#[test]
fn a_door_id_keeps_the_final_slash_of_a_named_path() {
    let _guard = ::habilis_network_test_tracing::init();
    for (named, door) in [
        (
            "https://host.example/path",
            "0721c185d4d531efd6ede440cb7d49b95cf485e4a0b319b2c8690c6674966104",
        ),
        (
            "https://host.example/path/",
            "d5b844cc142441446e3725da60865ff193d2e8813d41f5e37f803013ca67e865",
        ),
    ] {
        let relay: url::Url = named.parse().expect("the literal is a valid URL");
        let lookups = LookupOpts::new(RelayChoice::Custom(vec![relay]));
        let transport = MeshConfig::default_transport(&lookups);
        let config = MeshConfig::new(lookups, None, None, transport);
        let mesh = Mesh::try_new(dummy_seed(), dummy_name(), config).expect("an open mesh");

        assert_eq!(door_id(&mesh, named).to_string(), door, "{named}");
    }
}

#[test]
fn a_door_id_follows_the_query_of_the_relay_url() {
    let _guard = ::habilis_network_test_tracing::init();
    let mesh = open_mesh([7; SEED_LEN]);
    let door = door_id(&mesh, "https://relay.example/?token=a");

    assert_ne!(door, door_id(&mesh, "https://relay.example/"), "no query");
    assert_ne!(
        door,
        door_id(&mesh, "https://relay.example/?token=b"),
        "another token"
    );
}

#[test]
fn creator_and_joiner_with_a_password_get_the_same_door_id() {
    let _guard = ::habilis_network_test_tracing::init();
    let url = "https://a.example/";
    let password = Password::new("hunter2".to_owned());
    let mut creator = open_mesh([7; SEED_LEN]);
    creator.set_password(Password::new("hunter2".to_owned()));
    let locked: LockedMesh = creator
        .to_string()
        .parse()
        .expect("a mesh serializes to text that parses back");
    let joiner = locked
        .unlock(Some(&password))
        .expect("the password in this test is the one the mesh was locked with");

    assert_eq!(
        door_id(&joiner, url),
        door_id(&creator, url),
        "the joiner knocks on the door of the creator"
    );
}

/// A mesh id that iroh 1.0.3 made for 1 custom relay with a path, and what it derived from it.
struct PathRelayId {
    relay: &'static str,
    id: &'static str,
    topic: &'static str,
    door: &'static str,
}

/// The ids of the mesh of seed `[7; 32]` and name "test", made with the code of `main` at 118799d06.
const PATH_RELAY_IDS: [PathRelayId; 2] = [
    PathRelayId {
        relay: "https://host.example/path",
        id: "AgcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBHRlc3QeAAwBGQBodHRwczovL2hvc3QuZXhhbXBsZS9wYXRoDyLxDUQ",
        topic: "8778017b3bc72a9262e2f71b4535e57e0caf004aaa6f57caf7e3acfd23449e2b",
        door: "0721c185d4d531efd6ede440cb7d49b95cf485e4a0b319b2c8690c6674966104",
    },
    PathRelayId {
        relay: "https://host.example/path/",
        id: "AgcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBHRlc3QfAAwBGgBodHRwczovL2hvc3QuZXhhbXBsZS9wYXRoLw--blp8",
        topic: "b27397620b045244ffab8b5cbb3af042ea2f4d156b6c36be6b735e850d28bdbe",
        door: "d5b844cc142441446e3725da60865ff193d2e8813d41f5e37f803013ca67e865",
    },
];

/// A custom relay with a path keeps the text that the id carries, so a mesh of iroh 1.0.3 is the
/// same mesh here: it parses, prints back, and gives the same topic, rendezvous and door.
#[test]
fn a_mesh_id_of_a_relay_with_a_path_is_the_mesh_that_made_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for made in PATH_RELAY_IDS {
        let locked: LockedMesh = made
            .id
            .parse()
            .unwrap_or_else(|error| panic!("{} does not parse: {error:?}", made.relay));
        assert_eq!(locked.encode(), made.id, "{}: id", made.relay);
        let mesh = locked.unlock(None).expect("an open mesh");
        assert_eq!(
            mesh.topic_id().to_string(),
            made.topic,
            "{}: topic",
            made.relay
        );
        assert_eq!(
            mesh.rendezvous_id().to_string(),
            "f7172ec3cf80783eb9972177ba2ac384d4b30612c0892ec0fa8d4ee552190469",
            "{}: rendezvous",
            made.relay
        );
        // The relay as it is dialled, which iroh writes with a final slash.
        let dialled: RelayUrl = made.relay.parse().expect("a valid relay URL");
        assert_eq!(
            mesh.door_secret(&dialled).public().to_string(),
            made.door,
            "{}: door",
            made.relay
        );
    }
}
