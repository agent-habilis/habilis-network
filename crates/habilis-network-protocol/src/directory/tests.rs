//! Tests of the directory.

use habilis_network_property::{Property, collection};
use habilis_network_util::clock::Instant;
use habilis_network_util::js_number::JsUint;
use std::collections::BTreeSet;
use std::time::Duration;

use super::{Ad, ListingChange, Listings, directory_mesh};
use crate::MeshId;
use crate::meshes::{LookupOpts, MeshName};

fn directory(name: &str) -> MeshName {
    MeshName::try_new(name).expect("the name in this test is a valid mesh name")
}

/// The advertised mesh's id for a directory of the given name.
fn advertised_id(name: &str) -> MeshId {
    MeshId::try_new(&directory_mesh(&directory(name), LookupOpts::public_preset()).to_string())
        .expect("directory mesh id is valid")
}

// The golden id, topic and rendezvous of the `global` directory. The rendezvous holds for both
// lookups, and the topic differs, because only the topic mixes in the config.
#[test]
fn golden_global_directory_is_pinned() {
    let _guard = ::habilis_network_test_tracing::init();
    let name = directory("global");
    let public = directory_mesh(&name, LookupOpts::public_preset());
    let loopback = directory_mesh(&name, LookupOpts::loopback());
    assert_eq!(
        public.to_string(),
        "6V2BWDBYyzZ2JSgSeNnSuaDLLyeWXYsCMx51Rrx6uAahPifGmAhw4oGrZ7VF6gAK5",
        "the golden global directory id is pinned"
    );
    assert_eq!(
        format!("{:?}", public.topic_id()),
        "TopicId(34aac8df1929f7f55e51250e7401ed4c4bbd0c75fd76a0f724fda3cd67000dff)",
        "the golden global directory topic is pinned"
    );
    assert_eq!(
        loopback.to_string(),
        "6V2BWDBYyzZ2JSgSeNnSuaDLLyeWXYsCMx51Rrx6uAahPifGmAhw4oGrZ418moUKf",
        "the golden loopback directory id is pinned"
    );
    assert_eq!(
        format!("{:?}", loopback.topic_id()),
        "TopicId(e22a89179f6383f613822db0dbe52ee59a5a21aa70eb93b6df798cbfa8c1691b)",
        "the golden loopback directory topic is pinned"
    );
    for mesh in [&public, &loopback] {
        assert_eq!(
            mesh.rendezvous_id().to_string(),
            "947e089a2d95674c53b0c9fd4b3a4abd2d58480bda7fd18e268438d4c56d7cbc",
            "the golden directory rendezvous id is pinned"
        );
    }
}

#[test]
fn directory_is_deterministic_per_name() {
    let _guard = ::habilis_network_test_tracing::init();
    let one = directory_mesh(&directory("global"), LookupOpts::public_preset());
    let two = directory_mesh(&directory("global"), LookupOpts::public_preset());
    assert_eq!(
        one.to_string(),
        two.to_string(),
        "same directory + same lookups ⇒ same mesh"
    );
}

#[test]
fn distinct_names_are_distinct_directories() {
    let _guard = ::habilis_network_test_tracing::init();
    assert_ne!(
        directory_mesh(&directory("global"), LookupOpts::public_preset()).to_string(),
        directory_mesh(&directory("gamedev"), LookupOpts::public_preset()).to_string(),
        "different names ⇒ independent directories"
    );
}

#[test]
fn directory_is_public_with_public_lookups() {
    let _guard = ::habilis_network_test_tracing::init();
    assert!(
        !directory_mesh(&directory("global"), LookupOpts::public_preset()).is_loopback(),
        "a directory over public lookups is not loopback"
    );
}

#[test]
fn directory_topic_couples_to_lookups() {
    let _guard = ::habilis_network_test_tracing::init();
    // The symmetry rule: same name but different lookups ⇒ a different
    // directory mesh (id encodes config_bytes, and the topic derives
    // from those same bytes), so an advertiser and a discoverer meet only
    // when their lookups match. Equal lookups ⇒ identical mesh.
    let name = directory("global");
    let all_on = directory_mesh(&name, LookupOpts::public_preset()).to_string();
    let all_on_again = directory_mesh(&name, LookupOpts::public_preset()).to_string();
    let loopback = directory_mesh(&name, LookupOpts::loopback()).to_string();
    assert_eq!(
        all_on, all_on_again,
        "same name + same lookups ⇒ same directory"
    );
    assert_ne!(
        all_on, loopback,
        "same name, different lookups ⇒ different directory (they won't meet)"
    );
}

#[test]
fn ad_round_trips_through_body() {
    let _guard = ::habilis_network_test_tracing::init();
    // Build a real advertised id so `observe` can decode it.
    let advertised = advertised_id("demo");
    let ad = Ad {
        id: advertised.clone(),
        peers: JsUint::from(4),
    };
    let body = ad.to_body();
    let parsed = Ad::parse(body.as_str()).expect("ad parses");
    assert_eq!(
        parsed.id, advertised,
        "an ad round trips its id through the body"
    );
    assert_eq!(
        parsed.peers,
        JsUint::from(4),
        "an ad round trips its peer count through the body"
    );
}

#[test]
fn parse_rejects_non_ad_bodies() {
    let _guard = ::habilis_network_test_tracing::init();
    assert!(Ad::parse("").is_none(), "an empty body is not an ad");
    assert!(
        Ad::parse("not json").is_none(),
        "a non-json body is not an ad"
    );
    assert!(
        Ad::parse(r#"["a","b"]"#).is_none(),
        "digest array isn't an ad"
    );
    assert!(Ad::parse(r#"{"peers":1}"#).is_none(), "missing id");
}

#[test]
fn note_found_then_updated_then_expire_lost() {
    let _guard = ::habilis_network_test_tracing::init();
    let advertised = advertised_id("demo");
    let body = Ad {
        id: advertised.clone(),
        peers: JsUint::from(2),
    }
    .to_body();

    let mut dir = Listings::new();
    let start = Instant::now();

    // First sighting ⇒ Found.
    let first_event = dir.note(body.as_str(), start).next();
    assert!(
        matches!(first_event, Some(ListingChange::Found(_))),
        "the first note of a listing is a found change"
    );
    let listing = dir.snapshot().next().expect("one listing");
    assert_eq!(
        listing.name.as_str(),
        "demo",
        "the found listing keeps its name"
    );
    assert_eq!(
        listing.peers,
        JsUint::from(2),
        "the found listing counts two peers"
    );
    assert!(listing.public, "the found listing is public");

    // Re-ad with a changed peer count ⇒ Updated.
    let refreshed = Ad {
        id: advertised,
        peers: JsUint::from(5),
    }
    .to_body();
    let second_event = dir
        .note(refreshed.as_str(), start + Duration::from_secs(20))
        .next();
    assert!(
        matches!(second_event, Some(ListingChange::Updated(_))),
        "a second note of the listing is an updated change"
    );
    assert_eq!(
        dir.snapshot().next().expect("one listing").peers,
        JsUint::from(5),
        "the updated listing counts five peers"
    );

    // No fresh ad past the ttl ⇒ expired/Lost.
    let lost: Vec<_> = dir
        .expire(Duration::from_mins(1), start + Duration::from_secs(200))
        .collect();
    assert_eq!(lost.len(), 1, "one listing is lost when it expires");
    assert!(
        dir.snapshot().next().is_none(),
        "no listing is left after it expires"
    );
}

#[test]
fn unchanged_re_ad_refreshes_liveness_without_an_event() {
    let _guard = ::habilis_network_test_tracing::init();
    let body = Ad {
        id: advertised_id("demo"),
        peers: JsUint::from(3),
    }
    .to_body();
    let mut dir = Listings::new();
    let start = Instant::now();

    assert!(
        matches!(
            dir.note(body.as_str(), start).next(),
            Some(ListingChange::Found(_))
        ),
        "the first note of a listing is reported as a change"
    );
    // Same peer count ⇒ no event, but liveness is refreshed so the
    // entry survives an expiry sweep past the original timestamp.
    let later = start + Duration::from_secs(50);
    assert!(
        dir.note(body.as_str(), later).next().is_none(),
        "a re-ad after the first refresh is not a change"
    );
    assert!(
        dir.expire(Duration::from_mins(1), start + Duration::from_secs(70))
            .next()
            .is_none(),
        "the re-ad refreshed last_seen, so the entry is still alive"
    );
    assert_eq!(
        dir.snapshot().count(),
        1,
        "one listing is kept after an unchanged re-ad"
    );
}

#[test]
fn junk_directory_traffic_is_ignored() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut dir = Listings::new();
    assert!(
        dir.note("", Instant::now()).next().is_none(),
        "an empty directory body is ignored"
    );
    assert!(
        dir.note("hello peers", Instant::now()).next().is_none(),
        "a plain text directory body is ignored"
    );
    assert!(
        dir.snapshot().next().is_none(),
        "junk directory traffic adds no listing"
    );
}

/// The ad of the mesh number `number`, as a directory message body.
fn ad_body(number: u16) -> String {
    ad_body_of(number, 1)
}

/// Like [`ad_body`], with `peers` members.
fn ad_body_of(number: u16, peers: u8) -> String {
    use crate::crypto::Seed;
    use crate::meshes::{Mesh, MeshConfig};

    let mut seed = [0u8; 32];
    seed[..2].copy_from_slice(&number.to_be_bytes());
    let mesh = Mesh::try_new(Seed::new(seed), directory("chat"), MeshConfig::loopback())
        .expect("a loopback mesh");
    format!(r#"{{"id":"{mesh}","peers":{peers}}}"#)
}

/// Which listing goes when the set is full is the one that arrived first among equal last-seen
/// instants, so it does not depend on the order of a hash map: every ad here has the same instant,
/// and the 257th ad takes the place of the first.
#[test]
fn the_listing_that_goes_when_the_set_is_full_is_the_first_to_arrive() {
    let _guard = ::habilis_network_test_tracing::init();
    let now = Instant::now();
    let bodies: Vec<String> = (0..257).map(ad_body).collect();
    for _ in 0..4 {
        let mut listings = Listings::new();
        for body in &bodies {
            let _ = listings.note(body, now);
        }
        let snapshot: Vec<_> = listings.snapshot().collect();
        let first = Ad::parse(&bodies[0]).expect("the first ad parses").id;
        let last = Ad::parse(&bodies[256]).expect("the last ad parses").id;
        assert_eq!(snapshot.len(), 256, "the set holds its cap");
        assert!(listings.get(&first).is_none(), "the first to arrive went");
        assert!(listings.get(&last).is_some(), "the 257th ad is kept");
    }
}

/// What a reader of the changes holds.
fn apply(listed: &mut BTreeSet<String>, change: ListingChange) {
    match change {
        ListingChange::Found(mesh) => {
            assert!(listed.insert(mesh.to_string()), "a mesh is found once");
        }
        ListingChange::Updated(mesh) => {
            assert!(listed.contains(mesh.as_str()), "only a found mesh changes");
        }
        ListingChange::Lost(mesh) => {
            assert!(listed.remove(mesh.as_str()), "only a found mesh is lost");
        }
    }
}

fn held(listings: &Listings) -> BTreeSet<String> {
    let snapshot = listings.snapshot();
    snapshot.map(|listing| listing.mesh.to_string()).collect()
}

#[test]
fn the_changes_past_the_cap_replay_to_the_listings() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut listings = Listings::new();
    let mut listed = BTreeSet::new();
    let start = Instant::now();
    for number in 0..260_u16 {
        let at = start + Duration::from_secs(u64::from(number));
        for change in listings.note(&ad_body(number), at) {
            apply(&mut listed, change);
        }
    }
    assert_eq!(held(&listings).len(), 256, "the set holds its cap");
    assert_eq!(listed, held(&listings), "a reader holds what the set holds");
}

/// A reader that adds on `Found` and removes on `Lost` or on an expiry holds what the set holds,
/// for any order of ads and expiries around the cap of 256 listings.
#[test]
fn prop_the_changes_replay_to_the_listings() {
    let _guard = ::habilis_network_test_tracing::init();
    let start = Instant::now();
    let bodies: Vec<[String; 2]> = (0..264_u16)
        .map(|number| [ad_body_of(number, 1), ad_body_of(number, 2)])
        .collect();
    // 2 places below the cap, so a few new meshes fill the set.
    let mut full = Listings::new();
    let mut found = BTreeSet::new();
    for body in &bodies[..254] {
        for change in full.note(&body[0], start) {
            apply(&mut found, change);
        }
    }
    Property::new(256).check(|input| {
        let steps = collection(input, 1..=24, |input| {
            let mesh = input.int_in_range(248..=263_usize)?;
            let peers = input.int_in_range(0..=1_usize)?;
            let expires = input.ratio(1, 8)?;
            Ok((mesh, peers, expires))
        })?;
        let steps: Vec<(usize, usize, bool)> = steps;
        let mut listings = full.clone();
        let mut listed = found.clone();
        let mut now = start;
        for (mesh, peers, expires) in steps {
            now += Duration::from_secs(1);
            if expires {
                for gone in listings.expire(Duration::from_secs(8), now) {
                    assert!(listed.remove(gone.as_str()), "only a found mesh expires");
                }
            }
            for change in listings.note(&bodies[mesh][peers], now) {
                apply(&mut listed, change);
            }
            assert_eq!(listed, held(&listings), "a reader holds what the set holds");
        }
        Ok(())
    });
}

#[test]
fn a_note_whose_changes_are_dropped_still_changes_the_set() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut listings = Listings::new();
    let _ = listings.note(&ad_body(1), Instant::now());
    assert_eq!(held(&listings).len(), 1, "the ad is in the set");
}

/// A reader with a cap of its own makes room before it adds.
#[test]
fn the_lost_listing_comes_before_the_found_one() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut listings = Listings::new();
    let now = Instant::now();
    for number in 0..256 {
        let _ = listings.note(&ad_body(number), now);
    }
    let changes: Vec<ListingChange> = listings.note(&ad_body(256), now).collect();
    let first = Ad::parse(&ad_body(0)).expect("the ad parses").id;
    let new = Ad::parse(&ad_body(256)).expect("the ad parses").id;
    assert_eq!(
        changes,
        [ListingChange::Lost(first), ListingChange::Found(new)],
        "the changes of the 257th ad"
    );
}
