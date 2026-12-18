//! Kani proofs of the rule that names the one key of a nickname.

use crate::daemon::state::key_of_error::{self, KeyOfError, KeysNamed};

/// The keys of `count` slots of `keys`.
fn keys_of(keys: &[u8; 3], count: usize) -> impl Iterator<Item = u8> + '_ {
    keys[..count].iter().copied()
}

/// A nickname names a key only when the answer is certain: no key is unknown, one key is that key, two or more
/// are ambiguous, and which of the many is never picked.
#[kani::proof]
#[kani::unwind(5)]
fn a_nickname_names_a_key_only_when_exactly_one_key_uses_it() {
    let keys: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    let count: usize = kani::any_where(|count: &usize| *count <= keys.len());

    let named = key_of_error::sole(keys_of(&keys, count));

    match count {
        0 => assert_eq!(named, Err(KeyOfError::Unknown), "no key uses the nickname"),
        1 => assert_eq!(named, Ok(keys[0]), "the one key is the answer"),
        _ => assert_eq!(
            named,
            Err(KeyOfError::Ambiguous),
            "two or more keys are ambiguous"
        ),
    }
    kani::cover!(count == 0, "no key is reachable");
    kani::cover!(count == 1, "one key is reachable");
    kani::cover!(count == 3, "many keys are reachable");
}

/// A send goes to the one live key, else to the one quiet key when no live key is there. Two live keys
/// are ambiguous whatever the quiet ones are, one live key wins over any number of quiet ones, and two quiet
/// keys with no live key are ambiguous.
#[kani::proof]
#[kani::unwind(5)]
fn a_send_goes_to_the_one_live_key_else_the_one_quiet_key() {
    let live: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    let quiet: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    let live_count: usize = kani::any_where(|count: &usize| *count <= live.len());
    let quiet_count: usize = kani::any_where(|count: &usize| *count <= quiet.len());

    let addressee = key_of_error::sole_live_else_quiet(KeysNamed {
        live: keys_of(&live, live_count),
        quiet: keys_of(&quiet, quiet_count),
    });

    match (live_count, quiet_count) {
        (1, _) => assert_eq!(
            addressee,
            Ok(live[0]),
            "one live key wins over the quiet ones"
        ),
        (0, 1) => assert_eq!(
            addressee,
            Ok(quiet[0]),
            "the one quiet key is the addressee when none is live"
        ),
        (0, 0) => assert_eq!(
            addressee,
            Err(KeyOfError::Unknown),
            "nobody uses the nickname"
        ),
        (0, _) => assert_eq!(
            addressee,
            Err(KeyOfError::Ambiguous),
            "two quiet keys are ambiguous"
        ),
        (_, _) => assert_eq!(
            addressee,
            Err(KeyOfError::Ambiguous),
            "two live keys are ambiguous"
        ),
    }
    kani::cover!(
        live_count == 1 && quiet_count == 2,
        "a live key beside quiet ones is reachable"
    );
    kani::cover!(
        live_count == 0 && quiet_count == 1,
        "a lone quiet key is reachable"
    );
    kani::cover!(live_count == 2, "two live keys are reachable");
}
