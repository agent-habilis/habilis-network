//! Kani proofs of the invite ticket: flags, signed bytes and the redeem rules.

use crate::invite::invite_ticket::{self, PasswordUse};
use habilis_network_util::unix_secs::UnixSecs;

/// A flags byte that parses is the one byte that its password flag encodes to, and every other bit
/// is refused: an invite has one encoding.
#[kani::proof]
fn a_flags_byte_that_parses_is_the_byte_its_flag_encodes_to() {
    let flags: u8 = kani::any();

    let parsed = invite_ticket::parse_flags(flags);

    if flags & !1 != 0 {
        assert!(parsed.is_err(), "a bit that no flag owns is refused");
    }
    if let Ok(password) = parsed {
        assert_eq!(
            invite_ticket::flags_byte(password),
            flags,
            "the flag encodes to the byte it came from"
        );
        kani::cover!(password, "a protected invite is reachable");
    }
    kani::cover!(parsed.is_err(), "a refused byte is reachable");
}

/// The signed bytes end with the flags byte, so a protected invite and a passwordless one never share
/// them, and the fixed size fields behind the mesh hash tell where the hash ends: the hash, the root,
/// the expiry and the flags are read back from their places.
#[kani::proof]
#[kani::unwind(70)]
fn the_signed_bytes_read_back_into_their_fields() {
    let hash: [u8; 2] = [kani::any(), kani::any()];
    let root: [u8; 32] = [7; 32];
    let expiry: [u8; 8] = kani::any();
    let flags: u8 = kani::any();

    let bytes = invite_ticket::signing_layout(&hash, &root, expiry, flags);

    let domain = 22;
    assert_eq!(bytes.len(), domain + hash.len() + 32 + 8 + 1, "no padding");
    assert_eq!(
        &bytes[domain..domain + 2],
        &hash,
        "the mesh hash is read back"
    );
    assert_eq!(
        &bytes[domain + 2..domain + 34],
        &root,
        "the root is read back"
    );
    assert_eq!(
        &bytes[domain + 34..domain + 42],
        &expiry,
        "the expiry is read back"
    );
    assert_eq!(
        bytes[domain + 42],
        flags,
        "the flags close the signed bytes"
    );
}

/// An invite with an expiry is spent exactly at that second and after, and an invite with no expiry
/// never is.
#[kani::proof]
fn an_invite_is_spent_at_its_expiry_and_never_without_one() {
    let expiry_secs: i64 = kani::any();
    let now_secs: i64 = kani::any();
    let expiry = UnixSecs::from(expiry_secs);
    let now = UnixSecs::from(now_secs);

    let spent = invite_ticket::is_expired(expiry, now);

    if expiry == UnixSecs::ZERO {
        assert!(!spent, "no expiry never expires");
    } else {
        assert_eq!(
            spent,
            now >= expiry,
            "the invite is spent from its expiry second"
        );
    }
    kani::cover!(spent, "a spent invite is reachable");
    kani::cover!(
        expiry != UnixSecs::ZERO && !spent,
        "a live invite is reachable"
    );
}

/// The password rule: a protected invite needs a password and a passwordless one refuses it.
#[kani::proof]
fn the_invite_and_the_redeemer_must_agree_on_the_password() {
    let protected: bool = kani::any();
    let given: bool = kani::any();

    let usage = invite_ticket::password_use(protected, given);

    assert_eq!(
        usage == PasswordUse::Unwrap || usage == PasswordUse::Clear,
        protected == given,
        "a redeem goes on exactly when the invite and the redeemer agree"
    );
    assert_eq!(
        usage == PasswordUse::Unwrap,
        protected && given,
        "unwrap needs both"
    );
}
