//! Kani proofs of the invite ticket: flags, signed bytes and the redeem rules.

use crate::invite::invite_ticket;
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

/// Reads the signed bytes of an invite back into the invite from their two ends: the domain tag opens
/// them, and the root, the expiry and the flags, all of fixed size, close them, so what lies between
/// is the mesh hash, whatever its length. A left inverse of `signing_layout` is injective, so no two
/// different invites share signed bytes, and a protected invite never shares them with a passwordless
/// one.
fn assert_reads_back(hash: &[u8]) {
    let root: [u8; 32] = [7; 32];
    let expiry: [u8; 8] = kani::any();
    let flags: u8 = kani::any();

    let bytes = invite_ticket::signing_layout(hash, &root, expiry, flags);

    let domain = b"habilis-mesh/invite/v2";
    let end = bytes.len();
    assert_eq!(
        &bytes[..domain.len()],
        domain,
        "the domain tag opens the signed bytes"
    );
    assert_eq!(bytes[end - 1], flags, "the flags close the signed bytes");
    assert_eq!(&bytes[end - 9..end - 1], &expiry, "the expiry is read back");
    assert_eq!(&bytes[end - 41..end - 9], &root, "the root is read back");
    assert_eq!(
        &bytes[domain.len()..end - 41],
        hash,
        "what is left is the mesh hash"
    );
}

/// The signed bytes read back for these lengths of the hash only (none, one and two bytes): the ends do not move with the
/// length of the hash.
#[kani::proof]
#[kani::unwind(70)]
fn the_signed_bytes_read_back_into_the_invite() {
    let hash: [u8; 2] = [kani::any(), kani::any()];

    assert_reads_back(&hash[..0]);
    assert_reads_back(&hash[..1]);
    assert_reads_back(&hash);
    kani::cover!(
        hash[0] == hash[1],
        "a hash of one repeated byte is reachable"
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

    assert_eq!(
        spent,
        expiry_secs != 0 && now_secs >= expiry_secs,
        "the invite is spent from its expiry second, and never without one"
    );
    kani::cover!(spent, "a spent invite is reachable");
    kani::cover!(
        expiry != UnixSecs::ZERO && !spent,
        "a live invite is reachable"
    );
}
