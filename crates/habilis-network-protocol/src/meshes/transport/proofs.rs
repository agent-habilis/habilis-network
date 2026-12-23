//! Kani proofs of the transport policy byte of a mesh id.

use crate::meshes::transport::{self, BitsRefusal};

/// A transport policy byte is accepted exactly when it sets only known bits and at least one of
/// `udp` and `webrtc`. A byte with `multihop` and no direct path is named as that mistake, and the
/// relay alone is no path.
#[kani::proof]
fn a_policy_byte_is_accepted_exactly_when_it_has_a_direct_path() {
    let byte: u8 = kani::any();

    let refusal = transport::refuse_bits(byte);

    let known = byte & !0b1111 == 0;
    let direct = byte & 0b0011 != 0;
    assert_eq!(
        refusal.is_none(),
        known && direct,
        "known bits and a direct path, and nothing else"
    );
    if known && !direct && byte & 0b0100 != 0 {
        assert_eq!(
            refusal,
            Some(BitsRefusal::MultihopAlone),
            "multihop with no direct path is named"
        );
    }
    if !known {
        assert_eq!(
            refusal,
            Some(BitsRefusal::Unknown),
            "an unknown bit is named first"
        );
    }
    kani::cover!(refusal.is_none(), "an accepted byte is reachable");
    kani::cover!(
        refusal == Some(BitsRefusal::NoDirectPath),
        "the no direct path refusal is reachable"
    );
    kani::cover!(
        refusal == Some(BitsRefusal::MultihopAlone),
        "the multihop alone refusal is reachable"
    );
    kani::cover!(
        refusal == Some(BitsRefusal::Unknown),
        "the unknown bits refusal is reachable"
    );
}
