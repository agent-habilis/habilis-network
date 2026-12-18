//! Kani proofs of the verdict on a runtime base.

use crate::base_verdict::{
    BaseVerdict, CLIENT_FORBIDDEN_MODE, Caller, DAEMON_FORBIDDEN_MODE, Inode, base_verdict,
};

/// For every inode and either caller: a base that is private has no forbidden bit, is a directory and is the user's, and the
/// refusals come in order; a daemon that tightens a base to 0700 forbids a superset of what a client forbids, so a base that
/// a daemon calls private is one that a client trusts.
#[kani::proof]
fn a_private_base_is_a_directory_of_the_user_with_no_forbidden_bit() {
    let is_dir: bool = kani::any();
    let owner: u32 = kani::any();
    let uid: u32 = kani::any();
    let mode: u32 = kani::any();
    let forbidden: u32 = kani::any();

    let inode = Inode {
        is_dir,
        owner,
        mode,
    };
    let verdict = base_verdict(inode, Caller { uid, forbidden });

    assert!(
        (verdict == BaseVerdict::Private) == (is_dir && owner == uid && mode & forbidden == 0),
        "a base is private exactly when it is the user's directory with no forbidden bit"
    );
    if !is_dir {
        assert!(
            verdict == BaseVerdict::NotADirectory,
            "a file is not a directory"
        );
    } else if owner != uid {
        assert!(
            verdict == BaseVerdict::Squatted,
            "a directory of another user is a squat"
        );
    }
    let daemon = Caller {
        uid,
        forbidden: DAEMON_FORBIDDEN_MODE,
    };
    let client = Caller {
        uid,
        forbidden: CLIENT_FORBIDDEN_MODE,
    };
    let by_daemon = base_verdict(inode, daemon);
    let by_client = base_verdict(inode, client);
    if by_daemon == BaseVerdict::Private {
        assert!(
            by_client == BaseVerdict::Private,
            "a base that a daemon accepts as it is, a client refuses"
        );
    }
    kani::cover!(
        verdict == BaseVerdict::BadMode,
        "a directory with a forbidden bit"
    );
    kani::cover!(
        by_client == BaseVerdict::Private && by_daemon == BaseVerdict::BadMode,
        "a 0755 base: a client trusts it and a daemon tightens it"
    );
    kani::cover!(verdict == BaseVerdict::Squatted, "a squat");
}
