//! Kani proofs of how an origin finds the file that holds a chunk.

use crate::fs::disk_origin;

/// The files of the proofs: `0..FILES`.
const FILES: u8 = 3;

/// Owners recorded by any three adopts, over three files and four chunk positions: a file is recorded
/// once, at the first index it holds the chunk at, and after the files that held it before.
fn any_owners() -> Vec<(u8, usize)> {
    let mut owners: Vec<(u8, usize)> = Vec::new();
    for _ in 0..3 {
        let owner: u8 = kani::any_where(|owner: &u8| *owner < FILES);
        let index: usize = kani::any_where(|index: &usize| *index < 4);
        disk_origin::add_owner(&mut owners, owner, index);
    }
    owners
}

/// Which of the files still match what was hashed: one flag for each, built one by one.
fn any_current() -> [bool; 3] {
    [kani::any(), kani::any(), kani::any()]
}

/// A file is recorded once, and the chunk is located at the first owner that is current: a chunk that
/// any current file holds is found, and one that no current file holds is not.
#[kani::proof]
#[kani::unwind(8)]
fn a_chunk_is_located_at_the_first_current_owner() {
    let owners = any_owners();
    let current = any_current();

    let found: Result<Option<(u8, usize)>, ()> =
        disk_origin::first_current(&owners, |owner, index| {
            Ok(current[usize::from(*owner)].then_some((*owner, index)))
        });

    let mut seen = [false; 3];
    for (owner, _) in &owners {
        assert!(!seen[usize::from(*owner)], "a file is recorded once");
        seen[usize::from(*owner)] = true;
    }
    let expected = owners
        .iter()
        .find(|(owner, _)| current[usize::from(*owner)])
        .copied();
    assert_eq!(
        found,
        Ok(expected),
        "the first current owner holds the chunk"
    );
    kani::cover!(
        owners.len() >= 2
            && current[usize::from(owners[1].0)]
            && !current[usize::from(owners[0].0)],
        "the second owner serves it"
    );
    kani::cover!(expected.is_none(), "no owner is current");
    kani::cover!(owners.len() == 1, "one owner");
}

/// Forgetting a file takes that file from the owners of a chunk and no other: a chunk that another
/// current file holds is still located, and one that only the forgotten file held is not.
#[kani::proof]
// On Kani 0.69.0 minisat is faster here than the default solver.
#[kani::solver(minisat)]
#[kani::unwind(8)]
fn forgetting_a_file_leaves_the_chunk_to_the_files_that_still_hold_it() {
    let mut owners = any_owners();
    let current = any_current();
    let gone: u8 = kani::any_where(|gone: &u8| *gone < FILES);
    let held_by_gone = owners.iter().any(|(owner, _)| *owner == gone);
    let other_is_current = owners
        .iter()
        .any(|(owner, _)| *owner != gone && current[usize::from(*owner)]);

    disk_origin::drop_owner(&mut owners, &gone);

    assert!(
        owners.iter().all(|(owner, _)| *owner != gone),
        "the forgotten file is gone"
    );
    let found: Result<Option<(u8, usize)>, ()> =
        disk_origin::first_current(&owners, |owner, index| {
            Ok(current[usize::from(*owner)].then_some((*owner, index)))
        });
    assert_eq!(
        matches!(found, Ok(Some(_))),
        other_is_current,
        "the chunk is still served when another current file holds it"
    );
    kani::cover!(
        other_is_current && held_by_gone,
        "a shared chunk after one file is forgotten"
    );
    kani::cover!(!other_is_current, "no other file holds it");
}

/// An error from a lookup stops the search and is returned, whatever came before it.
#[kani::proof]
#[kani::unwind(8)]
fn an_error_stops_the_search() {
    let owners = any_owners();
    let failing: u8 = kani::any_where(|failing: &u8| *failing < FILES);

    let found: Result<Option<u8>, u8> = disk_origin::first_current(&owners, |owner, _| {
        if *owner == failing {
            Err(*owner)
        } else {
            Ok(None)
        }
    });

    let reaches_failing = owners.iter().any(|(owner, _)| *owner == failing);
    assert_eq!(
        found.is_err(),
        reaches_failing,
        "the search fails exactly when it reaches the failing owner"
    );
    kani::cover!(reaches_failing, "the search reaches an error");
    kani::cover!(!reaches_failing, "the search ends with nothing");
}
