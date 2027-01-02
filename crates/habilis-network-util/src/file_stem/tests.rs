use std::collections::HashSet;
use std::env;
use std::process::Command;

use super::{FILE_STEM_MAX, FileStem};

/// Nicknames that a file system or a careless function could take for one another.
const TRICKY: &[&str] = &[
    "alice",
    "Alice",
    "ALICE",
    "aLiCe",
    "alice-",
    "-alice",
    "alice--x",
    "alice-x",
    "al.ice",
    "al_ice",
    "al ice",
    "al-ice",
    ".",
    "..",
    "-",
    "--",
    "con",
    "CON",
    "nul",
    "com1",
    "lpt9",
    "com10",
    "e\u{301}",
    "\u{e9}",
    "\u{1F600}",
    "\u{1F601}",
    "\u{130}",
    "i\u{307}",
    "\u{df}",
    "ss",
    "\u{410}lice",
    "com0",
    "lpt0",
];

fn tricky() -> Vec<String> {
    TRICKY.iter().map(|text| (*text).to_owned()).collect()
}

fn is_safe(stem: &str) -> bool {
    let allowed = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-';
    let fits = !stem.is_empty() && stem.len() <= FILE_STEM_MAX && !stem.starts_with('-');
    fits && stem.bytes().all(allowed)
}

/// Texts of a few scalars that matter, from a fixed sequence, so a run is the same each time.
fn generated() -> Vec<String> {
    const SCALARS: &[char] = &[
        'a',
        'A',
        'b',
        '0',
        '9',
        '-',
        '.',
        '_',
        ' ',
        '\u{e9}',
        '\u{301}',
        '\u{1F600}',
    ];
    let mut state = 0x2545_f491_u64;
    let mut next = move |bound: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let bound = u64::try_from(bound).expect("a small bound");
        usize::try_from((state >> 33) % bound).expect("below the bound")
    };
    let mut texts = Vec::new();
    for _ in 0..4000 {
        let mut text = String::new();
        for _ in 0..=next(40) {
            text.push(SCALARS[next(SCALARS.len())]);
        }
        texts.push(text);
    }
    texts
}

#[test]
fn a_stem_holds_only_the_alphabet_and_is_short() {
    let _guard = ::habilis_network_test_tracing::init();
    let wide = "\u{1F600}".repeat(32);
    let long = "a".repeat(128);
    let mut inputs = tricky();
    inputs.extend([wide, long, String::new()]);
    inputs.extend(generated());
    for input in inputs {
        let member = FileStem::of_nickname(&input);
        let mesh = FileStem::of_mesh(&input);
        assert!(is_safe(member.as_str()), "{input:?} gives {member}");
        assert!(is_safe(mesh.as_str()), "{input:?} gives {mesh}");
        assert_eq!(mesh.as_str().len(), 16, "{input:?} gives {mesh}");
    }
}

#[test]
fn no_2_nicknames_share_a_stem_when_case_is_ignored() {
    let _guard = ::habilis_network_test_tracing::init();
    let wide = "\u{1F600}".repeat(32);
    let mut inputs: HashSet<String> = tricky().into_iter().collect();
    inputs.insert(wide);
    inputs.extend(generated());
    let folded = |input: &String| FileStem::of_nickname(input).as_str().to_ascii_lowercase();
    let stems: HashSet<String> = inputs.iter().map(folded).collect();
    assert_eq!(stems.len(), inputs.len(), "2 nicknames share a stem");
}

#[test]
fn nicknames_that_differ_only_in_case_have_2_stems() {
    let _guard = ::habilis_network_test_tracing::init();
    let swapped = |scalar: char| {
        if scalar.is_ascii_lowercase() {
            scalar.to_ascii_uppercase()
        } else {
            scalar.to_ascii_lowercase()
        }
    };
    for input in generated() {
        let other: String = input.chars().map(swapped).collect();
        if other == input {
            continue;
        }
        assert_ne!(
            FileStem::of_nickname(&input).as_str(),
            FileStem::of_nickname(&other).as_str(),
            "{input:?} and {other:?} share a stem"
        );
    }
}

#[test]
fn a_simple_nickname_is_its_own_stem() {
    let _guard = ::habilis_network_test_tracing::init();
    let longest = "a".repeat(FILE_STEM_MAX);
    for plain in ["a", "calm-otter", "mcp-worker-1", "com10", &longest] {
        assert_eq!(FileStem::of_nickname(plain).as_str(), plain, "{plain}");
    }
    for hashed in ["Calm-otter", "calm--otter", "con", "com1", &"a".repeat(33)] {
        assert!(
            FileStem::of_nickname(hashed).as_str().contains("--"),
            "{hashed} is hashed"
        );
    }
}

/// The variable that makes [`print_the_stems`] print, set by the test that starts it.
const PRINT: &str = "HABILIS_NETWORK_PRINT_FILE_STEMS";

fn stems_line() -> String {
    format!(
        "stems {} {}",
        FileStem::of_mesh("a mesh"),
        FileStem::of_nickname("Alice")
    )
}

#[test]
fn print_the_stems() {
    if env::var_os(PRINT).is_some() {
        println!("{}", stems_line());
    }
}

#[test]
fn another_process_makes_the_same_stems() {
    let _guard = ::habilis_network_test_tracing::init();
    let this = env::current_exe().expect("the test binary");
    let mut command = Command::new(this);
    command.args([
        "--exact",
        "file_stem::tests::print_the_stems",
        "--nocapture",
    ]);
    command.env(PRINT, "1");
    let output = command.output().expect("the test binary runs");
    let printed = String::from_utf8(output.stdout).expect("UTF-8");
    assert!(
        printed.contains(&stems_line()),
        "the other process printed: {printed}"
    );
}
