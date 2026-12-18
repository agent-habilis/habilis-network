//! The line form of the table that binds a file key to the root that it was hashed to, shared by the
//! stores that persist it: `key ‖ TAB ‖ size ‖ TAB ‖ mtime ‖ TAB ‖ root`, one line per binding.

use crate::{FileId, Root};

/// One line of the table, without its newline. The key is escaped, because a path can hold a tab or a
/// newline, either of which would split the line.
pub(crate) fn bind_line(key: &str, size: u64, mtime: i64, root: Root) -> String {
    let key = escape_key(key);
    format!("{key}\t{size}\t{mtime}\t{}", root.to_hex())
}

/// The binding on one line, or `None` for a malformed line: it costs that line, not the table.
pub(crate) fn parse_bind_line(line: &str) -> Option<(FileId, Root)> {
    let mut fields = line.split('\t');
    let (key, size, mtime, root) = (
        fields.next()?,
        fields.next()?,
        fields.next()?,
        fields.next()?,
    );
    if fields.next().is_some() {
        return None;
    }
    let size: u64 = size.parse().ok()?;
    let mtime: i64 = mtime.parse().ok()?;
    Some((
        FileId::new(unescape_key(key), size, mtime),
        Root::try_from(root).ok()?,
    ))
}

/// What one character of a key is written as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Written {
    /// The character itself.
    Plain(char),
    /// A backslash and then this character.
    Escaped(char),
}

/// How a character is written in a key: the backslash, the tab and the newline are the characters of the line, so each is a
/// backslash and a letter, and every other character is itself.
fn write_char(character: char) -> Written {
    match character {
        '\\' => Written::Escaped('\\'),
        '\t' => Written::Escaped('t'),
        '\n' => Written::Escaped('n'),
        other => Written::Plain(other),
    }
}

/// The character that a backslash and `after` stand for, `None` when the key ends at the backslash. An unknown escape passes
/// through as itself rather than being guessed at: the table is ours, so a sequence we did not write is corruption, and
/// inventing a meaning for it would hide that.
fn read_escape(after: Option<char>) -> char {
    match after {
        Some('t') => '\t',
        Some('n') => '\n',
        Some(other) => other,
        None => '\\',
    }
}

/// `key` with the backslash, tab and newline written as `\\`, `\t` and `\n`.
pub(crate) fn escape_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for character in key.chars() {
        match write_char(character) {
            Written::Plain(plain) => out.push(plain),
            Written::Escaped(letter) => {
                out.push('\\');
                out.push(letter);
            }
        }
    }
    out
}

/// The key that [`escape_key`] wrote.
pub(crate) fn unescape_key(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(character) = chars.next() {
        if character == '\\' {
            out.push(read_escape(chars.next()));
        } else {
            out.push(character);
        }
    }
    out
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::{bind_line, parse_bind_line};
    use crate::{ChunkMap, FileId};

    #[test]
    fn a_key_with_a_tab_a_newline_and_a_backslash_survives_its_line() {
        let _guard = ::habilis_network_test_tracing::init();
        let file = FileId::new("a\tb\nc\\d\\n".to_owned(), 7, -3);
        let root = ChunkMap::build(b"x").root();

        let line = bind_line(&file.key, file.size, file.mtime, root);

        assert!(!line.contains('\n'), "the line is one line");
        assert_eq!(line.matches('\t').count(), 3, "the key adds no field");
        let (back, bound) = parse_bind_line(&line).expect("a written line parses");
        assert_eq!(back, file, "the key, size and mtime come back");
        assert_eq!(bound, root, "the root comes back");
    }

    /// Every key of up to four characters from an alphabet of the escape's own characters and the
    /// breaks survives its line: the escape is checked over all of them, not over a few.
    #[test]
    fn every_short_key_survives_its_line() {
        let _guard = ::habilis_network_test_tracing::init();
        let alphabet = ['a', '\\', '\t', '\n', 't', 'n', 'é'];
        let root = ChunkMap::build(b"x").root();
        let mut keys = vec![String::new()];
        for _ in 0..4 {
            let mut longer: Vec<String> = Vec::new();
            for key in &keys {
                for next in alphabet {
                    longer.push(format!("{key}{next}"));
                }
            }
            keys.extend(longer);
            keys.sort();
            keys.dedup();
        }

        for key in &keys {
            let line = bind_line(key, 1, 2, root);
            assert!(!line.contains('\n'), "{key:?} gives one line");
            let (back, _) = parse_bind_line(&line).expect("a written line parses");
            assert_eq!(&back.key, key, "the key comes back");
        }
    }

    #[test]
    fn a_malformed_line_is_none() {
        let _guard = ::habilis_network_test_tracing::init();

        assert!(parse_bind_line("only\ttwo").is_none(), "missing fields");
        assert!(
            parse_bind_line("k\tx\t1\tzz").is_none(),
            "a bad size and root"
        );
        assert!(parse_bind_line("").is_none(), "an empty line");
        let valid = bind_line("k", 1, 2, ChunkMap::build(b"x").root());
        assert!(
            parse_bind_line(&valid).is_some(),
            "the line without the field parses"
        );
        assert!(
            parse_bind_line(&format!("{valid}\textra")).is_none(),
            "a fifth field is refused, not ignored"
        );
    }
}

/// The binding table as a fuzz target: a line of the file that records which root a file was hashed to, for any bytes.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod fuzz {
    use std::str;

    use super::{bind_line, escape_key, parse_bind_line, unescape_key};

    /// The property of a binding line, for any bytes.
    ///
    /// - A line that parses writes a line that parses to the same binding: size, mtime, root and key survive. The line itself may differ from
    ///   the one read (a number written with a plus sign or leading zeros reads, and is written plain), and the property does not ask for equality of text.
    /// - A key survives its escape, and the escaped key holds no tab and no newline, so it cannot split a line or a field.
    fn check_binds(bytes: &[u8]) {
        let Ok(text) = str::from_utf8(bytes) else {
            return;
        };
        if let Some((file, root)) = parse_bind_line(text) {
            let written = bind_line(&file.key, file.size, file.mtime, root);
            let (again, again_root) =
                parse_bind_line(&written).expect("a line that we write parses");
            assert_eq!(again, file, "a binding survives its line");
            assert_eq!(again_root, root, "the root survives the line");
            assert!(!written.contains('\n'), "a line is one line");
        }
        let escaped = escape_key(text);
        assert!(
            !escaped.contains('\t') && !escaped.contains('\n'),
            "an escaped key holds no tab and no newline"
        );
        assert_eq!(unescape_key(&escaped), text, "a key survives its escape");
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn binds_hold_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_binds(bytes));
    }

    /// Lines that read and lines that nearly do, as the first inputs of the target.
    #[test]
    fn binds_hold_for_lines_that_nearly_read() {
        let root = "ab".repeat(32);
        for text in [
            format!("a\\tb\t7\t-3\t{root}"),
            format!("plain\t+5\t007\t{root}"),
            format!("\\\t1\t1\t{root}"),
            format!("k\t1\t1\t{}", "AB".repeat(32)),
            format!("k\t1\t1\t{root}\textra"),
            "\t\t\t".to_owned(),
            String::new(),
        ] {
            check_binds(text.as_bytes());
        }
    }
}
