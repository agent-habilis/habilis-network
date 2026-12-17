//! The line form of the table that binds a file key to the root that it was hashed to, shared by the
//! stores that persist it: `key ‖ TAB ‖ size ‖ TAB ‖ mtime ‖ TAB ‖ root`, one line per binding.

use crate::{FileId, Root};

/// One line of the table, without its newline. The key is escaped, because a path can hold a tab or a
/// newline, either of which would split the line.
pub(crate) fn bind_line(file: &FileId, root: Root) -> String {
    let key = escape_key(&file.key);
    format!("{key}\t{}\t{}\t{}", file.size, file.mtime, root.to_hex())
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

/// `key` with the backslash, tab and newline written as `\\`, `\t` and `\n`.
pub(crate) fn escape_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for character in key.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/// The key that [`escape_key`] wrote. An unknown escape passes through as itself rather than being
/// guessed at: the table is ours, so a sequence we did not write is corruption, and inventing a meaning
/// for it would hide that.
pub(crate) fn unescape_key(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(character) = chars.next() {
        if character != '\\' {
            out.push(character);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{bind_line, parse_bind_line};
    use crate::{ChunkMap, FileId};

    #[test]
    fn a_key_with_a_tab_a_newline_and_a_backslash_survives_its_line() {
        let _guard = ::habilis_network_test_tracing::init();
        let file = FileId::new("a\tb\nc\\d\\n".to_owned(), 7, -3);
        let root = ChunkMap::build(b"x").root();

        let line = bind_line(&file, root);

        assert!(!line.contains('\n'), "the line is one line");
        assert_eq!(line.matches('\t').count(), 3, "the key adds no field");
        let (back, bound) = parse_bind_line(&line).expect("a written line parses");
        assert_eq!(back, file, "the key, size and mtime come back");
        assert_eq!(bound, root, "the root comes back");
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
    }
}
