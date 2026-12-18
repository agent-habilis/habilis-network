//! The shared parts of the wire vector tables: a row, the text of a fixture, and the hex of bytes.

/// One vector: the fixture file, its text, and the value that it is the wire form of, built from fixed inputs.
pub(crate) struct Row<T> {
    pub(crate) file: &'static str,
    pub(crate) text: &'static str,
    pub(crate) value: fn() -> T,
}

impl<T> Row<T> {
    /// The fixture without its one trailing newline. Nothing else is trimmed.
    pub(crate) fn fixture(&self) -> &'static str {
        let file = self.file;
        self.text
            .strip_suffix('\n')
            .unwrap_or_else(|| panic!("{file}: a fixture ends with one newline"))
    }
}

/// Check that each text row is written as its fixture: the lines of a table, joined by a newline.
pub(crate) fn check_text_rows(rows: &[Row<String>]) {
    for row in rows {
        assert_eq!(
            (row.value)(),
            row.fixture(),
            "{}: the text it is written as, to paste into the fixture",
            row.file
        );
    }
}

/// The lowercase hex of `bytes`, the form of a fixture of bytes.
pub(crate) fn hex_of(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut hex = String::new();
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

/// The bytes that a lowercase hex fixture holds.
pub(crate) fn bytes_of(hex: &str) -> Vec<u8> {
    assert_eq!(hex.len() % 2, 0, "a fixture of bytes has whole bytes");
    let mut bytes = Vec::new();
    for at in (0..hex.len()).step_by(2) {
        let pair = &hex[at..at + 2];
        bytes.push(u8::from_str_radix(pair, 16).expect("a fixture is lowercase hex"));
    }
    bytes
}
