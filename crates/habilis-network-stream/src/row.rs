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

/// The lowercase hex of `bytes`, the form of a fixture of bytes.
pub(crate) fn hex_of(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut hex = String::new();
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}
