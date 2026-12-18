//! The hand-kept C header against the Rust side of the boundary.
//!
//! `include/habilis_network.h` is written by hand, and nothing builds it from the Rust. This test reads both and says when they differ: the
//! functions that the header declares are the functions that the crate exports (a function that is declared and not exported fails to
//! link for a C caller, and one that is exported and not declared is a hole in the header), each C struct has the fields of its Rust struct in
//! the same order, and the arrays of the message struct have the sizes of the Rust constants. The sizes and offsets of the structs are pinned by
//! constant asserts in the crate itself.

use std::fs;

use habilis_network_ffi::ffi::HabilisNetworkMsg;

/// The text of the file at `path` under the crate, read at run time.
fn read(path: &str) -> String {
    let full = format!("{}/{path}", env!("CARGO_MANIFEST_DIR"));
    fs::read_to_string(&full).unwrap_or_else(|error| panic!("{full}: {error}"))
}

/// The header with its comments taken out: the text of a comment is prose about the code, and it names functions too.
fn code_of_header() -> String {
    let header = read("include/habilis_network.h");
    let mut code = String::new();
    let mut rest = header.as_str();
    while let Some(start) = rest.find("/*") {
        code.push_str(&rest[..start]);
        let tail = &rest[start + 2..];
        match tail.find("*/") {
            Some(end) => rest = &tail[end + 2..],
            None => {
                rest = "";
            }
        }
    }
    code.push_str(rest);
    code
}

/// A letter, a digit or an underscore: the characters that a C name is made of.
fn is_name_char(character: char) -> bool {
    character.is_alphanumeric() || character == '_'
}

/// How many bytes at the start of `text` are a name, which is where the name ends.
fn name_len(text: &str) -> usize {
    text.find(|character: char| !is_name_char(character))
        .unwrap_or(text.len())
}

/// The names that are followed by an opening parenthesis and start with `prefix`, in the order of the text.
fn names_before_paren(text: &str, prefix: &str) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for (at, _) in text.match_indices(prefix) {
        let before: Option<char> = text[..at].chars().next_back();
        if before.is_some_and(is_name_char) {
            continue;
        }
        let tail = &text[at..];
        let end = name_len(tail);
        if tail[end..].starts_with('(') {
            names.push(tail[..end].to_owned());
        }
    }
    names
}

/// The functions that the header declares are the functions that the crate exports, and there are 25.
#[test]
fn the_header_declares_the_exports_of_the_crate_and_no_other() {
    let declared = {
        let mut names = names_before_paren(&code_of_header(), "habilis_network_");
        names.sort();
        names.dedup();
        names
    };
    let exported = {
        let source = read("src/ffi.rs");
        let mut names: Vec<String> = Vec::new();
        for line in source.lines() {
            if let Some((_, tail)) = line.split_once("extern \"C\" fn ") {
                names.push(tail[..name_len(tail)].to_owned());
            }
        }
        names.sort();
        names
    };
    assert_eq!(declared, exported, "the header and the exports differ");
    assert_eq!(exported.len(), 25, "the crate exports 25 functions");
}

/// The field names of the C struct that the typedef `name` closes, in order.
fn c_fields(code: &str, name: &str) -> Vec<String> {
    let closing = format!("}} {name};");
    let end = code
        .find(&closing)
        .unwrap_or_else(|| panic!("the header has no typedef {name}"));
    let start = code[..end]
        .rfind("typedef struct {")
        .expect("a typedef struct")
        + "typedef struct {".len();
    let mut fields: Vec<String> = Vec::new();
    for declaration in code[start..end].split(';') {
        let declaration = declaration.trim();
        if declaration.is_empty() {
            continue;
        }
        let before_array: &str = declaration.split('[').next().unwrap_or(declaration);
        let words: Vec<&str> = before_array.split_whitespace().collect();
        let last: &str = words.last().copied().unwrap_or_default();
        fields.push(last.trim_start_matches('*').to_owned());
    }
    fields
}

/// The field names of the Rust struct `name` in `source`, in order.
fn rust_fields(source: &str, name: &str) -> Vec<String> {
    let start = source
        .find(&format!("pub struct {name} {{"))
        .unwrap_or_else(|| panic!("no struct {name}"));
    let body = &source[start..];
    let end = body.find("\n}").expect("the struct closes");
    let mut fields: Vec<String> = Vec::new();
    for line in body[..end].lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("pub ")
            && let Some((field, _)) = rest.split_once(':')
        {
            fields.push(field.trim().to_owned());
        }
    }
    fields
}

/// The names of the fields of a C struct of the header, and their order, are those of the `repr(C)` struct that a C caller's memory is read as.
#[test]
fn each_c_struct_has_the_fields_of_its_rust_struct_in_order() {
    let code = code_of_header();
    for (c_name, rust_file, rust_name) in [
        (
            "habilis_network_opts",
            "src/ffi/habilis_network_opts.rs",
            "HabilisNetworkOpts",
        ),
        (
            "habilis_network_msg",
            "src/ffi/habilis_network_msg.rs",
            "HabilisNetworkMsg",
        ),
        (
            "habilis_network_stream_opts",
            "src/ffi/habilis_network_stream_opts.rs",
            "HabilisNetworkStreamOpts",
        ),
    ] {
        assert_eq!(
            c_fields(&code, c_name),
            rust_fields(&read(rust_file), rust_name),
            "{c_name} and {rust_name} differ"
        );
    }
}

/// A C caller reads the nickname and the key of a message out of arrays of fixed size, so the header says the size that the Rust side writes.
#[test]
fn the_arrays_of_the_message_struct_have_the_sizes_of_the_rust_constants() {
    let code = code_of_header();
    let message = HabilisNetworkMsg::empty();
    let (nick_cap, key_cap) = (message.nick.len(), message.key.len());
    assert!(
        code.contains(&format!("char nick[{nick_cap}];")),
        "the nick array of the header is not {nick_cap} bytes"
    );
    assert!(
        code.contains(&format!("char key[{key_cap}];")),
        "the key array of the header is not {key_cap} bytes"
    );
}
