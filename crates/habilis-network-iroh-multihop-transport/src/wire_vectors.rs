//! The wire forms of this crate, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! A row builds a value from fixed inputs and holds the fixture that it is written as. `encode(value) == fixture` and
//! `decode(fixture) == value`. A row that fails prints the bytes it got: the author of a change pastes them into the file and
//! adds a line to `WIRE-CHANGES.md`. The value of a row names every field of its type, so a new field fails to compile until the row has it.

use iroh::SecretKey;

use crate::app_id::AppId;
use crate::cell::Cell;

fn app(seed: u8) -> AppId {
    AppId::new(SecretKey::from_bytes(&[seed; 32]).public())
}

/// One cell vector: its name, the fixture, and the cell that it is the wire form of.
struct CellRow {
    name: &'static str,
    fixture: &'static str,
    value: Cell,
}

/// The rows of the cell: a cell at the limit of hops with a packet, and the last hop with no packet.
fn cell_rows() -> Vec<CellRow> {
    vec![
        CellRow {
            name: "a cell with the most forwards left and a packet",
            fixture: include_str!("../wire-vectors/cell-hops-8.hex"),
            value: Cell {
                dst: app(1),
                src: app(2),
                hops_left: 8,
                packet: vec![7, 8, 9],
            },
        },
        CellRow {
            name: "a cell on its last link with no packet",
            fixture: include_str!("../wire-vectors/cell-hops-0-empty.hex"),
            value: Cell {
                dst: app(1),
                src: app(2),
                hops_left: 0,
                packet: Vec::new(),
            },
        },
    ]
}

fn hex_of(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut hex = String::new();
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

fn bytes_of(hex: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    for at in (0..hex.len()).step_by(2) {
        let pair = &hex[at..at + 2];
        bytes.push(u8::from_str_radix(pair, 16).expect("a fixture is lowercase hex"));
    }
    bytes
}

#[test]
fn a_cell_is_written_as_its_fixture_and_read_back_from_it() {
    let _guard = ::habilis_network_test_tracing::init();
    for CellRow {
        name,
        fixture,
        value,
    } in cell_rows()
    {
        let fixture = fixture.trim();

        let written = hex_of(&postcard::to_allocvec(&value).expect("a cell serializes"));
        assert_eq!(
            written, fixture,
            "{name}: the bytes it is written as, to paste into the fixture"
        );

        let read: Cell = postcard::from_bytes(&bytes_of(fixture)).expect("the fixture is a cell");
        assert_eq!(read, value, "{name}: the fixture reads back as the value");
    }
}
