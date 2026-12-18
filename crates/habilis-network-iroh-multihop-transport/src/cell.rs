//! The forwarding **cell** — one opaque QUIC packet, the node it is for, the node that made it, and how many
//! more times it may be forwarded — and its length-delimited framing over an underlay uni-stream.
//!
//! A cell carries no route. Each node that holds a cell picks the next hop from its own table (see
//! [`next_hop`](crate::next_hop)), so a link that left the graph costs no more cells than the time that the
//! tables need to agree.
//!
//! Every field here is written by whoever sent the cell, so none of it is trusted on arrival. `src` is a claim:
//! a neighbor can write any value, and QUIC protects the connection that the packet belongs to, so a forged
//! `src` costs a dropped packet and nothing else. `hops_left` is checked against [`MAX_CELL_HOPS`] by
//! [`Forwarder::handle_cell`](crate::underlay::Forwarder::handle_cell), which also decides whether this node may
//! act on the cell at all, since only it knows who this node is and who sent the cell.

use anyhow::{Context, Result, bail};
use iroh::endpoint::{RecvStream, SendStream};
use serde::{Deserialize, Serialize};

use crate::app_id::AppId;

/// A cell exceeding this many bytes is refused — a corrupt/hostile length prefix
/// must never drive an unbounded allocation. A QUIC datagram is a few kilobytes
/// and the header of a cell is under a hundred bytes, so this is still ample headroom.
pub(crate) const MAX_CELL_BYTES: usize = 64 * 1024;

/// How many times a cell may be forwarded: the bound on a loop between nodes whose tables disagree, and on the
/// work that one cell can make. A cell made here starts with this value, and a node that gets a cell with a
/// larger value refuses it.
pub(crate) const MAX_CELL_HOPS: u8 = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Cell {
    /// The node that this cell is for.
    pub(crate) dst: AppId,
    /// The node that made the cell, which is where the packet reports that it came from.
    pub(crate) src: AppId,
    /// How many more times a node may forward this cell.
    pub(crate) hops_left: u8,
    /// The opaque QUIC packet being relayed.
    pub(crate) packet: Vec<u8>,
}

/// Write `cell` as a 4-byte big-endian length followed by its postcard body.
pub(crate) async fn write_cell(send: &mut SendStream, cell: &Cell) -> Result<()> {
    let bytes = postcard::to_allocvec(cell).context("serialize cell")?;
    let Ok(prefix) = frame_prefix(bytes.len()) else {
        bail!("cell of {} bytes is too large to frame", bytes.len());
    };
    send.write_all(&prefix).await.context("write cell length")?;
    send.write_all(&bytes).await.context("write cell body")?;
    Ok(())
}

/// A length prefix that announces more than [`MAX_CELL_BYTES`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) struct FrameTooLong(pub(crate) u32);

/// The length that a 4-byte big-endian prefix announces, refused when it passes [`MAX_CELL_BYTES`]: no cast, and no allocation
/// before the check. A length that does not fit a `usize` passes the bound too.
pub(crate) fn frame_len(prefix: [u8; 4]) -> Result<usize, FrameTooLong> {
    let announced = u32::from_be_bytes(prefix);
    usize::try_from(announced)
        .ok()
        .filter(|len| *len <= MAX_CELL_BYTES)
        .ok_or(FrameTooLong(announced))
}

/// The 4-byte big-endian prefix that announces a body of `len` bytes, refused when `len` passes [`MAX_CELL_BYTES`]: the inverse of
/// [`frame_len`].
/// A length that does not fit a `u32` is far past the bound too, and is refused as `u32::MAX`.
pub(crate) fn frame_prefix(len: usize) -> Result<[u8; 4], FrameTooLong> {
    match u32::try_from(len) {
        Ok(announced) if len <= MAX_CELL_BYTES => Ok(announced.to_be_bytes()),
        Ok(announced) => Err(FrameTooLong(announced)),
        Err(_) => Err(FrameTooLong(u32::MAX)),
    }
}

/// Read one framed cell. A length above [`MAX_CELL_BYTES`] is refused before any allocation. The value of
/// `hops_left` is not judged here: a node counts a cell above the limit and drops it, and keeps the connection.
pub(crate) async fn read_cell(recv: &mut RecvStream) -> Result<Cell> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .context("read cell length")?;
    let len = match frame_len(len_buf) {
        Ok(len) => len,
        Err(FrameTooLong(announced)) => {
            bail!("cell length {announced} exceeds bound {MAX_CELL_BYTES}")
        }
    };
    let mut buffer = vec![0u8; len];
    recv.read_exact(&mut buffer)
        .await
        .context("read cell body")?;
    postcard::from_bytes(&buffer).context("deserialize cell")
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod fuzz {
    use std::fs;
    use std::path::Path;

    use super::{Cell, FrameTooLong, MAX_CELL_BYTES, frame_len, frame_prefix};

    /// What a cell decoder must hold for any bytes: the length prefix is refused past the bound or round trips, and a body that decodes
    /// is a cell whose encoding reads back as itself.
    fn check_cell(bytes: &[u8]) {
        let head: Option<&[u8; 4]> = bytes.first_chunk();
        if let Some(prefix) = head {
            match frame_len(*prefix) {
                Ok(len) => {
                    assert!(
                        len <= MAX_CELL_BYTES,
                        "a length past the bound was admitted: {len}"
                    );
                    assert_eq!(
                        frame_prefix(len),
                        Ok(*prefix),
                        "the prefix of a length is the bytes it was read from"
                    );
                }
                Err(FrameTooLong(announced)) => {
                    assert!(
                        usize::try_from(announced).map_or(true, |len| len > MAX_CELL_BYTES),
                        "a length within the bound was refused: {announced}"
                    );
                }
            }
        }
        let read: Result<(Cell, &[u8]), postcard::Error> = postcard::take_from_bytes(bytes);
        if let Ok((cell, rest)) = read {
            let used = &bytes[..bytes.len() - rest.len()];
            let written = postcard::to_allocvec(&cell).expect("a cell that was read serializes");
            // Postcard reads a varint with padding (a length of 38 as `a6 00`), so two byte strings can be one cell: the form is not
            // canonical, and nothing signs the bytes of a cell. What holds: the encoder writes the shortest form, and what it writes
            // reads back as the same cell and as the same bytes.
            assert!(
                written.len() <= used.len(),
                "the encoder wrote more than the bytes that it read"
            );
            let (again, left): (Cell, &[u8]) =
                postcard::take_from_bytes(&written).expect("a cell that was written reads back");
            assert!(
                left.is_empty(),
                "a cell that was written is read to its end"
            );
            assert_eq!(again, cell, "a cell reads back as itself");
            assert_eq!(
                postcard::to_allocvec(&again).expect("a cell serializes"),
                written,
                "the encoding of a cell is a fixed point"
            );
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn cell_holds_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_cell(bytes));
    }

    /// The golden vectors are the seeds: every fixture of a cell and of a length prefix goes through the property.
    #[test]
    fn cell_holds_for_the_golden_vectors() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors");
        let mut seen = 0;
        for entry in fs::read_dir(dir).expect("the fixtures are there") {
            let path = entry.expect("an entry").path();
            let name: &str = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            if !name.starts_with("cell-") {
                continue;
            }
            let text = fs::read_to_string(&path).expect("a fixture reads");
            let hex = text.trim_end();
            let mut bytes: Vec<u8> = Vec::new();
            for at in (0..hex.len()).step_by(2) {
                bytes.push(u8::from_str_radix(&hex[at..at + 2], 16).expect("a fixture is hex"));
            }
            check_cell(&bytes);
            seen += 1;
        }
        assert!(seen >= 5, "the cell fixtures were found: {seen}");
    }
}
