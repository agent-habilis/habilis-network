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
use iroh::endpoint::{ReadError, ReadExactError, RecvStream, SendStream};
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

/// The sender finished the stream between 2 cells, or the connection closed.
fn is_end_of_stream(error: &ReadExactError) -> bool {
    matches!(
        error,
        ReadExactError::FinishedEarly(0) | ReadExactError::ReadError(ReadError::ConnectionLost(_))
    )
}

/// Read one framed cell, or `None` at a normal end of the stream. A length above [`MAX_CELL_BYTES`] is refused before any allocation. The value of
/// `hops_left` is not judged here: a node counts a cell above the limit and drops it, and keeps the connection.
pub(crate) async fn read_cell(recv: &mut RecvStream) -> Result<Option<Cell>> {
    let mut len_buf = [0u8; 4];
    match recv.read_exact(&mut len_buf).await {
        Ok(()) => {}
        Err(error) if is_end_of_stream(&error) => return Ok(None),
        Err(error) => return Err(error).context("read cell length"),
    }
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
    decode_cell(&buffer).map(Some)
}

/// The cell of a frame body. The writer adds no byte after a cell, so bytes after it are refused.
pub(crate) fn decode_cell(body: &[u8]) -> Result<Cell> {
    let (cell, rest) = postcard::take_from_bytes(body).context("deserialize cell")?;
    if !rest.is_empty() {
        bail!("{} bytes after the cell", rest.len());
    }
    Ok(cell)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod parser_properties {
    use habilis_network_property::{Paths, Property, bytes, mutated, overwritten};
    use iroh::SecretKey;

    use super::{Cell, MAX_CELL_BYTES, decode_cell, frame_len, frame_prefix, is_end_of_stream};
    use crate::app_id::AppId;
    use iroh::endpoint::{ConnectionError, ReadError, ReadExactError};

    /// A body that decodes is 1 cell and nothing else. The writer gives bytes that read back as
    /// that cell. They can be shorter than the body: postcard takes a length in a longer form.
    fn assert_stable(body: &[u8]) -> bool {
        let Ok(cell) = decode_cell(body) else {
            return false;
        };
        let written = postcard::to_allocvec(&cell).expect("a cell serializes");
        assert!(written.len() <= body.len(), "the writer adds no byte");
        assert_eq!(
            decode_cell(&written).expect("a written cell reads"),
            cell,
            "the cell of the written bytes"
        );
        let mut longer = body.to_vec();
        longer.push(0);
        assert!(decode_cell(&longer).is_err(), "a byte after the cell");
        true
    }

    #[test]
    fn bytes_after_a_cell_are_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = AppId::new(SecretKey::from_bytes(&[1; 32]).public());
        let cell = Cell {
            dst: id,
            src: id,
            hops_left: 1,
            packet: vec![7],
        };
        let mut body = postcard::to_allocvec(&cell).expect("a cell serializes");
        assert!(decode_cell(&body).is_ok(), "the cell reads");
        body.push(0);
        assert!(decode_cell(&body).is_err(), "a byte after the cell");
    }

    #[test]
    fn a_longer_spelling_of_a_length_is_the_same_cell() {
        let _guard = ::habilis_network_test_tracing::init();
        let id = AppId::new(SecretKey::from_bytes(&[1; 32]).public());
        let cell = Cell {
            dst: id,
            src: id,
            hops_left: 1,
            packet: vec![7],
        };
        let mut body = postcard::to_allocvec(&cell).expect("a cell serializes");
        // The packet is the last field: the length 1 and the byte. 0x81 0x00 is 1 in 2 bytes.
        body.truncate(body.len() - 2);
        body.extend_from_slice(&[0x81, 0x00, 7]);

        assert!(assert_stable(&body), "the cell reads");
    }

    #[test]
    fn only_an_end_between_2_cells_is_a_normal_end() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            is_end_of_stream(&ReadExactError::FinishedEarly(0)),
            "between 2 cells"
        );
        assert!(
            !is_end_of_stream(&ReadExactError::FinishedEarly(1)),
            "inside a length"
        );
        let lost = ReadError::ConnectionLost(ConnectionError::TimedOut);
        assert!(
            is_end_of_stream(&ReadExactError::ReadError(lost)),
            "the connection closed"
        );
        assert!(
            !is_end_of_stream(&ReadExactError::ReadError(ReadError::ClosedStream)),
            "another read error"
        );
    }

    #[test]
    fn prop_a_frame_takes_a_length_up_to_the_cap() {
        let _guard = ::habilis_network_test_tracing::init();
        let cap = u32::try_from(MAX_CELL_BYTES).expect("the cap fits");
        let mut paths = Paths::default();
        Property::new(64).check(|input| {
            let near = input.int_in_range(0..=2 * cap)?;
            let announced = *input.choose(&[cap, cap + 1, near])?;
            let prefix = announced.to_be_bytes();
            let len = frame_len(prefix);
            assert_eq!(len.is_ok(), announced <= cap, "the cap: {announced}");
            if let Ok(len) = len {
                assert_eq!(frame_prefix(len), Ok(prefix), "one prefix of a length");
            }
            paths.record(len.is_ok());
            Ok(())
        });
        paths.assert_both("frame_len");
    }

    #[test]
    fn prop_a_cell_is_stable() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut paths = Paths::default();
        Property::new(1024).check(|input| {
            let id = |seed: [u8; 32]| AppId::new(SecretKey::from_bytes(&seed).public());
            let cell = Cell {
                dst: id(input.arbitrary()?),
                src: id(input.arbitrary()?),
                hops_left: input.arbitrary()?,
                packet: bytes(input, 0..=64)?,
            };
            let valid = postcard::to_allocvec(&cell).expect("a cell serializes");
            assert!(assert_stable(&valid), "a written cell reads");
            paths.record(assert_stable(&mutated(input, &valid)?));
            paths.record(assert_stable(&overwritten(input, &valid)?));
            paths.record(assert_stable(&bytes(input, 0..=120)?));

            Ok(())
        });
        paths.assert_both("Cell");
    }
}
