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

/// Why a length prefix is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum FrameLenError {
    /// The length passes [`MAX_CELL_BYTES`].
    TooLong(u32),
    /// The length does not fit a `usize` on this target.
    NotAddressable,
}

/// The length that a 4-byte big-endian prefix announces, refused when it passes [`MAX_CELL_BYTES`] or does not fit a `usize`:
/// no cast, and no allocation before the check.
pub(crate) fn frame_len(prefix: [u8; 4]) -> Result<usize, FrameLenError> {
    let announced = u32::from_be_bytes(prefix);
    let len = usize::try_from(announced).map_err(|_| FrameLenError::NotAddressable)?;
    if len > MAX_CELL_BYTES {
        return Err(FrameLenError::TooLong(announced));
    }
    Ok(len)
}

/// The 4-byte big-endian prefix that announces a body of `len` bytes, refused when `len` passes [`MAX_CELL_BYTES`]: the inverse of
/// [`frame_len`].
pub(crate) fn frame_prefix(len: usize) -> Result<[u8; 4], FrameLenError> {
    let announced = u32::try_from(len).map_err(|_| FrameLenError::NotAddressable)?;
    if len > MAX_CELL_BYTES {
        return Err(FrameLenError::TooLong(announced));
    }
    Ok(announced.to_be_bytes())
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
        Err(FrameLenError::TooLong(announced)) => {
            bail!("cell length {announced} exceeds bound {MAX_CELL_BYTES}")
        }
        Err(FrameLenError::NotAddressable) => bail!("cell length does not fit a usize"),
    };
    let mut buffer = vec![0u8; len];
    recv.read_exact(&mut buffer)
        .await
        .context("read cell body")?;
    postcard::from_bytes(&buffer).context("deserialize cell")
}

#[cfg(kani)]
mod proofs;
