//! What each end of the wait in `close` says of the stream.

use bytes::Bytes;
use habilis_network::iroh::endpoint::{ApplicationClose, ConnectionError, StoppedError, VarInt};

use super::delivered;

/// The consumer closed the connection with `code` and `reason`.
fn closed(code: u32, reason: &'static [u8]) -> Result<Option<VarInt>, StoppedError> {
    let close = ApplicationClose {
        error_code: code.into(),
        reason: Bytes::from_static(reason),
    };
    Err(ConnectionError::ApplicationClosed(close).into())
}

/// The codes and the reason are the literals of the wire.
#[test]
fn only_an_acknowledged_end_and_the_end_mark_are_a_good_end() {
    let _guard = ::habilis_network_test_tracing::init();
    let rows = [
        ("each byte is acknowledged", Ok(None), true),
        ("the end mark", closed(0, b"done"), true),
        ("a dropped reader", closed(0, b""), false),
        ("a refused relay", closed(3, b"relay path refused"), false),
        ("the reason with another code", closed(4, b"done"), false),
        ("a stopped stream", Ok(Some(VarInt::from_u32(0))), false),
        (
            "a silent consumer",
            Err(ConnectionError::TimedOut.into()),
            false,
        ),
        (
            "a close of the producer itself",
            Err(ConnectionError::LocallyClosed.into()),
            false,
        ),
    ];
    for (name, end, good) in rows {
        let said = delivered(end);
        assert_eq!(said.is_ok(), good, "{name}: {said:?}");
    }
}
