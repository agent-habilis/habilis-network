/// ALPN for the blob channel — a raw bidirectional QUIC stream with its own
/// protocol identity, distinct from `GOSSIP_ALPN` and the application's own bridge
/// ALPN, so a mismatched dial is rejected at the QUIC handshake.
pub(crate) const BLOB_ALPN: &[u8] = b"habilis-mesh/blob/1";

/// Length of the bearer-capability secret carried in a blob ticket, and of the
/// auth token opening the fetch stream (the raw secret, or its Argon2id stretch
/// when passworded — same size either way).
pub const SECRET_LEN: usize = 32;

/// Length of the SHA-256 content hash that addresses a blob.
pub const HASH_LEN: usize = 32;

/// Fetch stream close code: the request named no blob that its secret opens. An unknown hash and a wrong
/// secret close with this one code and one reason, so a caller learns nothing about what the store spools.
pub(crate) const REFUSED: u32 = 1;

/// The connection's selected path is the relay and the producer's mesh keeps
/// the relay for lookup only.
pub(crate) const RELAY_REFUSED_CODE: u32 = 3;

/// Fetch stream close code: an orderly done from the producer.
pub(crate) const DONE: u32 = 0;

/// Fetch stream close code: the producer cut the serve because it ran past its time budget. The
/// consumer holds part of the file, so this is not a success and not a refusal.
pub(crate) const TOO_SLOW: u32 = 4;

/// The reason that goes with [`DONE`]: the text of the close of an orderly end.
pub(crate) const DONE_REASON: &[u8] = b"done";

/// The reason that goes with [`REFUSED`].
pub(crate) const REFUSED_REASON: &[u8] = b"refused";

/// The reason that goes with [`TOO_SLOW`].
pub(crate) const TOO_SLOW_REASON: &[u8] = b"serve budget";
