//! The bytes of the blob fetch protocol: the request that opens the stream and the size that answers it.

use zeroize::Zeroizing;

use super::{BlobDigest, HASH_LEN, SECRET_LEN};
use crate::protocol::crypto::TicketSecret;

/// The length of a fetch request: the hash of the blob, then the token.
pub(super) const REQUEST_LEN: usize = HASH_LEN + SECRET_LEN;

/// The bytes of the request for the blob `hash`, opened with `token`: the hash, then the token. The buffer is wiped on
/// drop, because the token is the secret of the ticket or its stretch.
pub(super) fn encode_request(
    hash: &BlobDigest,
    token: &TicketSecret,
) -> Zeroizing<[u8; REQUEST_LEN]> {
    let mut request = Zeroizing::new([0u8; REQUEST_LEN]);
    let (hash_bytes, token_bytes) = request.split_at_mut(HASH_LEN);
    hash_bytes.copy_from_slice(hash.as_bytes());
    token_bytes.copy_from_slice(token.as_bytes());
    request
}

/// The hash and the token that a request holds.
pub(super) fn decode_request(request: &[u8; REQUEST_LEN]) -> (BlobDigest, TicketSecret) {
    let (hash_bytes, token_bytes) = request.split_at(HASH_LEN);
    let mut hash = [0u8; HASH_LEN];
    hash.copy_from_slice(hash_bytes);
    let mut token = Zeroizing::new([0u8; SECRET_LEN]);
    token.copy_from_slice(token_bytes);
    (BlobDigest::from(hash), TicketSecret::from(token))
}

/// The answer that opens the stream of the producer: the size of the file, eight bytes, little endian.
pub(super) fn encode_size(size: u64) -> [u8; 8] {
    size.to_le_bytes()
}

/// The size that eight bytes of the answer hold.
pub(super) fn decode_size(bytes: [u8; 8]) -> u64 {
    u64::from_le_bytes(bytes)
}
