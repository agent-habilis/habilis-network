//! Wire types and seed-derived identities — the vocabulary every consumer
//! speaks.
//!
//! **Flat by design.** The implementation is split across submodules (message
//! envelope, mesh identifier, nickname, crypto, sealing, address codec), but
//! they are crate-private and everything lands here: a consumer imports a
//! `Message`, a `MeshName` and a `Password` from one path, so the file layout
//! can change without a change in any consumer.

#![cfg_attr(target_family = "wasm", deny(clippy::disallowed_methods))]

mod author_key;
pub mod base58_error;
pub use base58_error as base58check;
mod content_hash;
pub mod crypto;
mod dedup_key;
/// The digest of a store: the root and the pages of the author slices, as they go on the wire.
pub mod digest;
pub mod directory;
mod identifier;
mod newtype;
mod topic_id;
use topic_id as topic;

pub mod identity;
/// Creator-minted invites to an invite-only mesh. Lives here rather than in
/// the engine because `InviteTicket` is part of the join vocabulary a
/// consumer speaks, and `resolver::JoinTarget` is defined in terms of it.
pub mod invite;
/// Integers that a JS number holds exactly: the bound, and the `serde` helpers that keep a JSON integer under it. It lives in the util crate, which the
/// transport crates reach without the protocol.
pub use habilis_network_util::js_number;
/// Generated values for property tests.
#[cfg(any(test, feature = "test-fixtures"))]
pub mod generate;
pub mod meshes;
pub mod messages;
/// Nicknames: display labels for members. A nickname is not an identity.
pub mod nickname_error;
pub mod peer_addr_error;
pub mod reassembly;
/// A join token: a literal mesh id, or a creator-minted invite ticket.
pub mod resolver;
pub mod seal_error;
mod wordlist;

/// The forked `iroh-base` this crate's types are built on, re-exported whole.
///
/// **Take it from here, never as your own dependency.** `EndpointAddr`,
/// `RelayUrl` and the key types appear in this crate's public signatures, so a
/// consumer that declares `iroh-base` itself gets the published crate and its
/// values stop being the ones our functions accept — an `E0308` between two
/// types with the same name and version.
///
/// This is the door a consumer with no `habilis-network` dependency uses: the wire
/// vocabulary needs `iroh-base` alone (no QUIC, no TLS, no DNS, no tokio), so
/// depending on this crate is far cheaper than depending on the engine, and it
/// still avoids a `[patch.crates-io]` — which cargo honours only in a workspace
/// root and never inherits.
pub use iroh_base;

pub use author_key::AuthorKey;
pub use content_hash::ContentHash;
pub use crypto::{Password, Seed, SymmetricKey, TicketAuth, TicketSecret, ct_eq};
pub use dedup_key::DedupKey;
pub use habilis_network_util::unix_secs::UnixSecs;
pub use identity::{Identity, encode_pubkey};
pub use meshes::{
    AdvertiseRequiresReachable, ChoiceError, ConfigError, DEFAULT_DIRECTORY, DirectorySelection,
    LockedMesh, Lookup, LookupOpts, LookupSet, Mesh, MeshConfig, MeshId, MeshIdError, MeshName,
    NameError, OptFlag, RelayChoice, RelayList, RelayListError, RelaySelection, Transport,
    TransportPolicy, UnlockError, resolve_lookups, validate_advertise,
};
pub use messages::{
    AppFrameParams, AppTag, AppTagError, Authored, BodyError, Channel, CorrId, CorrIdError,
    IdError, Message, MessageBody, MessageError, MessageId, MessageKind, PresenceSubtype, Proof,
    Shard, ShardGroup, Signer, Verified, sole_addressee,
};
pub use nickname_error::{Nickname, NicknameError};
pub use seal_error::{SealError, seal_to_body};
pub use topic::TopicId;

/// The invite token itself. Minting lives in
/// `habilis_network::ops::invite`; decoding is part of the join vocabulary.
pub use crate::invite::InviteTicket;
/// A join token: a literal mesh id, or a creator-minted invite.
pub use crate::resolver::{JoinTarget, JoinTargetError};

// Gate matches the definitions' (`any(test, feature)`): a narrower gate here
// leaves them `pub` but unreachable under a plain `cargo test`.
#[cfg(any(test, feature = "test-fixtures"))]
pub use messages::{BuildMsgParams, build_msg_bytes};

// Shared config for this crate's `proptest!` blocks: regression seeds land in
// `tests/proptest-regressions` rather than at the crate root. Every block opts
// in with `#![proptest_config(crate::proptest_support::config())]`.
#[cfg(test)]
pub(crate) mod proptest_support {
    use proptest::test_runner::{Config, FileFailurePersistence};

    pub(crate) fn config() -> Config {
        Config {
            failure_persistence: Some(Box::new(FileFailurePersistence::SourceParallel(
                "tests/proptest-regressions",
            ))),
            ..Config::default()
        }
    }
}
