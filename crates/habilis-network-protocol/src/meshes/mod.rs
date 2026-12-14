//! The mesh identifier, at two levels:
//!
//! - [`MeshId`] — the validated bare `Base58Check` string. Possession proves
//!   the checksum, version, and full payload structure. Code: `id`.
//! - [`Mesh`] — the *decoded* structure (32-byte seed + name +
//!   [`MeshConfig`]), with the `Base58Check` codec (this file). `MeshId`
//!   is what flows through the wire/CLI; `Mesh` is what `setup_mesh`
//!   derives identity and behavior from.
//!
//! See `docs/mesh-hash.md` for the full byte layout and rationale.
//!
//! Also home to [`MeshName`] (`name`), the lookup allowlist (`lookup`)
//! carried in the id, and the relay-ladder parsing.

mod config_error;

use config_error as error;
mod mesh_id_error;
use mesh_id_error as id;
mod lookup;
mod name_error;
use name_error as name;
mod transport;

pub use error::ConfigError;
pub use id::{MeshId, MeshIdError};
pub use lookup::{
    AdvertiseRequiresReachable, DEFAULT_DIRECTORY, DirectorySelection, Lookup, LookupOpts,
    LookupSet, MeshConfig, OptFlag, RelayChoice, RelayLadder, RelayLadderError, RelaySelection,
    resolve_lookups, validate_advertise,
};
pub use name::{MeshName, NameError};
pub use transport::{Transport, TransportPolicy};

use crate::base58check;

/// Id format version. A single byte reserved so the encoding can evolve;
/// an unknown version is rejected.
const VERSION: u8 = 2;
pub(crate) const SEED_LEN: usize = 32;
/// Wire bound for the encoded name in bytes. `MeshName::try_new` caps the
/// name at `identifier::MAX_CHARS` scalar values; each is at most 4 UTF-8
/// bytes, so the encoded form fits this many bytes (and inside the
/// 1-byte length field).
const NAME_MAX_BYTES: usize = super::identifier::MAX_CHARS * 4;
/// The longest payload `encode_id` writes: version, seed, name length, name,
/// config length, config.
const MAX_ID_BYTES: usize = 1 + SEED_LEN + 1 + NAME_MAX_BYTES + 2 + lookup::MAX_CONFIG_BYTES;
/// The longest text of a valid id: a mesh that `validate` accepts always has an id
/// under this cap, and a forged id still has a bound.
pub(crate) const MAX_ID_TEXT_LEN: usize = base58check::max_text_len(MAX_ID_BYTES);

mod choice_error;
mod locked_mesh;
mod mesh;
mod mesh_secret;

pub use choice_error::ChoiceError;
pub use locked_mesh::{LockedMesh, UnlockError};
pub use mesh::Mesh;

#[cfg(test)]
#[path = "tests.rs"]
mod mesh_tests;
