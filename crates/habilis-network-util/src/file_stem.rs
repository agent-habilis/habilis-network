//! The safe name of a mesh or of a member in a file name.
//!
//! An id is Base64, which tells case apart, and a nickname is any text, but a file system may
//! ignore case. So no path holds either of them: it holds a [`FileStem`], made of `a` to `z`, `0`
//! to `9` and `-` only. A stem is one way, and only its input decides it, so every process of every
//! build makes the same one.

use std::fmt;
use std::marker::PhantomData;

use sha2::{Digest, Sha256};

/// The longest stem of a mesh id and of a nickname, in bytes.
pub const FILE_STEM_MAX: usize = 32;

/// Between the readable part of a hashed stem and its hash. No plain nickname holds it.
const HASH_MARK: &str = "--";

/// The characters of a hash in the stem of a nickname: 40 bits in base32.
const HASH_CHARS: usize = 8;

/// The longest readable part of a hashed stem.
const READABLE_MAX: usize = FILE_STEM_MAX - HASH_MARK.len() - HASH_CHARS;

const MESH_DOMAIN: &[u8] = b"habilis-mesh/file-stem/mesh/v1";
const NICKNAME_DOMAIN: &[u8] = b"habilis-mesh/file-stem/nickname/v1";

/// The base32 alphabet of RFC 4648, in lowercase.
const BASE32: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";

/// The kind of a [`FileStem`] that names a mesh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct OfMesh;

/// The kind of a [`FileStem`] that names a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct OfNickname;

/// A text that is safe in a file name, and the kind of thing that it names. Only its 2
/// constructors make one, so a path function that takes it gets no raw id and no raw nickname.
///
/// # Examples
///
/// A simple nickname stays as it is. Another one keeps what can be read, and a hash tells it apart.
///
/// ```
/// use habilis_network_util::FileStem;
///
/// assert_eq!(FileStem::of_nickname("calm-otter").as_str(), "calm-otter");
/// assert!(FileStem::of_nickname("Alice").as_str().starts_with("alice--"));
/// assert_eq!(FileStem::of_mesh("any mesh id").as_str().len(), 16);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileStem<Kind> {
    text: String,
    kind: PhantomData<Kind>,
}

impl<Kind> FileStem<Kind> {
    /// The stem.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    fn made(text: String) -> Self {
        Self {
            text,
            kind: PhantomData,
        }
    }
}

impl<Kind> fmt::Display for FileStem<Kind> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

impl FileStem<OfMesh> {
    /// The stem of the mesh `mesh_id`: 16 characters, 80 bits of a hash of the whole id.
    #[must_use]
    pub fn of_mesh(mesh_id: &str) -> Self {
        let [first, second] = hash_groups(MESH_DOMAIN, mesh_id);
        let mut text = base32(first);
        text.push_str(&base32(second));
        Self::made(text)
    }
}

impl FileStem<OfNickname> {
    /// The stem of the member `nickname`. A nickname of `a` to `z`, `0` to `9` and single `-`
    /// inside, of [`FILE_STEM_MAX`] bytes at most and with no name that Windows keeps for a
    /// device, is its own stem. Every other one is its readable part, `--` and 8 characters of a
    /// hash, or the hash and `--` when nothing can be read.
    ///
    /// Only for the own nickname of the process. A file for a remote member takes its key, because
    /// a stranger picks a nickname and can search 2^40 of them for the stem of another.
    #[must_use]
    pub fn of_nickname(nickname: &str) -> Self {
        if is_plain(nickname) {
            return Self::made(nickname.to_owned());
        }
        let [first, _] = hash_groups(NICKNAME_DOMAIN, nickname);
        let hash = base32(first);
        let readable = readable(nickname);
        Self::made(if readable.is_empty() {
            format!("{hash}{HASH_MARK}")
        } else {
            format!("{readable}{HASH_MARK}{hash}")
        })
    }
}

/// Whether `nickname` is safe as it is.
fn is_plain(nickname: &str) -> bool {
    nickname.len() <= FILE_STEM_MAX && nickname.split('-').all(is_word) && !is_device(nickname)
}

/// Whether `part` is a run of `a` to `z` and `0` to `9`, of 1 character at least.
fn is_word(part: &str) -> bool {
    let plain = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    !part.is_empty() && part.bytes().all(plain)
}

/// Whether Windows keeps `name` for a device.
fn is_device(name: &str) -> bool {
    let port = name
        .strip_prefix("com")
        .or_else(|| name.strip_prefix("lpt"));
    matches!(name, "con" | "prn" | "aux" | "nul")
        || port.is_some_and(|number| number.len() == 1 && number.as_bytes()[0].is_ascii_digit())
}

/// The words of `nickname` that ASCII letters and digits make, in lowercase, joined by `-` and cut
/// to [`READABLE_MAX`]. Only ASCII is folded, so no locale and no Unicode version changes it.
fn readable(nickname: &str) -> String {
    let parts = nickname.split(|scalar: char| !scalar.is_ascii_alphanumeric());
    let words: Vec<&str> = parts.filter(|word| !word.is_empty()).collect();
    let mut readable = words.join("-");
    readable.make_ascii_lowercase();
    readable.truncate(READABLE_MAX);
    readable.truncate(readable.trim_end_matches('-').len());
    readable
}

/// The first 10 bytes of the SHA-256 of `domain`, a zero byte and `input`, as 2 groups of 40 bits.
fn hash_groups(domain: &[u8], input: &str) -> [[u8; 5]; 2] {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update([0]);
    hasher.update(input);
    let digest = hasher.finalize();
    let mut groups = [[0u8; 5]; 2];
    groups[0].copy_from_slice(&digest[..5]);
    groups[1].copy_from_slice(&digest[5..10]);
    groups
}

/// The 8 base32 characters of 40 bits.
fn base32(group: [u8; 5]) -> String {
    base32_bytes(group).into_iter().map(char::from).collect()
}

/// The characters of [`base32`] as ASCII bytes.
fn base32_bytes(group: [u8; 5]) -> [u8; 8] {
    let mut bits: u64 = 0;
    for byte in group {
        bits = (bits << 8) | u64::from(byte);
    }
    let mut characters = [0u8; 8];
    for character in characters.iter_mut().rev() {
        *character = BASE32[usize::from(bits.to_le_bytes()[0] & 31)];
        bits >>= 5;
    }
    characters
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests;
