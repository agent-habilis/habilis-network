//! [`DiskOrigin`]: the backend that borrows the user's files where they sit.

use std::collections::HashMap;
use std::io::{Read as _, SeekFrom};
use std::iter::Enumerate;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::{fs, future, io, slice};

use super::disk_store::store;
use crate::ChunkError;
use crate::bind::Bind;

use crate::{
    CHUNK_BYTES, CHUNK_BYTES_USIZE, ChunkHash, ChunkMap, ChunkMapBuilder, ChunkSource, Coverage,
    FileId, Root, chunk_hash,
};

use std::time;

/// The leaf row of what `reader` gives, read once, one chunk at a time.
///
/// A chunk shorter than [`CHUNK_BYTES`] ends the read: it is the end of the file when it was
/// read. A file that grows after that point gives more bytes to a next read, and a chunk after a
/// short one would make `ChunkMapBuilder::push` panic. The row is then of the file as it was
/// read: the caller compares its size with the size the file was described with, and a later
/// serve refuses a file whose size changed.
fn leaf_map(reader: &mut impl io::Read) -> Result<ChunkMap, ChunkError> {
    let mut builder = ChunkMapBuilder::new();
    let mut buffer = vec![0u8; CHUNK_BYTES_USIZE];
    loop {
        let mut filled = 0usize;
        // `read` may return short without being at EOF, and a short read
        // treated as a chunk boundary would produce addresses nobody else
        // computes. Fill the buffer before hashing.
        while filled < buffer.len() {
            // An interrupted read is retried, as `read_exact` does: it is not an error of the file.
            let read = match reader.read(&mut buffer[filled..]) {
                Ok(read) => read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(store(|| "read a file for hashing")(error)),
            };
            if read == 0 {
                break;
            }
            filled += read;
        }
        if filled == 0 {
            break;
        }
        builder.push(&buffer[..filled]);
        if filled < buffer.len() {
            break;
        }
    }
    Ok(builder.finish())
}

/// What a write to a file changes in its stat: its size and its modification time.
///
/// Not the change time: a rename over the path during the read unlinks the file that is read,
/// which moves its change time though its bytes stay the same.
#[derive(Debug, PartialEq, Eq)]
struct Version {
    len: u64,
    modified: Option<time::SystemTime>,
}

impl Version {
    fn of(meta: &fs::Metadata) -> Self {
        Self {
            len: meta.len(),
            modified: meta.modified().ok(),
        }
    }
}

/// The leaf row of what `reader` gives, refused when the file changed while it was read.
///
/// A rewrite during the read gives a row that mixes the two versions: its root names neither, so
/// it can never be served, and its coverage still says complete. The size check of the caller does
/// not see a rewrite of the same size, so the stat of the file is taken before and after the
/// read, by `stat`, and the row is kept only when the two are the same.
fn leaf_map_of_one_version<Reader: io::Read>(
    reader: &mut Reader,
    stat: impl Fn(&Reader) -> io::Result<fs::Metadata>,
    path: &Path,
) -> Result<ChunkMap, ChunkError> {
    let version = |source: &Reader| {
        stat(source)
            .map(|meta| Version::of(&meta))
            .map_err(store(|| format!("stat {}", path.display())))
    };
    let before = version(reader)?;
    let map = leaf_map(reader)?;
    if version(reader)? != before {
        return Err(ChunkError::Malformed(format!(
            "{} changed while being read",
            path.display()
        )));
    }
    Ok(map)
}

/// One file this origin serves, where it sits.
#[derive(Debug, Clone)]
struct Borrowed {
    path: PathBuf,
    file: FileId,
    map: ChunkMap,
}

/// A source that serves the user's own files in place, copying nothing.
///
/// This is what makes `serve ~/Movies` a `stat` walk. Addresses are computed
/// **lazily, per file, on first interest** — [`DiskOrigin::adopt`] reads one file
/// once and keeps its row — so publishing a tree costs nothing until somebody
/// actually asks for something in it.
///
/// # Examples
///
/// A disk origin serves the chunks of files on disk, and it forgets a file it no longer serves. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network_chunks::{ChunkError, DiskOrigin, FileId};
///
/// # fn demo(file: &FileId) -> Result<(), ChunkError> {
/// let origin = DiskOrigin::new();
/// let root = origin.adopt(file, "/path/to/a.txt")?;
/// origin.forget(root)?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Default)]
pub struct DiskOrigin {
    // a read takes the row of a file out of the table to use it without the lock, and the row holds the whole chunk map
    files: Mutex<HashMap<Root, Arc<Borrowed>>>,
    /// The reverse index that lets a bare `hash` find bytes it does not own.
    ///
    /// Load-bearing, and the reason this is not an ordinary content-addressed
    /// store: a peer asks for a chunk by address alone, with no file and no
    /// offset, so the source must be able to get from an address back to a
    /// place on disk.
    locations: Mutex<HashMap<ChunkHash, Vec<(Root, usize)>>>,
    binds: Mutex<HashMap<String, Bind>>,
}

impl DiskOrigin {
    /// A source serving nothing yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Read `path` once, build its leaf row, and serve it from where it is.
    ///
    /// Streaming: peak memory is one chunk plus the row, whatever the file's
    /// size. Returns the root, which is also what a caller publishes.
    ///
    /// # Errors
    /// # Errors
    /// [`ChunkError::Store`] when the file cannot be read, or
    /// [`ChunkError::Malformed`] when it changed while it was read.
    pub fn adopt(&self, file: &FileId, path: impl AsRef<Path>) -> Result<Root, ChunkError> {
        let path = path.as_ref().to_path_buf();
        let mut handle =
            fs::File::open(&path).map_err(store(|| format!("opening {}", path.display())))?;
        let map = leaf_map_of_one_version(&mut handle, fs::File::metadata, &path)?;
        if map.size() != file.size {
            return Err(ChunkError::Malformed(format!(
                "{} is {} bytes but was described as {}; it changed while being read",
                path.display(),
                map.size(),
                file.size
            )));
        }
        let root = map.root();
        {
            let mut locations = self
                .locations
                .lock()
                .map_err(|_| ChunkError::Poisoned("location"))?;
            let indexed_leaves: Enumerate<slice::Iter<'_, ChunkHash>> =
                map.leaves().iter().enumerate();
            for (index, leaf) in indexed_leaves {
                // Two files that share a chunk both own it, in the order they were
                // adopted: the chunk is served from the first that is still current.
                add_owner(locations.entry(*leaf).or_default(), root, index);
            }
        }
        self.files
            .lock()
            .map_err(|_| ChunkError::Poisoned("file"))?
            .insert(
                root,
                // the table and each read in flight hold the row
                Arc::new(Borrowed {
                    path,
                    file: file.clone(),
                    map,
                }),
            );
        self.binds
            .lock()
            .map_err(|_| ChunkError::Poisoned("bind"))?
            .insert(file.key.clone(), Bind::of(file, root));
        Ok(root)
    }

    /// Stop serving `root`, dropping its row and every address that pointed
    /// into it. Called when the file underneath changed.
    ///
    /// # Errors
    /// # Errors
    /// [`ChunkError::Store`] when the forget cannot be written, or
    /// [`ChunkError::Poisoned`] when a lock was poisoned.
    pub fn forget(&self, root: Root) -> Result<(), ChunkError> {
        self.files
            .lock()
            .map_err(|_| ChunkError::Poisoned("file"))?
            .remove(&root);
        self.locations
            .lock()
            .map_err(|_| ChunkError::Poisoned("location"))?
            .retain(|_, owners| {
                drop_owner(owners, &root);
                !owners.is_empty()
            });
        Ok(())
    }

    /// Whether the file behind `root` still matches the version we hashed.
    ///
    /// The version gate, applied on **every** read rather than at adopt time. A
    /// file an editor saved over is a different file, and answering for it under
    /// the old root is the silent corruption this exists to prevent.
    fn still_current(borrowed: &Borrowed) -> bool {
        let Ok(meta) = fs::metadata(&borrowed.path) else {
            return false;
        };
        let modified = meta.modified().ok();
        let since = modified.and_then(|time| time.duration_since(time::UNIX_EPOCH).ok());
        let mtime: i64 = since
            .and_then(|elapsed| i64::try_from(elapsed.as_secs()).ok())
            .unwrap_or(0);
        // The recorded mtime is what the caller supplied at adopt time, which
        // may be 0 for "unknown"; size alone still catches the common case.
        meta.len() == borrowed.file.size
            && (borrowed.file.mtime == 0 || mtime == borrowed.file.mtime)
    }

    // the row is shared with the table, so a read does not copy the chunk map
    fn borrowed(&self, root: Root) -> Result<Option<Arc<Borrowed>>, ChunkError> {
        Ok(self
            .files
            .lock()
            .map_err(|_| ChunkError::Poisoned("file"))?
            .get(&root)
            .map(Arc::clone))
    }
}

impl DiskOrigin {
    fn get_now(&self, hash: ChunkHash) -> Result<Option<Vec<u8>>, ChunkError> {
        let owners: Vec<(Root, usize)> = {
            let locations = self
                .locations
                .lock()
                .map_err(|_| ChunkError::Poisoned("location"))?;
            locations.get(&hash).cloned().unwrap_or_default()
        };
        // The first owner whose file still holds the chunk. An owner that is forgotten, has changed, or
        // gives other bytes is passed over, not the end of the search: a chunk that two files share is
        // still held by the other.
        first_current(&owners, |root, index| {
            let Some(borrowed) = self.borrowed(*root)? else {
                return Ok(None);
            };
            // Unbound: the bytes this address named are gone. The caller will find the chunk
            // elsewhere or re-fetch the row.
            if !Self::still_current(&borrowed) {
                return Ok(None);
            }
            read_chunk(&borrowed.path, borrowed.map.range_of(index), hash)
        })
    }

    fn has_now(&self, hash: ChunkHash) -> Result<bool, ChunkError> {
        Ok(self.get_now(hash)?.is_some())
    }

    fn map_now(&self, root: Root) -> Result<Option<ChunkMap>, ChunkError> {
        Ok(self.borrowed(root)?.map(|borrowed| borrowed.map.clone()))
    }

    fn coverage_now(&self, root: Root) -> Result<Coverage, ChunkError> {
        let Some(borrowed) = self.borrowed(root)? else {
            return Ok(Coverage::empty(0));
        };
        // All or nothing, and that is not a simplification: an origin either
        // still has the file it hashed, in which case it holds every chunk, or
        // the file moved and it holds none of them.
        if Self::still_current(&borrowed) {
            Ok(Coverage::complete(borrowed.map.len()))
        } else {
            Ok(Coverage::empty(borrowed.map.len()))
        }
    }

    fn bind_now(&self, file: &FileId) -> Result<Option<Root>, ChunkError> {
        let binds = self
            .binds
            .lock()
            .map_err(|_| ChunkError::Poisoned("bind"))?;
        Ok(binds.get(&file.key).and_then(|bind| bind.root_for(file)))
    }
}

impl ChunkSource for DiskOrigin {
    fn get(&self, hash: ChunkHash) -> impl Future<Output = Result<Option<Vec<u8>>, ChunkError>> {
        future::ready(self.get_now(hash))
    }

    fn has(&self, hash: ChunkHash) -> impl Future<Output = Result<bool, ChunkError>> {
        future::ready(self.has_now(hash))
    }

    fn map(&self, root: Root) -> impl Future<Output = Result<Option<ChunkMap>, ChunkError>> {
        future::ready(self.map_now(root))
    }

    fn coverage(&self, root: Root) -> impl Future<Output = Result<Coverage, ChunkError>> {
        future::ready(self.coverage_now(root))
    }

    fn bind(&self, file: &FileId) -> impl Future<Output = Result<Option<Root>, ChunkError>> {
        future::ready(self.bind_now(file))
    }
}

/// Record that file `owner` holds a chunk at `index`, after the owners that hold it already. An owner
/// is recorded once, at the first index that it holds the chunk at.
fn add_owner<Owner: Copy + PartialEq>(
    owners: &mut Vec<(Owner, usize)>,
    owner: Owner,
    index: usize,
) {
    if owners.iter().all(|(held, _)| *held != owner) {
        owners.push((owner, index));
    }
}

/// The bytes of the chunk `hash` at `range` of the file at `path`, re-hashed before they are given. `None` when
/// the file no longer gives them: it went or shrank after its stat, or its bytes changed under a stable stat.
fn read_chunk(
    path: &Path,
    range: Range<u64>,
    hash: ChunkHash,
) -> Result<Option<Vec<u8>>, ChunkError> {
    use std::io::Seek as _;
    let len = usize::try_from(range.end - range.start)
        .map_err(|_| ChunkError::Malformed("a chunk fits in memory".to_owned()))?;
    let mut handle = match fs::File::open(path) {
        Ok(handle) => handle,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(store(|| "open the file of a chunk")(error)),
    };
    handle
        .seek(SeekFrom::Start(range.start))
        .map_err(store(|| "seek in the file of a chunk"))?;
    let mut bytes = vec![0u8; len];
    match handle.read_exact(&mut bytes) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(store(|| "read a chunk from its file")(error)),
    }
    // Re-verify against the row before answering. Reading through to a file
    // we do not own means the bytes can move under us between the `stat`
    // and the read, and serving unverified bytes is how a peer becomes the
    // thing everyone else has to defend against.
    Ok((chunk_hash(&bytes) == hash).then_some(bytes))
}

/// Take `gone` out of the owners of a chunk, leaving every other owner as it was.
fn drop_owner<Owner: PartialEq>(owners: &mut Vec<(Owner, usize)>, gone: &Owner) {
    owners.retain(|(held, _)| held != gone);
}

/// What `resolve` finds at the first owner of a chunk where it finds anything, trying the owners in the
/// order they were recorded and passing over an owner that has nothing; an error stops the search.
fn first_current<Owner, Found, Failure>(
    owners: &[(Owner, usize)],
    mut resolve: impl FnMut(&Owner, usize) -> Result<Option<Found>, Failure>,
) -> Result<Option<Found>, Failure> {
    for (owner, index) in owners {
        if let Some(found) = resolve(owner, *index)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

#[cfg(kani)]
mod proofs;

/// The largest window a single read should ask an origin for.
///
/// Exposed so a caller sizing its own buffers agrees with the chunking without
/// restating the constant.
///
/// # Examples
///
/// The read window is never zero.
///
/// ```
/// use habilis_network_chunks::fs::max_read_window;
///
/// assert!(max_read_window() > 0);
/// ```
#[must_use]
pub fn max_read_window() -> u64 {
    CHUNK_BYTES
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::io::{Seek as _, SeekFrom, Write as _};
    use std::path::PathBuf;
    use std::{env, fs, io, process, time};

    use crate::{CHUNK_BYTES_USIZE, chunk_hash};

    /// A reader that gives its parts one `read` at a time, and an empty part as an end of file:
    /// a file that was read to its end and then grew.
    struct Growing {
        parts: VecDeque<Vec<u8>>,
    }

    impl io::Read for Growing {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if buffer.is_empty() {
                return Ok(0);
            }
            let Some(mut part) = self.parts.pop_front() else {
                return Ok(0);
            };
            let len = part.len().min(buffer.len());
            buffer[..len].copy_from_slice(&part[..len]);
            if len < part.len() {
                self.parts.push_front(part.split_off(len));
            }
            Ok(len)
        }
    }

    /// A reader that is interrupted once before each part it gives.
    struct Interrupted {
        inner: Growing,
        interrupt: bool,
    }

    impl io::Read for Interrupted {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            self.interrupt = !self.interrupt;
            if self.interrupt {
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            self.inner.read(buffer)
        }
    }

    /// An interrupted read is retried, not an error of the file: the row is the same as with no
    /// interruption.
    #[test]
    fn an_interrupted_read_is_retried() {
        let bytes = vec![4u8; 100];
        let mut reader = Interrupted {
            inner: Growing {
                parts: VecDeque::from([bytes, Vec::new()]),
            },
            interrupt: false,
        };

        let map = super::leaf_map(&mut reader).expect("the row of the file");

        assert_eq!(
            map.size(),
            100,
            "the row holds the bytes read after each interruption"
        );
    }

    /// A file that grows after a short chunk was read to its end gives a row of what it held at
    /// that end. The read stops at the short chunk, and the bytes that came after are not read:
    /// a chunk after a short one would panic the builder.
    #[test]
    fn a_file_that_grows_after_its_short_last_chunk_is_read_up_to_that_chunk() {
        let first = vec![1u8; CHUNK_BYTES_USIZE];
        let short = vec![2u8; 100];
        let grown = vec![3u8; 100];
        let mut reader = Growing {
            parts: VecDeque::from([first, short, Vec::new(), grown]),
        };

        let map = super::leaf_map(&mut reader).expect("the row of the file");

        assert_eq!(
            map.size(),
            u64::try_from(CHUNK_BYTES_USIZE + 100).expect("a small size"),
            "the row ends at the short chunk"
        );
        assert_eq!(map.leaves().len(), 2, "one full chunk and the short one");
    }

    /// A file that shrank or went after its stat gives no chunk, and that is a refusal, not a
    /// failure of the store: the caller finds the chunk elsewhere.
    #[test]
    fn a_file_that_shrank_or_went_after_its_stat_gives_no_chunk() {
        let folder = env::temp_dir().join(format!("habilis-network-chunks-read-{}", process::id()));
        fs::create_dir_all(&folder).expect("a temp folder");
        let short = folder.join("short.bin");
        fs::write(&short, [7u8; 10]).expect("write a short file");
        let hash = chunk_hash(&[7u8; 20]);

        let shrank = super::read_chunk(&short, 0..20, hash);
        let went = super::read_chunk(&folder.join("gone.bin"), 0..20, hash);
        let _ = fs::remove_dir_all(&folder);

        assert_eq!(
            shrank.expect("a refusal, not an error"),
            None,
            "a shrunk file has no chunk at the range"
        );
        assert_eq!(
            went.expect("a refusal, not an error"),
            None,
            "a file that went has no chunk"
        );
    }

    /// A file that a writer rewrites in place, at the same size, once its first chunk was read.
    struct RewrittenMidRead {
        file: fs::File,
        path: PathBuf,
        given: usize,
        rewrite: Option<Vec<u8>>,
    }

    impl io::Read for RewrittenMidRead {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.given >= CHUNK_BYTES_USIZE
                && let Some(bytes) = self.rewrite.take()
            {
                let mut writer = fs::OpenOptions::new().write(true).open(&self.path)?;
                writer.seek(SeekFrom::Start(0))?;
                writer.write_all(&bytes)?;
            }
            let read = self.file.read(buffer)?;
            self.given += read;
            Ok(read)
        }
    }

    /// A file that a writer replaces by a rename over its path, once its first chunk was read.
    struct RenamedOverMidRead {
        file: fs::File,
        path: PathBuf,
        given: usize,
        replacement: Option<Vec<u8>>,
    }

    impl io::Read for RenamedOverMidRead {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.given >= CHUNK_BYTES_USIZE
                && let Some(bytes) = self.replacement.take()
            {
                let staged = self.path.with_extension("staged");
                fs::write(&staged, &bytes)?;
                fs::rename(&staged, &self.path)?;
            }
            let read = self.file.read(buffer)?;
            self.given += read;
            Ok(read)
        }
    }

    /// A rename over the path during the read is not a change of the file that is read: the open
    /// handle keeps the old file, which is read whole, so its row is kept.
    #[test]
    fn a_rename_over_the_path_during_the_read_keeps_the_row_of_the_old_file() {
        let folder =
            env::temp_dir().join(format!("habilis-network-chunks-renamed-{}", process::id()));
        fs::create_dir_all(&folder).expect("a temp folder");
        let path = folder.join("renamed.bin");
        let first = vec![1u8; CHUNK_BYTES_USIZE * 2];
        fs::write(&path, &first).expect("write the first version");
        let mut reader = RenamedOverMidRead {
            file: fs::File::open(&path).expect("open the file"),
            path: path.clone(),
            given: 0,
            replacement: Some(vec![2u8; CHUNK_BYTES_USIZE * 2]),
        };

        let map =
            super::leaf_map_of_one_version(&mut reader, |reader| reader.file.metadata(), &path);
        let _ = fs::remove_dir_all(&folder);

        let leaves = map.expect("the row of the old file").leaves().to_vec();
        assert_eq!(
            leaves,
            vec![chunk_hash(&first[..CHUNK_BYTES_USIZE]); 2],
            "both chunks are of the old file"
        );
    }

    /// A rewrite of the same size during the read is refused: the row would mix the two versions,
    /// and its root would name neither.
    #[test]
    fn a_same_size_rewrite_during_the_read_is_refused() {
        let folder =
            env::temp_dir().join(format!("habilis-network-chunks-rewrite-{}", process::id()));
        fs::create_dir_all(&folder).expect("a temp folder");
        let path = folder.join("rewritten.bin");
        fs::write(&path, vec![1u8; CHUNK_BYTES_USIZE * 2]).expect("write the first version");
        // An old mtime, so that the rewrite moves it on a file system with coarse timestamps too.
        let old = time::UNIX_EPOCH + time::Duration::from_secs(1_000_000_000);
        let file = fs::File::open(&path).expect("open the file");
        let writer = fs::File::options()
            .write(true)
            .open(&path)
            .expect("open the file to write");
        writer.set_modified(old).expect("set an old mtime");
        let mut reader = RewrittenMidRead {
            file,
            path: path.clone(),
            given: 0,
            rewrite: Some(vec![2u8; CHUNK_BYTES_USIZE * 2]),
        };

        let map =
            super::leaf_map_of_one_version(&mut reader, |reader| reader.file.metadata(), &path);
        let _ = fs::remove_dir_all(&folder);

        assert!(
            matches!(map, Err(crate::ChunkError::Malformed(_))),
            "a row of two versions is refused, got {map:?}"
        );
    }
}
