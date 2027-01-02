//! [`DiskStore`]: the backend that owns its chunks.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::iter::Enumerate;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::{fs, future, process, slice};

use crate::bind::Bind;
use crate::row_codec::{decode_map, encode_map};
use crate::{ChunkError, binds_codec};

use crate::{
    ChunkHash, ChunkMap, ChunkSource, ChunkStore, Coverage, FileId, Live, PassLedger, Root,
    chunk_hash,
};

use std::error;
use std::io::ErrorKind;
/// Wraps a backend's error as a store failure. The step is built only when the
/// call fails, so a `format!` in it costs nothing on the success path.
pub(super) fn store<E, S>(step: impl FnOnce() -> S) -> impl FnOnce(E) -> ChunkError
where
    E: Into<Box<dyn error::Error + Send + Sync>>,
    S: Into<String>,
{
    move |source| ChunkError::Store {
        step: step().into(),
        source: source.into(),
    }
}

/// The end of the name of a temp file that [`write_atomic`] makes: a hidden name that no chunk, map or table has.
const TEMP_SUFFIX: &str = ".tmp";

/// The binds of the store, and how many times they changed: the count names the table that a flush writes.
#[derive(Debug, Default)]
struct BindTable {
    binds: HashMap<String, Bind>,
    version: u64,
}

impl BindTable {
    /// The text of the table, one line for each bind, in the order of the keys: a `HashMap`
    /// iterates in an order of its own, and two stores with the same bindings would write two files.
    fn text(&self) -> String {
        let mut rows: Vec<(&String, &Bind)> = self.binds.iter().collect();
        rows.sort_unstable_by(|left, right| left.0.cmp(right.0));
        let mut text = String::new();
        for (key, bind) in rows {
            text.push_str(&bind.line(key));
            text.push('\n');
        }
        text
    }
}

/// Whether `name` is the name of a temp file of [`write_atomic`].
fn is_temp_name(name: &OsStr) -> bool {
    let Some(text) = name.to_str() else {
        return false;
    };
    text.starts_with('.') && text.ends_with(TEMP_SUFFIX)
}

/// Remove the temp files that a write left when a crash cut it: in the root, in `maps`, and in each shard of `chunks`. A
/// store has one owner at a time, so no write of another is in flight when it opens.
fn remove_temp_files(root: &Path) {
    let mut directories = vec![root.to_path_buf(), root.join("maps")];
    if let Ok(shards) = fs::read_dir(root.join("chunks")) {
        for shard in shards.flatten() {
            directories.push(shard.path());
        }
    }
    for directory in directories {
        let Ok(entries) = fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if is_temp_name(&name) {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

/// The count of writes so far, which names the temp file of each.
static NEXT_WRITE: AtomicU64 = AtomicU64::new(0);

/// Write `bytes` to `path` so a reader sees all of it or none of it.
///
/// Temp file, flush, rename. Rename is atomic within a filesystem, so a crash
/// leaves either the old content or the new, never a torn chunk under a name
/// that claims to address it.
fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), ChunkError> {
    use std::io::Write as _;
    let parent = path
        .parent()
        .ok_or_else(|| ChunkError::Malformed("a chunk path has a parent".to_owned()))?;
    fs::create_dir_all(parent).map_err(store(|| format!("creating {}", parent.display())))?;
    let stem: &str = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("chunk");
    // A name of its own for each write: two writes of one path must not share a temp file, or one truncates what the
    // other is writing and renames it short, or finds its temp file renamed away.
    let write = NEXT_WRITE.fetch_add(1, Ordering::Relaxed);
    let temp: PathBuf = parent.join(format!(".{stem}.{}.{write}{TEMP_SUFFIX}", process::id()));
    let written = (|| {
        let mut handle =
            fs::File::create(&temp).map_err(store(|| format!("creating {}", temp.display())))?;
        handle.write_all(bytes).map_err(store(|| "write a chunk"))?;
        handle.sync_all().map_err(store(|| "sync a chunk"))?;
        fs::rename(&temp, path).map_err(store(|| format!("renaming into {}", path.display())))
    })();
    if written.is_err() {
        let _ = fs::remove_file(&temp);
    }
    written
}

/// A store that keeps chunks under one directory.
///
/// Layout:
///
/// ```text
/// <root>/
///   chunks/<first-two-hex>/<full-hex>    one file per chunk
///   maps/<root-hex>                      a leaf row
///   binds.tsv                            key -> (size, mtime, root)
/// ```
///
/// Chunks are sharded by their first byte because a flat directory of hundreds
/// of thousands of entries is slow to enumerate on every filesystem that
/// matters.
#[derive(Debug)]
pub struct DiskStore {
    root: PathBuf,
    binds: Mutex<BindTable>,
    /// The version of the table that the file holds. A flush takes it, so tables reach the file in the order of their versions
    /// and no reader of a bind waits for the disk.
    flushed: Mutex<u64>,
    /// The chunks taken while a reclamation pass was open.
    ledger: PassLedger,
    /// A put writes a chunk under its read side, and the sweep checks and deletes a chunk under its write side. A put that
    /// noted its chunk and has not written it yet either wrote before the check (the check sees the note) or writes after
    /// the delete, so a rewrite of a chunk on disk that no root marks is never deleted after the put returned.
    chunk_gate: RwLock<()>,
}

impl DiskStore {
    /// Open or create a store under `root`.
    ///
    /// A root has one owner at a time: the temp files of a crashed write are removed here, so a second store on the same root
    /// would remove the temp file of a write in flight (an error at its rename, never a torn chunk). The engine gives that owner:
    /// the root is the folder of one node (mesh and nickname), whose daemon lock admits one live run, and the run clears the
    /// folder before it opens the store.
    ///
    /// # Errors
    /// [`ChunkError::Store`] when the directories cannot be created or the binds file
    /// cannot be read.
    pub fn open(root: impl AsRef<Path>) -> Result<Self, ChunkError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(root.join("chunks")).map_err(store(|| {
            format!("creating {}", root.join("chunks").display())
        }))?;
        fs::create_dir_all(root.join("maps")).map_err(store(|| {
            format!("creating {}", root.join("maps").display())
        }))?;
        remove_temp_files(&root);
        let binds = load_binds(&root.join("binds.tsv"));
        Ok(Self {
            root,
            binds: Mutex::new(BindTable { binds, version: 0 }),
            flushed: Mutex::new(0),
            ledger: PassLedger::default(),
            chunk_gate: RwLock::new(()),
        })
    }

    pub(super) fn chunk_path(&self, hash: ChunkHash) -> PathBuf {
        let hex = hash.to_hex();
        self.root.join("chunks").join(&hex[..2]).join(&hex)
    }

    pub(super) fn map_path(&self, root: Root) -> PathBuf {
        self.root.join("maps").join(root.to_hex())
    }

    /// Every chunk currently on disk.
    ///
    /// Walks the shard directories. Only the sweep needs this, which is why
    /// nothing keeps an in-memory index that could drift from the truth.
    fn stored_chunks(&self) -> Vec<ChunkHash> {
        let mut found = Vec::new();
        let chunks = self.root.join("chunks");
        let Ok(shards) = fs::read_dir(&chunks) else {
            return found;
        };
        for shard in shards.flatten() {
            let Ok(entries) = fs::read_dir(shard.path()) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                // Skip the temp files `write_atomic` leaves if it is interrupted.
                let hash: Result<ChunkHash, ChunkError> = name.parse();
                if let Ok(hash) = hash {
                    found.push(hash);
                }
            }
        }
        found
    }
}

fn load_binds(path: &Path) -> HashMap<String, Bind> {
    let mut binds = HashMap::new();
    let Ok(text) = fs::read_to_string(path) else {
        return binds;
    };
    for line in text.lines() {
        // A malformed row costs that row, not the whole table: losing one
        // binding means re-hashing one file, losing the table means re-hashing
        // the tree.
        if let Some((file, root)) = binds_codec::parse_bind_line(line) {
            binds.insert(file.key.clone(), Bind::of(&file, root));
        }
    }
    binds
}

impl DiskStore {
    fn get_now(&self, hash: ChunkHash) -> Result<Option<Vec<u8>>, ChunkError> {
        match fs::read(self.chunk_path(hash)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).map_err(store(|| "reading a chunk")),
        }
    }

    fn has_now(&self, hash: ChunkHash) -> bool {
        self.chunk_path(hash).is_file()
    }

    fn map_now(&self, root: Root) -> Result<Option<ChunkMap>, ChunkError> {
        match fs::read(self.map_path(root)) {
            Ok(bytes) => Ok(Some(decode_map(&bytes)?)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).map_err(store(|| "reading a chunk map")),
        }
    }

    fn coverage_now(&self, root: Root) -> Result<Coverage, ChunkError> {
        let Some(map) = self.map_now(root)? else {
            return Ok(Coverage::empty(0));
        };
        // One `stat` per chunk. Derived rather than cached on purpose: an index
        // of what we hold is a second source of truth, and the moment it drifts
        // this peer starts advertising bytes it cannot serve.
        let mut coverage = Coverage::empty(map.len());
        let indexed_leaves: Enumerate<slice::Iter<'_, ChunkHash>> = map.leaves().iter().enumerate();
        for (index, leaf) in indexed_leaves {
            if self.chunk_path(*leaf).is_file() {
                coverage.insert(index);
            }
        }
        Ok(coverage)
    }

    fn bind_now(&self, file: &FileId) -> Result<Option<Root>, ChunkError> {
        let binds = self
            .binds
            .lock()
            .map_err(|_| ChunkError::Poisoned("bind"))?;
        Ok(binds
            .binds
            .get(&file.key)
            .and_then(|bind| bind.root_for(file)))
    }

    fn put_now(&self, hash: ChunkHash, bytes: &[u8]) -> Result<(), ChunkError> {
        let actual = chunk_hash(bytes);
        if actual != hash {
            return Err(ChunkError::Malformed(format!(
                "these bytes address {actual}, not {hash}"
            )));
        }
        let _gate = self
            .chunk_gate
            .read()
            .map_err(|_| ChunkError::Poisoned("chunk"))?;
        write_atomic(&self.chunk_path(hash), bytes)
    }

    fn put_map_now(&self, map: &ChunkMap) -> Result<(), ChunkError> {
        write_atomic(&self.map_path(map.root()), &encode_map(map))
    }

    fn drop_map_now(&self, root: Root) -> Result<(), ChunkError> {
        match fs::remove_file(self.map_path(root)) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                Err(store(|| format!("dropping the map of {}", root.to_hex()))(
                    error,
                ))
            }
            _ => Ok(()),
        }
    }

    fn set_bind_now(&self, file: &FileId, root: Root) -> Result<(), ChunkError> {
        // The table is copied to text under the lock of the binds, which a reader holds for no longer. The disk is written
        // under the lock of the flush, in the order of the versions: a table that a later bind has written already holds
        // this bind too, so it is not written again, and the file never goes back to an older table.
        let (text, version) = {
            let mut table = self
                .binds
                .lock()
                .map_err(|_| ChunkError::Poisoned("bind"))?;
            table.binds.insert(file.key.clone(), Bind::of(file, root));
            table.version += 1;
            (table.text(), table.version)
        };
        let mut flushed = self
            .flushed
            .lock()
            .map_err(|_| ChunkError::Poisoned("bind flush"))?;
        if *flushed >= version {
            return Ok(());
        }
        write_atomic(&self.root.join("binds.tsv"), text.as_bytes())?;
        *flushed = version;
        Ok(())
    }

    fn sweep_except_now(&self, live: &Live) -> Result<u64, ChunkError> {
        let mut dropped = 0u64;
        for hash in self.stored_chunks() {
            if self.delete_unless_kept(hash, || live.contains(&hash))? {
                dropped += 1;
            }
        }
        Ok(dropped)
    }

    /// Delete the chunk `hash` unless `kept` says that the sweep keeps it. The check and the delete are one step against a put
    /// (see `chunk_gate`). Returns whether the chunk was deleted.
    fn delete_unless_kept(
        &self,
        hash: ChunkHash,
        kept: impl FnOnce() -> bool,
    ) -> Result<bool, ChunkError> {
        let _gate = self
            .chunk_gate
            .write()
            .map_err(|_| ChunkError::Poisoned("chunk"))?;
        if kept() {
            return Ok(false);
        }
        Ok(fs::remove_file(self.chunk_path(hash)).is_ok())
    }

    fn clear_now(&self, hashes: &[ChunkHash]) {
        for hash in hashes {
            // Absent is fine: eviction races a sweep, and both removing the same
            // chunk is ordinary rather than an error.
            let _ = fs::remove_file(self.chunk_path(*hash));
        }
    }
}

impl ChunkSource for DiskStore {
    fn get(&self, hash: ChunkHash) -> impl Future<Output = Result<Option<Vec<u8>>, ChunkError>> {
        future::ready(self.get_now(hash))
    }

    fn has(&self, hash: ChunkHash) -> impl Future<Output = Result<bool, ChunkError>> {
        future::ready(Ok(self.has_now(hash)))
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

impl ChunkStore for DiskStore {
    fn ledger(&self) -> &PassLedger {
        &self.ledger
    }

    fn put_chunk(
        &self,
        hash: ChunkHash,
        bytes: &[u8],
    ) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.put_now(hash, bytes))
    }

    fn drop_map(&self, root: Root) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.drop_map_now(root))
    }

    fn put_map(&self, map: &ChunkMap) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.put_map_now(map))
    }

    fn set_bind(&self, file: &FileId, root: Root) -> impl Future<Output = Result<(), ChunkError>> {
        future::ready(self.set_bind_now(file, root))
    }

    fn sweep_except(&self, live: &Live) -> impl Future<Output = Result<u64, ChunkError>> {
        future::ready(self.sweep_except_now(live))
    }

    fn clear(&self, hashes: &[ChunkHash]) -> impl Future<Output = Result<(), ChunkError>> {
        self.clear_now(hashes);
        future::ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::task::{Context, Poll, Waker};
    use std::{env, fs, pin, process, thread};

    use super::{DiskStore, load_binds};
    use crate::{ChunkSource, ChunkStore, FileId, Root, chunk_hash};

    /// A directory of its own for one test.
    fn scratch(tag: &str) -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = env::temp_dir().join(format!(
            "habilis-network-chunks-{tag}-{}-{number}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// A chunk whose bytes depend on `seed`, long enough that a write is several system calls.
    fn chunk(seed: u8) -> Vec<u8> {
        let mut bytes: Vec<u8> = Vec::new();
        for at in 0..(1u32 << 17) {
            let byte = u8::try_from(at % 251).unwrap_or(0);
            bytes.push(byte.wrapping_mul(seed | 1));
        }
        bytes
    }

    /// Run one body whose futures are all ready: the disk store does its work when the call is made.
    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin::pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("a disk store future parked"),
        }
    }

    /// What the writer of the race below reports to the check of the sweep, which waits for the first one.
    #[derive(Debug, PartialEq, Eq)]
    enum Report {
        /// The put noted its chunk, and the gate is held against it: it waits for the delete.
        Waits,
        /// The put noted its chunk, and the gate was free: it wrote the chunk.
        Wrote,
    }

    /// A put that rewrites a chunk that is on disk and in no marked root, while the sweep stands between its check and its
    /// delete, must not lose the chunk: the put noted it and returned, so the sweep may not delete it. Without the gate the put
    /// renames the chunk in at that moment and the delete removes the new file. The writer is the put of the trait, by hand
    /// (note, then write), and it reports, with no clock: `Waits` when the gate is held against it (it would block), `Wrote` when
    /// the gate was free and it wrote at once. The check waits for that report, so the sweep deletes only after the put reached
    /// its write, in both outcomes.
    #[test]
    fn a_chunk_rewritten_between_the_check_and_the_delete_of_the_sweep_is_still_there() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = scratch("rewrite-race");
        let store = DiskStore::open(&dir).expect("a store opens");
        let bytes = chunk(9);
        let hash = chunk_hash(&bytes);
        block_on(store.put_chunk(hash, &bytes)).expect("the chunk is on disk before the pass");
        let pass = store.start_marking();
        let (report, reported): (Sender<Report>, Receiver<Report>) = mpsc::channel();

        let returned = thread::scope(|scope| {
            let mut writer = None;
            let deleted: bool = store
                .delete_unless_kept(hash, || {
                    // The check says the chunk is garbage: no pass noted it yet.
                    writer = Some(scope.spawn(|| {
                        store.ledger().note(hash);
                        let gate_is_held = store.chunk_gate.try_read().is_err();
                        report
                            .send(if gate_is_held {
                                Report::Waits
                            } else {
                                Report::Wrote
                            })
                            .expect("the check waits for the report");
                        block_on(store.put_chunk(hash, &bytes)).is_ok()
                    }));
                    let first = reported.recv().expect("the writer reports");
                    // The gate is held by this step, so the put waits. With no gate the put was free to write.
                    assert_eq!(
                        first,
                        Report::Waits,
                        "the put was not held back by the sweep"
                    );
                    false
                })
                .expect("the step");
            assert!(deleted, "the check let the delete go on");
            let writer = writer.expect("the writer ran");
            writer.join().expect("the writer finished")
        });

        assert!(returned, "the put returned an error");
        assert!(
            block_on(store.has(hash)).expect("has"),
            "a chunk whose put returned after the check was deleted by the sweep"
        );
        drop(pass);
        fs::remove_dir_all(&dir).expect("the scratch directory goes");
    }

    /// A write that a crash interrupted leaves its temp file. Nothing else names it, so the store removes it when it opens, and
    /// keeps every file that is not a temp file.
    #[test]
    fn opening_a_store_removes_the_temp_files_that_a_crash_left() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = scratch("stale-temp");
        let store = DiskStore::open(&dir).expect("a store opens");
        let bytes = chunk(5);
        let hash = chunk_hash(&bytes);
        store.put_now(hash, &bytes).expect("a put");
        let hex = hash.to_hex();
        let shard = dir.join("chunks").join(&hex[..2]);
        let in_shard = shard.join(format!(".{hex}.99.7.tmp"));
        let in_maps = dir.join("maps").join(".map.99.8.tmp");
        let in_root = dir.join(".binds.tsv.99.9.tmp");
        let leftovers = [in_shard, in_maps, in_root];
        for leftover in &leftovers {
            fs::write(leftover, b"torn").expect("a leftover is written");
        }
        drop(store);

        let reopened = DiskStore::open(&dir).expect("a store reopens");
        let mut remaining: Vec<bool> = Vec::new();
        for leftover in &leftovers {
            remaining.push(leftover.exists());
        }
        let kept = reopened.get_now(hash).expect("a read");
        let _ = fs::remove_dir_all(&dir);

        assert_eq!(
            remaining,
            [false, false, false],
            "a temp file of a crashed write is still there"
        );
        assert_eq!(kept, Some(bytes), "a chunk was removed with the temp files");
    }

    /// Several threads put one chunk while another reads it: a reader sees the whole chunk or none, never a short file
    /// under the name that claims to address it.
    /// The table is written in the order of its keys, so two stores with the same bindings write the same file. A `HashMap` iterates in an order of its
    /// own, which differs from one map to the next.
    #[test]
    fn the_binds_file_lists_its_bindings_in_the_order_of_their_keys() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = scratch("binds-order");
        let store = DiskStore::open(&dir).expect("opens");
        for number in (0..20).rev() {
            let file = FileId::new(format!("file-{number:02}"), 10, 20);
            store
                .set_bind_now(&file, Root::from_bytes([9; 32]))
                .expect("a bind");
        }

        let text = fs::read_to_string(dir.join("binds.tsv")).expect("the table is written");

        let mut keys: Vec<&str> = Vec::new();
        for row in text.lines() {
            keys.push(row.split('\t').next().unwrap_or(""));
        }
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted, "the rows are in the order of their keys");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_puts_of_one_chunk_never_leave_a_torn_file_under_its_hash() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = scratch("torn");
        let store = DiskStore::open(&dir).expect("a store opens");
        let bytes = chunk(3);
        let hash = chunk_hash(&bytes);
        let done = AtomicBool::new(false);
        let torn = AtomicUsize::new(0);
        let failed = AtomicUsize::new(0);

        thread::scope(|scope| {
            let readers: Vec<_> = (0..2)
                .map(|_| {
                    scope.spawn(|| {
                        while !done.load(Ordering::Relaxed) {
                            let read = store.get_now(hash).expect("a read");
                            if read.is_some_and(|read| chunk_hash(&read) != hash) {
                                torn.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    })
                })
                .collect();
            let writers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        for _ in 0..12 {
                            if store.put_now(hash, &bytes).is_err() {
                                failed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    })
                })
                .collect();
            for writer in writers {
                writer.join().expect("a writer ends");
            }
            done.store(true, Ordering::Relaxed);
            for reader in readers {
                reader.join().expect("a reader ends");
            }
        });
        let _ = fs::remove_dir_all(&dir);

        assert_eq!(
            failed.load(Ordering::Relaxed),
            0,
            "a put of a chunk that is stored already failed"
        );
        assert_eq!(
            torn.load(Ordering::Relaxed),
            0,
            "a reader saw bytes under a hash that they do not address"
        );
    }

    /// Several threads bind one file each: every bind is on disk when they are done, whatever the order of their flushes.
    #[test]
    fn concurrent_binds_are_all_on_disk_when_they_are_done() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = Root::from_bytes([9; 32]);
        for round in 0..60 {
            let dir = scratch("binds");
            let store = DiskStore::open(&dir).expect("a store opens");
            thread::scope(|scope| {
                for number in 0..8 {
                    let store = &store;
                    scope.spawn(move || {
                        let file = FileId::new(format!("file-{number}"), 10, 20);
                        store.set_bind_now(&file, root).expect("a bind");
                    });
                }
            });
            let on_disk = load_binds(&dir.join("binds.tsv"));
            let _ = fs::remove_dir_all(&dir);
            assert_eq!(
                on_disk.len(),
                8,
                "round {round}: a bind was lost from binds.tsv: {} of 8",
                on_disk.len()
            );
        }
    }
}
