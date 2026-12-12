use std::future::Future;

use habilis_network_chunks::{
    CHUNK_BYTES_USIZE, ChunkHash, ChunkMap, ChunkSource, ChunkStore, Coverage, DiskStore, FileId,
    InMemoryStore, Root, chunk_hash,
};

use std::{env, fs, path, process};
/// Bytes that differ per position and per seed, so a chunk lifted from one file
/// cannot accidentally equal a chunk from another — which would make the dedup
/// assertions pass for the wrong reason.
fn body(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|index| {
            u8::try_from(index % 251)
                .unwrap_or(0)
                .wrapping_mul(31)
                .wrapping_add(seed)
        })
        .collect()
}

/// Store one chunk of `bytes` as `map` describes it.
///
/// The four lines this replaces appear verbatim wherever a case needs a file to
/// be part-held, which is most of the coverage ones.
async fn store_chunk(store: &impl ChunkStore, map: &ChunkMap, bytes: &[u8], index: usize) {
    let range = map.range_of(index);
    let start = usize::try_from(range.start).expect("fits");
    let end = usize::try_from(range.end).expect("fits");
    let leaf = map.leaf(index).expect("in range");
    store.put(leaf, &bytes[start..end]).await.expect("put");
}

/// What a backend supplies beyond the traits.
///
/// One thing, and it is exactly what the traits keep opaque: **where a file
/// lives**. `InMemoryStore` accepts any key; a filesystem backend needs a path it can
/// open. A suite that hardcoded either would be testing one backend.
trait Harness {
    type Store: ChunkStore;
    fn store(&self) -> &Self::Store;
    /// A key this backend can actually use for a file called `name`.
    fn key(&self, name: &str) -> String;

    fn file(&self, name: &str, size: u64) -> FileId {
        FileId::new(self.key(name), size, 1_700_000_000)
    }
}

/// Run one async body on a plain executor.
///
/// Hand-rolled rather than `#[tokio::test]`: the traits' futures are `?Send`, so
/// binding this to a tokio runtime would bake in the one thing the crate must
/// stay free of — and `tests/isolation.rs` would fail the build for the
/// dev-dependency anyway.
fn block_on<F: Future>(future: F) -> F::Output {
    use std::task::{Context, Poll, Waker};

    let mut future = Box::pin(future);
    let mut context = Context::from_waker(Waker::noop());
    // Polled once, deliberately: every future here resolves without yielding. A
    // backend that introduces real async I/O will park, and should bring its own
    // driver rather than have this one silently spin.
    match future.as_mut().poll(&mut context) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("a conformance future parked; this suite has no reactor"),
    }
}

struct MemHarness(InMemoryStore);

impl Harness for MemHarness {
    type Store = InMemoryStore;
    fn store(&self) -> &InMemoryStore {
        &self.0
    }
    fn key(&self, name: &str) -> String {
        name.to_owned()
    }
}

// ---------------------------------------------------------------------------
// Storing and addressing
// ---------------------------------------------------------------------------

async fn round_trip(harness: &impl Harness) {
    let store = harness.store();
    let chunk = body(CHUNK_BYTES_USIZE, 1);
    let hash = chunk_hash(&chunk);

    assert!(!store.has(hash).await.expect("has"), "nothing stored yet");
    assert_eq!(
        store.get(hash).await.expect("get"),
        None,
        "an unknown chunk is absent from the store"
    );

    store.put(hash, &chunk).await.expect("put");
    assert!(
        store.has(hash).await.expect("has"),
        "the store reports the stored chunk as present"
    );
    assert_eq!(
        store.get(hash).await.expect("get"),
        Some(chunk),
        "the stored chunk reads back unchanged"
    );
}

/// The single most important rule in the crate: a chunk that does not address
/// what the caller claims is refused, **and nothing is written**. A peer that
/// lies must cost its own bandwidth and nothing of ours.
async fn a_lying_chunk_is_refused_and_stores_nothing(harness: &impl Harness) {
    let store = harness.store();
    let honest = body(1024, 2);
    let hash = chunk_hash(&honest);
    let lie = body(1024, 3);

    let refused = store.put(hash, &lie).await;
    assert!(
        refused.is_err(),
        "bytes addressing something else must fail"
    );
    assert!(
        !store.has(hash).await.expect("has"),
        "a refused put must leave no record"
    );
    assert_eq!(
        store.get(hash).await.expect("get"),
        None,
        "a chunk that was never stored is absent"
    );
    // And the honest bytes still work afterwards, so the refusal poisoned
    // nothing.
    store.put(hash, &honest).await.expect("put");
    assert_eq!(
        store.get(hash).await.expect("get"),
        Some(honest),
        "the honest chunk reads back after the bad one was refused"
    );
}

/// An unknown address is "not held", not a failure. A peer asking for something
/// we never had is ordinary traffic.
async fn an_unknown_chunk_is_absent_not_an_error(harness: &impl Harness) {
    let store = harness.store();
    let hash = chunk_hash(b"never stored");
    assert_eq!(
        store.get(hash).await.expect("get"),
        None,
        "the chunk is gone after it was removed"
    );
    assert!(
        !store.has(hash).await.expect("has"),
        "the removed chunk is no longer present"
    );
}

async fn an_empty_chunk_is_storable(harness: &impl Harness) {
    let store = harness.store();
    let hash = chunk_hash(b"");
    store.put(hash, b"").await.expect("put");
    assert_eq!(
        store.get(hash).await.expect("get"),
        Some(Vec::new()),
        "an empty chunk is stored and reads back as empty"
    );
}

// ---------------------------------------------------------------------------
// Maps and coverage
// ---------------------------------------------------------------------------

async fn maps_round_trip(harness: &impl Harness) {
    let store = harness.store();
    let map = ChunkMap::build(&body(CHUNK_BYTES_USIZE * 2 + 7, 4));
    assert_eq!(
        store.map(map.root()).await.expect("map"),
        None,
        "an unknown map is absent from the store"
    );
    store.put_map(&map).await.expect("put_map");
    assert_eq!(
        store.map(map.root()).await.expect("map"),
        Some(map),
        "the stored map reads back unchanged"
    );
}

async fn a_dropped_map_is_absent_and_a_sweep_still_frees_its_chunks(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(1024, 13);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    store
        .put(map.leaf(0).expect("one"), &bytes)
        .await
        .expect("put");

    store.drop_map(map.root()).await.expect("drop_map");
    assert_eq!(
        store.map(map.root()).await.expect("map"),
        None,
        "a dropped map is absent from the store"
    );
    assert!(
        store.has(map.leaf(0).expect("one")).await.expect("has"),
        "dropping a map must keep its chunks until a sweep"
    );
    store
        .drop_map(map.root())
        .await
        .expect("a second drop of the same root is not an error");

    store.start_marking().await.expect("start");
    let dropped = store.sweep().await.expect("sweep");
    assert_eq!(
        dropped, 1,
        "a sweep with no mark frees the chunk of the dropped map"
    );
}

async fn an_unknown_root_covers_nothing(harness: &impl Harness) {
    let store = harness.store();
    let map = ChunkMap::build(&body(4096, 5));
    let coverage = store.coverage(map.root()).await.expect("coverage");
    assert_eq!(
        coverage.len(),
        0,
        "a new coverage holds no chunks by length"
    );
    assert_eq!(
        coverage.count(),
        0,
        "a new coverage holds no chunks by count"
    );
}

/// The batched question must answer exactly what the single one does.
///
/// A backend is free to reach the two answers by different routes — the browser
/// store probes one root's leaves and enumerates the keyspace for many — and
/// this is what holds those routes to one meaning. Asked over a mix of held,
/// part-held and untouched files, because a disagreement is likeliest where the
/// answer is neither empty nor full.
async fn coverage_of_agrees_with_coverage_root_for_root(harness: &impl Harness) {
    let store = harness.store();
    let whole = body(CHUNK_BYTES_USIZE * 2, 21);
    let partial = body(CHUNK_BYTES_USIZE * 3, 22);
    let untouched = body(CHUNK_BYTES_USIZE, 23);

    let whole_map = ChunkMap::build(&whole);
    let partial_map = ChunkMap::build(&partial);
    let untouched_map = ChunkMap::build(&untouched);
    store.put_map(&whole_map).await.expect("put_map");
    store.put_map(&partial_map).await.expect("put_map");
    store.put_map(&untouched_map).await.expect("put_map");

    for index in 0..whole_map.len() {
        store_chunk(store, &whole_map, &whole, index).await;
    }
    // The middle chunk only, so the run has a hole in it rather than a prefix.
    store_chunk(store, &partial_map, &partial, 1).await;

    let roots = [whole_map.root(), partial_map.root(), untouched_map.root()];
    let batched = store.coverage_of(&roots).await.expect("coverage_of");
    assert_eq!(batched.len(), roots.len(), "one answer per root, in order");
    let paired: Vec<(&Root, &Coverage)> = roots.iter().zip(&batched).collect();
    for (root, batch) in paired {
        let single = store.coverage(*root).await.expect("coverage");
        assert_eq!(
            batch.len(),
            single.len(),
            "disagreed on length for {root:?}"
        );
        assert_eq!(
            batch.as_bits(),
            single.as_bits(),
            "disagreed on which chunks for {root:?}"
        );
    }
    assert!(batched[0].is_complete(), "the first batch is complete");
    assert_eq!(batched[1].count(), 1, "the second batch holds one chunk");
    assert_eq!(batched[2].count(), 0, "the third batch holds no chunks");
}

/// Positional, so a caller can zip the answers onto what it asked about. A root
/// the store never saw has to hold its slot rather than being skipped — dropping
/// it would slide every later answer onto the wrong file.
async fn coverage_of_keeps_its_place_for_a_root_it_does_not_know(harness: &impl Harness) {
    let store = harness.store();
    let known = body(CHUNK_BYTES_USIZE, 24);
    let map = ChunkMap::build(&known);
    store.put_map(&map).await.expect("put_map");
    store_chunk(store, &map, &known, 0).await;

    let stranger = ChunkMap::build(&body(4096, 25)).root();
    let coverages = store
        .coverage_of(&[stranger, map.root(), stranger])
        .await
        .expect("coverage_of");

    assert_eq!(
        coverages.len(),
        3,
        "there are three coverages, one per file"
    );
    assert_eq!(
        coverages[0].count(),
        0,
        "the first coverage holds no chunks"
    );
    assert_eq!(coverages[0].len(), 0, "an unknown root covers nothing");
    assert!(coverages[1].is_complete(), "the known root kept its slot");
    assert_eq!(
        coverages[2].count(),
        0,
        "the third coverage holds no chunks"
    );
}

/// Asking about nothing is not an error. The callers build this slice from
/// whatever rows they happen to hold, and a peer that has learned none is the
/// ordinary state on a tab that has only browsed.
async fn coverage_of_nothing_is_nothing(harness: &impl Harness) {
    let store = harness.store();
    let coverages = store.coverage_of(&[]).await.expect("coverage_of");
    assert!(
        coverages.is_empty(),
        "no coverage is left after the batch is consumed"
    );
}

/// **Partial is a first-class answer.** This is the behaviour that replaces the
/// old rule that a file had to be held in full before it could be shared, and
/// the reason a cancelled download still helps the swarm.
async fn coverage_grows_chunk_by_chunk(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(CHUNK_BYTES_USIZE * 4, 6);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");

    assert_eq!(
        store.coverage(map.root()).await.expect("cov").count(),
        0,
        "a map with no stored chunks has an empty coverage"
    );

    // Land them out of order, the way a swarm actually delivers.
    for index in [2usize, 0, 3, 1] {
        let range = map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        let leaf = map.leaf(index).expect("in range");
        store.put(leaf, &bytes[start..end]).await.expect("put");

        let coverage = store.coverage(map.root()).await.expect("cov");
        assert!(coverage.contains(index), "chunk {index} should be held");
    }

    let coverage = store.coverage(map.root()).await.expect("cov");
    assert!(
        coverage.is_complete(),
        "the coverage is complete after the last chunk arrives"
    );
    assert_eq!(coverage.count(), 4, "four chunks are covered");
}

/// A zero-byte file is complete the moment its row is known — there is nothing
/// left to want, so anyone who knows the root can answer for it.
async fn an_empty_file_is_complete_immediately(harness: &impl Harness) {
    let store = harness.store();
    let map = ChunkMap::build(b"");
    store.put_map(&map).await.expect("put_map");
    let coverage = store.coverage(map.root()).await.expect("cov");
    assert_eq!(
        coverage.len(),
        0,
        "a fresh coverage holds no chunks by length"
    );
    assert!(
        coverage.is_complete(),
        "the coverage is complete once every chunk is in"
    );
}

/// The dedup claim, asserted directly: two different files that happen to share
/// a 64 `KiB` chunk store it once, and **both** report holding it.
///
/// This is what content addressing buys and what bao could never do, so if this
/// case ever goes red the crate has lost its reason to exist.
async fn a_shared_chunk_is_stored_once_and_covers_both_files(harness: &impl Harness) {
    let store = harness.store();
    let shared = body(CHUNK_BYTES_USIZE, 42);

    let mut first = shared.clone();
    first.extend_from_slice(&body(CHUNK_BYTES_USIZE, 8));
    let mut second = body(CHUNK_BYTES_USIZE, 9);
    second.extend_from_slice(&shared);

    let first_map = ChunkMap::build(&first);
    let second_map = ChunkMap::build(&second);
    store.put_map(&first_map).await.expect("put_map");
    store.put_map(&second_map).await.expect("put_map");

    // The shared chunk sits at index 0 of one file and index 1 of the other,
    // and addresses the same either way.
    assert_eq!(
        first_map.leaf(0),
        second_map.leaf(1),
        "the shared chunk has the same leaf at either index"
    );

    // Fetch the whole of the first file only.
    for index in 0..first_map.len() {
        let range = first_map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        let leaf = first_map.leaf(index).expect("in range");
        store.put(leaf, &first[start..end]).await.expect("put");
    }

    // The second file is now partially held without ever being fetched.
    let coverage = store.coverage(second_map.root()).await.expect("cov");
    assert!(
        coverage.contains(1),
        "the shared chunk must count towards the other file too"
    );
    assert!(!coverage.contains(0), "the unshared chunk is still missing");
    assert!(
        (coverage.fraction() - 0.5).abs() < f64::EPSILON,
        "the coverage fraction is one half, within float epsilon"
    );
}

// ---------------------------------------------------------------------------
// Version binding
// ---------------------------------------------------------------------------

async fn binding_survives_and_a_version_change_breaks_it(harness: &impl Harness) {
    let store = harness.store();
    let map = ChunkMap::build(&body(2048, 10));
    let file = harness.file("doc.txt", 2048);

    assert_eq!(
        store.bind(&file).await.expect("bind"),
        None,
        "nothing bound"
    );
    store.set_bind(&file, map.root()).await.expect("set_bind");
    assert_eq!(
        store.bind(&file).await.expect("bind"),
        Some(map.root()),
        "the bound root is the root of the file's map"
    );

    // A file that grew, and a file merely touched, are both different content
    // as far as this gate is concerned. Answering for either under the old root
    // is the silent corruption the gate exists to prevent.
    let grown = FileId::new(file.key.clone(), 4096, file.mtime);
    let touched = FileId::new(file.key.clone(), file.size, file.mtime + 1);
    assert_eq!(
        store.bind(&grown).await.expect("bind"),
        None,
        "a grown file is not bound to the old root"
    );
    assert_eq!(
        store.bind(&touched).await.expect("bind"),
        None,
        "a touched file is not bound to the old root"
    );
}

// ---------------------------------------------------------------------------
// Reclamation — the cases most likely to lose user data if wrong
// ---------------------------------------------------------------------------

async fn a_sweep_keeps_marked_and_drops_the_rest(harness: &impl Harness) {
    let store = harness.store();
    let kept_bytes = body(1024, 11);
    let kept = ChunkMap::build(&kept_bytes);
    let junk_bytes = body(1024, 12);
    let junk = ChunkMap::build(&junk_bytes);

    store.put_map(&kept).await.expect("put_map");
    store.put_map(&junk).await.expect("put_map");
    store
        .put(kept.leaf(0).expect("one"), &kept_bytes)
        .await
        .expect("put");
    store
        .put(junk.leaf(0).expect("one"), &junk_bytes)
        .await
        .expect("put");

    store.start_marking().await.expect("start");
    store.mark(kept.root()).await.expect("mark");
    let dropped = store.sweep().await.expect("sweep");

    assert_eq!(dropped, 1, "one orphan chunk is dropped by the sweep");
    assert!(
        store.has(kept.leaf(0).expect("one")).await.expect("has"),
        "the kept chunk is still stored after the sweep"
    );
    assert!(
        !store.has(junk.leaf(0).expect("one")).await.expect("has"),
        "the junk chunk is removed by the sweep"
    );
}

/// Marks are the *only* thing that keeps data alive. A sweep with nothing
/// marked clears everything, and that has to be true rather than defensively
/// softened — a caller who forgot to mark should find out on the first run,
/// not after months of silent growth followed by one catastrophic pass.
async fn a_sweep_with_no_marks_clears_everything(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(1024, 13);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    store
        .put(map.leaf(0).expect("one"), &bytes)
        .await
        .expect("put");

    store.start_marking().await.expect("start");
    let dropped = store.sweep().await.expect("sweep");

    assert_eq!(dropped, 1, "one chunk is dropped by the second sweep");
    assert!(
        !store.has(map.leaf(0).expect("one")).await.expect("has"),
        "the swept chunk is no longer stored"
    );
}

/// The case a reference count would get wrong and mark-and-sweep gets right for
/// free: a chunk two files share survives a pass that marks only one of them.
async fn a_shared_chunk_survives_a_sweep_that_marks_only_one_owner(harness: &impl Harness) {
    let store = harness.store();
    let shared = body(CHUNK_BYTES_USIZE, 44);

    let mut first = shared.clone();
    first.extend_from_slice(&body(CHUNK_BYTES_USIZE, 14));
    let second = shared.clone();

    let first_map = ChunkMap::build(&first);
    let second_map = ChunkMap::build(&second);
    store.put_map(&first_map).await.expect("put_map");
    store.put_map(&second_map).await.expect("put_map");

    let shared_hash = second_map.leaf(0).expect("one");
    store.put(shared_hash, &shared).await.expect("put");
    let tail = first_map.leaf(1).expect("two");
    store
        .put(tail, &first[CHUNK_BYTES_USIZE..])
        .await
        .expect("put");

    // Mark only the *second* file, which is nothing but the shared chunk.
    store.start_marking().await.expect("start");
    store.mark(second_map.root()).await.expect("mark");
    store.sweep().await.expect("sweep");

    assert!(
        store.has(shared_hash).await.expect("has"),
        "a chunk reachable from a marked root must survive"
    );
    assert!(
        !store.has(tail).await.expect("has"),
        "the unmarked file's own chunk is garbage"
    );
}

/// Marking a root with no stored row is refused, because the only safe live set
/// is one derived from persisted maps. An in-memory held-set that lost an entry
/// to a reload would otherwise sweep live data away — the exact footgun
/// hypercore documents for its own mark-and-sweep.
async fn marking_a_root_with_no_stored_map_is_refused(harness: &impl Harness) {
    let store = harness.store();
    let orphan = ChunkMap::build(&body(512, 15));
    store.start_marking().await.expect("start");
    assert!(
        store.mark(orphan.root()).await.is_err(),
        "marking a map with no stored root fails"
    );
}

/// A pass starts clean: marks from a previous sweep must not keep this one's
/// garbage alive.
async fn a_new_pass_forgets_the_previous_marks(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(1024, 16);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    store
        .put(map.leaf(0).expect("one"), &bytes)
        .await
        .expect("put");

    store.start_marking().await.expect("start");
    store.mark(map.root()).await.expect("mark");
    store.sweep().await.expect("sweep");
    assert!(
        store.has(map.leaf(0).expect("one")).await.expect("has"),
        "the chunk is stored before the removal"
    );

    // Second pass, marking nothing: the earlier mark must not carry over.
    store.start_marking().await.expect("start");
    store.sweep().await.expect("sweep");
    assert!(
        !store.has(map.leaf(0).expect("one")).await.expect("has"),
        "the chunk is removed after the removal"
    );
}

async fn clear_drops_only_what_it_names(harness: &impl Harness) {
    let store = harness.store();
    let one = body(512, 17);
    let two = body(512, 18);
    let one_hash = chunk_hash(&one);
    let two_hash = chunk_hash(&two);
    store.put(one_hash, &one).await.expect("put");
    store.put(two_hash, &two).await.expect("put");

    store.clear(&[one_hash]).await.expect("clear");
    assert!(
        !store.has(one_hash).await.expect("has"),
        "the first chunk is absent after the sweep"
    );
    assert!(
        store.has(two_hash).await.expect("has"),
        "the second chunk is still present after the sweep"
    );

    // Clearing something absent is a no-op rather than an error: eviction races
    // with a sweep, and both removing the same chunk is ordinary.
    store.clear(&[one_hash]).await.expect("clear again");
    store
        .clear(&[chunk_hash(b"never stored")])
        .await
        .expect("clear unknown");
}

/// Coverage must follow eviction down, not just up. A store still claiming a
/// chunk it dropped is the "peer that lies" failure the ordering rule exists to
/// prevent, seen from the other side.
async fn coverage_shrinks_when_chunks_are_cleared(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(CHUNK_BYTES_USIZE * 2, 19);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    for index in 0..map.len() {
        let range = map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        store
            .put(map.leaf(index).expect("in range"), &bytes[start..end])
            .await
            .expect("put");
    }
    assert!(
        store.coverage(map.root()).await.expect("cov").is_complete(),
        "the map coverage is complete after the sweep"
    );

    store
        .clear(&[map.leaf(0).expect("one")])
        .await
        .expect("clear");
    let coverage = store.coverage(map.root()).await.expect("cov");
    assert!(
        !coverage.is_complete(),
        "the coverage is not complete before the last chunk"
    );
    assert!(!coverage.contains(0), "chunk zero is not yet held");
    assert!(coverage.contains(1), "chunk one is held");
}

/// Every chunk fetched through a map verifies against that map. The round trip
/// through storage must not alter a byte.
async fn stored_chunks_still_verify_against_their_map(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(CHUNK_BYTES_USIZE * 3 + 13, 20);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    for index in 0..map.len() {
        let range = map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        store
            .put(map.leaf(index).expect("in range"), &bytes[start..end])
            .await
            .expect("put");
    }

    let mut rebuilt = Vec::new();
    for index in 0..map.len() {
        let leaf = map.leaf(index).expect("in range");
        let chunk = store.get(leaf).await.expect("get").expect("held");
        assert!(map.verify(index, &chunk), "chunk {index} must verify");
        rebuilt.extend_from_slice(&chunk);
    }
    assert_eq!(rebuilt, bytes, "the file reassembles byte for byte");
}

/// Coverage handed to a peer and rebuilt from its bits describes the same set.
/// This is the shape that later rides a peer card, so a mismatch here becomes a
/// peer sent to the wrong place.
async fn coverage_survives_being_described_and_rebuilt(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(CHUNK_BYTES_USIZE * 5, 21);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    for index in [0usize, 2, 4] {
        let range = map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        store
            .put(map.leaf(index).expect("in range"), &bytes[start..end])
            .await
            .expect("put");
    }

    let coverage = store.coverage(map.root()).await.expect("cov");
    let rebuilt = Coverage::decode_bits(coverage.as_bits(), coverage.len()).expect("rebuild");
    assert_eq!(
        rebuilt, coverage,
        "the rebuilt coverage equals the original"
    );
    let held: Vec<_> = rebuilt.held().collect();
    assert_eq!(
        held,
        vec![0, 2, 4],
        "the rebuilt coverage holds chunks 0, 2 and 4"
    );
}

/// Re-storing a chunk already held is idempotent, which matters because a swarm
/// in endgame deliberately asks several peers for the same chunk.
async fn putting_a_held_chunk_again_is_idempotent(harness: &impl Harness) {
    let store = harness.store();
    let chunk = body(4096, 22);
    let hash = chunk_hash(&chunk);
    store.put(hash, &chunk).await.expect("put");
    store.put(hash, &chunk).await.expect("put again");
    assert_eq!(
        store.get(hash).await.expect("get"),
        Some(chunk),
        "the chunk reads back after the second put"
    );
}

/// A hash that differs from the real one in a single bit is refused. Guards
/// against a comparison that only checks a prefix.
async fn a_one_bit_difference_is_caught(harness: &impl Harness) {
    let store = harness.store();
    let chunk = body(1024, 23);
    let mut wrong = *chunk_hash(&chunk).as_bytes();
    wrong[31] ^= 1;
    assert!(
        store.put(ChunkHash::from(wrong), &chunk).await.is_err(),
        "a chunk with a wrong hash is refused"
    );
}

/// The work of a call runs when the call is made, not when its future is first
/// awaited. A write that nobody awaits still lands, and a read answers for the
/// store as it was when the read was made.
async fn a_call_does_its_work_when_it_is_made(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(CHUNK_BYTES_USIZE * 2, 26);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    let before = store.coverage(map.root());

    let first = map.leaf(0).expect("in range");
    drop(store.put(first, &bytes[..CHUNK_BYTES_USIZE]));

    assert!(
        store.has(first).await.expect("has"),
        "a write that nobody awaits is in place once its call returns"
    );
    assert_eq!(
        before.await.expect("coverage").count(),
        0,
        "a read answers for the store as it was when the read was made"
    );
}

/// A restarted pass starts from nothing: marks made before `start_marking` must
/// not protect anything in the pass that follows, or a sweep would keep chunks
/// the new pass never found live.
async fn restarting_a_pass_discards_the_marks_made_before_it(harness: &impl Harness) {
    let store = harness.store();
    let bytes = body(1024, 60);
    let map = ChunkMap::build(&bytes);
    let leaf = map.leaf(0).expect("one chunk");
    store.put_map(&map).await.expect("put_map");
    store.put(leaf, &bytes).await.expect("put");

    store.start_marking().await.expect("start");
    store.mark(map.root()).await.expect("mark");
    // Restart before sweeping: the mark above belongs to the abandoned pass.
    store.start_marking().await.expect("restart");
    store.sweep().await.expect("sweep");
    assert!(
        !store.has(leaf).await.expect("has"),
        "a mark made before a restart must not protect the chunk"
    );
}

/// A throwaway directory, removed on drop.
///
/// Hand-rolled rather than pulling `tempfile` in: a dev-dependency is still a
/// dependency to audit, `tests/isolation.rs` scans for exactly that, and this
/// is twelve lines.
struct TempDir(path::PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!(
            "habilis-network-chunks-{tag}-{}-{unique}",
            process::id()
        ));
        fs::create_dir_all(&path).expect("a temp directory");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct FsHarness {
    dir: TempDir,
    store: DiskStore,
}

impl FsHarness {
    fn new() -> Self {
        let dir = TempDir::new("store");
        let store = DiskStore::open(dir.0.join("store")).expect("open");
        Self { dir, store }
    }
}

impl Harness for FsHarness {
    type Store = DiskStore;
    fn store(&self) -> &DiskStore {
        &self.store
    }
    fn key(&self, name: &str) -> String {
        self.dir.0.join(name).display().to_string()
    }
}

/// The in-memory backend. A backend costs one module like this one.
mod mem {
    use super::{InMemoryStore, MemHarness, block_on};

    // A fresh store per case: conformance must not depend on what
    // some earlier case happened to leave behind.
    #[test]
    fn round_trip() {
        block_on(super::round_trip(&MemHarness(InMemoryStore::new())));
    }

    #[test]
    fn a_lying_chunk_is_refused_and_stores_nothing() {
        block_on(super::a_lying_chunk_is_refused_and_stores_nothing(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn an_unknown_chunk_is_absent_not_an_error() {
        block_on(super::an_unknown_chunk_is_absent_not_an_error(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn an_empty_chunk_is_storable() {
        block_on(super::an_empty_chunk_is_storable(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn maps_round_trip() {
        block_on(super::maps_round_trip(&MemHarness(InMemoryStore::new())));
    }

    #[test]
    fn a_dropped_map_is_absent_and_a_sweep_still_frees_its_chunks() {
        block_on(
            super::a_dropped_map_is_absent_and_a_sweep_still_frees_its_chunks(&MemHarness(
                InMemoryStore::new(),
            )),
        );
    }

    #[test]
    fn an_unknown_root_covers_nothing() {
        block_on(super::an_unknown_root_covers_nothing(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn coverage_grows_chunk_by_chunk() {
        block_on(super::coverage_grows_chunk_by_chunk(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn an_empty_file_is_complete_immediately() {
        block_on(super::an_empty_file_is_complete_immediately(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn a_shared_chunk_is_stored_once_and_covers_both_files() {
        block_on(super::a_shared_chunk_is_stored_once_and_covers_both_files(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn binding_survives_and_a_version_change_breaks_it() {
        block_on(super::binding_survives_and_a_version_change_breaks_it(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn a_sweep_keeps_marked_and_drops_the_rest() {
        block_on(super::a_sweep_keeps_marked_and_drops_the_rest(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn a_sweep_with_no_marks_clears_everything() {
        block_on(super::a_sweep_with_no_marks_clears_everything(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn a_shared_chunk_survives_a_sweep_that_marks_only_one_owner() {
        block_on(
            super::a_shared_chunk_survives_a_sweep_that_marks_only_one_owner(&MemHarness(
                InMemoryStore::new(),
            )),
        );
    }

    #[test]
    fn marking_a_root_with_no_stored_map_is_refused() {
        block_on(super::marking_a_root_with_no_stored_map_is_refused(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn a_new_pass_forgets_the_previous_marks() {
        block_on(super::a_new_pass_forgets_the_previous_marks(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn clear_drops_only_what_it_names() {
        block_on(super::clear_drops_only_what_it_names(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn coverage_shrinks_when_chunks_are_cleared() {
        block_on(super::coverage_shrinks_when_chunks_are_cleared(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn stored_chunks_still_verify_against_their_map() {
        block_on(super::stored_chunks_still_verify_against_their_map(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn coverage_survives_being_described_and_rebuilt() {
        block_on(super::coverage_survives_being_described_and_rebuilt(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn coverage_of_agrees_with_coverage_root_for_root() {
        block_on(super::coverage_of_agrees_with_coverage_root_for_root(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn coverage_of_keeps_its_place_for_a_root_it_does_not_know() {
        block_on(
            super::coverage_of_keeps_its_place_for_a_root_it_does_not_know(&MemHarness(
                InMemoryStore::new(),
            )),
        );
    }

    #[test]
    fn coverage_of_nothing_is_nothing() {
        block_on(super::coverage_of_nothing_is_nothing(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn putting_a_held_chunk_again_is_idempotent() {
        block_on(super::putting_a_held_chunk_again_is_idempotent(
            &MemHarness(InMemoryStore::new()),
        ));
    }

    #[test]
    fn a_one_bit_difference_is_caught() {
        block_on(super::a_one_bit_difference_is_caught(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn a_call_does_its_work_when_it_is_made() {
        block_on(super::a_call_does_its_work_when_it_is_made(&MemHarness(
            InMemoryStore::new(),
        )));
    }

    #[test]
    fn restarting_a_pass_discards_the_marks_made_before_it() {
        block_on(super::restarting_a_pass_discards_the_marks_made_before_it(
            &MemHarness(InMemoryStore::new()),
        ));
    }
}

/// The filesystem backend, held to exactly the same contract.
mod fs_store {
    use super::{FsHarness, block_on};

    #[test]
    fn round_trip() {
        block_on(super::round_trip(&FsHarness::new()));
    }

    #[test]
    fn a_lying_chunk_is_refused_and_stores_nothing() {
        block_on(super::a_lying_chunk_is_refused_and_stores_nothing(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn an_unknown_chunk_is_absent_not_an_error() {
        block_on(super::an_unknown_chunk_is_absent_not_an_error(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn an_empty_chunk_is_storable() {
        block_on(super::an_empty_chunk_is_storable(&FsHarness::new()));
    }

    #[test]
    fn maps_round_trip() {
        block_on(super::maps_round_trip(&FsHarness::new()));
    }

    #[test]
    fn a_dropped_map_is_absent_and_a_sweep_still_frees_its_chunks() {
        block_on(
            super::a_dropped_map_is_absent_and_a_sweep_still_frees_its_chunks(&FsHarness::new()),
        );
    }

    #[test]
    fn an_unknown_root_covers_nothing() {
        block_on(super::an_unknown_root_covers_nothing(&FsHarness::new()));
    }

    #[test]
    fn coverage_grows_chunk_by_chunk() {
        block_on(super::coverage_grows_chunk_by_chunk(&FsHarness::new()));
    }

    #[test]
    fn an_empty_file_is_complete_immediately() {
        block_on(super::an_empty_file_is_complete_immediately(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn a_shared_chunk_is_stored_once_and_covers_both_files() {
        block_on(super::a_shared_chunk_is_stored_once_and_covers_both_files(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn binding_survives_and_a_version_change_breaks_it() {
        block_on(super::binding_survives_and_a_version_change_breaks_it(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn a_sweep_keeps_marked_and_drops_the_rest() {
        block_on(super::a_sweep_keeps_marked_and_drops_the_rest(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn a_sweep_with_no_marks_clears_everything() {
        block_on(super::a_sweep_with_no_marks_clears_everything(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn a_shared_chunk_survives_a_sweep_that_marks_only_one_owner() {
        block_on(
            super::a_shared_chunk_survives_a_sweep_that_marks_only_one_owner(&FsHarness::new()),
        );
    }

    #[test]
    fn marking_a_root_with_no_stored_map_is_refused() {
        block_on(super::marking_a_root_with_no_stored_map_is_refused(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn a_new_pass_forgets_the_previous_marks() {
        block_on(super::a_new_pass_forgets_the_previous_marks(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn clear_drops_only_what_it_names() {
        block_on(super::clear_drops_only_what_it_names(&FsHarness::new()));
    }

    #[test]
    fn coverage_shrinks_when_chunks_are_cleared() {
        block_on(super::coverage_shrinks_when_chunks_are_cleared(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn stored_chunks_still_verify_against_their_map() {
        block_on(super::stored_chunks_still_verify_against_their_map(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn coverage_survives_being_described_and_rebuilt() {
        block_on(super::coverage_survives_being_described_and_rebuilt(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn coverage_of_agrees_with_coverage_root_for_root() {
        block_on(super::coverage_of_agrees_with_coverage_root_for_root(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn coverage_of_keeps_its_place_for_a_root_it_does_not_know() {
        block_on(super::coverage_of_keeps_its_place_for_a_root_it_does_not_know(&FsHarness::new()));
    }

    #[test]
    fn coverage_of_nothing_is_nothing() {
        block_on(super::coverage_of_nothing_is_nothing(&FsHarness::new()));
    }

    #[test]
    fn putting_a_held_chunk_again_is_idempotent() {
        block_on(super::putting_a_held_chunk_again_is_idempotent(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn a_one_bit_difference_is_caught() {
        block_on(super::a_one_bit_difference_is_caught(&FsHarness::new()));
    }

    #[test]
    fn a_call_does_its_work_when_it_is_made() {
        block_on(super::a_call_does_its_work_when_it_is_made(
            &FsHarness::new(),
        ));
    }

    #[test]
    fn restarting_a_pass_discards_the_marks_made_before_it() {
        block_on(super::restarting_a_pass_discards_the_marks_made_before_it(
            &FsHarness::new(),
        ));
    }
}

/// Dedup is a storage-level claim, so assert it at storage level too: the
/// `InMemoryStore` really does keep one record for a chunk two files share.
#[test]
fn mem_stores_a_shared_chunk_exactly_once() {
    let store = InMemoryStore::new();
    block_on(async {
        let shared = body(CHUNK_BYTES_USIZE, 45);
        let hash = chunk_hash(&shared);
        store.put(hash, &shared).await.expect("put");
        store.put(hash, &shared).await.expect("put again");
        assert_eq!(
            store.stored_chunks(),
            1,
            "a shared chunk is stored once in memory"
        );
    });
}

/// Where `DiskStore` keeps the file of one chunk, so a case can plant something
/// else at that name.
///
/// Coupled to the private layout: must match `DiskStore::chunk_path` in
/// `src/fs/disk_store.rs`.
fn chunk_file(store_dir: &path::Path, hash: ChunkHash) -> path::PathBuf {
    let hex = hash.to_hex();
    store_dir.join("chunks").join(&hex[..2]).join(&hex)
}

/// Where `DiskStore` keeps the row of one map.
///
/// Coupled to the private layout: must match `DiskStore::map_path` in
/// `src/fs/disk_store.rs`.
fn map_file(store_dir: &path::Path, root: Root) -> path::PathBuf {
    store_dir.join("maps").join(root.to_hex())
}

/// A binding is the table that spares re-hashing the tree, so it must come back
/// after a restart, whatever characters the key holds. Tabs and newlines are
/// the row separators of the file it is saved in; backslashes are its escape.
#[test]
fn fs_bindings_survive_reopening_the_store() {
    let dir = TempDir::new("reopen");
    let store_dir = dir.0.join("store");
    let map = ChunkMap::build(&body(1024, 61));
    let keys = [
        "plain.bin",
        "with\ttab",
        "with\nnewline",
        "with\\backslash",
        "literal\\t and \\n",
        "trailing\\",
    ];
    let mut files = Vec::new();
    let numbered_keys = keys.iter().enumerate();
    for (offset, key) in numbered_keys {
        let size = 1024 + u64::try_from(offset).expect("a small index");
        let mtime = 1_700_000_000 + i64::try_from(offset).expect("a small index");
        files.push(FileId::new((*key).to_owned(), size, mtime));
    }

    let store = DiskStore::open(&store_dir).expect("open");
    block_on(async {
        for file in &files {
            store.set_bind(file, map.root()).await.expect("set_bind");
        }
    });
    drop(store);

    let reopened = DiskStore::open(&store_dir).expect("reopen");
    block_on(async {
        for file in &files {
            assert_eq!(
                reopened.bind(file).await.expect("bind"),
                Some(map.root()),
                "the binding of {:?} must survive reopening the store",
                file.key
            );
        }
    });
}

/// A chunk map row that stops short of the leaves it announces is corrupt, and
/// is refused rather than read past its end.
///
/// Coupled to the private row format: the 12-byte header and 32-byte leaves
/// must match `encode_map` and `decode_map` in `src/fs/disk_store.rs`.
#[test]
fn fs_a_truncated_map_row_is_refused() {
    let harness = FsHarness::new();
    let store_dir = harness.dir.0.join("store");
    let map = ChunkMap::build(&body(CHUNK_BYTES_USIZE + 1, 62));
    assert_eq!(map.len(), 2, "the map under test has two leaves");
    block_on(harness.store().put_map(&map)).expect("put_map");

    let row_path = map_file(&store_dir, map.root());
    let row = fs::read(&row_path).expect("the row was written");
    // Header (12 bytes) plus one leaf of the two it announces.
    fs::write(&row_path, &row[..12 + 32]).expect("truncate the row");
    assert!(
        block_on(harness.store().map(map.root())).is_err(),
        "a row shorter than its leaf count is corrupt, not a map"
    );
}

/// "Not found" is absence; any other failure to read is an error. A directory
/// sitting where a chunk belongs fails to read for a reason that is not absence.
#[test]
fn fs_an_unreadable_chunk_is_an_error_not_absence() {
    let harness = FsHarness::new();
    let hash = chunk_hash(b"unreadable chunk");
    fs::create_dir_all(chunk_file(&harness.dir.0.join("store"), hash))
        .expect("a directory in place of the chunk file");
    assert!(
        block_on(harness.store().get(hash)).is_err(),
        "a chunk that cannot be read is an error, not an absent chunk"
    );
}

/// The same rule for a map row.
#[test]
fn fs_an_unreadable_map_is_an_error_not_absence() {
    let harness = FsHarness::new();
    let map = ChunkMap::build(&body(1024, 64));
    fs::create_dir_all(map_file(&harness.dir.0.join("store"), map.root()))
        .expect("a directory in place of the row file");
    assert!(
        block_on(harness.store().map(map.root())).is_err(),
        "a map row that cannot be read is an error, not an absent map"
    );
}

/// Dropping a map that is not there is fine; failing to remove one that is
/// there is not, and must be reported.
#[test]
fn fs_a_map_that_cannot_be_removed_is_an_error() {
    let harness = FsHarness::new();
    let map = ChunkMap::build(&body(1024, 65));
    block_on(harness.store().drop_map(map.root())).expect("dropping an absent map is fine");

    fs::create_dir_all(map_file(&harness.dir.0.join("store"), map.root()))
        .expect("a directory in place of the row file");
    assert!(
        block_on(harness.store().drop_map(map.root())).is_err(),
        "a map row that cannot be removed is an error"
    );
}

/// `write_atomic`'s temp file used to sit at a fixed, guessable name
/// (`.<stem>.tmp`, no suffix), which a local attacker could plant a symlink at
/// ahead of any write. The fix draws an unpredictable name instead, so a link
/// at the *old* name is just a stray file the write never visits: the put
/// still succeeds, the chunk reads back correctly, and the link's target is
/// untouched.
#[cfg(unix)]
#[test]
fn fs_a_symlink_at_the_old_predictable_temp_name_is_simply_never_visited() {
    use std::os::unix::fs::symlink;

    let harness = FsHarness::new();
    let bytes = body(4096, 70);
    let hash = chunk_hash(&bytes);
    let victim = harness.dir.0.join("victim");
    fs::write(&victim, b"untouched").expect("the victim file can be written");

    let chunk_path = chunk_file(&harness.dir.0.join("store"), hash);
    fs::create_dir_all(chunk_path.parent().expect("a parent directory"))
        .expect("the shard directory can be created");
    let chunk_file_name = chunk_path.file_name().expect("a file name");
    let stem = chunk_file_name.to_string_lossy();
    let guessed = chunk_path.with_file_name(format!(".{stem}.tmp"));
    symlink(&victim, &guessed).expect("the symlink can be planted");

    let map = ChunkMap::build(&bytes);
    block_on(store_chunk(harness.store(), &map, &bytes, 0));

    let victim_contents = fs::read(&victim).expect("the victim still reads");
    let stored = block_on(harness.store().get(hash)).expect("the chunk can be read back");
    let _ = fs::remove_file(&guessed);

    assert_eq!(
        victim_contents, b"untouched",
        "a symlink at the old guessable temp name was followed even though the write now draws \
         an unpredictable name"
    );
    assert_eq!(
        stored,
        Some(bytes),
        "the write must still land its real content despite an unrelated stray symlink"
    );
}
