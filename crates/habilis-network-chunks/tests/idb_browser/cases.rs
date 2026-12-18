use habilis_network_chunks::{
    CHUNK_BYTES_USIZE, ChunkHash, ChunkMap, ChunkSource, ChunkStore, Coverage, FileId, IdbStore,
    Root, chunk_hash,
};
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

wasm_bindgen_test_configure!(run_in_browser);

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

/// A database nothing else touches.
///
/// Every case gets its own, because `IndexedDB` outlives the test that made it
/// and a shared database would let one case's leftovers satisfy another's
/// assertions.
async fn fresh(tag: &str) -> IdbStore {
    // A counter rather than a clock: two cases in the same millisecond would
    // otherwise collide, and the failure would look like a flake.
    use core::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
    IdbStore::open(&format!("habilis-network-chunks-test-{tag}-{unique}"))
        .await
        .expect("IndexedDB is available")
}

#[wasm_bindgen_test]
async fn round_trip() {
    let store = fresh("round-trip").await;
    let chunk = body(CHUNK_BYTES_USIZE, 1);
    let hash = chunk_hash(&chunk);

    assert!(
        !store.has(hash).await.expect("has"),
        "the chunk is not stored before the first put"
    );
    assert_eq!(
        store.get(hash).await.expect("get"),
        None,
        "an unknown chunk reads back as absent"
    );

    store.put(hash, &chunk).await.expect("put");
    assert!(
        store.has(hash).await.expect("has"),
        "the chunk is stored after the put"
    );
    assert_eq!(
        store.get(hash).await.expect("get"),
        Some(chunk),
        "the stored chunk reads back unchanged"
    );
}

/// The rule that matters most, and the one a browser is least likely to get
/// right by accident: bytes that address something else are refused, and
/// nothing is written.
#[wasm_bindgen_test]
async fn a_lying_chunk_is_refused_and_stores_nothing() {
    let store = fresh("lying").await;
    let honest = body(1024, 2);
    let hash = chunk_hash(&honest);

    assert!(
        store.put(hash, &body(1024, 3)).await.is_err(),
        "a corrupted chunk is refused by the store"
    );
    assert!(
        !store.has(hash).await.expect("has"),
        "the refused chunk is not stored"
    );

    store.put(hash, &honest).await.expect("put");
    assert_eq!(
        store.get(hash).await.expect("get"),
        Some(honest),
        "the honest chunk reads back after the bad one was refused"
    );
}

#[wasm_bindgen_test]
async fn a_one_bit_difference_is_caught() {
    let store = fresh("one-bit").await;
    let chunk = body(1024, 4);
    let mut wrong = *chunk_hash(&chunk).as_bytes();
    wrong[31] ^= 1;
    assert!(
        store.put(ChunkHash::from(wrong), &chunk).await.is_err(),
        "a chunk whose hash does not match its bytes is refused"
    );
}

#[wasm_bindgen_test]
async fn maps_round_trip() {
    let store = fresh("maps").await;
    let map = ChunkMap::build(&body(CHUNK_BYTES_USIZE * 2 + 7, 5));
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

#[wasm_bindgen_test]
async fn a_dropped_map_is_absent_and_a_sweep_still_frees_its_chunks() {
    let store = fresh("drop-map").await;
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

    let dropped = store.start_marking().sweep().await.expect("sweep");
    assert_eq!(
        dropped, 1,
        "a sweep with no mark frees the chunk of the dropped map"
    );
}

/// Partial holdings are first-class: coverage grows chunk by chunk, and a tab
/// that stopped halfway still helps everyone else.
#[wasm_bindgen_test]
async fn coverage_grows_chunk_by_chunk() {
    let store = fresh("coverage").await;
    let bytes = body(CHUNK_BYTES_USIZE * 4, 6);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    assert_eq!(
        store.coverage(map.root()).await.expect("cov").count(),
        0,
        "a map with no stored chunks has an empty coverage"
    );

    // Out of order, the way a swarm delivers.
    for index in [2usize, 0, 3, 1] {
        let range = map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        store
            .put(map.leaf(index).expect("in range"), &bytes[start..end])
            .await
            .expect("put");
        assert!(
            store
                .coverage(map.root())
                .await
                .expect("cov")
                .contains(index),
            "the chunk is covered in the stored coverage of its map"
        );
    }
    assert!(
        store.coverage(map.root()).await.expect("cov").is_complete(),
        "the map coverage is complete once every chunk is stored"
    );
}

/// **The case only a real browser can fail.**
///
/// `coverage` probes one root's leaves and `coverage_of` enumerates the keyspace
/// once, and both of them issue every request before awaiting any — because an
/// `IndexedDB` transaction goes inactive the moment control returns to the event
/// loop with nothing outstanding, and because a request that completes before
/// its `onsuccess` is attached never fires it. Get either wrong and this hangs
/// or raises `TransactionInactiveError`; nothing on the host can tell.
///
/// Several roots and several chunks each, since a single-request answer would
/// pass whatever the transaction handling did.
#[wasm_bindgen_test]
async fn coverage_of_answers_many_roots_in_one_pass() {
    let store = fresh("coverage-of").await;
    let whole = body(CHUNK_BYTES_USIZE * 3, 41);
    let partial = body(CHUNK_BYTES_USIZE * 4, 42);
    let untouched = body(CHUNK_BYTES_USIZE * 2, 43);

    let whole_map = ChunkMap::build(&whole);
    let partial_map = ChunkMap::build(&partial);
    let untouched_map = ChunkMap::build(&untouched);
    for map in [&whole_map, &partial_map, &untouched_map] {
        store.put_map(map).await.expect("put_map");
    }

    for index in 0..whole_map.len() {
        let range = whole_map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        store
            .put(whole_map.leaf(index).expect("in range"), &whole[start..end])
            .await
            .expect("put");
    }
    // One chunk in the middle: a hole, not a prefix.
    let range = partial_map.range_of(2);
    let start = usize::try_from(range.start).expect("fits");
    let end = usize::try_from(range.end).expect("fits");
    store
        .put(partial_map.leaf(2).expect("in range"), &partial[start..end])
        .await
        .expect("put");

    let roots = [whole_map.root(), partial_map.root(), untouched_map.root()];
    let batched = store.coverage_of(&roots).await.expect("coverage_of");
    assert_eq!(batched.len(), 3, "one answer per root, in order");
    assert!(batched[0].is_complete(), "the first batch is complete");
    assert_eq!(batched[1].count(), 1, "the second batch holds one chunk");
    assert!(batched[1].contains(2), "the second batch holds chunk two");
    assert_eq!(batched[2].count(), 0, "the third batch holds no chunks");

    // And the two routes to the same answer agree, which is the contract the
    // host suite states and only this can check for `IdbStore`.
    let paired: Vec<(&Root, &Coverage)> = roots.iter().zip(&batched).collect();
    for (root, batch) in paired {
        let single = store.coverage(*root).await.expect("coverage");
        assert_eq!(batch.as_bits(), single.as_bits(), "routes disagreed");
        assert_eq!(
            batch.len(),
            single.len(),
            "the batch and the single put cover the same chunks"
        );
    }
}

/// A root the store never saw keeps its slot rather than being dropped, or
/// every later answer slides onto the wrong file.
#[wasm_bindgen_test]
async fn coverage_of_keeps_its_place_for_an_unknown_root() {
    let store = fresh("coverage-of-unknown").await;
    let known = body(CHUNK_BYTES_USIZE, 44);
    let map = ChunkMap::build(&known);
    store.put_map(&map).await.expect("put_map");
    store
        .put(map.leaf(0).expect("in range"), &known)
        .await
        .expect("put");

    let stranger = ChunkMap::build(&body(4096, 45)).root();
    let coverages = store
        .coverage_of(&[stranger, map.root()])
        .await
        .expect("coverage_of");
    assert_eq!(coverages.len(), 2, "there are two coverages, one per file");
    assert_eq!(
        coverages[0].count(),
        0,
        "the first coverage holds no chunks"
    );
    assert!(
        coverages[1].is_complete(),
        "the second coverage is complete"
    );

    assert!(
        store.coverage_of(&[]).await.expect("empty").is_empty(),
        "asking about nothing is not an error"
    );
}

/// Dedup, in the browser: two files sharing a chunk store it once, and the
/// second file is partly held without ever being fetched.
#[wasm_bindgen_test]
async fn a_shared_chunk_covers_both_files() {
    let store = fresh("shared").await;
    let shared = body(CHUNK_BYTES_USIZE, 42);
    let mut first = shared.clone();
    first.extend_from_slice(&body(CHUNK_BYTES_USIZE, 7));
    let mut second = body(CHUNK_BYTES_USIZE, 8);
    second.extend_from_slice(&shared);

    let first_map = ChunkMap::build(&first);
    let second_map = ChunkMap::build(&second);
    store.put_map(&first_map).await.expect("put_map");
    store.put_map(&second_map).await.expect("put_map");

    for index in 0..first_map.len() {
        let range = first_map.range_of(index);
        let start = usize::try_from(range.start).expect("fits");
        let end = usize::try_from(range.end).expect("fits");
        store
            .put(first_map.leaf(index).expect("in range"), &first[start..end])
            .await
            .expect("put");
    }

    let coverage = store.coverage(second_map.root()).await.expect("cov");
    assert!(coverage.contains(1), "the shared chunk counts for both");
    assert!(!coverage.contains(0), "chunk zero is not yet held");
}

#[wasm_bindgen_test]
async fn stored_chunks_still_verify_against_their_map() {
    let store = fresh("verify").await;
    let bytes = body(CHUNK_BYTES_USIZE * 3 + 13, 9);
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
        let chunk: Vec<u8> = store.get(leaf).await.expect("get").expect("held");
        assert!(
            map.verify(index, &chunk),
            "the chunk verifies against its index in the map"
        );
        rebuilt.extend_from_slice(&chunk);
    }
    assert_eq!(rebuilt, bytes, "the rebuilt bytes equal the original");
}

#[wasm_bindgen_test]
async fn a_sweep_keeps_marked_and_drops_the_rest() {
    let store = fresh("sweep").await;
    let kept_bytes = body(1024, 10);
    let kept = ChunkMap::build(&kept_bytes);
    let junk_bytes = body(1024, 11);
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

    let mut pass = store.start_marking();
    pass.mark(kept.root()).await.expect("mark");
    assert_eq!(
        pass.sweep().await.expect("sweep"),
        1,
        "the first sweep drops one orphan chunk"
    );

    assert!(
        store.has(kept.leaf(0).expect("one")).await.expect("has"),
        "the kept chunk is still stored after the sweep"
    );
    assert!(
        !store.has(junk.leaf(0).expect("one")).await.expect("has"),
        "the junk chunk is removed by the sweep"
    );
}

/// A chunk stored after a pass began survives that pass's sweep, in the browser too.
#[wasm_bindgen_test]
async fn a_chunk_stored_during_a_pass_survives_its_sweep() {
    let store = fresh("sweep-during").await;
    let before = body(1024, 21);
    let during = body(1024, 22);
    let old = ChunkMap::build(&before);
    let new = ChunkMap::build(&during);
    store.put_map(&old).await.expect("put_map");
    store
        .put(old.leaf(0).expect("one"), &before)
        .await
        .expect("put");

    let pass = store.start_marking();
    store
        .put(new.leaf(0).expect("one"), &during)
        .await
        .expect("put during the pass");

    assert_eq!(
        pass.sweep().await.expect("sweep"),
        1,
        "only the old chunk goes"
    );
    assert!(
        store.has(new.leaf(0).expect("one")).await.expect("has"),
        "the chunk stored after the pass began is not swept"
    );
}

/// Marks are the only thing keeping data alive, in the browser too.
#[wasm_bindgen_test]
async fn a_sweep_with_no_marks_clears_everything() {
    let store = fresh("sweep-empty").await;
    let bytes = body(1024, 12);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    store
        .put(map.leaf(0).expect("one"), &bytes)
        .await
        .expect("put");

    assert_eq!(
        store.start_marking().sweep().await.expect("sweep"),
        1,
        "the second sweep drops one chunk"
    );
    assert!(
        !store.has(map.leaf(0).expect("one")).await.expect("has"),
        "the swept chunk is no longer stored"
    );
}

#[wasm_bindgen_test]
async fn marking_a_root_with_no_stored_map_is_refused() {
    let store = fresh("mark-orphan").await;
    let orphan = ChunkMap::build(&body(512, 13));
    let mut pass = store.start_marking();
    assert!(
        pass.mark(orphan.root()).await.is_err(),
        "marking a map with no stored root fails"
    );
}

#[wasm_bindgen_test]
async fn clear_drops_only_what_it_names() {
    let store = fresh("clear").await;
    let one = body(512, 14);
    let two = body(512, 15);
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

    // Clearing something absent races a sweep in practice, and is a no-op.
    store.clear(&[one_hash]).await.expect("clear again");
}

#[wasm_bindgen_test]
async fn binding_survives_and_a_version_change_breaks_it() {
    let store = fresh("bind").await;
    let map = ChunkMap::build(&body(2048, 16));
    let file = FileId::new("doc.txt".to_owned(), 2048, 1_700_000_000);

    assert_eq!(
        store.bind(&file).await.expect("bind"),
        None,
        "a file with no bound root is not bound yet"
    );
    store.set_bind(&file, map.root()).await.expect("set_bind");
    assert_eq!(
        store.bind(&file).await.expect("bind"),
        Some(map.root()),
        "the bound root is the root of the file's map"
    );

    let touched = FileId::new(file.key.clone(), file.size, file.mtime + 1);
    assert_eq!(
        store.bind(&touched).await.expect("bind"),
        None,
        "a touched file is not bound to the old root"
    );
}

/// A tab that reloads must find what it seeded, or every refresh would cost the
/// swarm a seeder.
#[wasm_bindgen_test]
async fn a_reopened_database_still_holds_what_was_stored() {
    let name = "habilis-network-chunks-test-reopen";
    let bytes = body(CHUNK_BYTES_USIZE, 17);
    let map = ChunkMap::build(&bytes);
    {
        let store = IdbStore::open(name).await.expect("open");
        store.put_map(&map).await.expect("put_map");
        store
            .put(map.leaf(0).expect("one"), &bytes)
            .await
            .expect("put");
    }
    let reopened = IdbStore::open(name).await.expect("reopen");
    assert_eq!(
        reopened.get(map.leaf(0).expect("one")).await.expect("get"),
        Some(bytes),
        "the reopened store returns the stored bytes for a leaf"
    );
    assert!(
        reopened
            .coverage(map.root())
            .await
            .expect("cov")
            .is_complete(),
        "the reopened store holds the whole coverage of the map"
    );
}

#[wasm_bindgen_test]
async fn an_empty_file_is_complete_immediately() {
    let store = fresh("empty").await;
    let map = ChunkMap::build(b"");
    store.put_map(&map).await.expect("put_map");
    let coverage = store.coverage(map.root()).await.expect("cov");
    assert_eq!(coverage.len(), 0, "a new coverage holds no chunks");
    assert!(
        coverage.is_complete(),
        "the coverage is complete once every chunk is in"
    );
}

#[wasm_bindgen_test]
async fn coverage_survives_being_described_and_rebuilt() {
    let store = fresh("describe").await;
    let bytes = body(CHUNK_BYTES_USIZE * 5, 18);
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
    let held: Vec<_> = rebuilt.held().collect();
    assert_eq!(
        held,
        vec![0, 2, 4],
        "the rebuilt coverage holds chunks 0, 2 and 4"
    );
}

/// A write runs on its first poll, not at its call: `IndexedDB` needs each request
/// issued while the caller holds the thread, so a `put` nobody awaits never lands.
/// The native store writes at the call instead (`a_call_does_its_work_when_it_is_made`).
#[wasm_bindgen_test]
async fn a_write_that_nobody_polls_does_not_land() {
    let store = fresh("unpolled").await;
    let bytes = body(1024, 27);
    let map = ChunkMap::build(&bytes);
    store.put_map(&map).await.expect("put_map");
    let leaf = map.leaf(0).expect("in range");

    drop(store.put(leaf, &bytes));
    assert!(
        !store.has(leaf).await.expect("has"),
        "a put that is never polled is not stored"
    );

    store.put(leaf, &bytes).await.expect("put");
    assert!(
        store.has(leaf).await.expect("has"),
        "a put that is awaited is stored"
    );
}

/// A restarted pass starts from nothing: marks made before `start_marking` must
/// not protect anything in the pass that follows.
#[wasm_bindgen_test]
async fn restarting_a_pass_discards_the_marks_made_before_it() {
    let store = fresh("restart").await;
    let bytes = body(1024, 60);
    let map = ChunkMap::build(&bytes);
    let leaf = map.leaf(0).expect("one chunk");
    store.put_map(&map).await.expect("put_map");
    store.put(leaf, &bytes).await.expect("put");

    let mut abandoned = store.start_marking();
    abandoned.mark(map.root()).await.expect("mark");
    // A second pass is a new value: the mark above belongs to the abandoned one.
    drop(abandoned);
    store.start_marking().sweep().await.expect("sweep");
    assert!(
        !store.has(leaf).await.expect("has"),
        "a mark made before a restart must not protect the chunk"
    );
}
