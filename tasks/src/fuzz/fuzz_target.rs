//! One fuzz target: where its harness is, and the limits of its run.

/// One target of `cargo task fuzz`: a `bolero::check!` harness that is a `#[test]` of its crate.
#[derive(Debug)]
pub(crate) struct FuzzTarget {
    /// The name that `cargo task fuzz <name>` takes.
    pub(crate) name: &'static str,
    /// The package that holds the harness.
    pub(crate) package: &'static str,
    /// The source file of the harness, from the root of the workspace.
    pub(crate) source: &'static str,
    /// The cargo features that the harness needs, comma-separated, or empty: the blob code is behind `blob`.
    pub(crate) features: &'static str,
    /// The test path of the harness inside its crate (`module::tests::name`), which names its corpus folder.
    pub(crate) test: &'static str,
    /// The longest input, in bytes: the target reads an identifier or a frame, so a long input only costs time.
    pub(crate) max_len: u32,
    /// The resident memory that stops a run, in `MiB` (`libFuzzer`'s `-rss_limit_mb`).
    pub(crate) rss_mb: u32,
    /// The size of one allocation that stops a run, in `MiB` (`-malloc_limit_mb`): far below what a length field of the input could ask for, so an
    /// allocation that follows a field rather than the input length is a finding.
    pub(crate) malloc_mb: u32,
}

/// The most files that the checked-in corpus of one target holds: replay is a part of `cargo test`, so its cost is capped. A corpus that
/// `cargo bolero reduce` has minimized is a few hundred inputs of a few dozen bytes, and replays in a fraction of a second (the largest of the
/// first targets, 837 inputs, takes 240 ms).
#[cfg(test)]
pub(crate) const CORPUS_MAX_FILES: usize = 2000;

/// The most bytes that the checked-in corpus of one target holds.
#[cfg(test)]
pub(crate) const CORPUS_MAX_BYTES: u64 = 256 * 1024;

/// The targets. A harness joins the list in the commit that brings it.
pub(crate) const FUZZ_TARGETS: &[FuzzTarget] = &[
    FuzzTarget {
        name: "base58",
        package: "habilis-network-protocol",
        features: "",
        source: "crates/habilis-network-protocol/src/base58_error.rs",
        test: "base58_error::tests::base58_check_holds_for_any_bytes",
        max_len: 256,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "mesh-id",
        package: "habilis-network-protocol",
        features: "",
        source: "crates/habilis-network-protocol/src/meshes/locked_mesh.rs",
        test: "meshes::locked_mesh::fuzz::mesh_id_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "mesh-config",
        package: "habilis-network-protocol",
        features: "",
        source: "crates/habilis-network-protocol/src/meshes/lookup.rs",
        test: "meshes::lookup::fuzz::mesh_config_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "invite",
        package: "habilis-network-protocol",
        features: "",
        source: "crates/habilis-network-protocol/src/invite/invite_ticket.rs",
        test: "invite::invite_ticket::fuzz::invite_holds_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "proof-text",
        package: "habilis-network-protocol",
        features: "",
        source: "crates/habilis-network-protocol/src/identity.rs",
        test: "identity::fuzz::proof_text_holds_for_any_bytes",
        max_len: 256,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "seals",
        package: "habilis-network-protocol",
        features: "",
        source: "crates/habilis-network-protocol/src/seal_error.rs",
        test: "seal_error::fuzz::seals_hold_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "message",
        package: "habilis-network-protocol",
        features: "",
        source: "crates/habilis-network-protocol/src/messages/message.rs",
        test: "messages::message::fuzz::message_holds_for_any_bytes",
        max_len: 4096,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "census-bytes",
        package: "habilis-network",
        features: "",
        source: "crates/habilis-network/src/daemon/state/wire_out_tally.rs",
        test: "daemon::state::wire_out_tally::fuzz::census_reads_any_bytes_without_a_panic",
        max_len: 4096,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "census-frame",
        package: "habilis-network",
        features: "",
        source: "crates/habilis-network/src/daemon/state/wire_out_tally.rs",
        test: "daemon::state::wire_out_tally::fuzz::census_reads_a_frame_from_its_parts",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "blob-ticket",
        package: "habilis-network",
        features: "blob",
        source: "crates/habilis-network/src/blob/ticket/blob_ticket.rs",
        test: "blob::ticket::blob_ticket::fuzz::blob_ticket_holds_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "stream-hash",
        package: "habilis-network-stream",
        features: "",
        source: "crates/habilis-network-stream/src/hash/stream_hash.rs",
        test: "hash::stream_hash::fuzz::stream_hash_holds_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "chunk-request",
        package: "habilis-network",
        features: "",
        source: "crates/habilis-network/src/chunk_fetch/chunk_request.rs",
        test: "chunk_fetch::chunk_request::fuzz::chunk_request_holds_for_any_bytes",
        max_len: 128,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "chunk-map-answer",
        package: "habilis-network",
        features: "",
        source: "crates/habilis-network/src/chunk_fetch/answer_check.rs",
        test: "chunk_fetch::answer_check::fuzz::map_answer_holds_for_any_bytes",
        max_len: 4096,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "chunk-answer",
        package: "habilis-network",
        features: "",
        source: "crates/habilis-network/src/chunk_fetch/answer_check.rs",
        test: "chunk_fetch::answer_check::fuzz::chunk_answer_holds_for_any_bytes",
        max_len: 4096,
        rss_mb: 1024,
        malloc_mb: 128,
    },
];
