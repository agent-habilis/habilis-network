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
        source: "crates/habilis-network-protocol/src/base58_error.rs",
        test: "base58_error::tests::base58_check_holds_for_any_bytes",
        max_len: 256,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "mesh-id",
        package: "habilis-network-protocol",
        source: "crates/habilis-network-protocol/src/meshes/locked_mesh.rs",
        test: "meshes::locked_mesh::fuzz::mesh_id_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "mesh-config",
        package: "habilis-network-protocol",
        source: "crates/habilis-network-protocol/src/meshes/lookup.rs",
        test: "meshes::lookup::fuzz::mesh_config_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "invite",
        package: "habilis-network-protocol",
        source: "crates/habilis-network-protocol/src/invite/invite_ticket.rs",
        test: "invite::invite_ticket::fuzz::invite_holds_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "proof-text",
        package: "habilis-network-protocol",
        source: "crates/habilis-network-protocol/src/identity.rs",
        test: "identity::fuzz::proof_text_holds_for_any_bytes",
        max_len: 256,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "seals",
        package: "habilis-network-protocol",
        source: "crates/habilis-network-protocol/src/seal_error.rs",
        test: "seal_error::fuzz::seals_hold_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "structure-units",
        package: "habilis-network-doc",
        source: "crates/habilis-network-doc/src/structure.rs",
        test: "structure::fuzz::units_hold_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "message",
        package: "habilis-network-protocol",
        source: "crates/habilis-network-protocol/src/messages/message.rs",
        test: "messages::message::fuzz::message_holds_for_any_bytes",
        max_len: 4096,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "chunk-pointer",
        package: "habilis-network-doc",
        source: "crates/habilis-network-doc/src/chunk_pointer.rs",
        test: "chunk_pointer::fuzz::chunk_pointer_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "census-bytes",
        package: "habilis-network",
        source: "crates/habilis-network/src/daemon/state/wire_out_tally.rs",
        test: "daemon::state::wire_out_tally::fuzz::census_reads_any_bytes_without_a_panic",
        max_len: 4096,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "slice-frame",
        package: "habilis-network-doc",
        source: "crates/habilis-network-doc/src/slice_store.rs",
        test: "slice_store::fuzz::slice_frame_holds_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "census-frame",
        package: "habilis-network",
        source: "crates/habilis-network/src/daemon/state/wire_out_tally.rs",
        test: "daemon::state::wire_out_tally::fuzz::census_reads_a_frame_from_its_parts",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "sealed-body",
        package: "habilis-network-doc",
        source: "crates/habilis-network-doc/src/wire.rs",
        test: "wire::fuzz::sealed_body_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "coverage",
        package: "habilis-network-chunks",
        source: "crates/habilis-network-chunks/src/coverage.rs",
        test: "coverage::fuzz::coverage_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "row-codec",
        package: "habilis-network-chunks",
        source: "crates/habilis-network-chunks/src/row_codec.rs",
        test: "row_codec::fuzz::row_holds_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "binds-codec",
        package: "habilis-network-chunks",
        source: "crates/habilis-network-chunks/src/binds_codec.rs",
        test: "binds_codec::fuzz::binds_hold_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "chunk-map-build",
        package: "habilis-network-chunks",
        source: "crates/habilis-network-chunks/src/chunk_map.rs",
        test: "chunk_map::fuzz::build_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "cell",
        package: "habilis-network-iroh-multihop-transport",
        source: "crates/habilis-network-iroh-multihop-transport/src/cell.rs",
        test: "cell::fuzz::cell_holds_for_any_bytes",
        max_len: 512,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "link-vector",
        package: "habilis-network-iroh-multihop-transport",
        source: "crates/habilis-network-iroh-multihop-transport/src/topology.rs",
        test: "topology::fuzz::link_vector_holds_for_any_bytes",
        max_len: 2048,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "signal-envelope",
        package: "habilis-network-iroh-webrtc-transport",
        source: "crates/habilis-network-iroh-webrtc-transport/src/signal_envelope.rs",
        test: "signal_envelope::fuzz::signal_envelope_holds_for_any_bytes",
        max_len: 1024,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "peer-messages",
        package: "habilis-network-netplay",
        source: "crates/habilis-network-netplay/src/peer_protocol.rs",
        test: "peer_protocol::fuzz::peer_messages_hold_for_any_bytes",
        max_len: 2048,
        rss_mb: 1024,
        malloc_mb: 128,
    },
    FuzzTarget {
        name: "lobby-messages",
        package: "habilis-network-netplay",
        source: "crates/habilis-network-netplay/src/mesh/lobby.rs",
        test: "mesh::lobby::fuzz::lobby_messages_hold_for_any_bytes",
        max_len: 2048,
        rss_mb: 1024,
        malloc_mb: 128,
    },
];
