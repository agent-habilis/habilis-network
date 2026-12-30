use tokio::sync::mpsc;

use anyhow::{Context, Result};
use iroh::endpoint::presets;
#[cfg(not(target_arch = "wasm32"))]
use iroh::endpoint::{NetReportConfig, PortmapperConfig};
use iroh::{Endpoint, RelayMode, SecretKey};

#[cfg(not(target_arch = "wasm32"))]
use super::transport_opts;
use crate::protocol::meshes::{LookupOpts, RelayChoice};

use iroh_gossip as proto;
/// The LAN members of our mesh, as the event loop reads them. `None` where the endpoint has no
/// mDNS handle: that is the off switch of the LAN arm.
///
/// # Errors
/// Returns an error if the tag does not fit the user data of the endpoint.
pub(crate) async fn lan_contacts(
    endpoint: &Endpoint,
    mdns: Option<super::MdnsHandle>,
    topic: &proto::TopicId,
) -> Result<Option<mpsc::Receiver<super::LanEvent>>> {
    #[cfg(all(feature = "host", feature = "mdns"))]
    if let Some(handle) = mdns {
        // The tag first, so that the record we announce already says that we are a member.
        tag_as_member(endpoint, topic)?;
        return Ok(Some(super::mdns::spawn_lan_contacts(
            &handle,
            lan_member_tag(topic),
            endpoint.id(),
        )));
    }
    #[cfg(not(all(feature = "host", feature = "mdns")))]
    let _ = (endpoint, mdns, topic);
    Ok(None)
}

/// What a member of a mesh puts in the user data of its endpoint, so that another member can tell
/// it from a beacon, a probe, or an endpoint of another mesh in the same mDNS service. It hashes
/// the topic id of the mesh, which already folds in the name, the config and the password: two
/// rooms with the same name and different passwords do not share a tag.
#[cfg(all(feature = "host", feature = "mdns"))]
#[must_use]
pub(crate) fn lan_member_tag(topic: &proto::TopicId) -> String {
    use std::fmt::Write as _;

    use sha2::{Digest as _, Sha256};

    let topic_bytes = topic.as_bytes();
    let digest = Sha256::new()
        .chain_update(b"habilis-network/lan-member/1")
        .chain_update(topic_bytes)
        .finalize();
    let mut tag = String::from("hn1:");
    for byte in &digest[..8] {
        let _ = write!(tag, "{byte:02x}");
    }
    tag
}

/// Mark the endpoint as a member of the mesh with this topic, in the mDNS record it announces.
/// The tag is set after the endpoint is built, because the member endpoint exists before the mesh
/// is known, and an injected endpoint is built by the caller. iroh announces the new record at
/// once.
/// # Errors
/// Returns an error if the tag does not fit the user data of an endpoint.
#[cfg(all(feature = "host", feature = "mdns"))]
pub(crate) fn tag_as_member(endpoint: &Endpoint, topic: &proto::TopicId) -> Result<()> {
    let tag = lan_member_tag(topic)
        .parse()
        .context("the member tag does not fit the endpoint user data")?;
    endpoint.set_user_data_for_address_lookup(Some(tag));
    Ok(())
}

/// `build_endpoint`, and the mDNS handle when the endpoint has one.
/// # Errors
/// As `build_endpoint`.
#[cfg_attr(
    not(feature = "host"),
    expect(
        unused_variables,
        reason = "`bind_port` feeds the loopback `bind_addr` below, which is `host`-only"
    )
)]
pub(crate) async fn build_endpoint_keeping_mdns(
    lookups: &LookupOpts,
    secret_key: Option<SecretKey>,
    bind_port: Option<u16>,
    alpns: Vec<Vec<u8>>,
    transports: super::TransportHandles,
) -> Result<(Endpoint, Option<super::MdnsHandle>)> {
    let role = transports.role;
    let home = transports.home;
    let network = lookups.network_label();
    let mut homing = None;
    let mut builder = if lookups.is_loopback() {
        debug_assert!(
            !lookups.mdns && !lookups.dht && lookups.relay_lookup == RelayChoice::Disabled,
            "loopback-only mesh must resolve to all-off lookups"
        );
        // Loopback-only = strictly loopback, **zero external network calls**.
        // `Minimal` picks the rustls crypto provider without N0's
        // DNS/relay defaults; we then lock down every path that could
        // touch a non-loopback host: `bind_addr` 127.0.0.1,
        // `RelayMode::Disabled` (no relay; no address-lookup is wired
        // for a loopback-only mesh so no DNS/pkarr/mDNS/DHT either), and
        // `PortmapperConfig::Disabled` — the one remaining default-on
        // reach (UPnP/PCP/NAT-PMP to the LAN gateway, on even with the
        // relay off). With relay + portmapper off, iroh's netcheck has
        // no external targets (local-interface report only).
        // `bind_port` is the deterministic rendezvous port when
        // co-hosting the beacon, else 0 (ephemeral).
        {
            let builder = Endpoint::builder(presets::Minimal);
            #[cfg(feature = "host")]
            let builder =
                habilis_network_iroh_transport_util::loopback(builder, bind_port.unwrap_or(0))
                    .context("failed to set bind address")?;
            builder.relay_mode(RelayMode::Disabled)
        }
    } else {
        // `Minimal` (not `presets::N0`): N0-DNS is intentionally not
        // wired (the relay list is the fast path; DHT is the
        // operator-free eternal backstop). `Minimal` still sets the
        // rustls crypto provider. The mDNS / DHT address-lookups are
        // wired **after** bind (below) — in iroh 1.0 they live in
        // companion crates and need the bound endpoint's id.
        let (mode, followed) = super::relay::peer_relay_mode(&lookups.relay_lookup);
        homing = followed;
        Endpoint::builder(presets::Minimal).relay_mode(mode)
    };
    // The mesh id sets the relay list, so the address of a member names no other relay.
    let mesh_relays = transports.mesh_relays.as_ref();
    let mesh_relays = mesh_relays.unwrap_or(&lookups.relay_lookup);
    builder = builder.remote_relays(super::relay::relay_list(mesh_relays));

    #[cfg(all(feature = "host", feature = "iroh-test-utils"))]
    let underlay_id = secret_key.as_ref().map(SecretKey::public);
    if let Some(secret_key) = secret_key {
        builder = builder.secret_key(secret_key);
    }

    // ALPNs the endpoint accepts inbound connections for. Empty for the gossip /
    // rendezvous endpoints (their Router registers `GOSSIP_ALPN`); a transfer
    // producer passes its ALPN (e.g. `FILE_ALPN`) so it can `endpoint.accept()`
    // directly.
    if !alpns.is_empty() {
        builder = builder.alpns(alpns);
    }

    let options = transports.options;
    // Where this node listens is its own choice and not the mesh's: a loopback mesh binds the host
    // above, and a test asks for the same for a mesh that names a relay.
    #[cfg(feature = "host")]
    if transport_opts::binds_loopback_only(options) && !lookups.is_loopback() {
        builder = habilis_network_iroh_transport_util::loopback(builder, bind_port.unwrap_or(0))
            .context("failed to set bind address")?;
    }
    #[cfg(all(feature = "host", feature = "iroh-test-utils"))]
    let has_webrtc = transports.webrtc.is_some();
    builder = super::install_transports(builder, transports);
    // Tests only: the underlay is an endpoint of its own, and a test that takes
    // paths away from a pair (`habilis_network_iroh_webrtc_transport::block_ip_to`)
    // needs a selector on it that reads the same tables. An underlay with a
    // `WebRtcHandle` already runs `WebRtcPreferred` (see `install_transports`),
    // which reads them. This one is for an underlay without a handle, which would
    // otherwise run iroh's default selector: it gets `MultihopLadder`.
    #[cfg(all(feature = "host", feature = "iroh-test-utils"))]
    if let Some(id) = underlay_id.filter(|_| role == super::EndpointRole::Underlay && !has_webrtc) {
        builder = builder.path_selector(
            habilis_network_iroh_multihop_transport::underlay_path_selector(
                habilis_network_iroh_multihop_transport::UnderlayId::new(id),
            ),
        );
    }
    // Data-plane exclusivity: with IP cleared, a WebRTC-only peer cannot
    // silently fall back onto a hole-punched path, so a run that *claims* to be
    // WebRTC-only can be shown to be one. The relay is left alone on purpose —
    // it is the rendezvous, not a data path, and clearing it would leave the
    // JSEP exchange nowhere to happen.
    //
    // Non-wasm only, and not because of a feature gate: `clear_ip_transports`
    // does not *exist* on a wasm build of iroh, because a browser has no IP
    // transports to clear. The flag is already satisfied there by construction.
    #[cfg(not(target_arch = "wasm32"))]
    if !options.udp {
        // `clear_ip_transports` only — deliberately **not**
        // `clear_address_lookup`. That was the first attempt and it silently
        // broke everything: `add_peer_addr` registers a `MemoryLookup` on the
        // endpoint, and the zero-lookup bootstrap *is* that registration
        // (`register_rendezvous` pre-registers the rendezvous at its relay
        // rung). Clearing the lookup store leaves the peer unable to dial
        // anything at all — it sat at `link_len=0, meshed=false` while still
        // seeing the roster through the beacon, which reads like a NAT problem
        // and is not one. The IP *discovery* legs are skipped further down
        // instead, where mDNS and DHT are wired.
        builder = builder.clear_ip_transports();
        if !matches!(
            role,
            super::EndpointRole::Dialer | super::EndpointRole::Door
        ) {
            tracing::info!(
                target: "habilis_network::lookup",
                "IP transports cleared; data must ride WebRTC (relay kept for rendezvous)"
            );
        }
    }

    // A door has no IP path, so neither has a use for it: there is no port to map, and the portal
    // check is an HTTP request on each full report. The HTTPS probes stay: they choose the relay.
    #[cfg(not(target_arch = "wasm32"))]
    if role == super::EndpointRole::Door {
        let mut report = NetReportConfig::default();
        report.captive_portal_check = false;
        builder = builder
            .portmapper_config(PortmapperConfig::Disabled)
            .net_report_config(report);
    }

    // Transport config is left at iroh's defaults, but for the memory windows: iroh tunes
    // keep-alive / idle (and the per-path multipath settings) for its
    // holepunching, and its own docs warn that adjusting them "may cause
    // suboptimal usage". A prior aggressive 10s idle / 5s keep-alive override
    // fought that tuning — marginal / distant links falsely idle-timed-out,
    // HyParView refilled from passive, and the resulting NeighborDown/Up churn
    // drove a per-connection memory leak. So we set only the memory windows of a connection
    // (decision D11), never the keep-alive, the idle timeout or the multipath settings.
    builder = builder.transport_config(if role == super::EndpointRole::Door {
        super::endpoint::door_quic_limits()
    } else {
        super::endpoint::quic_limits()
    });

    // Two interfaces in one subnet give a peer two addresses that reach this host over one wire.
    #[cfg(not(target_arch = "wasm32"))]
    if options.udp && !lookups.is_loopback() && !transport_opts::binds_loopback_only(options) {
        builder = super::subnet_binds::bind_one_address_per_subnet(builder)?;
    }

    // For the private rendezvous endpoint this returns `AddrInUse`
    // when another member already holds the deterministic port — the
    // caller treats that as "someone else is the beacon" and retries.
    let endpoint = builder.bind().await.context("failed to bind endpoint")?;
    if let Some(homing) = homing {
        homing.follow(endpoint.clone(), home);
    }
    // Post-bind address-lookup wiring: in iroh 1.0 the mDNS / mainline-DHT
    // providers are companion crates built from the bound endpoint's id and
    // added to its lookup services. Loopback-only meshes wire none (asserted
    // above). The relay leg is configured pre-bind via `relay_mode`.
    // These are wired *after* bind (iroh 1.0 moved them to companion crates
    // that need the bound endpoint's id), so `clear_address_lookup` above does
    // not reach them — they have to be skipped here as well. Both exist to find
    // IP paths, so an instance with IP off has no use for either.
    // A dialer dials an address that it is given, so it resolves nothing and wires no lookup.
    let dials_only = matches!(
        role,
        super::EndpointRole::Dialer | super::EndpointRole::Door
    );
    let wires_lookups = options.udp && !dials_only;
    #[cfg(all(feature = "host", feature = "mdns"))]
    let mdns_handle = if lookups.mdns && wires_lookups {
        Some(super::mdns::wire(&endpoint).await?)
    } else {
        None
    };
    #[cfg(not(all(feature = "host", feature = "mdns")))]
    let mdns_handle: Option<super::MdnsHandle> = None;
    if lookups.dht && wires_lookups {
        #[cfg(all(feature = "host", feature = "dht"))]
        super::dht::wire(&endpoint, super::dht::Publish::of(role))?;
    }
    tracing::info!(target: "habilis_network::lookup",
        network,
        mdns = lookups.mdns,
        dht = lookups.dht,
        relay = ?lookups.relay_lookup,
        role = role.as_str(),
        endpoint_id = %endpoint.id(),
        "endpoint bound"
    );
    Ok((endpoint, mdns_handle))
}
