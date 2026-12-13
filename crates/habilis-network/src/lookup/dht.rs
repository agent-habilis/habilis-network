//! The mainline-DHT leg of the lookup layer: operator-free, eternal
//! publish/resolve of the seed-derived `rendezvous_id` via pkarr on the
//! `BitTorrent` mainline DHT. Wired only when `--dht` is in the allowlist;
//! it is the slow-but-always-there backstop and one of the
//! independently-sufficient reliability layers (see the lookup glossary
//! in AGENTS.md).

use std::time::Duration;

use anyhow::{Context, Result};
use iroh::address_lookup::{AddrFilter, AddressLookupServices};
use iroh::{Endpoint, EndpointId, TransportAddr};
use iroh_mainline_address_lookup::{Builder, DhtAddressLookup};
use n0_future::{StreamExt as _, time};

mod publish;
pub(in crate::lookup) use publish::Publish;

/// How long the publisher waits before it puts its record again, after a put that failed and after
/// one that succeeded: the lookup has 1 delay for both and tells no caller how a put ended. Its
/// default of 1 hour leaves a rendezvous with no record for that long after 1 lost put, so this is
/// short, at the price of 60 puts per hour from each endpoint that publishes.
const REPUBLISH_AFTER: Duration = Duration::from_secs(60);

/// The builder of the DHT lookup of `endpoint`. The builder publishes only with a secret key, and
/// `Builder::into_address_lookup` is the only place that sets one: a builder that is built by hand
/// needs the key of the endpoint, or it never publishes (the DHT-only mesh formed nobody).
fn builder(endpoint: &Endpoint, publish: Publish) -> Builder {
    let builder = DhtAddressLookup::builder().republish_delay(REPUBLISH_AFTER);
    let secret = endpoint.secret_key().clone();
    match publish {
        Publish::Nothing => builder.no_publish(),
        Publish::RelayOnly => builder.secret_key(secret),
        Publish::WithAddresses => builder
            .secret_key(secret)
            .addr_filter(AddrFilter::unfiltered()),
    }
}

/// The provenance that the DHT lookup puts on each item that it yields.
const DHT_PROVENANCE: &str = "pkarr";

/// The addresses of the newest record of `id` in the DHT, read through the lookups that `services`
/// holds, which are the lookups of a beacon: its own DHT client is warm, so the read is one get and no
/// bootstrap. `None` when no record with an address comes in `wait`.
pub(crate) async fn read_record(
    services: &AddressLookupServices,
    id: EndpointId,
    wait: Duration,
) -> Option<Vec<TransportAddr>> {
    let mut items = Box::pin(services.resolve(id));
    let read = async {
        while let Some(next) = items.next().await {
            if let Ok(Ok(item)) = next
                && item.provenance() == DHT_PROVENANCE
            {
                let data = &item.endpoint_info().data;
                let addresses: Vec<TransportAddr> = data.addrs().cloned().collect();
                return (!addresses.is_empty()).then_some(addresses);
            }
        }
        None
    };
    let record = time::timeout(wait, read).await;
    if record.is_err() {
        tracing::debug!(
            target: "habilis_network::lookup",
            id = %id.fmt_short(),
            wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            "DHT record read timed out"
        );
    }
    record.ok().flatten()
}

/// Wire the mainline-DHT address-lookup onto a bound endpoint. In iroh 1.0 the
/// provider is a companion crate added to the endpoint's address-lookup
/// services. It resolves for every endpoint, and it publishes what `publish` says.
pub(super) fn wire(endpoint: &Endpoint, publish: Publish) -> Result<()> {
    let lookup = builder(endpoint, publish)
        .build()
        .context("building mainline-DHT address-lookup")?;
    endpoint
        .address_lookup()
        .map_err(|err| anyhow::anyhow!("{err:?}"))
        .context("endpoint has no address-lookup services for DHT")?
        .add(lookup);
    tracing::debug!(?publish, "mainline DHT address-lookup wired");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::net::{SocketAddr, UdpSocket};
    use std::time::Duration;

    use iroh::address_lookup::{AddressLookup, AddressLookupServices, EndpointData};
    use iroh::protocol::Router;
    use iroh::{Endpoint, EndpointAddr, EndpointId, RelayUrl, SecretKey, TransportAddr};
    use n0_future::time;
    use n0_mainline::{Dht, DhtBuilder, Mode, Testnet};

    use super::{DhtAddressLookup, Publish, builder, read_record};
    use crate::beacon::{
        BEACON_WHO_ALPN, BeaconWho, Rendezvous, WhoAnswer, ask_who, foreign_addresses,
    };
    use crate::lookup;
    use crate::protocol::meshes::LookupOpts;

    /// How long a test waits for a record that was published. A put that fails is made again after
    /// the republish delay, so the wait covers 1 such put and a margin. A joiner that reads sooner
    /// finds nothing yet, which is not a missing record.
    const RECORD_WAIT: Duration = Duration::from_secs(70);

    /// How long the test of a peer that publishes nothing watches for a record: a put lands about 1 ms
    /// after the first read on a quiet host, so a record would show well before the end. A put that is
    /// 1 retry late (a probe that was not ready) would not show in this window, and the test does not
    /// claim it: it shows that the peer does not publish at once, and 15 s on every run is not worth it.
    const ABSENCE_WINDOW: Duration = Duration::from_secs(2);

    /// The relay URL and the IP address of the endpoint, as it would tell the lookup.
    fn endpoint_data() -> (EndpointData, RelayUrl, SocketAddr) {
        let relay: RelayUrl = "https://relay.example/".parse().expect("a relay URL");
        let ip = SocketAddr::from(([203, 0, 113, 7], 4433));
        let data = EndpointData::new(vec![
            TransportAddr::Relay(relay.clone()),
            TransportAddr::Ip(ip),
        ]);
        (data, relay, ip)
    }

    /// A loopback endpoint with a key that the test knows: no lookup is wired on it.
    async fn endpoint_with_key(secret: SecretKey) -> Endpoint {
        let lookups = LookupOpts::loopback();
        let handles = lookup::TransportHandles::default();
        let bound =
            lookup::build_endpoint_keeping_mdns(&lookups, Some(secret), None, Vec::new(), handles);
        let (endpoint, _) = bound.await.expect("a loopback endpoint");
        let closer = endpoint.clone();
        habilis_network_test_tracing::at_end(async move { closer.close().await });
        endpoint
    }

    /// A DHT client that knows the nodes of the local testnet and no other node: the bootstrap list
    /// replaces the public one. The crate n0-mainline 0.5.0 has no bind address, so the sockets of the testnet
    /// and of its clients bind 0.0.0.0; they send to these loopback addresses only, which the run of
    /// the test under `sandbox-exec` with every non-loopback send denied proves.
    fn local_dht(testnet: &Testnet) -> DhtBuilder {
        for entry in &testnet.bootstrap {
            let address: SocketAddr = entry.parse().expect("a bootstrap node is an IP address");
            assert!(
                address.ip().is_loopback(),
                "a bootstrap node off the host: {entry}"
            );
        }
        let mut dht = DhtBuilder::default();
        dht.bootstrap(&testnet.bootstrap);
        dht
    }

    /// A beacon of the rendezvous `secret`: an endpoint that answers the question "who serves this
    /// beacon" with `member`.
    async fn beacon_of(secret: SecretKey, member: EndpointId) -> (Endpoint, Router) {
        let endpoint = endpoint_with_key(secret).await;
        let router = Router::builder(endpoint.clone())
            .accept(BEACON_WHO_ALPN, BeaconWho::new(member))
            .spawn();
        (endpoint, router)
    }

    /// The repair path of a holder with no relay, without the event loop. Two beacons serve one id
    /// and both publish; the newer record is the one that a lookup returns. The older holder reads it,
    /// sees an address that is not its own, asks it, and hears the member that serves it. The newer
    /// holder sees only its own address and asks nothing.
    #[test]
    fn a_holder_reads_the_newer_record_and_asks_the_member_that_serves_it() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let testnet = Testnet::new(3).await.expect("a local DHT");
                let secret = SecretKey::generate();
                let id = secret.public();
                let older_member = SecretKey::generate().public();
                let newer_member = SecretKey::generate().public();
                let (older, older_router) = beacon_of(secret.clone(), older_member).await;
                let (newer, newer_router) = beacon_of(secret, newer_member).await;

                let older_lookup = builder(&older, Publish::WithAddresses)
                    .dht_builder(local_dht(&testnet))
                    .build()
                    .expect("the lookup of the older beacon");
                let newer_lookup = builder(&newer, Publish::WithAddresses)
                    .dht_builder(local_dht(&testnet))
                    .build()
                    .expect("the lookup of the newer beacon");
                // The older beacon reads through the lookup that it publishes with, as in the product.
                older
                    .address_lookup()
                    .expect("the older endpoint is open")
                    .add(older_lookup.clone());
                let older_addrs: Vec<TransportAddr> = older.addr().addrs.into_iter().collect();
                older_lookup.publish(&EndpointData::new(older_addrs));
                // The sequence number of a record is its time in microseconds.
                time::sleep(Duration::from_millis(50)).await;
                let newer_addrs: Vec<TransportAddr> = newer.addr().addrs.into_iter().collect();
                newer_lookup.publish(&EndpointData::new(newer_addrs));

                let own_older: BTreeSet<TransportAddr> = older.addr().addrs;
                let own_newer: BTreeSet<TransportAddr> = newer.addr().addrs;
                let mut record = Vec::new();
                let older_services = older.address_lookup().expect("open").clone();
                for _ in 0..40 {
                    record = read_record(&older_services, id, Duration::from_secs(3))
                        .await
                        .unwrap_or_default();
                    if foreign_addresses(&record, &own_older).len() == own_newer.len() {
                        break;
                    }
                    time::sleep(Duration::from_millis(250)).await;
                }
                let foreign = foreign_addresses(&record, &own_older);
                assert!(
                    !foreign.is_empty(),
                    "the older holder sees no address that is not its own in {record:?}"
                );
                assert!(
                    foreign_addresses(&record, &own_newer).is_empty(),
                    "the newer holder sees an address that is not its own in {record:?}"
                );

                let prober = endpoint_with_key(SecretKey::generate()).await;
                let target = EndpointAddr::from_parts(id, foreign);
                let answer = ask_who(&prober, target, older_member, Duration::from_secs(5)).await;
                assert_eq!(
                    answer,
                    WhoAnswer::Rival(newer_member),
                    "the older holder hears the member that serves the newer record"
                );

                older_router
                    .shutdown()
                    .await
                    .expect("the older router stops");
                newer_router
                    .shutdown()
                    .await
                    .expect("the newer router stops");
            },
        );
    }

    /// **A holder that publishes again is the newest record again, with the addresses of its first
    /// record, and keeps its endpoint.** Two beacons of one id publish through the lookups of their
    /// endpoints, the older first. The record is the newer one. The older beacon publishes again from
    /// the same endpoint, and the record is the older one again: the same addresses as its first
    /// record, the same sockets, and a read from the older holder says `Ours`.
    #[test]
    fn a_holder_that_publishes_again_is_the_newest_record_again_on_the_same_endpoint() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let testnet = Testnet::new(3).await.expect("a local DHT");
                let secret = SecretKey::generate();
                let id = secret.public();
                let older_member = SecretKey::generate().public();
                let newer_member = SecretKey::generate().public();
                let (older, older_router) = beacon_of(secret.clone(), older_member).await;
                let (newer, newer_router) = beacon_of(secret, newer_member).await;
                let own_older: BTreeSet<TransportAddr> = older.addr().addrs;
                let sockets_before = older.bound_sockets();

                // The lookups join the services of the endpoints, which replay the data that iroh
                // published: the record comes by the path of iroh, as in the product.
                let older_lookup = builder(&older, Publish::WithAddresses)
                    .dht_builder(local_dht(&testnet))
                    .build()
                    .expect("the lookup of the older beacon");
                older.address_lookup().expect("open").add(older_lookup);
                let services = older.address_lookup().expect("open").clone();
                let mut first = Vec::new();
                for _ in 0..40 {
                    first = read_record(&services, id, Duration::from_secs(3))
                        .await
                        .unwrap_or_default();
                    if !first.is_empty() {
                        break;
                    }
                    time::sleep(Duration::from_millis(250)).await;
                }
                assert!(!first.is_empty(), "the first record of the older beacon");
                let first: BTreeSet<TransportAddr> = first.into_iter().collect();

                let newer_lookup = builder(&newer, Publish::WithAddresses)
                    .dht_builder(local_dht(&testnet))
                    .build()
                    .expect("the lookup of the newer beacon");
                time::sleep(Duration::from_millis(50)).await;
                newer.address_lookup().expect("open").add(newer_lookup);
                let mut stale = Vec::new();
                for _ in 0..40 {
                    stale = read_record(&services, id, Duration::from_secs(3))
                        .await
                        .unwrap_or_default();
                    if !foreign_addresses(&stale, &own_older).is_empty() {
                        break;
                    }
                    time::sleep(Duration::from_millis(250)).await;
                }
                assert!(
                    !foreign_addresses(&stale, &own_older).is_empty(),
                    "the newer beacon is the newest record: {stale:?}"
                );

                let mut held = Rendezvous::for_test(older.clone());
                held.republish().expect("the older beacon publishes again");

                let mut again = BTreeSet::new();
                for _ in 0..40 {
                    let record = read_record(&services, id, Duration::from_secs(3))
                        .await
                        .unwrap_or_default();
                    again = record.into_iter().collect();
                    if again == first {
                        break;
                    }
                    time::sleep(Duration::from_millis(250)).await;
                }
                assert_eq!(
                    again, first,
                    "the record after the republish names the addresses of the first record"
                );
                assert_eq!(
                    sockets_before,
                    older.bound_sockets(),
                    "the endpoint is the same: no rebind"
                );
                assert!(!older.is_closed(), "the endpoint is open");

                older_router
                    .shutdown()
                    .await
                    .expect("the older router stops");
                newer_router
                    .shutdown()
                    .await
                    .expect("the newer router stops");
            },
        );
    }

    /// What a joiner finds in a local DHT after `publish` made the lookup of the endpoint publish the
    /// relay URL and the IP address of the endpoint.
    async fn found_after(
        publish: Publish,
        publish_after: Duration,
        wait: Duration,
    ) -> Vec<TransportAddr> {
        let testnet = Testnet::new(3).await.expect("a local DHT");
        let secret = SecretKey::generate();
        let id = secret.public();
        let endpoint = endpoint_with_key(secret).await;
        let dht = local_dht(&testnet);
        let building = builder(&endpoint, publish).dht_builder(dht);
        let lookup = building.build().expect("the lookup of the endpoint");

        // A put into the DHT is not instant: on a quiet host the record shows about 1 ms after the
        // first read, and later when the host is loaded, so a joiner has to wait for it. The lookup
        // stays alive here until the read ends, as it does in the product.
        let publisher = lookup.clone();
        tokio::spawn(async move {
            time::sleep(publish_after).await;
            publisher.publish(&endpoint_data().0);
        });
        let services = AddressLookupServices::default();
        let reading = DhtAddressLookup::builder()
            .dht_builder(local_dht(&testnet))
            .no_publish();
        services.add(reading.build().expect("a reader"));
        let started = time::Instant::now();
        let mut found = read_record(&services, id, Duration::from_secs(3))
            .await
            .unwrap_or_default();
        while found.is_empty() && started.elapsed() < wait {
            time::sleep(Duration::from_millis(250)).await;
            found = read_record(&services, id, Duration::from_secs(3))
                .await
                .unwrap_or_default();
        }
        drop(lookup);
        found
    }

    /// **A first put that no node took is made again soon.** The lookup waits its republish delay
    /// after a failed put, and by default that is 1 hour: a rendezvous that was published while the
    /// DHT did not answer had no record for that long. The node here comes 8 s after the publish.
    #[test]
    fn a_record_that_the_first_put_lost_is_published_again_within_the_delay() {
        let guard = ::habilis_network_test_tracing::init();
        // What the publisher and the DHT client say while no node answers.
        guard.allow_error("n0_mainline::core", "Could not bootstrap the routing table");
        guard.allow_warn(
            "iroh_mainline_address_lookup",
            "dht bootstrap probe returned not ready",
        );
        guard.allow_warn("iroh_mainline_address_lookup", "pkarr publish error");
        ::habilis_network_test_tracing::run_multi_thread(guard, 2, async {
            let socket = UdpSocket::bind("127.0.0.1:0").expect("a free port");
            let port = socket.local_addr().expect("a bound socket").port();
            drop(socket);
            let bootstrap = vec![format!("127.0.0.1:{port}")];
            let dht = || {
                let mut dht = DhtBuilder::default();
                dht.bootstrap(&bootstrap);
                dht
            };
            let secret = SecretKey::generate();
            let id = secret.public();
            let endpoint = endpoint_with_key(secret).await;
            let lookup = builder(&endpoint, Publish::WithAddresses)
                .dht_builder(dht())
                .build()
                .expect("the lookup of the endpoint");
            let (data, relay, _) = endpoint_data();
            lookup.publish(&data);
            time::sleep(Duration::from_secs(8)).await;

            let _node = Dht::builder()
                .mode(Mode::Server)
                .no_bootstrap()
                .port(port)
                .build()
                .expect("the node of the DHT");

            let services = AddressLookupServices::default();
            let reading = DhtAddressLookup::builder().dht_builder(dht()).no_publish();
            services.add(reading.build().expect("a reader"));
            let started = time::Instant::now();
            let mut found = Vec::new();
            while found.is_empty() && started.elapsed() < RECORD_WAIT {
                found = read_record(&services, id, Duration::from_secs(3))
                    .await
                    .unwrap_or_default();
                time::sleep(Duration::from_millis(250)).await;
            }
            assert!(
                found.contains(&TransportAddr::Relay(relay)),
                "no record after {:?}: {found:?}",
                started.elapsed()
            );
            println!("record found after {:?}", started.elapsed());
        });
    }

    /// The first lookup of a mesh with only `dht` had nothing to read: it was built with no key, so
    /// it never published.
    #[test]
    fn the_beacon_of_a_dht_only_mesh_publishes_its_relay_and_its_ip_address() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (_, relay, ip) = endpoint_data();

                let found = found_after(Publish::WithAddresses, Duration::ZERO, RECORD_WAIT).await;

                assert!(
                    found.contains(&TransportAddr::Relay(relay)),
                    "a joiner finds no record of the rendezvous in the DHT: {found:?}"
                );
                assert!(
                    found.contains(&TransportAddr::Ip(ip)),
                    "the record holds no IP address, so a mesh with no relay lookup has no way in: {found:?}"
                );
            },
        );
    }

    /// **A record that the DHT gets late is still found.** The put of a record takes time (on a loaded
    /// host most of a second), and a joiner that reads at once finds nothing yet: it has to wait for the
    /// record, and not read a fixed count of times with no wait between the reads.
    #[test]
    fn a_record_that_the_dht_gets_late_is_still_found() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (_, relay, ip) = endpoint_data();

                let found =
                    found_after(Publish::WithAddresses, Duration::from_secs(1), RECORD_WAIT).await;

                assert!(
                    found.contains(&TransportAddr::Relay(relay)),
                    "a record that the DHT got 1 s late was not found: {found:?}"
                );
                assert!(
                    found.contains(&TransportAddr::Ip(ip)),
                    "the late record holds no IP address: {found:?}"
                );
            },
        );
    }

    /// With a relay lookup the record holds the relay URL and no IP address.
    #[test]
    fn the_beacon_of_a_mesh_with_a_relay_lookup_keeps_its_ip_address_out_of_the_dht() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let (_, relay, ip) = endpoint_data();

                let found = found_after(Publish::RelayOnly, Duration::ZERO, RECORD_WAIT).await;

                assert!(found.contains(&TransportAddr::Relay(relay)), "{found:?}");
                assert!(
                    !found.contains(&TransportAddr::Ip(ip)),
                    "the IP address of the host is in the public DHT: {found:?}"
                );
            },
        );
    }

    /// A peer endpoint resolves and publishes nothing.
    #[test]
    fn a_peer_endpoint_publishes_nothing_to_the_dht() {
        ::habilis_network_test_tracing::run_multi_thread(
            ::habilis_network_test_tracing::init(),
            2,
            async {
                let found = found_after(Publish::Nothing, Duration::ZERO, ABSENCE_WINDOW).await;

                assert!(
                    found.is_empty(),
                    "a peer put a record in the DHT: {found:?}"
                );
            },
        );
    }
}
