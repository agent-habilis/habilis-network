//! The native cells: iroh endpoints in this process, on loopback.
//!
//! Three shapes. Plain iroh on UDP is the ceiling. The engine-shaped endpoint
//! registers the `WebRTC` transport beside `UDP` and lets the path selector pick,
//! which is what two native habilis-network peers do — and it picks UDP, so that cell
//! is a check that registering the transport costs nothing, not a `WebRTC`
//! number. The webrtc-only pair is str0m at both ends and the only native cell
//! that goes through the data channel at all.

use tokio::time;
mod web_rtc_peer;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use habilis_network_iroh_multihop_transport::MULTIHOP_TRANSPORT_ID;
use habilis_network_iroh_webrtc_transport::bench::{
    BENCH_ALPN, Bench, exchange, on_webrtc, rtt_samples,
};
use habilis_network_iroh_webrtc_transport::iroh::endpoint::{Builder, Connection, Path, presets};
use habilis_network_iroh_webrtc_transport::iroh::protocol::Router;
use habilis_network_iroh_webrtc_transport::iroh::{
    Endpoint, EndpointAddr, RelayMode, SecretKey, TransportAddr,
};
use habilis_network_iroh_webrtc_transport::{
    IceConfig, WEBRTC_TRANSPORT_ID, WebRtcHandle, WebRtcTransport, answer_with, custom_addr,
    offer_with,
};

use super::Args;
use super::run::{Measured, Outcome, Rtt, Sample, TRANSFER_TIMEOUT};

use habilis_network::net::test_relay;

pub(crate) use web_rtc_peer::WebRtcPeer;
/// A JSEP round on loopback is milliseconds; this is the stall bound.
pub(crate) const JSEP_DEADLINE: Duration = Duration::from_secs(30);

fn path_of(connection: &Connection) -> String {
    if on_webrtc(connection) {
        return "webrtc".to_owned();
    }
    let on_udp = connection
        .paths()
        .iter()
        .any(|path| matches!(path.remote_addr(), TransportAddr::Ip(_)));
    if on_udp { "udp" } else { "other" }.to_owned()
}

/// Warm-up plus `rounds` transfers from `client` to `server` over one
/// connection, each timed from stream open to the last verified byte.
async fn rounds(
    client: &Endpoint,
    server: EndpointAddr,
    args: &Args,
) -> Result<Vec<Sample>, String> {
    let connection = client
        .connect(server, BENCH_ALPN)
        .await
        .map_err(|error| format!("connect failed: {error:#}"))?;
    let samples = rounds_on(&connection, args, path_of).await?;
    connection.close(0u32.into(), b"done");
    Ok(samples)
}

/// The transfers of [`rounds`] over a connection that is already open, with
/// `path` naming what carried each one.
pub(super) async fn rounds_on(
    connection: &Connection,
    args: &Args,
    path: impl Fn(&Connection) -> String,
) -> Result<Vec<Sample>, String> {
    let mut samples = Vec::with_capacity(args.rounds + 1);
    for _ in 0..=args.rounds {
        let path = path(connection);
        let started = Instant::now();
        let bytes = time::timeout(
            TRANSFER_TIMEOUT,
            exchange(connection, args.direction.protocol(), args.bytes),
        )
        .await
        .map_err(|_| format!("a transfer stalled past {TRANSFER_TIMEOUT:?}"))?
        .map_err(|error| format!("exchange failed: {error:#}"))?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        samples.push(Sample {
            bytes,
            elapsed_ms,
            path,
        });
    }
    Ok(samples)
}

/// Probes sent and dropped before the timed ones: the first round trips pay
/// for the congestion window and for path setup.
pub(super) const RTT_WARMUP: usize = 50;
/// Timed round trips per ladder cell.
pub(super) const RTT_ROUNDS: usize = 1000;

/// The selected path of `connection`, named the way a cell expects it. The
/// selected path, not any path: a cell that claims a rung must have used it.
pub(crate) fn selected_path(connection: &Connection) -> String {
    connection
        .paths()
        .iter()
        .find(Path::is_selected)
        .map_or("other", |path| {
            let addr = path.remote_addr();
            if let TransportAddr::Ip(_) = addr {
                "udp"
            } else if let TransportAddr::Relay(_) = addr {
                "relay"
            } else if let TransportAddr::Custom(custom) = addr {
                custom_name(custom.id())
            } else {
                "other"
            }
        })
        .to_owned()
}

/// The name of a custom transport, or `other` for one this runner does not name.
fn custom_name(id: u64) -> &'static str {
    if id == WEBRTC_TRANSPORT_ID {
        "webrtc"
    } else if id == MULTIHOP_TRANSPORT_ID {
        "multihop"
    } else {
        "other"
    }
}

/// One ladder cell over one connection from `client` to `server`: the transfer
/// rounds, then the round trips, both on the selected path.
pub(super) async fn ladder_measure(
    client: &Endpoint,
    server: EndpointAddr,
    args: &Args,
    negotiate_ms: f64,
) -> Result<Measured, String> {
    let connection = client
        .connect(server, BENCH_ALPN)
        .await
        .map_err(|error| format!("connect failed: {error:#}"))?;
    let samples = rounds_on(&connection, args, selected_path).await?;
    let round_trips = time::timeout(
        TRANSFER_TIMEOUT,
        rtt_samples(&connection, RTT_WARMUP, RTT_ROUNDS),
    )
    .await
    .map_err(|_| format!("the round trips stalled past {TRANSFER_TIMEOUT:?}"))?
    .map_err(|error| format!("round trips failed: {error:#}"))?;
    let round_trips: Vec<_> = round_trips.collect();
    connection.close(0u32.into(), b"done");
    let mut measured = Measured::summarize(negotiate_ms, samples)?;
    measured.rtt = Rtt::summarize(&round_trips);
    Ok(measured)
}

/// The first `IPv4` socket the endpoint bound, as a dialable address.
fn ip_addr(endpoint: &Endpoint) -> Result<EndpointAddr, String> {
    let socket = endpoint
        .bound_sockets()
        .into_iter()
        .find(SocketAddr::is_ipv4)
        .ok_or_else(|| "the endpoint bound no IPv4 socket".to_owned())?;
    Ok(EndpointAddr::from_parts(
        endpoint.id(),
        [TransportAddr::Ip(socket)],
    ))
}

/// Plain iroh on loopback UDP, no relay: the base every native UDP cell
/// builds on.
fn loopback_builder() -> Result<Builder, String> {
    let loopback: SocketAddr = "127.0.0.1:0".parse().expect("a literal loopback address");
    Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .bind_addr(loopback)
        .map_err(|error| format!("bind address refused: {error:#}"))
}

/// Two endpoints whose only transport is `WebRTC`, with the JSEP round done in
/// memory: the client, the server serving [`Bench`], and the round's
/// milliseconds. The server's router is returned so it stays alive.
async fn webrtc_pair() -> Result<(WebRtcPeer, WebRtcPeer, Router, f64), String> {
    let client = WebRtcPeer::bind().await?;
    let server = match WebRtcPeer::bind().await {
        Ok(server) => server,
        Err(error) => {
            client.endpoint.close().await;
            return Err(error);
        }
    };
    let router = Router::builder(server.endpoint.clone())
        .accept(BENCH_ALPN, Bench::new())
        .spawn();
    match Box::pin(negotiate(&client, &server)).await {
        Ok(negotiate_ms) => Ok((client, server, router, negotiate_ms)),
        Err(error) => {
            close_cell(&client.endpoint, router).await;
            Err(error)
        }
    }
}

/// The JSEP round between `client` and `server`, with the sessions attached: its milliseconds.
async fn negotiate(client: &WebRtcPeer, server: &WebRtcPeer) -> Result<f64, String> {
    let started = Instant::now();
    let (pending_offer, offer) = offer_with(client.id, &IceConfig::host_only())
        .await
        .map_err(|error| format!("offer failed: {error:#}"))?;
    let (pending_answer, answer) = answer_with(server.id, &offer, &IceConfig::host_only())
        .await
        .map_err(|error| format!("answer failed: {error:#}"))?;
    let (client_session, server_session) = tokio::join!(
        pending_offer.complete(&answer, JSEP_DEADLINE),
        pending_answer.complete(JSEP_DEADLINE),
    );
    client
        .transport
        .attach(
            server.id,
            client_session.map_err(|error| format!("client complete failed: {error:#}"))?,
        )
        .map_err(|error| format!("client attach failed: {error:#}"))?;
    server
        .transport
        .attach(
            client.id,
            server_session.map_err(|error| format!("server complete failed: {error:#}"))?,
        )
        .map_err(|error| format!("server attach failed: {error:#}"))?;
    Ok(started.elapsed().as_secs_f64() * 1000.0)
}

/// Close the client endpoint of a cell and shut the router of its server down, which closes the
/// server endpoint. A dropped endpoint makes iroh log an error and abort its connections, in a
/// bench run as in a test. The cell has measured or failed on its own: a router that failed to
/// shut down changes neither.
async fn close_cell(client: &Endpoint, router: Router) {
    client.close().await;
    drop(router.shutdown().await);
}

/// Bind the client and the server of a cell, and close the client when the server does not bind.
async fn bind_two<F: Future<Output = Result<Endpoint, String>>>(
    bind: impl Fn() -> F,
) -> Result<(Endpoint, Endpoint), String> {
    let client = bind().await?;
    match bind().await {
        Ok(server) => Ok((client, server)),
        Err(error) => {
            client.close().await;
            Err(error)
        }
    }
}

/// Serve [`Bench`] on `server`, run `measure` from `client` against `addr`, and close both
/// endpoints whatever `measure` returns.
async fn bench_between<T, F: Future<Output = Result<T, String>>>(
    client: Endpoint,
    server: Endpoint,
    addr: EndpointAddr,
    measure: impl FnOnce(Endpoint, EndpointAddr) -> F,
) -> Result<T, String> {
    let router = Router::builder(server)
        .accept(BENCH_ALPN, Bench::new())
        .spawn();
    let result = measure(client.clone(), addr).await;
    close_cell(&client, router).await;
    result
}

/// [`bench_between`] for two endpoints that are dialed by their IP address.
async fn bench_udp<T, F: Future<Output = Result<T, String>>>(
    client: Endpoint,
    server: Endpoint,
    measure: impl FnOnce(Endpoint, EndpointAddr) -> F,
) -> Result<T, String> {
    match ip_addr(&server) {
        Ok(addr) => bench_between(client, server, addr, measure).await,
        Err(error) => {
            client.close().await;
            server.close().await;
            Err(error)
        }
    }
}

fn webrtc_addr(server: &WebRtcPeer) -> EndpointAddr {
    EndpointAddr::from_parts(server.id, [TransportAddr::Custom(custom_addr(server.id))])
}

/// str0m at both ends: JSEP in memory, then the data channel is the only path.
pub(crate) async fn habilis_network_native_native_webrtc(args: &Args) -> Outcome {
    let run = async {
        let (client, server, router, negotiate_ms) = Box::pin(webrtc_pair()).await?;
        let measured = async {
            let samples = rounds(&client.endpoint, webrtc_addr(&server), args).await?;
            Measured::summarize(negotiate_ms, samples)
        }
        .await;
        close_cell(&client.endpoint, router).await;
        measured
    };
    Box::pin(run).await.into()
}

/// The engine's wiring for a native peer: `UDP` on loopback, the `WebRTC`
/// transport registered beside it, the selector that prefers direct UDP.
async fn engine_shaped() -> Result<Endpoint, String> {
    let key = SecretKey::generate();
    let transport = WebRtcTransport::new(key.public());
    let handle = WebRtcHandle::new(Arc::clone(&transport));
    loopback_builder()?
        .secret_key(key)
        .add_custom_transport(transport)
        .path_selector(handle.path_selector())
        .bind()
        .await
        .map_err(|error| format!("bind failed: {error:#}"))
}

pub(crate) async fn habilis_network_native_native(args: &Args) -> Outcome {
    ip_pair(args, engine_shaped).await
}

/// Plain iroh on loopback UDP, nothing registered.
async fn vanilla() -> Result<Endpoint, String> {
    loopback_builder()?
        .bind()
        .await
        .map_err(|error| format!("bind failed: {error:#}"))
}

pub(crate) async fn iroh_native_native(args: &Args) -> Outcome {
    ip_pair(args, vanilla).await
}

/// Two endpoints from `bind`, dialed by their IP address.
async fn ip_pair<F: Future<Output = Result<Endpoint, String>>>(
    args: &Args,
    bind: impl Fn() -> F,
) -> Outcome {
    let run = async {
        let (client, server) = bind_two(bind).await?;
        bench_udp(client, server, |client, addr| async move {
            let samples = rounds(&client, addr, args).await?;
            Measured::summarize(0.0, samples)
        })
        .await
    };
    run.await.into()
}

/// The ladder's UDP cell: plain iroh on loopback, throughput and round trips.
pub(crate) async fn ladder_udp(args: &Args) -> Outcome {
    let run = async {
        let (client, server) = bind_two(vanilla).await?;
        bench_udp(client, server, |client, addr| async move {
            ladder_measure(&client, addr, args, 0.0).await
        })
        .await
    };
    run.await.into()
}

/// The ladder's `WebRTC` cell: str0m at both ends, the data channel the only
/// path, throughput and round trips.
pub(crate) async fn ladder_webrtc(args: &Args) -> Outcome {
    let run = async {
        let (client, server, router, negotiate_ms) = Box::pin(webrtc_pair()).await?;
        let measured =
            ladder_measure(&client.endpoint, webrtc_addr(&server), args, negotiate_ms).await;
        close_cell(&client.endpoint, router).await;
        measured
    };
    Box::pin(run).await.into()
}

/// The ladder's relay cell: two endpoints with no UDP transport, one local
/// relay between them, throughput and round trips.
pub(crate) async fn ladder_relay(args: &Args) -> Outcome {
    let run = async {
        let (relay_url, _relay) = test_relay::spawn_plain()
            .await
            .map_err(|error| format!("the local relay failed: {error:#}"))?;
        let bind = || async {
            Endpoint::builder(presets::Minimal)
                .relay_mode(RelayMode::custom([relay_url.clone()]))
                .clear_ip_transports()
                .bind()
                .await
                .map_err(|error| format!("bind failed: {error:#}"))
        };
        let (client, server) = bind_two(bind).await?;
        let addr = EndpointAddr::new(server.id()).with_relay_url(relay_url.clone());
        bench_between(client, server, addr, |client, addr| async move {
            ladder_measure(&client, addr, args, 0.0).await
        })
        .await
    };
    Box::pin(run).await.into()
}

#[cfg(test)]
mod tests {
    use super::{
        Args, BENCH_ALPN, Outcome, bench_udp, ladder_relay, ladder_udp, ladder_webrtc, rounds,
        vanilla,
    };
    use crate::bench::Direction;
    use habilis_network_iroh_webrtc_transport::bench::MAX_TRANSFER_BYTES;

    /// An upload's throughput is the bulk it sent, not the token it got back.
    #[test]
    fn an_upload_sample_counts_the_bulk_it_sent() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let args = Args {
                only: Vec::new(),
                skip: Vec::new(),
                shuffle: false,
                seed: None,
                max_load: None,
                bytes: 64 * 1024,
                rounds: 1,
                direction: Direction::Up,
                list: false,
                json: None,
            };
            let client = vanilla().await.expect("bind the client");
            let server = vanilla().await.expect("bind the server");
            let args_ref = &args;

            let samples = bench_udp(client, server, |client, addr| async move {
                rounds(&client, addr, args_ref).await
            })
            .await
            .expect("the rounds run");

            let counted: Vec<usize> = samples.iter().map(|sample| sample.bytes).collect();
            assert!(
                counted.iter().all(|&bytes| bytes == args.bytes),
                "samples counted {counted:?} bytes, the upload sent {}",
                args.bytes
            );
        });
    }

    /// Bulk both ways at once moves twice the bulk, and the rate counts both.
    #[test]
    fn a_both_ways_sample_counts_both_directions() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let args = Args {
                only: Vec::new(),
                skip: Vec::new(),
                shuffle: false,
                seed: None,
                max_load: None,
                bytes: 64 * 1024,
                rounds: 1,
                direction: Direction::Both,
                list: false,
                json: None,
            };
            let client = vanilla().await.expect("bind the client");
            let server = vanilla().await.expect("bind the server");
            let args_ref = &args;

            let samples = bench_udp(client, server, |client, addr| async move {
                rounds(&client, addr, args_ref).await
            })
            .await
            .expect("the rounds run");

            let counted: Vec<usize> = samples.iter().map(|sample| sample.bytes).collect();
            assert!(
                counted.iter().all(|&bytes| bytes == 2 * args.bytes),
                "samples counted {counted:?} bytes, both directions moved {}",
                2 * args.bytes
            );
        });
    }

    /// The reply bytes a `Bench` server sends for one raw request header.
    async fn reply_to(mode: u8, wanted: u32) -> usize {
        let client = vanilla().await.expect("bind the client");
        let server = vanilla().await.expect("bind the server");
        bench_udp(client, server, |client, addr| async move {
            let connection = client
                .connect(addr, BENCH_ALPN)
                .await
                .map_err(|error| format!("connect: {error:#}"))?;
            let (mut send, mut recv) = connection
                .open_bi()
                .await
                .map_err(|error| format!("open a stream: {error:#}"))?;
            let mut head = vec![mode];
            head.extend_from_slice(&wanted.to_le_bytes());
            send.write_all(&head)
                .await
                .map_err(|error| format!("send the header: {error:#}"))?;
            let _ = send.finish();
            let mut buf = vec![0u8; 64 * 1024];
            let mut total = 0;
            while let Ok(Some(read)) = recv.read(&mut buf).await {
                total += read;
            }
            connection.close(0u32.into(), b"done");
            Ok(total)
        })
        .await
        .expect("the request runs")
    }

    #[test]
    fn a_bench_server_refuses_an_unknown_mode() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // The server logs each refusal it sends, and this test asks for one.
            ::habilis_network_test_tracing::expect_warn(
                "iroh::protocol",
                "refused request: mode 7",
            );
            assert_eq!(reply_to(7, 1024).await, 0);
        });
    }

    #[test]
    fn a_bench_server_refuses_a_reply_past_the_transfer_ceiling() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let past = u32::try_from(MAX_TRANSFER_BYTES + 1).expect("the ceiling fits in u32");
            ::habilis_network_test_tracing::expect_warn(
                "iroh::protocol",
                "refused request: mode 0",
            );
            assert_eq!(reply_to(0, past).await, 0);
        });
    }

    fn small_args() -> Args {
        Args {
            only: Vec::new(),
            skip: Vec::new(),
            shuffle: false,
            seed: None,
            max_load: None,
            bytes: 64 * 1024,
            rounds: 2,
            direction: Direction::Down,
            list: false,
            json: None,
        }
    }

    /// The ladder's UDP cell carries both measurements: the transfer rounds
    /// and the 1000 round trips after 50 warm-up probes, on the UDP path.
    #[test]
    fn the_ladder_udp_cell_measures_throughput_and_round_trips_on_udp() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let Outcome::Ok(measured) = ladder_udp(&small_args()).await else {
                panic!("the ladder udp cell did not measure");
            };

            assert_eq!(measured.path, "udp");
            let rtt = measured.rtt.expect("round-trip percentiles");
            assert!(rtt.p50_ms > 0.0 && rtt.p99_ms >= rtt.p50_ms);
        });
    }

    /// The ladder's `WebRTC` cell is on the data channel, and measures both.
    #[test]
    fn the_ladder_webrtc_cell_measures_throughput_and_round_trips_on_webrtc() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let Outcome::Ok(measured) = ladder_webrtc(&small_args()).await else {
                panic!("the ladder webrtc cell did not measure");
            };

            assert_eq!(measured.path, "webrtc");
            assert!(measured.rtt.is_some());
        });
    }

    /// With no UDP transport on either side and a local relay between them, the
    /// relay is the only path there is, and the cell says so.
    #[test]
    fn the_ladder_relay_cell_is_on_the_relay_path_with_round_trips() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let Outcome::Ok(measured) = ladder_relay(&small_args()).await else {
                panic!("the ladder relay cell did not measure");
            };

            assert_eq!(measured.path, "relay");
            assert!(measured.rtt.is_some());
        });
    }
}
