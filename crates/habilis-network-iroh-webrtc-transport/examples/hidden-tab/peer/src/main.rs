//! The native end of the hidden-tab diagnosis.
//!
//! It answers the page's JSEP offer over a relay, accepts 1 QUIC connection that only a `WebRTC`
//! data channel can carry, sends 1 datagram per second on it, and logs what it sees with
//! wall-clock times on stderr. Stdout carries the ticket only.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use habilis_network_iroh_webrtc_transport::iroh::endpoint::{
    Connection, IdleTimeout, QuicTransportConfig, presets,
};
use habilis_network_iroh_webrtc_transport::iroh::protocol::{AcceptError, ProtocolHandler, Router};
use habilis_network_iroh_webrtc_transport::iroh::{Endpoint, EndpointId, RelayMode, SecretKey};
use habilis_network_iroh_webrtc_transport::iroh_base::RelayUrl;
use habilis_network_iroh_webrtc_transport::{
    IceConfig, MAX_ENVELOPE_BYTES, SignalEnvelope, WebRtcHandle, WebRtcTransport, answer_with,
};
use tokio::{signal, time};

const SIGNAL_ALPN: &[u8] = b"hidden-tab/signal";
const DATA_ALPN: &[u8] = b"hidden-tab/data";
const DEFAULT_RELAY: &str = "https://nyc-relay1.agent-habilis.com/";
const JSEP_DEADLINE: Duration = Duration::from_secs(20);

#[derive(Debug, Clone)]
struct SignalAcceptor {
    handle: WebRtcHandle,
    local: EndpointId,
}

impl SignalAcceptor {
    async fn answer_one(&self, connection: &Connection) -> Result<()> {
        let remote = connection.remote_id();
        let (mut send, mut receive) = connection.accept_bi().await?;
        let raw = receive.read_to_end(MAX_ENVELOPE_BYTES).await?;
        let offer: SignalEnvelope = serde_json::from_slice(&raw)?;
        let (pending, answer) = answer_with(self.local, &offer, &IceConfig::default()).await?;
        send.write_all(&serde_json::to_vec(&answer)?).await?;
        send.finish()?;
        let completion = Box::pin(pending.complete(JSEP_DEADLINE));
        let session = completion.await?;
        self.handle.attach(remote, session)?;
        tracing::info!(%remote, "session attached");
        connection.closed().await;
        Ok(())
    }
}

impl ProtocolHandler for SignalAcceptor {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        if let Err(error) = Box::pin(self.answer_one(&connection)).await {
            tracing::warn!(%error, "the JSEP round failed");
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct DataAcceptor;

impl ProtocolHandler for DataAcceptor {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        tracing::info!("data connection accepted");
        let mut ticker = time::interval(Duration::from_secs(1));
        let mut sequence: u64 = 0;
        let mut received = 0;
        loop {
            tokio::select! {
                reason = connection.closed() => {
                    tracing::info!(%reason, "data connection closed");
                    return Ok(());
                }
                _ = ticker.tick() => {
                    sequence += 1;
                    let payload: Vec<u8> = sequence.to_string().into_bytes();
                    let sent = connection.send_datagram(payload.into());
                    let total = connection.stats().udp_rx.datagrams;
                    tracing::info!(
                        sequence,
                        send_ok = sent.is_ok(),
                        received_since_last = total - received,
                        "tick"
                    );
                    received = total;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Args {
    idle: Option<Duration>,
    keep_alive: Option<Duration>,
}

fn parse_args() -> Result<Args> {
    let mut parsed = Args::default();
    let mut rest = std::env::args().skip(1);
    while let Some(flag) = rest.next() {
        let value: u64 = rest.next().context("a flag without a value")?.parse()?;
        match flag.as_str() {
            "--idle-secs" => parsed.idle = Some(Duration::from_secs(value)),
            "--keep-alive-secs" => parsed.keep_alive = Some(Duration::from_secs(value)),
            other => bail!("unknown flag {other}"),
        }
    }
    Ok(parsed)
}

fn transport_config(args: Args) -> Result<QuicTransportConfig> {
    let mut builder = QuicTransportConfig::builder();
    if let Some(idle) = args.idle {
        let idle: IdleTimeout = idle.try_into()?;
        builder = builder.max_idle_timeout(Some(idle));
    }
    if let Some(interval) = args.keep_alive {
        builder = builder
            .keep_alive_interval(interval)
            .default_path_keep_alive_interval(interval);
    }
    Ok(builder.build())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(
            "info,hidden_tab_peer=debug,habilis_network_iroh_webrtc_transport=debug,is=debug",
        ))
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();

    // The harness holds stdin open, so its end means that the harness is gone.
    std::thread::spawn(|| {
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        std::process::exit(0);
    });

    let args = parse_args()?;
    tracing::info!(?args, "starting");

    let key = SecretKey::generate();
    let id = key.public();
    let transport = WebRtcTransport::new(id);
    let handle = WebRtcHandle::new(Arc::clone(&transport));

    let relay: RelayUrl = DEFAULT_RELAY.parse()?;
    let builder = Endpoint::builder(presets::Minimal).secret_key(key.clone());
    let builder = builder.relay_mode(RelayMode::custom([relay]));
    let signalling: Endpoint = builder
        .bind()
        .await
        .context("bind the signalling endpoint")?;
    let builder = Endpoint::builder(transport.preset()).secret_key(key);
    let builder = builder.transport_config(transport_config(args)?);
    let data: Endpoint = builder.bind().await.context("bind the data endpoint")?;

    time::timeout(Duration::from_secs(20), signalling.online())
        .await
        .context("no relay reached")?;
    let acceptor = SignalAcceptor {
        handle: handle.clone(),
        local: id,
    };
    let builder = Router::builder(signalling.clone()).accept(SIGNAL_ALPN, acceptor);
    let signal_router = builder.spawn();
    let builder = Router::builder(data).accept(DATA_ALPN, DataAcceptor);
    let data_router = builder.spawn();

    let address = signalling.addr();
    let relay_url: &RelayUrl = address
        .relay_urls()
        .next()
        .context("the endpoint has no relay")?;
    println!("ticket {id} {relay_url}");

    let census = tokio::spawn(async move {
        let mut last = 0;
        loop {
            time::sleep(Duration::from_millis(100)).await;
            let now = handle.session_count();
            if now != last {
                tracing::info!(sessions = now, "webrtc session count changed");
                last = now;
            }
        }
    });

    signal::ctrl_c().await?;
    census.abort();
    data_router.shutdown().await?;
    signal_router.shutdown().await?;
    Ok(())
}
