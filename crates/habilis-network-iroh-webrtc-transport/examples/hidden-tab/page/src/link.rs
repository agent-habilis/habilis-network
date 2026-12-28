//! The link of the page to the native peer.

use std::sync::Arc;
use std::time::Duration;

use habilis_network_iroh_webrtc_transport::iroh::endpoint::{
    Connection, ConnectionError, IdleTimeout, QuicTransportConfig, presets,
};
use habilis_network_iroh_webrtc_transport::iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, SecretKey, TransportAddr,
};
use habilis_network_iroh_webrtc_transport::iroh_base::RelayUrl;
use habilis_network_iroh_webrtc_transport::{
    BrowserHubTransport, IceServers, MAX_ENVELOPE_BYTES, SignalEnvelope, WebRtcHandle,
    browser_offer, custom_addr,
};
use wasm_bindgen::prelude::{JsValue, wasm_bindgen};

const SIGNAL_ALPN: &[u8] = b"hidden-tab/signal";
const DATA_ALPN: &[u8] = b"hidden-tab/data";

fn js_error(context: &str, error: &dyn std::fmt::Display) -> JsValue {
    JsValue::from_str(&format!("{context}: {error}"))
}

/// The page's end of the link. Dropping it tears the link down, so the page keeps it.
#[wasm_bindgen]
#[derive(Debug)]
pub struct Link {
    // Shared with the handle of the data endpoint, which routes the datagrams to the session.
    hub: Arc<BrowserHubTransport>,
    remote: EndpointId,
    _signalling: Endpoint,
    _data: Endpoint,
    connection: Connection,
}

#[wasm_bindgen]
impl Link {
    /// The `RTCPeerConnection` of the session, for the page to watch its states.
    #[wasm_bindgen(js_name = "peerConnection")]
    #[must_use]
    pub fn peer_connection(&self) -> Option<web_sys::RtcPeerConnection> {
        self.hub.peer_connection(&self.remote)
    }

    /// Send 1 datagram, and say how that went. A send wakes the driver of the connection.
    #[wasm_bindgen(js_name = "sendDatagram")]
    #[must_use]
    pub fn send_datagram(&self) -> String {
        let sent = self.connection.send_datagram(vec![0].into());
        sent.map_or_else(|error| error.to_string(), |()| "ok".to_owned())
    }

    /// Why the connection closed, or nothing.
    #[wasm_bindgen(js_name = "closeReason")]
    #[must_use]
    pub fn close_reason(&self) -> Option<String> {
        let reason: Option<ConnectionError> = self.connection.close_reason();
        reason.map(|error| error.to_string())
    }

    /// Close the connection from this end.
    pub fn close(&self) {
        self.connection.close(1u32.into(), b"given up");
    }
}

/// Join the native peer. `on_event(kind, detail)` hears `datagram`, `closed` and, each second,
/// `beat`.
///
/// A timeout or interval of 0 leaves iroh's default.
///
/// # Errors
/// The ticket does not parse, or any step of the join fails.
#[wasm_bindgen]
pub async fn join(
    id: String,
    relay: String,
    idle_ms: u32,
    keep_alive_ms: u32,
    on_event: js_sys::Function,
) -> Result<Link, JsValue> {
    console_error_panic_hook::set_once();
    let room_id: EndpointId = id
        .parse()
        .map_err(|error| js_error("parse the id", &error))?;
    let relay: RelayUrl = relay
        .parse()
        .map_err(|error| js_error("parse the relay", &error))?;

    let key = SecretKey::generate();
    let local = key.public();
    let builder = Endpoint::builder(presets::Minimal).secret_key(key.clone());
    let builder = builder.relay_mode(RelayMode::custom([relay.clone()]));
    let signalling: Endpoint = builder
        .bind()
        .await
        .map_err(|error| js_error("bind the signalling endpoint", &error))?;
    signalling.online().await;

    let hub = BrowserHubTransport::new(local);
    let handle = WebRtcHandle::new(Arc::clone(&hub));
    let remote = negotiate(
        &signalling,
        EndpointAddr::new(room_id).with_relay_url(relay),
        local,
        &hub,
    )
    .await?;

    let mut config = QuicTransportConfig::builder();
    if idle_ms > 0 {
        let idle: IdleTimeout = Duration::from_millis(u64::from(idle_ms))
            .try_into()
            .map_err(|error| js_error("the idle timeout", &error))?;
        config = config.max_idle_timeout(Some(idle));
    }
    if keep_alive_ms > 0 {
        let interval = Duration::from_millis(u64::from(keep_alive_ms));
        config = config
            .keep_alive_interval(interval)
            .default_path_keep_alive_interval(interval);
    }
    let builder = Endpoint::builder(presets::Minimal).secret_key(key);
    let builder = builder.relay_mode(RelayMode::Disabled);
    let builder = builder.add_custom_transport(handle.transport());
    let builder = builder.path_selector(handle.path_selector());
    let builder = builder.transport_config(config.build());
    let data: Endpoint = builder
        .bind()
        .await
        .map_err(|error| js_error("bind the data endpoint", &error))?;

    let target = EndpointAddr::from_parts(remote, [TransportAddr::Custom(custom_addr(remote))]);
    let connection = data
        .connect(target, DATA_ALPN)
        .await
        .map_err(|error| js_error("dial the peer", &error))?;

    watch(connection.clone(), on_event);

    Ok(Link {
        hub,
        remote,
        _signalling: signalling,
        _data: data,
        connection,
    })
}

/// Report each datagram, the reason that the connection closed for, and a beat each second.
fn watch(connection: Connection, on_event: js_sys::Function) {
    let report = |on_event: &js_sys::Function, kind: &str, detail: &str| {
        let _ = on_event.call2(&JsValue::NULL, &kind.into(), &detail.into());
    };
    beat(connection.clone(), on_event.clone());
    let reader = connection.clone();
    let on_datagram = on_event.clone();
    wasm_bindgen_futures::spawn_local(async move {
        while let Ok(datagram) = reader.read_datagram().await {
            report(
                &on_datagram,
                "datagram",
                &String::from_utf8_lossy(&datagram),
            );
        }
    });
    wasm_bindgen_futures::spawn_local(async move {
        let reason = connection.closed().await;
        report(&on_event, "closed", &reason.to_string());
    });
}

/// Each second, say what the connection counts and whether it is closed. It sleeps with
/// `n0_future`, the timer that drives the `QUIC` connection, so that a beat that stops shows that
/// this timer stopped. `close_reason` is read here, apart from the `closed` future.
fn beat(connection: Connection, on_event: js_sys::Function) {
    wasm_bindgen_futures::spawn_local(async move {
        loop {
            n0_future::time::sleep(Duration::from_secs(1)).await;
            let stats = connection.stats();
            let paths = connection.paths();
            let round_trips = paths.iter().map(|path| path.rtt());
            let rtt: Duration = round_trips.max().unwrap_or_default();
            let reason: Option<ConnectionError> = connection.close_reason();
            let closed: String = reason.map_or_else(|| "no".to_owned(), |error| error.to_string());
            let detail = format!(
                "tx={} rx={} rtt_ms={} closed={closed}",
                stats.udp_tx.datagrams,
                stats.udp_rx.datagrams,
                rtt.as_millis(),
            );
            let _ = on_event.call2(&JsValue::NULL, &"beat".into(), &detail.into());
        }
    });
}

/// Swap 1 envelope each way over the relay, and attach the session.
async fn negotiate(
    signalling: &Endpoint,
    room: EndpointAddr,
    local: EndpointId,
    hub: &BrowserHubTransport,
) -> Result<EndpointId, JsValue> {
    let connection = signalling
        .connect(room, SIGNAL_ALPN)
        .await
        .map_err(|error| js_error("dial the signalling lane", &error))?;
    let remote = connection.remote_id();
    let (mut send, mut receive) = connection
        .open_bi()
        .await
        .map_err(|error| js_error("open the signal stream", &error))?;
    let (pending, offer) = browser_offer(local, &IceServers::default()).await?;
    let encoded = serde_json::to_vec(&offer).map_err(|error| js_error("encode", &error))?;
    send.write_all(&encoded)
        .await
        .map_err(|error| js_error("write the offer", &error))?;
    send.finish()
        .map_err(|error| js_error("finish the offer", &error))?;
    let raw = receive
        .read_to_end(MAX_ENVELOPE_BYTES)
        .await
        .map_err(|error| js_error("read the answer", &error))?;
    let answer: SignalEnvelope =
        serde_json::from_slice(&raw).map_err(|error| js_error("decode the answer", &error))?;
    let session = pending.complete(hub, &answer).await?;
    if session.remote != remote {
        return Err(JsValue::from_str("the answer names a different endpoint"));
    }
    connection.close(0u32.into(), b"jsep done");
    Ok(remote)
}
