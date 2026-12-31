use crate::native::remote_watch::RemoteWatch;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use iroh::EndpointId;
use str0m::channel::ChannelId;
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc, RtcError};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

use super::channel_ready_target::ChannelReadyTarget;
use super::inbound_packet::InboundPacket;
use super::jsep_error::JsepError;
use super::negotiated_session::NegotiatedSession;
use super::session_registry::SessionRegistry;
use crate::connection_phase::ConnectionPhase;
use crate::verdict::{WatchStep, disconnected_since, watch_step};

use std::{io, net};
use tokio::time;
/// Consecutive receive errors a live session tolerates before giving up. Sized
/// to ride out a burst of ICMP port-unreachables (one per dead STUN server,
/// which Windows surfaces here) while still ending a session whose socket has
/// genuinely stopped reading. Any successful receive resets the count.
const MAX_CONSECUTIVE_RECV_ERRORS: usize = 32;

/// How often str0m reports the selected candidate pair of a session.
const STATS_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) fn build_rtc(now: Instant) -> Rtc {
    Rtc::builder()
        // the TLS provider is shared by every connection the driver makes
        .set_crypto_provider(Arc::new(str0m_aws_lc_rs::default_provider()))
        // The events say where each session sends now (`RemoteWatch`).
        .set_stats_interval(Some(STATS_INTERVAL))
        .build(now)
}

/// Binds an ephemeral UDP socket for the str0m session, on `bind_ip`. When the bind is
/// unspecified, advertise a non-loopback interface address so the single
/// (vanilla-ICE) host candidate is reachable beyond this machine; the
/// loopback fallback is what makes same-host tests work. A bind on a specific address,
/// loopback included, advertises that address.
pub(crate) async fn bind_ephemeral_udp(
    bind_ip: net::IpAddr,
) -> io::Result<(UdpSocket, SocketAddr)> {
    let socket = UdpSocket::bind((bind_ip, 0)).await?;
    let local = socket.local_addr()?;
    let ip: net::IpAddr = if local.ip().is_unspecified() {
        let mut interfaces = if_addrs::get_if_addrs().ok().into_iter().flatten();
        let external = interfaces.find(|iface| {
            let ip = iface.addr.ip();
            !iface.is_loopback() && ip.is_ipv4()
        });
        external.map_or(Ipv4Addr::LOCALHOST.into(), |iface| iface.addr.ip())
    } else {
        local.ip()
    };
    Ok((socket, SocketAddr::new(ip, local.port())))
}

pub(crate) fn add_host_candidate(rtc: &mut Rtc, advertised: SocketAddr) -> Result<(), JsepError> {
    let candidate =
        Candidate::host(advertised, "udp").map_err(JsepError::engine("ICE host candidate"))?;
    rtc.add_local_candidate(candidate);
    Ok(())
}

/// Ask STUN what this socket looks like from outside and, if anything
/// answers, offer that as a server-reflexive candidate too.
///
/// This is what lifts the transport off the LAN. `str0m` gathers nothing on
/// its own, so without this the SDP carries a single host candidate on a
/// private interface and two peers behind different NATs never meet.
///
/// A failure here is logged and swallowed: the host candidate still stands,
/// and the relay fallback covers what ICE cannot reach.
pub(crate) async fn add_reflexive_candidate(
    rtc: &mut Rtc,
    socket: &UdpSocket,
    base: SocketAddr,
    config: &super::ice_config::IceConfig,
) -> bool {
    let Some(reflexive) = super::stun::gather_reflexive(socket, config).await else {
        return false;
    };
    // A NAT that does not translate reports the base back; adding it again
    // would just duplicate the host candidate.
    if reflexive == base {
        tracing::debug!(%reflexive, "reflexive address equals the base; not on a NAT");
        return false;
    }
    // str0m rejects a reflexive/base pair on different IP versions, so a v6
    // answer for a v4 socket surfaces here as an error rather than a candidate
    // that never pairs.
    match Candidate::server_reflexive(reflexive, base, "udp") {
        Ok(candidate) => {
            rtc.add_local_candidate(candidate);
            tracing::debug!(%reflexive, %base, "added a server-reflexive candidate");
            true
        }
        Err(error) => {
            tracing::debug!(%error, "str0m rejected the reflexive candidate");
            false
        }
    }
}

/// Drives ICE/DTLS/SCTP until the data channel opens. Returns the open
/// channel's id (the answerer learns it from the `ChannelOpen` event).
pub(crate) async fn drive_until_channel_ready(
    rtc: &mut Rtc,
    socket: &UdpSocket,
    advertised: SocketAddr,
    target: &ChannelReadyTarget,
    deadline: Duration,
) -> Result<ChannelId, JsepError> {
    let give_up = Instant::now() + deadline;
    let mut buffer = vec![0u8; 2000];
    let mut next_wake = Instant::now();
    let mut opened: Option<ChannelId> = None;
    let mut noise = HandshakeNoise::default();

    while Instant::now() < give_up {
        let sleep_for = next_wake
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1))
            .min(Duration::from_millis(50));

        tokio::select! {
            () = time::sleep(sleep_for) => {
                rtc.handle_input(Input::Timeout(Instant::now()))
                    .map_err(JsepError::engine("str0m timeout input"))?;
            }
            received = socket.recv_from(&mut buffer) => {
                // Never fatal, for the reason the STUN gather sharing this
                // socket is not: Windows reports an ICMP port-unreachable from
                // a dead server as a receive error, and several dead servers
                // burst them. The deadline already bounds this loop, and the
                // pause keeps a persistent error from spinning it hot.
                let (len, src) = match received {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::debug!(%error, "transient error reading during the JSEP handshake");
                        noise.recv_errors += 1;
                        time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };
                if len == 0 {
                    continue;
                }
                // The destination must be the advertised candidate address,
                // not the socket's 0.0.0.0 bind — str0m matches it against
                // its local ICE candidate.
                //
                // This socket is reachable by anything that can route to the
                // host candidate we advertised in the SDP, so an unparseable
                // datagram says nothing about the peer we are negotiating
                // with: a port scanner, a late reply from the STUN gather
                // sharing this socket, or any stray sender produces one, and
                // failing the handshake hands all of them a way to break it.
                // The live-session loop below already treats such a datagram
                // as noise; this loop disagreeing with it was the bug.
                //
                // What the old bail did buy was a *named* failure instead of a
                // silent timeout, so the count is carried to the deadline and
                // reported there.
                let Ok(receive) = Receive::new(Protocol::Udp, src, advertised, &buffer[..len]) else {
                    if super::stun::is_plain_stun_response(&buffer[..len]) {
                        tracing::trace!(%src, "ignoring a late STUN gather reply during the handshake");
                    } else {
                        tracing::debug!(%src, len, "ignoring an unparseable datagram during the handshake");
                        noise.unparseable += 1;
                        noise.last_source = Some(src);
                    }
                    continue;
                };
                rtc.handle_input(Input::Receive(Instant::now(), receive))
                    .map_err(JsepError::engine("str0m receive input"))?;
            }
        }

        loop {
            match rtc
                .poll_output()
                .map_err(JsepError::engine("str0m poll_output"))?
            {
                Output::Timeout(wake) => {
                    next_wake = wake;
                    break;
                }
                Output::Transmit(transmit) => {
                    let _ = socket
                        .send_to(&transmit.contents, transmit.destination)
                        .await;
                }
                Output::Event(Event::ChannelOpen(id, _)) => match target {
                    ChannelReadyTarget::Offerer(expected) if id == *expected => {
                        opened = Some(id);
                    }
                    ChannelReadyTarget::Offerer(_) => {}
                    ChannelReadyTarget::Answerer => {
                        opened = Some(id);
                    }
                },
                Output::Event(
                    Event::Connected
                    | Event::IceConnectionStateChange(_)
                    | Event::MediaAdded(_)
                    | Event::MediaData(_)
                    | Event::MediaChanged(_)
                    | Event::ChannelData(_)
                    | Event::ChannelClose(_)
                    | Event::ChannelBufferedAmountLow(_)
                    | Event::PeerStats(_)
                    | Event::MediaIngressStats(_)
                    | Event::MediaEgressStats(_)
                    | Event::EgressBitrateEstimate(_)
                    | Event::KeyframeRequest(_)
                    | Event::StreamPaused(_)
                    | Event::SenderFeedback(_)
                    | Event::RtpPacket(_)
                    | Event::AppSpecificFeedback(_)
                    | Event::Closed
                    | Event::RawPacket(_)
                    | _,
                ) => {}
            }
        }

        // Return only after the drain hit `Timeout`: quitting mid-drain
        // would swallow queued transmits (notably the DCEP ACK the remote
        // offerer is waiting on to open its side of the channel).
        if let Some(id) = opened {
            return Ok(id);
        }
    }

    Err(noise.into_timeout_error())
}

/// What the handshake loop ignored while it waited, so a timeout can say
/// whether anything was arriving and from where. Tolerating a stray datagram
/// must not cost the named failure the old fail-fast gave.
#[derive(Default)]
struct HandshakeNoise {
    unparseable: usize,
    recv_errors: usize,
    last_source: Option<SocketAddr>,
}

impl HandshakeNoise {
    fn into_timeout_error(self) -> JsepError {
        let detail = match (self.unparseable, self.recv_errors) {
            (0, 0) => String::new(),
            (unparseable, errors) => {
                let from = self.last_source.map_or_else(
                    || String::from("no source recorded"),
                    |src| format!("last from {src}"),
                );
                format!(
                    "; ignored {unparseable} unparseable datagrams ({from}) and {errors} receive errors"
                )
            }
        };
        JsepError::Timeout { detail }
    }
}

enum SessionEnd {
    Closed(&'static str),
    Failed(anyhow::Error),
}

/// Per-session driver: pumps the sans-io `Rtc` between its UDP socket, the
/// bounded outbound queue, and the shared inbound fan-in until the channel
/// closes or ICE gives up, then removes itself from the registry.
pub(crate) async fn drive_session(
    session: NegotiatedSession,
    remote: EndpointId,
    generation: u64,
    // the driver and the transport share the session registry
    registry: Arc<SessionRegistry>,
    mut out_rx: mpsc::Receiver<Bytes>,
    in_tx: mpsc::Sender<InboundPacket>,
    // the driver and the session handles share the drop counter
    dropped_rx: Arc<AtomicU64>,
) {
    let NegotiatedSession {
        mut rtc,
        socket,
        channel_id,
        advertised,
        remote: watch,
    } = session;
    let mut buffer = vec![0u8; 2000];
    let mut next_wake = Instant::now();
    let mut consecutive_recv_errors: usize = 0;
    let mut disconnected_at: Option<Instant> = None;

    let end = loop {
        let sleep_for = next_wake
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1))
            .min(Duration::from_millis(100));

        tokio::select! {
            () = time::sleep(sleep_for) => {
                if let Err(error) = rtc.handle_input(Input::Timeout(Instant::now())) {
                    break SessionEnd::Failed(error.into());
                }
            }
            received = socket.recv_from(&mut buffer) => {
                // A single receive error must not tear down a working session:
                // this is the socket the STUN gather shares, and Windows
                // reports an ICMP port-unreachable from a dead server as one.
                // A *persistent* error still ends the session, since a socket
                // that never reads again is not one to keep pumping.
                let (len, src) = match received {
                    Ok(pair) => {
                        consecutive_recv_errors = 0;
                        pair
                    }
                    Err(error) => {
                        consecutive_recv_errors += 1;
                        if consecutive_recv_errors >= MAX_CONSECUTIVE_RECV_ERRORS {
                            break SessionEnd::Failed(anyhow::Error::new(error).context(
                                "session UDP socket failed repeatedly",
                            ));
                        }
                        time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };
                if len == 0 {
                    continue;
                }
                let Ok(receive) = Receive::new(Protocol::Udp, src, advertised, &buffer[..len]) else {
                    continue;
                };
                if let Err(error) = rtc.handle_input(Input::Receive(Instant::now(), receive)) {
                    break SessionEnd::Failed(error.into());
                }
            }
            outbound = out_rx.recv() => {
                let Some(datagram) = outbound else {
                    // Detached. Close DTLS so the far side ends its session
                    // now, not when ICE consent times out. (str0m's data
                    // channel close is local only: it sends no reset.)
                    let _ = rtc.close();
                    flush_transmits(&mut rtc, &socket).await;
                    break SessionEnd::Closed("detached");
                };
                if let Some(mut channel) = rtc.channel(channel_id) {
                    // One QUIC datagram = one binary SCTP message; boundaries
                    // are preserved end to end, so no framing header.
                    if channel.write(true, &datagram).is_err() {
                        // The channel refused the write (e.g. buffer full or
                        // closing): drop the datagram, QUIC retransmits.
                        let total = dropped_rx.fetch_add(1, Ordering::Relaxed) + 1;
                        super::note_dropped::note_dropped(&remote, total, "channel write refused");
                    }
                }
            }
        }

        match pump_outputs(
            &mut rtc,
            &socket,
            channel_id,
            remote,
            &in_tx,
            &mut disconnected_at,
            &watch,
        )
        .await
        {
            Ok(wake) => next_wake = wake,
            Err(end) => break end,
        }
        // ICE can come back from `disconnected` by itself: the session ends when it has stayed so for the grace,
        // the same rule as the browser hub.
        if let Some(since) = disconnected_at {
            let elapsed_ms = since.elapsed().as_secs_f64() * 1000.0;
            if watch_step(ConnectionPhase::Disconnected, elapsed_ms) == WatchStep::Remove {
                break SessionEnd::Closed("ICE disconnected past the grace");
            }
        }
    };

    match end {
        SessionEnd::Closed(reason) => {
            tracing::debug!(%remote, reason, "webrtc session closed");
        }
        SessionEnd::Failed(error) => {
            tracing::warn!(%remote, "webrtc session failed: {error:#}");
        }
    }
    let dropped_total = dropped_rx.load(Ordering::Relaxed);
    if dropped_total > 0 {
        tracing::info!(%remote, dropped_total, "webrtc session dropped datagrams over its lifetime");
    }
    registry.remove_if_generation(&remote, generation);
}

/// The end of a session whose poll failed in DTLS with `first`.
///
/// In str0m 0.26.0, `poll_output` of dtls.rs turns a packet into `Timeout`, and the DTLS loop of
/// `do_poll_output` in lib.rs ends at it. The answer to the `close_notify` of the far side is such a
/// packet, so the loop ends before it reads `CloseNotify`. A send of SCTP that waits then goes to
/// the DTLS that has just closed, and fails before str0m reports [`Event::Closed`]. So the poll goes
/// on: with `Closed` the far side ended the session, and without it `first` did.
async fn end_after_dtls_error(rtc: &mut Rtc, socket: &UdpSocket, first: RtcError) -> SessionEnd {
    loop {
        match rtc.poll_output() {
            Ok(Output::Transmit(transmit)) => {
                let _ = socket
                    .send_to(&transmit.contents, transmit.destination)
                    .await;
            }
            Ok(Output::Event(event)) => {
                if matches!(event, Event::Closed) {
                    tracing::debug!(%first, "a send failed on the DTLS that the far side closed");
                    flush_transmits(rtc, socket).await;
                    return SessionEnd::Closed("closed by the far side");
                }
            }
            Ok(Output::Timeout(_)) | Err(_) => return SessionEnd::Failed(first.into()),
        }
    }
}

/// Send everything str0m has queued, ignoring events: after a local close the
/// channel's own close event comes first, and [`pump_outputs`] would stop
/// there, before the reset that tells the far side.
async fn flush_transmits(rtc: &mut Rtc, socket: &UdpSocket) {
    while let Ok(output) = rtc.poll_output() {
        match output {
            Output::Timeout(_) => return,
            Output::Transmit(transmit) => {
                let _ = socket
                    .send_to(&transmit.contents, transmit.destination)
                    .await;
            }
            Output::Event(_) => {}
        }
    }
}

async fn pump_outputs(
    rtc: &mut Rtc,
    socket: &UdpSocket,
    channel_id: ChannelId,
    remote: EndpointId,
    in_tx: &mpsc::Sender<InboundPacket>,
    disconnected_at: &mut Option<Instant>,
    watch: &RemoteWatch,
) -> Result<Instant, SessionEnd> {
    loop {
        let output = match rtc.poll_output() {
            Ok(output) => output,
            Err(error) => {
                if matches!(error, RtcError::Dtls(_)) {
                    return Err(end_after_dtls_error(rtc, socket, error).await);
                }
                return Err(SessionEnd::Failed(error.into()));
            }
        };
        match output {
            Output::Timeout(wake) => return Ok(wake),
            Output::Transmit(transmit) => {
                let _ = socket
                    .send_to(&transmit.contents, transmit.destination)
                    .await;
            }
            Output::Event(Event::ChannelData(data)) if data.id == channel_id => {
                let packet = InboundPacket {
                    from: remote,
                    payload: Bytes::from(data.data),
                };
                // Lossy on overflow, like the UDP it stands in for.
                let _ = in_tx.try_send(packet);
            }
            Output::Event(Event::ChannelClose(id)) if id == channel_id => {
                return Err(SessionEnd::Closed("data channel closed"));
            }
            Output::Event(Event::Closed) => {
                // The far side closed DTLS or SCTP: answer its close_notify, then end the session.
                flush_transmits(rtc, socket).await;
                return Err(SessionEnd::Closed("closed by the far side"));
            }
            Output::Event(Event::IceConnectionStateChange(state)) => {
                // Each event moves the time that the disconnect began: a recovery and a second disconnect inside one pump are two
                // disconnects, and the second one gets its own grace.
                let phase = match state {
                    IceConnectionState::Disconnected => ConnectionPhase::Disconnected,
                    IceConnectionState::New
                    | IceConnectionState::Checking
                    | IceConnectionState::Connected
                    | IceConnectionState::Completed => ConnectionPhase::Healthy,
                };
                *disconnected_at = disconnected_since(phase, *disconnected_at, Instant::now());
            }
            Output::Event(Event::PeerStats(stats)) => {
                if let Some(pair) = stats.selected_candidate_pair {
                    watch.note(pair.remote.addr);
                }
            }
            Output::Event(
                Event::Connected
                | Event::MediaAdded(_)
                | Event::MediaData(_)
                | Event::MediaChanged(_)
                | Event::ChannelOpen(_, _)
                | Event::ChannelData(_)
                | Event::ChannelClose(_)
                | Event::ChannelBufferedAmountLow(_)
                | Event::MediaIngressStats(_)
                | Event::MediaEgressStats(_)
                | Event::EgressBitrateEstimate(_)
                | Event::KeyframeRequest(_)
                | Event::StreamPaused(_)
                | Event::SenderFeedback(_)
                | Event::RtpPacket(_)
                | Event::AppSpecificFeedback(_)
                | Event::RawPacket(_)
                | _,
            ) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ChannelReadyTarget, HandshakeNoise, SessionEnd, add_host_candidate, bind_ephemeral_udp,
        build_rtc, drive_until_channel_ready, flush_transmits, pump_outputs,
    };
    use crate::native::ice_config::IceConfig;
    use crate::native::negotiated_session::NegotiatedSession;
    use crate::native::remote_watch::RemoteWatch;
    use crate::native::{pending_answer, pending_offer};
    use iroh::SecretKey;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::{Duration, Instant};
    use str0m::channel::ChannelId;
    use str0m::net::{Protocol, Receive};
    use str0m::{Input, Rtc, RtcError};
    use tokio::net::UdpSocket;
    use tokio::sync::mpsc;

    use tokio::time;
    #[test]
    fn a_quiet_timeout_says_only_that_it_timed_out() {
        let _guard = ::habilis_network_test_tracing::init();
        let text = HandshakeNoise::default().into_timeout_error().to_string();
        assert!(text.contains("timed out"), "{text}");
        assert!(
            !text.contains("unparseable"),
            "nothing was ignored, so nothing should be reported: {text}"
        );
    }

    #[test]
    fn a_noisy_timeout_reports_what_it_ignored() {
        let _guard = ::habilis_network_test_tracing::init();
        // Tolerating stray datagrams must not cost the diagnosis the old
        // fail-fast gave: a timeout has to say something was arriving.
        let noise = HandshakeNoise {
            unparseable: 3,
            recv_errors: 1,
            last_source: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 9999))),
        };
        let text = noise.into_timeout_error().to_string();
        assert!(text.contains("timed out"), "{text}");
        assert!(text.contains('3') && text.contains("unparseable"), "{text}");
        assert!(text.contains("127.0.0.1:9999"), "{text}");
    }

    #[test]
    fn a_session_socket_bound_on_loopback_listens_and_advertises_loopback() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let (socket, advertised) = bind_ephemeral_udp(IpAddr::V4(Ipv4Addr::LOCALHOST))
                .await
                .expect("bind a loopback socket");
            let local = socket.local_addr().expect("local addr");
            assert!(
                local.ip().is_loopback(),
                "the socket listens beyond the host: {local}"
            );
            assert!(
                advertised.ip().is_loopback(),
                "the candidate names another address: {advertised}"
            );
            assert_eq!(
                advertised.port(),
                local.port(),
                "the candidate names another port"
            );
        });
    }

    /// The end that [`pump_outputs`] reports for `side`, or `None` while the session goes on.
    async fn pump(rtc: &mut Rtc, socket: &UdpSocket, channel_id: ChannelId) -> Option<SessionEnd> {
        let (in_tx, _in_rx) = mpsc::channel(8);
        let remote = SecretKey::generate().public();
        pump_outputs(
            rtc,
            socket,
            channel_id,
            remote,
            &in_tx,
            &mut None,
            &RemoteWatch::default(),
        )
        .await
        .err()
    }

    /// Hand `rtc` each datagram that is on `socket` now, with no poll between 2 of them.
    fn deliver(rtc: &mut Rtc, socket: &UdpSocket, advertised: SocketAddr) -> usize {
        let mut buffer = vec![0u8; 2000];
        let mut delivered = 0;
        while let Ok((len, source)) = socket.try_recv_from(&mut buffer) {
            let receive = Receive::new(Protocol::Udp, source, advertised, &buffer[..len])
                .expect("a datagram of the other side");
            rtc.handle_input(Input::Receive(Instant::now(), receive))
                .expect("a datagram of the other side is accepted");
            delivered += 1;
        }
        delivered
    }

    /// Run both sides until neither has a datagram for the other.
    async fn settle(left: &mut NegotiatedSession, right: &mut NegotiatedSession) {
        let mut quiet = 0;
        while quiet < 10 {
            let mut delivered = 0;
            for side in [&mut *left, &mut *right] {
                delivered += deliver(&mut side.rtc, &side.socket, side.advertised);
                let end = pump(&mut side.rtc, &side.socket, side.channel_id).await;
                assert!(end.is_none(), "a session ended while both sides ran");
            }
            quiet = if delivered == 0 { quiet + 1 } else { 0 };
            time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The `close_notify` of the far side and a waiting send of SCTP meet in 1 pass of str0m.
    #[test]
    fn a_close_of_the_far_side_with_a_datagram_waiting_is_not_a_failure() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let ice = IceConfig::host_only();
            let near_id = SecretKey::generate().public();
            let far_id = SecretKey::generate().public();
            let (offer, offer_envelope) = pending_offer::offer_with(near_id, &ice)
                .await
                .expect("offer");
            let (answer, answer_envelope) =
                pending_answer::answer_with(far_id, &offer_envelope, &ice)
                    .await
                    .expect("answer");
            let deadline = Duration::from_secs(30);
            let (near, far) = tokio::join!(
                offer.complete(&answer_envelope, deadline),
                answer.complete(deadline),
            );
            let mut near = near.expect("the offerer connects");
            let mut far = far.expect("the answerer connects");
            settle(&mut near, &mut far).await;

            far.rtc.close().expect("close the far side");
            flush_transmits(&mut far.rtc, &far.socket).await;
            time::timeout(Duration::from_secs(10), near.socket.readable())
                .await
                .expect("the close of the far side arrives")
                .expect("the socket is readable");
            let mut channel = near
                .rtc
                .channel(near.channel_id)
                .expect("the channel is open");
            channel
                .write(true, b"waiting")
                .expect("the channel takes a datagram");
            let delivered = deliver(&mut near.rtc, &near.socket, near.advertised);
            assert!(delivered > 0, "the close of the far side arrived");

            match pump(&mut near.rtc, &near.socket, near.channel_id).await {
                Some(SessionEnd::Closed(reason)) => {
                    assert_eq!(
                        reason, "closed by the far side",
                        "the end names the far side"
                    );
                }
                Some(SessionEnd::Failed(error)) => panic!("the session failed: {error:#}"),
                None => panic!("the session goes on after the close of the far side"),
            }
        });
    }

    /// A handshake that no datagram of DTLS gets through runs out of time: a fault of DTLS, and no
    /// close of the far side.
    #[test]
    fn a_fault_of_dtls_ends_the_session_as_failed() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
            let (near_socket, near_address) = bind_ephemeral_udp(loopback)
                .await
                .expect("bind the offerer");
            let (far_socket, far_address) = bind_ephemeral_udp(loopback)
                .await
                .expect("bind the answerer");
            let mut near = build_rtc(Instant::now());
            let mut far = build_rtc(Instant::now());
            add_host_candidate(&mut near, near_address).expect("candidate of the offerer");
            add_host_candidate(&mut far, far_address).expect("candidate of the answerer");
            let mut change = near.sdp_api();
            let channel_id = change.add_channel("probe".into());
            let (offer, pending) = change.apply().expect("an offer");
            let answer = far.sdp_api().accept_offer(offer).expect("an answer");
            near.sdp_api()
                .accept_answer(pending, answer)
                .expect("the offerer takes the answer");

            // The clock of str0m runs ahead of the real one, so the wait of DTLS takes no time here.
            let mut now = Instant::now();
            let give_up = now + Duration::from_secs(300);
            let mut buffer = vec![0u8; 2000];
            let end = loop {
                assert!(now < give_up, "DTLS did not give up");
                now += Duration::from_millis(100);
                for (rtc, socket, address) in [
                    (&mut near, &near_socket, near_address),
                    (&mut far, &far_socket, far_address),
                ] {
                    while let Ok((len, source)) = socket.try_recv_from(&mut buffer) {
                        // RFC 7983: a first byte of 20 to 63 is a datagram of DTLS.
                        if (20..=63).contains(&buffer[0]) {
                            continue;
                        }
                        let receive = Receive::new(Protocol::Udp, source, address, &buffer[..len])
                            .expect("a datagram of the other side");
                        rtc.handle_input(Input::Receive(now, receive))
                            .expect("a datagram of ICE is accepted");
                    }
                    rtc.handle_input(Input::Timeout(now))
                        .expect("the clock moves");
                }
                if let Some(end) = pump(&mut near, &near_socket, channel_id).await {
                    break end;
                }
                if let Some(end) = pump(&mut far, &far_socket, channel_id).await {
                    break end;
                }
                time::sleep(Duration::from_millis(2)).await;
            };
            let SessionEnd::Failed(error) = end else {
                panic!("a fault of DTLS is a failure");
            };
            assert!(
                matches!(error.downcast_ref(), Some(RtcError::Dtls(_))),
                "the first error is the one of DTLS: {error:#}"
            );
        });
    }

    #[test]
    fn a_stray_datagram_does_not_abort_the_handshake() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // The socket is reachable by anything that can route to the host
            // candidate we put in the SDP, so one garbage packet from a scanner
            // must not kill a negotiation that is otherwise fine.
            let (socket, advertised) = bind_ephemeral_udp(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
                .await
                .expect("bind media socket");
            // The socket binds to the wildcard address, so reach it on loopback
            // rather than the 0.0.0.0 that `local_addr` reports.
            let local = SocketAddr::from((
                Ipv4Addr::LOCALHOST,
                socket.local_addr().expect("local addr").port(),
            ));
            let mut rtc = build_rtc(Instant::now());

            let sender = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("bind sender");
            let noise = tokio::spawn(async move {
                for _ in 0..5u8 {
                    let _ = sender.send_to(&[0xff; 32], local).await;
                    time::sleep(Duration::from_millis(20)).await;
                }
            });

            let started = Instant::now();
            let outcome = drive_until_channel_ready(
                &mut rtc,
                &socket,
                advertised,
                &ChannelReadyTarget::Answerer,
                Duration::from_millis(400),
            )
            .await;
            let elapsed = started.elapsed();
            noise.abort();

            let error = outcome.expect_err("no channel can open without a peer");
            let text = error.to_string();
            assert!(
                text.contains("timed out"),
                "a stray datagram must not end the handshake early: {text}"
            );
            assert!(
                elapsed >= Duration::from_millis(300),
                "the loop returned after {elapsed:?}, so it bailed rather than waiting"
            );
            assert!(
                text.contains("unparseable"),
                "the timeout must name what it ignored: {text}"
            );
        });
    }
}
