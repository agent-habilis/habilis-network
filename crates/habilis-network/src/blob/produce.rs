//! The blob producer: a daemon-hosted, lazily-bound QUIC endpoint that serves
//! this peer's spooled blobs, content-addressed, over its own ALPN. `register`
//! offloads a file (stream-hash off the event loop, snapshot into the spool,
//! mint a ticket); the accept loop serves each fetch by streaming the spool file
//! from disk after a bearer-secret handshake. One endpoint, per-blob capability
//! (the secret is stored with the blob), kept for the daemon's lifetime.

use crate::transport;
use tokio::{task, time};
mod blob_server;
mod serve_limits;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use iroh::Endpoint;
use iroh::endpoint::{Connection, Incoming, RecvStream, SendStream};
use rand::RngCore;
use sha2::Sha256;
use tokio::sync::Mutex;
use zeroize::Zeroizing;

pub use blob_server::BlobServer;
pub(crate) use serve_limits::ServeLimits;

use crate::lookup;
use crate::protocol::crypto::{Password, TicketAuth, TicketSecret, ct_eq};
use crate::protocol::meshes::LookupOpts;
use crate::transport::PayloadPath;
use crate::util::consts::MAX_BLOB_BYTES;

use super::store::BlobStore;
use super::ticket::BlobTicket;
use super::{
    BAD_SECRET, BlobDigest, ContentId, DONE, HASH_LEN, RELAY_REFUSED_CODE, SECRET_LEN, TOO_SLOW,
    UNKNOWN_BLOB, wait_online,
};
use std::fs::File;
use tokio::fs::File as tokio_File;
use tokio::time::{Instant, Instant as tokio_Instant};

/// Chunk size for hashing and streaming — bounded, so memory is constant
/// regardless of blob size.
const CHUNK: usize = 64 * 1024;

impl BlobServer {
    /// Bind the serving endpoint (its own `BLOB_ALPN` identity, separate from
    /// gossip), create the spool, and spawn the accept loop. Called lazily on the
    /// first offload.
    ///
    /// # Errors
    /// Endpoint bind or spool-directory creation fails.
    pub async fn start(
        lookups: LookupOpts,
        spool_dir: PathBuf,
        password: Option<Password>,
        relay_transport: PayloadPath,
    ) -> Result<Self, super::BlobError> {
        Self::start_checked(lookups, spool_dir, password, relay_transport)
            .await
            .map_err(super::BlobError::internal)
    }

    async fn start_checked(
        lookups: LookupOpts,
        spool_dir: PathBuf,
        password: Option<Password>,
        relay_transport: PayloadPath,
    ) -> Result<Self> {
        Self::start_with_limits(
            lookups,
            spool_dir,
            password,
            relay_transport,
            ServeLimits::DEFAULT,
        )
        .await
    }

    /// [`Self::start`] with the serving bounds spelled out, so tests need not
    /// wait the real pre-authentication deadline.
    pub(crate) async fn start_with_limits(
        lookups: LookupOpts,
        spool_dir: PathBuf,
        password: Option<Password>,
        relay_transport: PayloadPath,
        limits: ServeLimits,
    ) -> Result<Self> {
        let endpoint =
            // `TransportHandles::default()` — IP and relay only. The blob
            // server is a side-channel endpoint of its own; the mesh's custom
            // transports belong to the mesh endpoint, not to this one.
            lookup::build_endpoint(
                &lookups,
                None,
                None,
                vec![super::BLOB_ALPN.to_vec()],
                lookup::TransportHandles::default(),
            )
            .await?;
        if !lookups.is_loopback() {
            wait_online(&endpoint).await;
        }
        // the accept loop and the server share the store
        let store = Arc::new(Mutex::new(BlobStore::try_new(spool_dir)?));
        // the accept loop, its serve tasks and the server share the count
        let inflight = Arc::new(AtomicUsize::new(0));
        spawn_accept_loop(
            endpoint.clone(),
            Arc::clone(&store),
            limits,
            Arc::clone(&inflight),
            relay_transport,
        );
        Ok(Self {
            endpoint,
            store,
            lookups,
            password,
            relay_transport,
            inflight,
        })
    }

    /// The serving endpoint's dialable address, for tests that connect to it
    /// directly rather than through a ticket.
    #[cfg(test)]
    pub(crate) fn address(&self) -> iroh::EndpointAddr {
        self.endpoint.addr()
    }

    /// The address of the serving endpoint as it changes: the IP addresses and the home relay.
    /// A ticket holds the address at the time of [`Self::register`], so a caller that keeps
    /// the server for a long time reads this to learn of a later change.
    ///
    /// `register` of a blob that is already spooled takes the dedup path and mints a ticket with
    /// the current address of the endpoint, so the cheap refresh loop is: the address changed,
    /// `register` again, publish the new ticket.
    #[must_use]
    pub fn watch_addr(&self) -> impl iroh::Watcher<Value = iroh::EndpointAddr> + use<> {
        self.endpoint.watch_addr()
    }

    /// Waits until the serving endpoint is connected to a home relay. It has no time limit: a
    /// server with the relay disabled never returns, so a caller bounds it with a timeout.
    pub async fn online(&self) {
        self.endpoint.online().await;
    }

    /// Serves in flight right now.
    #[cfg(test)]
    pub(crate) fn inflight(&self) -> usize {
        self.inflight.load(Ordering::Relaxed)
    }

    /// Offload `path` under `content_id`: stream-hash it off the event loop,
    /// snapshot it into the spool, mint the per-blob capability, and return the
    /// fetch ticket for the application to reference however it likes. On a password-protected mesh the
    /// ticket inherits the password: it carries a public salt, and the producer
    /// stores the Argon2id stretch (precomputed here, off the event loop) as the
    /// compare token so serving stays a cheap constant-time equality.
    ///
    /// # Errors
    /// The file is unreadable, exceeds `MAX_BLOB_BYTES`, or snapshotting fails.
    pub async fn register(
        &self,
        path: &Path,
        content_id: ContentId,
    ) -> Result<BlobTicket, super::BlobError> {
        self.register_checked(path, content_id)
            .await
            .map_err(super::BlobError::internal)
    }

    async fn register_checked(&self, path: &Path, content_id: ContentId) -> Result<BlobTicket> {
        let (sha256, size) = hash_file(path.to_path_buf()).await?;
        if size > MAX_BLOB_BYTES {
            bail!("file too large to offload ({size} bytes > {MAX_BLOB_BYTES})");
        }
        let ticket = |registered: super::store::Registered| BlobTicket {
            address: self.endpoint.addr(),
            secret: registered.ticket_secret,
            sha256,
            size,
            lookups: self.lookups.clone(),
            password: registered.password,
            relay_transport: self.relay_transport,
        };
        // Content-addressed dedup: reuse an already-spooled blob's ticket without
        // paying the ~100ms Argon2 stretch again. (A benign race with a
        // concurrent offload of the same content is caught by `snapshot`'s own
        // dedup below.)
        if let Some(existing) = self.store.lock().await.claim(&sha256, &content_id) {
            return Ok(ticket(existing));
        }
        let mut salt_bytes = Zeroizing::new([0u8; SECRET_LEN]);
        rand::rng().fill_bytes(&mut *salt_bytes);
        let salt = TicketSecret::from(salt_bytes);
        let compare = match self.password.clone() {
            Some(password) => {
                // ~100ms of Argon2id off the async worker (mirrors mesh join).
                let stretch_salt = salt.clone();
                task::spawn_blocking(move || TicketAuth::blob(&stretch_salt, Some(&password)).token)
                    .await
                    .context("blob token stretch task panicked")?
            }
            None => salt.clone(),
        };
        let registered = self.store.lock().await.snapshot(
            path,
            super::store::ContentMeta {
                sha256,
                size,
                content_id,
            },
            &super::store::NewSecret {
                ticket_secret: salt,
                compare_secret: compare,
                password: self.password.is_some(),
            },
        )?;
        Ok(ticket(registered))
    }

    /// Release `content_id`'s hold on its blobs — whatever sweep the
    /// application runs when a content group is done with. A blob another group
    /// also offloaded stays until that group is evicted too.
    pub async fn evict_content(&self, content_id: &ContentId) {
        self.store.lock().await.evict_content(content_id);
    }

    /// Close the endpoint on `leave`/shutdown; dropping `self` drops the store,
    /// which removes the spool directory.
    pub async fn shutdown(self) {
        self.endpoint.close().await;
    }
}

/// Spawn the accept loop: each inbound connection is one fetch, served on its own
/// task so a slow transfer never blocks the next.
fn spawn_accept_loop(
    endpoint: Endpoint,
    // the accept loop hands each serve a clone of the shared store
    store: Arc<Mutex<BlobStore>>,
    limits: ServeLimits,
    // the accept loop and each serve share the in-flight count
    inflight: Arc<AtomicUsize>,
    relay_transport: PayloadPath,
) {
    tokio::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            if inflight.load(Ordering::Relaxed) >= limits.max_inflight {
                // Dropping `incoming` refuses the connection. Shedding beats
                // queueing: a serve that has not authenticated yet is worth
                // less than staying able to answer the next one.
                tracing::debug!("blob serve ceiling reached; connection refused");
                continue;
            }
            let store = Arc::clone(&store);
            let slot = ServeSlot::take(&inflight);
            tokio::spawn(handle_incoming(
                incoming,
                store,
                limits,
                slot,
                relay_transport,
            ));
        }
    });
}

/// Serve one accepted connection and log a failed fetch. Split out of
/// [`spawn_accept_loop`] so the error branch isn't nested inside its
/// spawned-within-spawned `while let`.
async fn handle_incoming(
    incoming: Incoming,
    // each serve holds a clone of the shared store
    store: Arc<Mutex<BlobStore>>,
    limits: ServeLimits,
    slot: ServeSlot,
    relay_transport: PayloadPath,
) {
    if let Err(error) = serve_connection(incoming, &store, limits, relay_transport).await {
        let cause = format!("{error:#}");
        tracing::debug!(target: "habilis_network::blob", %cause, "blob serve connection ended");
    }
    drop(slot);
}

/// The place of one serve in the in-flight count. The count goes down when the value is dropped, so no end
/// of a serve task (a return, a panic, a cancel) keeps its place: a place that stayed would refuse one
/// connection for the rest of the life of the server.
#[derive(Debug)]
struct ServeSlot {
    // each serve and the accept loop share the in-flight count
    inflight: Arc<AtomicUsize>,
}

impl ServeSlot {
    // each serve and the accept loop share the in-flight count
    fn take(inflight: &Arc<AtomicUsize>) -> Self {
        inflight.fetch_add(1, Ordering::Relaxed);
        Self {
            inflight: Arc::clone(inflight),
        }
    }
}

impl Drop for ServeSlot {
    fn drop(&mut self) {
        self.inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Serve one fetch connection: accept its single bi-stream and answer it.
async fn serve_connection(
    incoming: Incoming,
    store: &Mutex<BlobStore>,
    limits: ServeLimits,
    relay_transport: PayloadPath,
) -> Result<()> {
    // One deadline across everything the requester controls. The secret that
    // authorizes this fetch is inside the request we are waiting for, so none
    // of it can be gated on the peer having proved anything.
    let deadline = tokio_Instant::now() + limits.pre_auth;
    let connection = time::timeout_at(deadline, incoming)
        .await
        .context("no connection within the pre-authentication deadline")??;
    // Before the request is read, so a refused fetch costs no spool read and
    // the consumer sees the coded close instead of a size. The punch wait gets
    // what is left of the deadline: nested under the outer timer it could
    // outlive it, and a drop closes as `DONE`, not as a refusal.
    transport::refuse_relayed(
        &connection,
        relay_transport,
        deadline.saturating_duration_since(tokio_Instant::now()),
        RELAY_REFUSED_CODE,
    )
    .await?;
    let (send, recv) = time::timeout_at(deadline, connection.accept_bi())
        .await
        .context("no fetch request within the pre-authentication deadline")??;
    let result = serve_stream(&connection, send, recv, store, deadline, limits).await;
    tracing::debug!(target: "habilis_network::blob", failed = result.is_err(), close = ?connection.close_reason(), "blob serve ended");
    result
}

/// The fetch protocol, producer side. Reads the fixed 64-byte request
/// (`sha256 ‖ secret`), authenticates against the addressed blob's secret, then
/// streams `size ‖ <bytes>` from the spool file. A bad secret or unknown hash
/// closes the connection with a coded reason.
async fn serve_stream(
    connection: &Connection,
    mut send: SendStream,
    mut recv: RecvStream,
    store: &Mutex<BlobStore>,
    deadline: Instant,
    limits: ServeLimits,
) -> Result<()> {
    let mut request = Zeroizing::new([0u8; HASH_LEN + SECRET_LEN]);
    // Still inside the pre-auth deadline: a peer that opens a stream and then
    // sends 63 bytes is the same parked task as one that sends none.
    match time::timeout_at(deadline, recv.read_exact(&mut *request)).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) | Err(_) => return Ok(()),
    }
    let mut hash_bytes = [0u8; HASH_LEN];
    hash_bytes.copy_from_slice(&request[..HASH_LEN]);
    let hash = BlobDigest::from(hash_bytes);
    let mut token_bytes = Zeroizing::new([0u8; SECRET_LEN]);
    token_bytes.copy_from_slice(&request[HASH_LEN..]);
    let token = TicketSecret::from(token_bytes);

    // Resolve under the lock, then release it before streaming from disk.
    let served = {
        let guard = store.lock().await;
        match guard.get(&hash) {
            None => None,
            Some(entry) if ct_eq(token.as_bytes(), entry.secret.as_bytes()) => {
                Some((entry.path.clone(), entry.size))
            }
            Some(_) => {
                connection.close(BAD_SECRET.into(), b"bad secret");
                return Ok(());
            }
        }
    };
    let Some((path, size)) = served else {
        connection.close(UNKNOWN_BLOB.into(), b"unknown blob");
        return Ok(());
    };

    let transfer = async {
        send.write_all(&size.to_le_bytes()).await?;
        stream_file(&path, &mut send).await?;
        let _ = send.finish();
        // Let the consumer receive the tail before CONNECTION_CLOSE races it.
        wait_acknowledged(connection, &send, limits.ack_stall).await;
        anyhow::Ok(())
    };
    let finished = time::timeout(serve_budget(size, limits), transfer).await;
    let (code, reason): (u32, &[u8]) = if let Ok(outcome) = finished {
        outcome?;
        (DONE, b"done")
    } else {
        tracing::debug!(target: "habilis_network::blob", size, "blob serve ran past its time budget");
        (TOO_SLOW, b"serve budget")
    };
    connection.close(code.into(), reason);
    Ok(())
}

/// The longest that the send of a file of `size` bytes may take: the stall window plus the time
/// that the file needs at the slowest rate that a serve accepts.
pub(super) fn serve_budget(size: u64, limits: ServeLimits) -> Duration {
    let slowest = Duration::from_secs(size / limits.min_bytes_per_second.max(1));
    limits.ack_stall.saturating_add(slowest)
}

/// Wait until the consumer has acknowledged every byte of the stream, or the connection ends, or a
/// window of `stall` passes with no acknowledgement. The whole file sits in the send buffer, so
/// the time that this takes is the time that the link needs, and a cap on that time cuts a file
/// that a slow link carries. A window with an acknowledgement in it starts the next window.
async fn wait_acknowledged(connection: &Connection, send: &SendStream, stall: Duration) {
    loop {
        let before = acknowledgements(connection);
        if time::timeout(stall, send.stopped()).await.is_ok() {
            return;
        }
        if acknowledgements(connection) == before {
            return;
        }
    }
}

/// The count of acknowledgement frames that the consumer has sent on this connection.
fn acknowledgements(connection: &Connection) -> u64 {
    let frames = connection.stats().frame_rx;
    frames.acks + frames.path_acks
}

/// Stream `path` to `send` in bounded chunks — constant memory.
async fn stream_file(path: &Path, send: &mut SendStream) -> Result<()> {
    use tokio::io::AsyncReadExt as _;
    let mut file = tokio_File::open(path)
        .await
        .with_context(|| format!("opening spooled blob {} failed", path.display()))?;
    let mut buffer = vec![0u8; CHUNK];
    loop {
        let read = file
            .read(&mut buffer)
            .await
            .context("reading spooled blob failed")?;
        if read == 0 {
            break;
        }
        send.write_all(&buffer[..read]).await?;
    }
    Ok(())
}

/// Read + SHA-256-hash a file off the async runtime (`spawn_blocking`), never
/// loading it whole. Returns the digest and byte length.
async fn hash_file(path: PathBuf) -> Result<(BlobDigest, u64)> {
    use sha2::Digest;
    use std::io::Read as _;
    task::spawn_blocking(move || {
        let mut file =
            File::open(&path).with_context(|| format!("opening {} failed", path.display()))?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0u8; CHUNK];
        let mut size = 0u64;
        loop {
            let read = file
                .read(&mut buffer)
                .context("reading file for hashing failed")?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            size += read as u64;
        }
        let digest = hasher.finalize();
        let mut sha256 = [0u8; HASH_LEN];
        sha256.copy_from_slice(&digest);
        Ok((BlobDigest::from(sha256), size))
    })
    .await
    .context("blob hash task panicked")?
}

#[cfg(test)]
mod tests {
    use super::{Arc, AtomicUsize, Ordering, ServeSlot};
    use std::future;

    /// A serve task that is cancelled, or that panics, gives its place in the in-flight count back.
    #[test]
    fn a_serve_task_that_does_not_return_gives_its_place_back() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            // the test and each serve task share the in-flight count
            let inflight = Arc::new(AtomicUsize::new(0));

            let slot = ServeSlot::take(&inflight);
            let cancelled = tokio::spawn(async move {
                let _slot = slot;
                let never: future::Pending<()> = future::pending();
                never.await;
            });
            assert_eq!(
                inflight.load(Ordering::Relaxed),
                1,
                "the serve holds a place"
            );
            cancelled.abort();
            assert!(
                cancelled.await.is_err_and(|end| end.is_cancelled()),
                "the task was cancelled"
            );
            assert_eq!(
                inflight.load(Ordering::Relaxed),
                0,
                "a cancelled serve kept its place"
            );

            let second = ServeSlot::take(&inflight);
            let panicked = tokio::spawn(async move {
                let _slot = second;
                panic!("a serve that panics");
            });
            assert!(
                panicked.await.is_err_and(|end| end.is_panic()),
                "the task panicked"
            );
            assert_eq!(
                inflight.load(Ordering::Relaxed),
                0,
                "a serve that panicked kept its place"
            );
        });
    }
}
