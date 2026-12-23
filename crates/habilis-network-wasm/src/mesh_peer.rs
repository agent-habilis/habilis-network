use std::cell::RefCell;

use habilis_network::membership;
use habilis_network::membership::{
    Inbound, Inspect, JoinOptions, MAX_MSG, MembershipApp, Messaging, Request, json_sink,
};
use habilis_network::runtime::{GoodbyeHandle, Node};
use std::fmt;
use tokio::sync::{Mutex, mpsc, oneshot};
use wasm_bindgen::prelude::{JsValue, wasm_bindgen};
/// One mesh membership, held by a tab.
#[wasm_bindgen]
pub struct MeshPeer {
    /// `Some` until [`MeshPeer::close`]; `Drop` aborts the loop either way.
    node: RefCell<Option<Node<MembershipApp>>>,
    /// Reaches the loop after `close` took the node, for a page that unloads in the grace.
    goodbye: GoodbyeHandle,
    sender: mpsc::Sender<Request>,
    inbound: Mutex<mpsc::Receiver<Inbound>>,
    events: Mutex<mpsc::UnboundedReceiver<String>>,
    id: String,
    nick: String,
    name: String,
}

impl fmt::Debug for MeshPeer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MeshPeer")
            .field("id", &self.id)
            .field("nick", &self.nick)
            .finish_non_exhaustive()
    }
}

#[wasm_bindgen]
impl MeshPeer {
    /// Join (or create) the mesh `opts_json` selects — a JSON encoding of
    /// `habilis_network::membership::JoinOptions`, the same object `habilis-network-ffi` takes. Resolves to
    /// the live peer once the mesh is set up.
    ///
    /// # Errors
    /// The options fail to parse or select an unreachable mesh (a loopback
    /// mesh, say — a browser cannot reach one), or setup itself fails.
    pub async fn open(opts_json: String) -> Result<MeshPeer, JsValue> {
        console_error_panic_hook::set_once();
        let options: JoinOptions = serde_json::from_str(&opts_json)
            .map_err(|error| to_js_error(&format!("invalid options: {error}")))?;
        let (sink, events) = json_sink();
        let membership = membership::join(&options, sink)
            .await
            .map_err(|error| to_js_error(&format!("{error:#}")))?;
        let node = membership.node;
        let id = node.mesh_id().to_string();
        let nick = node.nickname().to_string();
        let name = node.name().to_string();
        let sender = node.sender();
        let goodbye = node.goodbye_handle();
        Ok(MeshPeer {
            id,
            nick,
            name,
            sender,
            inbound: Mutex::new(membership.inbound),
            events: Mutex::new(events),
            node: RefCell::new(Some(node)),
            goodbye,
        })
    }

    /// The mesh id — what another peer joins with.
    #[must_use]
    pub fn id(&self) -> String {
        self.id.clone()
    }

    /// The nickname the engine settled on, not necessarily the one asked for.
    #[must_use]
    pub fn nick(&self) -> String {
        self.nick.clone()
    }

    /// The mesh name.
    #[must_use]
    pub fn name(&self) -> String {
        self.name.clone()
    }

    /// The longest message in bytes that always fits one frame. Most text
    /// fits well past it; a send that does not fit is refused, not split.
    #[wasm_bindgen(js_name = maxMsg)]
    #[must_use]
    pub fn max_msg(&self) -> usize {
        MAX_MSG
    }

    /// Send one message — broadcast with `to` absent, directed at that
    /// nickname otherwise.
    ///
    /// # Errors
    /// The message does not fit one frame, the addressee is not a valid
    /// nickname, the event loop has stopped, or the engine refused the frame
    /// (a directed frame held for a direct path, say).
    pub async fn send(&self, to: Option<String>, text: String) -> Result<(), JsValue> {
        let to = membership::parse_to(to.as_deref()).map_err(|error| to_js_error(&error))?;
        let body = membership::msg_body(&text).map_err(|error| to_js_error(&error))?;
        let (reply, answer) = oneshot::channel();
        self.request(Request::Messaging(Messaging::Send { to, body, reply }))
            .await?;
        answer
            .await
            .map_err(|_| to_js_error("mesh event loop has stopped"))?
            .map_err(|error| to_js_error(&error))
    }

    /// Send one message to the member that holds an author key, in 64 lowercase hex digits.
    /// Two members can use one nickname, and `send` refuses such a nickname; a key names one.
    ///
    /// # Errors
    /// `key` is not 64 lowercase hex digits, the message does not fit one frame, the event loop
    /// has stopped, or the engine refused the frame.
    #[wasm_bindgen(js_name = sendToKey)]
    pub async fn send_to_key(&self, key: String, text: String) -> Result<(), JsValue> {
        let to = membership::parse_key(&key).map_err(|error| to_js_error(&error))?;
        let body = membership::msg_body(&text).map_err(|error| to_js_error(&error))?;
        let (reply, answer) = oneshot::channel();
        self.request(Request::Messaging(Messaging::SendToKey { to, body, reply }))
            .await?;
        answer
            .await
            .map_err(|_| to_js_error("mesh event loop has stopped"))?
            .map_err(|error| to_js_error(&error))
    }

    /// The next inbound message, as JSON: `{"nick","key","directed","text"}`. The key is the 64
    /// lowercase hex digits of the author key; two members can use one nickname.
    /// `null` once the mesh is gone and the queue is drained.
    #[wasm_bindgen(js_name = nextMsg)]
    pub async fn next_msg(&self) -> Option<String> {
        let message = self.inbound.lock().await.recv().await?;
        Some(msg_json(&message))
    }

    /// The next surfaced node event (`habilis_network::membership::MembershipEvent`),
    /// as JSON.
    /// `null` once the mesh is gone and the queue is drained.
    #[wasm_bindgen(js_name = nextEvent)]
    pub async fn next_event(&self) -> Option<String> {
        self.events.lock().await.recv().await
    }

    /// The roster snapshot, as JSON — each peer with `reach` and `transport`
    /// (`"relay-only"` names a peer payload cannot reach yet).
    ///
    /// # Errors
    /// The event loop has stopped.
    #[wasm_bindgen(js_name = peersJson)]
    pub async fn peers_json(&self) -> Result<String, JsValue> {
        let (reply, answer) = oneshot::channel();
        self.request(Request::Inspect(Inspect::Peers { reply }))
            .await?;
        answer
            .await
            .map_err(|_| to_js_error("mesh event loop has stopped"))
    }

    /// How many members are in the mesh now, this one included: the shown peers that are not
    /// quiet, and this member. A member that is alone reads 1.
    ///
    /// # Errors
    /// The event loop has stopped.
    #[wasm_bindgen(js_name = peerCount)]
    pub async fn peer_count(&self) -> Result<usize, JsValue> {
        let (reply, answer) = oneshot::channel();
        self.request(Request::Inspect(Inspect::PeerCount { reply }))
            .await?;
        answer
            .await
            .map_err(|_| to_js_error("mesh event loop has stopped"))
    }

    /// The shared state document, as JSON.
    ///
    /// # Errors
    /// The event loop has stopped.
    #[wasm_bindgen(js_name = stateJson)]
    pub async fn state_json(&self) -> Result<String, JsValue> {
        let (reply, answer) = oneshot::channel();
        self.request(Request::Inspect(Inspect::StateJson { reply }))
            .await?;
        answer
            .await
            .map_err(|_| to_js_error("mesh event loop has stopped"))
    }

    /// Apply an RFC 7386 merge document to the shared state and gossip the
    /// change; resolves with the resulting state JSON.
    ///
    /// # Errors
    /// `patch_json` is not a JSON object, the merge is unrepresentable, or
    /// the event loop has stopped.
    #[wasm_bindgen(js_name = stateMerge)]
    pub async fn state_merge(&self, patch_json: String) -> Result<String, JsValue> {
        let merge: serde_json::Value = serde_json::from_str(&patch_json)
            .map_err(|error| to_js_error(&format!("invalid merge document: {error}")))?;
        let (reply, answer) = oneshot::channel();
        self.request(Request::Messaging(Messaging::StateMerge { merge, reply }))
            .await?;
        answer
            .await
            .map_err(|_| to_js_error("mesh event loop has stopped"))?
            .map_err(|error| to_js_error(&error.to_string()))?;
        self.state_json().await
    }

    /// Broadcast `Left` and wind the loop down. The peer is unusable after.
    ///
    /// # Errors
    /// The event loop already stopped, or shutdown itself failed.
    pub async fn close(&self) -> Result<(), JsValue> {
        // The borrow is released before the await: `take()` moves the node
        // out synchronously.
        let node = self.node.borrow_mut().take();
        let Some(node) = node else {
            return Ok(());
        };
        membership::depart(node)
            .await
            .map_err(|error| to_js_error(&format!("{error:#}")))
    }

    /// Leave at once, in the stack of a `pagehide` handler. The loop signs a new `Left`, sends
    /// it first, and ends with no wait: a timer does not fire after `pagehide`, so nothing here
    /// waits on one. The peer is gone after it. A call after `close`, and a second call, find no
    /// node and do nothing. A call while `close` waits for its grace still reaches the loop.
    pub fn goodbye(&self) {
        let outcome = self.goodbye.now();
        tracing::debug!(?outcome, "goodbye");
        if let Some(node) = self.node.borrow_mut().take() {
            // The loop ends on its own after the request; this only collects it.
            wasm_bindgen_futures::spawn_local(async move {
                if let Err(error) = node.leave().await {
                    tracing::debug!(%error, "the node did not end after a goodbye");
                }
            });
        }
    }

    async fn request(&self, request: Request) -> Result<(), JsValue> {
        self.sender
            .send(request)
            .await
            .map_err(|_| to_js_error("mesh event loop has stopped"))
    }
}

fn msg_json(message: &Inbound) -> String {
    serde_json::json!({
        "nick": message.nick,
        "key": message.key.to_string(),
        "directed": message.directed,
        "text": message.text,
    })
    .to_string()
}

pub(crate) fn to_js_error(message: &(impl fmt::Display + ?Sized)) -> JsValue {
    JsValue::from_str(&message.to_string())
}
