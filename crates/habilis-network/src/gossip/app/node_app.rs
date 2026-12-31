use super::{AppClass, InboundApp};
use crate::daemon::handler_ctx::HandlerCtx;
use crate::daemon::state::EventLoopState;
use crate::protocol::messages::Authored;
use crate::protocol::reassembly::RepairTicket;
use crate::protocol::{AppTag, AuthorKey, Nickname};

/// The seam the engine drives for application-payload handling. The engine
/// owns [`EventLoopState`] and hands the app the frame plus the loop context
/// once it has done parse → signature verify → mesh gate → dedup → shard
/// reassembly → unseal. The app never names an engine transport detail it
/// isn't given here.
///
/// # Examples
///
/// A node app handles the application payloads of a node, and it classifies each message. The doc test compiles it but does not run it.
///
/// ```no_run
/// use habilis_network::embed::{AppClass, NodeApp};
/// use habilis_network::protocol::Authored;
///
/// # fn demo<App: NodeApp>(app: &App, message: &Authored) -> AppClass {
/// app.classify(message)
/// # }
/// ```
#[async_trait::async_trait]
pub trait NodeApp: Send {
    /// Classify one inbound `App` frame by tag/payload — see [`super::AppClass`].
    fn classify(&self, message: &Authored) -> AppClass;

    /// Whether the directed body of a frame with this `tag` is sealed to its addressee. One rule
    /// for both sides: `app_frame` seals a directed body for a tag that seals, to the seal key of
    /// the addressee, and the receiver opens a body that is directed to it under the same tag. A
    /// tag that does not seal sends its directed body in plaintext, authenticated by the signature
    /// of the frame. A broadcast body is never sealed by this rule: on a passworded mesh the engine
    /// seals every broadcast body with the mesh key, whatever the tag. The default is `false`.
    fn seals(&self, _tag: &AppTag) -> bool {
        false
    }

    /// Dispatch an inbound `App` frame after the engine's generic prefix. The frame can be
    /// addressed to us, broadcast, or directed to **another key** that this node forwards: the
    /// engine does not filter by recipient, and a nickname is a label, so the other key of a
    /// shared nickname is another peer. An app that acts on a directed frame must check that `to`
    /// is `context.our_pubkey` itself, and return `false` for a frame that is not for it. Returns
    /// `true` when the engine should proceed to retain/index the frame, `false` when it must stop
    /// (plumbing like an RPC leg, or a directed leg addressed elsewhere). The engine keeps no
    /// directed frame of another key, whatever this returns.
    async fn on_app_frame(
        &mut self,
        frame: InboundApp<'_>,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) -> bool;

    /// Surface a reassembled multipart `App` body through the same path an
    /// unsplit frame of that tag would take (the raw shards were already
    /// retained; this only surfaces the logical view).
    ///
    /// Defaults to a no-op — an app that never splits a body past
    /// [`crate::util::consts::MAX_MESSAGE_SIZE`] (so the engine never reassembles
    /// one for it) has nothing to surface here.
    fn surface_logical(&mut self, logical: &Authored, surfaceable: bool, context: &HandlerCtx<'_>) {
        let _ = (logical, surfaceable, context);
    }

    /// Post-apply hook for a meta-channel event: adopt the author's published
    /// endpoint hint into the dial book, if any. `author` is the key that signed the
    /// event, and the slot of that key is the one that changed: a nickname is a label that
    /// two keys can share, so it does not name a slot.
    ///
    /// Defaults to a no-op — an app that publishes no per-peer endpoint hint
    /// into the meta channel has nothing to adopt.
    fn on_meta_applied(
        &mut self,
        author: &AuthorKey,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) {
        let _ = (author, state, context);
    }

    /// The node just formed its first real-peer link (became meshed). Lets the
    /// app re-publish anything whose value depends on being meshed — e.g. its
    /// card's dial hint, now that the home relay is homed and the startup
    /// publish's (possibly path-less) hint can be corrected.
    ///
    /// Defaults to a no-op — an app with nothing to re-publish on the mesh edge
    /// leaves it empty.
    async fn on_meshed(&mut self, state: &mut EventLoopState, context: &HandlerCtx<'_>) {
        let _ = (state, context);
    }

    /// A gossip link to a peer came up: each link, also a second one to a peer that was linked
    /// before. The link is in the state, so [`EventLoopState::linked_peers`] counts it, and the
    /// engine has sent what it held back. On the first link to a peer, [`Self::on_meshed`] runs
    /// before this.
    ///
    /// The rendezvous is no peer and is not counted. Its link gives a call only when
    /// [`EventLoopState::reaches_a_peer`] is true then: a live member is behind it. A node that
    /// had no link to a peer yet still holds back its broadcasts then. A member can become live
    /// behind a rendezvous link that is up already, with no call here: [`Self::on_peer_sync`]
    /// shows that one.
    ///
    /// Defaults to a no-op.
    async fn on_link_up(&mut self, state: &mut EventLoopState, context: &HandlerCtx<'_>) {
        let _ = (state, context);
    }

    /// A peer broadcast a graceful `Left` and was removed from the roster.
    /// Fired once for every key of the roster that says goodbye, whether or not
    /// the arrival of the peer was shown, and whatever the stamp of the goodbye:
    /// the clock of the sender can run slow. Another key that
    /// still holds the nickname does not change that: a nickname is a label,
    /// and the state of the key that left is not valid for its twin. `nickname`
    /// is the one that the roster recorded for `key`; the roster has dropped it
    /// when the hook runs, so `state.nickname_of(key)` gives `None` here. An app
    /// that reads the whole roster (`live_nicknames`) holds state for a peer
    /// that is not shown yet, and must release it. Never fired for the goodbye
    /// of a key that is not in the roster, and never from the silence-timeout
    /// sweep: a quiet peer may return, so its app-side state must survive a
    /// mere timeout.
    ///
    /// Defaults to a no-op — an app holding no per-peer state has nothing to
    /// release.
    async fn on_peer_left(
        &mut self,
        key: &AuthorKey,
        nickname: &Nickname,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) {
        let _ = (key, nickname, state, context);
    }

    /// The engine asks the app to tell authors about their multipart groups: the shards that this
    /// node lacks of a group that stopped growing, and each group that it now holds whole. The app
    /// sends each ticket to [`RepairTicket::author`]. The engine times the asks, so the app polls
    /// nothing. A whole group comes in the loop turn that completed it.
    ///
    /// The hook runs inline on the event loop, which waits for it: an app starts its sends and
    /// returns.
    ///
    /// A lost ask needs nothing: the engine asks again. The ticket of a whole group comes once and
    /// is not repeated. An app whose send of it does not start keeps it and sends it again while the
    /// author is in the roster. An author that gets no word from this node counts it as not
    /// reached, so a lost ticket can give a false "not reached", never a false success.
    ///
    /// Defaults to a no-op: an app that sends no multipart message leaves it empty.
    async fn on_shard_asks(
        &mut self,
        asks: Vec<RepairTicket>,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) {
        let _ = (asks, state, context);
    }

    /// A roster peer synced with this node, either by sending its unicast
    /// anti-entropy digest root (`SliceRoot`) addressed to us or via an
    /// admitted `Presence::Alive` / `Presence::Joined` frame. Lets an app
    /// resend any pending per-peer terminal state (for example an unconfirmed
    /// task cancel whose leg the peer missed) without waiting for a keepalive
    /// beat.
    ///
    /// Defaults to a no-op — an app with no per-peer sync work leaves it empty.
    async fn on_peer_sync(
        &mut self,
        peer: &AuthorKey,
        state: &mut EventLoopState,
        context: &HandlerCtx<'_>,
    ) {
        let _ = (peer, state, context);
    }
}
