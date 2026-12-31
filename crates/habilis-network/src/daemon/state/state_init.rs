use super::{MeshChunks, MeshSecrets};
use crate::daemon::key_lock::KeyLock;
use std::path::PathBuf;
use std::sync::Arc;

#[cfg(feature = "host")]
use crate::daemon::state_file::StateFile;
use crate::protocol::identity::Identity;
use crate::protocol::{Channel, MeshId, Nickname};

use iroh::address_lookup::memory;

use crate::transport;
/// The two keys of one run. The session key is made fresh each run: it signs every frame, and it is the
/// seal key. The member key lives in a file and survives a restart: it
/// signs only the proof that the session speaks as the member.
#[derive(Debug, Clone)]
pub(crate) struct RunKeys {
    // shared with the loop and its handlers, which hold clones
    pub(crate) session: Arc<Identity>,
    // shared with the loop and its handlers, which hold clones; none on a platform with no file to keep
    // the key in, where a proof would prove nothing across restarts
    pub(crate) member: Option<Arc<Identity>>,
    /// The run number of this start, which the proof of the session names.
    pub(crate) run: u64,
    /// The member key and the run counter were made by this start, not read from files of an
    /// earlier one.
    #[cfg_attr(
        not(all(unix, feature = "host")),
        expect(dead_code, reason = "only the binding of a host to its owner reads it")
    )]
    pub(crate) member_new: bool,
    /// The lock on `<state>.key.lock`, held for as long as this start lives, so that no second live
    /// start reads the same member key. The lock is an OS lock on the descriptor: it goes when the
    /// process ends, so a crash frees the key. `None` where there is no member key to keep.
    // shared with every clone of the keys: the lock goes when the last one drops
    pub(crate) key_lock: Option<Arc<KeyLock>>,
    /// The state path that the member key and the run counter live under, as the setup resolved it:
    /// the explicit state file, or the default path of the mesh. A caller that binds the pair to an
    /// owner reads it, because the explicit state file alone names no pair under the default path.
    #[cfg_attr(
        not(all(unix, feature = "host")),
        expect(dead_code, reason = "only the binding of a host to its owner reads it")
    )]
    pub(crate) keys_state: Option<PathBuf>,
}

impl RunKeys {
    /// These keys as the loop uses them on `mesh`: the member key is the one that the seed in the file
    /// names, derived with the mesh id, so the proofs of this run and the key that peers read are the
    /// key of this mesh and never the key of the seed.
    #[must_use]
    pub(crate) fn for_mesh(self, mesh: &MeshId) -> Self {
        Self {
            member: self
                .member
                // shared with the loop and its handlers, which hold clones
                .map(|member| Arc::new(member.for_mesh(mesh.as_str()))),
            ..self
        }
    }
}

/// Everything `EventLoopState::new` needs beyond the clock, grouped for the
/// same reason [`MeshSecrets`] is: the argument budget. `now` stays separate
/// because tests pin it to a deterministic instant.
/// The overheads of this session, each a probe of a real frame: the body cap of the `state` store, the body cap
/// of the `meta` store, and the rows of a digest page.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FrameOverheads {
    pub(crate) state: usize,
    pub(crate) meta: usize,
    pub(crate) page: usize,
    /// The rows of a digest page of the longest nickname: the fewest that any member of the mesh has.
    pub(crate) worst_page: usize,
}

impl FrameOverheads {
    /// The overheads of a session that signs as `author` on `mesh`.
    pub(crate) fn of(mesh: &MeshId, author: &Nickname) -> Self {
        // Thirty-two scalars of four UTF-8 bytes each: the longest that a nickname can be on the
        // wire.
        let longest = Nickname::try_new(&"😀".repeat(32))
            .expect("thirty-two emoji are a valid nickname: thirty-two scalars, none forbidden");
        Self {
            state: habilis_network_doc::frame_overhead(Channel::State, mesh, author),
            meta: habilis_network_doc::frame_overhead(Channel::Meta, mesh, author),
            page: habilis_network_doc::page_frame_overhead(mesh, author),
            worst_page: habilis_network_doc::page_frame_overhead(mesh, &longest),
        }
    }
}

#[derive(Debug)]
pub(crate) struct StateInit {
    #[cfg(feature = "host")]
    pub(crate) state_file: Option<StateFile>,
    // the keys are shared with the loop and its handlers, which hold clones
    pub(crate) keys: RunKeys,
    /// The overheads of this session, which set the body caps and the page rows.
    pub(crate) overheads: FrameOverheads,
    /// The chunk store of this run, empty at the start.
    pub(crate) chunks: MeshChunks,
    pub secrets: MeshSecrets,
    /// The negotiation-slot table the Router's signal acceptor was built with.
    ///
    /// Taken at construction rather than assigned afterwards, because the cap
    /// only means anything if the dialing and answering sides count against the
    /// *same* table. Defaulting it here and overwriting it later left a second
    /// ceiling briefly existing and enforcing nothing.
    pub(crate) webrtc_admission: transport::SignalAdmission,
    /// The address book of the member endpoint, made by `lookup::address_book` where the
    /// endpoint was built.
    pub(crate) address_book: memory::MemoryLookup,
    /// How far ICE may reach, derived from the mesh's own lookups so it cannot
    /// disagree with them.
    pub(crate) webrtc_ice: transport::IceProfile,
}
