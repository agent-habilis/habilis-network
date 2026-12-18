//! The rollback engine: predict, detect, roll back, re-simulate.
//!
//! This owns one [`InputQueue`] per player and the ring of saved states, and
//! knows nothing about networking — inputs arrive by whatever means the layer
//! above chooses. That split is deliberate: everything here is exercised
//! offline by [`crate::SyncTestSession`], so the hard part is testable without
//! a socket.
//!
//! The cycle each frame:
//!
//! 1. [`Sync::save_current_state`] — snapshot before advancing, so this frame
//!    is reachable if a later input contradicts a guess made now.
//! 2. [`Sync::synchronize_inputs`] — gather one input per player, real where
//!    known and predicted where not.
//! 3. The game advances one frame.
//! 4. [`Sync::check_simulation`] — if a real input has since contradicted a
//!    prediction, load the state from the frame it went wrong at and
//!    re-simulate forward to where we were.

// Part of the rollback core's API for the peer session that arrives in the
// next stage; today only this crate's own tests reach it. Scoped to non-test
// builds so the suppression lapses on its own once there is a real consumer.
#![cfg_attr(
    not(test),
    expect(dead_code, reason = "consumed by the peer session in the next stage")
)]

use crate::config::Config;
use crate::frame::{Frame, InputStatus};
use crate::input_queue::InputQueue;
use crate::player_handle::PlayerHandle;
use crate::request::{Request, StateCell};
use crate::rollback_error::RollbackError;
use crate::saved_states::SavedStates;

use std::fmt;
#[derive(Clone)]
pub(crate) struct Sync<T: Config> {
    input_queues: Vec<InputQueue<T>>,
    saved_states: SavedStates<T::State>,
    max_prediction: usize,
    /// The frame the simulation is currently at.
    current_frame: Frame,
    /// Highest frame every player's real input is known for.
    last_confirmed_frame: Frame,
}

impl<T: Config> fmt::Debug for Sync<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("Sync");
        debug
            .field("current_frame", &self.current_frame)
            .field("last_confirmed_frame", &self.last_confirmed_frame)
            .field("max_prediction", &self.max_prediction);
        debug
            .field("players", &self.input_queues.len())
            .finish_non_exhaustive()
    }
}

impl<T: Config> Sync<T> {
    /// `input_delay` applies to **`local_handle`'s queue only**.
    ///
    /// It is a local responsiveness tradeoff — hold our own input back a few
    /// frames so remote input has time to arrive and we predict less often.
    /// Applying it to remote queues too would delay each input twice: the
    /// sender already shifted it before transmitting, so the receiver would
    /// file the same input at a later frame than the sender did, and the two
    /// would be simulating different games.
    pub(crate) fn new(
        num_players: usize,
        max_prediction: usize,
        input_delay: usize,
        local_handle: PlayerHandle,
    ) -> Self {
        let mut input_queues: Vec<InputQueue<T>> =
            (0..num_players).map(|_| InputQueue::new()).collect();
        if let Some(local) = input_queues.get_mut(local_handle.index()) {
            local.set_frame_delay(input_delay);
        }
        Self {
            input_queues,
            saved_states: SavedStates::new(max_prediction),
            max_prediction,
            current_frame: Frame::ZERO,
            last_confirmed_frame: Frame::NULL,
        }
    }

    pub(crate) fn current_frame(&self) -> Frame {
        self.current_frame
    }

    pub(crate) fn last_confirmed_frame(&self) -> Frame {
        self.last_confirmed_frame
    }

    /// How many frames we have simulated that are not confirmed: the frames after the last confirmed
    /// one, up to the one before the current frame. Each of them ran on a guess for at least one
    /// player, and a rollback may have to redo it.
    #[cfg(test)]
    fn frames_ahead(&self) -> usize {
        frames_ahead(self.current_frame, self.last_confirmed_frame)
    }

    /// Whether the current frame may be simulated: it adds at most `max_prediction` unconfirmed
    /// frames. A current frame whose inputs are all confirmed adds none, so with a `max_prediction`
    /// of zero (lockstep) a frame runs exactly when every player's input for it is in.
    pub(crate) fn may_simulate_current(&self) -> bool {
        may_simulate(
            self.current_frame,
            self.last_confirmed_frame,
            self.max_prediction,
        )
    }

    /// Record this peer's own input for the current frame, and return the frame it is filed under.
    ///
    /// Filing is not gated: the prediction window limits the simulation ([`Self::may_simulate_current`]),
    /// and a peer that waits for the others' input before filing its own would be waited for in turn.
    ///
    /// # Errors
    /// [`RollbackError::InvalidPlayer`] if `player` is out of range.
    pub(crate) fn file_local_input(
        &mut self,
        player: PlayerHandle,
        input: T::Input,
    ) -> Result<Frame, RollbackError> {
        let queue = self
            .input_queues
            .get_mut(player.index())
            .ok_or(RollbackError::InvalidPlayer(player))?;
        Ok(queue.add_input(self.current_frame, input))
    }

    /// [`Self::file_local_input`] when the window allows the frame, as the sync tests drive it.
    #[cfg(test)]
    fn add_local_input(
        &mut self,
        player: PlayerHandle,
        input: T::Input,
    ) -> Result<Frame, RollbackError> {
        if !self.may_simulate_current() {
            return Err(RollbackError::PredictionLimit);
        }
        self.file_local_input(player, input)
    }

    /// Record a remote peer's real input for a specific frame.
    ///
    /// Gives the frame that the input was filed under, or [`Frame::NULL`] when the queue refused it (a frame that does not follow the last one, or one
    /// behind what the queue holds).
    ///
    /// # Errors
    /// [`RollbackError::InvalidPlayer`] if `player` is out of range.
    pub(crate) fn add_remote_input(
        &mut self,
        player: PlayerHandle,
        frame: Frame,
        input: T::Input,
    ) -> Result<Frame, RollbackError> {
        let queue = self
            .input_queues
            .get_mut(player.index())
            .ok_or(RollbackError::InvalidPlayer(player))?;
        Ok(queue.add_input(frame, input))
    }

    /// One input per player for the current frame — real where known,
    /// predicted where not.
    pub(crate) fn synchronize_inputs(&mut self) -> Vec<(T::Input, InputStatus)> {
        let frame = self.current_frame;
        self.input_queues
            .iter_mut()
            .map(|queue| queue.input(frame))
            .collect()
    }

    /// A `SaveState` request for the frame about to be advanced past.
    pub(crate) fn save_current_state(&mut self) -> Request<T> {
        let cell = self.saved_states.push(self.current_frame);
        Request::SaveState {
            cell,
            frame: self.current_frame,
        }
    }

    /// Roll back to `seek_to` and re-simulate forward to the current frame,
    /// without a misprediction having occurred. Used by
    /// [`crate::SyncTestSession`] to exercise the rollback path deliberately.
    pub(crate) fn force_rollback(&mut self, seek_to: Frame, requests: &mut Vec<Request<T>>) {
        self.adjust_simulation(seek_to, requests);
    }

    pub(crate) fn advance_frame(&mut self) {
        self.current_frame += 1;
    }

    /// Mark every frame through `frame` as having every player's real input,
    /// so the prediction window is measured from there.
    ///
    /// Inputs can arrive for frames far ahead of the ones simulated, so the confirmation stops at the
    /// current frame, the next one to simulate: it is confirmed when every input for it is in, and no
    /// later frame can be confirmed before it has been looked at.
    pub(crate) fn confirm_through(&mut self, frame: Frame) {
        self.last_confirmed_frame =
            confirmed_after(self.last_confirmed_frame, frame, self.current_frame);
    }

    /// The earliest frame any player's real input contradicted our guess, or
    /// [`Frame::NULL`] if every guess is still holding.
    fn first_incorrect_frame(&self) -> Frame {
        let holding = self
            .input_queues
            .iter()
            .map(InputQueue::first_incorrect_frame)
            .filter(|frame| *frame != Frame::NULL);
        holding.min().unwrap_or(Frame::NULL)
    }

    /// If a prediction turned out wrong, emit the requests that undo and
    /// redo the affected frames. Appends nothing when everything held up.
    pub(crate) fn check_simulation(&mut self, requests: &mut Vec<Request<T>>) {
        let seek_to = self.first_incorrect_frame();
        if seek_to == Frame::NULL {
            return;
        }
        self.adjust_simulation(seek_to, requests);
    }

    /// Roll back to `seek_to` and re-simulate up to where we were.
    ///
    /// The re-simulated frames use the *real* inputs that are now known, so
    /// the state they produce differs from the one being discarded — that is
    /// the entire point.
    fn adjust_simulation(&mut self, seek_to: Frame, requests: &mut Vec<Request<T>>) {
        let resume_at = self.current_frame;
        let Some(cell) = self.saved_states.by_frame(seek_to) else {
            // Nothing to roll back to. The gate (`may_simulate`) keeps every frame that can be mispredicted in the ring
            // (`target_is_saved`), and a peer that is gone yields no input, so this is not reachable.
            debug_assert!(
                !target_is_saved(resume_at, seek_to, self.max_prediction + 2),
                "rollback target {seek_to} is outside the saved window"
            );
            return;
        };

        requests.push(Request::LoadState { cell });
        self.current_frame = seek_to;
        for queue in &mut self.input_queues {
            queue.reset_prediction(seek_to);
        }

        while self.current_frame < resume_at {
            let inputs = self.synchronize_inputs();
            requests.push(self.save_current_state());
            requests.push(Request::AdvanceFrame { inputs });
            self.advance_frame();
        }
        debug_assert_eq!(
            self.current_frame, resume_at,
            "the simulation resumes at the frame it was asked to resume at"
        );
    }

    /// The saved state for `frame`, for checksum comparison.
    pub(crate) fn saved_state(&self, frame: Frame) -> Option<StateCell<T::State>> {
        self.saved_states.by_frame(frame)
    }

    /// Highest frame each player has a real input for. Used by the layer
    /// above to decide what is confirmed across the whole session.
    pub(crate) fn last_added_frames(&self) -> impl Iterator<Item = Frame> + '_ {
        self.input_queues.iter().map(InputQueue::last_added_frame)
    }
}

/// How many frames are simulated and not confirmed when the next frame to simulate is `current` and
/// the last confirmed one is `confirmed`: the frames after `confirmed`, up to the one before `current`.
fn frames_ahead(current: Frame, confirmed: Frame) -> usize {
    // `Frame::NULL` is -1, so with nothing confirmed every simulated frame counts.
    let simulated = i64::from(current.get()) - i64::from(confirmed.get()) - 1;
    usize::try_from(simulated).unwrap_or(0)
}

/// Whether frame `current` may be simulated with `max_prediction` unconfirmed frames allowed.
fn may_simulate(current: Frame, confirmed: Frame, max_prediction: usize) -> bool {
    let adds_one = usize::from(current > confirmed);
    frames_ahead(current, confirmed) + adds_one <= max_prediction
}

/// Whether the state of `seek_to` is still in a ring of `cells` saved states, when the next frame to simulate is `current`: a
/// state is saved before its frame is simulated, so the ring holds the last `cells` frames up to the one before
/// `current`, and a miss at a frame after `current` has no state to load either.
fn target_is_saved(current: Frame, seek_to: Frame, cells: usize) -> bool {
    let back = i64::from(current.get()) - i64::from(seek_to.get());
    seek_to != Frame::NULL && back >= 0 && back < i64::try_from(cells).unwrap_or(i64::MAX)
}

/// The last confirmed frame after a confirmation through `reported`, when the next frame to simulate
/// is `current`: never earlier than before, and never later than `current`.
fn confirmed_after(confirmed: Frame, reported: Frame, current: Frame) -> Frame {
    confirmed.max(reported.min(current))
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::Sync;
    use crate::frame::{Frame, InputStatus};
    use crate::player_handle::PlayerHandle;
    use crate::request::Request;
    use crate::rollback_error::RollbackError;
    use crate::test_game::{TestGame, TestInput, TestRunner};

    /// Two players, generous prediction window, no input delay.
    fn session() -> Sync<TestGame> {
        Sync::new(2, 8, 0, PlayerHandle::new(0))
    }

    /// Advance one frame the way a real caller does.
    fn step(sync: &mut Sync<TestGame>, runner: &mut TestRunner) {
        let mut requests = vec![sync.save_current_state()];
        requests.push(Request::AdvanceFrame {
            inputs: sync.synchronize_inputs(),
        });
        sync.advance_frame();
        runner.handle_all(requests);
    }

    #[test]
    fn a_correct_prediction_never_rolls_back() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync = session();
        let mut runner = TestRunner::new();

        for frame in 0..4 {
            sync.add_local_input(PlayerHandle::new(0), TestInput(1))
                .expect("under the limit");
            // Player 1's input arrives on time and is always the same, so
            // every prediction holds.
            sync.add_remote_input(PlayerHandle::new(1), Frame::new(frame), TestInput(2))
                .expect("valid player");
            step(&mut sync, &mut runner);
        }

        let mut requests = Vec::new();
        sync.check_simulation(&mut requests);
        assert!(requests.is_empty(), "nothing was mispredicted");
        assert_eq!(
            runner.advanced,
            vec![Frame::new(0), Frame::new(1), Frame::new(2), Frame::new(3)],
            "each frame ran once"
        );
        assert_eq!(
            runner.state.value,
            4 * (1 + 2),
            "a correct prediction never rolls back the state"
        );
    }

    #[test]
    fn a_wrong_prediction_rolls_back_and_re_simulates_with_the_truth() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync = session();
        let mut runner = TestRunner::new();

        // Frame 0 with both real inputs.
        sync.add_local_input(PlayerHandle::new(0), TestInput(1))
            .expect("under the limit");
        sync.add_remote_input(PlayerHandle::new(1), Frame::new(0), TestInput(10))
            .expect("valid player");
        step(&mut sync, &mut runner);

        // Frames 1 and 2 run with player 1 predicted as 10.
        for _ in 0..2 {
            sync.add_local_input(PlayerHandle::new(0), TestInput(1))
                .expect("under the limit");
            step(&mut sync, &mut runner);
        }
        assert_eq!(
            runner.state.value,
            11 + 11 + 11,
            "a wrong prediction rolls back and re-simulates with the truth"
        );
        assert_eq!(
            runner.advanced,
            vec![Frame::new(0), Frame::new(1), Frame::new(2)],
            "the rollback re-simulates the frames from the wrong one"
        );

        // Player 1's real frame-1 input turns out different.
        sync.add_remote_input(PlayerHandle::new(1), Frame::new(1), TestInput(20))
            .expect("valid player");
        let mut requests = Vec::new();
        sync.check_simulation(&mut requests);
        runner.handle_all(requests);

        // Frames 1 and 2 were re-simulated, and the total now reflects the
        // real input rather than the guess.
        assert_eq!(
            runner.advanced,
            vec![
                Frame::new(0),
                Frame::new(1),
                Frame::new(2),
                Frame::new(1),
                Frame::new(2)
            ],
            "the re-simulated frames are the ones after the rollback"
        );
        assert_eq!(
            runner.state.value,
            11 + 21 + 21,
            "the re-simulated state uses the true input"
        );
        assert_eq!(
            sync.current_frame(),
            Frame::new(3),
            "we end up where we started"
        );
    }

    #[test]
    fn re_simulation_uses_a_fresh_prediction_for_frames_still_unknown() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync = session();
        let mut runner = TestRunner::new();

        sync.add_local_input(PlayerHandle::new(0), TestInput(0))
            .expect("under the limit");
        sync.add_remote_input(PlayerHandle::new(1), Frame::new(0), TestInput(1))
            .expect("valid player");
        step(&mut sync, &mut runner);
        for _ in 0..2 {
            sync.add_local_input(PlayerHandle::new(0), TestInput(0))
                .expect("under the limit");
            step(&mut sync, &mut runner);
        }

        // Correct frame 1 only; frame 2 is still unknown and must be
        // re-predicted from the *corrected* frame 1, not the old guess.
        sync.add_remote_input(PlayerHandle::new(1), Frame::new(1), TestInput(5))
            .expect("valid player");
        let mut requests = Vec::new();
        sync.check_simulation(&mut requests);
        runner.handle_all(requests);

        // frame 0 = 1 (real), frame 1 = 5 (real), frame 2 = 5 (predicted from 1)
        assert_eq!(
            runner.state.value,
            1 + 5 + 5,
            "re-simulation uses a fresh prediction for frames still unknown"
        );
    }

    #[test]
    fn the_prediction_limit_stops_the_caller_rather_than_guessing_further() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync: Sync<TestGame> = Sync::new(2, 3, 0, PlayerHandle::new(0));
        let mut runner = TestRunner::new();

        // Player 1 never sends anything, so nothing is ever confirmed.
        for _ in 0..3 {
            sync.add_local_input(PlayerHandle::new(0), TestInput(1))
                .expect("within the window");
            step(&mut sync, &mut runner);
        }
        assert_eq!(
            sync.add_local_input(PlayerHandle::new(0), TestInput(1)),
            Err(RollbackError::PredictionLimit),
            "past the window the session must stall, not guess deeper"
        );
    }

    #[test]
    fn confirming_frames_reopens_the_prediction_window() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync: Sync<TestGame> = Sync::new(2, 3, 0, PlayerHandle::new(0));
        let mut runner = TestRunner::new();

        for _ in 0..3 {
            sync.add_local_input(PlayerHandle::new(0), TestInput(1))
                .expect("within the window");
            step(&mut sync, &mut runner);
        }
        assert!(
            sync.add_local_input(PlayerHandle::new(0), TestInput(1))
                .is_err(),
            "confirming frames reopens the prediction window"
        );

        sync.confirm_through(Frame::new(1));
        assert_eq!(
            sync.last_confirmed_frame(),
            Frame::new(1),
            "the last confirmed frame is one"
        );
        assert_eq!(
            sync.frames_ahead(),
            1,
            "only frame 2 is simulated and unconfirmed after the confirm"
        );
        sync.add_local_input(PlayerHandle::new(0), TestInput(1))
            .expect("confirmation made room again");
    }

    #[test]
    fn an_unknown_player_handle_is_an_error_not_a_panic() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync = session();
        assert_eq!(
            sync.add_local_input(PlayerHandle::new(9), TestInput(0)),
            Err(RollbackError::InvalidPlayer(PlayerHandle::new(9))),
            "an unknown local player handle is an error, not a panic"
        );
        assert_eq!(
            sync.add_remote_input(PlayerHandle::new(9), Frame::new(0), TestInput(0)),
            Err(RollbackError::InvalidPlayer(PlayerHandle::new(9))),
            "an unknown remote player handle is an error, not a panic"
        );
    }

    #[test]
    fn inputs_are_reported_as_confirmed_or_predicted_honestly() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync = session();
        sync.add_local_input(PlayerHandle::new(0), TestInput(1))
            .expect("under the limit");
        let inputs = sync.synchronize_inputs();
        assert_eq!(inputs[0].1, InputStatus::Confirmed, "our own input is real");
        assert_eq!(
            inputs[1].1,
            InputStatus::Predicted,
            "the absent peer's is a guess"
        );
        let added: Vec<_> = sync.last_added_frames().collect();
        assert_eq!(
            added,
            vec![Frame::new(0), Frame::NULL],
            "inputs are reported as confirmed or predicted honestly"
        );
    }

    #[test]
    fn one_predicted_frame_is_allowed_once_the_frame_before_it_is_confirmed() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync: Sync<TestGame> = Sync::new(2, 1, 0, PlayerHandle::new(0));
        let mut runner = TestRunner::new();
        sync.add_local_input(PlayerHandle::new(0), TestInput(1))
            .expect("nothing is simulated yet");
        step(&mut sync, &mut runner);
        sync.add_remote_input(PlayerHandle::new(1), Frame::new(0), TestInput(2))
            .expect("valid player");
        sync.confirm_through(Frame::new(0));

        let second = sync.add_local_input(PlayerHandle::new(0), TestInput(1));

        assert!(
            second.is_ok(),
            "frame 0 is confirmed, so frame 1 is the one predicted frame that is allowed"
        );
        assert_eq!(sync.frames_ahead(), 0, "no simulated frame is unconfirmed");
    }

    #[test]
    fn with_no_prediction_a_frame_whose_inputs_are_all_real_is_simulated() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync: Sync<TestGame> = Sync::new(2, 0, 0, PlayerHandle::new(0));
        assert_eq!(
            sync.add_local_input(PlayerHandle::new(0), TestInput(1)),
            Err(RollbackError::PredictionLimit),
            "frame 0 is not confirmed, and nothing may be predicted"
        );
        sync.add_remote_input(PlayerHandle::new(1), Frame::new(0), TestInput(2))
            .expect("valid player");
        sync.confirm_through(Frame::new(0));

        let filed = sync.add_local_input(PlayerHandle::new(0), TestInput(1));

        assert!(
            filed.is_ok(),
            "frame 0 is confirmed, so it needs no prediction"
        );
    }

    #[test]
    fn a_confirmation_past_the_simulated_frames_is_held_at_the_last_simulated_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut sync: Sync<TestGame> = Sync::new(2, 8, 0, PlayerHandle::new(0));
        let mut runner = TestRunner::new();
        for _ in 0..3 {
            sync.add_local_input(PlayerHandle::new(0), TestInput(1))
                .expect("under the limit");
            step(&mut sync, &mut runner);
        }

        sync.confirm_through(Frame::new(100));

        assert_eq!(
            sync.last_confirmed_frame(),
            Frame::new(3),
            "a confirmation stops at the current frame, the next one to simulate"
        );
    }
}
