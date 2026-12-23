//! One player's inputs, indexed by frame, with prediction.
//!
//! This is the piece that makes rollback possible. When the simulation asks
//! for a frame we don't have an input for yet — the normal case for a remote
//! player — the queue *predicts* by repeating that player's last known input
//! and remembers that it did. When the real input eventually arrives, the
//! queue compares it against what it guessed; the first frame where they
//! disagree is [`InputQueue::first_incorrect_frame`], and that is the frame
//! the session must roll back to.
//!
//! Ported from GGPO's `InputQueue`, keeping its structure (a frame-indexed
//! ring buffer, a single in-flight prediction) because the invariants are
//! subtle and worth inheriting rather than rediscovering.

use crate::config::Config;
use crate::frame::{Frame, InputStatus};

use std::fmt;
/// Ring-buffer capacity, in frames, unless a queue is given another `LEN`.
///
/// Bounds how far back a late input can still be filed. Must comfortably
/// exceed any sane `max_prediction`; GGPO uses the same 128.
pub(crate) const QUEUE_LEN: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Slot<I> {
    frame: Frame,
    input: I,
}

impl<I: Default> Default for Slot<I> {
    fn default() -> Self {
        Self {
            frame: Frame::NULL,
            input: I::default(),
        }
    }
}

/// One player's input history, with prediction for the frames not yet known.
#[derive(Clone)]
pub(crate) struct InputQueue<T: Config, const LEN: usize = QUEUE_LEN> {
    /// Frame-indexed ring. A slot is live iff its frame is within
    /// `[tail_frame, last_added_frame]`.
    inputs: Vec<Slot<T::Input>>,
    /// Next write position.
    head: usize,
    /// Oldest live position.
    tail: usize,
    /// Live slot count.
    length: usize,
    /// Nothing added yet — distinguishes "empty" from "wrapped".
    first_frame: bool,
    /// Highest frame accepted *after* frame delay — the ring's own
    /// numbering, and what [`Self::confirmed`] indexes against.
    last_added_frame: Frame,
    /// Highest frame accepted *before* frame delay — the caller's numbering.
    ///
    /// Tracked separately because the two live in different frame spaces
    /// once `frame_delay` is non-zero: the caller adds frame N and the ring
    /// stores it at N + delay. Checking arrival order against the ring's
    /// numbering would compare the two and reject every ordinary input.
    last_user_added_frame: Frame,
    /// Earliest frame where a real input contradicted our guess, or
    /// [`Frame::NULL`] if every guess so far held up.
    first_incorrect_frame: Frame,
    /// Last frame the simulation asked for, so we know when a prediction has
    /// caught up with reality.
    last_requested_frame: Frame,
    /// Frames of deliberate local input delay. Trades responsiveness for a
    /// lower chance of ever needing to predict.
    frame_delay: usize,
    /// The guess currently in flight. `frame == Frame::NULL` means we are not
    /// predicting — everything asked for so far was real.
    prediction: Slot<T::Input>,
}

impl<T: Config, const LEN: usize> fmt::Debug for InputQueue<T, LEN> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("InputQueue");
        debug
            .field("length", &self.length)
            .field("last_added_frame", &self.last_added_frame)
            .field("first_incorrect_frame", &self.first_incorrect_frame);
        debug
            .field("predicting", &(self.prediction.frame != Frame::NULL))
            .finish_non_exhaustive()
    }
}

impl<T: Config, const LEN: usize> InputQueue<T, LEN> {
    pub(crate) fn new() -> Self {
        Self {
            inputs: vec![Slot::default(); LEN],
            head: 0,
            tail: 0,
            length: 0,
            first_frame: true,
            last_added_frame: Frame::NULL,
            last_user_added_frame: Frame::NULL,
            first_incorrect_frame: Frame::NULL,
            last_requested_frame: Frame::NULL,
            frame_delay: 0,
            prediction: Slot::default(),
        }
    }

    pub(crate) fn set_frame_delay(&mut self, delay: usize) {
        self.frame_delay = delay;
    }

    pub(crate) fn first_incorrect_frame(&self) -> Frame {
        self.first_incorrect_frame
    }

    pub(crate) fn last_added_frame(&self) -> Frame {
        self.last_added_frame
    }

    /// The oldest frame still held, or [`Frame::NULL`] when empty.
    fn tail_frame(&self) -> Frame {
        if self.length == 0 {
            Frame::NULL
        } else {
            self.inputs[self.tail].frame
        }
    }

    /// Abandon the current prediction from `frame` on, after the session has
    /// rolled back and re-simulated. Everything before `frame` is settled.
    pub(crate) fn reset_prediction(&mut self, frame: Frame) {
        debug_assert!(
            self.first_incorrect_frame == Frame::NULL || frame <= self.first_incorrect_frame,
            "no incorrect frame is recorded, or the reset starts at or before it"
        );
        self.prediction.frame = Frame::NULL;
        self.first_incorrect_frame = Frame::NULL;
        self.last_requested_frame = Frame::NULL;
    }

    /// The input for `frame`: the real one if we have it, otherwise a guess.
    ///
    /// Asking for a frame we are already known to have mispredicted is a
    /// caller bug — the session must roll back first.
    pub(crate) fn input(&mut self, frame: Frame) -> (T::Input, InputStatus) {
        debug_assert!(
            self.first_incorrect_frame == Frame::NULL,
            "asked for an input while a misprediction is outstanding; roll back first"
        );
        // The highest frame asked for since the last reset: a prediction has caught up with reality only when it
        // has reached every frame that was handed a guess, so a lower ask does not forget a higher one.
        self.last_requested_frame = self.last_requested_frame.max(frame);

        if self.prediction.frame == Frame::NULL {
            if let Some(input) = self.confirmed(frame) {
                return (input, InputStatus::Confirmed);
            }
            // We don't have it — start predicting by repeating the last
            // known input (the default, if there is no history yet).
            //
            // The prediction is stamped with the frame the *next real input
            // will fill*, which is not necessarily the frame being asked
            // for. A peer that finished its handshake later than us starts
            // sending from its frame 0 while we are already several frames
            // in, so its first real input arrives for a frame we have
            // already predicted past. Stamping the requested frame here
            // would then mismatch that arrival and lose the misprediction
            // — which is exactly the case rollback exists to handle.
            let fills_at = if self.last_added_frame == Frame::NULL {
                Frame::ZERO
            } else {
                self.last_added_frame + 1
            };
            self.prediction = Slot {
                frame: fills_at,
                input: if self.last_added_frame == Frame::NULL {
                    T::Input::default()
                } else {
                    self.inputs[self.prev_head()].input
                },
            };
        }
        (self.prediction.input, InputStatus::Predicted)
    }

    /// The real input for `frame`, if it is in the ring.
    fn confirmed(&self, frame: Frame) -> Option<T::Input> {
        if self.length == 0 {
            return None;
        }
        let tail_frame = self.tail_frame();
        if frame < tail_frame || frame > self.last_added_frame {
            return None;
        }
        let offset = usize::try_from(frame - tail_frame).ok()?;
        if offset >= self.length {
            return None;
        }
        let slot = self.inputs[(self.tail + offset) % LEN];
        debug_assert_eq!(
            slot.frame, frame,
            "the input slot holds the frame that was asked for"
        );
        Some(slot.input)
    }

    fn prev_head(&self) -> usize {
        (self.head + LEN - 1) % LEN
    }

    /// Record a real input for `frame`, applying this queue's frame delay.
    ///
    /// Returns the frame it was actually filed under, or [`Frame::NULL`] if it
    /// was dropped (which happens when the delay shrinks and the input lands
    /// behind what we already have, or when `frame` does not follow the last
    /// frame offered: the queue is left as it was).
    pub(crate) fn add_input(&mut self, frame: Frame, input: T::Input) -> Frame {
        if self.last_user_added_frame != Frame::NULL && frame != self.last_user_added_frame + 1 {
            return Frame::NULL;
        }
        // The order is that of the frames offered, so a frame that is dropped below counts too.
        self.last_user_added_frame = frame;
        let target = self.advance_queue_head(frame);
        if target == Frame::NULL {
            return Frame::NULL;
        }
        self.add_delayed_input(target, input);
        target
    }

    /// Apply `frame_delay` and fill any gap the delay opened, returning the
    /// frame the caller's input should occupy.
    fn advance_queue_head(&mut self, frame: Frame) -> Frame {
        let mut expected = if self.first_frame {
            Frame::ZERO
        } else {
            self.inputs[self.prev_head()].frame + 1
        };
        let delayed = frame + i32::try_from(self.frame_delay).unwrap_or(0);

        // A gap wider than the ring would overwrite all of it, one filler at a time: a peer whose
        // first input is frame 2 000 000 000 would hold this loop for that many turns. No honest
        // delay is that wide, so the input is dropped.
        let gap = i64::from(delayed - expected);
        if gap > i64::try_from(LEN).unwrap_or(i64::MAX) {
            return Frame::NULL;
        }
        if expected > delayed {
            // The delay shrank and this input belongs in the past. Drop it;
            // the frame it would have occupied already has an input.
            return Frame::NULL;
        }
        // The delay grew: repeat the last input to bridge the gap so the
        // queue stays frame-contiguous. Filed through `add_delayed_input`
        // rather than pushed straight in, because a filler settles any
        // prediction standing on its frame exactly as a real input would —
        // skipping that leaves the prediction cursor behind and the next
        // real input arrives against the wrong frame.
        while expected < delayed {
            let filler = self.inputs[self.prev_head()].input;
            self.add_delayed_input(expected, filler);
            expected += 1;
        }
        delayed
    }

    /// Append a slot, ageing out the oldest frame once the ring is full.
    ///
    /// Self-trimming is why there is no explicit "discard confirmed frames"
    /// step: `LEN` frames of history is far more than any rollback
    /// can reach, so anything that falls off the back was unreachable anyway.
    fn push(&mut self, slot: Slot<T::Input>) {
        self.inputs[self.head] = slot;
        self.head = (self.head + 1) % LEN;
        if self.length == LEN {
            self.tail = (self.tail + 1) % LEN;
        } else {
            self.length += 1;
        }
        self.first_frame = false;
    }

    /// File a real input and check it against any prediction it settles.
    fn add_delayed_input(&mut self, frame: Frame, input: T::Input) {
        self.push(Slot { frame, input });
        self.last_added_frame = frame;

        if self.prediction.frame == Frame::NULL {
            return;
        }
        debug_assert_eq!(
            frame, self.prediction.frame,
            "the prediction is at the frame being added"
        );
        // The guess was wrong: remember the earliest frame it went wrong at.
        if self.first_incorrect_frame == Frame::NULL && self.prediction.input != input {
            self.first_incorrect_frame = frame;
        }
        if self.prediction.frame == self.last_requested_frame
            && self.first_incorrect_frame == Frame::NULL
        {
            // Reality caught up and we were right the whole way. Stop
            // predicting.
            self.prediction.frame = Frame::NULL;
        } else {
            self.prediction.frame += 1;
        }
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::InputQueue;
    use crate::frame::{Frame, InputStatus};
    use crate::test_game::{TestGame, TestInput};

    fn queue() -> InputQueue<TestGame> {
        InputQueue::new()
    }

    #[test]
    fn an_input_that_skips_a_frame_is_refused_and_leaves_the_queue_as_it_was() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.add_input(Frame::new(0), TestInput(7));

        let skipped = queue.add_input(Frame::new(2), TestInput(9));
        let repeated = queue.add_input(Frame::new(0), TestInput(9));
        let next = queue.add_input(Frame::new(1), TestInput(8));

        assert_eq!(skipped, Frame::NULL, "a frame past the next is refused");
        assert_eq!(repeated, Frame::NULL, "a frame already filed is refused");
        assert_eq!(next, Frame::new(1), "the frame that follows is filed");
        assert_eq!(
            queue.input(Frame::new(1)),
            (TestInput(8), InputStatus::Confirmed),
            "and holds its own input"
        );
    }

    /// The kani counterexample of the prediction machine: a frame is asked for and guessed, then a lower frame is asked for, and the
    /// reality that fills the lower frame must not end the prediction that the higher frame still stands on.
    #[test]
    fn asking_for_a_lower_frame_does_not_forget_a_guess_handed_out_for_a_higher_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        let (guess, status) = queue.input(Frame::new(1));
        assert_eq!(status, InputStatus::Predicted, "nothing is known yet");
        let _ = queue.input(Frame::new(0));

        queue.add_input(Frame::new(0), guess);
        queue.add_input(Frame::new(1), TestInput(guess.0 + 1));

        assert_eq!(
            queue.first_incorrect_frame(),
            Frame::new(1),
            "the real input of frame 1 differs from the guess that frame 1 was simulated with"
        );
    }

    #[test]
    fn a_known_input_comes_back_confirmed() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.add_input(Frame::new(0), TestInput(7));
        assert_eq!(
            queue.input(Frame::new(0)),
            (TestInput(7), InputStatus::Confirmed),
            "a known input comes back confirmed"
        );
        assert_eq!(
            queue.first_incorrect_frame(),
            Frame::NULL,
            "a known input leaves no misprediction"
        );
    }

    #[test]
    fn an_unknown_input_is_predicted_by_repeating_the_last_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.add_input(Frame::new(0), TestInput(7));
        let _ = queue.input(Frame::new(0));
        // Frame 1 hasn't arrived; the guess is "same as frame 0".
        assert_eq!(
            queue.input(Frame::new(1)),
            (TestInput(7), InputStatus::Predicted),
            "an unknown input is predicted by repeating the last one"
        );
    }

    #[test]
    fn the_very_first_frame_predicts_the_default_input() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        assert_eq!(
            queue.input(Frame::new(0)),
            (TestInput::default(), InputStatus::Predicted),
            "the very first frame predicts the default input"
        );
    }

    #[test]
    fn a_prediction_that_turns_out_right_reports_no_misprediction() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.add_input(Frame::new(0), TestInput(7));
        let _ = queue.input(Frame::new(0));
        let _ = queue.input(Frame::new(1)); // predicts 7
        queue.add_input(Frame::new(1), TestInput(7)); // and 7 is what actually happened
        assert_eq!(
            queue.first_incorrect_frame(),
            Frame::NULL,
            "a right prediction reports no misprediction"
        );
    }

    #[test]
    fn a_prediction_that_turns_out_wrong_reports_the_frame_it_broke_at() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.add_input(Frame::new(0), TestInput(7));
        let _ = queue.input(Frame::new(0));
        let _ = queue.input(Frame::new(1)); // predicts 7
        queue.add_input(Frame::new(1), TestInput(9)); // but the player did something else
        assert_eq!(
            queue.first_incorrect_frame(),
            Frame::new(1),
            "a wrong prediction reports the frame it broke at"
        );
    }

    #[test]
    fn only_the_earliest_misprediction_is_reported() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.add_input(Frame::new(0), TestInput(1));
        let _ = queue.input(Frame::new(0));
        let _ = queue.input(Frame::new(1));
        let _ = queue.input(Frame::new(2));
        queue.add_input(Frame::new(1), TestInput(2)); // wrong here
        queue.add_input(Frame::new(2), TestInput(3)); // and here, but 1 is what we roll back to
        assert_eq!(
            queue.first_incorrect_frame(),
            Frame::new(1),
            "only the earliest misprediction is reported"
        );
    }

    #[test]
    fn resetting_prediction_clears_the_misprediction() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.add_input(Frame::new(0), TestInput(1));
        let _ = queue.input(Frame::new(0));
        let _ = queue.input(Frame::new(1));
        queue.add_input(Frame::new(1), TestInput(2));
        assert_eq!(
            queue.first_incorrect_frame(),
            Frame::new(1),
            "resetting prediction clears the misprediction"
        );

        queue.reset_prediction(Frame::new(1));
        assert_eq!(
            queue.first_incorrect_frame(),
            Frame::NULL,
            "after the reset no frame is reported as incorrect"
        );
        // The real input is still there — the rollback re-reads it as truth.
        assert_eq!(
            queue.input(Frame::new(1)),
            (TestInput(2), InputStatus::Confirmed),
            "after the reset the frame reads its real input"
        );
    }

    #[test]
    fn frame_delay_files_an_input_later_than_it_was_made() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        queue.set_frame_delay(3);
        assert_eq!(
            queue.add_input(Frame::new(0), TestInput(5)),
            Frame::new(3),
            "frame delay files an input later than it was made"
        );
        // A second add must be accepted too: the caller counts from 0 while
        // the ring counts from 0 + delay, and conflating the two rejects
        // every input after the first.
        assert_eq!(
            queue.add_input(Frame::new(1), TestInput(6)),
            Frame::new(4),
            "the second delayed input is filed one frame later"
        );
        // The delayed frames before it are filled so the queue stays
        // contiguous, and they read as the default input.
        assert_eq!(
            queue.input(Frame::new(0)),
            (TestInput::default(), InputStatus::Confirmed),
            "the frame before the delay reads the default input"
        );
        assert_eq!(
            queue.input(Frame::new(3)),
            (TestInput(5), InputStatus::Confirmed),
            "the delayed input is readable at its filed frame"
        );
    }

    /// The oldest frame that the ring still holds moves with the head, whatever number of frames went past the ring: three
    /// frames over the length drop exactly three, and the rest read back their own inputs.
    #[test]
    fn a_ring_that_wrapped_by_a_few_frames_drops_exactly_those_frames() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        let length = i32::try_from(super::QUEUE_LEN).expect("the ring length fits an i32");
        let span = length + 3;
        for number in 0..span {
            queue.add_input(Frame::new(number), TestInput(number));
        }

        assert!(
            queue.confirmed(Frame::new(2)).is_none(),
            "the third frame from the start is aged out"
        );
        assert_eq!(
            queue.confirmed(Frame::new(3)),
            Some(TestInput(3)),
            "the oldest frame that is kept reads back its input"
        );
        assert_eq!(
            queue.confirmed(Frame::new(span - 1)),
            Some(TestInput(span - 1)),
            "the newest frame reads back its input"
        );
    }

    /// A delay that opens a gap as wide as the ring is filled, and one frame wider is refused.
    #[test]
    fn a_delay_as_wide_as_the_ring_is_filled_and_a_wider_one_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let length = i32::try_from(super::QUEUE_LEN).expect("the ring length fits an i32");
        let mut as_wide = queue();
        as_wide.set_frame_delay(super::QUEUE_LEN);
        let mut wider = queue();
        wider.set_frame_delay(super::QUEUE_LEN + 1);

        assert_eq!(
            as_wide.add_input(Frame::new(0), TestInput(5)),
            Frame::new(length),
            "a gap as wide as the ring is bridged"
        );
        assert_eq!(
            wider.add_input(Frame::new(0), TestInput(5)),
            Frame::NULL,
            "a gap wider than the ring is refused"
        );
    }

    #[test]
    fn the_ring_ages_out_old_frames_instead_of_corrupting() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();
        // Push well past the ring's capacity.
        let span = i32::try_from(super::QUEUE_LEN).expect("the ring length fits an i32") * 2;
        for number in 0..span {
            queue.add_input(Frame::new(number), TestInput(number));
        }
        let newest = Frame::new(span - 1);
        assert_eq!(
            queue.last_added_frame(),
            newest,
            "the ring ages out old frames"
        );
        // Recent frames survive intact...
        assert_eq!(
            queue.input(newest),
            (TestInput(newest.get()), InputStatus::Confirmed),
            "the newest frame reads back its input"
        );
        // ...and an ancient one is simply gone, not silently wrong.
        assert!(
            queue.confirmed(Frame::ZERO).is_none(),
            "the oldest frame is no longer confirmed"
        );
    }

    #[test]
    fn a_first_input_far_past_the_ring_is_refused_not_filled_in_one_frame_at_a_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut queue = queue();

        let filed = queue.add_input(Frame::new(1_000_000), TestInput(1));

        assert_eq!(
            filed,
            Frame::NULL,
            "a gap wider than the ring would overwrite all of it, so the input is dropped"
        );
    }
}
