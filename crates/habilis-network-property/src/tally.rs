/// What a run did with its cases.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub(crate) ran: u32,
    pub(crate) skipped: u32,
    pub(crate) exhausted: u32,
}

impl Tally {
    /// The cases that the property accepted.
    #[must_use]
    pub fn ran(&self) -> u32 {
        self.ran
    }

    /// The cases that the property refused.
    #[must_use]
    pub fn skipped(&self) -> u32 {
        self.skipped
    }

    /// The accepted cases that used every byte of their buffer.
    #[must_use]
    pub fn exhausted(&self) -> u32 {
        self.exhausted
    }
}
