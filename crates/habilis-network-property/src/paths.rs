/// How many inputs of a property a parser took, and how many it refused. A property of a parser
/// that reaches one path alone tests less than it says.
#[derive(Debug, Default, Clone, Copy)]
pub struct Paths {
    accepted: usize,
    refused: usize,
}

impl Paths {
    /// Counts 1 input.
    pub fn record(
        &mut self,
        // true means that the parser took the input
        accepted: bool,
    ) {
        if accepted {
            self.accepted += 1;
        } else {
            self.refused += 1;
        }
    }

    /// The fewest inputs that a path needs. With a floor of 1, another seed can leave the path with
    /// no input, and the property fails with no fault in the parser.
    const FLOOR: usize = 16;

    /// Prints both counts, and asserts that the inputs reached both paths. Record only an input
    /// whose result the test does not know before: a valid input that the test made says nothing.
    ///
    /// # Panics
    /// If a path has fewer than 16 inputs.
    pub fn assert_both(self, parser: &str) {
        let Self { accepted, refused } = self.print(parser);
        assert!(
            accepted >= Self::FLOOR && refused >= Self::FLOOR,
            "{parser}: accepted {accepted}, refused {refused}"
        );
    }

    /// [`Self::assert_both`] for a parser that takes almost no edit of a valid input, because a
    /// hash or a seal covers it: it asks for the refused path only. An edit that changes no
    /// covered byte, such as space around a text, can still pass.
    ///
    /// # Panics
    /// If the refused path has fewer than 16 inputs.
    pub fn assert_refused(self, parser: &str) {
        let Self { accepted, refused } = self.print(parser);
        assert!(
            refused >= Self::FLOOR,
            "{parser}: accepted {accepted}, refused {refused}"
        );
    }

    fn print(self, parser: &str) -> Self {
        let Self { accepted, refused } = self;
        eprintln!("{parser}: accepted {accepted}, refused {refused}");
        self
    }
}
