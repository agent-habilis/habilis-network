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

    /// Prints both counts, and asserts that the inputs reached both paths.
    ///
    /// # Panics
    /// If a path has no input.
    pub fn assert_both(self, parser: &str) {
        let Self { accepted, refused } = self;
        eprintln!("{parser}: accepted {accepted}, refused {refused}");
        assert!(
            accepted > 0 && refused > 0,
            "{parser}: accepted {accepted}, refused {refused}"
        );
    }
}
