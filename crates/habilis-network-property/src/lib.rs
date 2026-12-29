//! A runner for properties over `arbitrary` values. It is a tool for tests only.
//!
//! A run has a fixed number of cases from a fixed base seed, so each run of one build tests the
//! same values. `PROPERTY_SEED` sets another base seed. A failure names the seed of its case, and
//! `PROPERTY_REPLAY` runs that case alone.
//!
//! ```
//! use habilis_network_property::{Property, text};
//!
//! Property::new(64).check(|input| {
//!     let name = text(input, 1..=8, "abc")?;
//!     assert!(!name.is_empty());
//!     Ok(())
//! });
//! ```

mod bounded;
mod property;
mod tally;

pub use bounded::{collection, text, unicode_char, unicode_text};
pub use property::Property;
pub use tally::Tally;
