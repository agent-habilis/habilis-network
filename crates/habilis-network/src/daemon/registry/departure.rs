//! Why a run that lives answers nobody for a time.

/// The step out of the mesh that a run is in. It answers nobody until the step ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::exhaustive_enums,
    reason = "a caller tells its reader what each departure does next, so a new one breaks the build of the caller"
)]
pub enum Departure {
    /// The run ends.
    Ends,
    /// A newer run of the member replaced this one, which leaves the mesh and then answers its app again.
    Retires,
}
