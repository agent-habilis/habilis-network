mod spawn_plain;
mod test_relay_error;

pub use spawn_plain::spawn_plain;
pub use test_relay_error::TestRelayError;

/// Drop the relay speeds that the process measured, so that the next peer endpoint measures its
/// list itself. One test process stands for 2 members, and each real member is its own process.
#[cfg(feature = "iroh-test-utils")]
pub fn forget_relay_speeds() {
    super::relay::forget_speeds();
}
