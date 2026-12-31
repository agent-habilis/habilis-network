//! Kani proofs of the header bytes of the received datagrams, for every skew of the counters.

use crate::daemon::state::socket_bytes::SocketBytes;

/// The header bytes are between 28 and 48 for each datagram, for every count of datagrams that fits a `u32` (a count
/// that does not fit saturates the product, which the unit tests of the counters cover) and for every reading of the counters, a skew included: no
/// bytes of `IPv4` at all, more `IPv6` bytes than bytes in all, or datagrams with no byte counted. No reading
/// divides by zero or panics.
#[kani::proof]
fn the_header_bytes_stay_between_the_two_header_sizes_for_any_counters() {
    let datagrams: u32 = kani::any();
    let reading = SocketBytes {
        recv_datagrams: u64::from(datagrams),
        recv_udp: kani::any(),
        recv_ipv6: kani::any(),
        ..SocketBytes::default()
    };

    let headers = reading.header_bytes_in();

    assert!(
        headers >= 28 * u64::from(datagrams) && headers <= 48 * u64::from(datagrams),
        "each datagram has the header of IPv4 or of IPv6, never less and never more"
    );
    kani::cover!(
        reading.recv_udp == 0 && datagrams > 0,
        "datagrams with no byte counted"
    );
    kani::cover!(
        reading.recv_ipv6 > reading.recv_udp,
        "more IPv6 bytes than bytes in all"
    );
    kani::cover!(
        datagrams > 0 && reading.recv_ipv6 > 0 && reading.recv_ipv6 < reading.recv_udp,
        "a mix of the two families"
    );
}
