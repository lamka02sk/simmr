//! Wire types shared by the Simmr daemon and its clients.

/// Version of the wire protocol spoken between the daemon and its clients.
///
/// A client and a daemon may only talk when their versions are equal.
pub const PROTOCOL_VERSION: u32 = 0;

#[cfg(test)]
mod tests {
    use super::PROTOCOL_VERSION;

    #[test]
    fn protocol_version_starts_at_zero() {
        assert_eq!(PROTOCOL_VERSION, 0);
    }
}
