//! What a client says about itself, and how it behaves when the link drops.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use simmr_proto::{
    BuildId, ClientAuth, ClientRole, Feature, ProtoVersion, Sha256Digest, VersionRange,
};

/// How a [`Client`](crate::Client) presents itself and how long it waits.
///
/// [`ClientConfig::new`] fills in working defaults; the app overrides the
/// fields it knows better, such as its real version and build.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// The role the daemon checks against the peer process.
    pub role: ClientRole,
    /// Protocol versions the client speaks. The handshake needs one both
    /// sides speak; [`ProtoVersion::CURRENT`] alone is the normal value.
    pub proto: VersionRange,
    /// Semantic version of the client binary, shown by the daemon.
    pub app_version: String,
    /// Exact build of the client binary.
    pub build: BuildId,
    /// Credentials the role needs, if any.
    pub auth: ClientAuth,
    /// Capabilities to advertise, such as
    /// [`Feature::Browser`](simmr_proto::Feature::Browser) for the desktop.
    pub features: Vec<Feature>,
    /// How long connecting and the handshake together may take.
    pub handshake_timeout: Duration,
    /// How long one request waits for its response.
    pub request_timeout: Duration,
    /// What to do when the connection is lost.
    pub reconnect: ReconnectPolicy,
    /// How many events one subscription buffers before a slow consumer
    /// skips ahead to a fresh snapshot.
    pub subscription_capacity: usize,
}

impl ClientConfig {
    /// A config for `role` that speaks the current protocol, with a 5 s
    /// handshake timeout, a 30 s request timeout, reconnection on and a
    /// 64-event subscription buffer.
    #[must_use]
    pub fn new(role: ClientRole) -> Self {
        Self {
            role,
            proto: VersionRange::exactly(ProtoVersion::CURRENT),
            app_version: env!("CARGO_PKG_VERSION").to_owned(),
            build: BuildId {
                git_sha: String::new(),
                sha256: Sha256Digest::from_bytes([0; 32]),
            },
            auth: ClientAuth::None,
            features: Vec::new(),
            handshake_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
            reconnect: ReconnectPolicy::default(),
            subscription_capacity: 64,
        }
    }
}

/// How long to wait between attempts to reach the daemon again.
///
/// The delay doubles per attempt from [`initial`](Self::initial) up to
/// [`max`](Self::max), with a spread of [`jitter`](Self::jitter) per mille so
/// many clients do not retry in lockstep. Start from
/// [`ReconnectPolicy::default`] and change fields: the type is
/// `#[non_exhaustive]`, so it has no struct literal outside this crate. A
/// connection made over a one-shot stream (see
/// [`Client::connect_stream`](crate::Client::connect_stream)) never
/// reconnects, because there is nothing to connect to again.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReconnectPolicy {
    /// Whether to reconnect at all.
    pub enabled: bool,
    /// The first delay.
    pub initial: Duration,
    /// The longest delay.
    pub max: Duration,
    /// Random spread around the delay, in per mille: 200 is ±20 %.
    pub jitter: u16,
    /// How many attempts to make before giving up; `None` keeps trying
    /// until the client is closed.
    pub attempts: Option<u32>,
    /// A fixed base for the jitter, for tests that need a reproducible
    /// schedule. `None` takes a new one from the clock for each delay.
    pub seed: Option<u64>,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            initial: Duration::from_millis(100),
            max: Duration::from_secs(30),
            jitter: 200,
            attempts: None,
            seed: None,
        }
    }
}

impl ReconnectPolicy {
    /// The delay before attempt number `attempt` (counting from 1).
    ///
    /// `jitter_seed` chooses the spread, so the schedule is a pure function
    /// of its inputs and can be tested exactly.
    #[must_use]
    pub fn delay(&self, attempt: u32, jitter_seed: u64) -> Duration {
        let attempt = attempt.max(1);
        let shift = attempt - 1;
        let base = if shift >= 32 {
            self.max
        } else {
            self.initial.saturating_mul(1u32 << shift).min(self.max)
        };
        if self.jitter == 0 {
            return base;
        }
        let spread = u64::from(self.jitter.min(1000));
        let draw = splitmix64(jitter_seed ^ u64::from(attempt)) % (spread * 2 + 1);
        let per_mille = 1000 - spread + draw;
        let per_mille = u32::try_from(per_mille).unwrap_or(1000);
        (base.saturating_mul(per_mille) / 1000).clamp(Duration::from_millis(1), self.max)
    }

    /// The seed to spread `attempt`'s delay with: the configured one, or a
    /// fresh one from the clock.
    pub(crate) fn jitter_seed(&self) -> u64 {
        self.seed.unwrap_or_else(clock_seed)
    }
}

/// A small, fast, deterministic mixer, used only to spread reconnect delays.
fn splitmix64(seed: u64) -> u64 {
    let mut z = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A varying number from the clock.
fn clock_seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() ^ u64::from(since.subsec_nanos()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(jitter: u16) -> ReconnectPolicy {
        ReconnectPolicy {
            jitter,
            initial: Duration::from_millis(100),
            max: Duration::from_secs(10),
            ..ReconnectPolicy::default()
        }
    }

    #[test]
    fn the_delay_doubles_from_the_initial_one_and_stops_at_the_maximum() {
        let policy = policy(0);
        assert_eq!(policy.delay(1, 0), Duration::from_millis(100));
        assert_eq!(policy.delay(2, 0), Duration::from_millis(200));
        assert_eq!(policy.delay(3, 0), Duration::from_millis(400));
        assert_eq!(policy.delay(4, 0), Duration::from_millis(800));
        assert_eq!(policy.delay(8, 0), Duration::from_secs(10));
        assert_eq!(policy.delay(64, 0), Duration::from_secs(10));
        assert_eq!(policy.delay(u32::MAX, 0), Duration::from_secs(10));
        // Attempt 0 is the same as the first attempt.
        assert_eq!(policy.delay(0, 0), policy.delay(1, 0));
    }

    #[test]
    fn jitter_stays_within_its_band_and_varies_with_the_seed() {
        let policy = policy(200);
        let mut seen = std::collections::HashSet::new();
        for seed in 0..64 {
            let delay = policy.delay(3, seed);
            assert!(
                delay >= Duration::from_millis(320) && delay <= Duration::from_millis(480),
                "{delay:?} for seed {seed}"
            );
            seen.insert(delay);
        }
        assert!(seen.len() > 1, "the spread really varies");
        // The same seed gives the same delay: the schedule is reproducible.
        assert_eq!(policy.delay(3, 7), policy.delay(3, 7));
    }

    #[test]
    fn jitter_never_pushes_past_the_maximum() {
        let policy = ReconnectPolicy {
            max: Duration::from_millis(150),
            ..policy(1000)
        };
        for seed in 0..64 {
            assert!(policy.delay(9, seed) <= Duration::from_millis(150));
        }
    }

    #[test]
    fn a_configured_seed_makes_the_jitter_reproducible() {
        let mut policy = policy(300);
        policy.seed = Some(42);
        let first: Vec<_> = (1..=4)
            .map(|n| policy.delay(n, policy.jitter_seed()))
            .collect();
        let again: Vec<_> = (1..=4)
            .map(|n| policy.delay(n, policy.jitter_seed()))
            .collect();
        assert_eq!(first, again);
    }
}
