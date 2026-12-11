//! Protocol versions and the rule that decides which two versions may talk.

use std::fmt;

use serde::{Deserialize, Serialize};

/// A protocol version.
///
/// The major is also sent in the connection preamble, so peers with different majors part
/// before any frame is decoded. Below major 1 every change is breaking and versions must
/// match exactly. From major 1, a minor only adds fields and variants, and the two sides
/// talk at the lower of their minors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProtoVersion {
    /// Incompatible changes.
    pub major: u16,
    /// Compatible additions within one major.
    pub minor: u16,
}

impl ProtoVersion {
    /// The version this build of the crate speaks.
    pub const CURRENT: Self = Self::new(0, 0);

    /// Builds a version from its parts.
    #[must_use]
    pub const fn new(major: u16, minor: u16) -> Self {
        Self { major, minor }
    }

    /// Whether this version promises compatibility across minors (major 1 and later).
    #[must_use]
    pub const fn is_stable(self) -> bool {
        self.major >= 1
    }

    /// Whether a connection negotiated at this version may use something introduced in
    /// `since`. Senders gate every newer field and variant with this.
    #[must_use]
    pub const fn includes(self, since: Self) -> bool {
        self.major == since.major && self.minor >= since.minor
    }
}

impl fmt::Display for ProtoVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

/// How many minors behind its own a daemon still serves clients, so a phone that updates
/// later than the laptop keeps working.
pub const CLIENT_MINOR_LAG: u16 = 2;

/// The versions one side can speak, lowest and highest, both inclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VersionRange {
    /// Lowest version spoken.
    pub min: ProtoVersion,
    /// Highest version spoken.
    pub max: ProtoVersion,
}

impl VersionRange {
    /// A range holding exactly one version.
    #[must_use]
    pub const fn exactly(version: ProtoVersion) -> Self {
        Self {
            min: version,
            max: version,
        }
    }

    /// What a daemon at `current` accepts from its clients: the same version below major
    /// 1, otherwise down to [`CLIENT_MINOR_LAG`] minors back within the same major.
    #[must_use]
    pub const fn served_by_daemon(current: ProtoVersion) -> Self {
        if current.is_stable() {
            Self {
                min: ProtoVersion::new(
                    current.major,
                    current.minor.saturating_sub(CLIENT_MINOR_LAG),
                ),
                max: current,
            }
        } else {
            Self::exactly(current)
        }
    }

    /// Whether `version` lies in this range.
    #[must_use]
    pub fn contains(self, version: ProtoVersion) -> bool {
        self.min <= version && version <= self.max
    }
}

impl fmt::Display for VersionRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.min == self.max {
            write!(f, "{}", self.max)
        } else {
            write!(f, "{} to {}", self.min, self.max)
        }
    }
}

/// What kind of link is being negotiated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LinkKind {
    /// A client (desktop, phone, `ctl`, helpers) talking to a daemon.
    Client,
    /// Home talking to one of its hosts. Home upgrades hosts, so these always match exactly.
    Peer,
}

/// Two sides cannot agree on a version.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("protocol version mismatch: this side speaks {ours}, the other side speaks {theirs}")]
pub struct VersionMismatch {
    /// The versions this side speaks.
    pub ours: VersionRange,
    /// The versions the other side speaks.
    pub theirs: VersionRange,
}

/// Picks the version a connection uses, or says why there is none.
///
/// The rules, in order:
///
/// - Peer links, and any link where either side is below major 1, need equal highest
///   versions.
/// - Otherwise the majors must be equal, and the connection uses the lower of the two
///   highest minors, provided both sides still speak it.
///
/// The function is symmetric: both sides reach the same answer from the same two ranges.
///
/// # Errors
///
/// [`VersionMismatch`] when no version satisfies both sides. A daemon answers it with
/// [`Rejected`](crate::Rejected) and the code
/// [`VersionMismatch`](crate::ErrorCode::VersionMismatch).
pub fn negotiate(
    ours: VersionRange,
    theirs: VersionRange,
    link: LinkKind,
) -> Result<ProtoVersion, VersionMismatch> {
    let mismatch = VersionMismatch { ours, theirs };
    let exact = matches!(link, LinkKind::Peer) || !ours.max.is_stable() || !theirs.max.is_stable();
    if exact {
        return if ours.max == theirs.max {
            Ok(ours.max)
        } else {
            Err(mismatch)
        };
    }
    if ours.max.major != theirs.max.major {
        return Err(mismatch);
    }
    let agreed = ours.max.min(theirs.max);
    if ours.contains(agreed) && theirs.contains(agreed) {
        Ok(agreed)
    } else {
        Err(mismatch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn v(major: u16, minor: u16) -> ProtoVersion {
        ProtoVersion::new(major, minor)
    }

    fn range(min: ProtoVersion, max: ProtoVersion) -> VersionRange {
        VersionRange { min, max }
    }

    #[test]
    fn below_major_one_versions_must_match_exactly() {
        let daemon = VersionRange::served_by_daemon(v(0, 3));
        assert_eq!(daemon, VersionRange::exactly(v(0, 3)));
        assert_eq!(
            negotiate(daemon, VersionRange::exactly(v(0, 3)), LinkKind::Client),
            Ok(v(0, 3))
        );
        assert!(negotiate(daemon, VersionRange::exactly(v(0, 2)), LinkKind::Client).is_err());
        assert!(negotiate(daemon, VersionRange::exactly(v(0, 4)), LinkKind::Client).is_err());
        // A client claiming to still speak 0.3 does not help: unstable versions are exact.
        assert!(negotiate(daemon, range(v(0, 3), v(0, 4)), LinkKind::Client).is_err());
    }

    #[test]
    fn stable_clients_talk_at_the_lower_minor() {
        let daemon = VersionRange::served_by_daemon(v(1, 5));
        assert_eq!(daemon, range(v(1, 3), v(1, 5)));
        assert_eq!(
            negotiate(daemon, VersionRange::exactly(v(1, 5)), LinkKind::Client),
            Ok(v(1, 5))
        );
        assert_eq!(
            negotiate(daemon, VersionRange::exactly(v(1, 4)), LinkKind::Client),
            Ok(v(1, 4))
        );
        assert_eq!(
            negotiate(daemon, VersionRange::exactly(v(1, 3)), LinkKind::Client),
            Ok(v(1, 3))
        );
        assert!(negotiate(daemon, VersionRange::exactly(v(1, 2)), LinkKind::Client).is_err());
    }

    #[test]
    fn a_newer_client_talks_down_to_an_older_daemon() {
        let daemon = VersionRange::served_by_daemon(v(1, 2));
        let phone = range(v(1, 0), v(1, 4));
        assert_eq!(negotiate(daemon, phone, LinkKind::Client), Ok(v(1, 2)));
        // A client that dropped support for the daemon's minor cannot talk to it.
        assert!(negotiate(daemon, range(v(1, 3), v(1, 4)), LinkKind::Client).is_err());
    }

    #[test]
    fn majors_never_mix() {
        let daemon = VersionRange::served_by_daemon(v(2, 0));
        assert!(negotiate(daemon, VersionRange::exactly(v(1, 9)), LinkKind::Client).is_err());
        assert!(negotiate(daemon, VersionRange::exactly(v(3, 0)), LinkKind::Client).is_err());
    }

    #[test]
    fn peers_match_exactly_even_when_stable() {
        let home = VersionRange::exactly(v(1, 5));
        assert_eq!(
            negotiate(home, VersionRange::exactly(v(1, 5)), LinkKind::Peer),
            Ok(v(1, 5))
        );
        assert!(negotiate(home, VersionRange::exactly(v(1, 4)), LinkKind::Peer).is_err());
    }

    #[test]
    fn negotiation_is_symmetric() {
        let ranges = [
            VersionRange::exactly(v(0, 0)),
            VersionRange::exactly(v(0, 1)),
            range(v(1, 0), v(1, 4)),
            range(v(1, 3), v(1, 5)),
            VersionRange::exactly(v(1, 2)),
            VersionRange::exactly(v(2, 0)),
        ];
        for a in ranges {
            for b in ranges {
                for link in [LinkKind::Client, LinkKind::Peer] {
                    assert_eq!(
                        negotiate(a, b, link).ok(),
                        negotiate(b, a, link).ok(),
                        "{a} and {b} over {link:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn gating_by_negotiated_version() {
        assert!(v(1, 4).includes(v(1, 3)));
        assert!(v(1, 4).includes(v(1, 4)));
        assert!(!v(1, 4).includes(v(1, 5)));
        assert!(!v(2, 0).includes(v(1, 0)));
    }

    #[test]
    fn mismatch_message_names_both_sides() {
        let err = negotiate(
            VersionRange::exactly(v(0, 1)),
            VersionRange::exactly(v(0, 2)),
            LinkKind::Client,
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "protocol version mismatch: this side speaks 0.1, the other side speaks 0.2"
        );
    }
}
