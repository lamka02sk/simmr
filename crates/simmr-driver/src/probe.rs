//! What a driver finds out about an agent: its version, account kind, models and
//! capabilities.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use simmr_proto::ModelInfo;

use crate::caps::Capabilities;
use crate::ids::NativeSessionId;

/// A release of an agent, as `major.minor.patch`.
///
/// Ordered numerically, so `2.1.340` is newer than `2.1.99`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AgentVersion {
    /// Major version.
    pub major: u32,
    /// Minor version.
    pub minor: u32,
    /// Patch version.
    pub patch: u32,
}

impl AgentVersion {
    /// Builds a version from its three numbers.
    #[must_use]
    pub const fn new(major: u32, minor: u32, patch: u32) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }
}

impl fmt::Display for AgentVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// A version string that is not `major.minor.patch`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("not a version: {0:?}")]
pub struct VersionError(pub String);

impl FromStr for AgentVersion {
    type Err = VersionError;

    /// Parses exactly `major.minor.patch`, three decimal numbers. Anything around them,
    /// such as a pre-release suffix or a product name, is the caller's to strip.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let err = || VersionError(s.to_owned());
        let mut parts = s.split('.');
        let mut next = || -> Result<u32, VersionError> {
            let part = parts.next().ok_or_else(err)?;
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                return Err(err());
            }
            part.parse().map_err(|_| err())
        };
        let version = Self::new(next()?, next()?, next()?);
        if parts.next().is_some() {
            return Err(err());
        }
        Ok(version)
    }
}

/// The versions of an agent a driver accepts.
///
/// Agents update themselves often, so a version newer than any tested one still runs,
/// with a notice; only versions below the floor are refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct VersionPolicy {
    /// The oldest version the driver supports.
    pub floor: AgentVersion,
    /// The newest version the driver was tested with.
    pub highest_tested: AgentVersion,
}

impl VersionPolicy {
    /// Where `version` stands in this policy.
    #[must_use]
    pub fn support(&self, version: AgentVersion) -> VersionSupport {
        if version < self.floor {
            VersionSupport::TooOld
        } else if version > self.highest_tested {
            VersionSupport::NewerThanTested
        } else {
            VersionSupport::Supported
        }
    }
}

/// Whether an installed agent version can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VersionSupport {
    /// Within the tested range.
    Supported,
    /// Newer than any tested version: it runs, and the user sees a one-time notice.
    NewerThanTested,
    /// Older than the floor: the agent is unavailable.
    TooOld,
}

/// How the agent is signed in, as the agent itself reports it.
///
/// Simmr never opens credential files to find out. The plan name is held in memory for the
/// plan badge: `Debug` does not print it and serialising leaves it out, so it reaches no
/// log line, journal or message. Code that shows it reads the field.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountKind {
    /// A subscription plan.
    Subscription {
        /// The plan's name as the agent reports it. Never serialised; empty after
        /// deserialising.
        #[serde(skip_serializing, default)]
        plan: String,
    },
    /// An API key.
    ApiKey,
    /// A cloud provider's account, such as Bedrock or Vertex.
    Cloud,
    /// Not signed in. Sign-in happens in the agent's own flow.
    NotSignedIn,
    /// The agent did not say.
    Unknown,
}

impl fmt::Debug for AccountKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Subscription { .. } => f.write_str("Subscription { plan: [hidden] }"),
            Self::ApiKey => f.write_str("ApiKey"),
            Self::Cloud => f.write_str("Cloud"),
            Self::NotSignedIn => f.write_str("NotSignedIn"),
            Self::Unknown => f.write_str("Unknown"),
        }
    }
}

/// What [`Driver::probe`](crate::Driver::probe) found on a host.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentProbe {
    /// Whether a binary was found.
    pub installed: bool,
    /// The binary's resolved path.
    pub path: Option<PathBuf>,
    /// Its version, when it could be read.
    pub version: Option<AgentVersion>,
    /// Whether that version can be used.
    pub support: VersionSupport,
    /// How the agent is signed in.
    pub account: AccountKind,
    /// The models it offers, with their effort levels, the default first.
    pub models: Vec<ModelInfo>,
    /// What it can do.
    pub caps: Capabilities,
}

/// What a driver knows about a started session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionInfo {
    /// The agent's id for the conversation, when known at start. Forks learn it later,
    /// through [`DriverEvent::NativeSessionAssigned`](crate::DriverEvent::NativeSessionAssigned).
    pub native: Option<NativeSessionId>,
    /// The agent's version, as the running process reports it.
    pub version: AgentVersion,
    /// Whether that version can be used; never [`VersionSupport::TooOld`] for a started
    /// session.
    pub support: VersionSupport,
    /// What the session can do.
    pub caps: Capabilities,
    /// The models the agent offers.
    pub models: Vec<ModelInfo>,
    /// How the agent is signed in.
    pub account: AccountKind,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_parse_and_order_numerically() {
        let v: AgentVersion = "2.1.340".parse().unwrap();
        assert_eq!(v, AgentVersion::new(2, 1, 340));
        assert!(v > "2.1.99".parse().unwrap());
        assert_eq!(v.to_string(), "2.1.340");
    }

    #[test]
    fn malformed_versions_are_refused() {
        for bad in [
            "", "2", "2.1", "2.1.x", "2.1.3.4", "v2.1.3", "2..3", " 2.1.3", "2.1.-3",
        ] {
            assert!(bad.parse::<AgentVersion>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn policy_sorts_versions_into_three_bands() {
        let policy = VersionPolicy {
            floor: AgentVersion::new(2, 1, 337),
            highest_tested: AgentVersion::new(2, 1, 340),
        };
        assert_eq!(
            policy.support(AgentVersion::new(2, 1, 336)),
            VersionSupport::TooOld
        );
        assert_eq!(
            policy.support(AgentVersion::new(2, 1, 337)),
            VersionSupport::Supported
        );
        assert_eq!(
            policy.support(AgentVersion::new(2, 1, 340)),
            VersionSupport::Supported
        );
        assert_eq!(
            policy.support(AgentVersion::new(2, 2, 0)),
            VersionSupport::NewerThanTested
        );
    }

    #[test]
    fn debug_and_serialising_leave_out_the_plan_name() {
        let account = AccountKind::Subscription {
            plan: "canary-plan".to_owned(),
        };
        assert!(!format!("{account:?}").contains("canary-plan"));
        let json = serde_json::to_string(&account).unwrap();
        assert_eq!(json, r#"{"Subscription":{}}"#);
        assert_eq!(
            serde_json::from_str::<AccountKind>(&json).unwrap(),
            AccountKind::Subscription {
                plan: String::new()
            }
        );
    }
}
