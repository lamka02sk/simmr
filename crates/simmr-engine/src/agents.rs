//! The Agents topic: which agents this machine has, whether each can be used, its models
//! and effort levels, and its permission modes.
//!
//! # Where the data comes from
//!
//! | Field of [`AgentEntry`] | Source |
//! | --- | --- |
//! | `status` | [`Driver::probe`](simmr_driver::Driver::probe): `installed`, `support` against the driver's [`VersionPolicy`], and `account` (`NotSignedIn` → [`AgentStatus::SignedOut`]). A probe that fails is [`AgentStatus::NotInstalled`], logged with its error. |
//! | `models` | the probe's models (a driver whose CLI lists models only in a session answers with its documented static list), replaced by a started session's [`SessionInfo::models`] when that list is not empty (Claude Code lists the real models in its handshake) |
//! | `modes` | [`Capabilities::modes`] of the probe, then of the latest session |
//!
//! `models` is the chat box's model menu, with each model's effort levels; its first entry
//! is the default. The engine adds no list of its own: what a CLI offers is the driver's
//! knowledge, from the probe or from a session, so the engine never offers a model the
//! agent does not have.
//!
//! # Caching and refresh
//!
//! The view lives in memory, in the [`LiveView`](crate::LiveView), and is never journaled:
//! it describes the machine now, not history. It is refreshed:
//!
//! - at start, right after recovery: every agent shows [`AgentStatus::Probing`] until its
//!   probe returns;
//! - when a session starts, from its [`SessionInfo`] ([`after_start`]), which is the
//!   agent's own answer and the freshest;
//! - when an agent reports [`AgentError::NotSignedIn`](simmr_driver::AgentError::NotSignedIn)
//!   during a turn: the entry becomes [`AgentStatus::SignedOut`];
//! - on [`EngineHandle::refresh_agents`](crate::EngineHandle::refresh_agents) ("look again").
//!
//! There is no timer: the agents update themselves between sessions, and the next session
//! start brings the entry up to date. Each change is published as
//! [`AgentsDelta::AgentUpserted`](simmr_proto::AgentsDelta::AgentUpserted) on the live
//! path.
//!
//! # The plan name
//!
//! [`AccountKind::Subscription`] carries the plan's name for the plan badge. The engine
//! keeps it in an [`AgentRecord`] in memory only: [`AccountKind`]'s `Debug` hides it and
//! its `Serialize` leaves it out, the Agents view has no field for it, and nothing writes
//! it to the journal or a log. How it reaches the desktop's badge is an open question of
//! the protocol (the view would need a field the phone and logs never see).

use simmr_driver::{
    AccountKind, AgentProbe, Capabilities, DriverError, SessionInfo, VersionPolicy, VersionSupport,
};
use simmr_proto::{AgentEntry, AgentKind, AgentStatus, HostId};

/// What the engine knows about one agent, in memory only.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentRecord {
    /// The entry the Agents topic shows.
    pub entry: AgentEntry,
    /// How the agent is signed in, with the plan name. Never serialised or logged.
    pub account: AccountKind,
    /// What the agent can do, from the latest probe or session.
    pub caps: Capabilities,
}

/// The entry of an agent that is being probed.
#[must_use]
pub fn probing(agent: AgentKind) -> AgentEntry {
    AgentEntry {
        host: HostId::LOCAL,
        agent,
        status: AgentStatus::Probing,
        models: Vec::new(),
        modes: Vec::new(),
    }
}

/// The record a probe produces.
#[must_use]
pub fn from_probe(agent: AgentKind, probe: &AgentProbe, policy: &VersionPolicy) -> AgentRecord {
    let status = if !probe.installed {
        AgentStatus::NotInstalled
    } else {
        match (probe.version, probe.support) {
            (Some(version), VersionSupport::TooOld) => AgentStatus::TooOld {
                version: version.to_string(),
                minimum: policy.floor.to_string(),
            },
            (None, _) => AgentStatus::NotInstalled,
            (Some(_), _) if probe.account == AccountKind::NotSignedIn => AgentStatus::SignedOut,
            (Some(version), support) => AgentStatus::Ready {
                version: version.to_string(),
                newer_than_tested: support == VersionSupport::NewerThanTested,
            },
        }
    };
    AgentRecord {
        entry: AgentEntry {
            host: HostId::LOCAL,
            agent,
            status,
            models: probe.models.clone(),
            modes: probe.caps.modes.clone(),
        },
        account: probe.account.clone(),
        caps: probe.caps.clone(),
    }
}

/// The record of an agent whose probe failed. The error is logged by the caller, never
/// shown: it may name paths.
#[must_use]
pub fn probe_failed(agent: AgentKind, error: &DriverError) -> AgentRecord {
    let _ = error;
    AgentRecord {
        entry: AgentEntry {
            host: HostId::LOCAL,
            agent,
            status: AgentStatus::NotInstalled,
            models: Vec::new(),
            modes: Vec::new(),
        },
        account: AccountKind::Unknown,
        caps: Capabilities::none(),
    }
}

/// The record after a session of the agent started: the running process's own version,
/// models, modes and account replace what the probe said.
#[must_use]
pub fn after_start(record: &AgentRecord, info: &SessionInfo) -> AgentRecord {
    let status = if info.account == AccountKind::NotSignedIn {
        AgentStatus::SignedOut
    } else {
        AgentStatus::Ready {
            version: info.version.to_string(),
            newer_than_tested: info.support == VersionSupport::NewerThanTested,
        }
    };
    AgentRecord {
        entry: AgentEntry {
            host: record.entry.host,
            agent: record.entry.agent,
            status,
            models: if info.models.is_empty() {
                record.entry.models.clone()
            } else {
                info.models.clone()
            },
            modes: info.caps.modes.clone(),
        },
        account: info.account.clone(),
        caps: info.caps.clone(),
    }
}

/// Whether an agent with this entry can start a session, and the error when it cannot.
///
/// # Errors
///
/// [`EngineError::AgentUnavailable`](crate::EngineError::AgentUnavailable) when it is not
/// installed or too old, [`EngineError::SignedOut`](crate::EngineError::SignedOut) when it
/// is signed out. An agent still being probed may start: the start itself checks.
pub fn check_usable(entry: &AgentEntry) -> Result<(), crate::EngineError> {
    use simmr_driver::{AgentVersion, Unavailable};
    match &entry.status {
        AgentStatus::Ready { .. } | AgentStatus::Probing => Ok(()),
        AgentStatus::SignedOut => Err(crate::EngineError::SignedOut(entry.agent)),
        AgentStatus::NotInstalled => Err(crate::EngineError::AgentUnavailable {
            agent: entry.agent,
            reason: Unavailable::NotInstalled,
        }),
        AgentStatus::TooOld { version, minimum } => {
            let reason = match (
                version.parse::<AgentVersion>(),
                minimum.parse::<AgentVersion>(),
            ) {
                (Ok(found), Ok(minimum)) => Unavailable::TooOld { found, minimum },
                _ => Unavailable::UnknownVersion,
            };
            Err(crate::EngineError::AgentUnavailable {
                agent: entry.agent,
                reason,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use simmr_driver::{AgentVersion, FakeDriver};
    use simmr_proto::{Effort, ModelId, ModelInfo};

    use super::*;

    const POLICY: VersionPolicy = VersionPolicy {
        floor: AgentVersion::new(2, 1, 337),
        highest_tested: AgentVersion::new(2, 1, 345),
    };

    fn probe(version: Option<AgentVersion>, account: AccountKind) -> AgentProbe {
        AgentProbe {
            installed: version.is_some(),
            path: version.map(|_| PathBuf::from("/usr/bin/claude")),
            version,
            support: version.map_or(VersionSupport::Supported, |v| POLICY.support(v)),
            account,
            models: vec![ModelInfo {
                id: ModelId("model-a".to_owned()),
                display_name: "Model A".to_owned(),
                efforts: vec![Effort::Low, Effort::High],
                context_window: Some(200_000),
            }],
            caps: FakeDriver::full_caps(),
        }
    }

    #[test]
    fn probes_become_statuses() {
        let plan = || AccountKind::Subscription {
            plan: "max".to_owned(),
        };
        let ready = from_probe(
            AgentKind::ClaudeCode,
            &probe(Some(AgentVersion::new(2, 1, 340)), plan()),
            &POLICY,
        );
        assert_eq!(
            ready.entry.status,
            AgentStatus::Ready {
                version: "2.1.340".to_owned(),
                newer_than_tested: false
            }
        );
        assert_eq!(ready.entry.models.len(), 1);
        assert_eq!(ready.entry.modes.len(), 4);
        assert!(check_usable(&ready.entry).is_ok());

        let newer = from_probe(
            AgentKind::ClaudeCode,
            &probe(Some(AgentVersion::new(2, 2, 0)), plan()),
            &POLICY,
        );
        assert!(matches!(
            newer.entry.status,
            AgentStatus::Ready {
                newer_than_tested: true,
                ..
            }
        ));

        let old = from_probe(
            AgentKind::ClaudeCode,
            &probe(Some(AgentVersion::new(2, 0, 1)), plan()),
            &POLICY,
        );
        assert_eq!(
            old.entry.status,
            AgentStatus::TooOld {
                version: "2.0.1".to_owned(),
                minimum: "2.1.337".to_owned()
            }
        );
        assert!(matches!(
            check_usable(&old.entry),
            Err(crate::EngineError::AgentUnavailable { .. })
        ));

        let signed_out = from_probe(
            AgentKind::ClaudeCode,
            &probe(Some(AgentVersion::new(2, 1, 340)), AccountKind::NotSignedIn),
            &POLICY,
        );
        assert_eq!(signed_out.entry.status, AgentStatus::SignedOut);

        let missing = from_probe(
            AgentKind::ClaudeCode,
            &probe(None, AccountKind::Unknown),
            &POLICY,
        );
        assert_eq!(missing.entry.status, AgentStatus::NotInstalled);
    }

    #[test]
    fn the_plan_name_stays_out_of_the_view_and_its_debug_output() {
        let record = from_probe(
            AgentKind::ClaudeCode,
            &probe(
                Some(AgentVersion::new(2, 1, 340)),
                AccountKind::Subscription {
                    plan: "canary-plan".to_owned(),
                },
            ),
            &POLICY,
        );
        assert!(!format!("{record:?}").contains("canary-plan"));
        assert!(!format!("{:?}", record.entry).contains("canary-plan"));
    }

    #[test]
    fn a_session_start_refreshes_the_entry() {
        let record = from_probe(
            AgentKind::ClaudeCode,
            &probe(Some(AgentVersion::new(2, 1, 340)), AccountKind::ApiKey),
            &POLICY,
        );
        let info = SessionInfo {
            native: None,
            version: AgentVersion::new(2, 1, 346),
            support: VersionSupport::NewerThanTested,
            caps: FakeDriver::full_caps(),
            models: Vec::new(),
            account: AccountKind::ApiKey,
        };
        let after = after_start(&record, &info);
        assert_eq!(
            after.entry.status,
            AgentStatus::Ready {
                version: "2.1.346".to_owned(),
                newer_than_tested: true
            }
        );
        assert_eq!(
            after.entry.models, record.entry.models,
            "an empty list keeps the probe's"
        );
        assert_eq!(probing(AgentKind::Codex).status, AgentStatus::Probing);
        let failed = probe_failed(AgentKind::Codex, &DriverError::Unsupported("probe"));
        assert_eq!(failed.entry.status, AgentStatus::NotInstalled);
    }
}
