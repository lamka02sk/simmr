//! The [`Driver`] for Claude Code.

use simmr_driver::{
    AgentProbe, BoxFuture, Driver, DriverError, DriverResult, HostEnv, Session, SessionSpec,
};
use simmr_proto::AgentKind;

/// Runs Claude Code sessions.
#[derive(Clone, Copy, Debug, Default)]
pub struct ClaudeDriver;

impl ClaudeDriver {
    /// A driver for the `claude` binary found by probing.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl Driver for ClaudeDriver {
    fn kind(&self) -> AgentKind {
        AgentKind::ClaudeCode
    }

    fn probe<'a>(&'a self, env: &'a HostEnv) -> BoxFuture<'a, DriverResult<AgentProbe>> {
        let _ = env;
        Box::pin(async {
            Err(DriverError::NotImplemented {
                what: "probing for Claude Code",
            })
        })
    }

    fn start(&self, spec: SessionSpec) -> BoxFuture<'_, DriverResult<Session>> {
        drop(spec);
        Box::pin(async {
            Err(DriverError::NotImplemented {
                what: "starting a Claude Code session",
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use simmr_driver::EnvVars;

    use super::*;

    #[tokio::test]
    async fn the_placeholder_reports_a_typed_error() {
        let driver = ClaudeDriver::new();
        assert_eq!(driver.kind(), AgentKind::ClaudeCode);
        let env = HostEnv {
            binary: PathBuf::from("claude"),
            vars: EnvVars::new(),
        };
        assert!(matches!(
            driver.probe(&env).await,
            Err(DriverError::NotImplemented { .. })
        ));
    }
}
