//! The environment a Claude Code child process gets.
//!
//! Simmr passes the user's captured login environment through unchanged, with one
//! exception: [`NESTING_VARS`], the variables a parent Claude Code session sets for the
//! processes it starts. Inherited, they change the child's tools and commands, name the
//! parent's session, or hand the child the parent's own credential. They are present
//! whenever `simmrd` itself was started from inside a Claude Code session.
//!
//! Everything else passes through, including `ANTHROPIC_*`, `CLAUDE_CONFIG_DIR`,
//! `CLAUDE_CODE_USE_BEDROCK`, `CLAUDE_CODE_USE_VERTEX`, `AWS_*`, proxy variables,
//! `CLAUDE_EFFORT` and the user's other `CLAUDE_CODE_*` settings: removing those would
//! break API-key, Bedrock, Vertex, proxy and custom-configuration users. Simmr never sets
//! or reads a credential variable.
//!
//! This list is fixed. The daemon's own environment can also hold service-manager
//! variables such as `NOTIFY_SOCKET`, `LISTEN_FDS`, `LISTEN_PID` or `WATCHDOG_USEC`, which
//! describe `simmrd` and not the user's shell; they are left alone here because the
//! daemon must scrub them where it captures the login environment, before it ever builds
//! a child environment.

use std::ffi::OsStr;

use simmr_driver::EnvVars;

/// The variables a parent Claude Code session sets for its children, which the driver
/// removes from a child's environment. Exactly these and no others.
///
/// Recorded sessions showed `CLAUDE_CODE_ENTRYPOINT` changing the child's tools and
/// commands and `CLAUDE_CODE_CHILD_SESSION` removing a tool. `CLAUDE_CODE_MESSAGING_TOKEN`
/// is the parent's credential and must never reach a child. The others describe the
/// parent session (its id, its process, its task list) and mean nothing to a session
/// Simmr starts.
pub const NESTING_VARS: &[&str] = &[
    "CLAUDECODE",
    "CLAUDE_CODE_ENTRYPOINT",
    "CLAUDE_CODE_CHILD_SESSION",
    "CLAUDE_CODE_MESSAGING_TOKEN",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_EXECPATH",
    "CLAUDE_CODE_CHILD_NOTES_DIR",
    "CLAUDE_CODE_SESSION_ATTENDED",
    "CLAUDE_CODE_TASK_LIST_ID",
    "CLAUDE_CODE_STARTER_READS_FOLDER_SETTINGS",
    "CLAUDE_CODE_SDK_READS_SESSION_STATE",
    "CLAUDE_AGENT_SDK_VERSION",
    "CLAUDE_PID",
];

/// Turns on the session-state and input-lifecycle events the driver reads. The driver
/// always sets it to `1`.
pub const SESSION_STATE_EVENTS_VAR: &str = "CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS";

/// Whether `name` is one of [`NESTING_VARS`]. Names are compared exactly, as the
/// environment does.
#[must_use]
pub fn is_nesting_var(name: &OsStr) -> bool {
    NESTING_VARS.iter().any(|var| OsStr::new(var) == name)
}

/// Builds a Claude Code child's environment: the user's `parent` environment, then
/// `extra` (variables Simmr adds, such as `SUDO_ASKPASS`), then
/// [`SESSION_STATE_EVENTS_VAR`], with [`NESTING_VARS`] removed from the result.
///
/// Values are copied, never logged or inspected.
#[must_use]
pub fn child_env(parent: &EnvVars, extra: &EnvVars) -> EnvVars {
    let mut env = parent.clone();
    for (name, value) in extra.iter() {
        env.set(name, value);
    }
    env.set(SESSION_STATE_EVENTS_VAR, "1");
    env.retain_names(|name| !is_nesting_var(name));
    env
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parent() -> EnvVars {
        let mut env: EnvVars = NESTING_VARS
            .iter()
            .map(|name| (*name, "from-the-parent"))
            .collect();
        for (name, value) in [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", "/home/someone"),
            ("ANTHROPIC_API_KEY", "key-value"),
            ("ANTHROPIC_BASE_URL", "https://proxy.example"),
            ("ANTHROPIC_MODEL", "some-model"),
            ("CLAUDE_CONFIG_DIR", "/home/someone/.claude-work"),
            ("CLAUDE_CODE_USE_BEDROCK", "1"),
            ("CLAUDE_CODE_USE_VERTEX", "1"),
            ("CLAUDE_CODE_AUTO_COMPACT_WINDOW", "200000"),
            ("CLAUDE_EFFORT", "high"),
            ("AWS_PROFILE", "work"),
            ("HTTPS_PROXY", "http://proxy.example:3128"),
        ] {
            env.set(name, value);
        }
        env
    }

    #[test]
    fn strips_every_nesting_variable() {
        let child = child_env(&parent(), &EnvVars::new());
        for name in NESTING_VARS {
            assert_eq!(child.get(name), None, "{name} must not reach the child");
        }
    }

    #[test]
    fn keeps_credentials_and_settings_of_the_user() {
        let child = child_env(&parent(), &EnvVars::new());
        for name in [
            "PATH",
            "HOME",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_MODEL",
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_AUTO_COMPACT_WINDOW",
            "CLAUDE_EFFORT",
            "AWS_PROFILE",
            "HTTPS_PROXY",
        ] {
            assert_eq!(
                child.get(name),
                parent().get(name),
                "{name} must pass through unchanged"
            );
        }
    }

    #[test]
    fn every_anthropic_variable_survives() {
        let parent: EnvVars = [
            ("ANTHROPIC_API_KEY", "a"),
            ("ANTHROPIC_AUTH_TOKEN", "b"),
            ("ANTHROPIC_SOMETHING_NEW", "c"),
        ]
        .into_iter()
        .collect();
        let child = child_env(&parent, &EnvVars::new());
        assert!(
            parent
                .iter()
                .all(|(name, value)| child.get(name) == Some(value))
        );
    }

    #[test]
    fn the_list_is_exactly_the_named_variables() {
        assert_eq!(NESTING_VARS.len(), 14);
        assert!(NESTING_VARS.iter().all(|name| name.starts_with("CLAUDE")));
        assert!(!NESTING_VARS.contains(&"CLAUDE_EFFORT"));
        assert!(!NESTING_VARS.contains(&"CLAUDE_CONFIG_DIR"));
        assert!(
            !NESTING_VARS
                .iter()
                .any(|name| name.starts_with("ANTHROPIC"))
        );
        let mut sorted = NESTING_VARS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), NESTING_VARS.len(), "no duplicates");
    }

    #[test]
    fn adds_simmrs_variables_and_the_state_events_switch() {
        let extra: EnvVars = [("SUDO_ASKPASS", "/usr/lib/simmr/askpass")]
            .into_iter()
            .collect();
        let child = child_env(&parent(), &extra);
        assert_eq!(
            child.get("SUDO_ASKPASS"),
            Some(OsStr::new("/usr/lib/simmr/askpass"))
        );
        assert_eq!(child.get(SESSION_STATE_EVENTS_VAR), Some(OsStr::new("1")));
    }

    #[test]
    fn extra_variables_cannot_bring_a_nesting_variable_back() {
        let extra: EnvVars = [("CLAUDECODE", "1")].into_iter().collect();
        let child = child_env(&EnvVars::new(), &extra);
        assert_eq!(child.get("CLAUDECODE"), None);
    }

    #[test]
    fn names_are_matched_exactly() {
        assert!(is_nesting_var(OsStr::new("CLAUDECODE")));
        assert!(!is_nesting_var(OsStr::new("claudecode")));
        assert!(!is_nesting_var(OsStr::new("CLAUDECODE_X")));
    }

    #[test]
    fn service_manager_variables_pass_through_for_the_daemon_to_scrub() {
        let parent: EnvVars = [
            ("NOTIFY_SOCKET", "/run/systemd/notify"),
            ("LISTEN_FDS", "2"),
            ("LISTEN_PID", "123"),
            ("WATCHDOG_USEC", "30000000"),
        ]
        .into_iter()
        .collect();
        let child = child_env(&parent, &EnvVars::new());
        for name in ["NOTIFY_SOCKET", "LISTEN_FDS", "LISTEN_PID", "WATCHDOG_USEC"] {
            assert_eq!(child.get(name), parent.get(name), "{name}");
        }
    }
}
