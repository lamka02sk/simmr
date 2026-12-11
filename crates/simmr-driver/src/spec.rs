//! What a driver needs to start a session, and the input it sends.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::PathBuf;

use simmr_proto::{ChatId, Effort, MessagePart, ModelId, PermissionMode, SessionId};

use crate::ids::{InputId, NativeSessionId};

/// Environment variables for a process, in order.
///
/// Values can hold credentials (an `ANTHROPIC_API_KEY`, a proxy password), so this type
/// does not implement `Serialize`, and its `Debug` output lists names only. Simmr passes
/// the user's environment to the agent and never stores or logs it.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct EnvVars(Vec<(OsString, OsString)>);

impl EnvVars {
    /// An empty environment.
    #[must_use]
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    /// The value of `name`, if set.
    #[must_use]
    pub fn get(&self, name: impl AsRef<OsStr>) -> Option<&OsStr> {
        let name = name.as_ref();
        self.0
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_os_str())
    }

    /// Sets `name` to `value`, replacing an earlier value in place.
    pub fn set(&mut self, name: impl Into<OsString>, value: impl Into<OsString>) {
        let (name, value) = (name.into(), value.into());
        match self.0.iter_mut().find(|(n, _)| *n == name) {
            Some(slot) => slot.1 = value,
            None => self.0.push((name, value)),
        }
    }

    /// Removes `name`, returning whether it was set.
    pub fn remove(&mut self, name: impl AsRef<OsStr>) -> bool {
        let name = name.as_ref();
        let before = self.0.len();
        self.0.retain(|(n, _)| n != name);
        self.0.len() != before
    }

    /// Keeps only the variables for which `keep` returns true, given the name.
    pub fn retain_names(&mut self, mut keep: impl FnMut(&OsStr) -> bool) {
        self.0.retain(|(n, _)| keep(n));
    }

    /// The variables, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&OsStr, &OsStr)> {
        self.0.iter().map(|(n, v)| (n.as_os_str(), v.as_os_str()))
    }

    /// The variable names, in order.
    pub fn names(&self) -> impl Iterator<Item = &OsStr> {
        self.0.iter().map(|(n, _)| n.as_os_str())
    }

    /// The number of variables.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<N: Into<OsString>, V: Into<OsString>> FromIterator<(N, V)> for EnvVars {
    /// Collects variables; a name given twice keeps its last value, in its first place.
    fn from_iter<I: IntoIterator<Item = (N, V)>>(iter: I) -> Self {
        let mut env = Self::new();
        for (name, value) in iter {
            env.set(name, value);
        }
        env
    }
}

impl fmt::Debug for EnvVars {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.names()).finish()
    }
}

/// An agent binary on a host and the environment to run it in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostEnv {
    /// The binary, resolved on the user's login `PATH`.
    pub binary: PathBuf,
    /// The user's login environment, captured once at start.
    pub vars: EnvVars,
}

/// Everything a driver needs to start a session.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionSpec {
    /// The agent binary and environment.
    pub env: HostEnv,
    /// The working directory: the worktree the session works in.
    pub cwd: PathBuf,
    /// Other repositories of the project the agent may read and change.
    pub extra_dirs: Vec<PathBuf>,
    /// New session, resume or fork.
    pub native: NativeStart,
    /// The model; the agent's default when absent.
    pub model: Option<ModelId>,
    /// The reasoning effort; the agent's default when absent.
    pub effort: Option<Effort>,
    /// The permission mode.
    pub mode: PermissionMode,
    /// Whether the agent's reasoning is shown.
    pub thinking: ThinkingDisplay,
    /// Text appended to the agent's system prompt, such as a role prompt. Passed on every
    /// start, resumes included, because agents keep it per process.
    pub system_append: String,
    /// MCP servers the session gets.
    pub mcp: Vec<McpServerSpec>,
    /// Variables added to the environment, such as `SUDO_ASKPASS`.
    pub extra_env: EnvVars,
    /// Simmr's ids for this session, for log lines only; never passed to the agent.
    pub labels: SessionLabels,
}

/// How a session starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeStart {
    /// A new conversation with an id Simmr chose, so the id is known before the first turn.
    New {
        /// The id; fresh for every new session.
        id: NativeSessionId,
    },
    /// The same conversation, continued in a new process. The id stays.
    Resume {
        /// The conversation's id.
        id: NativeSessionId,
    },
    /// A copy of a conversation under a new id that the agent assigns.
    Fork {
        /// The conversation copied.
        from: NativeSessionId,
    },
}

/// Whether the agent's reasoning is shown.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ThinkingDisplay {
    /// Only progress, such as a token estimate.
    Hidden,
    /// Summarised reasoning text, where the agent offers it.
    Summary,
}

/// An MCP server given to a session.
///
/// The driver hands these to the agent in a configuration file it creates with mode 0600
/// and passes by path, never inline on the command line, which other users of the host
/// can read in `/proc/<pid>/cmdline`. The file is removed when the session ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpServerSpec {
    /// The server's name, as the agent shows it in tool names.
    pub name: String,
    /// The program to run.
    pub command: PathBuf,
    /// Its arguments.
    pub args: Vec<String>,
    /// Variables for it, such as a token scoped to this session. Never logged, and written
    /// only to the 0600 configuration file.
    pub env: EnvVars,
}

/// Simmr's own ids for a session, for log lines.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct SessionLabels {
    /// The session.
    pub session: Option<SessionId>,
    /// The chat it belongs to.
    pub chat: Option<ChatId>,
}

/// User input for the agent.
#[derive(Clone, Debug, PartialEq)]
pub struct TurnInput {
    /// Chosen by Simmr and echoed back by the agent, so inputs folded into a running turn
    /// can be matched.
    pub id: InputId,
    /// The message, as ordered parts.
    pub parts: Vec<MessagePart>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_lists_names_and_never_values() {
        let env: EnvVars = [
            ("ANTHROPIC_API_KEY", "canary-key-value"),
            ("PATH", "/usr/bin"),
        ]
        .into_iter()
        .collect();
        let host = HostEnv {
            binary: PathBuf::from("/usr/bin/agent"),
            vars: env,
        };
        let shown = format!("{host:?}");
        assert!(shown.contains("ANTHROPIC_API_KEY"));
        assert!(!shown.contains("canary-key-value"));
        assert!(!shown.contains("/usr/bin\""));
    }

    #[test]
    fn set_replaces_in_place_and_remove_reports() {
        let mut env: EnvVars = [("A", "1"), ("B", "2"), ("A", "3")].into_iter().collect();
        assert_eq!(env.len(), 2);
        assert_eq!(env.get("A"), Some(OsStr::new("3")));
        assert_eq!(env.names().collect::<Vec<_>>(), ["A", "B"]);
        assert!(env.remove("A"));
        assert!(!env.remove("A"));
        assert!(!env.is_empty());
    }
}
