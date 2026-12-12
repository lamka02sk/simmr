//! The session settings the chat box shows, the copy its menus carry, and the
//! hosts the environment menu lists.

use simmr_proto::{AgentKind, Effort, ModelId, PermissionMode, SessionConfig};

use super::commands::SettingChange;

/// The model a new chat starts with: none, which is the agent's own default.
///
/// The agents topic carries each agent's real models and its default; the
/// desktop does not subscribe to it yet, so the box leaves the choice to the
/// agent until it can offer the list.
pub const DEFAULT_MODEL: &str = "";

/// What a new chat starts with: Claude Code, the placeholder model, high
/// effort and ask-first permissions, as the design shows.
pub fn new_chat_defaults() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId(DEFAULT_MODEL.to_owned()),
        effort: Some(Effort::High),
        mode: PermissionMode::AskFirst,
    }
}

/// The settings the chat box shows: the open chat's, or a new chat's defaults.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionSettings {
    /// Which agent runs the session.
    pub agent: AgentKind,
    /// The model it uses.
    pub model: ModelId,
    /// The reasoning effort, if any.
    pub effort: Option<Effort>,
    /// What the agent may do without asking.
    pub mode: PermissionMode,
}

impl SessionSettings {
    /// The settings a config names.
    pub fn from_config(config: &SessionConfig) -> Self {
        Self {
            agent: config.agent,
            model: config.model.clone(),
            effort: config.effort,
            mode: config.mode,
        }
    }

    /// The config these settings describe, for starting a chat.
    pub fn config(&self) -> SessionConfig {
        SessionConfig {
            agent: self.agent,
            model: self.model.clone(),
            effort: self.effort,
            mode: self.mode,
        }
    }

    /// Applies a menu choice to the shown settings.
    pub fn apply(&mut self, change: &SettingChange) {
        match change {
            SettingChange::Model(model) => self.model = model.clone(),
            SettingChange::Effort(effort) => self.effort = Some(*effort),
            SettingChange::Mode(mode) => self.mode = *mode,
        }
    }

    /// The agent's name in menus.
    pub fn agent_name(&self) -> &'static str {
        match self.agent {
            AgentKind::ClaudeCode => "Claude Code",
            AgentKind::Codex => "Codex",
            AgentKind::OpenCode => "OpenCode",
        }
    }

    /// The model's name in menus; the empty id is the agent's default.
    pub fn model_name(&self) -> &str {
        if self.model.0.is_empty() {
            "Default"
        } else {
            &self.model.0
        }
    }

    /// The effort's name in menus.
    pub fn effort_name(&self) -> &'static str {
        match self.effort {
            Some(effort) => effort_choice(effort).name,
            None => "No effort",
        }
    }

    /// The permission mode's name in menus.
    pub fn mode_name(&self) -> &'static str {
        mode_choice(self.mode).name
    }
}

impl Default for SessionSettings {
    fn default() -> Self {
        Self::from_config(&new_chat_defaults())
    }
}

/// One entry of the effort menu.
pub struct EffortChoice {
    /// The level it sets.
    pub effort: Effort,
    /// Its short name.
    pub name: &'static str,
    /// The line under the name.
    pub detail: &'static str,
}

/// Every effort level, weakest first, with the design's copy.
pub const EFFORTS: &[EffortChoice] = &[
    EffortChoice {
        effort: Effort::Minimal,
        name: "Minimal",
        detail: "The least reasoning the agent allows.",
    },
    EffortChoice {
        effort: Effort::Low,
        name: "Low",
        detail: "Fastest. For small edits and lookups.",
    },
    EffortChoice {
        effort: Effort::Medium,
        name: "Medium",
        detail: "Balanced speed and depth.",
    },
    EffortChoice {
        effort: Effort::High,
        name: "High",
        detail: "Thinks longest. For hard problems.",
    },
    EffortChoice {
        effort: Effort::XHigh,
        name: "Extra high",
        detail: "More than high, where the model offers it.",
    },
    EffortChoice {
        effort: Effort::Max,
        name: "Max",
        detail: "The most reasoning the agent allows.",
    },
];

/// The menu entry for `effort`.
pub fn effort_choice(effort: Effort) -> &'static EffortChoice {
    EFFORTS
        .iter()
        .find(|choice| choice.effort == effort)
        .unwrap_or(&EFFORTS[0])
}

/// One entry of the permissions menu.
pub struct ModeChoice {
    /// The mode it sets.
    pub mode: PermissionMode,
    /// Its short name.
    pub name: &'static str,
    /// The line under the name.
    pub detail: &'static str,
}

/// Every permission mode, most careful first, with the design's copy.
pub const MODES: &[ModeChoice] = &[
    ModeChoice {
        mode: PermissionMode::AskFirst,
        name: "Ask first",
        detail: "Asks before edits and commands.",
    },
    ModeChoice {
        mode: PermissionMode::AcceptEdits,
        name: "Accept edits",
        detail: "Edits files freely. Asks before commands.",
    },
    ModeChoice {
        mode: PermissionMode::PlanOnly,
        name: "Plan only",
        detail: "Reads and plans. Changes nothing.",
    },
    ModeChoice {
        mode: PermissionMode::FullAccess,
        name: "Full access",
        detail: "Never asks. For sandboxes you trust.",
    },
];

/// The menu entry for `mode`.
pub fn mode_choice(mode: PermissionMode) -> &'static ModeChoice {
    MODES
        .iter()
        .find(|choice| choice.mode == mode)
        .unwrap_or(&MODES[0])
}

/// One host the environment menu lists.
pub struct HostChoice {
    /// Its short name, in the trigger and the menu.
    pub name: &'static str,
    /// The line beside the name.
    pub detail: &'static str,
    /// Whether it is the daemon this window talks to.
    pub local: bool,
}

/// The hosts the environment menu lists.
///
/// The daemon only serves the local host so far; the others are the design's
/// entries, shown disabled until remote hosts exist.
pub const HOSTS: &[HostChoice] = &[
    HostChoice {
        name: "laptop",
        detail: "This computer",
        local: true,
    },
    HostChoice {
        name: "devbox",
        detail: "Offline",
        local: false,
    },
    HostChoice {
        name: "buildbox",
        detail: "Offline",
        local: false,
    },
];

/// The local host's entry.
pub fn local_host() -> &'static HostChoice {
    HOSTS.iter().find(|host| host.local).unwrap_or(&HOSTS[0])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_effort_and_mode_has_one_entry() {
        for choice in EFFORTS {
            assert_eq!(effort_choice(choice.effort).name, choice.name);
        }
        for choice in MODES {
            assert_eq!(mode_choice(choice.mode).name, choice.name);
        }
        assert_eq!(
            EFFORTS.len(),
            6,
            "one entry per Effort variant, no fallback reached"
        );
        assert_eq!(MODES.len(), 4, "one entry per PermissionMode variant");
    }

    #[test]
    fn a_settings_round_trip_keeps_the_config() {
        let config = SessionConfig {
            agent: AgentKind::Codex,
            model: ModelId("model-one".to_owned()),
            effort: Some(Effort::Max),
            mode: PermissionMode::FullAccess,
        };
        let mut settings = SessionSettings::from_config(&config);
        assert_eq!(settings.config(), config);
        settings.apply(&SettingChange::Effort(Effort::Low));
        assert_eq!(settings.effort, Some(Effort::Low));
        settings.apply(&SettingChange::Mode(PermissionMode::PlanOnly));
        assert_eq!(settings.mode, PermissionMode::PlanOnly);
        settings.apply(&SettingChange::Model(ModelId("model-two".to_owned())));
        assert_eq!(settings.model_name(), "model-two");
    }

    #[test]
    fn only_the_local_host_is_selectable() {
        assert!(local_host().local);
        assert_eq!(HOSTS.iter().filter(|host| host.local).count(), 1);
    }
}
