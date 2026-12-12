//! The `claude` command line for a session.
//!
//! Every session runs
//!
//! ```text
//! claude -p --input-format stream-json --output-format stream-json --verbose
//!        --include-partial-messages --permission-prompt-tool stdio --replay-user-messages
//!        [--model <model>] --permission-mode <default|acceptEdits|plan|bypassPermissions>
//!        [--effort <level>] [--thinking-display summarized]
//!        --append-system-prompt <prompt> [--mcp-config <file>]
//!        --session-id <id> | --resume <id> | --resume <id> --fork-session
//!        [--allow-dangerously-skip-permissions] [--add-dir <dir> ...]
//! ```
//!
//! `--allow-dangerously-skip-permissions` is passed only when (re)starting into Full
//! access. `--bare`, `--setting-sources` and `--strict-mcp-config` are never passed: the
//! user's own settings and sign-in belong in the session.
//!
//! The MCP servers go in a file, never inline: their environment can hold a token scoped to
//! the session, and every user of the host can read a process's arguments in
//! `/proc/<pid>/cmdline`. The driver writes [`mcp_config`] to a file it creates with mode
//! 0600 in the user's runtime directory, passes its path, and removes it when the session
//! ends.

use std::ffi::OsString;
use std::path::Path;

use serde_json::{Map, Value, json};
use simmr_driver::{NativeStart, SessionSpec, ThinkingDisplay};
use simmr_proto::{Effort, PermissionMode};

/// The arguments after the binary for `spec`. `mcp_config` is the path of the 0600 file
/// holding [`mcp_config`]'s output, when the session has MCP servers.
/// `thinking_display_flag` says whether the CLI version takes the hidden
/// `--thinking-display` flag, which only tested versions do.
#[must_use]
pub fn args(
    spec: &SessionSpec,
    mcp_config: Option<&Path>,
    thinking_display_flag: bool,
) -> Vec<OsString> {
    let mut args: Vec<OsString> = [
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--permission-prompt-tool",
        "stdio",
        "--replay-user-messages",
    ]
    .into_iter()
    .map(OsString::from)
    .collect();
    // An empty model id means the agent's own default: the flag is left out
    // rather than passing an empty value.
    if let Some(model) = &spec.model
        && !model.0.is_empty()
    {
        push_pair(&mut args, "--model", &model.0);
    }
    push_pair(&mut args, "--permission-mode", mode_arg(spec.mode));
    if spec.mode == PermissionMode::FullAccess {
        args.push("--allow-dangerously-skip-permissions".into());
    }
    if let Some(effort) = spec.effort {
        push_pair(&mut args, "--effort", effort_arg(effort));
    }
    if spec.thinking == ThinkingDisplay::Summary && thinking_display_flag {
        push_pair(&mut args, "--thinking-display", "summarized");
    }
    if !spec.system_append.is_empty() {
        push_pair(&mut args, "--append-system-prompt", &spec.system_append);
    }
    if let Some(path) = mcp_config {
        args.push(with_value("--mcp-config=", path.as_os_str()));
    }
    match &spec.native {
        NativeStart::New { id } => push_pair(&mut args, "--session-id", id.as_str()),
        NativeStart::Resume { id } => push_pair(&mut args, "--resume", id.as_str()),
        NativeStart::Fork { from } => {
            push_pair(&mut args, "--resume", from.as_str());
            args.push("--fork-session".into());
        }
    }
    for dir in &spec.extra_dirs {
        args.push(with_value("--add-dir=", dir.as_os_str()));
    }
    args
}

/// The content of the MCP configuration file for `spec`, `{"mcpServers": {...}}`, or
/// `None` when the session has no MCP servers. Holds the servers' environments, so it is
/// written only to a file with mode 0600 and never logged.
#[must_use]
pub fn mcp_config(spec: &SessionSpec) -> Option<Value> {
    if spec.mcp.is_empty() {
        return None;
    }
    let mut servers = Map::new();
    for server in &spec.mcp {
        let mut entry = Map::new();
        entry.insert("type".to_owned(), json!("stdio"));
        entry.insert(
            "command".to_owned(),
            json!(server.command.to_string_lossy()),
        );
        entry.insert("args".to_owned(), json!(server.args));
        if !server.env.is_empty() {
            let env: Map<String, Value> = server
                .env
                .iter()
                .map(|(name, value)| {
                    (
                        name.to_string_lossy().into_owned(),
                        json!(value.to_string_lossy()),
                    )
                })
                .collect();
            entry.insert("env".to_owned(), Value::Object(env));
        }
        servers.insert(server.name.clone(), Value::Object(entry));
    }
    Some(json!({"mcpServers": servers}))
}

/// The CLI name of a permission mode.
pub(crate) fn mode_arg(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::AskFirst => "default",
        PermissionMode::AcceptEdits => "acceptEdits",
        PermissionMode::PlanOnly => "plan",
        PermissionMode::FullAccess => "bypassPermissions",
    }
}

/// The CLI name of an effort level. `Minimal` has no Claude Code name and maps to the
/// closest one, `low`.
pub(crate) fn effort_arg(effort: Effort) -> &'static str {
    match effort {
        Effort::Minimal | Effort::Low => "low",
        Effort::Medium => "medium",
        Effort::High => "high",
        Effort::XHigh => "xhigh",
        Effort::Max => "max",
    }
}

/// Appends `flag` and its value.
fn push_pair(args: &mut Vec<OsString>, flag: &str, value: &str) {
    args.push(flag.into());
    args.push(value.into());
}

/// A `--flag=value` argument, keeping the value's own bytes.
fn with_value(flag: &str, value: &std::ffi::OsStr) -> OsString {
    let mut arg = OsString::from(flag);
    arg.push(value);
    arg
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use simmr_driver::{EnvVars, HostEnv, McpServerSpec, NativeSessionId, SessionLabels};

    use super::*;

    fn spec() -> SessionSpec {
        SessionSpec {
            env: HostEnv {
                binary: PathBuf::from("claude"),
                vars: EnvVars::new(),
            },
            cwd: PathBuf::from("/tmp"),
            extra_dirs: Vec::new(),
            native: NativeStart::New {
                id: NativeSessionId::new("11111111-1111-4111-8111-111111111111"),
            },
            model: None,
            effort: None,
            mode: PermissionMode::AskFirst,
            thinking: ThinkingDisplay::Hidden,
            system_append: String::new(),
            mcp: Vec::new(),
            extra_env: EnvVars::new(),
            labels: SessionLabels::default(),
        }
    }

    fn strings(spec: &SessionSpec, mcp: Option<&Path>) -> Vec<String> {
        strings_with(spec, mcp, false)
    }

    fn strings_with(spec: &SessionSpec, mcp: Option<&Path>, thinking: bool) -> Vec<String> {
        args(spec, mcp, thinking)
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    }

    fn after<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.iter()
            .position(|arg| arg == flag)
            .and_then(|index| args.get(index + 1))
            .map(String::as_str)
    }

    #[test]
    fn a_new_session_has_the_stream_flags_and_its_session_id() {
        let args = strings(&spec(), None);
        for flag in [
            "-p",
            "--input-format",
            "--output-format",
            "--verbose",
            "--include-partial-messages",
            "--permission-prompt-tool",
            "--replay-user-messages",
        ] {
            assert!(args.iter().any(|arg| arg == flag), "{flag}");
        }
        assert_eq!(after(&args, "--input-format"), Some("stream-json"));
        assert_eq!(after(&args, "--output-format"), Some("stream-json"));
        assert_eq!(after(&args, "--permission-prompt-tool"), Some("stdio"));
        assert_eq!(
            after(&args, "--session-id"),
            Some("11111111-1111-4111-8111-111111111111")
        );
        assert_eq!(after(&args, "--permission-mode"), Some("default"));
        assert!(
            !args
                .iter()
                .any(|arg| arg == "--allow-dangerously-skip-permissions")
        );
        assert!(!args.iter().any(|arg| arg.starts_with("--mcp-config")));
        assert!(!args.iter().any(|arg| arg == "--model"));
    }

    #[test]
    fn resume_and_fork_use_resume() {
        let mut spec = spec();
        spec.native = NativeStart::Resume {
            id: NativeSessionId::new("abc"),
        };
        let args = strings(&spec, None);
        assert_eq!(after(&args, "--resume"), Some("abc"));
        assert!(!args.iter().any(|arg| arg == "--session-id"));
        assert!(!args.iter().any(|arg| arg == "--fork-session"));

        spec.native = NativeStart::Fork {
            from: NativeSessionId::new("abc"),
        };
        let args = strings(&spec, None);
        assert_eq!(after(&args, "--resume"), Some("abc"));
        assert!(args.iter().any(|arg| arg == "--fork-session"));
    }

    #[test]
    fn an_empty_model_leaves_the_choice_to_the_agent() {
        let mut spec = spec();
        spec.model = Some(simmr_proto::ModelId(String::new()));
        let args = strings(&spec, None);
        assert!(!args.iter().any(|arg| arg == "--model"));
    }

    #[test]
    fn settings_become_flags() {
        let mut spec = spec();
        spec.model = Some(simmr_proto::ModelId("sonnet".to_owned()));
        spec.effort = Some(Effort::XHigh);
        spec.mode = PermissionMode::FullAccess;
        spec.thinking = ThinkingDisplay::Summary;
        spec.system_append = "Be brief.".to_owned();
        spec.extra_dirs = vec![PathBuf::from("/tmp/other")];
        let args = strings_with(&spec, Some(Path::new("/run/user/1/mcp.json")), true);
        assert_eq!(after(&args, "--model"), Some("sonnet"));
        assert_eq!(after(&args, "--effort"), Some("xhigh"));
        assert_eq!(after(&args, "--permission-mode"), Some("bypassPermissions"));
        assert!(
            args.iter()
                .any(|arg| arg == "--allow-dangerously-skip-permissions")
        );
        assert_eq!(after(&args, "--thinking-display"), Some("summarized"));
        assert_eq!(after(&args, "--append-system-prompt"), Some("Be brief."));
        assert!(
            args.iter()
                .any(|arg| arg == "--mcp-config=/run/user/1/mcp.json")
        );
        assert!(args.iter().any(|arg| arg == "--add-dir=/tmp/other"));
    }

    #[test]
    fn the_thinking_flag_is_only_passed_when_the_version_takes_it() {
        let mut spec = spec();
        spec.thinking = ThinkingDisplay::Summary;
        let without = strings_with(&spec, None, false);
        assert!(!without.iter().any(|arg| arg == "--thinking-display"));
        let with = strings_with(&spec, None, true);
        assert_eq!(after(&with, "--thinking-display"), Some("summarized"));
    }

    #[test]
    fn every_mode_has_its_cli_name() {
        assert_eq!(mode_arg(PermissionMode::AskFirst), "default");
        assert_eq!(mode_arg(PermissionMode::AcceptEdits), "acceptEdits");
        assert_eq!(mode_arg(PermissionMode::PlanOnly), "plan");
        assert_eq!(mode_arg(PermissionMode::FullAccess), "bypassPermissions");
    }

    #[test]
    fn mcp_servers_become_a_stdio_config() {
        let mut spec = spec();
        assert_eq!(mcp_config(&spec), None);
        spec.mcp = vec![McpServerSpec {
            name: "simmr".to_owned(),
            command: PathBuf::from("/usr/bin/simmr-mcp"),
            args: vec!["--stdio".to_owned()],
            env: [("TOKEN", "canary-value")].into_iter().collect(),
        }];
        let config = mcp_config(&spec).unwrap();
        let server = &config["mcpServers"]["simmr"];
        assert_eq!(server["type"], "stdio");
        assert_eq!(server["command"], "/usr/bin/simmr-mcp");
        assert_eq!(server["args"], json!(["--stdio"]));
        assert_eq!(server["env"]["TOKEN"], "canary-value");
        // The config is never Debug-printed by the driver; this test only checks content.
        assert!(!format!("{:?}", spec.mcp[0].env).contains("canary-value"));
    }
}
