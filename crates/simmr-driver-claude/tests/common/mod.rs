//! Reading recorded sessions and golden files, shared by the integration tests.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "helpers shared by several test files panic on bad test data by design"
)]

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;
use simmr_driver::{DriverEvent, DriverResult, ExitInfo, NativeSessionId};
use simmr_driver_claude::StreamParser;
use uuid::Uuid;

/// The recorded sessions.
pub fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// The expected events for each recorded session.
pub fn golden_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

/// The `.jsonl` file names in `dir`, sorted.
pub fn jsonl_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".jsonl"))
        .collect();
    names.sort();
    names
}

/// The entries of a recorded session, one JSON object per line.
pub fn read_fixture(name: &str) -> Vec<Value> {
    read_jsonl(&fixtures_dir().join(name))
}

pub fn read_jsonl(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap_or_else(|err| panic!("{}: {err}", path.display()))
        .lines()
        .filter(|line| !line.trim().is_empty())
        .enumerate()
        .map(|(n, line)| {
            serde_json::from_str(line)
                .unwrap_or_else(|err| panic!("{}:{}: {err}", path.display(), n + 1))
        })
        .collect()
}

/// The golden events of a recorded session.
pub fn read_golden(name: &str) -> Vec<DriverEvent> {
    read_jsonl(&golden_dir().join(name))
        .into_iter()
        .map(|value| serde_json::from_value(value).unwrap())
        .collect()
}

/// The session id the driver would know before the process reports one: the one given
/// with `--session-id`, or the resumed one. `None` for forks and for recordings made
/// without `--session-id`.
pub fn expected_session(entries: &[Value]) -> Option<NativeSessionId> {
    let spawn = entries
        .iter()
        .find(|entry| entry["dir"] == "meta" && entry["event"] == "spawn")?;
    let argv: Vec<&str> = spawn["argv"]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let after = |flag: &str| {
        argv.iter()
            .position(|arg| *arg == flag)
            .and_then(|i| argv.get(i + 1))
            .map(|id| NativeSessionId::new(*id))
    };
    if let Some(id) = after("--session-id") {
        return Some(id);
    }
    if argv.contains(&"--fork-session") {
        return None;
    }
    after("--resume")
}

/// How a recorded exit reads as [`ExitInfo`]: negative codes are signals.
pub fn exit_info(code: Option<i64>) -> ExitInfo {
    match code {
        Some(code) if code < 0 => ExitInfo {
            code: None,
            signal: i32::try_from(-code).ok(),
        },
        Some(code) => ExitInfo {
            code: i32::try_from(code).ok(),
            signal: None,
        },
        None => ExitInfo::default(),
    }
}

/// Runs the stream parser over a recorded session, as the driver would see it:
///
/// - delivered `send` lines go to [`StreamParser::sent`]. The recordings' `user` lines
///   often carry no `uuid`, which the driver always sets, so the n-th such line gets
///   `00000000-0000-0000-0000-00000000000n` (counting from 1, hexadecimal);
/// - `recv` lines go to [`StreamParser::received`] as text;
/// - `stderr` lines are kept, each followed by a newline, and passed as the tail to
///   [`StreamParser::exited`] at the recorded exit;
/// - a recorded `signal` goes to [`StreamParser::signalled`].
///
/// Timing and the `after` annotations are ignored: tests check order and content only.
pub fn replay(entries: &[Value]) -> DriverResult<Vec<DriverEvent>> {
    let mut parser = StreamParser::new(expected_session(entries));
    let mut events = Vec::new();
    let mut stderr = String::new();
    let mut synthetic: u128 = 0;
    for entry in entries {
        match entry["dir"].as_str() {
            Some("send") => {
                if entry["delivered"] == Value::Bool(false) {
                    continue;
                }
                let Some(line) = entry.get("line") else {
                    continue;
                };
                let mut line = line.clone();
                if line["type"] == "user" && line.get("uuid").is_none_or(Value::is_null) {
                    synthetic += 1;
                    line["uuid"] = Value::String(Uuid::from_u128(synthetic).to_string());
                }
                parser.sent(&line)?;
            }
            Some("recv") => {
                let text = serde_json::to_string(&entry["line"]).unwrap();
                events.extend(parser.received(&text)?);
            }
            Some("stderr") => {
                stderr.push_str(entry["text"].as_str().unwrap_or_default());
                stderr.push('\n');
            }
            Some("meta") if entry["event"] == "signal" => {
                let signal = entry["signal"].as_i64().and_then(|s| i32::try_from(s).ok());
                parser.signalled(signal.unwrap_or_default())?;
            }
            Some("meta") if entry["event"] == "exit" => {
                let exit = exit_info(entry["code"].as_i64());
                events.extend(parser.exited(exit, &stderr)?);
            }
            _ => {}
        }
    }
    Ok(events)
}
