//! Checks that the recorded sessions and golden files publish nothing personal.
//!
//! Every file in `tests/fixtures/` and `tests/golden/`, and the fixtures' README, is
//! scanned line by line, and again
//! with streamed chunks joined: Claude Code streams text and tool input in pieces, and a
//! value split across two pieces escapes a line-by-line check. The check fails on:
//!
//! - the login name, home directory and host name of the machine running the test, read
//!   from the environment and `/etc/hostname` (never written down here);
//! - e-mail addresses and `@domain` names;
//! - API keys, `sk-` tokens, bearer tokens and GitHub tokens;
//! - real API ids (`msg_`, `req_`, `toolu_` followed by an opaque token) and UUIDs that are
//!   not placeholders.
//!
//! A failure names the file, line and kind of match, never the matched text, so the check
//! itself cannot leak into a CI log.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test helpers panic on failure by design"
)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;

use regex::Regex;
use serde_json::Value;

/// Account names that are ordinary words or this check's own placeholders, and so say
/// nothing about anyone: the fixtures use `user`, and CI machines run as these.
const GENERIC_LOGINS: &[&str] = &["user", "root", "runner", "runneradmin", "ubuntu", "admin"];

/// Host names that say nothing about anyone; the fixtures use `host`.
const GENERIC_HOSTS: &[&str] = &["host", "localhost", "localhost.localdomain"];

struct Check {
    name: &'static str,
    re: Regex,
    /// Extra test on a match, for what the regex syntax cannot say.
    accept: fn(&str) -> bool,
}

fn always(_: &str) -> bool {
    true
}

/// A real API id has letters in its token; the placeholders are all digits.
fn has_letter_after_prefix(m: &str) -> bool {
    m.split_once('_')
        .is_some_and(|(_, token)| token.bytes().any(|b| b.is_ascii_alphabetic()))
}

/// Placeholder UUIDs start with eight zeros; real ones almost never do.
fn not_placeholder(m: &str) -> bool {
    !m.starts_with("00000000-0000-")
}

fn checks() -> Vec<Check> {
    let check = |name, re: &str, accept| Check {
        name,
        re: Regex::new(re).unwrap(),
        accept,
    };
    vec![
        check(
            "an e-mail address",
            r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}",
            always,
        ),
        check(
            "an @domain",
            r"@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}",
            always,
        ),
        check("an sk- token", r"\bsk-[A-Za-z0-9_-]{16,}", always),
        check(
            "an API key or token assignment",
            r#"(?i)\b[A-Z0-9_]*(?:API_KEY|AUTH_TOKEN|OAUTH_TOKEN|ACCESS_TOKEN|REFRESH_TOKEN)["']?\s*[:=]\s*["']?[A-Za-z0-9._/+-]{8,}"#,
            always,
        ),
        check(
            "a bearer token",
            r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}",
            always,
        ),
        check(
            "a GitHub token",
            r"\b(?:ghp|gho|ghu|ghs|ghr|github_pat)_[A-Za-z0-9_]{16,}",
            always,
        ),
        check(
            "a real API id",
            r"\b(?:msg|req|toolu)_[0-9A-Za-z]{16,}\b",
            has_letter_after_prefix,
        ),
        check(
            "a UUID that is not a placeholder",
            r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b",
            not_placeholder,
        ),
    ]
}

/// The login name and home directory of this machine, lowercased, when they could
/// identify someone.
fn machine_terms() -> Vec<(&'static str, String)> {
    let mut terms = Vec::new();
    let login = std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .unwrap_or_default()
        .to_lowercase();
    if login.len() >= 3 && !GENERIC_LOGINS.contains(&login.as_str()) {
        terms.push(("this machine's login name", login));
    }
    let home = std::env::var("HOME")
        .unwrap_or_default()
        .trim_end_matches('/')
        .to_lowercase();
    if home.len() > 1 && home != "/home/user" {
        terms.push(("this machine's home directory", home));
    }
    let host = std::fs::read_to_string("/etc/hostname")
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    if host.len() >= 3 && !GENERIC_HOSTS.contains(&host.as_str()) {
        terms.push(("this machine's host name", host));
    }
    terms
}

/// One text to scan and where it came from.
struct Text {
    origin: String,
    text: String,
}

/// The lines of a recorded session, plus its streamed chunks joined per content block.
fn fixture_texts(name: &str, raw: &str) -> Vec<Text> {
    let mut texts: Vec<Text> = raw
        .lines()
        .enumerate()
        .map(|(n, line)| Text {
            origin: format!("fixtures/{name}:{}", n + 1),
            text: line.to_owned(),
        })
        .collect();
    let mut joined: BTreeMap<String, String> = BTreeMap::new();
    for line in raw.lines() {
        let entry: Value = serde_json::from_str(line).unwrap();
        let line = &entry["line"];
        if line["type"] != "stream_event" || line["event"]["type"] != "content_block_delta" {
            continue;
        }
        let delta = &line["event"]["delta"];
        for field in ["partial_json", "text", "thinking"] {
            if let Some(piece) = delta[field].as_str() {
                let key = format!(
                    "{} {} {} {field}",
                    line["api_message_id"], line["session_id"], line["event"]["index"]
                );
                joined.entry(key).or_default().push_str(piece);
            }
        }
    }
    texts.extend(joined.into_values().map(|text| Text {
        origin: format!("fixtures/{name}, joined stream chunks"),
        text,
    }));
    texts
}

/// The lines of a golden file, plus its text and thinking deltas joined per item.
fn golden_texts(name: &str, raw: &str) -> Vec<Text> {
    let mut texts: Vec<Text> = raw
        .lines()
        .enumerate()
        .map(|(n, line)| Text {
            origin: format!("golden/{name}:{}", n + 1),
            text: line.to_owned(),
        })
        .collect();
    let mut joined: BTreeMap<String, String> = BTreeMap::new();
    for line in raw.lines() {
        let event: Value = serde_json::from_str(line).unwrap();
        for kind in ["TextDelta", "ThinkingDelta"] {
            if let Some(piece) = event[kind]["text"].as_str() {
                joined
                    .entry(event[kind]["item"].to_string())
                    .or_default()
                    .push_str(piece);
            }
        }
    }
    texts.extend(joined.into_values().map(|text| Text {
        origin: format!("golden/{name}, joined deltas"),
        text,
    }));
    texts
}

/// Every finding in `texts`, as "origin: kind", without the matched text.
fn scan(texts: &[Text], checks: &[Check], terms: &[(&str, String)]) -> Vec<String> {
    let mut findings = Vec::new();
    for Text { origin, text } in texts {
        let lower = text.to_lowercase();
        for (kind, term) in terms {
            if lower.contains(term.as_str()) {
                findings.push(format!("{origin}: {kind}"));
            }
        }
        for check in checks {
            if check.re.find_iter(text).any(|m| (check.accept)(m.as_str())) {
                findings.push(format!("{origin}: {}", check.name));
            }
        }
    }
    findings
}

fn read_dir_texts(dir: &Path, make: fn(&str, &str) -> Vec<Text>) -> Vec<Text> {
    common::jsonl_names(dir)
        .iter()
        .flat_map(|name| make(name, &std::fs::read_to_string(dir.join(name)).unwrap()))
        .collect()
}

#[test]
fn recorded_sessions_and_golden_files_publish_nothing_personal() {
    let mut texts = read_dir_texts(&common::fixtures_dir(), fixture_texts);
    texts.extend(read_dir_texts(&common::golden_dir(), golden_texts));
    let readme = std::fs::read_to_string(common::fixtures_dir().join("README.md")).unwrap();
    texts.extend(readme.lines().enumerate().map(|(n, line)| Text {
        origin: format!("fixtures/README.md:{}", n + 1),
        text: line.to_owned(),
    }));
    assert!(texts.len() > 1000, "the fixtures are present");

    let findings = scan(&texts, &checks(), &machine_terms());
    assert!(
        findings.is_empty(),
        "{} findings:\n{}",
        findings.len(),
        findings.join("\n")
    );
}

#[test]
fn the_check_catches_a_value_split_across_chunks() {
    let fixture = [
        r#"{"dir":"recv","line":{"type":"stream_event","api_message_id":"m","session_id":"s","event":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\": \"/home/some"}}}}"#,
        r#"{"dir":"recv","line":{"type":"stream_event","api_message_id":"m","session_id":"s","event":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"one-person/x\"}"}}}}"#,
    ]
    .join("\n");
    let terms = [("a home directory", "/home/someone-person".to_owned())];
    let findings = scan(&fixture_texts("t.jsonl", &fixture), &checks(), &terms);
    assert_eq!(
        findings,
        ["fixtures/t.jsonl, joined stream chunks: a home directory"]
    );
}

#[test]
fn the_check_catches_each_kind_of_leak() {
    let samples = [
        ("write to someone@example.org", "an e-mail address"),
        ("sk-ant-api03-abcdefghijklmnop", "an sk- token"),
        (
            "ANTHROPIC_API_KEY=abcdefgh12345678",
            "an API key or token assignment",
        ),
        ("Authorization: Bearer abcdefgh.ijklmnop", "a bearer token"),
        ("ghp_abcdefghijklmnopqrstuvwxyz", "a GitHub token"),
        ("msg_01AbCdEfGhIjKlMnOpQrStUv", "a real API id"),
        (
            "01930000-0000-7000-8000-000000000001",
            "a UUID that is not a placeholder",
        ),
    ];
    for (sample, kind) in samples {
        let texts = [Text {
            origin: "sample".to_owned(),
            text: sample.to_owned(),
        }];
        let findings = scan(&texts, &checks(), &[]);
        assert!(
            findings.contains(&format!("sample: {kind}")),
            "{kind} not caught: {findings:?}"
        );
    }
    let placeholders = [Text {
        origin: "sample".to_owned(),
        text: "msg_000000000000000000000001 req_1 00000000-0000-4000-8000-000000000001 \
               cc-plugin-verbs@builtin @anthropic-ai apiKeySource <email>"
            .to_owned(),
    }];
    assert_eq!(scan(&placeholders, &checks(), &[]), Vec::<String>::new());
}
