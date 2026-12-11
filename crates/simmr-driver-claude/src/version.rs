//! Which Claude Code versions the driver accepts.
//!
//! Claude Code updates itself every few days. The driver refuses only versions below
//! [`FLOOR`]; a version newer than [`HIGHEST_TESTED`] runs, and the user sees a one-time
//! notice. The version is read from `claude --version` when probing and confirmed from
//! the `claude_code_version` field of the `initialize` response at start.

use simmr_driver::{AgentVersion, VersionError, VersionPolicy};

/// The oldest Claude Code version the driver supports. Below it the agent is unavailable.
pub const FLOOR: AgentVersion = AgentVersion::new(2, 1, 337);

/// The newest Claude Code version the driver was tested with: the version the recorded
/// sessions in `tests/fixtures/` report.
pub const HIGHEST_TESTED: AgentVersion = AgentVersion::new(2, 1, 345);

/// The driver's version policy.
pub const POLICY: VersionPolicy = VersionPolicy {
    floor: FLOOR,
    highest_tested: HIGHEST_TESTED,
};

/// Reads the version from the output of `claude --version`, such as
/// `2.1.340 (Claude Code)`: the first word, which must be `major.minor.patch`.
///
/// Leading and trailing whitespace is ignored, and so is a `-suffix` on the version, as
/// in `2.1.341-beta.1`, which compares as `2.1.341`.
///
/// # Errors
///
/// [`VersionError`] when the first word is not a version.
pub fn parse_version_output(output: &str) -> Result<AgentVersion, VersionError> {
    let word = output.split_whitespace().next().unwrap_or_default();
    let core = word.split_once('-').map_or(word, |(core, _)| core);
    core.parse()
        .map_err(|_| VersionError(output.trim().to_owned()))
}

#[cfg(test)]
mod tests {
    use simmr_driver::VersionSupport;

    use super::*;

    #[test]
    fn reads_the_version_line() {
        assert_eq!(
            parse_version_output("2.1.340 (Claude Code)\n").unwrap(),
            AgentVersion::new(2, 1, 340)
        );
        assert_eq!(
            parse_version_output("  2.1.337\n").unwrap(),
            AgentVersion::new(2, 1, 337)
        );
        assert_eq!(
            parse_version_output("2.1.341-beta.1 (Claude Code)").unwrap(),
            AgentVersion::new(2, 1, 341)
        );
    }

    #[test]
    fn refuses_output_that_is_not_a_version() {
        for bad in [
            "",
            "Claude Code 2.1.340",
            "command not found",
            "2.1 (Claude Code)",
        ] {
            assert!(parse_version_output(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_floor_is_the_oldest_tested_version() {
        assert_eq!(FLOOR.to_string(), "2.1.337");
        assert_eq!(
            POLICY.support(AgentVersion::new(2, 1, 336)),
            VersionSupport::TooOld
        );
        assert_eq!(POLICY.support(FLOOR), VersionSupport::Supported);
        assert_eq!(
            POLICY.support(AgentVersion::new(2, 1, 339)),
            VersionSupport::Supported
        );
        assert_eq!(POLICY.support(HIGHEST_TESTED), VersionSupport::Supported);
        assert_eq!(
            POLICY.support(AgentVersion::new(2, 1, 346)),
            VersionSupport::NewerThanTested
        );
        assert_eq!(
            POLICY.support(AgentVersion::new(3, 0, 0)),
            VersionSupport::NewerThanTested
        );
    }

    /// Every `claude_code_version` the recorded sessions report, in order.
    fn recorded_versions() -> Vec<AgentVersion> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let mut versions = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_none_or(|ext| ext != "jsonl") {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            for line in text.lines() {
                let entry: serde_json::Value = serde_json::from_str(line).unwrap();
                let line = &entry["line"];
                let found = line["claude_code_version"]
                    .as_str()
                    .or_else(|| line["response"]["response"]["claude_code_version"].as_str());
                if let Some(found) = found {
                    versions.push(parse_version_output(found).unwrap());
                }
            }
        }
        versions.sort();
        versions.dedup();
        versions
    }

    #[test]
    fn every_recorded_version_is_supported_and_the_newest_is_the_highest_tested() {
        let versions = recorded_versions();
        assert!(!versions.is_empty());
        for version in &versions {
            assert_eq!(
                POLICY.support(*version),
                VersionSupport::Supported,
                "{version}"
            );
        }
        assert_eq!(versions.first(), Some(&FLOOR));
        assert_eq!(versions.last(), Some(&HIGHEST_TESTED));
    }
}
