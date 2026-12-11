//! Which Claude Code versions the driver accepts.
//!
//! Claude Code updates itself every few days. The driver refuses only versions below
//! [`FLOOR`]; a version newer than [`HIGHEST_TESTED`] runs, and the user sees a one-time
//! notice. The version is read from `claude --version` when probing and confirmed from
//! the `claude_code_version` field of the `initialize` response at start.

use simmr_driver::{AgentVersion, VersionError, VersionPolicy};

/// The oldest Claude Code version the driver supports. Below it the agent is unavailable.
pub const FLOOR: AgentVersion = AgentVersion::new(2, 1, 337);

/// The newest Claude Code version the driver was tested with.
pub const HIGHEST_TESTED: AgentVersion = AgentVersion::new(2, 1, 340);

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
            POLICY.support(AgentVersion::new(2, 1, 341)),
            VersionSupport::NewerThanTested
        );
        assert_eq!(
            POLICY.support(AgentVersion::new(3, 0, 0)),
            VersionSupport::NewerThanTested
        );
    }

    #[test]
    fn every_recorded_version_is_supported() {
        for recorded in ["2.1.337", "2.1.339", "2.1.340"] {
            let version = parse_version_output(recorded).unwrap();
            assert_eq!(
                POLICY.support(version),
                VersionSupport::Supported,
                "{recorded}"
            );
        }
    }
}
