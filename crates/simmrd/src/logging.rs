//! Logging: JSON lines to a daily file and a compact form on stderr, where systemd's journal
//! picks it up.
//!
//! Only ids, kinds and counts are ever recorded. Message bodies, answers and secrets never
//! reach a log line, at any level, and the canary test in `tests/` checks it.

use std::fs::{File, OpenOptions};
use std::io::{IsTerminal, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;
use tracing_subscriber::fmt;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// How many daily log files are kept.
const KEEP_DAYS: usize = 7;

/// Sets up the global subscriber: JSON lines appended to today's file, and a compact line on
/// stderr. `RUST_LOG` filters both; the default is `info`.
///
/// # Errors
///
/// The file system's error when the log directory is not private or the log file cannot be
/// opened.
pub fn init(log_dir: &Path) -> Result<(), crate::error::DaemonError> {
    crate::paths::ensure_dir(log_dir)?;
    crate::paths::check_private(log_dir)?;
    prune(log_dir);
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let file_layer = fmt::layer()
        .json()
        .with_ansi(false)
        .with_writer(DailyFile::open(log_dir)?)
        .with_filter(filter.clone());
    let stderr_layer = fmt::layer()
        .compact()
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .with_filter(filter);
    tracing_subscriber::registry()
        .with(file_layer)
        .with(stderr_layer)
        // A second call, as a test that starts the daemon twice in one process makes,
        // keeps the first subscriber instead of panicking.
        .try_init()
        .ok();
    Ok(())
}

/// The open log file and the date it belongs to.
struct LogState {
    date: String,
    file: File,
}

/// A log file per day, reopened when the date changes: a daemon that runs for weeks keeps
/// writing to today's file instead of the one it started with.
struct DailyFile {
    dir: PathBuf,
    state: Mutex<LogState>,
}

impl DailyFile {
    fn open(dir: &Path) -> std::io::Result<Self> {
        let date = today();
        let file = open_log(dir, &date)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            state: Mutex::new(LogState { date, file }),
        })
    }

    fn write(&self, buf: &[u8]) -> std::io::Result<usize> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        rotate(&mut state, &self.dir, &today())?;
        state.file.write(buf)
    }
}

/// Reopens the log when `date` is not the open one, and prunes old files.
fn rotate(state: &mut LogState, dir: &Path, date: &str) -> std::io::Result<()> {
    if state.date != date {
        state.file = open_log(dir, date)?;
        state.date = date.to_owned();
        prune(dir);
    }
    Ok(())
}

/// Opens one day's log file, readable only by its owner.
///
/// The mode applies only when the file is created, so an older file is tightened too.
fn open_log(dir: &Path, date: &str) -> std::io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join(format!("simmrd.{date}.jsonl")))?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

impl<'a> MakeWriter<'a> for DailyFile {
    type Writer = DailyWriter<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        DailyWriter { file: self }
    }
}

/// One write to the current day's file.
struct DailyWriter<'a> {
    file: &'a DailyFile,
}

impl Write for DailyWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.file.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let mut state = self
            .file
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.file.flush()
    }
}

/// Removes all but the newest [`KEEP_DAYS`] log files.
fn prune(log_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(log_dir) else {
        return;
    };
    let mut files: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("simmrd.") && name.ends_with(".jsonl"))
        })
        .collect();
    files.sort();
    let excess = files.len().saturating_sub(KEEP_DAYS);
    // Older files may predate the 0600 default; tighten what is kept.
    for path in files.iter().skip(excess) {
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    for path in files.into_iter().take(excess) {
        let _ = std::fs::remove_file(path);
    }
}

/// Today's date as `YYYY-MM-DD`, UTC.
fn today() -> String {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs())
        .unwrap_or(0);
    let days = i64::try_from(seconds / 86_400).unwrap_or(0);
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Converts days since 1970-01-01 to a calendar date (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_known_day_has_its_known_date() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(19_723), (2024, 1, 1));
    }

    #[test]
    fn the_log_file_rotates_with_the_date_and_is_private() {
        let dir = tempfile::tempdir().unwrap();
        // An old file may predate the 0600 default.
        let existing = dir.path().join("simmrd.2026-01-01.jsonl");
        std::fs::write(&existing, b"{}\n").unwrap();
        std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o644)).unwrap();
        let mut state = LogState {
            date: "2026-01-01".to_owned(),
            file: open_log(dir.path(), "2026-01-01").unwrap(),
        };
        assert_eq!(
            std::fs::metadata(&existing).unwrap().permissions().mode() & 0o777,
            0o600,
            "an existing file is tightened"
        );
        rotate(&mut state, dir.path(), "2026-01-02").unwrap();
        assert_eq!(state.date, "2026-01-02");
        let mode = std::fs::metadata(dir.path().join("simmrd.2026-01-02.jsonl"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "the log is readable only by its owner");
        // Prune keeps the newest files and tightens what it keeps.
        std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o644)).unwrap();
        prune(dir.path());
        assert_eq!(
            std::fs::metadata(&existing).unwrap().permissions().mode() & 0o777,
            0o600,
            "a kept file is tightened by prune"
        );
    }
}
