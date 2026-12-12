//! The command line, parsed by hand: the daemon has five commands and needs no argument
//! framework, so it stays a small dependency-free parser with a fixed usage text.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::PathBuf;

use simmr_proto::{HostId, Topic};

/// The command line of `simmrd`.
#[derive(Clone, Debug, PartialEq)]
pub struct Cli {
    /// The socket to use instead of the XDG default.
    pub socket: Option<PathBuf>,
    /// What this run does.
    pub command: Command,
}

/// What the binary does this run.
#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    /// Run the daemon.
    Serve(ServeOptions),
    /// Run a debug command against a running daemon.
    Ctl(CtlCommand),
    /// Print the version.
    Version,
    /// Print the usage.
    Help,
}

/// Options of `serve`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ServeOptions {
    /// The directory holding the database, instead of the XDG default.
    pub data_dir: Option<PathBuf>,
}

/// The debug commands of `ctl`.
#[derive(Clone, Debug, PartialEq)]
pub enum CtlCommand {
    /// Ask the daemon for a pong.
    Ping,
    /// Print the daemon's version and protocol.
    Version,
    /// Print a topic's frames as JSON lines.
    Subscribe {
        /// What to subscribe to.
        topic: Topic,
        /// Keep printing deltas instead of stopping after the snapshot.
        follow: bool,
    },
    /// Write the systemd user units into a directory.
    InstallUnit {
        /// Where to write them.
        dir: PathBuf,
    },
}

/// The usage text.
pub const USAGE: &str = "\
usage: simmrd [--socket PATH] <command>

commands:
  serve [--data-dir PATH]          run the daemon
  ctl ping                        ask the daemon for a pong
  ctl version                     print the daemon's version
  ctl subscribe <topic> [--follow] print a topic's frames as JSON lines
  ctl install-unit --dir PATH     write the systemd user units
  --version                       print the version

topics for subscribe: sidebar, agents, chat:<uuid>, transcript:<host>:<uuid>:<tail>
";

/// Why the arguments could not be parsed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CliError {
    /// No command was given.
    #[error("no command given")]
    MissingCommand,
    /// An option needs a value.
    #[error("{0} needs a value")]
    MissingValue(&'static str),
    /// A command or option this build does not know.
    #[error("unknown argument {0:?}")]
    Unknown(String),
    /// An argument is not valid UTF-8.
    #[error("an argument is not valid UTF-8")]
    NotUtf8,
    /// A topic name does not parse.
    #[error(
        "unknown topic {0:?}; try sidebar, agents, chat:<uuid> or transcript:<host>:<uuid>:<tail>"
    )]
    Topic(String),
    /// A uuid in a topic name does not parse.
    #[error("{0:?} is not a uuid")]
    Uuid(String),
    /// A host number in a topic name does not parse.
    #[error("{0:?} is not a host number")]
    Host(String),
    /// A tail length in a topic name does not parse.
    #[error("{0:?} is not a number")]
    Number(String),
}

impl Cli {
    /// Parses the arguments after the program name.
    ///
    /// # Errors
    ///
    /// [`CliError`] for an unknown command or option, a missing value or a bad topic.
    pub fn parse<I: IntoIterator<Item = OsString>>(args: I) -> Result<Self, CliError> {
        let mut args: VecDeque<OsString> = args.into_iter().collect();
        let mut socket = None;
        let mut command = None;
        while let Some(arg) = args.pop_front() {
            let text = arg.to_str().ok_or(CliError::NotUtf8)?;
            match text {
                "--socket" => socket = Some(PathBuf::from(take(&mut args, "--socket")?)),
                "-h" | "--help" => command = Some(Command::Help),
                "-V" | "--version" => command = Some(Command::Version),
                "serve" => {
                    let mut options = ServeOptions::default();
                    while let Some(next) = args.front().and_then(|a| a.to_str()) {
                        match next {
                            "--data-dir" => {
                                args.pop_front();
                                options.data_dir =
                                    Some(PathBuf::from(take(&mut args, "--data-dir")?));
                            }
                            _ => break,
                        }
                    }
                    command = Some(Command::Serve(options));
                }
                "ctl" => command = Some(Command::Ctl(parse_ctl(&mut args)?)),
                other => return Err(CliError::Unknown(other.to_owned())),
            }
        }
        Ok(Self {
            socket,
            command: command.ok_or(CliError::MissingCommand)?,
        })
    }
}

fn take(args: &mut VecDeque<OsString>, option: &'static str) -> Result<OsString, CliError> {
    args.pop_front().ok_or(CliError::MissingValue(option))
}

fn parse_ctl(args: &mut VecDeque<OsString>) -> Result<CtlCommand, CliError> {
    let Some(arg) = args.pop_front() else {
        return Err(CliError::MissingCommand);
    };
    let text = arg.to_str().ok_or(CliError::NotUtf8)?.to_owned();
    match text.as_str() {
        "ping" => Ok(CtlCommand::Ping),
        "version" => Ok(CtlCommand::Version),
        "subscribe" => {
            let topic = args
                .pop_front()
                .ok_or(CliError::MissingValue("subscribe"))?
                .to_str()
                .ok_or(CliError::NotUtf8)?
                .to_owned();
            let mut follow = false;
            while let Some(next) = args.pop_front() {
                match next.to_str() {
                    Some("--follow") => follow = true,
                    _ => return Err(CliError::Unknown(next.to_string_lossy().into_owned())),
                }
            }
            Ok(CtlCommand::Subscribe {
                topic: parse_topic(&topic)?,
                follow,
            })
        }
        "install-unit" => {
            let mut dir = None;
            while let Some(next) = args.pop_front() {
                match next.to_str() {
                    Some("--dir") => dir = Some(PathBuf::from(take(args, "--dir")?)),
                    other => {
                        return Err(CliError::Unknown(other.unwrap_or_default().to_owned()));
                    }
                }
            }
            Ok(CtlCommand::InstallUnit {
                dir: dir.ok_or(CliError::MissingValue("--dir"))?,
            })
        }
        other => Err(CliError::Unknown(other.to_owned())),
    }
}

/// Parses a topic name: `sidebar`, `agents`, `chat:<uuid>` or
/// `transcript:<host>:<uuid>:<tail>`.
///
/// # Errors
///
/// [`CliError`] when the name or one of its parts does not parse.
pub fn parse_topic(text: &str) -> Result<Topic, CliError> {
    if text == "sidebar" {
        return Ok(Topic::Sidebar);
    }
    if text == "agents" {
        return Ok(Topic::Agents);
    }
    let mut parts = text.split(':');
    match (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) {
        (Some("chat"), Some(id), None, None, None) => {
            Ok(Topic::Chat(simmr_proto::ChatId::from_uuid(parse_uuid(id)?)))
        }
        (Some("transcript"), Some(host), Some(id), Some(tail), None) => Ok(Topic::Transcript {
            session: simmr_proto::SessionRef::new(
                HostId::new(host.parse().map_err(|_| CliError::Host(host.to_owned()))?),
                simmr_proto::SessionId::from_uuid(parse_uuid(id)?),
            ),
            tail: tail
                .parse()
                .map_err(|_| CliError::Number(tail.to_owned()))?,
        }),
        _ => Err(CliError::Topic(text.to_owned())),
    }
}

fn parse_uuid(text: &str) -> Result<uuid::Uuid, CliError> {
    uuid::Uuid::parse_str(text).map_err(|_| CliError::Uuid(text.to_owned()))
}
