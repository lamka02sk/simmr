//! The command line of the desktop app.

use std::path::PathBuf;

use simmr_ui::Appearance;

/// What one run of `simmr` does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Invocation {
    /// Open the window.
    Run(Args),
    /// Print the usage.
    Help,
    /// Print the version.
    Version,
}

/// The options of a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Args {
    /// The daemon socket, or the XDG default when `None`.
    pub socket: Option<PathBuf>,
    /// Which appearance to show.
    pub appearance: Appearance,
}

impl Args {
    /// Parses the arguments after the program name.
    ///
    /// # Errors
    ///
    /// [`ArgsError`] for an unknown option, a missing value or an appearance
    /// that is not light, dark or system.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Invocation, ArgsError> {
        let mut args = args.into_iter();
        let mut parsed = Args {
            socket: None,
            appearance: Appearance::System,
        };
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-h" | "--help" => return Ok(Invocation::Help),
                "-V" | "--version" => return Ok(Invocation::Version),
                "--socket" => {
                    let value = args.next().ok_or(ArgsError::MissingValue("--socket"))?;
                    parsed.socket = Some(PathBuf::from(value));
                }
                "--appearance" => {
                    let value = args.next().ok_or(ArgsError::MissingValue("--appearance"))?;
                    parsed.appearance = parse_appearance(&value)?;
                }
                other => return Err(ArgsError::Unknown(other.to_owned())),
            }
        }
        Ok(Invocation::Run(parsed))
    }
}

/// The usage text.
pub const USAGE: &str = "\
usage: simmr [--socket PATH] [--appearance light|dark|system]

  --socket PATH                     the daemon socket (default: the XDG path simmrd uses)
  --appearance light|dark|system    which theme to show (default: system)
  -h, --help                        print this
  -V, --version                     print the version
";

/// Why the arguments could not be parsed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ArgsError {
    /// An option was not recognized.
    #[error("unknown argument `{0}`")]
    Unknown(String),
    /// An option that takes a value was the last argument.
    #[error("`{0}` needs a value")]
    MissingValue(&'static str),
    /// The appearance was not light, dark or system.
    #[error("`{0}` is not light, dark or system")]
    Appearance(String),
}

/// Reads an appearance name.
fn parse_appearance(value: &str) -> Result<Appearance, ArgsError> {
    match value {
        "light" => Ok(Appearance::Light),
        "dark" => Ok(Appearance::Dark),
        "system" => Ok(Appearance::System),
        other => Err(ArgsError::Appearance(other.to_owned())),
    }
}

/// The daemon socket when none is given: `simmrd`'s XDG rule,
/// `$XDG_RUNTIME_DIR/simmr/simmrd.sock`, or under `$XDG_STATE_HOME` when there
/// is no runtime directory.
///
/// The daemon is not a dependency of the app, so the rule is repeated here.
pub fn default_socket() -> PathBuf {
    socket_from(
        std::env::var_os("HOME").map(PathBuf::from),
        std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from),
        std::env::var_os("XDG_STATE_HOME").map(PathBuf::from),
    )
}

/// The command that starts the daemon for `socket`, as the window's banner
/// shows it.
///
/// The default socket is left out, so the usual line is just `simmrd serve`.
pub fn serve_command(socket: &std::path::Path) -> String {
    serve_command_for(socket, &default_socket())
}

/// [`serve_command`] over explicit paths, so it is testable without the
/// environment.
fn serve_command_for(socket: &std::path::Path, default: &std::path::Path) -> String {
    if socket == default {
        "simmrd serve".to_owned()
    } else {
        format!("simmrd --socket {} serve", socket.display())
    }
}

/// That rule over explicit values, so it is testable without the environment.
fn socket_from(home: Option<PathBuf>, runtime: Option<PathBuf>, state: Option<PathBuf>) -> PathBuf {
    let home = home.unwrap_or_default();
    let state = state
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| home.join(".local/state"));
    let runtime = runtime
        .filter(|dir| !dir.as_os_str().is_empty())
        .map_or_else(|| state.join("simmr/run"), |dir| dir.join("simmr"));
    runtime.join("simmrd.sock")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Invocation, ArgsError> {
        Args::parse(args.iter().map(|arg| (*arg).to_owned()))
    }

    #[test]
    fn defaults_are_the_xdg_socket_and_the_system_appearance() {
        assert_eq!(
            parse(&[]),
            Ok(Invocation::Run(Args {
                socket: None,
                appearance: Appearance::System,
            }))
        );
    }

    #[test]
    fn options_are_read_in_any_order() {
        assert_eq!(
            parse(&["--appearance", "dark", "--socket", "/tmp/x.sock"]),
            Ok(Invocation::Run(Args {
                socket: Some(PathBuf::from("/tmp/x.sock")),
                appearance: Appearance::Dark,
            }))
        );
    }

    #[test]
    fn help_and_version_stop_parsing() {
        assert_eq!(parse(&["--help"]), Ok(Invocation::Help));
        assert_eq!(parse(&["-V"]), Ok(Invocation::Version));
    }

    #[test]
    fn bad_arguments_are_named() {
        assert_eq!(parse(&["--nope"]), Err(ArgsError::Unknown("--nope".into())));
        assert_eq!(
            parse(&["--socket"]),
            Err(ArgsError::MissingValue("--socket"))
        );
        assert_eq!(
            parse(&["--appearance", "sepia"]),
            Err(ArgsError::Appearance("sepia".into()))
        );
    }

    #[test]
    fn the_banner_names_the_socket_only_when_it_is_not_the_default() {
        let default = PathBuf::from("/run/user/1/simmr/simmrd.sock");
        assert_eq!(
            serve_command_for(&default, &default),
            "simmrd serve",
            "the default socket needs no argument"
        );
        assert_eq!(
            serve_command_for(&PathBuf::from("/tmp/x.sock"), &default),
            "simmrd --socket /tmp/x.sock serve"
        );
    }

    #[test]
    fn the_default_socket_follows_the_daemons_xdg_rule() {
        let home = PathBuf::from("/home/u");
        let runtime = PathBuf::from("/run/user/1");
        assert_eq!(
            socket_from(Some(home.clone()), Some(runtime), None),
            PathBuf::from("/run/user/1/simmr/simmrd.sock")
        );
        assert_eq!(
            socket_from(Some(home.clone()), None, Some(PathBuf::from("/state"))),
            PathBuf::from("/state/simmr/run/simmrd.sock")
        );
        assert_eq!(
            socket_from(Some(home), None, None),
            PathBuf::from("/home/u/.local/state/simmr/run/simmrd.sock")
        );
        assert_eq!(
            socket_from(None, Some(PathBuf::from("")), Some(PathBuf::from("/state"))),
            PathBuf::from("/state/simmr/run/simmrd.sock"),
            "an empty variable is treated as unset"
        );
    }
}
