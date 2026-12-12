//! The `simmrd` entry point: parse the command line, build the runtime, run.

use std::process::ExitCode;

use simmrd::cli::{Cli, Command, USAGE};

fn main() -> ExitCode {
    let cli = match Cli::parse(std::env::args_os().skip(1)) {
        Ok(cli) => cli,
        Err(err) => {
            eprintln!("simmrd: {err}");
            eprint!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match cli.command {
        Command::Help => {
            print!("{USAGE}");
            ExitCode::SUCCESS
        }
        Command::Version => {
            println!("simmrd {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        _ => {
            // `listenfd` removes its variables from the environment, which edition 2024
            // only allows before any thread exists: take the socket now, run later. Whether
            // one was announced must be read before `from_env` removes `LISTEN_FDS`.
            let activation = match &cli.command {
                Command::Serve(_) => {
                    let requested = std::env::var_os("LISTEN_FDS").is_some();
                    simmrd::daemon::take_activation(&mut listenfd::ListenFd::from_env(), requested)
                }
                _ => simmrd::daemon::Activation::default(),
            };
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(err) => {
                    eprintln!("simmrd: cannot start the runtime: {err}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(simmrd::run(cli, activation)) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("simmrd: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
