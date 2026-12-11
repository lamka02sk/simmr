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
            match runtime.block_on(simmrd::run(cli)) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("simmrd: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
