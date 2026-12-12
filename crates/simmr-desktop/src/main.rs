//! The `simmr` binary: it parses the command line, starts the client runtime
//! and opens the window.

use std::process::ExitCode;
use std::sync::Arc;

use simmr_client::{Client, ClientConfig};
use simmr_desktop::{Args, Invocation, USAGE, default_socket};
use simmr_proto::ClientRole;
use tracing_subscriber::EnvFilter;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("simmr: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args = match Args::parse(std::env::args().skip(1))? {
        Invocation::Run(args) => args,
        Invocation::Help => {
            println!("{USAGE}");
            return Ok(());
        }
        Invocation::Version => {
            println!("simmr {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
    };
    init_tracing();
    let runtime = simmr_desktop::runtime()?;
    let socket = args.socket.clone().unwrap_or_else(default_socket);
    // A missing daemon is not fatal: the window opens with a banner that says
    // so and names the command that starts it.
    let client = runtime.block_on(async {
        match Client::connect(&socket, ClientConfig::new(ClientRole::Desktop)).await {
            Ok(client) => Some(Arc::new(client)),
            Err(error) => {
                tracing::warn!(%error, socket = %socket.display(), "the daemon is not reachable");
                None
            }
        }
    });
    simmr_desktop::run(
        args.appearance,
        runtime.handle().clone(),
        client.clone(),
        socket,
    );
    simmr_desktop::shutdown(runtime, client);
    Ok(())
}

/// `RUST_LOG` when set, a quiet default otherwise.
///
/// Logs carry ids, kinds and counts, never message bodies.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("simmr=info,simmr_desktop=info,gpui_kit=warn"));
    // No subscriber is installed twice in this process, but a library's
    // subscriber must never make the app panic: a failure only loses logs.
    if tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init()
        .is_err()
    {
        eprintln!("simmr: tracing is already installed; logs stay as they are");
    }
}
