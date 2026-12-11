//! The `ctl` debug client: connect as the `Ctl` role and print JSON lines.

use std::path::{Path, PathBuf};

use simmr_proto::{
    ClientAuth, ClientMsg, ClientRole, Hello, Noise, PreambleScan, ProtoVersion, ServerMsg, SubId,
    Welcome, check_major, decode_frame, encode_frame, preamble, scan_preamble,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use crate::cli::CtlCommand;
use crate::error::CtlError;
use crate::identity;
use crate::paths::Paths;

/// Runs one `ctl` command against the daemon at `socket`, or the default one.
///
/// # Errors
///
/// [`CtlError`] when the daemon cannot be reached or answers unexpectedly.
pub async fn run(command: CtlCommand, socket: Option<PathBuf>) -> Result<(), CtlError> {
    if let CtlCommand::InstallUnit { dir } = command {
        crate::install::install_units(&dir)?;
        println!(
            "wrote simmrd.service and simmrd.socket to {}",
            dir.display()
        );
        return Ok(());
    }
    let socket = match socket {
        Some(path) => path,
        None => Paths::resolve(None, None)?.socket,
    };
    let mut connection = Connection::connect(&socket).await?;
    match command {
        CtlCommand::Ping => {
            connection.send(ClientMsg::Ping { nonce: 1 }).await?;
            match connection.next().await? {
                Some(ServerMsg::Pong { nonce }) => {
                    println!("{}", serde_json::json!({ "pong": nonce }));
                    Ok(())
                }
                Some(other) => Err(CtlError::Unexpected(other.kind().to_owned())),
                None => Err(CtlError::Unexpected(
                    "the daemon closed before the pong".to_owned(),
                )),
            }
        }
        CtlCommand::Version => {
            let welcome = &connection.welcome;
            println!(
                "{}",
                serde_json::json!({
                    "daemon": welcome.daemon,
                    "version": welcome.app_version,
                    "proto": welcome.proto.to_string(),
                    "host": welcome.host_name,
                })
            );
            Ok(())
        }
        CtlCommand::Subscribe { topic, follow } => {
            connection
                .send(ClientMsg::Subscribe {
                    sub: SubId::new(1),
                    topic,
                    resume: None,
                })
                .await?;
            let interrupt = tokio::signal::ctrl_c();
            tokio::pin!(interrupt);
            loop {
                tokio::select! {
                    _ = &mut interrupt => return Ok(()),
                    next = connection.next() => match next? {
                        Some(msg) => {
                            println!("{}", serde_json::to_string(&msg)?);
                            match &msg {
                                ServerMsg::Snapshot { .. } if !follow => return Ok(()),
                                ServerMsg::SubscriptionEnded { .. } => return Ok(()),
                                _ => {}
                            }
                        }
                        None => return Ok(()),
                    }
                }
            }
        }
        CtlCommand::InstallUnit { .. } => Ok(()),
    }
}

/// One connection to the daemon, with the frames read so far.
struct Connection {
    stream: UnixStream,
    buffer: Vec<u8>,
    welcome: Welcome,
}

impl Connection {
    /// Connects, exchanges preambles and performs the `Hello`/`Welcome` handshake.
    async fn connect(socket: &Path) -> Result<Self, CtlError> {
        let mut stream = UnixStream::connect(socket).await?;
        stream
            .write_all(&preamble(ProtoVersion::CURRENT.major))
            .await?;
        let mut pre = [0u8; simmr_proto::PREAMBLE_LEN];
        stream.read_exact(&mut pre).await?;
        let major = match scan_preamble(&pre, Noise::Forbidden)? {
            PreambleScan::Found { major, .. } => major,
            PreambleScan::NeedMore => {
                return Err(CtlError::Unexpected("short preamble".to_owned()));
            }
        };
        check_major(ProtoVersion::CURRENT.major, major)?;

        let hello = ClientMsg::Hello(Hello {
            proto: ProtoVersion::CURRENT,
            min_proto: ProtoVersion::CURRENT,
            role: ClientRole::Ctl,
            app_version: identity::app_version().to_owned(),
            build: identity::build_id(),
            auth: ClientAuth::None,
            features: Vec::new(),
        });
        let mut buffer = Vec::new();
        write_msg(&mut stream, &hello).await?;
        let welcome = match read_msg(&mut stream, &mut buffer).await? {
            Some(ServerMsg::Welcome(welcome)) => welcome,
            Some(ServerMsg::Rejected(rejected)) => {
                return Err(CtlError::Rejected(rejected.message));
            }
            Some(other) => return Err(CtlError::Unexpected(other.kind().to_owned())),
            None => {
                return Err(CtlError::Unexpected(
                    "the daemon closed during the handshake".to_owned(),
                ));
            }
        };
        Ok(Self {
            stream,
            buffer,
            welcome,
        })
    }

    /// Sends one frame.
    async fn send(&mut self, msg: ClientMsg) -> Result<(), CtlError> {
        write_msg(&mut self.stream, &msg).await
    }

    /// Reads the next frame, or `None` at end of stream.
    async fn next(&mut self) -> Result<Option<ServerMsg>, CtlError> {
        read_msg(&mut self.stream, &mut self.buffer).await
    }
}

/// Reads one `ServerMsg`, buffering until a whole frame is there.
async fn read_msg(
    stream: &mut UnixStream,
    buffer: &mut Vec<u8>,
) -> Result<Option<ServerMsg>, CtlError> {
    loop {
        if let Some(decoded) = decode_frame::<ServerMsg>(buffer)? {
            buffer.drain(..decoded.consumed);
            return Ok(Some(decoded.msg));
        }
        let mut chunk = [0u8; 8 * 1024];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// Writes one `ClientMsg` as a frame.
async fn write_msg(stream: &mut UnixStream, msg: &ClientMsg) -> Result<(), CtlError> {
    let mut frame = Vec::new();
    encode_frame(msg, &mut frame)?;
    stream.write_all(&frame).await?;
    Ok(())
}
