//! The preamble and the `Hello`/`Welcome` handshake, shared by the first
//! connection and every later one.

use simmr_proto::{
    ClientMsg, CodecError, Hello, Noise, PreambleError, PreambleScan, ProtoVersion, Rejected,
    ServerMsg, VersionRange, check_major, decode_frame, encode_frame, preamble, scan_preamble,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::config::ClientConfig;

/// Why a connection could not be established.
///
/// `#[non_exhaustive]`: match it with a wildcard.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    /// The socket could not be reached or the stream failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The daemon did not answer the handshake in time.
    #[error("the daemon did not answer the handshake in time")]
    Timeout,
    /// The other side does not speak the Simmr protocol, or another major.
    #[error(transparent)]
    Preamble(#[from] PreambleError),
    /// A frame could not be read or written.
    #[error(transparent)]
    Codec(#[from] CodecError),
    /// The daemon refused the client, with the details it gave.
    #[error("the daemon refused the connection: {}", .0.message)]
    Rejected(Rejected),
    /// The daemon picked a protocol version this client does not speak.
    #[error("the daemon picked protocol version {theirs}, this client speaks {ours}")]
    VersionMismatch {
        /// The versions this client speaks.
        ours: VersionRange,
        /// The version the daemon picked.
        theirs: ProtoVersion,
    },
    /// The connection closed during the handshake.
    #[error("the daemon closed the connection during the handshake")]
    Closed,
    /// The first frame was not a handshake answer.
    #[error("the daemon sent {kind} instead of a handshake answer")]
    Unexpected {
        /// The frame's kind.
        kind: &'static str,
    },
}

/// Exchanges preambles and performs the handshake on `stream`.
///
/// Returns the daemon's [`Welcome`] and any bytes that arrived after it, which
/// belong to the frame loop.
///
/// # Errors
///
/// [`ConnectError`] for a transport failure, a protocol the two sides do not
/// share, or a refusal.
pub(crate) async fn handshake<S>(
    stream: &mut S,
    config: &ClientConfig,
    noise: Noise,
) -> Result<(simmr_proto::Welcome, Vec<u8>), ConnectError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream
        .write_all(&preamble(ProtoVersion::CURRENT.major))
        .await?;
    let mut buffer = Vec::new();
    loop {
        match scan_preamble(&buffer, noise)? {
            PreambleScan::Found { major, consumed } => {
                check_major(ProtoVersion::CURRENT.major, major)?;
                buffer.drain(..consumed);
                break;
            }
            PreambleScan::NeedMore => {
                let mut chunk = [0u8; 256];
                let read = stream.read(&mut chunk).await?;
                if read == 0 {
                    return Err(ConnectError::Closed);
                }
                buffer.extend_from_slice(&chunk[..read]);
            }
        }
    }

    let hello = ClientMsg::Hello(Hello {
        proto: config.proto.max,
        min_proto: config.proto.min,
        role: config.role,
        app_version: config.app_version.clone(),
        build: config.build.clone(),
        auth: config.auth.clone(),
        features: config.features.clone(),
    });
    let mut frame = Vec::new();
    encode_frame(&hello, &mut frame)?;
    stream.write_all(&frame).await?;

    loop {
        if let Some(decoded) = decode_frame::<ServerMsg>(&buffer)? {
            buffer.drain(..decoded.consumed);
            return match decoded.msg {
                ServerMsg::Welcome(welcome) => {
                    if config.proto.contains(welcome.proto) {
                        Ok((welcome, buffer))
                    } else {
                        Err(ConnectError::VersionMismatch {
                            ours: config.proto,
                            theirs: welcome.proto,
                        })
                    }
                }
                ServerMsg::Rejected(rejected) => Err(ConnectError::Rejected(rejected)),
                other => Err(ConnectError::Unexpected { kind: other.kind() }),
            };
        }
        let mut chunk = [0u8; 8 * 1024];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(ConnectError::Closed);
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}
