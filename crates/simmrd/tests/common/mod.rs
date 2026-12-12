//! Helpers shared by the daemon's integration tests: a hand-written protocol client and an
//! in-process server.

#![allow(dead_code)]

use std::error::Error;
use std::path::{Path, PathBuf};

use simmr_proto::{
    BuildId, ClientAuth, ClientMsg, ClientRole, DaemonId, ErrorCode, Hello, ProtoVersion, Request,
    RequestId, ServerMsg, Sha256Digest, Welcome, decode_frame, encode_frame, preamble,
};
use simmrd::server::{HeadlessRouter, Identity, Limits, Server};
use simmrd::shutdown::Shutdown;
use simmrd::source::TopicSource;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;

/// The daemon refused the handshake with this code.
#[derive(Debug)]
pub struct HandshakeRejected(pub ErrorCode);

impl std::fmt::Display for HandshakeRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "rejected: {:?}", self.0)
    }
}

impl Error for HandshakeRejected {}

/// A `Hello` for a role that speaks exactly `version`.
pub fn hello(role: ClientRole, version: ProtoVersion) -> Hello {
    Hello {
        proto: version,
        min_proto: version,
        role,
        app_version: "0.0.0-test".to_owned(),
        build: BuildId {
            git_sha: "test".to_owned(),
            sha256: Sha256Digest::from_bytes([0; 32]),
        },
        auth: ClientAuth::None,
        features: Vec::new(),
    }
}

/// A test client that speaks the protocol by hand.
pub struct Client {
    stream: UnixStream,
    buffer: Vec<u8>,
    /// The daemon's answer to the handshake.
    pub welcome: Welcome,
}

impl Client {
    /// Connects as the desktop role at the current version.
    ///
    /// # Errors
    ///
    /// The transport error, or the daemon's rejection as text.
    pub async fn connect(socket: &Path) -> Result<Self, Box<dyn Error>> {
        Self::hello(socket, hello(ClientRole::Desktop, ProtoVersion::CURRENT)).await
    }

    /// Connects with a given `Hello`.
    ///
    /// # Errors
    ///
    /// The transport error, or the daemon's rejection as text.
    pub async fn hello(socket: &Path, hello: Hello) -> Result<Self, Box<dyn Error>> {
        let mut stream = UnixStream::connect(socket).await?;
        stream
            .write_all(&preamble(ProtoVersion::CURRENT.major))
            .await?;
        let mut pre = [0u8; simmr_proto::PREAMBLE_LEN];
        stream.read_exact(&mut pre).await?;
        let mut buffer = Vec::new();
        if let Err(err) = write_msg(&mut stream, &ClientMsg::Hello(hello)).await {
            // A daemon that refuses at once may close before the Hello is written; its
            // rejection is still queued on the read side.
            if let Ok(Some(ServerMsg::Rejected(rejected))) =
                read_msg::<ServerMsg, _>(&mut stream, &mut buffer).await
            {
                return Err(Box::new(HandshakeRejected(rejected.code)));
            }
            return Err(err);
        }
        match read_msg::<ServerMsg, _>(&mut stream, &mut buffer).await? {
            Some(ServerMsg::Welcome(welcome)) => Ok(Self {
                stream,
                buffer,
                welcome,
            }),
            Some(ServerMsg::Rejected(rejected)) => Err(Box::new(HandshakeRejected(rejected.code))),
            Some(other) => Err(format!("unexpected {}", other.kind()).into()),
            None => Err("closed during the handshake".into()),
        }
    }

    /// Sends one frame.
    ///
    /// # Errors
    ///
    /// The transport or encoding error.
    pub async fn send(&mut self, msg: ClientMsg) -> Result<(), Box<dyn Error>> {
        write_msg(&mut self.stream, &msg).await
    }

    /// Sends any serializable value as a frame, for a malformed or unknown message.
    ///
    /// # Errors
    ///
    /// The transport or encoding error.
    pub async fn send_value<M: serde::Serialize>(&mut self, msg: &M) -> Result<(), Box<dyn Error>> {
        write_msg(&mut self.stream, msg).await
    }

    /// Sends raw bytes, for a frame that is not valid MessagePack.
    ///
    /// # Errors
    ///
    /// The transport error.
    pub async fn send_bytes(&mut self, bytes: &[u8]) -> Result<(), Box<dyn Error>> {
        self.stream.write_all(bytes).await?;
        Ok(())
    }

    /// Reads the next frame, or `None` at end of stream.
    ///
    /// # Errors
    ///
    /// The transport or decoding error.
    pub async fn next(&mut self) -> Result<Option<ServerMsg>, Box<dyn Error>> {
        read_msg(&mut self.stream, &mut self.buffer).await
    }

    /// Sends a request and returns its response.
    ///
    /// # Errors
    ///
    /// The transport error, or a response for another id.
    pub async fn request(
        &mut self,
        id: RequestId,
        body: Request,
    ) -> Result<ServerMsg, Box<dyn Error>> {
        self.send(ClientMsg::Request { id, body }).await?;
        loop {
            match self.next().await? {
                Some(msg @ ServerMsg::Response { id: got, .. }) if got == id => return Ok(msg),
                Some(_) => continue,
                None => return Err("closed before the response".into()),
            }
        }
    }
}

/// A server running in the test process, with a memory source.
pub struct TestServer {
    /// The socket clients connect to.
    pub socket: PathBuf,
    /// Fires to stop it.
    pub shutdown: Shutdown,
    /// Completes when the server has drained and closed.
    pub task: JoinHandle<Result<(), std::io::Error>>,
    _dir: tempfile::TempDir,
}

impl TestServer {
    /// Starts a server on a fresh temporary socket.
    ///
    /// # Errors
    ///
    /// The socket error.
    pub async fn start(
        source: Arc<dyn TopicSource>,
        limits: Limits,
    ) -> Result<Self, Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let socket = dir.path().join("simmrd.sock");
        let listener = UnixListener::bind(&socket)?;
        let shutdown = Shutdown::new();
        let server = Server::new(
            listener,
            source,
            Arc::new(HeadlessRouter),
            identity(),
            limits,
        );
        let task = tokio::spawn(server.run(shutdown.clone()));
        Ok(Self {
            socket,
            shutdown,
            task,
            _dir: dir,
        })
    }

    /// Fires the shutdown and waits until the server has closed.
    ///
    /// # Errors
    ///
    /// The server's error.
    pub async fn stop(self) -> Result<(), Box<dyn Error>> {
        self.shutdown.trigger();
        self.task.await??;
        Ok(())
    }
}

/// An identity for tests.
pub fn identity() -> Identity {
    Identity {
        daemon: DaemonId::from_uuid(uuid::Uuid::from_u128(1)),
        host_name: "test".to_owned(),
        app_version: "0.0.0-test".to_owned(),
        build: BuildId {
            git_sha: "test".to_owned(),
            sha256: Sha256Digest::from_bytes([0; 32]),
        },
    }
}

/// Writes one message as a frame.
///
/// # Errors
///
/// The transport or encoding error.
pub async fn write_msg<M: serde::Serialize, S: AsyncWrite + Unpin>(
    stream: &mut S,
    msg: &M,
) -> Result<(), Box<dyn Error>> {
    let mut frame = Vec::new();
    encode_frame(msg, &mut frame)?;
    stream.write_all(&frame).await?;
    Ok(())
}

/// Reads one message, buffering until a whole frame is there.
///
/// # Errors
///
/// The transport or decoding error.
pub async fn read_msg<M: serde::de::DeserializeOwned, S: AsyncRead + Unpin>(
    stream: &mut S,
    buffer: &mut Vec<u8>,
) -> Result<Option<M>, Box<dyn Error>> {
    loop {
        if let Some(decoded) = decode_frame::<M>(buffer)? {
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
