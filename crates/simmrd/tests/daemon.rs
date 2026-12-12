//! The daemon as a real process: the binary, its XDG directories and the `ctl` client.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

mod common;

use std::fs::File;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use common::Client;
use simmr_proto::{
    Answer, AnswerItem, ChatId, ClientMsg, CommandId, HostId, Message, NeedsYouId, NeedsYouRef,
    Request, RequestId, SecretScope, SecretString, SendMessage, ServerMsg,
};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_simmrd")
}

/// The socket the daemon binds with these XDG directories.
fn socket(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().join("run/simmr/simmrd.sock")
}

/// Points a command at isolated XDG directories.
fn isolated(command: &mut Command, dir: &tempfile::TempDir) {
    command
        .env("HOME", dir.path().join("home"))
        .env("XDG_RUNTIME_DIR", dir.path().join("run"))
        .env("XDG_STATE_HOME", dir.path().join("state"))
        .env("XDG_DATA_HOME", dir.path().join("data"))
        .env_remove("NOTIFY_SOCKET")
        .env_remove("RUST_LOG")
        .env_remove("LISTEN_FDS")
        .env_remove("LISTEN_PID");
}

/// A `serve` command with isolated XDG directories.
fn daemon(dir: &tempfile::TempDir) -> Command {
    let mut command = Command::new(bin());
    isolated(&mut command, dir);
    command.arg("serve");
    command
}

/// A `ctl` command against the daemon of `dir`.
fn ctl(dir: &tempfile::TempDir, args: &[&str]) -> std::process::Output {
    let mut command = Command::new(bin());
    command
        .env("HOME", dir.path().join("home"))
        .arg("--socket")
        .arg(socket(dir))
        .args(args);
    command.output().expect("ctl starts")
}

/// A `ctl` command that is killed if it does not answer in time, so a broken daemon makes
/// the test fail instead of hang.
fn ctl_with_timeout(
    dir: &tempfile::TempDir,
    args: &[&str],
    timeout: Duration,
) -> std::process::Output {
    let mut command = Command::new(bin());
    command
        .env("HOME", dir.path().join("home"))
        .arg("--socket")
        .arg(socket(dir))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("ctl starts");
    let deadline = std::time::Instant::now() + timeout;
    while child.try_wait().expect("ctl can be checked").is_none() {
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output().expect("ctl's output can be read")
}

/// A daemon child that is killed when the test ends, however it ends.
struct Daemon {
    child: Child,
}

impl Daemon {
    fn spawn(mut command: Command) -> Self {
        Self {
            child: command.spawn().expect("the daemon starts"),
        }
    }

    /// Sends `SIGTERM` to the process and its descendants, as systemd does, and waits.
    fn terminate(&mut self) {
        kill_tree(self.child.id());
        let _ = self.child.wait();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn kill_tree(pid: u32) {
    for child in children(pid) {
        kill_tree(child);
    }
    let _ = Command::new("kill")
        .arg("-TERM")
        .arg(pid.to_string())
        .status();
}

fn children(pid: u32) -> Vec<u32> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return found;
    };
    for entry in entries.flatten() {
        let Ok(candidate) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        if parent_of(candidate) == Some(pid) {
            found.push(candidate);
        }
    }
    found
}

fn parent_of(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, rest) = stat.rsplit_once(')')?;
    rest.split_whitespace().nth(1)?.parse().ok()
}

fn installed(name: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|paths| std::env::split_paths(&paths).any(|dir| dir.join(name).is_file()))
}

async fn wait_for_socket(path: &Path) {
    for _ in 0..100 {
        if tokio::net::UnixStream::connect(path).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no daemon listened at {}", path.display());
}

#[tokio::test]
async fn serve_answers_ctl_ping_and_version() {
    let dir = tempfile::tempdir().unwrap();
    let mut daemon = Daemon::spawn(daemon(&dir));
    wait_for_socket(&socket(&dir)).await;

    let ping = ctl(&dir, &["ctl", "ping"]);
    assert!(
        ping.status.success(),
        "{}",
        String::from_utf8_lossy(&ping.stderr)
    );
    assert!(String::from_utf8_lossy(&ping.stdout).contains("pong"));

    let version = ctl(&dir, &["ctl", "version"]);
    assert!(
        version.status.success(),
        "{}",
        String::from_utf8_lossy(&version.stderr)
    );
    let printed = String::from_utf8_lossy(&version.stdout);
    assert!(printed.contains("version"), "{printed}");
    assert!(printed.contains("proto"), "{printed}");

    daemon.terminate();
}

#[tokio::test]
async fn a_second_daemon_leaves_the_first_running() {
    let dir = tempfile::tempdir().unwrap();
    let mut first = Daemon::spawn(daemon(&dir));
    wait_for_socket(&socket(&dir)).await;

    let second = daemon(&dir).status().unwrap();
    assert!(second.success(), "a second instance is not an error");

    let ping = ctl(&dir, &["ctl", "ping"]);
    assert!(ping.status.success(), "the first daemon still answers");
    first.terminate();
}

#[tokio::test]
async fn a_stale_socket_is_removed_and_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = dir.path().join("run/simmr");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&runtime)
        .unwrap();
    let leftover = std::os::unix::net::UnixListener::bind(socket(&dir)).unwrap();
    drop(leftover);
    assert!(socket(&dir).exists(), "the dead socket file remains");

    let mut daemon = Daemon::spawn(daemon(&dir));
    wait_for_socket(&socket(&dir)).await;
    assert!(ctl(&dir, &["ctl", "ping"]).status.success());
    daemon.terminate();
}

#[tokio::test]
async fn a_file_that_is_not_a_socket_is_never_removed() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = dir.path().join("run/simmr");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&runtime)
        .unwrap();
    let file = socket(&dir);
    std::fs::write(&file, b"not a socket").unwrap();

    let status = daemon(&dir).output().unwrap();
    assert!(!status.status.success(), "the daemon refuses to start");
    assert_eq!(std::fs::read(&file).unwrap(), b"not a socket");
}

#[tokio::test]
async fn socket_activation_passes_the_listening_socket() {
    if !installed("systemd-socket-activate") {
        eprintln!("skipping: systemd-socket-activate is not installed");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let socket = socket(&dir);
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(socket.parent().unwrap())
        .unwrap();
    let mut command = Command::new("systemd-socket-activate");
    isolated(&mut command, &dir);
    command
        .arg("--now")
        .arg("-l")
        .arg(&socket)
        // It starts the daemon with a minimal environment, so every directory the daemon
        // resolves is passed explicitly instead of falling back to `$HOME`.
        .arg("-E")
        .arg(format!("HOME={}", dir.path().join("home").display()))
        .arg("-E")
        .arg(format!(
            "XDG_RUNTIME_DIR={}",
            dir.path().join("run").display()
        ))
        .arg("-E")
        .arg(format!(
            "XDG_STATE_HOME={}",
            dir.path().join("state").display()
        ))
        .arg("-E")
        .arg(format!(
            "XDG_DATA_HOME={}",
            dir.path().join("data").display()
        ))
        .arg("--")
        .arg(bin())
        .arg("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut activator = Daemon::spawn(command);
    wait_for_socket(&socket).await;

    let ping = ctl_with_timeout(&dir, &["ctl", "ping"], Duration::from_secs(15));
    assert!(
        ping.status.success(),
        "{}",
        String::from_utf8_lossy(&ping.stderr)
    );
    activator.terminate();
}

#[tokio::test]
async fn a_transient_accept_error_does_not_stop_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    // A small descriptor limit makes accept fail with EMFILE while many clients connect.
    let mut command = Command::new("sh");
    isolated(&mut command, &dir);
    command
        .arg("-c")
        .arg("ulimit -n 32; exec \"$0\" serve")
        .arg(bin());
    let mut daemon = Daemon::spawn(command);
    wait_for_socket(&socket(&dir)).await;

    let mut raw = Vec::new();
    for _ in 0..24 {
        if let Ok(stream) = tokio::net::UnixStream::connect(socket(&dir)).await {
            raw.push(stream);
        }
    }
    // Descriptors run out, accepts fail, and the loop backs off instead of exiting.
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(raw);

    let mut recovered = false;
    for _ in 0..100 {
        if tokio::time::timeout(Duration::from_secs(1), Client::connect(&socket(&dir)))
            .await
            .is_ok_and(|result| result.is_ok())
        {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(recovered, "the daemon serves again after the error");
    daemon.terminate();
}

#[tokio::test]
async fn logs_never_contain_message_bodies_or_passwords() {
    const BODY: &str = "canary-body-9f3a";
    const PASSWORD: &str = "canary-password-4b7c";
    let dir = tempfile::tempdir().unwrap();
    let stderr = File::create(dir.path().join("stderr.log")).unwrap();
    let mut command = daemon(&dir);
    command.env("RUST_LOG", "debug").stderr(Stdio::from(stderr));
    let mut daemon = Daemon::spawn(command);
    wait_for_socket(&socket(&dir)).await;

    let mut client = Client::connect(&socket(&dir)).await.unwrap();
    client
        .send(ClientMsg::Request {
            id: RequestId::new(1),
            body: Request::SendMessage(SendMessage {
                command: CommandId::generate(),
                chat: ChatId::generate(),
                message: Message::text(BODY),
            }),
        })
        .await
        .unwrap();
    assert!(matches!(
        client.next().await.unwrap(),
        Some(ServerMsg::Response { .. })
    ));
    client
        .send(ClientMsg::Request {
            id: RequestId::new(2),
            body: Request::Answer(AnswerItem {
                command: CommandId::generate(),
                item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::generate()),
                answer: Answer::Password {
                    secret: SecretString::new(PASSWORD.to_owned()),
                    scope: SecretScope::ThisCommand,
                },
            }),
        })
        .await
        .unwrap();
    assert!(matches!(
        client.next().await.unwrap(),
        Some(ServerMsg::Response { .. })
    ));

    // A password-shaped frame that does not decode: its error must not echo the frame.
    client
        .send_value(&MalformedClientMsg::Request {
            id: RequestId::new(3),
            body: MalformedRequest::Answer(MalformedAnswerItem {
                command: CommandId::generate(),
                item: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::generate()),
                answer: MalformedAnswer::Password {
                    secret: 7,
                    scope: "ThisCommand",
                },
            }),
        })
        .await
        .unwrap();
    assert!(matches!(
        client.next().await.unwrap(),
        Some(ServerMsg::Response { .. })
    ));

    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut logged = String::new();
    for file in walk(&dir.path().join("state")) {
        logged.push_str(&std::fs::read_to_string(file).unwrap());
    }
    logged.push_str(&std::fs::read_to_string(dir.path().join("stderr.log")).unwrap());
    assert!(
        logged.contains("request"),
        "debug logging was on and logged kinds"
    );
    assert!(!logged.contains(BODY), "message bodies are never logged");
    assert!(!logged.contains(PASSWORD), "passwords are never logged");
    daemon.terminate();
}

/// Mirrors the wire shape of an answer whose password is not a string, so decoding it fails
/// after the request id was read.
#[derive(serde::Serialize)]
enum MalformedAnswer {
    Password { secret: u32, scope: &'static str },
}

#[derive(serde::Serialize)]
struct MalformedAnswerItem {
    command: CommandId,
    item: NeedsYouRef,
    answer: MalformedAnswer,
}

#[derive(serde::Serialize)]
enum MalformedRequest {
    Answer(MalformedAnswerItem),
}

#[derive(serde::Serialize)]
enum MalformedClientMsg {
    Request {
        id: RequestId,
        body: MalformedRequest,
    },
}

/// Every file under `dir`, recursively.
fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(walk(&path));
        } else {
            files.push(path);
        }
    }
    files
}
