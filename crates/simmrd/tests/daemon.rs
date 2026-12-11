//! The daemon as a real process: the binary, its XDG directories and the `ctl` client.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests panic on failure by design"
)]

mod common;

use std::fs::File;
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

/// A `serve` command with isolated XDG directories.
fn daemon(dir: &tempfile::TempDir) -> Command {
    let mut command = Command::new(bin());
    command
        .env("HOME", dir.path().join("home"))
        .env("XDG_RUNTIME_DIR", dir.path().join("run"))
        .env("XDG_STATE_HOME", dir.path().join("state"))
        .env("XDG_DATA_HOME", dir.path().join("data"))
        .env_remove("NOTIFY_SOCKET")
        .env_remove("RUST_LOG")
        .env_remove("LISTEN_FDS")
        .env_remove("LISTEN_PID")
        .arg("serve");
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

    /// Sends `SIGTERM`, as systemd does, and waits for the clean exit.
    fn terminate(&mut self) {
        let _ = Command::new("kill")
            .arg("-TERM")
            .arg(self.child.id().to_string())
            .status();
        let _ = self.child.wait();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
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
    std::fs::create_dir_all(&runtime).unwrap();
    let leftover = std::os::unix::net::UnixListener::bind(socket(&dir)).unwrap();
    drop(leftover);
    assert!(socket(&dir).exists(), "the dead socket file remains");

    let mut daemon = Daemon::spawn(daemon(&dir));
    wait_for_socket(&socket(&dir)).await;
    assert!(ctl(&dir, &["ctl", "ping"]).status.success());
    daemon.terminate();
}

#[tokio::test]
async fn logs_never_contain_message_bodies_or_passwords() {
    const BODY: &str = "canary-body-9f3a";
    const PASSWORD: &str = "canary-password-4b7c";
    let dir = tempfile::tempdir().unwrap();
    let stderr = File::create(dir.path().join("stderr.log")).unwrap();
    let mut command = daemon(&dir);
    command.stderr(Stdio::from(stderr));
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

    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut logged = String::new();
    for file in walk(&dir.path().join("state")) {
        logged.push_str(&std::fs::read_to_string(file).unwrap());
    }
    logged.push_str(&std::fs::read_to_string(dir.path().join("stderr.log")).unwrap());
    assert!(logged.contains("listening"), "the daemon did log something");
    assert!(!logged.contains(BODY), "message bodies are never logged");
    assert!(!logged.contains(PASSWORD), "passwords are never logged");
    daemon.terminate();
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
