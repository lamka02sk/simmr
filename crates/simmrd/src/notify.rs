//! Readiness, watchdog and stopping messages to systemd's `NOTIFY_SOCKET`.
//!
//! This talks to the socket directly instead of through an `sd_notify` crate: the message
//! is a datagram with a few `KEY=value` lines, which needs no library and no unsafe code.

use std::path::Path;
use std::time::Duration;

/// Tells systemd the daemon is ready to serve.
pub fn ready() {
    send("READY=1");
}

/// Tells systemd the daemon is stopping.
pub fn stopping() {
    send("STOPPING=1");
}

/// Answers a watchdog ping.
pub fn watchdog() {
    send("WATCHDOG=1");
}

/// How often to ping the watchdog, when systemd enabled it: half its timeout.
#[must_use]
pub fn watchdog_interval() -> Option<Duration> {
    let micros: u64 = std::env::var("WATCHDOG_USEC").ok()?.parse().ok()?;
    (micros > 0).then(|| Duration::from_micros(micros / 2))
}

/// Sends one notification, best effort: without systemd there is nobody to tell.
fn send(message: &str) {
    let Some(socket) = std::env::var_os("NOTIFY_SOCKET") else {
        return;
    };
    let Ok(datagram) = std::os::unix::net::UnixDatagram::unbound() else {
        return;
    };
    let path = Path::new(&socket);
    let sent = match address(&socket) {
        Some(addr) => datagram.send_to_addr(message.as_bytes(), &addr),
        None => datagram.send_to(message.as_bytes(), path),
    };
    let _ = sent;
}

/// The notify address, handling systemd's abstract form (`@name`) on Linux.
fn address(socket: &std::ffi::OsStr) -> Option<std::os::unix::net::SocketAddr> {
    let text = socket.to_str()?;
    #[cfg(target_os = "linux")]
    if let Some(name) = text.strip_prefix('@') {
        use std::os::linux::net::SocketAddrExt;
        return std::os::unix::net::SocketAddr::from_abstract_name(name.as_bytes()).ok();
    }
    std::os::unix::net::SocketAddr::from_pathname(Path::new(text)).ok()
}
