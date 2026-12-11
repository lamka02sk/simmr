//! The one signal that stops accepting, drains and closes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::watch;

/// A cloneable shutdown signal. It is set once, by a signal, a `Shutdown` request or a test,
/// and every connection, worker and the accept loop watch it.
#[derive(Clone, Debug)]
pub struct Shutdown {
    tx: Arc<watch::Sender<bool>>,
    restart: Arc<AtomicBool>,
}

impl Shutdown {
    /// Creates a signal that has not fired.
    #[must_use]
    pub fn new() -> Self {
        let (tx, _) = watch::channel(false);
        Self {
            tx: Arc::new(tx),
            restart: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Fires the signal. Later calls do nothing.
    pub fn trigger(&self) {
        self.tx.send_if_modified(|value| {
            let changed = !*value;
            *value = true;
            changed
        });
    }

    /// Fires the signal and asks the process to start again afterwards. The binary then
    /// exits with a failure, which is what makes systemd's `Restart=on-failure` restart it.
    pub fn trigger_restart(&self) {
        self.restart.store(true, Ordering::SeqCst);
        self.trigger();
    }

    /// Whether a restart was asked for.
    #[must_use]
    pub fn restart_requested(&self) -> bool {
        self.restart.load(Ordering::SeqCst)
    }

    /// Whether it has fired.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        *self.tx.borrow()
    }

    /// Watches the signal. A receiver created after it fired sees `true` at once.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.tx.subscribe()
    }
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

/// Waits until the signal fires, for a `select!` branch.
pub async fn wait(receiver: &mut watch::Receiver<bool>) {
    let _ = receiver.wait_for(|fired| *fired).await;
}
