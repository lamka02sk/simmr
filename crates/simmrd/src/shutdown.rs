//! The one signal that stops accepting, drains and closes.

use std::sync::Arc;

use tokio::sync::watch;

/// A cloneable shutdown signal. It is set once, by a signal, a `Shutdown` request or a test,
/// and every connection, worker and the accept loop watch it.
#[derive(Clone, Debug)]
pub struct Shutdown {
    tx: Arc<watch::Sender<bool>>,
}

impl Shutdown {
    /// Creates a signal that has not fired.
    #[must_use]
    pub fn new() -> Self {
        let (tx, _) = watch::channel(false);
        Self { tx: Arc::new(tx) }
    }

    /// Fires the signal. Later calls do nothing.
    pub fn trigger(&self) {
        self.tx.send_if_modified(|value| {
            let changed = !*value;
            *value = true;
            changed
        });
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
///
/// # Errors
///
/// Never in practice: the sender lives as long as this future.
pub async fn wait(receiver: &mut watch::Receiver<bool>) {
    let _ = receiver.wait_for(|fired| *fired).await;
}
