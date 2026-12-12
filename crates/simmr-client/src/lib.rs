//! The client side of the Simmr protocol.
//!
//! One [`Client`] holds a connection to a daemon: it performs the preamble and
//! the `Hello`/`Welcome` handshake, correlates requests with their responses,
//! keeps subscriptions in order, and reconnects when the link drops.
//!
//! # Running on the app's runtime
//!
//! This crate never builds a runtime. Every future runs on the tokio runtime
//! of the caller, so a desktop app owns a small runtime, connects on it, and
//! moves events into the UI through an async channel:
//!
//! ```no_run
//! use simmr_client::{Client, ClientConfig, SubscriptionEvent};
//! use simmr_proto::{ClientRole, Topic};
//! use tokio::sync::mpsc;
//!
//! # async fn example(
//! #     runtime: &tokio::runtime::Handle,
//! #     socket: std::path::PathBuf,
//! # ) -> Result<(), Box<dyn std::error::Error>> {
//! // The app owns the runtime and the channel. This future runs on it.
//! let client = Client::connect(&socket, ClientConfig::new(ClientRole::Desktop)).await?;
//! let mut events = client.subscribe(Topic::Sidebar);
//!
//! let (tx, mut rx) = mpsc::channel::<SubscriptionEvent>(64);
//! runtime.spawn(async move {
//!     while let Some(event) = events.next().await {
//!         if tx.send(event).await.is_err() {
//!             break; // the UI is gone
//!         }
//!     }
//! });
//!
//! // The UI task awaits `rx`; it never touches the socket itself.
//! while let Some(event) = rx.recv().await {
//!     let _ = event;
//! }
//! # Ok(())
//! # }
//! ```
//!
//! - the app creates the runtime once and keeps it;
//! - it calls [`Client::connect`] on that runtime;
//! - it reads each [`Subscription`] in a task on the runtime and sends
//!   [`SubscriptionEvent`]s into a channel the UI task awaits;
//! - the UI never awaits socket I/O itself, and this crate never touches UI
//!   state.
//!
//! [`Client`] is not `Clone`; share it by wrapping it in an `Arc`.
//! [`Client::request`] waits with tokio's timer, so it must be awaited inside
//! the runtime, never directly in a UI task such as GPUI's `cx.spawn`.
//!
//! # Subscriptions
//!
//! A subscription delivers one snapshot and then deltas, numbered by `seq`.
//! The client checks those numbers: a gap, a duplicate or a frame for an id
//! that has been replaced starts the subscription over with a fresh id and a
//! new snapshot. The same happens after a reconnect and when the daemon says
//! the subscription lagged. A consumer that reads too slowly skips its old
//! backlog instead of growing without bound: treat every snapshot as a reset.
//!
//! # Requests
//!
//! [`Client::request`] sends one [`Request`] and waits for its [`Reply`]. When
//! the connection is lost while a request is out, it fails with
//! [`RequestError::Disconnected`] and an [`Outcome`] that says whether the
//! command may have reached the daemon. A mutating request keeps its
//! [`CommandId`](simmr_proto::CommandId), so sending the same request again is
//! safe: the daemon applies a command once.
//!
//! # Secrets
//!
//! Logs carry frame kinds and ids only, never frame contents, so a password in
//! an [`Answer`](simmr_proto::Answer) request never reaches a log or a `Debug`
//! output.

#![warn(missing_docs)]

mod client;
mod config;
mod connect;
mod error;
mod manager;
mod subscription;

pub use client::Client;
pub use config::{ClientConfig, ReconnectPolicy};
pub use connect::ConnectError;
pub use error::{ConnectionState, DisconnectReason, Outcome, RequestError};
pub use subscription::{Subscription, SubscriptionEvent};
