//! The seam between the server and [`simmr_engine`]: a router that hands chat requests to
//! the engine, and a change sink that feeds the engine's changes to the topic source.
//!
//! [`simmr_engine::wiring`] gives the order the daemon builds and stops them in. Until the
//! engine's loop is filled in, `serve` keeps the [`HeadlessRouter`](crate::HeadlessRouter).

use std::sync::Arc;

use simmr_engine::wiring::origin_for_role;
use simmr_engine::{ChangeSink, ChatCommand, EngineHandle, LiveDelta};
use simmr_proto::{ErrorCode, JournalPos, ProtoError, Reply, Request};
use simmr_store::Change;

use crate::server::{Caller, RequestRouter, RouteFuture};
use crate::source::StoreSource;

/// The router of a daemon with an engine.
///
/// Chat commands go to the engine with the caller's [`Origin`](simmr_engine::Origin);
/// presence is answered here; reads are not served yet.
#[derive(Clone, Debug)]
pub struct EngineRouter {
    handle: EngineHandle,
}

impl EngineRouter {
    /// A router that sends commands through `handle`.
    #[must_use]
    pub const fn new(handle: EngineHandle) -> Self {
        Self { handle }
    }
}

impl RequestRouter for EngineRouter {
    fn route(&self, request: Request, caller: Caller) -> RouteFuture<'_> {
        Box::pin(async move {
            let request = match ChatCommand::from_request(request) {
                Ok(command) => {
                    let Some(origin) = origin_for_role(caller.role) else {
                        return Err(ProtoError::new(
                            ErrorCode::Forbidden,
                            "this client may not command chats",
                        ));
                    };
                    return self
                        .handle
                        .execute(command, origin)
                        .await
                        .map_err(|err| err.to_proto());
                }
                Err(request) => request,
            };
            match request {
                Request::ClientPresence(_) => Ok(Reply::Done),
                other => Err(ProtoError::new(
                    ErrorCode::Unsupported,
                    format!("{} is not served yet", other.kind()),
                )),
            }
        })
    }
}

/// Feeds the engine's changes to the daemon's topic source.
#[derive(Debug)]
pub struct SourceSink {
    source: Arc<StoreSource>,
}

impl SourceSink {
    /// A sink that publishes on `source`.
    #[must_use]
    pub const fn new(source: Arc<StoreSource>) -> Self {
        Self { source }
    }
}

impl ChangeSink for SourceSink {
    fn committed(&self, pos: JournalPos, changes: &[Change]) {
        self.source.publish(pos, changes.to_vec());
    }

    fn live(&self, delta: LiveDelta) {
        // The hub still skips live deltas by position; see `simmr_engine::wiring` for the
        // `live_seq` rule that replaces it.
        self.source
            .publish_live(delta.topic, delta.delta, delta.as_of);
    }
}

#[cfg(test)]
mod tests {
    use simmr_engine::{Engine, EngineConfig, EngineParts, NoHooks, NullSink, SystemClock};
    use simmr_proto::{ChatId, ClientPresence, ClientRole, CommandId, Compact, Shutdown, Target};
    use simmr_store::Store;

    use super::*;
    use crate::source::{SourceEvent, TopicSource};

    fn engine() -> (Engine, EngineHandle) {
        Engine::new(EngineParts {
            store: Store::open_in_memory().unwrap(),
            agents: Vec::new(),
            sink: Arc::new(NullSink),
            config: EngineConfig::new("laptop", "/nonexistent/chats"),
            hooks: Arc::new(NoHooks),
            clock: Arc::new(SystemClock),
        })
    }

    fn compact() -> Request {
        Request::Compact(Compact {
            command: CommandId::generate(),
            target: Target::Chat(ChatId::generate()),
        })
    }

    #[tokio::test]
    async fn chat_requests_reach_the_engine_and_phones_are_refused() {
        let (engine, handle) = engine();
        let task = tokio::spawn(engine.run());
        let router = EngineRouter::new(handle.clone());
        let desktop = Caller {
            role: ClientRole::Desktop,
        };

        let error = router.route(compact(), desktop).await.unwrap_err();
        assert_eq!(
            error.code,
            ErrorCode::Unsupported,
            "the unfinished engine refuses"
        );
        assert!(error.message.contains("Compact"));

        let phone = Caller {
            role: ClientRole::Phone,
        };
        let error = router.route(compact(), phone).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Forbidden);

        let presence = Request::ClientPresence(ClientPresence {
            focused: true,
            view: None,
        });
        assert_eq!(router.route(presence, desktop).await.unwrap(), Reply::Done);
        let shutdown = Request::Shutdown(Shutdown { restart: false });
        assert_eq!(
            router.route(shutdown, desktop).await.unwrap_err().code,
            ErrorCode::Unsupported
        );

        handle.shutdown().await.unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(
            router.route(compact(), desktop).await.unwrap_err().code,
            ErrorCode::ShuttingDown
        );
    }

    #[test]
    fn the_sink_publishes_on_the_source() {
        let store = Store::open_in_memory().unwrap();
        let source = Arc::new(StoreSource::new(store.reader().unwrap()));
        let mut events = source.subscribe();
        let sink = SourceSink::new(Arc::clone(&source));
        sink.committed(JournalPos::new(4), &[Change::Chat(ChatId::generate())]);
        assert!(matches!(
            events.try_recv().unwrap(),
            SourceEvent::Committed { pos, .. } if pos == JournalPos::new(4)
        ));
    }
}
