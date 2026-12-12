//! The seam between the server and [`simmr_engine`]: a router that hands chat requests to
//! the engine, and a change sink that feeds the engine's changes to the topic source.
//!
//! [`simmr_engine::wiring`] gives the order the daemon builds and stops them in.

use std::sync::{Arc, OnceLock};

use simmr_engine::wiring::origin_for;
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
    /// Queues an engine command before it returns, so commands keep the order they were
    /// routed in; the future only waits for the reply.
    fn route(&self, request: Request, caller: Caller) -> RouteFuture<'_> {
        let request = match ChatCommand::from_request(request) {
            Ok(command) => {
                let Some(origin) = origin_for(caller.role, caller.device) else {
                    return Box::pin(std::future::ready(Err(ProtoError::new(
                        ErrorCode::Forbidden,
                        "this client may not command chats",
                    ))));
                };
                let pending = self.handle.submit(command, origin);
                return Box::pin(async move {
                    match pending {
                        Ok(reply) => reply.await.map_err(|err| err.to_proto()),
                        Err(err) => Err(err.to_proto()),
                    }
                });
            }
            Err(request) => request,
        };
        let result = match request {
            Request::ClientPresence(_) => Ok(Reply::Done),
            other => Err(ProtoError::new(
                ErrorCode::Unsupported,
                format!("{} is not served yet", other.kind()),
            )),
        };
        Box::pin(std::future::ready(result))
    }
}

/// Feeds the engine's changes to the daemon's topic source.
///
/// The source is connected after the engine is built, because it needs the engine's
/// [`LiveView`](simmr_engine::LiveView) and the engine needs the sink: build the sink,
/// build the engine with it, then [`SourceSink::connect`] the source.
#[derive(Debug, Default)]
pub struct SourceSink {
    source: OnceLock<Arc<StoreSource>>,
}

impl SourceSink {
    /// A sink with no source yet; [`SourceSink::connect`] sets it.
    #[must_use]
    pub fn pending() -> Self {
        Self::default()
    }

    /// A sink that publishes on `source`.
    #[must_use]
    pub fn new(source: Arc<StoreSource>) -> Self {
        let sink = Self::pending();
        sink.connect(source);
        sink
    }

    /// Points the sink at the daemon's topic source. Only the first call counts.
    pub fn connect(&self, source: Arc<StoreSource>) {
        let _ = self.source.set(source);
    }
}

impl ChangeSink for SourceSink {
    fn committed(&self, pos: JournalPos, changes: &[Change]) {
        if let Some(source) = self.source.get() {
            source.publish(pos, changes.to_vec());
        }
    }

    fn live(&self, delta: LiveDelta) {
        if let Some(source) = self.source.get() {
            source.publish_live(delta.topic, delta.delta, delta.as_of, delta.live_seq);
        }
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
        let desktop = Caller::new(ClientRole::Desktop);

        let error = router.route(compact(), desktop).await.unwrap_err();
        assert_eq!(
            error.code,
            ErrorCode::NotFound,
            "the engine answers, and the chat does not exist"
        );
        assert!(error.message.contains("no chat"));

        let phone = Caller::new(ClientRole::Phone);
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

    #[tokio::test]
    async fn routing_queues_a_command_before_its_future_is_polled() {
        let (_engine, handle) = engine();
        let router = EngineRouter::new(handle);
        let desktop = Caller::new(ClientRole::Desktop);
        // None of these futures is polled; each call has already taken a place in the
        // engine's queue, so the next one finds it full.
        let unpolled: Vec<_> = (0..simmr_engine::INPUT_CAPACITY)
            .map(|_| router.route(compact(), desktop))
            .collect();
        let error = router.route(compact(), desktop).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Busy);
        drop(unpolled);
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
