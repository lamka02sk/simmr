//! Opens the chat view against an in-process daemon with canned topics.
//!
//! ```sh
//! cargo run -p simmr-desktop --example chat_demo -- --appearance light
//! ```
//!
//! It seeds one chat with a long conversation, a running tool, the three
//! needs-you blocks and a reply that streams at 20 deltas per second, then
//! serves it on a private socket and runs the window against it. The demo is
//! for headless screenshots and frame timing; it answers nothing.

use std::sync::Arc;
use std::time::Duration;

use simmr_client::{Client, ClientConfig};
use simmr_desktop::models::TRANSCRIPT_TAIL;
use simmr_proto::{
    AgentKind, BuildId, ChatActivity, ChatHeader, ChatId, ChatRow, ChatSession, ChatStats,
    ChatView, ClientRole, DaemonId, Effort, HostId, ItemBody, ItemIdx, ItemState, Marker, ModelId,
    NeedsYou, NeedsYouId, NeedsYouKind, NeedsYouOwner, NeedsYouRef, NeedsYouState, PermissionMode,
    Question, QuestionOption, SessionConfig, SessionId, SessionRef, SessionState, Sha256Digest,
    SidebarView, Timestamp, ToolCall, ToolKind, ToolOutcome, Topic, TopicDelta, TopicSnapshot,
    TranscriptDelta, TranscriptItem, TranscriptView, TurnIdx, Usage,
};
use simmrd::server::{HeadlessRouter, Identity, Limits, Server};
use simmrd::shutdown::Shutdown;
use simmrd::source::MemorySource;
use tokio::net::UnixListener;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The demo reports frame timings through tracing; the binary installs its
    // own subscriber, an example has to.
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("simmr_desktop=info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();

    let appearance = match simmr_desktop::Args::parse(std::env::args().skip(1))? {
        simmr_desktop::Invocation::Run(args) => args.appearance,
        simmr_desktop::Invocation::Help => {
            println!("{}", simmr_desktop::USAGE);
            return Ok(());
        }
        simmr_desktop::Invocation::Version => {
            println!("simmr {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let dir = tempfile::tempdir()?;
    let socket = dir.path().join("simmrd.sock");
    let source = Arc::new(MemorySource::new());
    let (chat, session, streaming) = seed(&source)?;

    let listener = runtime.block_on(async { UnixListener::bind(&socket) })?;
    let shutdown = Shutdown::new();
    let server = Server::new(
        listener,
        source.clone(),
        Arc::new(HeadlessRouter),
        identity(),
        Limits::default(),
    );
    runtime.spawn(server.run(shutdown));

    let streamer = stream_reply(runtime.handle().clone(), source, session, streaming);
    let client = runtime.block_on(async {
        Client::connect(&socket, ClientConfig::new(ClientRole::Desktop)).await
    })?;

    simmr_desktop::run(
        appearance,
        runtime.handle().clone(),
        Some(Arc::new(client)),
        socket,
    );
    streamer.abort();
    runtime.shutdown_timeout(Duration::from_secs(1));
    println!("demo chat {chat}");
    Ok(())
}

/// Seeds the sidebar, the chat and its transcript; returns the chat, its
/// session and the index of the streaming reply.
fn seed(
    source: &MemorySource,
) -> Result<(ChatId, SessionRef, ItemIdx), Box<dyn std::error::Error>> {
    let chat = ChatId::generate();
    let session = SessionRef::new(HostId::LOCAL, SessionId::generate());
    let at = Timestamp::new(0);
    let open = |kind: NeedsYouKind| NeedsYou {
        id: NeedsYouRef::new(HostId::LOCAL, NeedsYouId::generate()),
        owner: NeedsYouOwner::Chat(chat),
        asker: "implementer".to_owned(),
        raised_at: at,
        kind,
        state: NeedsYouState::Open,
    };
    let permission = open(NeedsYouKind::Permission {
        tool: ToolKind::Run,
        subject: "php artisan migrate --force".to_owned(),
        reason: Some("the new signing_secrets table has to exist first".to_owned()),
        host_name: "laptop".to_owned(),
    });
    let question = open(NeedsYouKind::Question {
        questions: vec![Question {
            header: "Zones".to_owned(),
            text: "Keep the legacy zone codes, or map them to ISO 3166-2?".to_owned(),
            options: vec![
                QuestionOption {
                    label: "Map to ISO 3166-2".to_owned(),
                    description: Some("One scheme for both rate tables".to_owned()),
                },
                QuestionOption {
                    label: "Keep legacy codes".to_owned(),
                    description: Some("No mapping, but two keyings stay".to_owned()),
                },
            ],
            multi_select: false,
        }],
    });
    let plan = open(NeedsYouKind::Plan {
        plan: "1. Move the secret into the new table\n2. Revoke the old one\n3. Rotate the webhook"
            .to_owned(),
    });

    source.set_view(
        Topic::Sidebar,
        TopicSnapshot::Sidebar(SidebarView {
            chats: vec![ChatRow {
                id: chat,
                title: "Why is CI slower on Mondays".to_owned(),
                last_activity: at,
                activity: ChatActivity::NeedsYou,
                open_needs_you: 3,
            }],
        }),
    )?;
    source.set_view(
        Topic::Chat(chat),
        TopicSnapshot::Chat(ChatView {
            header: ChatHeader {
                id: chat,
                title: "Why is CI slower on Mondays".to_owned(),
                created_at: at,
            },
            session: Some(ChatSession {
                session,
                state: SessionState::InTurn,
            }),
            config: SessionConfig {
                agent: AgentKind::ClaudeCode,
                model: ModelId("opus-5.5".to_owned()),
                effort: Some(Effort::High),
                mode: PermissionMode::PlanOnly,
            },
            stats: ChatStats {
                context: None,
                turns: 1,
                usage: Usage::default(),
                cost: None,
            },
            needs_you: vec![permission.clone(), question.clone(), plan.clone()],
        }),
    )?;

    let item = |idx: u32, state: ItemState, body: ItemBody| TranscriptItem {
        idx: ItemIdx::new(idx),
        turn: TurnIdx::new(0),
        at,
        state,
        body,
    };
    let streaming = 9;
    let items = vec![
        item(
            0,
            ItemState::Complete,
            ItemBody::User {
                message: simmr_proto::Message::text("Why is CI so much slower on Mondays?"),
                whisper: false,
            },
        ),
        item(
            1,
            ItemState::Complete,
            ItemBody::Assistant {
                text: "The build cache. It expires after 7 days and nothing warms it over the weekend, so the first run on Monday rebuilds everything.\n\n```yaml\ncache:\n  ttl: 7d\n  warm:\n    schedule: null\n```\n\nMondays.".to_owned(),
            },
        ),
        item(
            2,
            ItemState::Complete,
            ItemBody::Thinking {
                text: Some("Two repos, three workflows, forty runs.".to_owned()),
            },
        ),
        item(
            3,
            ItemState::Complete,
            ItemBody::ToolCall(ToolCall {
                tool: ToolKind::Read,
                name: "Read".to_owned(),
                title: "Read ci/cache.yml".to_owned(),
                subject: Some("storefront".to_owned()),
                outcome: Some(ToolOutcome::Ok),
                output: Some(simmr_proto::ToolOutput {
                    text: "cache:\n  driver: registry\n  ttl: 7d\n".to_owned(),
                    truncated: false,
                    full: None,
                }),
            }),
        ),
        item(
            4,
            ItemState::Complete,
            ItemBody::ToolCall(ToolCall {
                tool: ToolKind::Run,
                name: "Bash".to_owned(),
                title: "Check the cache hit rate".to_owned(),
                subject: Some("gh run list --workflow ci".to_owned()),
                outcome: None,
                output: None,
            }),
        ),
        item(5, ItemState::Complete, ItemBody::Marker(Marker::Resumed)),
        item(
            6,
            ItemState::Complete,
            ItemBody::NeedsYou(permission),
        ),
        item(7, ItemState::Complete, ItemBody::NeedsYou(question)),
        item(8, ItemState::Complete, ItemBody::NeedsYou(plan)),
        item(
            streaming,
            ItemState::Streaming,
            ItemBody::Assistant {
                text: "Reading the two cache files now. The Docker layer cache is the slow one: ".to_owned(),
            },
        ),
    ];
    source.set_view(
        Topic::Transcript {
            session,
            tail: TRANSCRIPT_TAIL,
        },
        TopicSnapshot::Transcript(TranscriptView {
            session,
            items,
            more_before: false,
        }),
    )?;
    Ok((chat, session, ItemIdx::new(streaming)))
}

/// Publishes a text delta into the streaming reply every 50 ms: 20 per second.
fn stream_reply(
    handle: tokio::runtime::Handle,
    source: Arc<MemorySource>,
    session: SessionRef,
    item: ItemIdx,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(async move {
        let mut part = 0u32;
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            part += 1;
            let text = format!(
                " Row {part} of the answer: the registry cache is warm but the layer cache is not. "
            );
            let topic = Topic::Transcript {
                session,
                tail: TRANSCRIPT_TAIL,
            };
            if source
                .publish(
                    topic,
                    TopicDelta::Transcript(TranscriptDelta::TextDelta { item, text }),
                )
                .is_err()
            {
                return;
            }
        }
    })
}

/// The daemon's identity in the demo.
fn identity() -> Identity {
    Identity {
        daemon: DaemonId::generate(),
        host_name: "demo".to_owned(),
        app_version: env!("CARGO_PKG_VERSION").to_owned(),
        build: BuildId {
            git_sha: "demo".to_owned(),
            sha256: Sha256Digest::from_bytes([0; 32]),
        },
    }
}
