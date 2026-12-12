//! Round trips of every frame type, and golden bytes for a fixed set of frames.
//!
//! The golden files in `tests/golden/` are hex dumps of whole frames, 32 bytes per line.
//! A change to them is a change to the wire format and needs a version bump. To regenerate
//! them after a deliberate change, run the tests with `SIMMR_BLESS=1` and review the diff.

#![allow(
    clippy::unwrap_used,
    reason = "helpers of this test file panic on failure by design"
)]

use std::path::PathBuf;

use serde::Serialize;
use serde::de::DeserializeOwned;
use simmr_proto::*;
use uuid::Uuid;

fn uuid(n: u128) -> Uuid {
    // Version 7 layout with fixed bits, so samples look like real ids.
    Uuid::from_u128(0x0193_b000_0000_7000_8000_0000_0000_0000 | n)
}

fn chat() -> ChatId {
    ChatId::from_uuid(uuid(1))
}

fn session() -> SessionRef {
    SessionRef::new(HostId::LOCAL, SessionId::from_uuid(uuid(2)))
}

fn needs_you_ref() -> NeedsYouRef {
    NeedsYouRef::new(HostId::LOCAL, NeedsYouId::from_uuid(uuid(3)))
}

fn command(n: u128) -> CommandId {
    CommandId::from_uuid(uuid(0x100 + n))
}

fn build() -> BuildId {
    BuildId {
        git_sha: "a60fa98".to_owned(),
        sha256: Sha256Digest::from_bytes([0x5a; 32]),
    }
}

fn config() -> SessionConfig {
    SessionConfig {
        agent: AgentKind::ClaudeCode,
        model: ModelId("example-model".to_owned()),
        effort: Some(Effort::Medium),
        mode: PermissionMode::AskFirst,
    }
}

fn hello() -> ClientMsg {
    ClientMsg::Hello(Hello {
        proto: ProtoVersion::CURRENT,
        min_proto: ProtoVersion::CURRENT,
        role: ClientRole::Desktop,
        app_version: "0.1.0".to_owned(),
        build: build(),
        auth: ClientAuth::None,
        features: vec![Feature::Browser],
    })
}

fn welcome() -> ServerMsg {
    ServerMsg::Welcome(Welcome {
        proto: ProtoVersion::CURRENT,
        daemon: DaemonId::from_uuid(uuid(9)),
        host_name: "laptop".to_owned(),
        app_version: "0.1.0".to_owned(),
        build: build(),
        role: ClientRole::Desktop,
        grants: vec![],
        now: Timestamp::new(1_765_400_000_000),
        state: DaemonState::Ready,
        features: vec![],
    })
}

fn send_message() -> ClientMsg {
    ClientMsg::Request {
        id: RequestId::new(41),
        body: Request::SendMessage(SendMessage {
            command: command(1),
            chat: chat(),
            message: Message::text("Add a --dry-run flag."),
        }),
    }
}

fn accepted() -> ServerMsg {
    ServerMsg::Response {
        id: RequestId::new(41),
        result: Ok(Reply::Accepted {
            pos: JournalPos::new(1207),
            delivery: Delivery::Applied,
        }),
    }
}

fn permission() -> NeedsYou {
    NeedsYou {
        id: needs_you_ref(),
        owner: NeedsYouOwner::Chat(chat()),
        asker: "Tofu".to_owned(),
        raised_at: Timestamp::new(1_765_400_001_000),
        kind: NeedsYouKind::Permission {
            tool: ToolKind::Run,
            subject: "cargo test".to_owned(),
            reason: Some("Run the tests".to_owned()),
            host_name: "laptop".to_owned(),
        },
        state: NeedsYouState::Open,
    }
}

fn chat_snapshot() -> ServerMsg {
    ServerMsg::Snapshot {
        sub: SubId::new(7),
        seq: 0,
        as_of: JournalPos::new(1200),
        body: Box::new(TopicSnapshot::Chat(ChatView {
            header: ChatHeader {
                id: chat(),
                title: "Dry run flag".to_owned(),
                created_at: Timestamp::new(1_765_399_000_000),
            },
            session: Some(ChatSession {
                session: session(),
                state: SessionState::Waiting,
            }),
            config: config(),
            stats: ChatStats {
                context: Some(ContextUse {
                    used: 18_000,
                    window: 200_000,
                }),
                turns: 3,
                usage: Usage {
                    input: 1200,
                    output: 800,
                    cache_read: 15_000,
                    cache_write: 1000,
                    reasoning: 0,
                },
                cost: Some(UsdMicros::new(41_250)),
            },
            needs_you: vec![permission()],
        })),
    }
}

fn text_delta() -> ServerMsg {
    ServerMsg::Delta {
        sub: SubId::new(8),
        seq: 12,
        as_of: JournalPos::new(1203),
        body: TopicDelta::Transcript(TranscriptDelta::TextDelta {
            item: ItemIdx::new(5),
            text: "Adding the flag".to_owned(),
        }),
    }
}

fn item(idx: u32, body: ItemBody) -> TranscriptItem {
    TranscriptItem {
        idx: ItemIdx::new(idx),
        turn: TurnIdx::new(1),
        at: Timestamp::new(1_765_400_000_500 + i64::from(idx)),
        state: ItemState::Complete,
        body,
    }
}

fn transcript_items() -> Vec<TranscriptItem> {
    vec![
        item(
            0,
            ItemBody::User {
                message: Message::text("hi"),
                whisper: false,
            },
        ),
        item(1, ItemBody::Thinking { text: None }),
        item(
            2,
            ItemBody::Assistant {
                text: "Running the tests.".to_owned(),
            },
        ),
        item(
            3,
            ItemBody::ToolCall(ToolCall {
                tool: ToolKind::Mcp {
                    server: "simmr".to_owned(),
                    tool: "board".to_owned(),
                },
                name: "mcp__simmr__board".to_owned(),
                title: "Read the board".to_owned(),
                subject: None,
                outcome: Some(ToolOutcome::Ok),
                output: Some(ToolOutput {
                    text: "3 tasks".to_owned(),
                    truncated: true,
                    full: Some(BlobRef {
                        hash: Sha256Digest::from_bytes([1; 32]),
                        size: 90_000,
                    }),
                }),
            }),
        ),
        item(4, ItemBody::NeedsYou(permission())),
        item(
            5,
            ItemBody::Marker(Marker::Compacted {
                before: 150_000,
                after: 20_000,
            }),
        ),
        item(6, ItemBody::Marker(Marker::ConfigChanged(config()))),
        item(
            7,
            ItemBody::Error {
                message: "Overloaded".to_owned(),
            },
        ),
    ]
}

/// One value of every client frame and request variant.
fn client_samples() -> Vec<ClientMsg> {
    let target = Target::Chat(chat());
    let requests = vec![
        Request::StartChat(StartChat {
            command: command(2),
            host: HostId::LOCAL,
            config: config(),
            message: Message::text("Hello"),
        }),
        Request::Interrupt(Interrupt {
            command: command(3),
            target,
        }),
        Request::ConfigureSession(ConfigureSession {
            command: command(4),
            target,
            model: None,
            effort: Some(Effort::High),
            mode: Some(PermissionMode::PlanOnly),
        }),
        Request::Compact(Compact {
            command: command(5),
            target,
        }),
        Request::Answer(AnswerItem {
            command: command(6),
            item: needs_you_ref(),
            answer: Answer::Permission(PermissionDecision::Deny { message: None }),
        }),
        Request::Answer(AnswerItem {
            command: command(7),
            item: needs_you_ref(),
            answer: Answer::Question(vec![
                QuestionAnswer::Choices(vec![0, 2]),
                QuestionAnswer::Text("Blue".to_owned()),
            ]),
        }),
        Request::Answer(AnswerItem {
            command: command(8),
            item: needs_you_ref(),
            answer: Answer::Plan(PlanDecision {
                approve: true,
                then_mode: PermissionMode::AcceptEdits,
                note: Some("Keep the old flag".to_owned()),
            }),
        }),
        Request::Answer(AnswerItem {
            command: command(9),
            item: needs_you_ref(),
            answer: Answer::Password {
                secret: SecretString::new("sample".to_owned()),
                scope: SecretScope::RestOfChatOrTask,
            },
        }),
        Request::RenameChat(RenameChat {
            command: command(10),
            chat: chat(),
            title: "VAT rounding".to_owned(),
        }),
        Request::ArchiveChat(ArchiveChat {
            command: command(11),
            chat: chat(),
        }),
        Request::ReadTranscript(TranscriptWindow {
            session: session(),
            before: Some(ItemIdx::new(40)),
            limit: 50,
        }),
        Request::ReadBlob(BlobRead {
            hash: Sha256Digest::from_bytes([1; 32]),
            offset: 0,
            len: BlobRead::MAX_LEN,
        }),
        Request::ClientPresence(ClientPresence {
            focused: true,
            view: Some(View::Chat(chat())),
        }),
        Request::Shutdown(Shutdown { restart: true }),
    ];
    let mcp_hello = match hello() {
        ClientMsg::Hello(hello) => ClientMsg::Hello(Hello {
            role: ClientRole::Mcp,
            auth: ClientAuth::McpToken {
                token: SecretString::new("token".to_owned()),
            },
            features: vec![],
            ..hello
        }),
        other => other,
    };
    let mut samples = vec![
        hello(),
        mcp_hello,
        send_message(),
        ClientMsg::Subscribe {
            sub: SubId::new(8),
            topic: Topic::Transcript {
                session: session(),
                tail: 100,
            },
            resume: Some(Resume::AfterItem(ItemIdx::new(4))),
        },
        ClientMsg::Subscribe {
            sub: SubId::new(1),
            topic: Topic::Sidebar,
            resume: None,
        },
        ClientMsg::Subscribe {
            sub: SubId::new(2),
            topic: Topic::Agents,
            resume: None,
        },
        ClientMsg::Unsubscribe { sub: SubId::new(8) },
        ClientMsg::Ping { nonce: u64::MAX },
    ];
    samples.extend(
        requests
            .into_iter()
            .enumerate()
            .map(|(n, body)| ClientMsg::Request {
                id: RequestId::new(100 + n as u64),
                body,
            }),
    );
    samples
}

/// One value of every server frame, reply, snapshot and delta variant.
fn server_samples() -> Vec<ServerMsg> {
    let agent = AgentEntry {
        host: HostId::LOCAL,
        agent: AgentKind::ClaudeCode,
        status: AgentStatus::Ready {
            version: "2.1.340".to_owned(),
            newer_than_tested: false,
        },
        models: vec![ModelInfo {
            id: ModelId("example-model".to_owned()),
            display_name: "Example model".to_owned(),
            efforts: vec![Effort::Low, Effort::Medium, Effort::High],
            context_window: Some(200_000),
        }],
        modes: vec![PermissionMode::AskFirst, PermissionMode::FullAccess],
    };
    let row = ChatRow {
        id: chat(),
        title: "Dry run flag".to_owned(),
        last_activity: Timestamp::new(1_765_400_000_000),
        activity: ChatActivity::NeedsYou,
        open_needs_you: 1,
    };
    let mut answered = permission();
    answered.state = NeedsYouState::Answered {
        by: Answerer::Phone(DeviceId::from_uuid(uuid(4))),
        at: Timestamp::new(1_765_400_002_000),
        answer: RecordedAnswer::Password {
            scope: SecretScope::ThisCommand,
        },
    };
    let snapshots = vec![
        TopicSnapshot::Sidebar(SidebarView {
            chats: vec![row.clone()],
        }),
        TopicSnapshot::Transcript(TranscriptView {
            session: session(),
            items: transcript_items(),
            more_before: true,
        }),
        TopicSnapshot::Agents(AgentsView {
            agents: vec![
                agent.clone(),
                AgentEntry {
                    status: AgentStatus::TooOld {
                        version: "2.1.300".to_owned(),
                        minimum: "2.1.337".to_owned(),
                    },
                    ..agent.clone()
                },
            ],
        }),
    ];
    let deltas = vec![
        TopicDelta::Sidebar(SidebarDelta::ChatUpserted(row)),
        TopicDelta::Sidebar(SidebarDelta::ChatRemoved(chat())),
        TopicDelta::Chat(ChatDelta::SessionChanged(None)),
        TopicDelta::Chat(ChatDelta::ConfigChanged(config())),
        TopicDelta::Chat(ChatDelta::NeedsYouClosed(answered)),
        TopicDelta::Transcript(TranscriptDelta::ItemAppended(TranscriptItem {
            state: ItemState::Streaming,
            ..item(
                8,
                ItemBody::Assistant {
                    text: String::new(),
                },
            )
        })),
        TopicDelta::Transcript(TranscriptDelta::ThinkingDelta {
            item: ItemIdx::new(1),
            text: None,
            estimated_tokens: Some(312),
        }),
        TopicDelta::Agents(AgentsDelta::AgentUpserted(AgentEntry {
            status: AgentStatus::SignedOut,
            ..agent
        })),
        TopicDelta::Agents(AgentsDelta::AgentRemoved {
            host: HostId::LOCAL,
            agent: AgentKind::Codex,
        }),
    ];
    let replies = vec![
        Ok(Reply::Created {
            id: AnyId::Chat(chat()),
            pos: JournalPos::new(1),
        }),
        Ok(Reply::Transcript(TranscriptPage {
            items: transcript_items(),
            more_before: false,
        })),
        Ok(Reply::Blob(BlobChunk {
            hash: Sha256Digest::from_bytes([1; 32]),
            offset: 0,
            total: 3,
            data: vec![0, 1, 2],
        })),
        Ok(Reply::Accepted {
            pos: JournalPos::new(2),
            delivery: Delivery::PendingHost(HostId::new(1)),
        }),
        Ok(Reply::Done),
        Err(ProtoError::new(ErrorCode::Conflict, "Answered on Pixel 9")),
        Err(ProtoError::from(MessageError::UnsupportedPart {
            index: 1,
            kind: PartKind::Image,
        })),
        Err(ProtoError::new(ErrorCode::Busy, "Too many requests")
            .with_retry(Retry::After { ms: 100 })),
    ];

    let mut samples = vec![
        welcome(),
        ServerMsg::Rejected(Rejected::from(VersionMismatch {
            ours: VersionRange::exactly(ProtoVersion::new(0, 0)),
            theirs: VersionRange::exactly(ProtoVersion::new(0, 1)),
        })),
        accepted(),
        chat_snapshot(),
        text_delta(),
        ServerMsg::SubscriptionEnded {
            sub: SubId::new(7),
            reason: EndReason::Lagging,
        },
        ServerMsg::Notice(Notice::ShuttingDown { restart: false }),
        ServerMsg::Pong { nonce: 3 },
    ];
    samples.extend(
        snapshots
            .into_iter()
            .enumerate()
            .map(|(n, body)| ServerMsg::Snapshot {
                sub: SubId::new(n as u32),
                seq: 0,
                as_of: JournalPos::new(10),
                body: Box::new(body),
            }),
    );
    samples.extend(
        deltas
            .into_iter()
            .enumerate()
            .map(|(n, body)| ServerMsg::Delta {
                sub: SubId::new(1),
                seq: n as u64 + 1,
                as_of: JournalPos::new(11),
                body,
            }),
    );
    samples.extend(
        replies
            .into_iter()
            .enumerate()
            .map(|(n, result)| ServerMsg::Response {
                id: RequestId::new(n as u64),
                result,
            }),
    );
    samples
}

/// Whether a sample carries a secret, which may only be written to binary frames.
fn carries_secret(msg: &ClientMsg) -> bool {
    match msg {
        ClientMsg::Request {
            body: Request::Answer(item),
            ..
        } => item.answer.carries_secret(),
        ClientMsg::Hello(hello) => matches!(hello.auth, ClientAuth::McpToken { .. }),
        _ => false,
    }
}

fn round_trip_frame<T>(msg: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let mut frame = Vec::new();
    encode_frame(msg, &mut frame).unwrap();
    let decoded = decode_frame::<T>(&frame).unwrap().unwrap();
    assert_eq!(&decoded.msg, msg, "MessagePack");
    assert_eq!(decoded.consumed, frame.len());
}

fn round_trip<T>(msg: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    round_trip_frame(msg);
    let json = serde_json::to_string(msg).unwrap();
    assert_eq!(
        &serde_json::from_str::<T>(&json).unwrap(),
        msg,
        "JSON: {json}"
    );
}

#[test]
fn every_client_frame_round_trips() {
    let samples = client_samples();
    assert!(
        samples.iter().any(carries_secret),
        "the samples include a secret"
    );
    for msg in samples {
        if carries_secret(&msg) {
            round_trip_frame(&msg);
            assert!(
                serde_json::to_string(&msg).is_err(),
                "a secret never goes to JSON"
            );
        } else {
            round_trip(&msg);
        }
    }
}

#[test]
fn every_server_frame_round_trips() {
    for msg in server_samples() {
        round_trip(&msg);
    }
}

#[test]
fn frame_kinds_name_the_request_not_its_content() {
    let kinds: Vec<_> = client_samples().iter().map(ClientMsg::kind).collect();
    assert!(kinds.contains(&"Answer"));
    assert!(kinds.iter().all(|kind| !kind.contains("sample")));
    assert_eq!(welcome().kind(), "Welcome");
}

fn golden_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(format!("{name}.hex"))
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::new();
    for line in bytes.chunks(32) {
        for b in line {
            out.push_str(&format!("{b:02x}"));
        }
        out.push('\n');
    }
    out
}

fn from_hex(text: &str) -> Vec<u8> {
    let digits: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    digits
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

/// Compares `bytes` with the checked-in fixture, or writes the fixture under `SIMMR_BLESS=1`.
fn golden_bytes(name: &str, bytes: &[u8]) -> Vec<u8> {
    let path = golden_path(name);
    if std::env::var_os("SIMMR_BLESS").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, to_hex(bytes)).unwrap();
    }
    let text = std::fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!(
            "{}: {err}; run with SIMMR_BLESS=1 to create it",
            path.display()
        )
    });
    let fixture = from_hex(&text);
    assert_eq!(
        to_hex(bytes),
        to_hex(&fixture),
        "{name}: encoding differs from the golden bytes"
    );
    fixture
}

fn golden<T>(name: &str, msg: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let mut frame = Vec::new();
    encode_frame(msg, &mut frame).unwrap();
    let fixture = golden_bytes(name, &frame);
    let decoded = decode_frame::<T>(&fixture).unwrap().unwrap();
    assert_eq!(
        &decoded.msg, msg,
        "{name}: golden bytes decode to a different value"
    );
    assert_eq!(decoded.consumed, fixture.len());
}

#[test]
fn golden_preamble() {
    let fixture = golden_bytes("preamble", &preamble(ProtoVersion::CURRENT.major));
    assert_eq!(
        scan_preamble(&fixture, Noise::Forbidden),
        Ok(PreambleScan::Found {
            major: ProtoVersion::CURRENT.major,
            consumed: PREAMBLE_LEN
        })
    );
}

#[test]
fn golden_hello() {
    golden("hello", &hello());
}

#[test]
fn golden_welcome() {
    golden("welcome", &welcome());
}

#[test]
fn golden_request() {
    golden("request_send_message", &send_message());
}

#[test]
fn golden_response() {
    golden("response_accepted", &accepted());
}

#[test]
fn golden_snapshot() {
    golden("snapshot_chat", &chat_snapshot());
}

#[test]
fn golden_delta() {
    golden("delta_text", &text_delta());
}
