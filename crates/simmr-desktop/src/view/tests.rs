//! Wiring tests for the chat view: rows, needs-you blocks and the stop control.

use std::sync::Arc;

use gpui_kit::component::ThemeMode;
use gpui_kit::prelude::*;
use gpui_kit::test::TestWindowExt as _;
use gpui_kit::{AnyWindowHandle, Entity, Render, TestAppContext, Window, WindowOptions};
use simmr_proto::{
    Answer, ChatId, ItemBody, ItemIdx, ItemState, NeedsYou, NeedsYouId, NeedsYouKind,
    NeedsYouOwner, NeedsYouRef, NeedsYouState, PermissionDecision, PermissionMode, PlanDecision,
    Question, QuestionAnswer, QuestionOption, Request, SessionRef, SessionState, Timestamp,
    ToolCall, ToolKind, ToolOutcome, ToolOutput, Topic, TopicDelta, TopicSnapshot, TranscriptDelta,
    TranscriptItem, TranscriptView, TurnIdx,
};

use super::*;
use crate::bridge::{CommandOutcome, ConnectionState, DaemonModel};
use crate::models::TRANSCRIPT_TAIL;
use crate::shell::{AppRoute, MainContext};
use crate::testing::{self, RecordingRouter, TestDaemon};

/// A test root holding the chat surface and the context it draws.
struct Harness {
    surface: ChatSurface,
    context: MainContext,
}

impl Render for Harness {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.surface.render(&self.context, window, cx)
    }
}

/// Everything one chat test needs, with the runtime left in the test.
struct Fixture {
    daemon: TestDaemon,
    model: Entity<DaemonModel>,
    chat: ChatId,
    session: SessionRef,
    router: Arc<RecordingRouter>,
    _dir: tempfile::TempDir,
}

fn fixture(
    runtime: &tokio::runtime::Runtime,
    cx: &mut TestAppContext,
    session_state: SessionState,
    items: Vec<TranscriptItem>,
    needs: Vec<NeedsYou>,
) -> Fixture {
    let router = Arc::new(RecordingRouter::default());
    let dir = tempfile::tempdir().expect("a temp dir");
    let daemon = TestDaemon::start_with(runtime, dir.path().join("simmrd.sock"), router.clone());
    let chat = ChatId::generate();
    let session = testing::session();
    let mut view = testing::chat_view(chat, Some(session));
    if let Some(open) = view.session.as_mut() {
        open.state = session_state;
    }
    view.needs_you = needs;
    daemon
        .source
        .set_view(Topic::Chat(chat), TopicSnapshot::Chat(view))
        .expect("the chat view is set");
    daemon
        .source
        .set_view(
            Topic::Transcript {
                session,
                tail: TRANSCRIPT_TAIL,
            },
            TopicSnapshot::Transcript(TranscriptView {
                session,
                items,
                more_before: false,
            }),
        )
        .expect("the transcript view is set");
    let client = daemon.connect(runtime);
    let model = cx.update(|cx| {
        cx.new(|cx| {
            DaemonModel::new(
                runtime.handle().clone(),
                Some(client),
                daemon.socket().to_path_buf(),
                cx,
            )
        })
    });
    model.update(cx, |model, cx| model.select_chat(chat, cx));
    Fixture {
        daemon,
        model,
        chat,
        session,
        router,
        _dir: dir,
    }
}

/// Opens a window on the chat surface for `fixture`'s chat.
fn open(cx: &mut TestAppContext, fixture: &Fixture) -> (AnyWindowHandle, Entity<Harness>) {
    cx.update(|cx| {
        gpui_kit::init(cx);
        simmr_ui::init(cx, ThemeMode::Light).expect("the design system starts");
        super::bind_keys(cx);
    });
    let surface = cx.update(|cx| ChatSurface::new(fixture.model.clone(), cx));
    let context = MainContext {
        route: AppRoute::Chat(fixture.chat),
        connection: ConnectionState::Connected,
        chat: None,
        transcript: None,
    };
    let opening = cx.update(|cx| {
        gpui_kit::open_window(WindowOptions::default(), cx, move |_, cx| {
            cx.new(|_| Harness { surface, context })
        })
    });
    cx.run_until_parked();
    ready(opening).expect("the test window opens")
}

/// Polls a task the executor has already run to completion.
fn ready<T: 'static>(task: gpui_kit::Task<T>) -> T {
    use std::future::Future as _;
    let mut task = std::pin::pin!(task);
    match task
        .as_mut()
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
    {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the task has not finished; run the executor first"),
    }
}

fn state(harness: &Entity<Harness>, cx: &gpui_kit::App) -> Entity<ChatViewState> {
    harness.read_with(cx, |harness, _| harness.surface.state().clone())
}

fn settle_rows(
    runtime: &tokio::runtime::Runtime,
    cx: &mut TestAppContext,
    harness: &Entity<Harness>,
    count: usize,
) {
    testing::settle(runtime, cx, |cx| {
        cx.update(|cx| state(harness, cx).read(cx).rows().len() == count)
    });
}

fn click(cx: &mut TestAppContext, window: AnyWindowHandle, id: impl Into<gpui_kit::ElementId>) {
    cx.update_window(window, |_, window, cx| {
        window.render_frame(cx);
        window.click(id, cx);
    })
    .expect("the window renders");
}

fn render(cx: &mut TestAppContext, window: AnyWindowHandle) {
    cx.update_window(window, |_, window, cx| window.render_frame(cx))
        .expect("the window renders");
}

fn item(idx: u32, body: ItemBody) -> TranscriptItem {
    TranscriptItem {
        idx: ItemIdx::new(idx),
        turn: TurnIdx::new(0),
        at: Timestamp::new(0),
        state: ItemState::Complete,
        body,
    }
}

fn needs_you(kind: NeedsYouKind) -> NeedsYou {
    NeedsYou {
        id: NeedsYouRef::new(simmr_proto::HostId::LOCAL, NeedsYouId::generate()),
        owner: NeedsYouOwner::Chat(ChatId::generate()),
        asker: "implementer".to_owned(),
        raised_at: Timestamp::new(0),
        kind,
        state: NeedsYouState::Open,
    }
}

fn permission() -> NeedsYou {
    needs_you(NeedsYouKind::Permission {
        tool: ToolKind::Run,
        subject: "cargo test".to_owned(),
        reason: Some("it runs the tests".to_owned()),
        host_name: "laptop".to_owned(),
    })
}

fn question() -> NeedsYou {
    needs_you(NeedsYouKind::Question {
        questions: vec![Question {
            header: "Zones".to_owned(),
            text: "Which scheme?".to_owned(),
            options: vec![
                QuestionOption {
                    label: "ISO".to_owned(),
                    description: None,
                },
                QuestionOption {
                    label: "legacy".to_owned(),
                    description: None,
                },
            ],
            multi_select: false,
        }],
    })
}

fn plan() -> NeedsYou {
    needs_you(NeedsYouKind::Plan {
        plan: "1. Rotate the secret\n2. Migrate".to_owned(),
    })
}

fn answered(mut item: NeedsYou, answer: simmr_proto::RecordedAnswer) -> NeedsYou {
    item.state = NeedsYouState::Answered {
        by: simmr_proto::Answerer::Desktop,
        at: Timestamp::new(1),
        answer,
    };
    item
}

#[gpui_kit::test]
fn a_permission_answer_goes_to_the_daemon(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let permission = permission();
    let fixture = fixture(
        &runtime,
        cx,
        SessionState::Ready,
        vec![item(0, ItemBody::NeedsYou(permission.clone()))],
        vec![permission.clone()],
    );
    let (window, harness) = open(cx, &fixture);
    settle_rows(&runtime, cx, &harness, 1);

    click(cx, window, needs_you::control_id(&permission, "allow-once"));
    testing::settle(&runtime, cx, |cx| {
        fixture.model.read_with(cx, |model, _| {
            matches!(model.last_command(), Some(CommandOutcome::Accepted { .. }))
        })
    });

    let requests = fixture.router.requests();
    assert!(
        matches!(
            &requests[..],
            [Request::Answer(answer)]
                if answer.answer == Answer::Permission(PermissionDecision::AllowOnce)
        ),
        "{requests:?}"
    );
}

#[gpui_kit::test]
fn a_refused_answer_stays_answerable(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let permission = permission();
    let fixture = fixture(
        &runtime,
        cx,
        SessionState::Ready,
        vec![item(0, ItemBody::NeedsYou(permission.clone()))],
        vec![permission.clone()],
    );
    fixture.router.refuse_answer(true);
    let (window, harness) = open(cx, &fixture);
    settle_rows(&runtime, cx, &harness, 1);

    click(cx, window, needs_you::control_id(&permission, "allow-once"));
    testing::settle(&runtime, cx, |cx| {
        fixture.model.read_with(cx, |model, _| {
            matches!(model.last_command(), Some(CommandOutcome::Failed { .. }))
        })
    });
    render(cx, window);

    cx.update_window(window, |_, window, _| {
        let line = window
            .find(needs_you::send_line_id(&permission))
            .label()
            .unwrap_or_default()
            .to_owned();
        assert!(line.contains("not implemented"), "{line}");
        assert!(
            window
                .try_find(needs_you::control_id(&permission, "allow-once"))
                .is_some(),
            "the block keeps its buttons after a refusal"
        );
    })
    .expect("the window renders");
}

#[gpui_kit::test]
fn a_question_answer_picks_the_option(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let question = question();
    let fixture = fixture(
        &runtime,
        cx,
        SessionState::Ready,
        vec![item(0, ItemBody::NeedsYou(question.clone()))],
        vec![question.clone()],
    );
    let (window, harness) = open(cx, &fixture);
    settle_rows(&runtime, cx, &harness, 1);

    click(cx, window, needs_you::control_id(&question, "option-0-0"));
    click(
        cx,
        window,
        needs_you::control_id(&question, "answer-question"),
    );
    testing::settle(&runtime, cx, |cx| {
        fixture.model.read_with(cx, |model, _| {
            matches!(model.last_command(), Some(CommandOutcome::Accepted { .. }))
        })
    });

    let requests = fixture.router.requests();
    assert!(
        matches!(
            &requests[..],
            [Request::Answer(answer)]
                if answer.answer == Answer::Question(vec![QuestionAnswer::Choices(vec![0])])
        ),
        "{requests:?}"
    );
}

#[gpui_kit::test]
fn a_plan_is_approved_through_the_daemon(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let plan = plan();
    let fixture = fixture(
        &runtime,
        cx,
        SessionState::Ready,
        vec![item(0, ItemBody::NeedsYou(plan.clone()))],
        vec![plan.clone()],
    );
    let (window, harness) = open(cx, &fixture);
    settle_rows(&runtime, cx, &harness, 1);

    click(cx, window, needs_you::control_id(&plan, "approve-plan"));
    testing::settle(&runtime, cx, |cx| {
        fixture.model.read_with(cx, |model, _| {
            matches!(model.last_command(), Some(CommandOutcome::Accepted { .. }))
        })
    });

    let requests = fixture.router.requests();
    assert!(
        matches!(
            &requests[..],
            [Request::Answer(answer)]
                if answer.answer == Answer::Plan(PlanDecision {
                    approve: true,
                    then_mode: PermissionMode::AskFirst,
                    note: None,
                })
        ),
        "{requests:?}"
    );
}

#[gpui_kit::test]
fn an_answered_block_collapses_to_one_line(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let permission = permission();
    let fixture = fixture(
        &runtime,
        cx,
        SessionState::Ready,
        vec![item(0, ItemBody::NeedsYou(permission.clone()))],
        vec![permission.clone()],
    );
    let (window, harness) = open(cx, &fixture);
    settle_rows(&runtime, cx, &harness, 1);
    render(cx, window);

    let settled = answered(
        permission.clone(),
        simmr_proto::RecordedAnswer::Permission(PermissionDecision::AllowOnce),
    );
    fixture
        .daemon
        .source
        .publish(
            Topic::Transcript {
                session: fixture.session,
                tail: TRANSCRIPT_TAIL,
            },
            TopicDelta::Transcript(TranscriptDelta::ItemUpdated(item(
                0,
                ItemBody::NeedsYou(settled),
            ))),
        )
        .expect("the delta is published");
    testing::settle(&runtime, cx, |cx| {
        cx.update(|cx| {
            state(&harness, cx)
                .read(cx)
                .rows()
                .first()
                .is_some_and(|row| matches!(&row.kind, RowKind::NeedsYou(item) if item.state != NeedsYouState::Open))
        })
    });
    render(cx, window);

    cx.update_window(window, |_, window, _| {
        assert!(
            window
                .try_find(needs_you::control_id(&permission, "allow-once"))
                .is_none(),
            "the buttons are gone"
        );
        let line = window
            .find(needs_you::block_id(&permission))
            .label()
            .unwrap_or_default()
            .to_owned();
        assert!(line.contains("allowed once"), "{line}");
    })
    .expect("the window renders");
}

#[gpui_kit::test]
fn the_stop_control_sends_an_interrupt_and_clears(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let fixture = fixture(&runtime, cx, SessionState::InTurn, Vec::new(), Vec::new());
    let (window, harness) = open(cx, &fixture);
    testing::settle(&runtime, cx, |cx| {
        fixture.model.read_with(cx, |model, cx| {
            model.chat().is_some_and(|chat| chat.read(cx).is_loaded())
        })
    });
    render(cx, window);

    click(cx, window, "stop-turn");
    let command = cx.update(|cx| state(&harness, cx).read(cx).interrupt());
    let command = command.expect("the stop control sent a command");
    let pending = cx.update(|cx| {
        fixture
            .model
            .read(cx)
            .command_outcomes()
            .iter()
            .any(|outcome| {
                outcome.command() == command && matches!(outcome, CommandOutcome::Pending(_))
            })
    });
    assert!(pending, "the interrupt is recorded while pending");

    testing::settle(&runtime, cx, |cx| {
        fixture.model.read_with(cx, |model, _| {
            matches!(model.last_command(), Some(CommandOutcome::Accepted { .. }))
        })
    });
    let requests = fixture.router.requests();
    assert!(
        matches!(
            &requests[..],
            [Request::Interrupt(interrupt)] if interrupt.target == simmr_proto::Target::Chat(fixture.chat)
        ),
        "{requests:?}"
    );
}

#[gpui_kit::test]
fn a_tool_row_shows_bounded_output(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let output = "x".repeat(rows::TOOL_OUTPUT_PREVIEW * 4);
    let call = ToolCall {
        tool: ToolKind::Run,
        name: "Bash".to_owned(),
        title: "Run the tests".to_owned(),
        subject: Some("cargo test".to_owned()),
        outcome: Some(ToolOutcome::Ok),
        output: Some(ToolOutput {
            text: output,
            truncated: true,
            full: None,
        }),
    };
    let fixture = fixture(
        &runtime,
        cx,
        SessionState::Ready,
        vec![item(0, ItemBody::ToolCall(call))],
        Vec::new(),
    );
    let (window, harness) = open(cx, &fixture);
    settle_rows(&runtime, cx, &harness, 1);

    click(cx, window, ("tool-toggle", 0u32));
    render(cx, window);
    cx.update_window(window, |_, window, _| {
        assert!(
            window.try_find(("show-more", 0u32)).is_some(),
            "long output offers more"
        );
    })
    .expect("the window renders");

    click(cx, window, ("show-more", 0u32));
    render(cx, window);
    cx.update_window(window, |_, window, _| {
        assert!(
            window.try_find(("show-more", 0u32)).is_none(),
            "the row stops offering more once it shows the bound"
        );
    })
    .expect("the window renders");
}

#[gpui_kit::test]
fn a_front_drop_keeps_row_identity(cx: &mut TestAppContext) {
    let runtime = testing::runtime();
    let items: Vec<_> = (0..TRANSCRIPT_TAIL)
        .map(|idx| {
            item(
                idx,
                ItemBody::Assistant {
                    text: format!("message {idx}"),
                },
            )
        })
        .collect();
    let fixture = fixture(&runtime, cx, SessionState::Ready, items, Vec::new());
    let (window, harness) = open(cx, &fixture);
    settle_rows(&runtime, cx, &harness, TRANSCRIPT_TAIL as usize);

    // A fresh view one item on: the front row is gone and a new one is last.
    let shifted: Vec<_> = (1..=TRANSCRIPT_TAIL)
        .map(|idx| {
            item(
                idx,
                ItemBody::Assistant {
                    text: format!("message {idx}"),
                },
            )
        })
        .collect();
    fixture
        .daemon
        .source
        .set_view(
            Topic::Transcript {
                session: fixture.session,
                tail: TRANSCRIPT_TAIL,
            },
            TopicSnapshot::Transcript(TranscriptView {
                session: fixture.session,
                items: shifted,
                more_before: true,
            }),
        )
        .expect("the shifted view is set");
    // A failing delta ends the subscription, which reopens with the new view.
    fixture.daemon.source.fail_deltas(true);
    fixture
        .daemon
        .source
        .publish(
            Topic::Transcript {
                session: fixture.session,
                tail: TRANSCRIPT_TAIL,
            },
            TopicDelta::Transcript(TranscriptDelta::ItemAppended(item(
                TRANSCRIPT_TAIL,
                ItemBody::Marker(simmr_proto::Marker::Resumed),
            ))),
        )
        .expect("the delta is published");

    testing::settle(&runtime, cx, |cx| {
        cx.update(|cx| {
            state(&harness, cx)
                .read(cx)
                .rows()
                .first()
                .is_some_and(|row| row.idx.get() == 1)
        })
    });
    render(cx, window);
    let (idx, text) = cx.update(|cx| {
        let state = state(&harness, cx);
        let state = state.read(cx);
        let row = state.rows().first().expect("a first row");
        (row.idx.get(), row.text.to_string())
    });
    assert_eq!(idx, 1);
    assert_eq!(
        text, "message 1",
        "the row kept its own item, not its position"
    );
    let _ = fixture.chat;
}
