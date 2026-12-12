//! The chat view's state: the transcript rows it draws, the follow policy and
//! the drafts of needs-you answers.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use gpui_kit::component::input::{InputEvent, InputState};
use gpui_kit::component::message_scroller::MessageScrollerState;
use gpui_kit::component::text::TextViewState;
use gpui_kit::prelude::*;
use gpui_kit::{
    App, Context, Entity, FocusHandle, ListAlignment, SharedString, Subscription, Window,
};
use simmr_proto::{
    Answer, ChatId, CommandId, ItemBody, ItemIdx, ItemState, Marker, NeedsYou, NeedsYouKind,
    NeedsYouRef, NeedsYouState, PermissionDecision, PermissionMode, PlanDecision, Question,
    QuestionAnswer, RuleMatcher, ToolCall, ToolKind, ToolOutcome, TranscriptItem,
};

use crate::bridge::DaemonModel;
use crate::models::TranscriptModel;

use super::feed::{Feed, FeedTracker};

/// Whether new content should scroll into view.
///
/// The transcript follows its tail only while the reader is at the bottom; a
/// reader who scrolled up keeps their place and gets a jump-to-latest button.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Follow {
    at_bottom: bool,
}

impl Default for Follow {
    fn default() -> Self {
        Self { at_bottom: true }
    }
}

impl Follow {
    /// Records where the reader is, as the list reports it.
    pub fn observe(&mut self, at_bottom: bool) {
        self.at_bottom = at_bottom;
    }

    /// Whether new content may scroll the list.
    ///
    /// The list itself keeps the reader's place; this decides whether the
    /// view asks it to scroll to the end after a row grew.
    pub fn follows(&self) -> bool {
        self.at_bottom
    }

    /// A chat opens at its bottom.
    pub fn reset(&mut self) {
        self.at_bottom = true;
    }
}

/// What a transcript row is.
#[derive(Clone, Debug)]
pub enum RowKind {
    /// A message from the user.
    User {
        /// Whether it was sent while a turn was running.
        whisper: bool,
    },
    /// Markdown from the agent.
    Assistant,
    /// The agent's reasoning.
    Thinking,
    /// A tool call.
    Tool(ToolCall),
    /// Something waiting on the user.
    NeedsYou(NeedsYou),
    /// A marker between items.
    Marker(Marker),
    /// An error the agent reported.
    Error(SharedString),
}

impl RowKind {
    fn of(body: &ItemBody) -> Self {
        match body {
            ItemBody::User { whisper, .. } => Self::User { whisper: *whisper },
            ItemBody::Assistant { .. } => Self::Assistant,
            ItemBody::Thinking { .. } => Self::Thinking,
            ItemBody::ToolCall(call) => Self::Tool(call.clone()),
            ItemBody::NeedsYou(item) => Self::NeedsYou(item.clone()),
            ItemBody::Marker(marker) => Self::Marker(marker.clone()),
            ItemBody::Error { message } => Self::Error(message.clone().into()),
        }
    }
}

/// Where a streaming row's text goes: the live text view, or a recorder in
/// tests.
trait TextSink {
    /// Parses `text` as appended to what was fed before.
    fn append(&mut self, text: &str, cx: &mut App);
    /// Parses `text` as a replacement of everything fed before.
    fn replace(&mut self, text: &str, cx: &mut App);
}

impl TextSink for Entity<TextViewState> {
    fn append(&mut self, text: &str, cx: &mut App) {
        self.update(cx, |state, cx| state.push_str(text, cx));
    }

    fn replace(&mut self, text: &str, cx: &mut App) {
        self.update(cx, |state, cx| state.set_text(text, cx));
    }
}

/// The streaming text view of one row and what it has been fed.
#[derive(Clone)]
struct LiveText<S: TextSink = Entity<TextViewState>> {
    sink: S,
    tracker: FeedTracker,
}

impl<S: TextSink> LiveText<S> {
    fn new(sink: S, text: &str) -> Self {
        let mut tracker = FeedTracker::default();
        let _ = tracker.next(text);
        Self { sink, tracker }
    }

    /// Parses only what the message gained since the last feed.
    fn feed(&mut self, full: &str, cx: &mut App) {
        match self.tracker.next(full) {
            Feed::Append(text) => self.sink.append(text, cx),
            Feed::Replace(text) => self.sink.replace(text, cx),
            Feed::Nothing => {}
        }
    }
}

impl LiveText<Entity<TextViewState>> {
    /// A live view for a message that starts at `text`.
    fn view(text: &str, cx: &mut App) -> Self {
        let state = cx.new(|cx| TextViewState::markdown(text, cx));
        Self::new(state, text)
    }
}

/// One transcript row as the view keeps it.
///
/// The identity is the item's index, never the list position: the list drops
/// old rows from the front, so position `0` is a different item over time.
#[derive(Clone)]
pub struct RowState {
    /// The item's stable index.
    pub idx: ItemIdx,
    /// The text the row shows.
    pub text: SharedString,
    /// What the row is.
    pub kind: RowKind,
    /// Whether the row's detail is open.
    pub expanded: bool,
    /// Whether a tool row shows all of its output.
    pub output_expanded: bool,
    /// The streaming text view, while the item streams.
    live: Option<LiveText>,
    /// A cheap fingerprint of the item's display state.
    revision: u64,
}

impl RowState {
    fn new(item: TranscriptItem, text: SharedString, cx: &mut App) -> Self {
        let mut row = Self {
            idx: item.idx,
            text,
            kind: RowKind::of(&item.body),
            expanded: false,
            output_expanded: false,
            live: None,
            revision: revision(&item),
        };
        row.start_live(&item, cx);
        row
    }

    fn start_live(&mut self, item: &TranscriptItem, cx: &mut App) {
        if item.state == ItemState::Streaming && matches!(&item.body, ItemBody::Assistant { .. }) {
            self.live = Some(LiveText::view(&self.text, cx));
        }
    }

    fn refresh(&mut self, item: TranscriptItem, text: SharedString, cx: &mut App) {
        self.text = text;
        self.kind = RowKind::of(&item.body);
        self.revision = revision(&item);
        if item.state == ItemState::Streaming && matches!(&item.body, ItemBody::Assistant { .. }) {
            let text = self.text.clone();
            match &mut self.live {
                Some(live) => live.feed(text.as_ref(), cx),
                None => self.live = Some(LiveText::view(text.as_ref(), cx)),
            }
        } else {
            self.live = None;
        }
    }

    /// The streaming text view of this row, while it streams.
    pub fn live_state(&self) -> Option<&Entity<TextViewState>> {
        self.live.as_ref().map(|live| &live.sink)
    }
}

/// A fingerprint of what a row shows beside its text.
///
/// The text alone misses a tool call that finished and a needs-you item that
/// was answered: their text is the same before and after.
fn revision(item: &TranscriptItem) -> u64 {
    let mut hasher = DefaultHasher::new();
    item.idx.get().hash(&mut hasher);
    match &item.body {
        ItemBody::ToolCall(call) => {
            call.title.hash(&mut hasher);
            call.subject.hash(&mut hasher);
            outcome_rank(call.outcome).hash(&mut hasher);
            call.output
                .as_ref()
                .map(|output| (output.text.len(), output.truncated))
                .hash(&mut hasher);
        }
        ItemBody::NeedsYou(needs) => match &needs.state {
            NeedsYouState::Open => 0u8.hash(&mut hasher),
            NeedsYouState::Answered { answer, .. } => format!("{answer:?}").hash(&mut hasher),
            NeedsYouState::Voided { reason } => format!("{reason:?}").hash(&mut hasher),
        },
        ItemBody::Marker(marker) => format!("{marker:?}").hash(&mut hasher),
        ItemBody::Error { message } => message.hash(&mut hasher),
        ItemBody::User { .. } | ItemBody::Assistant { .. } | ItemBody::Thinking { .. } => {}
    }
    hasher.finish()
}

/// A small number per tool outcome, for the fingerprint.
fn outcome_rank(outcome: Option<ToolOutcome>) -> u8 {
    match outcome {
        None => 0,
        Some(ToolOutcome::Ok) => 1,
        Some(ToolOutcome::Error) => 2,
        Some(ToolOutcome::Denied) => 3,
        Some(ToolOutcome::StoppedDuringRun) => 4,
        Some(ToolOutcome::StoppedBeforeRun) => 5,
    }
}

/// Which permission button sent an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermissionChoice {
    /// Allow this one call.
    Once,
    /// Allow this and matching later calls.
    Always,
    /// Refuse the call.
    Deny,
}

/// What the user has picked in one needs-you block.
#[derive(Clone)]
pub struct AnswerDraft {
    /// The item it answers.
    pub item: NeedsYouRef,
    /// The idempotency key: a retry sends the same command again.
    pub command: CommandId,
    /// Chosen option indices, per question.
    pub choices: Vec<Vec<u32>>,
    /// The "other" free-text field of each question, once rendered.
    pub other: Vec<Option<Entity<InputState>>>,
    /// The note a rejected plan carries.
    pub feedback: Option<Entity<InputState>>,
}

impl AnswerDraft {
    /// The permission answer a button sends, from the item's kind.
    pub fn permission(&self, kind: &NeedsYouKind, choice: PermissionChoice) -> Option<Answer> {
        let NeedsYouKind::Permission { tool, subject, .. } = kind else {
            return None;
        };
        let decision = match choice {
            PermissionChoice::Once => PermissionDecision::AllowOnce,
            PermissionChoice::Always => PermissionDecision::AllowAlways {
                matcher: always_matcher(tool, subject),
            },
            PermissionChoice::Deny => PermissionDecision::Deny { message: None },
        };
        Some(Answer::Permission(decision))
    }

    /// The answers to a question item, or `None` until every question has one.
    pub fn question_answers(
        &self,
        questions: &[Question],
        cx: &App,
    ) -> Option<Vec<QuestionAnswer>> {
        let other: Vec<Option<String>> = (0..questions.len())
            .map(|ix| self.other_text(ix, cx))
            .collect();
        self.question_answers_with(questions, &other)
    }

    /// [`Self::question_answers`] with the free text already read.
    pub fn question_answers_with(
        &self,
        questions: &[Question],
        other: &[Option<String>],
    ) -> Option<Vec<QuestionAnswer>> {
        if questions.len() != self.choices.len() {
            return None;
        }
        questions
            .iter()
            .enumerate()
            .map(|(ix, _)| {
                if let Some(text) = other.get(ix).cloned().flatten() {
                    return Some(QuestionAnswer::Text(text));
                }
                let chosen = self.choices.get(ix).cloned().unwrap_or_default();
                (!chosen.is_empty()).then_some(QuestionAnswer::Choices(chosen))
            })
            .collect()
    }

    /// The user's own words for question `ix`, when they typed any.
    fn other_text(&self, ix: usize, cx: &App) -> Option<String> {
        let input = self.other.get(ix)?.as_ref()?;
        let text = input.read(cx).value().trim().to_string();
        (!text.is_empty()).then_some(text)
    }

    /// The decision on a plan.
    ///
    /// Approving continues in Ask-first: the plan's mode is the agent's next
    /// mode, and asking before edits is the one every agent supports.
    pub fn plan(&self, approve: bool, cx: &App) -> Answer {
        let note = self
            .feedback
            .as_ref()
            .map(|input| input.read(cx).value().trim().to_string())
            .filter(|note| !note.is_empty());
        self.plan_with(approve, note)
    }

    /// [`Self::plan`] with the note already read.
    pub fn plan_with(&self, approve: bool, note: Option<String>) -> Answer {
        Answer::Plan(PlanDecision {
            approve,
            then_mode: PermissionMode::AskFirst,
            note,
        })
    }
}

/// The rule an "always allow" answer makes from the request.
///
/// The item carries the tool and its subject, not the agent's own matcher, so
/// a command matches exactly, an edit covers the path it names, and an MCP
/// tool is that one tool of that server.
pub fn always_matcher(tool: &ToolKind, subject: &str) -> RuleMatcher {
    match tool {
        ToolKind::Edit | ToolKind::Write => RuleMatcher::PathUnder(subject.to_owned()),
        ToolKind::Mcp { server, tool } => RuleMatcher::McpTool {
            server: server.clone(),
            tool: tool.clone(),
        },
        _ => RuleMatcher::ExactCommand(subject.to_owned()),
    }
}

/// The chat view's state: rows, follow policy and answer drafts.
///
/// It observes the [`DaemonModel`], so a transcript delta updates the rows
/// once, before the next frame, and the shell only draws what is there.
pub struct ChatViewState {
    daemon: Entity<DaemonModel>,
    chat: Option<ChatId>,
    rows: Vec<RowState>,
    scroller: Entity<MessageScrollerState>,
    follow: Follow,
    drafts: Vec<AnswerDraft>,
    /// The change subscriptions of the drafts' inputs, by item, so typing
    /// re-renders the block and the Answer button knows when it is complete.
    _input_subscriptions: Vec<(NeedsYouRef, Subscription)>,
    interrupt: Option<CommandId>,
    focus_handle: FocusHandle,
    _daemon: Subscription,
}

impl ChatViewState {
    /// State that follows `daemon`, empty until a chat is open.
    pub fn new(daemon: Entity<DaemonModel>, cx: &mut Context<Self>) -> Self {
        let scroller =
            cx.new(|cx| MessageScrollerState::new(0, cx).with_alignment(ListAlignment::Bottom));
        let subscription = cx.observe(&daemon, |state, _, cx| state.sync(cx));
        let mut state = Self {
            daemon,
            chat: None,
            rows: Vec::new(),
            scroller,
            follow: Follow::default(),
            drafts: Vec::new(),
            _input_subscriptions: Vec::new(),
            interrupt: None,
            focus_handle: cx.focus_handle(),
            _daemon: subscription,
        };
        state.sync(cx);
        state
    }

    /// The rows held, oldest first.
    pub fn rows(&self) -> &[RowState] {
        &self.rows
    }

    /// One row, cloned for rendering.
    pub fn row(&self, index: usize) -> Option<RowState> {
        self.rows.get(index).cloned()
    }

    /// The list the rows render through.
    pub fn scroller(&self) -> &Entity<MessageScrollerState> {
        &self.scroller
    }

    /// The follow policy.
    pub fn follow(&self) -> &Follow {
        &self.follow
    }

    /// The handle the transcript focuses, so Escape can stop the turn.
    pub fn focus_handle(&self) -> &FocusHandle {
        &self.focus_handle
    }

    /// The interrupt sent for the open chat, until its reply arrives.
    pub fn interrupt(&self) -> Option<CommandId> {
        self.interrupt
    }

    /// Records the interrupt a stop control sent, or clears it.
    pub fn set_interrupt(&mut self, command: Option<CommandId>) {
        self.interrupt = command;
    }

    /// The answer draft of `item`, while it waits.
    pub fn draft(&self, item: &NeedsYouRef) -> Option<&AnswerDraft> {
        self.drafts.iter().find(|draft| &draft.item == item)
    }

    /// Picks or unpicks an option of a question.
    pub fn toggle_choice(&mut self, item: &NeedsYouRef, question: usize, option: u32, multi: bool) {
        let Some(draft) = self.drafts.iter_mut().find(|draft| &draft.item == item) else {
            return;
        };
        let Some(chosen) = draft.choices.get_mut(question) else {
            return;
        };
        if multi {
            match chosen.iter().position(|chosen| *chosen == option) {
                Some(ix) => {
                    chosen.remove(ix);
                }
                None => chosen.push(option),
            }
        } else if chosen.as_slice() == [option] {
            chosen.clear();
        } else {
            *chosen = vec![option];
        }
    }

    /// Applies `change` to the row at `idx`, if it is still held.
    pub(super) fn update_row(&mut self, idx: ItemIdx, change: impl FnOnce(&mut RowState)) {
        if let Some(row) = self.rows.iter_mut().find(|row| row.idx == idx) {
            change(row);
        }
    }

    /// Creates the "other" fields of a question block, once it is drawn.
    ///
    /// The fields are GPUI text inputs, which need a window, so they are made
    /// on the first render of the block rather than when its item arrives.
    /// Each one is subscribed to, so typing re-renders the block and the
    /// Answer button follows whether the answers are complete.
    pub(super) fn ensure_question_inputs(
        &mut self,
        item: &NeedsYouRef,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(draft) = self.drafts.iter_mut().find(|draft| &draft.item == item) else {
            return;
        };
        for slot in &mut draft.other {
            if slot.is_none() {
                let input = cx.new(|cx| {
                    InputState::new(window, cx).placeholder("or answer in your own words")
                });
                let subscription = cx.subscribe(&input, |_, _, _: &InputEvent, cx| cx.notify());
                self._input_subscriptions.push((draft.item, subscription));
                *slot = Some(input);
            }
        }
    }

    /// Creates a plan block's feedback field, once it is drawn.
    pub(super) fn ensure_plan_input(
        &mut self,
        item: &NeedsYouRef,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(draft) = self.drafts.iter_mut().find(|draft| &draft.item == item) else {
            return;
        };
        if draft.feedback.is_none() {
            let input = cx.new(|cx| InputState::new(window, cx).placeholder("what should change?"));
            let subscription = cx.subscribe(&input, |_, _, _: &InputEvent, cx| cx.notify());
            self._input_subscriptions.push((draft.item, subscription));
            draft.feedback = Some(input);
        }
    }

    /// Applies the daemon's current selection and transcript.
    fn sync(&mut self, cx: &mut Context<Self>) {
        let (chat, transcript) = {
            let daemon = self.daemon.read(cx);
            (daemon.selected(), daemon.transcript().cloned())
        };
        if chat != self.chat {
            self.chat = chat;
            self.rows.clear();
            self.drafts.clear();
            self._input_subscriptions.clear();
            self.interrupt = None;
            self.follow.reset();
            self.scroller
                .update(cx, |scroller, cx| scroller.reset(0, cx));
        }
        if let Some(transcript) = transcript {
            self.sync_rows(&transcript, cx);
        }
        self.sync_drafts();
    }

    /// Rebuilds the rows from the transcript, keeping unchanged rows as they are.
    fn sync_rows(&mut self, transcript: &Entity<TranscriptModel>, cx: &mut Context<Self>) {
        struct Planned {
            idx: ItemIdx,
            text: SharedString,
            changed: Option<TranscriptItem>,
        }

        let old_len = self.rows.len();
        let mut plans = Vec::new();
        {
            let transcript = transcript.read(cx);
            let mut old = 0;
            for row in transcript.rows() {
                while old < self.rows.len() && self.rows[old].idx < row.item.idx {
                    old += 1;
                }
                let kept = self.rows.get(old).is_some_and(|known| {
                    known.idx == row.item.idx
                        && known.text == row.text
                        && known.revision == revision(&row.item)
                });
                plans.push(Planned {
                    idx: row.item.idx,
                    text: row.text.clone(),
                    changed: (!kept).then(|| row.item.clone()),
                });
                if kept {
                    old += 1;
                }
            }
        }

        let mut old = std::mem::take(&mut self.rows).into_iter().peekable();
        let mut rows = Vec::with_capacity(plans.len());
        let mut changed = None;
        let mut old_seen = 0;
        let mut reused = 0;
        let mut first_reused = None;
        let mut last_reused = None;
        for (ix, plan) in plans.into_iter().enumerate() {
            while old.peek().is_some_and(|row| row.idx < plan.idx) {
                old.next();
                old_seen += 1;
            }
            let old_pos = old_seen;
            let row = match (old.next_if(|row| row.idx == plan.idx), plan.changed) {
                (Some(row), None) => {
                    reused += 1;
                    old_seen += 1;
                    first_reused.get_or_insert((ix, old_pos));
                    last_reused = Some((ix, old_pos));
                    row
                }
                (Some(mut row), Some(item)) => {
                    reused += 1;
                    old_seen += 1;
                    first_reused.get_or_insert((ix, old_pos));
                    last_reused = Some((ix, old_pos));
                    row.refresh(item, plan.text, cx);
                    changed = span(changed, ix);
                    row
                }
                (None, Some(item)) => {
                    changed = span(changed, ix);
                    RowState::new(item, plan.text, cx)
                }
                (None, None) => {
                    // A plan row is either a kept old row or carries its item.
                    debug_assert!(false, "a planned row is either kept or changed");
                    continue;
                }
            };
            rows.push(row);
        }
        self.rows = rows;

        let new_len = self.rows.len();
        let block = first_reused.zip(last_reused).filter(|(first, last)| {
            // The kept rows must be one block in both lists, or there is no
            // single splice that keeps the reader's anchor.
            last.0 - first.0 + 1 == reused && last.1 - first.1 + 1 == reused
        });
        self.scroller.update(cx, |scroller, cx| {
            let Some(((first_new, first_old), (last_new, last_old))) = block else {
                scroller.reset(new_len, cx);
                return;
            };
            let before_old = first_old;
            let before_new = first_new;
            let after_old = old_len.saturating_sub(last_old + 1);
            let after_new = new_len.saturating_sub(last_new + 1);
            let structural = before_old + before_new + after_old + after_new > 0;
            if before_old > 0 || before_new > 0 {
                let _ = scroller.splice(0..before_old, before_new, cx);
            }
            if after_old > 0 || after_new > 0 {
                let start = before_new + reused;
                let _ = scroller.splice(start..start + after_old, after_new, cx);
            }
            if !structural && let Some((first, last)) = changed {
                let _ = scroller.remeasure_items(first..last + 1, cx);
            }
        });
        let at_bottom = self.scroller.read(cx).is_following_tail();
        self.follow.observe(at_bottom);
        if (new_len != old_len || changed.is_some()) && self.follow.follows() {
            self.scroller
                .update(cx, |scroller, cx| scroller.scroll_to_end(cx));
        }
    }

    /// Keeps one draft per open needs-you item, and drops the rest.
    fn sync_drafts(&mut self) {
        let open: Vec<NeedsYou> = self
            .rows
            .iter()
            .filter_map(|row| match &row.kind {
                RowKind::NeedsYou(item) if matches!(item.state, NeedsYouState::Open) => {
                    Some(item.clone())
                }
                _ => None,
            })
            .collect();
        self.drafts
            .retain(|draft| open.iter().any(|item| item.id == draft.item));
        // The inputs of a settled item have no draft left to update.
        self._input_subscriptions
            .retain(|(item, _)| self.drafts.iter().any(|draft| draft.item == *item));
        for item in open {
            if self.drafts.iter().any(|draft| draft.item == item.id) {
                continue;
            }
            let questions = match &item.kind {
                NeedsYouKind::Question { questions } => questions.len(),
                _ => 0,
            };
            self.drafts.push(AnswerDraft {
                item: item.id,
                command: CommandId::generate(),
                choices: vec![Vec::new(); questions],
                other: vec![None; questions],
                feedback: None,
            });
        }
    }
}

/// Grows a changed range to include `ix`.
fn span(range: Option<(usize, usize)>, ix: usize) -> Option<(usize, usize)> {
    Some(match range {
        Some((first, last)) => (first.min(ix), last.max(ix)),
        None => (ix, ix),
    })
}

#[cfg(test)]
mod tests {
    use gpui_kit::TestAppContext;
    use simmr_proto::QuestionOption;

    use super::*;

    /// A text sink that keeps what it was handed, to count appends and
    /// replacements.
    #[derive(Default)]
    struct Recording {
        appends: Vec<String>,
        replaces: Vec<String>,
    }

    impl TextSink for Recording {
        fn append(&mut self, text: &str, _cx: &mut App) {
            self.appends.push(text.to_owned());
        }

        fn replace(&mut self, text: &str, _cx: &mut App) {
            self.replaces.push(text.to_owned());
        }
    }

    #[gpui_kit::test]
    fn a_delta_stream_reaches_the_live_view_as_appends(cx: &mut TestAppContext) {
        let stream = [
            "the cache ",
            "expires after 7 days ",
            "and nothing warms it.",
        ];
        let mut live = LiveText::new(Recording::default(), "");
        let mut full = String::new();
        for delta in stream {
            full.push_str(delta);
            cx.update(|cx| live.feed(&full, cx));
        }
        assert_eq!(
            live.sink.appends, stream,
            "only the new suffix reaches the parser"
        );
        assert!(
            live.sink.replaces.is_empty(),
            "no delta reparsed the whole message"
        );
    }

    fn question(multi_select: bool) -> Question {
        Question {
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
            multi_select,
        }
    }

    #[test]
    fn following_stops_when_the_reader_scrolls_up_and_resets_on_a_new_chat() {
        let mut follow = Follow::default();
        assert!(follow.follows());

        follow.observe(false);
        assert!(
            !follow.follows(),
            "a reader above the tail keeps their place"
        );

        follow.reset();
        assert!(follow.follows(), "a newly opened chat starts at its bottom");
    }

    #[test]
    fn permission_answers_carry_the_decision_and_a_matching_rule() {
        let draft = AnswerDraft {
            item: simmr_proto::NeedsYouRef::new(
                simmr_proto::HostId::LOCAL,
                simmr_proto::NeedsYouId::generate(),
            ),
            command: CommandId::generate(),
            choices: Vec::new(),
            other: Vec::new(),
            feedback: None,
        };
        let kind = NeedsYouKind::Permission {
            tool: ToolKind::Run,
            subject: "cargo test".to_owned(),
            reason: None,
            host_name: "laptop".to_owned(),
        };
        assert_eq!(
            draft.permission(&kind, PermissionChoice::Once),
            Some(Answer::Permission(PermissionDecision::AllowOnce))
        );
        assert_eq!(
            draft.permission(&kind, PermissionChoice::Always),
            Some(Answer::Permission(PermissionDecision::AllowAlways {
                matcher: RuleMatcher::ExactCommand("cargo test".to_owned())
            }))
        );
        assert_eq!(
            draft.permission(&kind, PermissionChoice::Deny),
            Some(Answer::Permission(PermissionDecision::Deny {
                message: None
            }))
        );
        assert_eq!(
            always_matcher(&ToolKind::Write, "/src/main.rs"),
            RuleMatcher::PathUnder("/src/main.rs".to_owned())
        );
        assert_eq!(
            always_matcher(
                &ToolKind::Mcp {
                    server: "github".to_owned(),
                    tool: "search".to_owned()
                },
                "github_search"
            ),
            RuleMatcher::McpTool {
                server: "github".to_owned(),
                tool: "search".to_owned()
            }
        );
    }

    #[test]
    fn question_answers_take_choices_or_free_text() {
        let mut draft = AnswerDraft {
            item: simmr_proto::NeedsYouRef::new(
                simmr_proto::HostId::LOCAL,
                simmr_proto::NeedsYouId::generate(),
            ),
            command: CommandId::generate(),
            choices: vec![Vec::new()],
            other: vec![None],
            feedback: None,
        };
        let questions = [question(true)];
        assert_eq!(draft.question_answers_with(&questions, &[None]), None);

        draft.choices[0] = vec![0, 1];
        assert_eq!(
            draft.question_answers_with(&questions, &[None]),
            Some(vec![QuestionAnswer::Choices(vec![0, 1])])
        );
        // The user's own words win over the listed options.
        assert_eq!(
            draft.question_answers_with(&questions, &[Some("both".to_owned())]),
            Some(vec![QuestionAnswer::Text("both".to_owned())])
        );
    }

    #[test]
    fn a_plan_decision_keeps_the_note_and_asks_first() {
        let draft = AnswerDraft {
            item: simmr_proto::NeedsYouRef::new(
                simmr_proto::HostId::LOCAL,
                simmr_proto::NeedsYouId::generate(),
            ),
            command: CommandId::generate(),
            choices: Vec::new(),
            other: Vec::new(),
            feedback: None,
        };
        assert_eq!(
            draft.plan_with(true, None),
            Answer::Plan(PlanDecision {
                approve: true,
                then_mode: PermissionMode::AskFirst,
                note: None,
            })
        );
        assert_eq!(
            draft.plan_with(false, Some("smaller steps".to_owned())),
            Answer::Plan(PlanDecision {
                approve: false,
                then_mode: PermissionMode::AskFirst,
                note: Some("smaller steps".to_owned()),
            })
        );
    }
}
