//! The daemon commands the chat view sends: answers and interrupts.

use gpui_kit::Context;
use simmr_proto::{Answer, AnswerItem, CommandId, Interrupt, NeedsYouRef, Request, Target};

use crate::bridge::DaemonModel;

impl DaemonModel {
    /// Answers a needs-you item.
    ///
    /// `command` is the caller's idempotency key: a retry after a failure
    /// sends the same request with the same id, and the daemon applies it once.
    pub fn answer(
        &mut self,
        command: CommandId,
        item: NeedsYouRef,
        answer: Answer,
        cx: &mut Context<Self>,
    ) {
        let request = Request::Answer(AnswerItem {
            command,
            item,
            answer,
        });
        self.send(command, request, cx, |_, _, _| {});
    }

    /// Stops the running turn of the open chat.
    ///
    /// Returns the command id so the view can show it as pending until the
    /// reply arrives. `None` when no chat is open.
    pub fn interrupt(&mut self, cx: &mut Context<Self>) -> Option<CommandId> {
        let chat = self.selected()?;
        let command = CommandId::generate();
        let request = Request::Interrupt(Interrupt {
            command,
            target: Target::Chat(chat),
        });
        self.send(command, request, cx, |_, _, _| {});
        Some(command)
    }
}
