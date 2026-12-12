//! Small shared pieces of the components.

use gpui_kit::{FocusHandle, KeyDownEvent, Window};

/// True while a focused control should show its focus ring: it has focus and
/// the last input was the keyboard.
pub(crate) fn focus_visible(focus: &FocusHandle, window: &Window) -> bool {
    focus.is_focused(window) && window.last_input_was_keyboard()
}

/// True for the keys that activate a focused control.
pub(crate) fn is_activation_key(event: &KeyDownEvent) -> bool {
    matches!(event.keystroke.key.as_str(), "enter" | "space")
}
