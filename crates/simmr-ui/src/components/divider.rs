//! Divider: a hairline rule between groups.

use gpui_kit::component::separator::Separator;
use gpui_kit::{App, IntoElement, RenderOnce, SharedString, Window};

/// A horizontal or vertical rule in the design system's hairline colour.
#[derive(gpui_kit::IntoElement)]
pub struct Divider {
    inner: Separator,
}

impl Divider {
    /// A horizontal rule.
    pub fn horizontal() -> Self {
        Self {
            inner: Separator::horizontal(),
        }
    }

    /// A vertical rule, for a toolbar.
    pub fn vertical() -> Self {
        Self {
            inner: Separator::vertical(),
        }
    }

    /// A dashed rule.
    pub fn dashed(mut self) -> Self {
        self.inner = self.inner.dashed();
        self
    }

    /// A short label inside the rule.
    pub fn label(mut self, label: impl Into<SharedString>) -> Self {
        self.inner = self.inner.label(label);
        self
    }
}

impl RenderOnce for Divider {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        self.inner.render(window, cx)
    }
}
