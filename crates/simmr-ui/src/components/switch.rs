//! Switch: a controlled on/off control.

use gpui_kit::component::switch::Switch as KitSwitch;
use gpui_kit::component::text::Text;
use gpui_kit::{App, ElementId, IntoElement, RenderOnce, SharedString, Window};

/// A switch whose checked value the owner keeps.
///
/// The owner writes the requested value and calls `cx.notify()`:
///
/// ```no_run
/// use simmr_ui::components::Switch;
///
/// Switch::new("stream-fade")
///     .checked(true)
///     .label("fade")
///     .on_change(|_checked, _window, _cx| {
///         // Write the value into your own state, then notify the view.
///     });
/// ```
#[derive(gpui_kit::IntoElement)]
pub struct Switch {
    inner: KitSwitch,
}

impl Switch {
    /// An unchecked switch at the smallest size GPUI Kit offers.
    ///
    /// The boards draw 30x18 with a 14px thumb. GPUI Kit fixes its track and
    /// thumb per size (28x16 with a 12px thumb at the small size, 36x20 with 16
    /// at medium), and its public API does not take custom dimensions, so the
    /// small size is the closest match.
    pub fn new(id: impl Into<ElementId>) -> Self {
        use gpui_kit::component::Sizable as _;
        Self {
            inner: KitSwitch::new(id).small(),
        }
    }

    /// Sets the shown value.
    pub fn checked(mut self, checked: bool) -> Self {
        self.inner = self.inner.checked(checked);
        self
    }

    /// A visible label beside the track.
    pub fn label(mut self, label: impl Into<Text>) -> Self {
        self.inner = self.inner.label(label);
        self
    }

    /// The announced name when the switch has no visible label.
    pub fn accessibility_label(mut self, label: impl Into<SharedString>) -> Self {
        self.inner = self.inner.accessibility_label(label);
        self
    }

    /// Dims the switch and refuses changes.
    pub fn disabled(mut self) -> Self {
        use gpui_kit::component::Disableable as _;
        self.inner = self.inner.disabled(true);
        self
    }

    /// Receives the requested value from a click or a key.
    pub fn on_change(mut self, handler: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.inner = self.inner.on_change(handler);
        self
    }
}

impl RenderOnce for Switch {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        self.inner.render(window, cx)
    }
}
