//! The Tofu element: draws one frame of Tofu and keeps its animation going.
//!
//! The element is stateless between frames except for one value GPUI keeps for
//! it: when its animation started. Painting asks the window for the next frame
//! only while motion is on, which is what stops the animation when Tofu leaves
//! the window or reduced motion is set.

use std::rc::Rc;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use gpui_kit::component::ActiveTheme as _;
use gpui_kit::{
    App, Bounds, Element, ElementId, GlobalElementId, InspectorElementId, LayoutId, LineCap,
    PathBuilder, PathStyle, Pixels, Point, Rgba, StrokeOptions, Style, Window, point, px, size,
};

use super::frame::{TofuFrame, TofuState};
use super::geometry::{
    BODY_PIVOT, BOX_HEIGHT, BOX_MIN, BOX_WIDTH, DOT_RADIUS, DOTS, EYE_FILLS, EYES, Ellipse,
    FACE_STROKE, FRONT, IDLE_MOUTH, LEFT_RING, Line, RIGHT_RING, RING_STROKE, SHADOW, SIDE,
    THINKING_MOUTH, TOP,
};

/// A time source for Tofu's motion: seconds since any fixed point.
type Clock = Rc<dyn Fn() -> Duration>;

/// The circle-to-cubic constant: a quarter circle's control points sit this
/// fraction of the radius in from its ends.
const KAPPA: f32 = 0.552_284_8;

/// The element state GPUI keeps across frames: which expression the loop
/// belongs to and when it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AnimationStart {
    state: TofuState,
    started_at: Duration,
}

impl AnimationStart {
    /// The start to use for this paint.
    ///
    /// The loop restarts when the expression changes, so a new state always
    /// begins at its first frame instead of jumping into the middle of it.
    fn for_state(self, state: TofuState, now: Duration) -> Self {
        if self.state == state {
            self
        } else {
            Self {
                state,
                started_at: now,
            }
        }
    }
}

/// Tofu, the assistant's face, drawn with GPUI paths and motion from one clock.
///
/// The element animates only while it is on screen: each paint with motion on
/// requests the next frame, and a paint that does not happen requests nothing.
/// With reduced motion it draws a single still frame and schedules no frames.
///
/// It is `size` wide and `size * 153 / 118` tall: about 44px at the 34px
/// default. The body sits toward the bottom of that box, leaving room above
/// for the thinking dots and later states.
///
/// ```no_run
/// use gpui_kit::px;
/// use simmr_ui::tofu::{Tofu, TofuState};
///
/// let tofu = Tofu::new("tofu").size(px(48.)).state(TofuState::Thinking);
/// ```
pub struct Tofu {
    id: ElementId,
    size: Pixels,
    state: TofuState,
    reduced_motion: Option<bool>,
    clock: Clock,
}

impl Tofu {
    /// Tofu at 34px, idle, under `id`.
    ///
    /// The id must be unique among its siblings: it is what keeps the
    /// animation's start time across frames.
    pub fn new(id: impl Into<ElementId>) -> Self {
        Self {
            id: id.into(),
            size: px(34.),
            state: TofuState::Idle,
            reduced_motion: None,
            clock: system_clock(),
        }
    }

    /// The width of the drawing box. The height follows the drawing's aspect.
    pub fn size(mut self, size: Pixels) -> Self {
        self.size = size;
        self
    }

    /// The expression to draw.
    pub fn state(mut self, state: TofuState) -> Self {
        self.state = state;
        self
    }

    /// Forces reduced motion on or off instead of reading the application's
    /// setting ([`App::reduce_motion`]).
    pub fn reduced_motion(mut self, reduced: bool) -> Self {
        self.reduced_motion = Some(reduced);
        self
    }

    /// Replaces the clock, for tests and previews that need a pinned time.
    pub fn clock(mut self, clock: impl Fn() -> Duration + 'static) -> Self {
        self.clock = Rc::new(clock);
        self
    }
}

impl Element for Tofu {
    type RequestLayoutState = TofuFrame;
    type PrepaintState = ();

    fn id(&self) -> Option<ElementId> {
        Some(self.id.clone())
    }

    fn source_location(&self) -> Option<&'static std::panic::Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        global_id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, TofuFrame) {
        let reduced = self.reduced_motion.unwrap_or_else(|| cx.reduce_motion());
        let now = (self.clock)();
        let frame = match global_id {
            Some(global_id) => {
                window.with_element_state(global_id, |start: Option<AnimationStart>, _window| {
                    let start = start
                        .unwrap_or(AnimationStart {
                            state: self.state,
                            started_at: now,
                        })
                        .for_state(self.state, now);
                    let elapsed = now.saturating_sub(start.started_at);
                    (TofuFrame::at(self.state, elapsed, reduced), start)
                })
            }
            None => TofuFrame::still(self.state),
        };
        if !reduced {
            window.request_animation_frame();
        }
        let height = self.size * (BOX_HEIGHT / BOX_WIDTH);
        let style = Style {
            size: size(self.size.into(), height.into()),
            ..Style::default()
        };
        (window.request_layout(style, [], cx), frame)
    }

    fn prepaint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        _bounds: Bounds<Pixels>,
        _request_layout: &mut TofuFrame,
        _window: &mut Window,
        _cx: &mut App,
    ) {
    }

    fn paint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        bounds: Bounds<Pixels>,
        frame: &mut TofuFrame,
        _prepaint: &mut (),
        window: &mut Window,
        cx: &mut App,
    ) {
        paint_frame(bounds, *frame, window, cx);
    }

    fn a11y_role(&self) -> Option<gpui_kit::accesskit::Role> {
        Some(gpui_kit::accesskit::Role::Image)
    }

    fn write_a11y_info(&self, node: &mut gpui_kit::accesskit::Node) {
        node.set_label(format!("Tofu, {}", self.state.name()));
    }
}

/// The clock element users get: monotonic, shared across rebuilds of the
/// element so the start time kept by GPUI stays comparable.
fn system_clock() -> Clock {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let epoch = *EPOCH.get_or_init(Instant::now);
    Rc::new(move || epoch.elapsed())
}

/// Draws one frame of Tofu into `bounds`.
fn paint_frame(bounds: Bounds<Pixels>, frame: TofuFrame, window: &mut Window, cx: &App) {
    let palette = crate::theme::palette(cx);
    let dark = cx.theme().mode.is_dark();
    let painter = Painter::new(bounds, frame);
    let still = painter.still();

    still.ellipse(window, SHADOW, palette.tofu_shadow, None);
    painter.polygon(window, &TOP, palette.tofu_top);
    painter.polygon(window, &SIDE, palette.tofu_side);
    painter.rounded_rect(window, FRONT, palette.tofu_body);
    painter.ellipse(window, LEFT_RING, palette.scallion, Some(RING_STROKE));
    painter.ellipse(window, RIGHT_RING, palette.scallion_2, Some(RING_STROKE));
    painter.lines(window, &EYES, FACE_STROKE, palette.tofu_ink);
    for eye in EYE_FILLS {
        painter.eye_fill(window, eye, palette.tofu_ink);
    }
    let mouth = match frame.state {
        TofuState::Idle => IDLE_MOUTH,
        TofuState::Thinking => THINKING_MOUTH,
    };
    painter.lines(window, &[mouth], FACE_STROKE, palette.tofu_ink);
    if frame.state == TofuState::Thinking {
        // As in the design, the dots are ink on light and near-white on dark.
        let ink = if dark { palette.ink } else { palette.tofu_ink };
        for (center, offset) in DOTS.into_iter().zip(frame.dots) {
            still.ellipse(
                window,
                Ellipse {
                    center: (center.0, center.1 + offset),
                    radii: (DOT_RADIUS, DOT_RADIUS),
                },
                ink,
                None,
            );
        }
    }
}

/// Maps drawing units into the element's bounds, with the body's motion.
#[derive(Clone, Copy)]
struct Painter {
    origin: Point<Pixels>,
    scale: f32,
    offset: (f32, f32),
    tilt: f32,
    blink: f32,
    glance: f32,
}

impl Painter {
    /// The mapping for `bounds` and one frame's motion.
    fn new(bounds: Bounds<Pixels>, frame: TofuFrame) -> Self {
        let scale = bounds.size.width.as_f32() / BOX_WIDTH;
        Self {
            origin: bounds.origin + point(px(-BOX_MIN.0 * scale), px(-BOX_MIN.1 * scale)),
            scale,
            offset: (0.0, frame.bob),
            tilt: frame.tilt,
            blink: frame.blink,
            glance: frame.glance,
        }
    }

    /// The same placement with no motion, for parts that sit still.
    fn still(self) -> Self {
        Self {
            offset: (0.0, 0.0),
            tilt: 0.0,
            blink: 1.0,
            glance: 0.0,
            ..self
        }
    }

    /// A point of the body, after its bob and tilt.
    fn body(&self, p: (f32, f32)) -> Point<Pixels> {
        let (dx, dy) = (p.0 - BODY_PIVOT.0, p.1 - BODY_PIVOT.1);
        let (sin, cos) = self.tilt.to_radians().sin_cos();
        self.plain((
            BODY_PIVOT.0 + dx * cos - dy * sin + self.offset.0,
            BODY_PIVOT.1 + dx * sin + dy * cos + self.offset.1,
        ))
    }

    /// A point with no motion.
    fn plain(&self, p: (f32, f32)) -> Point<Pixels> {
        self.origin + point(px(p.0 * self.scale), px(p.1 * self.scale))
    }

    /// A point of a filled eye: glanced sideways and squashed around `top`.
    fn eye(&self, p: (f32, f32), top: f32) -> Point<Pixels> {
        self.body((p.0 + self.glance, top + (p.1 - top) * self.blink))
    }

    /// Drawing units to pixels.
    fn length(&self, units: f32) -> Pixels {
        px(units * self.scale)
    }

    /// Paints a built path. The commands are static constants, so a build
    /// error would be a bug in the geometry, not something to recover from.
    fn paint(&self, window: &mut Window, path: PathBuilder, color: Rgba) {
        if let Ok(path) = path.build() {
            window.paint_path(path, color);
        }
    }

    fn polygon(&self, window: &mut Window, points: &[(f32, f32)], color: Rgba) {
        let mapped: Vec<Point<Pixels>> = points.iter().map(|p| self.body(*p)).collect();
        let mut path = PathBuilder::fill();
        path.add_polygon(&mapped, true);
        self.paint(window, path, color);
    }

    fn rounded_rect(&self, window: &mut Window, rect: super::geometry::Rect, color: Rgba) {
        let r = rect.radius.min(rect.width / 2.0).min(rect.height / 2.0);
        let (x0, y0) = (rect.x, rect.y);
        let (x1, y1) = (rect.x + rect.width, rect.y + rect.height);
        let [top_right, bottom_right, bottom_left, top_left] = corner_curves(rect);
        let mut path = PathBuilder::fill();
        path.move_to(self.body(top_left.0));
        path.line_to(self.body((x1 - r, y0)));
        self.corner(&mut path, top_right);
        path.line_to(self.body((x1, y1 - r)));
        self.corner(&mut path, bottom_right);
        path.line_to(self.body((x0 + r, y1)));
        self.corner(&mut path, bottom_left);
        path.line_to(self.body((x0, y0 + r)));
        self.corner(&mut path, top_left);
        path.close();
        self.paint(window, path, color);
    }

    /// Adds one corner curve to `path`.
    fn corner(&self, path: &mut PathBuilder, corner: Corner) {
        path.cubic_bezier_to(
            self.body(corner.0),
            self.body(corner.1),
            self.body(corner.2),
        );
    }

    fn ellipse(&self, window: &mut Window, ellipse: Ellipse, color: Rgba, stroke: Option<f32>) {
        let (cx, cy) = ellipse.center;
        let (rx, ry) = ellipse.radii;
        let (kx, ky) = (rx * KAPPA, ry * KAPPA);
        let mut path = match stroke {
            Some(width) => self.stroke(width),
            None => PathBuilder::fill(),
        };
        path.move_to(self.body((cx - rx, cy)));
        path.cubic_bezier_to(
            self.body((cx, cy + ry)),
            self.body((cx - rx, cy + ky)),
            self.body((cx - kx, cy + ry)),
        );
        path.cubic_bezier_to(
            self.body((cx + rx, cy)),
            self.body((cx + kx, cy + ry)),
            self.body((cx + rx, cy + ky)),
        );
        path.cubic_bezier_to(
            self.body((cx, cy - ry)),
            self.body((cx + rx, cy - ky)),
            self.body((cx + kx, cy - ry)),
        );
        path.cubic_bezier_to(
            self.body((cx - rx, cy)),
            self.body((cx - kx, cy - ry)),
            self.body((cx - rx, cy - ky)),
        );
        path.close();
        self.paint(window, path, color);
    }

    fn lines(&self, window: &mut Window, lines: &[Line], width: f32, color: Rgba) {
        let mut path = self.stroke(width);
        for line in lines {
            path.move_to(self.body(line.from));
            path.line_to(self.body(line.to));
        }
        self.paint(window, path, color);
    }

    fn eye_fill(&self, window: &mut Window, eye: (f32, f32, f32), color: Rgba) {
        let (cx, top, radius) = eye;
        let mut path = PathBuilder::fill();
        path.move_to(self.eye((cx - radius, top), top));
        path.cubic_bezier_to(
            self.eye((cx + radius, top), top),
            self.eye((cx - radius, top + radius * 4.0 / 3.0), top),
            self.eye((cx + radius, top + radius * 4.0 / 3.0), top),
        );
        path.close();
        self.paint(window, path, color);
    }

    /// A stroke builder with round ends, like the design's `stroke-linecap`.
    fn stroke(&self, width: f32) -> PathBuilder {
        PathBuilder::fill().with_style(PathStyle::Stroke(StrokeOptions {
            line_width: self.length(width).as_f32(),
            line_cap: LineCap::Round,
            ..StrokeOptions::default()
        }))
    }
}

/// One cubic of a rounded corner: the point it ends at, then its two
/// controls, in drawing units.
type Corner = ((f32, f32), (f32, f32), (f32, f32));

/// The four corner curves of `rect`, clockwise from the top right.
///
/// Each entry starts where the previous one ends, so a rounded rectangle is
/// the four straight edges between these curves.
fn corner_curves(rect: super::geometry::Rect) -> [Corner; 4] {
    let r = rect.radius.min(rect.width / 2.0).min(rect.height / 2.0);
    let k = r * KAPPA;
    let (x0, y0) = (rect.x, rect.y);
    let (x1, y1) = (rect.x + rect.width, rect.y + rect.height);
    [
        // Top right: leaves the top edge, arrives on the right edge.
        ((x1, y0 + r), (x1 - r + k, y0), (x1, y0 + r - k)),
        // Bottom right: leaves the right edge, arrives on the bottom edge.
        ((x1 - r, y1), (x1, y1 - r + k), (x1 - r + k, y1)),
        // Bottom left: leaves the bottom edge, arrives on the left edge.
        ((x0, y1 - r), (x0 + r - k, y1), (x0, y1 - r + k)),
        // Top left: leaves the left edge, arrives on the top edge.
        ((x0 + r, y0), (x0, y0 + r - k), (x0 + r - k, y0)),
    ]
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;
    use std::time::Duration;

    use gpui_kit::component::ThemeMode;
    use gpui_kit::test::TestWindowExt as _;
    use gpui_kit::{
        AnyElement, AnyWindowHandle, App, Context, IntoElement, Render, TestAppContext, Window,
        WindowOptions, div, prelude::*, px,
    };

    use super::{AnimationStart, FRONT, Tofu, corner_curves};
    use crate::tofu::TofuState;

    /// A view that rebuilds its element every frame, so a test can take parts
    /// in and out between paints.
    struct Probe {
        build: Rc<dyn Fn() -> AnyElement>,
    }

    impl Render for Probe {
        fn render(
            &mut self,
            _window: &mut Window,
            _cx: &mut Context<'_, Self>,
        ) -> impl IntoElement {
            (self.build)()
        }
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

    /// Starts the design system in light mode and opens a window on `build`.
    fn open(cx: &mut TestAppContext, build: impl Fn() -> AnyElement + 'static) -> AnyWindowHandle {
        cx.update(|cx| {
            gpui_kit::init(cx);
            crate::init(cx, ThemeMode::Light).expect("the design system starts");
        });
        let build = Rc::new(build);
        let opening = cx.update(|cx| {
            gpui_kit::open_window(WindowOptions::default(), cx, move |_, cx| {
                cx.new(|_| Probe { build })
            })
        });
        cx.run_until_parked();
        ready(opening).expect("the test window opens").0
    }

    /// Runs the frame callbacks waiting for the window without painting,
    /// bounded so a callback that re-arms itself is caught by an assertion
    /// instead of looping forever.
    fn settle(window: &mut Window, cx: &mut App) {
        for _ in 0..8 {
            if window.simulate_next_frame(cx) == 0 {
                break;
            }
        }
    }

    #[gpui_kit::test]
    fn motion_requests_frames_and_reduced_motion_requests_none(cx: &mut TestAppContext) {
        let window = open(cx, || Tofu::new("tofu").size(px(48.)).into_any_element());

        cx.update_window(window, |_, window, cx| {
            settle(window, cx);
            window.render_frame(cx);
            assert_eq!(
                window.simulate_next_frame(cx),
                1,
                "motion asks for the next frame"
            );
        })
        .expect("the window renders");

        cx.update(|cx: &mut App| cx.set_reduce_motion(true));
        cx.update_window(window, |_, window, cx| {
            settle(window, cx);
            window.render_frame(cx);
            assert_eq!(
                window.simulate_next_frame(cx),
                0,
                "reduced motion asks for no frame"
            );
        })
        .expect("the window renders");
    }

    #[gpui_kit::test]
    fn no_frame_is_requested_after_tofu_leaves_the_window(cx: &mut TestAppContext) {
        let show = Rc::new(Cell::new(true));
        let visible = show.clone();
        let window = open(cx, move || {
            if visible.get() {
                Tofu::new("tofu").into_any_element()
            } else {
                div().into_any_element()
            }
        });

        cx.update_window(window, |_, window, cx| {
            // The window may have drawn its first frame while opening.
            window.simulate_next_frame(cx);
            window.render_frame(cx);
            assert_eq!(
                window.simulate_next_frame(cx),
                1,
                "a painted Tofu asks for the next frame"
            );

            // Take Tofu out and paint again: nothing is left to ask for a frame.
            show.set(false);
            window.render_frame(cx);
            assert_eq!(
                window.simulate_next_frame(cx),
                0,
                "the animation stops with the element"
            );
        })
        .expect("the window renders");
    }

    #[gpui_kit::test]
    fn tofu_draws_in_both_themes(cx: &mut TestAppContext) {
        let window = open(cx, || Tofu::new("tofu").size(px(24.)).into_any_element());
        cx.update_window(window, |_, window, cx| {
            window.render_frame(cx);
            crate::theme::set_appearance(crate::Appearance::Dark, None, cx);
            window.render_frame(cx);
        })
        .expect("the window renders");
    }

    #[test]
    fn tofu_announces_its_state_as_an_image() {
        for (state, expected) in [
            (TofuState::Idle, "Tofu, idle"),
            (TofuState::Thinking, "Tofu, thinking"),
        ] {
            let tofu = Tofu::new("tofu").state(state);
            assert_eq!(
                Element::a11y_role(&tofu),
                Some(gpui_kit::accesskit::Role::Image)
            );
            let mut node = gpui_kit::accesskit::Node::new(gpui_kit::accesskit::Role::Image);
            Element::write_a11y_info(&tofu, &mut node);
            assert_eq!(node.label(), Some(expected));
        }
    }

    #[test]
    fn corner_curves_leave_one_edge_and_arrive_on_the_next() {
        let corners = corner_curves(FRONT);
        let (x0, y0) = (FRONT.x, FRONT.y);
        let (x1, y1) = (x0 + FRONT.width, y0 + FRONT.height);
        // Clockwise from the top right: the edge each curve leaves, then the
        // one it arrives on, as (coordinate, is a horizontal line).
        let edges = [
            ((y0, true), (x1, false)),
            ((x1, false), (y1, true)),
            ((y1, true), (x0, false)),
            ((x0, false), (y0, true)),
        ];
        let on = |(value, horizontal): (f32, bool), (x, y): (f32, f32)| {
            if horizontal { y == value } else { x == value }
        };
        for (corner, (leaves, arrives)) in corners.into_iter().zip(edges) {
            assert!(on(leaves, corner.1), "{corner:?} does not leave its edge");
            assert!(
                on(arrives, corner.0),
                "{corner:?} does not end on the next edge"
            );
            assert!(
                on(arrives, corner.2),
                "{corner:?} arrives off the next edge"
            );
        }
    }

    #[test]
    fn a_state_change_restarts_the_animation_loop() {
        let start = AnimationStart {
            state: TofuState::Idle,
            started_at: Duration::from_secs(5),
        };
        assert_eq!(
            start.for_state(TofuState::Idle, Duration::from_secs(9)),
            start,
            "the same state keeps its start"
        );
        let switched = start.for_state(TofuState::Thinking, Duration::from_secs(9));
        assert_eq!(switched.state, TofuState::Thinking);
        assert_eq!(
            switched.started_at,
            Duration::from_secs(9),
            "a new state starts from its first frame"
        );
    }
}
