//! Tofu's motion: the expression enum and the pose it shows at a moment.

use std::f32::consts::TAU;
use std::time::Duration;

/// Which expression Tofu shows.
///
/// New states (done, error, asleep, woken) are added as variants; drawing and
/// motion read the variant, never an external flag.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TofuState {
    /// Waiting for input: a slow bob and a blink.
    #[default]
    Idle,
    /// A request is in progress: a tilt, a glance and bouncing dots.
    Thinking,
}

impl TofuState {
    /// The word the accessible name uses for this state.
    pub const fn name(self) -> &'static str {
        match self {
            TofuState::Idle => "idle",
            TofuState::Thinking => "thinking",
        }
    }
}

/// The pose Tofu is drawn in, in drawing units.
///
/// It is the element's per-frame state; the motion fields are crate-internal
/// and [`TofuState`] says which expression the pose belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct TofuFrame {
    /// The state the frame belongs to.
    pub state: TofuState,
    /// Vertical offset of the body.
    pub bob: f32,
    /// Vertical eye scale: 1 is open, 0.1 is closed.
    pub blink: f32,
    /// Body rotation in degrees.
    pub tilt: f32,
    /// Horizontal offset of the filled eyes.
    pub glance: f32,
    /// Vertical offsets of the three thinking dots.
    pub dots: [f32; 3],
}

impl TofuFrame {
    /// The still pose of a state: the single frame reduced motion shows.
    pub fn still(state: TofuState) -> Self {
        Self {
            state,
            blink: 1.0,
            ..Self::default()
        }
    }

    /// The pose of `state` at `elapsed` into its loop.
    ///
    /// This is a pure function of its arguments: the caller supplies the
    /// time, so the drawing never reads a clock and a test can pin a frame.
    /// With `reduced_motion` it returns [`TofuFrame::still`] for any time.
    pub fn at(state: TofuState, elapsed: Duration, reduced_motion: bool) -> Self {
        if reduced_motion {
            return Self::still(state);
        }
        let t = elapsed.as_secs_f32();
        match state {
            TofuState::Idle => Self {
                state,
                // 2 units up and back over 3.2s.
                bob: -(1.0 - (TAU * t / 3.2).cos()),
                blink: blink(t),
                ..Self::default()
            },
            TofuState::Thinking => {
                let phase = TAU * t / 2.4;
                Self {
                    state,
                    // The original drawing swings both together: -2° and -3
                    // units at the start, +2° and +3 at the half.
                    tilt: -2.0 * phase.cos(),
                    glance: -3.0 * phase.cos(),
                    dots: [dot(t, 0.0), dot(t, 0.15), dot(t, 0.30)],
                    blink: 1.0,
                    ..Self::default()
                }
            }
        }
    }
}

/// The eye scale at `t` seconds: open, shut for a moment every 4s, open again.
fn blink(t: f32) -> f32 {
    const PERIOD: f32 = 4.0;
    // The design shuts the eyes at 95% of the loop and opens them by 100%,
    // starting to close at 91%.
    const CLOSE: f32 = 0.91 * PERIOD;
    const SHUT: f32 = 0.95 * PERIOD;
    const CLOSED: f32 = 0.1;
    let phase = t.rem_euclid(PERIOD);
    if (CLOSE..SHUT).contains(&phase) {
        lerp(1.0, CLOSED, (phase - CLOSE) / (SHUT - CLOSE))
    } else if (SHUT..PERIOD).contains(&phase) {
        lerp(CLOSED, 1.0, (phase - SHUT) / (PERIOD - SHUT))
    } else {
        1.0
    }
}

/// The vertical offset of one thinking dot at `t` seconds.
fn dot(t: f32, delay: f32) -> f32 {
    const PERIOD: f32 = 1.2;
    const RISE: f32 = 0.3 * PERIOD;
    const HEIGHT: f32 = 5.0;
    let phase = (t - delay).rem_euclid(PERIOD);
    if phase < RISE {
        -HEIGHT * phase / RISE
    } else if phase < 2.0 * RISE {
        -HEIGHT * (1.0 - (phase - RISE) / RISE)
    } else {
        0.0
    }
}

fn lerp(from: f32, to: f32, fraction: f32) -> f32 {
    from + (to - from) * fraction.clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_clock_gives_the_same_frame() {
        let at = Duration::from_millis(1234);
        assert_eq!(
            TofuFrame::at(TofuState::Idle, at, false),
            TofuFrame::at(TofuState::Idle, at, false)
        );
        assert_eq!(
            TofuFrame::at(TofuState::Thinking, at, false),
            TofuFrame::at(TofuState::Thinking, at, false)
        );
        assert_ne!(
            TofuFrame::at(TofuState::Idle, at, false),
            TofuFrame::at(TofuState::Idle, at + Duration::from_millis(500), false)
        );
    }

    #[test]
    fn idle_bobs_two_units_and_blinks_every_four_seconds() {
        let start = TofuFrame::at(TofuState::Idle, Duration::ZERO, false);
        assert_eq!(start.bob, 0.0);
        assert_eq!(start.blink, 1.0);
        let half = TofuFrame::at(TofuState::Idle, Duration::from_millis(1600), false);
        assert!((half.bob - -2.0).abs() < 0.001);
        // 95% of the loop is the moment the eyes are shut.
        let shut = TofuFrame::at(TofuState::Idle, Duration::from_millis(3800), false);
        assert!((shut.blink - 0.1).abs() < 0.001);
    }

    #[test]
    fn thinking_tilts_and_glances_together_and_bounces_its_dots() {
        let start = TofuFrame::at(TofuState::Thinking, Duration::ZERO, false);
        assert!((start.tilt - -2.0).abs() < 0.001);
        assert!((start.glance - -3.0).abs() < 0.001);
        let quarter = TofuFrame::at(TofuState::Thinking, Duration::from_millis(600), false);
        assert!(quarter.tilt.abs() < 0.001);
        assert!(quarter.glance.abs() < 0.001);
        let half = TofuFrame::at(TofuState::Thinking, Duration::from_millis(1200), false);
        assert!((half.tilt - 2.0).abs() < 0.001);
        assert!((half.glance - 3.0).abs() < 0.001);
        // At 30% of the first dot's loop it is at its highest.
        let dots = TofuFrame::at(TofuState::Thinking, Duration::from_millis(360), false);
        assert!((dots.dots[0] - -5.0).abs() < 0.001);
        assert!(dots.dots[1] > -5.0);
    }

    #[test]
    fn reduced_motion_is_one_still_frame_at_any_time() {
        for state in [TofuState::Idle, TofuState::Thinking] {
            let still = TofuFrame::still(state);
            assert_eq!(still, TofuFrame::at(state, Duration::ZERO, true));
            assert_eq!(
                still,
                TofuFrame::at(state, Duration::from_secs(37), true),
                "reduced motion must not depend on time"
            );
            assert_eq!(still.bob, 0.0);
            assert_eq!(still.tilt, 0.0);
            assert_eq!(still.blink, 1.0);
            assert_eq!(still.dots, [0.0; 3]);
        }
    }
}
