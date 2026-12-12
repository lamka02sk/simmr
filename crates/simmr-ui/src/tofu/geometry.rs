//! Tofu's shapes, transcribed from the design in drawing units.
//!
//! Every state shares one drawing box, so Tofu keeps the same scale when its
//! expression changes. The box is the union of what the states draw (the body,
//! its shadow below and the thinking dots above) with a little room around it.
//! New states extend the box only if they draw further out.

/// A rounded rectangle in drawing units.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rect {
    /// Left edge.
    pub x: f32,
    /// Top edge.
    pub y: f32,
    /// Width.
    pub width: f32,
    /// Height.
    pub height: f32,
    /// Corner radius.
    pub radius: f32,
}

/// An ellipse in drawing units.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Ellipse {
    /// Centre.
    pub center: (f32, f32),
    /// Horizontal and vertical radius.
    pub radii: (f32, f32),
}

/// A straight line in drawing units.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Line {
    /// Start.
    pub from: (f32, f32),
    /// End.
    pub to: (f32, f32),
}

/// The drawing box's top-left corner.
pub const BOX_MIN: (f32, f32) = (-50.0, -90.0);
/// The drawing box's bottom-right corner.
pub const BOX_MAX: (f32, f32) = (68.0, 63.0);
/// The drawing box's width.
pub const BOX_WIDTH: f32 = BOX_MAX.0 - BOX_MIN.0;
/// The drawing box's height.
pub const BOX_HEIGHT: f32 = BOX_MAX.1 - BOX_MIN.1;

/// Where the body turns: the centre of its bottom edge, matching the design's
/// `transform-origin: 50% 100%`.
pub const BODY_PIVOT: (f32, f32) = (5.5, 44.0);

/// The top face: a parallelogram over the front face.
pub const TOP: [(f32, f32); 4] = [(-39.0, -29.0), (-27.0, -41.0), (51.0, -41.0), (40.0, -29.0)];
/// The right face.
pub const SIDE: [(f32, f32); 4] = [(40.0, -28.0), (51.0, -41.0), (51.0, 32.0), (40.0, 44.0)];
/// The front face.
pub const FRONT: Rect = Rect {
    x: -40.0,
    y: -30.0,
    width: 80.0,
    height: 74.0,
    radius: 3.0,
};
/// The left sprout on top.
pub const LEFT_RING: Ellipse = Ellipse {
    center: (-6.0, -35.0),
    radii: (6.0, 2.5),
};
/// The right sprout on top.
pub const RIGHT_RING: Ellipse = Ellipse {
    center: (16.0, -36.0),
    radii: (5.0, 2.0),
};
/// The sprouts' stroke width.
pub const RING_STROKE: f32 = 2.5;
/// The shadow under the body.
pub const SHADOW: Ellipse = Ellipse {
    center: (4.0, 56.0),
    radii: (52.0, 5.0),
};

/// The horizontal eye lines.
pub const EYES: [Line; 2] = [
    Line {
        from: (-25.0, -2.0),
        to: (-7.0, -2.0),
    },
    Line {
        from: (7.0, -2.0),
        to: (25.0, -2.0),
    },
];
/// The filled eyes: centre x, top y and radius of each half circle.
pub const EYE_FILLS: [(f32, f32, f32); 2] = [(-16.0, -1.0, 6.0), (16.0, -1.0, 6.0)];
/// The idle mouth.
pub const IDLE_MOUTH: Line = Line {
    from: (-8.0, 22.0),
    to: (8.0, 22.0),
};
/// The thinking mouth, shifted to one side.
pub const THINKING_MOUTH: Line = Line {
    from: (2.0, 22.0),
    to: (14.0, 22.0),
};
/// The face's stroke width.
pub const FACE_STROKE: f32 = 3.0;

/// The centres of the three thinking dots.
pub const DOTS: [(f32, f32); 3] = [(30.0, -58.0), (44.0, -58.0), (58.0, -58.0)];
/// The thinking dots' radius.
pub const DOT_RADIUS: f32 = 3.5;

#[cfg(test)]
mod tests {
    use super::*;

    /// Every point a static shape reaches, including stroke and radius extents.
    fn points() -> Vec<(f32, f32)> {
        let mut points = Vec::new();
        points.extend(TOP);
        points.extend(SIDE);
        points.extend([
            (FRONT.x, FRONT.y),
            (FRONT.x + FRONT.width, FRONT.y + FRONT.height),
        ]);
        for (ellipse, stroke) in [
            (LEFT_RING, RING_STROKE),
            (RIGHT_RING, RING_STROKE),
            (SHADOW, 0.0),
        ] {
            let (cx, cy) = ellipse.center;
            let (rx, ry) = ellipse.radii;
            points.extend([
                (cx - rx - stroke, cy - ry - stroke),
                (cx + rx + stroke, cy + ry + stroke),
            ]);
        }
        for line in [EYES[0], EYES[1], IDLE_MOUTH, THINKING_MOUTH] {
            points.extend([line.from, line.to]);
        }
        for (cx, top, radius) in EYE_FILLS {
            points.extend([(cx - radius, top), (cx + radius, top + radius)]);
        }
        for (cx, cy) in DOTS {
            points.extend([
                (cx - DOT_RADIUS, cy - DOT_RADIUS),
                (cx + DOT_RADIUS, cy + DOT_RADIUS),
            ]);
        }
        points.push(BODY_PIVOT);
        points
    }

    #[test]
    fn every_shape_stays_inside_the_drawing_box() {
        for (x, y) in points() {
            assert!(
                (BOX_MIN.0..=BOX_MAX.0).contains(&x),
                "x {x} is outside the drawing box"
            );
            assert!(
                (BOX_MIN.1..=BOX_MAX.1).contains(&y),
                "y {y} is outside the drawing box"
            );
        }
    }

    #[test]
    fn the_box_holds_the_body_when_it_tilts() {
        // The body at its widest turn, 2 degrees around its pivot, stays in.
        let (sin, cos) = 2.0_f32.to_radians().sin_cos();
        for (x, y) in [(-40.0, -41.0), (51.0, -41.0), (-40.0, 44.0), (51.0, 44.0)] {
            let (dx, dy) = (x - BODY_PIVOT.0, y - BODY_PIVOT.1);
            let turned = (
                BODY_PIVOT.0 + dx * cos - dy * sin,
                BODY_PIVOT.1 + dx * sin + dy * cos,
            );
            assert!(
                (BOX_MIN.0..=BOX_MAX.0).contains(&turned.0),
                "x {}",
                turned.0
            );
            assert!(
                (BOX_MIN.1..=BOX_MAX.1).contains(&turned.1),
                "y {}",
                turned.1
            );
        }
    }
}
