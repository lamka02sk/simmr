//! Who caused an event: the audit trail of every answer and decision.

use serde::{Deserialize, Serialize};
use simmr_proto::{DeviceId, EventId, ScheduleId, SessionId};

/// Who caused an event. Stored with every event in the journal's `actor` column, so every
/// answer, allowed command and automatic decision says who made it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Actor {
    /// The user, on one of their devices.
    User {
        /// Which device.
        device: DeviceRef,
    },
    /// Something an agent did or asked for.
    Agent {
        /// The agent's session.
        session: SessionId,
    },
    /// A tool call Tofu made through Simmr's own tools.
    Tofu {
        /// Tofu's session.
        session: SessionId,
    },
    /// An automatic answer from a permission rule.
    Rule {
        /// The rule, named by the event that created it.
        created_by: EventId,
    },
    /// A schedule firing.
    Schedule {
        /// The schedule.
        schedule: ScheduleId,
    },
    /// The daemon itself: state machine transitions and recovery.
    Engine,
}

/// The device a user acted from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DeviceRef {
    /// The desktop app.
    Desktop,
    /// A paired phone.
    Phone(DeviceId),
    /// `simmrd ctl`.
    Ctl,
}
