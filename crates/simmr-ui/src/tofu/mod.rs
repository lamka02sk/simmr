//! Tofu, the assistant's face: the drawing, its motion and its persona prompt.
//!
//! [`Tofu`] is a stateless element. Its motion comes from one clock and one
//! frame request per paint, so it animates only while it is on screen and
//! nothing is scheduled when reduced motion is on. [`TofuState`] picks the
//! expression; later states are added as variants.
//!
//! The prompt in [`persona`] is plain data and does not use GPUI.

mod element;
mod frame;
mod geometry;
pub mod persona;

pub use element::Tofu;
pub use frame::TofuState;
pub use persona::{PERSONA_VERSION, PersonaOptions, persona_prompt};
