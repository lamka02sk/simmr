//! Simmr's design system on GPUI Kit.
//!
//! It holds Simmr's look and nothing about what an application does: the
//! light and dark themes generated from the design tokens, the three embedded
//! font families, and the small components the first chat screens are built
//! from.
//!
//! # Getting started
//!
//! ```no_run
//! use gpui_kit::component::ThemeMode;
//! use simmr_ui::Appearance;
//!
//! fn start(cx: &mut gpui_kit::App) -> Result<(), simmr_ui::Error> {
//!     gpui_kit::init(cx);
//!     simmr_ui::init(cx, ThemeMode::Light)?;
//!     simmr_ui::set_appearance(Appearance::System, None, cx);
//!     Ok(())
//! }
//! ```
//!
//! # Public API
//!
//! - [`init`], [`set_appearance`], [`toggle`] and [`palette`] for appearance;
//!   [`Appearance`] is light, dark or follow-system.
//! - [`theme::tokens`] and [`Palette`] for the generated design constants:
//!   colours, the type scale, radii, control heights and shadows.
//! - [`FONT_DISPLAY`], [`FONT_BODY`] and [`FONT_MONO`] for the embedded families.
//! - [`components::Button`], [`components::Chip`], [`components::Card`],
//!   [`components::ListRow`], [`components::Menu`], [`components::MenuItem`],
//!   [`components::PopoverSurface`], [`components::Switch`] and
//!   [`components::Divider`].
//! - [`tofu::Tofu`], [`tofu::TofuState`] and the persona prompt in
//!   [`tofu::persona`].
//!
//! UI crates depend on `gpui-kit` only. Import the kit's own types from
//! `gpui_kit` and never from `gpui` directly.

use gpui_kit::App;
use gpui_kit::component::ThemeMode;

pub mod components;
pub mod fonts;
pub mod theme;
pub mod tofu;

pub use components::{
    Button, ButtonKind, Card, Chip, ChipTone, Divider, ListRow, Menu, MenuItem, MenuSection,
    MenuSeparator, PopoverSurface, Switch,
};
pub use fonts::{FONT_BODY, FONT_DISPLAY, FONT_MONO};
pub use theme::{Appearance, Palette, box_shadow, install, palette, set_appearance, toggle};
pub use tofu::{PERSONA_VERSION, PersonaOptions, Tofu, TofuState, persona_prompt};

/// What can go wrong while starting the design system.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The embedded fonts were rejected by GPUI's text system.
    #[error("embedded fonts could not be registered: {0}")]
    Fonts(String),
    /// A generated theme file could not be loaded.
    #[error("the generated theme could not be loaded: {0}")]
    Theme(String),
}

/// Registers the embedded fonts and installs Simmr's themes, showing `mode`.
///
/// [`gpui_kit::init`] must have run first.
///
/// # Errors
///
/// Returns [`Error`] if a font or a generated theme file is rejected.
pub fn init(cx: &mut App, mode: ThemeMode) -> Result<(), Error> {
    fonts::register(cx)?;
    theme::install(cx, mode)
}
