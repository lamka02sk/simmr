//! Simmr's appearance: the light and dark themes, and the typed design constants.
//!
//! Both themes are GPUI Kit [`ThemeConfig`](gpui_kit::component::ThemeConfig)s
//! generated from the design token export, so a mode switch, or following the
//! system appearance, always lands on a Simmr theme and never on the kit
//! default.
//!
//! [`tokens`] holds what a theme config cannot: the type scale, radii, control
//! heights, shadows and the fixed colours of Tofu and the logo.

use gpui_kit::component::{Theme, ThemeMode, ThemeRegistry};
use gpui_kit::{App, Window};

use crate::Error;

pub mod generated {
    //! Generated from the design token export. Do not edit.

    pub mod tokens;

    /// The light GPUI Kit theme set.
    pub const LIGHT_THEME: &str = include_str!("generated/light.json");
    /// The dark GPUI Kit theme set.
    pub const DARK_THEME: &str = include_str!("generated/dark.json");
}

pub use generated::tokens;
pub use tokens::Palette;

/// The name of the light theme in the GPUI Kit registry.
pub const LIGHT_THEME_NAME: &str = "simmr-light";
/// The name of the dark theme in the GPUI Kit registry.
pub const DARK_THEME_NAME: &str = "simmr-dark";

/// Which appearance the application shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Appearance {
    /// Follow the desktop's light or dark preference.
    #[default]
    System,
    /// Always the light theme.
    Light,
    /// Always the dark theme.
    Dark,
}

impl Appearance {
    /// The mode this appearance resolves to when the system preference is
    /// `system_dark`.
    pub fn mode(self, system_dark: bool) -> ThemeMode {
        match self {
            Appearance::Light => ThemeMode::Light,
            Appearance::Dark => ThemeMode::Dark,
            Appearance::System if system_dark => ThemeMode::Dark,
            Appearance::System => ThemeMode::Light,
        }
    }

    /// The other explicit appearance, used by a theme toggle. System becomes
    /// the opposite of what is showing.
    pub fn toggled(self, showing_dark: bool) -> Appearance {
        if showing_dark {
            Appearance::Light
        } else {
            Appearance::Dark
        }
    }
}

/// Registers Simmr's light and dark themes and shows `mode`.
///
/// [`gpui_kit::init`] must have run first: it installs the theme global this
/// writes to.
///
/// # Errors
///
/// Returns [`Error::Theme`] if a generated theme file cannot be parsed or no
/// longer matches the GPUI Kit theme schema.
pub fn install(cx: &mut App, mode: ThemeMode) -> Result<(), Error> {
    let registry = ThemeRegistry::global_mut(cx);
    registry
        .load_themes_from_str(generated::LIGHT_THEME)
        .map_err(|error| Error::Theme(error.to_string()))?;
    registry
        .load_themes_from_str(generated::DARK_THEME)
        .map_err(|error| Error::Theme(error.to_string()))?;

    let (light, dark) = {
        let registry = ThemeRegistry::global(cx);
        let themes = registry.themes();
        (
            themes[LIGHT_THEME_NAME].clone(),
            themes[DARK_THEME_NAME].clone(),
        )
    };
    Theme::update(cx, |theme| {
        theme.light_theme = light;
        theme.dark_theme = dark;
    });
    Theme::change(mode, None, cx);
    Ok(())
}

/// Shows an appearance: light, dark, or the system's.
///
/// Pass the window when there is one so a system appearance change can
/// refresh it.
pub fn set_appearance(appearance: Appearance, window: Option<&mut Window>, cx: &mut App) {
    match appearance {
        Appearance::Light => Theme::change(ThemeMode::Light, window, cx),
        Appearance::Dark => Theme::change(ThemeMode::Dark, window, cx),
        Appearance::System => Theme::sync_system_appearance(window, cx),
    }
}

/// Flips between the light and dark themes.
pub fn toggle(cx: &mut App) {
    let mode = if Theme::global(cx).mode.is_dark() {
        ThemeMode::Light
    } else {
        ThemeMode::Dark
    };
    Theme::change(mode, None, cx);
}

/// The palette of the theme currently shown.
pub fn palette(cx: &App) -> Palette {
    Palette::for_dark(Theme::global(cx).mode.is_dark())
}

/// Converts generated shadow layers into GPUI box shadows.
///
/// The design export writes CSS shadows, whose blur radius is twice the
/// gaussian's standard deviation. GPUI's renderer takes the blur as the
/// deviation itself, so the radius is halved to keep the drawn shadow the
/// width the boards show.
pub fn box_shadow(layers: &[tokens::ShadowLayer]) -> Vec<gpui_kit::BoxShadow> {
    layers
        .iter()
        .map(|layer| gpui_kit::BoxShadow {
            color: layer.color.into(),
            offset: gpui_kit::point(layer.offset_x, layer.offset_y),
            blur_radius: layer.blur * 0.5,
            spread_radius: layer.spread,
            inset: layer.inset,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use gpui_kit::TestAppContext;
    use gpui_kit::component::ActiveTheme;

    fn start(cx: &mut TestAppContext, mode: ThemeMode) {
        cx.update(|cx| {
            gpui_kit::init(cx);
            install(cx, mode).expect("the generated themes load");
        });
    }

    #[gpui_kit::test]
    fn light_theme_lands_the_board_tokens(cx: &mut TestAppContext) {
        start(cx, ThemeMode::Light);
        cx.update(|cx| {
            let theme = cx.theme();
            let palette = Palette::LIGHT;
            assert_eq!(theme.background, palette.ground.into());
            assert_eq!(theme.foreground, palette.ink.into());
            assert_eq!(theme.border, palette.border.into());
            assert_eq!(theme.ring, palette.accent.into());
            assert_eq!(theme.caret, palette.accent.into());
            assert_eq!(theme.selection, palette.selection.into());
            assert_eq!(theme.popover, palette.raised.into());
            assert_eq!(theme.sidebar, palette.sidebar.into());
            assert_eq!(theme.primary, palette.ink.into());
            assert_eq!(theme.primary_foreground, palette.on_ink.into());
            assert_eq!(theme.danger, palette.accent_fill.into());
            assert_eq!(theme.success, palette.running.into());
            assert_eq!(palette.tofu_body, gpui_kit::rgb(0xfff8e7));
            assert_eq!(palette.tofu_shadow, gpui_kit::rgba(0x16201b29));
        });
    }

    #[gpui_kit::test]
    fn dark_theme_lands_the_board_tokens(cx: &mut TestAppContext) {
        start(cx, ThemeMode::Dark);
        cx.update(|cx| {
            let theme = cx.theme();
            let palette = Palette::DARK;
            assert_eq!(theme.background, palette.ground.into());
            assert_eq!(theme.foreground, palette.ink.into());
            assert_eq!(theme.border, palette.border.into());
            assert_eq!(theme.ring, palette.accent.into());
            assert_eq!(theme.popover, palette.raised.into());
            assert_eq!(theme.sidebar, palette.sidebar.into());
            assert_eq!(theme.primary, palette.ink.into());
            assert_eq!(theme.primary_foreground, palette.on_ink.into());
            assert_eq!(palette.tofu_ink, gpui_kit::rgb(0x302d29));
            assert_eq!(palette.tofu_shadow, gpui_kit::rgba(0x00000073));
        });
    }

    #[gpui_kit::test]
    fn switching_and_following_system_keep_simmr_colours(cx: &mut TestAppContext) {
        start(cx, ThemeMode::Light);
        cx.update(|cx| {
            toggle(cx);
            assert!(cx.theme().mode.is_dark());
            assert_eq!(cx.theme().background, Palette::DARK.ground.into());
            set_appearance(Appearance::System, None, cx);
            let expected = if cx.theme().mode.is_dark() {
                Palette::DARK
            } else {
                Palette::LIGHT
            };
            assert_eq!(cx.theme().background, expected.ground.into());
        });
    }

    #[gpui_kit::test]
    fn generated_light_and_dark_files_hold_the_same_keys(cx: &mut TestAppContext) {
        let _ = cx;
        let light: serde_json::Value =
            serde_json::from_str(generated::LIGHT_THEME).expect("light theme JSON");
        let dark: serde_json::Value =
            serde_json::from_str(generated::DARK_THEME).expect("dark theme JSON");
        let keys = |value: &serde_json::Value| -> Vec<String> {
            let mut keys = Vec::new();
            fn walk(value: &serde_json::Value, prefix: &str, keys: &mut Vec<String>) {
                if let serde_json::Value::Object(map) = value {
                    for (key, child) in map {
                        let path = if prefix.is_empty() {
                            key.clone()
                        } else {
                            format!("{prefix}.{key}")
                        };
                        keys.push(path.clone());
                        walk(child, &path, keys);
                    }
                }
            }
            walk(value, "", &mut keys);
            keys.sort();
            keys
        };
        assert_eq!(keys(&light), keys(&dark));
        let theme = |value: &serde_json::Value| value["themes"][0]["colors"].clone();
        let light_colors = theme(&light);
        let dark_colors = theme(&dark);
        assert_eq!(
            light_colors.as_object().map(|m| m.len()),
            dark_colors.as_object().map(|m| m.len())
        );
        assert_eq!(light_colors.as_object().map(|m| m.len()), Some(129));
    }
}
