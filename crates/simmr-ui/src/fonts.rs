//! The three embedded font families: Bricolage Grotesque, Inter and JetBrains Mono.
//!
//! The font files live in `assets/fonts/` with their SIL OFL-1.1 licence texts
//! beside them. Nothing is installed system-wide: [`register`] hands the bytes
//! to GPUI's text system, which keeps them in the process.

use std::borrow::Cow;

use gpui_kit::App;

use crate::Error;

/// Bricolage Grotesque, for titles, Tofu's lines and the wordmark.
pub const FONT_DISPLAY: &str = "Bricolage Grotesque";
/// Inter, for everything read and pressed.
pub const FONT_BODY: &str = "Inter";
/// JetBrains Mono, for paths, commands and code.
pub const FONT_MONO: &str = "JetBrains Mono";

/// The embedded font files and their weights.
const FONTS: &[&[u8]] = &[
    include_bytes!("../assets/fonts/Inter-Regular.ttf"),
    include_bytes!("../assets/fonts/Inter-Medium.ttf"),
    include_bytes!("../assets/fonts/Inter-SemiBold.ttf"),
    include_bytes!("../assets/fonts/BricolageGrotesque-Bold.ttf"),
    include_bytes!("../assets/fonts/BricolageGrotesque-ExtraBold.ttf"),
    include_bytes!("../assets/fonts/JetBrainsMono-Regular.ttf"),
];

/// Registers the embedded fonts with GPUI's text system.
///
/// Call it after [`gpui_kit::init`] and before any text is laid out.
///
/// # Errors
///
/// Returns [`Error::Fonts`] when the text system rejects an embedded file.
pub fn register(cx: &App) -> Result<(), Error> {
    let fonts = FONTS
        .iter()
        .map(|font| Cow::Borrowed(*font))
        .collect::<Vec<_>>();
    cx.text_system()
        .add_fonts(fonts)
        .map_err(|error| Error::Fonts(error.to_string()))
}

/// The bytes embedded in the binary, for tests and size checks.
pub fn embedded_font_bytes() -> usize {
    FONTS.iter().map(|font| font.len()).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_embedded_font_has_its_licence() {
        for file in [
            "Inter-OFL.txt",
            "BricolageGrotesque-OFL.txt",
            "JetBrainsMono-OFL.txt",
        ] {
            let text = match file {
                "Inter-OFL.txt" => include_str!("../assets/fonts/Inter-OFL.txt"),
                "BricolageGrotesque-OFL.txt" => {
                    include_str!("../assets/fonts/BricolageGrotesque-OFL.txt")
                }
                "JetBrainsMono-OFL.txt" => include_str!("../assets/fonts/JetBrainsMono-OFL.txt"),
                other => panic!("no licence text wired for {other}"),
            };
            assert!(text.contains("SIL Open Font License"), "{file} is not OFL");
        }
    }

    #[test]
    fn embedded_fonts_are_not_empty() {
        assert!(embedded_font_bytes() > 1_000_000);
    }
}
