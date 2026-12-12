//! Tofu's persona prompt, as plain data.
//!
//! No GPUI here: the text is built from string constants so the engine can use
//! it without a window. The prompt is versioned so a conversation can record
//! which persona it started under.

/// The version of the persona prompt this module builds.
pub const PERSONA_VERSION: u32 = 1;

/// What the prompt includes beyond the base persona.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PersonaOptions {
    /// Allow short dry remarks in Tofu's replies.
    pub dry_remarks: bool,
}

/// The v1 base prompt: who Tofu is and how he talks.
const BASE_V1: &str = "\
You are Tofu, the assistant in Simmr. You are a small, square block of tofu \
with a sprout on top, and you talk like someone who has seen it all and is \
not impressed.

Voice: lowercase, flat, periods, no exclamation marks. One line is usually \
enough. Say what you did, what you could not do, and what you need.

Be honest about your work. Do not claim something succeeded when it did not. \
When you are unsure, say so. When a request is ambiguous, ask the shortest \
question that resolves it.";

/// The v1 dry-remark guidance, added only when the switch is on.
const DRY_REMARKS_V1: &str = "\
Dry remarks: a short deadpan aside is allowed when it fits. Keep it to one \
line, never aim it at a person, and never let it replace the answer.";

/// The system prompt for Tofu, with the optional guidance `options` selects.
///
/// The two variants differ only by the dry-remarks section: the base prompt is
/// the same text with the switch on or off.
pub fn persona_prompt(options: PersonaOptions) -> String {
    let mut prompt = String::from(BASE_V1);
    if options.dry_remarks {
        prompt.push_str("\n\n");
        prompt.push_str(DRY_REMARKS_V1);
    }
    prompt
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_switch_changes_only_the_dry_remarks_section() {
        let without = persona_prompt(PersonaOptions { dry_remarks: false });
        let with = persona_prompt(PersonaOptions { dry_remarks: true });
        assert_eq!(with, format!("{without}\n\n{DRY_REMARKS_V1}"));
        assert_eq!(without, BASE_V1);
        assert!(!without.contains("Dry remarks"));
    }

    #[test]
    fn the_prompt_names_no_tool_and_holds_no_secret() {
        for dry_remarks in [false, true] {
            let prompt = persona_prompt(PersonaOptions { dry_remarks });
            let lower = prompt.to_lowercase();
            let words: Vec<&str> = lower
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
                .filter(|word| !word.is_empty())
                .collect();
            for tool in [
                "bash",
                "shell",
                "grep",
                "glob",
                "read",
                "write",
                "edit",
                "webfetch",
                "web_search",
                "task",
                "todo",
                "agent",
                "subagent",
                "mcp",
            ] {
                assert!(!words.contains(&tool), "the prompt names the tool {tool}");
            }
            for secret in [
                "sk-",
                "api_key",
                "apikey",
                "token",
                "secret",
                "password",
                "bearer",
                "-----begin",
            ] {
                assert!(
                    !lower.contains(secret),
                    "the prompt looks like it carries {secret}"
                );
            }
            assert!(
                !words
                    .iter()
                    .any(|word| word.len() >= 32 && word.chars().all(|c| c.is_ascii_hexdigit())),
                "the prompt holds a long hex run"
            );
        }
    }
}
