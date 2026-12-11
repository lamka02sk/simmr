//! A user message as an ordered list of typed parts.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::{ErrorCode, ErrorDetail, ProtoError};
use crate::ids::BlobRef;

/// What the user sends to an agent: typed parts in the order the user wrote them.
///
/// The order is what the agent receives. An image pasted between two sentences is a part
/// between two text parts, never an attachment beside the text.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Message {
    /// The parts, in order.
    pub parts: Vec<MessagePart>,
}

impl Message {
    /// A message of one text part.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            parts: vec![MessagePart::Text { text: text.into() }],
        }
    }

    /// Checks that the message can be delivered by this version.
    ///
    /// # Errors
    ///
    /// [`MessageError::Empty`] when there are no parts, or only empty text;
    /// [`MessageError::UnsupportedPart`] for the first part whose kind is not in
    /// [`PartKind::SUPPORTED`].
    pub fn validate(&self) -> Result<(), MessageError> {
        if let Some((index, part)) = self
            .parts
            .iter()
            .enumerate()
            .find(|(_, part)| !PartKind::SUPPORTED.contains(&part.kind()))
        {
            return Err(MessageError::UnsupportedPart {
                index: u32::try_from(index).unwrap_or(u32::MAX),
                kind: part.kind(),
            });
        }
        let has_content = self.parts.iter().any(|part| match part {
            MessagePart::Text { text } => !text.trim().is_empty(),
            _ => true,
        });
        if has_content {
            Ok(())
        } else {
            Err(MessageError::Empty)
        }
    }
}

/// One part of a [`Message`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MessagePart {
    /// Plain text, which may contain markdown.
    Text {
        /// The text.
        text: String,
    },
    /// An image at this position, stored as a blob.
    Image {
        /// The image bytes.
        blob: BlobRef,
        /// Media type, such as `image/png`.
        mime: String,
        /// File name, when the image came from a file.
        name: Option<String>,
    },
    /// A file of the project, attached or mentioned with `@`.
    File {
        /// Where the file is.
        path: ProjectPath,
    },
    /// A skill chosen from the `/` list.
    Skill {
        /// Which skill.
        skill: SkillRef,
    },
    /// A browser annotation: a marked part of a page with a note.
    Annotation(Annotation),
}

impl MessagePart {
    /// The kind of this part.
    #[must_use]
    pub const fn kind(&self) -> PartKind {
        match self {
            Self::Text { .. } => PartKind::Text,
            Self::Image { .. } => PartKind::Image,
            Self::File { .. } => PartKind::File,
            Self::Skill { .. } => PartKind::Skill,
            Self::Annotation(_) => PartKind::Annotation,
        }
    }
}

/// The kind of a [`MessagePart`], without its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PartKind {
    /// [`MessagePart::Text`].
    Text,
    /// [`MessagePart::Image`].
    Image,
    /// [`MessagePart::File`].
    File,
    /// [`MessagePart::Skill`].
    Skill,
    /// [`MessagePart::Annotation`].
    Annotation,
}

impl fmt::Display for PartKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Text => "text",
            Self::Image => "an image",
            Self::File => "a file",
            Self::Skill => "a skill",
            Self::Annotation => "an annotation",
        })
    }
}

impl PartKind {
    /// The part kinds this version of Simmr can deliver to an agent. The others are part of
    /// the wire shape already, and a message that holds one is refused with
    /// [`MessageError::UnsupportedPart`].
    pub const SUPPORTED: &'static [Self] = &[Self::Text];
}

/// A file inside a project, relative to the root of one of its repositories.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProjectPath {
    /// The repository's name within the project, when the project has several.
    pub repo: Option<String>,
    /// Path relative to the repository root, with `/` separators.
    pub path: String,
}

/// A skill, by name.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SkillRef {
    /// The skill's name, as listed in the `/` menu.
    pub name: String,
}

/// A part of a web page the user marked for the agent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Annotation {
    /// Cropped screenshot of the marked area.
    pub crop: BlobRef,
    /// Address of the page.
    pub url: String,
    /// Virtual screen the page was shown on.
    pub screen: ScreenSize,
    /// CSS selector of the picked element, if an element was picked.
    pub selector: Option<String>,
    /// Trimmed markup of the picked element, with secrets masked.
    pub markup: Option<String>,
    /// The user's note.
    pub note: String,
}

/// A virtual screen size.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScreenSize {
    /// Width in CSS pixels.
    pub width: u32,
    /// Height in CSS pixels.
    pub height: u32,
    /// Device pixel ratio.
    pub scale: f32,
}

/// A message this version cannot deliver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MessageError {
    /// The message has nothing in it.
    #[error("the message is empty")]
    Empty,
    /// A part's kind is not supported yet.
    #[error("message part {index} is {kind}, which is not supported yet")]
    UnsupportedPart {
        /// Position of the part.
        index: u32,
        /// Its kind.
        kind: PartKind,
    },
}

impl From<MessageError> for ProtoError {
    fn from(err: MessageError) -> Self {
        match err {
            MessageError::Empty => Self::new(ErrorCode::BadRequest, err.to_string()),
            MessageError::UnsupportedPart { index, kind } => {
                Self::new(ErrorCode::Unsupported, err.to_string())
                    .with_detail(ErrorDetail::UnsupportedPart { index, kind })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::Sha256Digest;

    fn image() -> MessagePart {
        MessagePart::Image {
            blob: BlobRef {
                hash: Sha256Digest::from_bytes([7; 32]),
                size: 1024,
            },
            mime: "image/png".to_owned(),
            name: None,
        }
    }

    #[test]
    fn text_messages_are_valid() {
        assert_eq!(Message::text("hello").validate(), Ok(()));
    }

    #[test]
    fn empty_messages_are_refused() {
        assert_eq!(
            Message { parts: vec![] }.validate(),
            Err(MessageError::Empty)
        );
        assert_eq!(Message::text("  \n").validate(), Err(MessageError::Empty));
    }

    #[test]
    fn parts_not_built_yet_are_refused_with_their_position() {
        let message = Message {
            parts: vec![
                MessagePart::Text {
                    text: "before".to_owned(),
                },
                image(),
                MessagePart::Text {
                    text: "after".to_owned(),
                },
            ],
        };
        let err = message.validate().unwrap_err();
        assert_eq!(
            err,
            MessageError::UnsupportedPart {
                index: 1,
                kind: PartKind::Image
            }
        );
        assert_eq!(
            err.to_string(),
            "message part 1 is an image, which is not supported yet"
        );
        let proto = ProtoError::from(err);
        assert_eq!(proto.code, ErrorCode::Unsupported);
        assert_eq!(
            proto.detail,
            Some(ErrorDetail::UnsupportedPart {
                index: 1,
                kind: PartKind::Image
            })
        );
    }

    #[test]
    fn part_order_survives_the_wire() {
        let message = Message {
            parts: vec![
                MessagePart::Text {
                    text: "look at".to_owned(),
                },
                image(),
                MessagePart::Text {
                    text: "then".to_owned(),
                },
                MessagePart::Skill {
                    skill: SkillRef {
                        name: "review".to_owned(),
                    },
                },
                MessagePart::File {
                    path: ProjectPath {
                        repo: None,
                        path: "src/main.rs".to_owned(),
                    },
                },
            ],
        };
        let bytes = rmp_serde::to_vec_named(&message).unwrap();
        let decoded: Message = rmp_serde::from_slice(&bytes).unwrap();
        let kinds: Vec<_> = decoded.parts.iter().map(MessagePart::kind).collect();
        assert_eq!(
            kinds,
            [
                PartKind::Text,
                PartKind::Image,
                PartKind::Text,
                PartKind::Skill,
                PartKind::File
            ]
        );
        assert_eq!(decoded, message);
    }
}
