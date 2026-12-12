//! Feeding a streaming text view: only the text a message gained is parsed again.

/// What a streaming text view should do with the latest full text.
#[derive(Debug, PartialEq, Eq)]
pub enum Feed<'a> {
    /// Append this text; everything fed before it is unchanged.
    Append(&'a str),
    /// Replace everything: the message was rewritten, not extended.
    Replace(&'a str),
    /// Nothing changed since the last feed.
    Nothing,
}

/// Remembers the text already fed to a streaming view.
///
/// A markdown parser keeps its work across an append but redoes it for a
/// replacement, so a delta that only extends the message must reach the view
/// as exactly the new suffix. Comparing the new text with the fed one finds
/// that suffix; anything else is a rewrite and starts over.
#[derive(Debug, Default, Clone)]
pub struct FeedTracker {
    fed: String,
}

impl FeedTracker {
    /// The text fed so far.
    #[cfg(test)]
    pub fn fed(&self) -> &str {
        &self.fed
    }

    /// What to feed next for a message that now reads `full`.
    pub fn next<'a>(&mut self, full: &'a str) -> Feed<'a> {
        if let Some(suffix) = full.strip_prefix(self.fed.as_str()) {
            if suffix.is_empty() {
                return Feed::Nothing;
            }
            self.fed.push_str(suffix);
            Feed::Append(suffix)
        } else {
            self.fed.clear();
            self.fed.push_str(full);
            Feed::Replace(full)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_recorded_delta_stream_appends_only_new_text() {
        let stream = [
            "the build cache. ",
            "it expires after 7 days ",
            "and nothing warms it ",
            "over the weekend, so the first run ",
            "on Monday rebuilds everything.",
        ];
        let mut full = String::new();
        let mut tracker = FeedTracker::default();
        let mut appended = String::new();
        let mut appends = 0;
        for delta in stream {
            full.push_str(delta);
            match tracker.next(&full) {
                Feed::Append(text) => {
                    assert_eq!(text, delta, "only the new suffix is parsed again");
                    appended.push_str(text);
                    appends += 1;
                }
                other => panic!("a growing message must append, got {other:?}"),
            }
        }
        assert_eq!(appended, full);
        assert_eq!(
            appends,
            stream.len(),
            "one append per delta, never a reparse"
        );
        assert_eq!(tracker.fed(), full);
    }

    #[test]
    fn an_unchanged_message_feeds_nothing() {
        let mut tracker = FeedTracker::default();
        assert_eq!(tracker.next("one"), Feed::Append("one"));
        assert_eq!(tracker.next("one"), Feed::Nothing);
    }

    #[test]
    fn a_rewritten_message_replaces_instead_of_appending() {
        let mut tracker = FeedTracker::default();
        assert_eq!(tracker.next("one two"), Feed::Append("one two"));
        // "one three" does not start with "one two": appending would corrupt it.
        assert_eq!(tracker.next("one three"), Feed::Replace("one three"));
        assert_eq!(tracker.next("one three four"), Feed::Append(" four"));
    }
}
