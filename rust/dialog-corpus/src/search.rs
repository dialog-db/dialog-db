//! A derived, revision-scoped region. Its contents never enter fact scans.
//! Each application owns a namespace, with an empty suffix for its seal.
use crate::{Datum, DialogCorpusError, Key, Revision, State, history::Version};

/// First tag after the context region.
pub const SEARCH_KEY_TAG: u8 = 7;

/// Prefix for the rows of one search projection.
pub fn search_key(namespace: &[u8; 32], suffix: &[u8]) -> Key {
    Key::from([&[SEARCH_KEY_TAG], namespace.as_slice(), suffix].concat())
}

/// Search-only changes, built against a particular source tree. Construction
/// fixes the prefix so a caller cannot inject fact or machinery entries.
pub struct SearchPublication {
    entries: Vec<(Key, State<Datum>)>,
}

impl SearchPublication {
    /// Start with the source hash followed by the application's format header.
    pub fn new(
        source: &Revision,
        namespace: &[u8; 32],
        header: &[u8],
        changes: impl IntoIterator<Item = ([u8; 41], Option<Vec<u8>>)>,
    ) -> Self {
        let added = |bytes| {
            let datum = Datum {
                cause: None,
                blob: Some(bytes),
                version: None,
                collapsed: vec![],
                supersedes: vec![],
                retraction: false,
            };
            State::Added(datum)
        };
        let seal = [
            source.tree.hash().as_slice(),
            &[0; crate::history::VERSION_LENGTH],
            header,
        ]
        .concat();
        let mut entries = vec![(search_key(namespace, &[]), added(seal))];
        entries.extend(changes.into_iter().map(|(suffix, value)| {
            (
                search_key(namespace, &suffix),
                value.map_or(State::Removed, added),
            )
        }));
        Self { entries }
    }

    /// Entries for the repository's conditional commit.
    pub fn into_entries(self) -> Vec<(Key, State<Datum>)> {
        self.entries
    }

    /// Check inside the writer lock, including on every CAS retry. A
    /// publication must never silently rebase onto different source data.
    pub fn stamp(
        entries: &mut [(Key, State<Datum>)],
        base: Option<&Revision>,
        version: Version,
    ) -> Result<(), DialogCorpusError> {
        for (key, value) in entries {
            if key.tag() != SEARCH_KEY_TAG || key.len() != 33 {
                continue;
            }
            let State::Added(datum) = value else { continue };
            let source = datum.blob.as_deref().and_then(|v| v.get(..32));
            if source.is_none() || source != base.map(|r| r.tree.hash().as_slice()) {
                return Err(DialogCorpusError::InvalidKey(
                    "search source changed before publication".into(),
                ));
            }
            // Keep this outside the fact claim lineage used by merge screening.
            let slot = datum
                .blob
                .as_mut()
                .and_then(|b| b.get_mut(32..32 + crate::history::VERSION_LENGTH))
                .ok_or_else(|| DialogCorpusError::InvalidKey("invalid search seal".into()))?;
            slot.copy_from_slice(&version.key_bytes());
        }
        Ok(())
    }
}

/// A merged or subsequently edited head cannot reuse either parent's seal.
pub fn search_header(datum: &Datum, version: Version) -> Option<&[u8]> {
    let record = datum.blob.as_deref()?.get(32..)?;
    record.strip_prefix(&version.key_bytes())
}
