use crate::DialogCorpusError;

use super::Version;

/// What a walk of a history answers, with the revisions that the history
/// names and holds no record of.
///
/// A stored history can have such a hole: a replica that dropped its own
/// merge for a rival one leaves a history whose later revisions stand for
/// that merge without its record, and a peer that took the merge names it.
/// The walk goes on past it and answers for the rest.
///
/// The answer is not to be had without deciding about the holes. A caller
/// that needs all of a history, as one that admits revisions by what they
/// state does, takes it with [`whole`](Self::whole), which fails where a
/// revision is missing. One that can do with less takes it apart with
/// [`into_parts`](Self::into_parts), and holds what is missing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "a walk can be missing revisions"]
pub struct Walked<T> {
    found: T,
    missing: Vec<Version>,
}

impl<T> Walked<T> {
    /// What a walk `found`, and the revisions `missing` from it.
    pub fn new(found: T, missing: Vec<Version>) -> Self {
        Self { found, missing }
    }

    /// The revisions that the history names and holds no record of. What
    /// they state is not known, and neither is any ancestor that only they
    /// lead to.
    pub fn missing(&self) -> &[Version] {
        &self.missing
    }

    /// The answer, if no revision is missing from it; otherwise
    /// [`IncompleteHistory`](DialogCorpusError::IncompleteHistory), naming
    /// those that are.
    pub fn whole(self) -> Result<T, DialogCorpusError> {
        if self.missing.is_empty() {
            return Ok(self.found);
        }
        let missing: Vec<String> = self.missing.iter().map(Version::to_string).collect();
        Err(DialogCorpusError::IncompleteHistory(missing.join(", ")))
    }

    /// The answer for the revisions that have a record, and those that have
    /// none.
    pub fn into_parts(self) -> (T, Vec<Version>) {
        (self.found, self.missing)
    }
}
