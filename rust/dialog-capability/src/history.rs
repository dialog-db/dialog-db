//! The version-control identity and clock types: the plain data a revision
//! is named by.
//!
//! These live in this light crate rather than in `dialog-corpus` because
//! [`Revision`](crate::Revision) is built from them — `dialog-corpus`
//! depends on this crate, so the types its revision fields need must sit at
//! or below this layer. They carry no dependency on the search tree, the
//! storage stack, or the query engine: an [`Origin`] is a Blake3 hash, an
//! [`Edition`] is a counter, a [`Version`] pairs them, and a [`Context`] is a
//! per-origin watermark map.
//!
//! The tree-facing half of version control (the `RevisionRecord` a revision
//! writes into the fact tree, and the history key encodings) stays in
//! `dialog-corpus`, which is where the `Fact`/`Key`/`Datum` types it
//! is made of live.

mod context;
mod edition;
mod origin;
mod principal;
mod version;

pub use context::*;
pub use edition::*;
pub use origin::*;
pub use principal::*;
pub use version::*;

/// Failures the version-control identity types can raise.
#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    /// A signature did not verify, or an issuer DID was not a usable
    /// `did:key`.
    #[error("Invalid signature: {0}")]
    InvalidSignature(String),

    /// A byte reference was not a valid version or origin encoding.
    #[error("Invalid reference: {0}")]
    InvalidReference(String),

    /// A causal context could not be derived because an ancestor revision
    /// was missing from the local history.
    #[error("Incomplete history: {0}")]
    IncompleteHistory(String),

    /// A head is at a format level past what this release reads: a newer
    /// release wrote its tree in a format this one would misread, so it
    /// is not taken. Upgrading dialog reads it.
    #[error(
        "This head needs format level {level}, and this release reads up to level {reads_up_to}; upgrade dialog to read it"
    )]
    NewerFormat {
        /// The head's format level.
        level: u64,
        /// The highest level this release reads.
        reads_up_to: u64,
    },

    /// A head carries a critical format field this release does not know,
    /// so it cannot tell what its tree needs.
    #[error(
        "This head carries the critical format field {code:#x}, which this release does not know; upgrade dialog to read it"
    )]
    UnknownField {
        /// The field's code.
        code: u64,
    },

    /// A head is not of a shape this release writes, and says so by what it
    /// carries: a field this release does not know, a key of another kind,
    /// or no signature. Another release wrote it.
    #[error("This head was written by another release of dialog: {0}")]
    OtherRelease(String),
}

impl HistoryError {
    /// Whether this refuses a head because another release wrote it, rather
    /// than because it is damaged or forged. Such a head is sound to the
    /// release that wrote it, so it is never set aside or replaced.
    pub fn is_other_release(&self) -> bool {
        matches!(
            self,
            Self::NewerFormat { .. } | Self::UnknownField { .. } | Self::OtherRelease(_)
        )
    }
}
