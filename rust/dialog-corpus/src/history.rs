//! Version control primitives grounded in the revision DAG.
//!
//! This module implements the causal encoding described in
//! `notes/version-control.md`. Instead of deriving causal position from a
//! logical counter that is local to a repository's synchronization history
//! (see `notes/divergence-clock.md`), causal position is derived from the
//! structure of the revision DAG itself:
//!
//! - [`Edition`] is the count of revisions in the causal chain leading to a
//!   revision — a Lamport timestamp, comparable across repository boundaries.
//! - [`Origin`] is a repository-scoped identity for an issuer, derived as
//!   `Blake3(issuer + subject)`.
//! - [`Version`] pairs the two into a compact revision identifier that sorts
//!   naturally by causal depth.
//! - [`Cause`] is a set of [`Version`]s identifying the prior claims (or
//!   parent revisions) superseded by a claim (or revision).
//! - [`Revision`] is a signed, content-addressed record of a commit.
//! - [`causality`] implements the tiered conflict detection over a
//!   [`History`] index, determining whether two claims on the same
//!   `(entity, attribute)` are causally ordered or concurrent.

// The identity and clock half of version control lives in dialog-capability
// (Revision's fields are built from it, and dialog-corpus depends on that
// crate). Re-exported here so this module remains the single import site.
pub use dialog_capability::history::{
    Authority, Context, EDITION_CEILING, EDITION_LENGTH, Edition, HistoryError, Issuer,
    ORIGIN_LENGTH, Origin, Signature, VERSION_LENGTH, Version, Watermark, ed25519_key_of,
    verify_issuer_signature,
};
mod cause;
pub use cause::*;
pub(crate) mod named;

// A LEGACY revision type predating the split into the signed head
// (`dialog_capability::Revision`) and the in-tree `RevisionRecord`. It
// derives its origin WITHOUT the branch scope (`Origin::derive`) — a
// derivation the live paths must never use, since two branches advanced
// by one issuer would mint colliding versions — and signs a different
// payload. It survives only as the fixture type of this module's unit
// tests (`MemoryHistory` stores it); nothing outside the tests may
// reach it.
#[cfg(test)]
mod revision;
#[cfg(test)]
pub use revision::*;

mod claim;
pub use claim::*;

#[cfg(test)]
mod key;
#[cfg(test)]
pub use key::*;

mod causality;
pub use causality::*;

mod context;
pub use context::*;

mod region;
pub use region::*;

mod memo;
pub use memo::*;

// An in-memory `History` used by the unit tests in this module. The durable
// implementation is [`TreeHistory`], which reads the history region of the
// corpus itself (see [`crate::history_key`] for the key layout).
#[cfg(test)]
mod memory;
#[cfg(test)]
pub use memory::*;

mod record;
pub use record::*;

mod query;
pub use query::*;

mod skip;
pub use skip::*;

mod walked;
pub use walked::*;

mod log;
pub use log::*;

mod revision_record;
pub use revision_record::*;

/// The attribute under which a repository's revision lineage claims are
/// recorded. The claim's entity is the repository DID and its value is the
/// content-addressed entity of the [`Revision`].
pub const REVISION_ATTRIBUTE: &str = "dialog.db/revision";

#[cfg(test)]
mod invariants;
#[cfg(test)]
mod tests;

impl From<HistoryError> for crate::DialogCorpusError {
    fn from(error: HistoryError) -> Self {
        match error {
            HistoryError::InvalidSignature(message) => Self::InvalidSignature(message),
            HistoryError::IncompleteHistory(message) => Self::IncompleteHistory(message),
            HistoryError::InvalidReference(message) => Self::InvalidKey(message),
            HistoryError::NewerFormat { level, reads_up_to } => {
                Self::NewerFormat { level, reads_up_to }
            }
            HistoryError::UnknownField { code } => Self::UnknownField { code },
            HistoryError::OtherRelease(message) => Self::OtherRelease(message),
        }
    }
}
