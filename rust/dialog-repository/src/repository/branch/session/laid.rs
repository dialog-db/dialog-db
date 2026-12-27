//! The changes a [`QueryLayer`](super::QueryLayer) lays over its read,
//! with the store a query reads them from kept beside them.
//!
//! A query reads the changes laid over it from a store built of them and
//! of the metadata of the read ([`QueryLayer::overlay`](super::QueryLayer::overlay)).
//! Building the store keys every fact three times and hashes the batch,
//! and naming the rule facts it holds hashes them again: work that depends
//! on the changes and on who reads, and on nothing a query reads. So the
//! store is kept with the changes it was built of, and a layer asked
//! again, or a clone of it, reads the store the first query built.
//!
//! The changes are never edited where a store is kept of them: an edit
//! takes them to a holder of their own with no store ([`LaidChanges::edit`]), so
//! a store kept is always one built of the changes it is kept with.

use std::sync::{Arc, LazyLock};

use dialog_capability::Did;
use dialog_corpus::Changes;
use parking_lot::Mutex;

use crate::Ephemeral;
use crate::repository::ephemeral::EphemeralRevision;

/// The changes laid over a read. A clone shares them, and the store
/// built of them.
#[derive(Clone, Default)]
pub(super) struct LaidChanges(Option<Arc<Held>>);

/// The changes, and the store last built of them.
#[derive(Default)]
struct Held {
    changes: Changes,
    /// Whether every change was laid as an ordinary write
    /// ([`Overlaid`](dialog_corpus::Overlaid)), so that laying them again
    /// over a layer with none gives these changes.
    plain: bool,
    built: Mutex<Option<Built>>,
}

impl Clone for Held {
    /// The changes alone: the store is built again for a copy, which is
    /// made to be edited.
    fn clone(&self) -> Self {
        Self {
            changes: self.changes.clone(),
            plain: self.plain,
            built: Mutex::default(),
        }
    }
}

/// A store built of the changes, and what else it was built of.
struct Built {
    under: Under,
    overlay: Ephemeral,
    /// The store's revision as it was built. The store is handed to
    /// callers ([`QueryLayer::overlay`](super::QueryLayer::overlay)), and
    /// one written to since is not the store of these changes any more.
    revision: EphemeralRevision,
}

/// What a store was built of besides the changes: the metadata of the
/// read.
#[derive(Clone, PartialEq, Eq)]
pub(super) enum Under {
    /// A read of no line, whose metadata is the session's: the profile
    /// and the operator.
    Session { profile: Did, operator: Did },
    /// A read of lines, by the revision of its metadata held as a line,
    /// which names every fact of it.
    Metadata(EphemeralRevision),
}

/// No changes, for a layer that lays none.
static NONE: LazyLock<Changes> = LazyLock::new(Changes::new);

impl LaidChanges {
    /// `changes` as given, which may hold writes kept apart as the
    /// engine's.
    pub(super) fn given(changes: Changes) -> Self {
        Self(Some(Arc::new(Held {
            changes,
            plain: false,
            built: Mutex::default(),
        })))
    }

    /// The changes.
    pub(super) fn changes(&self) -> &Changes {
        match &self.0 {
            Some(held) => &held.changes,
            None => &NONE,
        }
    }

    /// The changes, to lay more over: a holder of their own, with no
    /// store built of them.
    pub(super) fn edit(&mut self) -> &mut Changes {
        let held = Arc::make_mut(self.0.get_or_insert_with(|| {
            Arc::new(Held {
                plain: true,
                ..Held::default()
            })
        }));
        held.built = Mutex::default();
        &mut held.changes
    }

    /// Lay `other` over these. Where there are none of these and
    /// `other`'s were laid as ordinary writes, they are `other`'s, shared
    /// with the store built of them.
    pub(super) fn lay(&mut self, other: LaidChanges, replay: impl FnOnce(Changes, &mut Changes)) {
        let Some(theirs) = other.0 else {
            return;
        };
        if self.0.is_none() && theirs.plain {
            self.0 = Some(theirs);
            return;
        }
        let changes = match Arc::try_unwrap(theirs) {
            Ok(held) => held.changes,
            Err(shared) => shared.changes.clone(),
        };
        replay(changes, self.edit());
    }

    /// The store built of the changes `under`, built by `build` unless
    /// the one kept was built under the same and stands as it was built.
    pub(super) fn overlay(
        &self,
        under: Under,
        build: impl FnOnce(&Changes) -> Ephemeral,
    ) -> Ephemeral {
        let Some(held) = &self.0 else {
            return build(&NONE);
        };
        if let Some(built) = held.built.lock().as_ref()
            && built.under == under
            && built.overlay.revision() == built.revision
        {
            return built.overlay.clone();
        }
        // Built outside the lock: two queries that both find none build
        // one each, of the same changes, and either is kept.
        let overlay = build(&held.changes);
        *held.built.lock() = Some(Built {
            under,
            revision: overlay.revision(),
            overlay: overlay.clone(),
        });
        overlay
    }
}
