//! The merges a branch dropped, and their records (#1507).
//!
//! A replica that settles on a rival merge drops its own ([`Pull`]
//! (crate::Pull), and the merge of a durable layer's claims). The dropped
//! merge made no claim of its own, but another replica may have taken it
//! before, and then names it as a parent. A context keeps one watermark per
//! origin, so the next revision of the dropped merge's origin stands for it
//! too: a replica that merges that revision takes the dropped merge as held,
//! and its record would be in no tree the merge reads.
//!
//! So the next revision of that origin carries the record. Until then it is
//! kept here, and in the branch's bases cell, which outlives the process.

use std::mem;
use std::sync::Arc;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_corpus::history::{Context, Edition, Origin, RevisionRecord, Version};
use dialog_effects::memory::{Publish, Resolve};
use parking_lot::RwLock;

use super::upstream::Bases;
use crate::{Branch, Cell, PublishError, ResolveError};

/// The records of the merges one branch dropped, those of its durable
/// layers among them. Every handle of the branch in one environment shares
/// it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Dropped(Arc<RwLock<Kept>>);

#[derive(Debug, Default)]
struct Kept {
    records: Vec<RevisionRecord>,
    /// Whether the records changed since the bases cell was written.
    unsaved: bool,
}

impl Dropped {
    /// Keep `records`, of the merges dropped where heads of the contexts
    /// `sides` meet and one is adopted, and forget those every side has
    /// seen: the tree of whichever head stands holds them, and so does that
    /// of every revision built on it. What the adopted head alone has seen
    /// stays, since the caller may yet leave it unadopted.
    pub(crate) fn keep<'c>(
        &self,
        records: impl IntoIterator<Item = RevisionRecord>,
        sides: impl IntoIterator<Item = &'c Context> + Clone,
    ) {
        let mut kept = self.0.write();
        let seen = |record: &RevisionRecord| {
            let version = record.version();
            sides
                .clone()
                .into_iter()
                .all(|side| side.observes(&version))
        };
        kept.records.retain(|record| !seen(record));
        for record in records {
            if !seen(&record) && !kept.records.contains(&record) {
                kept.records.push(record);
            }
        }
        kept.unsaved = true;
    }

    /// The records a revision `minted` has to carry, by the edition of the
    /// latest revision of its origin that what it is built on has seen: the
    /// dropped merges of that origin since, which `minted` comes to stand
    /// for.
    pub(crate) fn since(&self, seen: Option<Edition>, minted: &Version) -> Vec<RevisionRecord> {
        let kept = self.0.read();
        if kept.records.is_empty() {
            return Vec::new();
        }
        let carried = |version: Version| {
            version.origin == minted.origin
                && version.edition < minted.edition
                && seen.is_none_or(|seen| version.edition > seen)
        };
        kept.records
            .iter()
            .filter(|record| carried(record.version()))
            .cloned()
            .collect()
    }

    /// Bring `context`, of what the revision `minted` is built on, up to
    /// `minted`, and answer the records it has to carry ([`since`]
    /// (Self::since)). They count as revisions of its origin, as they do for
    /// a replica that finds them in its tree.
    pub(crate) fn advance(&self, context: &mut Context, minted: Version) -> Vec<RevisionRecord> {
        let origin: Origin = minted.origin;
        let seen = context.get(&origin).map(|watermark| watermark.edition);
        let carried = self.since(seen, &minted);
        context.absorb(carried.iter().map(RevisionRecord::version));
        context.record(minted);
        carried
    }

    /// Take `records`, as the bases cell holds them, for those kept, unless
    /// there are some the cell does not hold yet.
    fn load(&self, records: &[RevisionRecord]) {
        if self.0.read().records == records {
            return;
        }
        let mut kept = self.0.write();
        if !kept.unsaved {
            kept.records = records.to_vec();
        }
    }

    /// Forget every record, as a release that keeps none does: a test makes a
    /// history with a hole by it.
    #[cfg(test)]
    pub(crate) fn forget(&self) {
        *self.0.write() = Kept::default();
    }

    /// Write the records into `bases`, the bases cell of the branch, when
    /// they changed since it was written ([`Branch::save_dropped`]).
    pub(crate) async fn save<Env, E>(&self, bases: &Cell<Bases>, env: &Env) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
        E: From<PublishError> + From<ResolveError>,
    {
        let records = {
            let mut kept = self.0.write();
            if !mem::take(&mut kept.unsaved) {
                return Ok(());
            }
            kept.records.clone()
        };
        // Boxed, since every commit holds room for it and few run it.
        let saved = Box::pin(write(records, bases, env)).await;
        if saved.is_err() {
            self.0.write().unsaved = true;
        }
        saved
    }
}

async fn write<Env, E>(
    records: Vec<RevisionRecord>,
    bases: &Cell<Bases>,
    env: &Env,
) -> Result<(), E>
where
    Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
    E: From<PublishError> + From<ResolveError>,
{
    loop {
        let marker = bases.checkpoint();
        let mut held = bases.content().unwrap_or_default();
        held.keep_dropped(records.clone());
        match marker.publish(held, env).await {
            Ok(_) => return Ok(()),
            Err(PublishError::VersionMismatch { .. }) => bases.resolve().perform(env).await?,
            Err(error) => return Err(error.into()),
        };
    }
}

impl Branch {
    /// The merges this branch dropped.
    pub(crate) fn dropped(&self) -> &Dropped {
        &self.dropped
    }

    /// Take what the bases cell, as last resolved, holds of dropped merges.
    pub(crate) fn load_dropped(&self) {
        self.bases
            .inspect(|bases| self.dropped.load(bases.dropped()));
    }

    /// Write the merges dropped since the bases cell was last written into
    /// it. Before a head that drops one is published: a crash between the
    /// two leaves a record kept for a merge that still stands, which no
    /// revision carries, since what it is built on has seen it.
    pub(crate) async fn save_dropped<Env, E>(&self, env: &Env) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
        E: From<PublishError> + From<ResolveError>,
    {
        self.dropped.save(&self.bases, env).await
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use anyhow::Result;

    use super::*;

    /// The merge of `edition` a writer minted.
    fn merge(edition: u64) -> Result<RevisionRecord> {
        let origin = Origin::derive_from_identifiers(["branch:rival", "did:key:rival"]);
        let parent = Version {
            origin,
            edition: Edition::from(edition - 1),
        };
        Ok(RevisionRecord {
            format: 0,
            branch: "branch:writer".parse()?,
            issuer: "did:key:writer".to_string(),
            authority: "did:key:writer".to_string(),
            parents: vec![parent],
            skips: Vec::new(),
            signature: Vec::new(),
        })
    }

    fn seen(records: &[&RevisionRecord]) -> Context {
        let mut context = Context::new();
        for record in records {
            context.record(record.version());
        }
        context
    }

    /// A head that is about to be adopted may not be: a record it alone has
    /// seen is still wanted by the head that stands.
    #[dialog_common::test]
    fn it_forgets_only_what_every_side_has_seen() -> Result<()> {
        let (first, second, next) = (merge(3)?, merge(5)?, merge(7)?);
        let dropped = Dropped::default();
        let ours = seen(&[]);
        dropped.keep([first.clone()], [&ours]);

        let theirs = seen(&[&first]);
        dropped.keep([second.clone()], [&ours, &theirs]);
        let carried = dropped.since(None, &next.version());
        assert_eq!(carried, [first.clone(), second.clone()]);

        dropped.keep([], [&theirs]);
        assert_eq!(dropped.since(None, &next.version()), [second]);
        Ok(())
    }

    /// A revision carries the merges of its own line that lie between what
    /// it is built on has seen and itself.
    #[dialog_common::test]
    fn it_carries_the_merges_since_what_a_revision_is_built_on() -> Result<()> {
        let records = [merge(3)?, merge(5)?, merge(9)?];
        let mut other = merge(4)?;
        other.branch = "branch:other".parse()?;
        let dropped = Dropped::default();
        dropped.keep(records.iter().cloned().chain([other]), [&seen(&[])]);

        let minted = merge(7)?.version();
        let three = Some(records[0].version().edition);
        assert_eq!(dropped.since(None, &minted), records[..2]);
        assert_eq!(dropped.since(three, &minted), records[1..2]);

        let mut context = seen(&[]);
        assert_eq!(dropped.advance(&mut context, minted).len(), 2);
        let own = context.get(&minted.origin).expect("the line's own");
        assert_eq!((own.edition, own.count), (minted.edition, 3));
        Ok(())
    }
}
