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
    /// What changed since the bases cell was written. Another handle may
    /// have written the cell meanwhile, so this is applied to what it holds
    /// rather than `records` put in its place.
    unsaved: Unsaved,
}

/// The records kept and those forgotten since the bases cell was written.
#[derive(Debug, Default, Clone)]
struct Unsaved {
    kept: Vec<RevisionRecord>,
    forgotten: Vec<Version>,
}

impl Unsaved {
    fn is_empty(&self) -> bool {
        self.kept.is_empty() && self.forgotten.is_empty()
    }

    /// `held`, as the bases cell holds them, with this change.
    fn applied(&self, held: &[RevisionRecord]) -> Vec<RevisionRecord> {
        let stays = |record: &&RevisionRecord| !self.forgotten.contains(&record.version());
        let mut records: Vec<_> = held.iter().filter(stays).cloned().collect();
        for record in &self.kept {
            if !records.contains(record) {
                records.push(record.clone());
            }
        }
        records
    }

    /// This change followed by `later`.
    fn then(mut self, later: Unsaved) -> Self {
        let forgets = |record: &RevisionRecord| later.forgotten.contains(&record.version());
        self.kept.retain(|record| !forgets(record));
        self.kept.extend(later.kept);
        self.forgotten.extend(later.forgotten);
        self
    }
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
        let mut later = Unsaved::default();
        let forgotten = kept.records.iter().filter(|record| seen(record));
        later.forgotten = forgotten.map(RevisionRecord::version).collect();
        for record in records {
            if !seen(&record) && !kept.records.contains(&record) {
                later.kept.push(record);
            }
        }
        kept.records = later.applied(&kept.records);
        kept.unsaved = mem::take(&mut kept.unsaved).then(later);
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

    /// The records a merge has to carry that names `base` or a revision built
    /// on it, where `context`, of all else it is made of, has not seen
    /// `base`: `base` if it is a merge its writer dropped, and those `base`
    /// carried.
    pub(crate) fn behind(&self, base: &Version, context: &Context) -> Vec<RevisionRecord> {
        let kept = self.0.read();
        let carried = |version: Version| {
            version.origin == base.origin
                && version.edition <= base.edition
                && !context.observes(&version)
        };
        let records = kept.records.iter();
        records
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

    /// Take `records`, as the bases cell holds them, for those kept, with
    /// what changed here since the cell was written.
    fn load(&self, records: &[RevisionRecord]) {
        if self.0.read().records == records {
            return;
        }
        let mut kept = self.0.write();
        kept.records = kept.unsaved.applied(records);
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
        let change = {
            let mut kept = self.0.write();
            if kept.unsaved.is_empty() {
                return Ok(());
            }
            mem::take(&mut kept.unsaved)
        };
        // Boxed, since every commit holds room for it and few run it.
        let saved = Box::pin(write(&change, bases, env)).await;
        let mut kept = self.0.write();
        match saved {
            Ok(records) => {
                kept.records = kept.unsaved.applied(&records);
                Ok(())
            }
            Err(error) => {
                kept.unsaved = change.then(mem::take(&mut kept.unsaved));
                Err(error)
            }
        }
    }
}

/// Apply `change` to the records `bases` holds, and answer those it holds
/// then.
async fn write<Env, E>(
    change: &Unsaved,
    bases: &Cell<Bases>,
    env: &Env,
) -> Result<Vec<RevisionRecord>, E>
where
    Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
    E: From<PublishError> + From<ResolveError>,
{
    loop {
        let marker = bases.checkpoint();
        let mut held = bases.content().unwrap_or_default();
        let records = change.applied(held.dropped());
        if records == held.dropped() {
            return Ok(records);
        }
        held.keep_dropped(records.clone());
        match marker.publish(held, env).await {
            Ok(_) => return Ok(records),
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

    use std::collections::BTreeMap;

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
            rest: BTreeMap::new(),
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
