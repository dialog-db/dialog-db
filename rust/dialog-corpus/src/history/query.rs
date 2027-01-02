use crate::reads::*;
use dialog_capability::Subject;
use dialog_effects::archive::prelude::ArchiveScope;
use std::ops::Bound;
use std::str::FromStr;
use std::sync::Arc;

use crate::Blake3Hash;
use dialog_common::Blake3Hash as NodeHash;
use futures_util::{Stream, StreamExt, TryStreamExt};

use crate::Value;
use crate::tree::CorpusExt as _;
use crate::tree::{Corpus, SPILL_LOOKAHEAD, SpillCache, fetch_spilled_cached, spill_cache};
use crate::{
    AttributeKey, AttributeKeyPart, DialogCorpusError, Entity, EntityKeyPart, Fact, Key,
    KeyViewConstruct, KeyViewMut as _, Relation, State, history_claim_range, history_key_version,
    history_region_range, history_version_range,
};
use dialog_search_tree::NoveltyOp;

use super::{Claim, History, REVISION_ATTRIBUTE, Record, RevisionRecord, Version};

/// Which history records a [`TreeHistory::select`] scan covers.
///
/// Each variant names a span of the history region that is contiguous in
/// key order, so a scan is one range walk rather than a filtered sweep.
/// The type is `non_exhaustive`: narrower spans (a version range, a causal
/// span over the revision DAG) are additive here, and matching on it must
/// stay open to them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HistorySelector {
    /// Every record in the history region.
    All,
    /// Every claim recorded by the revision identified by this version.
    At(Version),
    /// Every claim recorded by the revisions of one origin, from the first of
    /// these versions to the second, both included.
    Between(Version, Version),
}

impl From<Version> for HistorySelector {
    fn from(version: Version) -> Self {
        Self::At(version)
    }
}

impl From<&Version> for HistorySelector {
    fn from(version: &Version) -> Self {
        Self::At(*version)
    }
}

/// Verified revision records, by version (see
/// [`TreeHistory::with_record_cache`]). Shared, not copied: a cache takes the
/// room for its entries at once, and a record is large.
pub type RecordCache = dialog_search_tree::Cache<Version, Arc<RevisionRecord>>;

/// Read access to the history region of a corpus.
///
/// History records live in the same search tree as the index entries (under
/// [`HISTORY_KEY_TAG`](crate::HISTORY_KEY_TAG)), so a tree root identifies
/// the data *and* its recorded lineage: there is no separate history root to
/// carry, replicate, or merge — pulling a tree pulls its history, and
/// merging trees unions their histories.
pub struct TreeHistory<S>
where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<blob::Load>
        + ConditionalSync
        + Clone,
{
    tree: Corpus,
    store: S,
    storage: S,
    /// Memoized verified records, keyed by version. A version's record
    /// is immutable (two records claiming one version is protocol
    /// corruption), so entries never invalidate; a hit skips the tree
    /// read, the decode, and the signature verification. Share one
    /// cache across readers with
    /// [`with_record_cache`](TreeHistory::with_record_cache).
    records: RecordCache,
    /// Cached spilled value blocks, so a claim on a value that spilled
    /// out of its key reads its archive block once across lookups.
    spill: SpillCache,
}

impl<S> TreeHistory<S>
where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<blob::Load>
        + ConditionalSync
        + Clone,
{
    /// Read history from the given corpus
    pub fn new(tree: Corpus, store: S) -> Self
    where
        S: Clone,
    {
        Self {
            records: dialog_search_tree::Cache::deferred(dialog_search_tree::CACHE_CAPACITY),
            tree,
            store: store.clone(),
            storage: store,
            spill: spill_cache(),
        }
    }

    /// Read history from the corpus rooted at `root` in `catalog`.
    ///
    /// The tree is read through `store`, so repeated history lookups (the
    /// frontier reads of [`common_ancestor`](super::common_ancestor), or the
    /// skip table construction of [`extend_skips`](super::extend_skips))
    /// that re-walk the same spine are answered from whatever node cache the
    /// store keeps.
    pub fn from_root(subject: Subject, root: &Blake3Hash, store: S) -> Self {
        Self::new(Corpus::at(subject, NodeHash::from(*root)), store)
    }

    /// The record of `version` among the ops still buffered on the route
    /// to it, when one there verifies: read from what this replica holds,
    /// never from a leaf ([`PersistentTree::first_buffered`]).
    ///
    /// Only the newest buffered op of each key is considered, so a record
    /// a newer op retracted is not found here. A candidate that does not
    /// verify, or whose value spilled out of its key and would need a load
    /// to read, is passed over, and the walk to the leaf decides.
    ///
    /// [`PersistentTree::first_buffered`]: dialog_search_tree::PersistentTree::first_buffered
    async fn buffered_record(
        &self,
        version: &Version,
    ) -> Result<Option<RevisionRecord>, DialogCorpusError> {
        let the = Relation::from_str(REVISION_ATTRIBUTE)?;
        let of = version.entity();
        let start = <AttributeKey<Key> as KeyViewConstruct>::min()
            .set_attribute(AttributeKeyPart::from(&the))
            .set_entity(EntityKeyPart::from(&of))
            .into_key();
        let end = <AttributeKey<Key> as KeyViewConstruct>::max()
            .set_attribute(AttributeKeyPart::from(&the))
            .set_entity(EntityKeyPart::from(&of))
            .into_key();
        let found = self
            .tree
            .first_buffered(&start, &end, &self.storage, |key, op| {
                let NoveltyOp::Assert(State::Added(datum)) = op else {
                    return None;
                };
                let fact =
                    Fact::from_key_datum_with_value(&Key::from(key.to_vec()), &datum, None).ok()?;
                let Value::Record(bytes) = &fact.is else {
                    return None;
                };
                let record = RevisionRecord::try_from_bytes(bytes).ok()?;
                record.verify(version).ok()?;
                Some(record)
            })
            .await?;
        Ok(found)
    }

    /// Attach a shared verified-record memo (see the `records` field).
    pub fn with_record_cache(mut self, records: RecordCache) -> Self {
        self.records = records;
        self
    }

    /// The history records the selector covers, in key order (ascending by
    /// version; no record appears before one produced by an ancestor
    /// revision), each paired with the version of the revision that wrote
    /// it.
    ///
    /// Every selector names a contiguous span, so this is one range walk.
    /// Records materialize as the stream is polled — a record is parsed out
    /// of its key, and a spilled value's block fetched, only when its entry
    /// is reached — so a caller that folds the stream never holds the whole
    /// span at once. `try_collect()` for the eager `Vec`.
    ///
    /// A [`Version`] converts into a selector, so scanning one revision's
    /// claims reads `select(version)`.
    pub fn select(
        &self,
        selector: impl Into<HistorySelector>,
    ) -> impl Stream<Item = Result<(Version, Record), DialogCorpusError>> + '_ {
        // Each selector's span, as bounds the tree walk takes directly. The
        // region is inclusive on both ends (a bounded filler run tops it),
        // while a version span is half-open (an unbounded entity encoding
        // follows the prefix, so only the next prefix bounds it soundly) —
        // see `history_version_range`.
        let (min, max) = match selector.into() {
            HistorySelector::All => {
                let (min, max) = history_region_range();
                (Bound::Included(min), Bound::Included(max))
            }
            HistorySelector::At(version) => {
                let (min, max) = history_version_range(&version);
                (Bound::Included(min), Bound::Excluded(max))
            }
            HistorySelector::Between(first, last) => {
                let (min, _) = history_version_range(&first);
                let (_, max) = history_version_range(&last);
                (Bound::Included(min), Bound::Excluded(max))
            }
        };
        self.records_within((min, max))
    }

    /// The live records in a key span, in key order, their spilled values
    /// fetched ahead of the record being yielded.
    ///
    /// A claim's value that spilled out of its key is its own block, and
    /// over a hydrating store that block is a round trip: a device that
    /// has just joined a persona holds none of its history locally (the
    /// operational download leaves that region by reference), so reading
    /// one revision's claims one record at a time cost one round trip per
    /// record, strictly in sequence. The walk runs in two stages instead:
    /// entries come off the tree as before, and each one's spilled block
    /// is fetched with up to [`SPILL_LOOKAHEAD`] in flight ahead of the
    /// record being yielded, the same shape a scan of the data regions
    /// takes. An entry whose value sits in its key costs no fetch and
    /// passes straight through; order is preserved throughout.
    fn records_within(
        &self,
        span: (Bound<Key>, Bound<Key>),
    ) -> impl Stream<Item = Result<(Version, Record), DialogCorpusError>> + '_ {
        self.tree
            .stream_range(span, &self.storage)
            .try_filter_map(|entry| async move {
                // A retracted history entry is not a retraction record: it
                // is an entry erased from the region. Only live entries
                // carry records.
                Ok(match entry.value {
                    State::Added(datum) => Some((entry.key, datum)),
                    _ => None,
                })
            })
            .map(move |entry| async move {
                let (key, datum) = entry?;
                let spilled = fetch_spilled_cached(
                    &self.store,
                    &ArchiveScope::new(self.tree.subject().clone()),
                    &self.spill,
                    &key,
                )
                .await?;
                Ok((
                    history_key_version(&key)?,
                    Record::try_from_key_datum_with_value(&key, datum, spilled)?,
                ))
            })
            .buffered(SPILL_LOOKAHEAD)
    }

    /// Read history over no tree at all — the shape of a branch with no
    /// revision. There is no root to read records from, so every lookup
    /// resolves to nothing without touching storage.
    pub fn empty(subject: Subject, store: S) -> Self {
        Self::new(Corpus::empty_in(subject), store)
    }

    /// Every record in the history region, in key order (ascending by
    /// version; no record appears before one produced by an ancestor
    /// revision)
    #[deprecated(note = "use `select(HistorySelector::All)`")]
    pub async fn records(&self) -> Result<Vec<(Version, Record)>, DialogCorpusError> {
        self.select(HistorySelector::All).try_collect().await
    }
}

impl<S> History for TreeHistory<S>
where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<blob::Load>
        + ConditionalSend
        + ConditionalSync
        + Clone,
{
    async fn claims_at(
        &self,
        version: &Version,
        of: &Entity,
        the: &Relation,
    ) -> Result<Vec<Claim>, DialogCorpusError> {
        let (min, max) = history_claim_range(version, of, the);
        let stream = self.tree.stream_range(min..=max, &self.storage);
        tokio::pin!(stream);

        // The key is lossless, so `history_claim_range` is exact on
        // `(version, entity, attribute)`: every hit belongs to this claim and
        // needs no re-check (the truncated key this replaces did).
        let mut claims = Vec::new();
        while let Some(entry) = stream.try_next().await? {
            if let State::Added(datum) = entry.value {
                let spilled = fetch_spilled_cached(
                    &self.store,
                    &ArchiveScope::new(self.tree.subject().clone()),
                    &self.spill,
                    &entry.key,
                )
                .await?;
                claims.push(
                    Record::try_from_key_datum_with_value(&entry.key, datum, spilled)?
                        .claim()
                        .clone(),
                );
            }
        }
        Ok(claims)
    }

    async fn revision_record(
        &self,
        version: &Version,
    ) -> Result<Option<RevisionRecord>, DialogCorpusError> {
        // A version's record is immutable, so a memoized hit needs no
        // read and no re-verification.
        if let Some(record) = self
            .records
            .get_or_fetch::<_, DialogCorpusError>(version, async |_| Ok(None))
            .await?
        {
            return Ok(Some(Arc::unwrap_or_clone(record)));
        }

        // A record minted a moment ago rides a buffer on the route to its
        // key, above a leaf this replica may never have read: a commit
        // writes its record there, and only a flush pushes it down into a
        // leaf (which the flush then holds). One there that verifies is
        // the record of this version, since two valid records cannot share
        // one, so the leaf need not be read.
        if let Some(record) = self.buffered_record(version).await? {
            self.records.insert(*version, Arc::new(record.clone()));
            return Ok(Some(record));
        }

        // The record is a fact on the version-derived entity under the
        // reserved attribute, stored in the attribute-ordered index
        // only (the one ordering the query layer's projection rules
        // scan). Scan the (attribute, entity) prefix there; fall back
        // to the entity-ordered index for trees written before records
        // were single-ordered. A tree written before revisions were
        // named `revision:` holds the record under the older name, so
        // that one is read when the current one has nothing.
        let the = Relation::from_str(REVISION_ATTRIBUTE)?;
        let mut candidates = self
            .tree
            .clone()
            .select_record(self.store.clone(), &version.entity(), &the)
            .await?;
        if candidates.is_empty() {
            candidates = self
                .tree
                .clone()
                .select_record(self.store.clone(), &version.legacy_entity(), &the)
                .await?;
        }
        // Tree blocks may have arrived from an untrusted peer; a record
        // only counts if it vouches for itself — issuer signature valid,
        // and derived version matching the slot it was found at. A
        // candidate that fails is SKIPPED, not fatal: a hostile peer can
        // plant a second, garbage-signed record at a genuine slot (same
        // lineage/issuer/parents derive the same version), and one bad
        // candidate must not veto the good one. Only when no candidate
        // verifies does a failure surface: that one is another release's,
        // where one is, and the first otherwise.
        let mut failure = None;
        for fact in candidates {
            if let Value::Record(bytes) = &fact.is {
                match RevisionRecord::read(bytes, version) {
                    Ok(record) => {
                        self.records.insert(*version, Arc::new(record.clone()));
                        return Ok(Some(record));
                    }
                    Err(error @ DialogCorpusError::OtherRelease(_)) => failure = Some(error),
                    Err(error) => failure = failure.or(Some(error)),
                }
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(None),
        }
    }
}
