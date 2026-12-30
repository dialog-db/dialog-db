//! Observed-remove screening for merge differentials.
//!
//! A pull merges by integrating the *upstream's* changes since the sync
//! base onto the *local* tree. Raw tree integration alone cannot express
//! deletion semantics — the active indexes carry no tombstones — so the
//! incoming differential is screened before integration (see
//! `notes/version-control.md`):
//!
//! - **R1** — an incoming live claim the receiver has *observed* (its
//!   producing revision is in the local head's ancestry) is never
//!   re-applied: if the local cache still holds it, there is nothing to
//!   do; if it no longer does, some record in the local log covered it,
//!   and applying it would resurrect a deletion. Unobserved claims are
//!   news and pass through (a same-key contest between two unobserved
//!   byte-variants of the same fact falls to the tree's deterministic
//!   hash race — both assert the same value).
//! - **R2** — incoming removes of an entry the upstream no longer holds
//!   pass through; the tree's byte-guarded remove (only delete what
//!   matches exactly) is already the correct observed-remove rule. An
//!   entry the upstream *changed*, which a differential says as a remove
//!   and an add at one key, is not removed: the versions of it that went
//!   are retired by R3, and those that stay are not news.
//! - **R3** — incoming history records that *cover* claims (a
//!   retraction's `cause`, a replace's `supersedes`) are applied to the
//!   local live set: for each covered version still live locally, a
//!   guarded remove is emitted. This is how a deletion reaches a replica
//!   whose sync base never covered the fact (e.g. an empty-base pull),
//!   with no tombstone anywhere. A record takes out the value it retracts
//!   or replaced and no other that the same commit wrote ([`taken`]).
//!
//! # Two passes, in this order
//!
//! Coverage must land before data: an incoming re-assert and the
//! retraction it supersedes can arrive in one delta, and if the data
//! change were integrated first it would contest a slot that R3 is
//! about to clear — letting an arbitrary race decide what causality
//! already decided. The merge therefore integrates the **history
//! region first** ([`screen_history`]: record appends + R3 removes
//! against the pre-merge snapshot), then the **data regions**
//! ([`screen_data`]: R1). Region scoping rides the key tags: history
//! keys sort under [`HISTORY_KEY_TAG`], data under the
//! entity/attribute/value (and blob) tags.
//!
//! Every rule is O(1) per changed key, and the screen reads only the
//! receiver's own snapshot and context — nothing about the sender's
//! state beyond the differential itself.

use crate::reads::*;
use core::ops::RangeInclusive;
use dialog_capability::Provider;
use dialog_effects::archive::prelude::ArchiveScope;
use std::collections::{BTreeSet, HashMap};
use std::iter::repeat_n;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use dialog_common::ConditionalSync;
use dialog_search_tree::{
    Change, ConditionalSendFuture, DialogSearchTreeError, Differential, Entry,
};
use futures_util::future::try_join_all;

use crate::Value;
use crate::history::{
    Context, Edition, Origin, REVISION_ATTRIBUTE, RevisionRecord, VERSION_LENGTH, Version,
};
use crate::key::ValueReference;
use crate::key::varkey::{ValueRef, build_key, parse_key, parse_key_ref, record_cell, unparsed};
use crate::model::decode_value;
use crate::tree::Corpus;
use crate::tree::fetch_spilled;
use crate::version_prefix;
use crate::{
    ATTRIBUTE_KEY_TAG, AttributeKeyPart, BLOB_KEY_TAG, CONTEXT_KEY_TAG, COVERAGE_KEY_TAG, Datum,
    ENTITY_KEY_TAG, EntityKey, EntityKeyPart, HISTORY_KEY_TAG, Key, KeyViewConstruct,
    KeyViewMut as _, State, VALUE_KEY_TAG, encode_bytes,
};

/// The full key span of one region tag.
fn tag_span(tag: u8) -> RangeInclusive<Key> {
    // Variable-length keys: every key under `tag` begins with that byte, so
    // the region runs from the bare tag to the tag followed by a run of
    // `0xFF`. `KEY_SPAN_FILLER` bytes of it exceeds any real key's length,
    // and a longer key with the same prefix still sorts below it.
    let lo = vec![tag];
    let mut hi = vec![tag];
    hi.extend(repeat_n(u8::MAX, KEY_SPAN_FILLER));
    Key::from(lo)..=Key::from(hi)
}

/// Filler length for an open-ended key span bound. A key never reaches this
/// many trailing `0xFF` bytes, so a bound built this way is above every key
/// sharing its prefix.
const KEY_SPAN_FILLER: usize = 64;

/// The bottom of the key space: the empty key sorts below every other.
fn bottom_key() -> Key {
    Key::from(Vec::new())
}

/// The top of the key space.
fn top_key() -> Key {
    Key::from(vec![u8::MAX; KEY_SPAN_FILLER])
}

/// The history-side key ranges for the first merge pass: the history
/// region itself plus the coverage region that mirrors its covering
/// records (compact, value-free entries whose only purpose is to make
/// "every deletion or replacement since the sync base" enumerable as a
/// scoped diff, without streaming the value-bearing assert records).
/// Coverage entries screen like any append-only records; the R3 slot
/// scans fire from the history records, so the mirror never doubles the
/// coverage work.
pub fn history_scope() -> [RangeInclusive<Key>; 2] {
    [tag_span(HISTORY_KEY_TAG), tag_span(COVERAGE_KEY_TAG)]
}

/// The key range of the history records that `origin` wrote after its edition
/// `after`, or from its first one, up to its edition `last` inclusive.
///
/// Two trees that both hold these revisions of one writer hold the same
/// records in it.
pub fn written_scope(
    origin: &Origin,
    after: Option<Edition>,
    last: Edition,
) -> RangeInclusive<Key> {
    let bound = |edition| {
        let mut key = vec![HISTORY_KEY_TAG];
        key.extend(version_prefix(&Version::new(*origin, edition)));
        key
    };
    let lo = bound(after.map_or(Edition::GENESIS, |after| after.successor()));
    let mut hi = bound(last);
    hi.extend(repeat_n(u8::MAX, KEY_SPAN_FILLER));
    Key::from(lo)..=Key::from(hi)
}

/// [`written_scope`] with the range that mirrors those of its records that
/// cover claims.
pub fn written_scopes(
    origin: &Origin,
    after: Option<Edition>,
    last: Edition,
) -> [RangeInclusive<Key>; 2] {
    let written = written_scope(origin, after, last);
    let mirrored = |key: &Key| {
        let mut key = key.as_ref().to_vec();
        key[0] = COVERAGE_KEY_TAG;
        Key::from(key)
    };
    let mirror = mirrored(written.start())..=mirrored(written.end());
    [written, mirror]
}

/// The entire key space as one range, for computing an unscoped tree
/// difference through the scoped API.
pub fn full_scope() -> [RangeInclusive<Key>; 1] {
    [bottom_key()..=top_key()]
}

/// The coverage region's key range: the compact mirror of covering
/// records, enumerated by graft repair.
pub fn coverage_scope() -> [RangeInclusive<Key>; 1] {
    [tag_span(COVERAGE_KEY_TAG)]
}

/// The context region's key range: one watermark per origin the tree's
/// head has observed (see [`context_key`](crate::context_key)).
///
/// No merge pass integrates it. Every head minted by a merge writes the
/// region entries it changes directly
/// ([`region_writes`](crate::history::region_writes)), so the screens
/// never see a context entry, and a graft's contested spans leave it out
/// ([`without_context`]).
pub fn context_scope() -> [RangeInclusive<Key>; 1] {
    [tag_span(CONTEXT_KEY_TAG)]
}

/// `spans` with the context region cut out of each, for a merge pass that
/// integrates entries: the region is written whole by the head the merge
/// mints, never merged entry by entry.
pub fn without_context(spans: Vec<RangeInclusive<Key>>) -> Vec<RangeInclusive<Key>> {
    let [region] = context_scope();
    let (low, high) = (region.start().clone(), region.end().clone());
    let mut kept = Vec::with_capacity(spans.len());
    for span in spans {
        let (start, end) = span.into_inner();
        if end < low || start > high {
            kept.push(start..=end);
            continue;
        }
        if start < low
            && let Some(below) = predecessor_of(&low)
        {
            kept.push(start.clone()..=below);
        }
        if end > high
            && let Some(above) = key_successor(&high)
        {
            kept.push(above..=end);
        }
    }
    kept
}

/// Convert conservative divergence bounds (as reported by
/// [`TreeDifference::divergent_bounds`](dialog_search_tree::TreeDifference::divergent_bounds))
/// into inclusive spans: an absent lower bound starts at the bottom of
/// the key space, and an exclusive lower bound becomes the successor
/// key.
pub fn spans_from_bounds(bounds: Vec<(Vec<u8>, Option<Vec<u8>>)>) -> Vec<RangeInclusive<Key>> {
    bounds
        .into_iter()
        .filter_map(|(lower, upper)| {
            // `lower` is the frontier node's separator: an INCLUSIVE lower
            // bound (the smallest key the node can hold). `upper` is the next
            // node's separator, which sorts strictly above this node's maximum
            // key, so the span ends just below it. The last node has no
            // successor and runs to the top of the key space.
            let start = Key::from(lower);
            let end = match upper {
                Some(next) => predecessor_of(&Key::from(next))?,
                None => top_key(),
            };
            (start <= end).then_some(start..=end)
        })
        .collect()
}

/// The data regions' key ranges (EAV/AEV/VAE and the blob index), for
/// scoping the second merge pass.
pub fn data_scope() -> [RangeInclusive<Key>; 2] {
    let lo = vec![ENTITY_KEY_TAG];
    let mut hi = vec![VALUE_KEY_TAG];
    hi.extend(repeat_n(u8::MAX, KEY_SPAN_FILLER));
    [Key::from(lo)..=Key::from(hi), tag_span(BLOB_KEY_TAG)]
}

/// The entity-ordered key span of the `(entity, attribute)` slot a
/// history record speaks about — the range R3 scans for covered claims.
///
/// Coverage matches claims by *version*, not by the record's own value:
/// a replace record supersedes claims of **other** values, and data keys
/// embed the value hash, so the covered claims live at different keys
/// than the record's. The whole slot must be scanned.
///
/// The slot is named by the entity and attribute bytes of the record's
/// key, read as they are and never as an [`Entity`](crate::Entity) or a
/// [`Relation`](crate::Relation): a claim is keyed by the same bytes, so a
/// record whose entity or attribute this release does not read, or whose
/// value type it does not know, still covers the claims its writer meant.
/// `None` when `key` is not a history or coverage key, or its entity or
/// attribute does not read.
pub fn coverage_range(key: &Key) -> Option<RangeInclusive<Key>> {
    let (entity, attribute) = record_cell(key.as_ref())?;
    let start = <EntityKey<Key> as KeyViewConstruct>::min()
        .set_entity(EntityKeyPart(&entity))
        .set_attribute(AttributeKeyPart(&attribute))
        .into_key();
    let end = <EntityKey<Key> as KeyViewConstruct>::max()
        .set_entity(EntityKeyPart(&entity))
        .set_attribute(AttributeKeyPart(&attribute))
        .into_key();
    Some(start..=end)
}

/// The keys of the claim stored at `key`, an entity-ordered key of a slot
/// a record covers, at the entity, attribute and value orderings: what a
/// covering record retires or rewrites. `None` when `key` does not parse,
/// such as a claim of a value type this release does not know: its other
/// orderings cannot be read off it, so it is left as it is (and passed
/// over, [`pass_over`](crate::pass_over)).
pub fn covered_keys(key: &Key) -> Option<[Key; 3]> {
    let Some(mut parts) = parse_key(key.as_ref()) else {
        crate::pass_over(Some(key.as_ref()), unparsed(key.as_ref()));
        return None;
    };
    parts.tag = ATTRIBUTE_KEY_TAG;
    let attribute = Key::from(build_key(&parts));
    parts.tag = VALUE_KEY_TAG;
    let value = Key::from(build_key(&parts));
    Some([key.clone(), attribute, value])
}

/// An entry of the receiver a covering record takes writes out of.
pub struct Covered {
    /// Its entity-ordered key.
    pub key: Key,
    /// What it holds.
    pub held: Datum,
    /// The versions of it the record takes out.
    pub taken: Vec<Version>,
}

/// What is left of the entries that several records cover, each settled
/// against one state of the receiver: an entry by its entity-ordered key,
/// with the claims of it no record takes out, or nothing when they take out
/// all. An entry several records cover is one of these, less what each takes.
pub fn surviving(covered: impl IntoIterator<Item = Covered>) -> Vec<(Key, Option<Datum>)> {
    let mut left: Vec<(Key, Option<Datum>)> = Vec::new();
    let mut at: HashMap<Key, usize> = HashMap::new();
    for Covered { key, held, taken } in covered {
        match at.get(&key) {
            Some(&at) => {
                let standing = left[at].1.take();
                left[at].1 = standing.and_then(|standing| standing.retire_covered(&taken));
            }
            None => {
                at.insert(key.clone(), left.len());
                left.push((key, held.retire_covered(&taken)));
            }
        }
    }
    left
}

/// The entries of `named` that `record` takes out, each with the versions of
/// it that go: those the record names, less those it names for another value.
///
/// A record names what it covers by version, and a version is a commit, which
/// may have written several values of the cell. A retraction takes out the
/// value its key holds. The entry of another value that stands at a version
/// it names is taken out only when that version did not write the retracted
/// value: then the record is one of a commit that replaced the entry and
/// retracted what it had put there, folded into one, and names the version
/// for the entry. When the version did write the retracted value, the record
/// names it for that value, and the entry stays.
///
/// The record of an assertion holds another value than the one it replaced,
/// so it says which it takes out ([`Named`](crate::history::named::Named)),
/// and so does the folded record of a retraction above.
/// One of a release that did not say it takes out every entry standing at a
/// version it names (#1419).
///
/// `named` is every entry of the record's cell ([`coverage_range`]) the
/// receiver holds that stands at a version the record names
/// ([`Datum::names`]), by its entity-ordered key. An entry standing at a
/// version was written by it, so where the retracted value still stands there
/// this settles whether the version wrote it, and nothing is read. That is
/// what a receiver which has not met the retraction holds.
///
/// `tree` answers for the rest from its history, which holds every version
/// `record` names and an entry stands at: it is the receiver's, which has seen
/// what it holds, or that of the side the record comes from, whose author saw
/// what they withdrew.
pub async fn taken<Backend>(
    record: (&Key, &Datum),
    named: Vec<(Key, Datum)>,
    tree: &Corpus,
    storage: &Backend,
) -> Result<Vec<Covered>, DialogSearchTreeError>
where
    Backend: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Clone,
{
    let settled = Settled::from_entries(record, named);
    if settled.unsettled.is_empty() {
        return Ok(settled.covered);
    }
    settled.by_history(record.0, tree, storage).await
}

/// What the entries a record names say of what it takes out.
struct Settled {
    /// The entries of the retracted value, and those the record takes out
    /// unless a version of `unsettled` wrote the retracted value.
    covered: Vec<Covered>,
    /// The versions named that stand on another value, and that the entries
    /// do not show to have written the retracted one.
    unsettled: Vec<Version>,
}

impl Settled {
    fn from_entries((record_key, record): (&Key, &Datum), named: Vec<(Key, Datum)>) -> Self {
        // The versions known to have written the retracted value.
        let wrote: Vec<Version> = named
            .iter()
            .filter(|(key, _)| record.retraction && is_of_record(record_key, key))
            .flat_map(|(_, held)| held.versions().copied())
            .collect();
        let named_by = record.named();
        let mut settled = Self {
            covered: Vec::with_capacity(named.len()),
            unsettled: Vec::new(),
        };
        for (key, held) in named {
            let mut taken: Vec<Version> = held
                .versions()
                .filter(|version| record.supersedes.contains(version))
                .copied()
                .collect();
            if let Some(named) = named_by {
                let own = is_of_record(record_key, &key);
                if !(if own { named.own } else { named.takes(&key) }) {
                    continue;
                }
            } else if record.retraction && !is_of_record(record_key, &key) {
                taken.retain(|version| !wrote.contains(version));
                for version in &taken {
                    if !settled.unsettled.contains(version) {
                        settled.unsettled.push(*version);
                    }
                }
            }
            if !taken.is_empty() {
                settled.covered.push(Covered { key, held, taken });
            }
        }
        settled
    }

    /// Settles the rest by the history `tree` holds.
    ///
    /// Few records come here, so the future is boxed: what it holds, a merge
    /// would hold for every record it screens. Its type is erased, so that
    /// the reads in it add nothing to the type of every future above.
    fn by_history<'a, Backend>(
        self,
        record_key: &'a Key,
        tree: &'a Corpus,
        storage: &'a Backend,
    ) -> ByHistory<'a>
    where
        Backend: Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Clone,
    {
        Box::pin(async move {
            let wrote = wrote_retracted(record_key, self.unsettled, tree, storage).await?;
            let mut covered = self.covered;
            covered.retain_mut(|Covered { key, taken, .. }| {
                if !is_of_record(record_key, key) {
                    taken.retain(|version| !wrote.contains(version));
                }
                !taken.is_empty()
            });
            Ok(covered)
        })
    }
}

/// The future of [`Settled::by_history`].
type ByHistory<'a> =
    Pin<Box<dyn ConditionalSendFuture<Output = Result<Vec<Covered>, DialogSearchTreeError>> + 'a>>;

/// Whether the entry at `key` holds the value of the record at `record_key`,
/// the one a retraction retracts, for an entry of the cell the record is of.
fn is_of_record(record_key: &Key, key: &Key) -> bool {
    if record_key.as_ref().first() == Some(&HISTORY_KEY_TAG) {
        key.as_ref().get(1..) == record_key.as_ref().get(RECORDED_CLAIM..)
    } else {
        // Of the value, a coverage record holds its hash, marked with its type.
        ValueReference::of(key).is_some_and(|value| value.is_covered_by(record_key))
    }
}

/// The ones of `versions` that wrote the value the retraction at `record_key`
/// retracts, by the history `tree` holds. The versions are asked for
/// together, as none depends on another.
async fn wrote_retracted<Backend>(
    record_key: &Key,
    versions: Vec<Version>,
    tree: &Corpus,
    storage: &Backend,
) -> Result<Vec<Version>, DialogSearchTreeError>
where
    Backend: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Clone,
{
    let retracted = match record_key.as_ref().get(RECORDED_CLAIM..) {
        None => return Ok(Vec::new()),
        Some(claim) if record_key.as_ref().first() == Some(&HISTORY_KEY_TAG) => {
            vec![claim.to_vec()]
        }
        // The record a coverage record mirrors holds the value.
        Some(_) => retractions_beside(record_key, tree, storage).await?,
    };
    let asked = versions.iter().flat_map(|version| {
        retracted.iter().map(move |claim| async move {
            let mut written = vec![HISTORY_KEY_TAG];
            written.extend_from_slice(&version_prefix(version));
            written.extend_from_slice(claim);
            let record = tree.get(&Key::from(written), storage).await?;
            let wrote = matches!(record, Some(State::Added(record)) if !record.retraction);
            Ok::<_, DialogSearchTreeError>(wrote.then_some(*version))
        })
    });
    let wrote = try_join_all(asked).await?;
    Ok(wrote.into_iter().flatten().collect())
}

/// Where the claim a history record's key speaks about starts in it, after
/// the tag and the version. From there on it is, byte for byte, what the
/// entity-ordered key of the claim holds after its tag.
const RECORDED_CLAIM: usize = 1 + VERSION_LENGTH;

/// The claim that the coverage record at `key` retracts, as the bytes its keys
/// share ([`RECORDED_CLAIM`]), by the record it mirrors. For one of a release
/// that did not say of which type the value is, every claim of the cell that
/// the same revision retracted.
async fn retractions_beside<Backend>(
    key: &Key,
    tree: &Corpus,
    storage: &Backend,
) -> Result<Vec<Vec<u8>>, DialogSearchTreeError>
where
    Backend: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Clone,
{
    let Some((entity, attribute)) = record_cell(key.as_ref()) else {
        return Ok(Vec::new());
    };
    let mut start = vec![HISTORY_KEY_TAG];
    start.extend_from_slice(&key.as_ref()[1..RECORDED_CLAIM]);
    encode_bytes(&entity, &mut start);
    encode_bytes(&attribute, &mut start);
    let mut end = start.clone();
    end.extend(repeat_n(u8::MAX, KEY_SPAN_FILLER));
    let records = tree.stream_range(Key::from(start)..=Key::from(end), storage);
    futures_util::pin_mut!(records);
    let mut retracted = Vec::new();
    while let Some(entry) = futures_util::StreamExt::next(&mut records).await {
        let entry = entry?;
        if matches!(&entry.value, State::Added(record) if record.retraction) {
            let claim = entry.key.as_ref()[RECORDED_CLAIM..].to_vec();
            if ValueReference::of(&entry.key).is_some_and(|value| value.is_named_by(key)) {
                return Ok(vec![claim]);
            }
            retracted.push(claim);
        }
    }
    Ok(retracted)
}

/// How many records [`screen_history`] screens ahead of the one it is
/// emitting, and how many a graft repairs by together. Each covering
/// record's slot scan is a read of the receiver's tree, which over a partial
/// replica is a round trip, and what the scan leaves open is one of the
/// history ([`taken`]). Screened one at a time they would cost one round trip
/// each, in a row, and screened a few at a time one for every few. All of
/// them are read in the end, so asking for more at once asks for nothing
/// more, and a remote is still sent no more at once than the window of the
/// scheduler its reads go through.
pub const SCREEN_LOOKAHEAD: usize = 256;

/// Screen the **history-region** slice of an incoming merge
/// differential: every record appends (history keys are unique and
/// immutable — never contested), and each *covering* record (a
/// retraction, or a replace with a non-empty supersedes set) emits
/// guarded removes for the covered claims still live in the receiver's
/// snapshot (R3). Run — and integrate — before the data pass.
///
/// Records are screened [`SCREEN_LOOKAHEAD`] ahead: each one's slot scan
/// is independent of the others', so they run concurrently, while the
/// screened changes are emitted in the records' own order (a record's
/// append precedes the removes it causes, and records keep their stream
/// order), which is what the integrate that follows relies on.
///
/// A place among those screened is as large as the largest future it can
/// hold, and most records cover nothing. Those that do have their scan
/// boxed, so that the others do not each allocate the room for one.
pub fn screen_history<'a, Backend, C>(
    changes: C,
    local: Corpus,
    storage: Backend,
) -> impl Differential<Key, State<Datum>> + 'a
where
    Backend: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Clone
        + dialog_common::ConditionalSync
        + 'a,
    C: Differential<Key, State<Datum>> + 'a,
{
    use futures_util::future::{Either, ready};
    use futures_util::{StreamExt as _, TryStreamExt as _, stream};

    // Boxed, as what it reads is (`PersistentTree::compare_within`).
    Box::pin(
        changes
            .map(move |change| match change {
                Ok(Change::Add(entry)) if covers(&entry) => {
                    let local = local.clone();
                    let storage = storage.clone();
                    Either::Right(Box::pin(async move {
                        screen_record(entry, &local, &storage).await
                    }))
                }
                // A history key vanishing from the upstream would mean history
                // was rewritten; the guarded remove makes it a no-op unless our
                // copy matches theirs byte for byte.
                change => Either::Left(ready(change.map(Screened::plain))),
            })
            .buffered(SCREEN_LOOKAHEAD)
            .map_ok({
                let mut retired = Retired::default();
                move |screened| stream::iter(retired.settle(screened).into_iter().map(Ok))
            })
            .try_flatten(),
    )
}

/// Whether `entry` is a record that covers claims: one of the history
/// region whose supersedes set is non-empty (a retraction's cause and a
/// replace's superseded priors both land there, see `Record::into_entry`).
/// A genesis retraction covers nothing and needs no scan.
fn covers(entry: &Entry<Key, State<Datum>>) -> bool {
    matches!(&entry.value, State::Added(datum)
        if entry.key.as_ref().first() == Some(&HISTORY_KEY_TAG)
            && !datum.supersedes.is_empty())
}

/// The screening of a record that [`covers`] claims: the record itself, with
/// what it covers that is still live in `local`. Self-contained, so
/// [`screen_history`] can run several at once.
async fn screen_record<Backend>(
    entry: Entry<Key, State<Datum>>,
    local: &Corpus,
    storage: &Backend,
) -> Result<Screened, DialogSearchTreeError>
where
    Backend: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Clone
        + dialog_common::ConditionalSync,
{
    // The slot a record covers is named by its KEY (entity and attribute
    // live there now).
    let record = match &entry.value {
        State::Added(datum) => Some(datum),
        State::Removed => None,
    };

    // R3: the record covers claims — retire any still live locally in
    // the record's (entity, attribute) slot. Covered claims are matched
    // by version: a replace supersedes claims of *other* values, which
    // live at other keys (keys embed the value hash), so the scan walks
    // the whole slot rather than probing the record's own keys. The
    // emitted removes are guarded (byte-exact), so a claim the record
    // never observed (e.g. a later re-assert standing at the same key)
    // is untouched.
    let mut covering = Vec::new();
    if let Some(record) = record {
        // A record that names no cell this release can read is carried,
        // and retires nothing.
        if let Some(range) = coverage_range(&entry.key) {
            let mut named = Vec::new();
            let candidates = local.stream_range(range, storage);
            futures_util::pin_mut!(candidates);
            while let Some(candidate) = futures_util::StreamExt::next(&mut candidates).await {
                let candidate = candidate?;
                let State::Added(datum) = &candidate.value else {
                    continue;
                };
                if record.names(datum) {
                    named.push((candidate.key, datum.clone()));
                }
            }
            let settled = Settled::from_entries((&entry.key, record), named);
            covering = if settled.unsettled.is_empty() {
                settled.covered
            } else {
                settled.by_history(&entry.key, local, storage).await?
            };
        } else {
            crate::pass_over(
                Some(entry.key.as_ref()),
                "a covering record's cell does not read".to_string(),
            );
        }
    }
    Ok(Screened {
        changes: vec![Change::Add(entry)],
        covering: covering.into(),
    })
}

/// One change of the history region, with what it covers. Small on purpose:
/// it is the result of every future [`screen_history`] buffers.
struct Screened {
    /// The change itself, and in the end those it makes.
    changes: Vec<Change<Key, State<Datum>>>,
    /// What it covers of the receiver's snapshot, when it covers any.
    covering: Box<[Covered]>,
}

impl Screened {
    /// A change that covers nothing.
    fn plain(change: Change<Key, State<Datum>>) -> Self {
        Self {
            changes: vec![change],
            covering: Box::default(),
        }
    }
}

/// What the records of one delta have left of the entries they cover.
///
/// The records are screened side by side, each against the receiver's
/// snapshot, and an entry may collapse several claims that several records
/// of one delta cover between them. Each record therefore retires its claims
/// from what the records before it left, not from the snapshot: worked out
/// from the snapshot, the second would miss its guarded remove, or put back
/// a claim the first retired.
///
/// Holds only entries of more than one version: a record that covers an
/// entry of one version covers all of it, whichever records came before.
#[derive(Default)]
struct Retired(HashMap<Key, Option<Datum>>);

impl Retired {
    /// The changes `screened` makes: the record, and for each entry it
    /// covers a guarded remove, with the entry standing on its surviving
    /// claims beside it when some do, at all three orderings.
    fn settle(&mut self, screened: Screened) -> Vec<Change<Key, State<Datum>>> {
        let Screened {
            mut changes,
            covering,
        } = screened;
        for Covered { key, held, taken } in covering {
            let Some(keys) = covered_keys(&key) else {
                continue;
            };
            let several = held.versions().nth(1).is_some();
            let Some(standing) = self.0.get(&key).cloned().unwrap_or(Some(held)) else {
                continue;
            };
            if !standing.versions().any(|version| taken.contains(version)) {
                continue;
            }
            let surviving = standing.retire_covered(&taken);
            for key in keys {
                changes.push(Change::Remove(Entry::new(
                    key.clone(),
                    State::Added(standing.clone()),
                )));
                if let Some(surviving) = &surviving {
                    changes.push(Change::Add(Entry::new(
                        key,
                        State::Added(surviving.clone()),
                    )));
                }
            }
            if several {
                self.0.insert(key, surviving);
            }
        }
        changes
    }
}

/// Whether two replicas have never observed one another: no origin
/// `ours` has seen has been observed by `theirs`.
///
/// Shared ancestry shows up as a shared origin in BOTH contexts (a
/// claim observed on either side carries its origin into that side's
/// watermark), so enumerating our origins alone settles disjointness;
/// the other side is only asked the per-origin point query
/// [`Context::observes_origin`]. Pass the small side as `ours`.
///
/// Under it every screen is provably a no-op. A covering record
/// supersedes only versions its side has observed, so nothing of ours
/// can retire a claim of theirs (R3) and nothing of theirs can retire
/// one of ours; and the context screens (R1) drop only copies the other
/// side has seen superseded, which with no shared origin is nothing.
/// A pull between such replicas can integrate both sides' changes
/// unscreened: that is what makes a first contact between
/// independently seeded replicas cost the integrate's reads and no
/// screening scans of the other tree.
///
/// Where either gave a claim up ([`Context::gave_up`]), it may have seen a
/// writer its context leaves out, and the two are not told apart so.
pub fn unacquainted(ours: &Context, theirs: &Context) -> bool {
    !ours.gave_up()
        && !theirs.gave_up()
        && ours
            .iter()
            .all(|(origin, _)| !theirs.observes_origin(origin))
}

/// Screen the **data-region** slice of an incoming merge differential
/// by the receiver's causal context (R1); incoming guarded removes pass
/// through (R2). Run — and integrate — after [`screen_history`]'s pass,
/// so coverage has already retired what causality decided.
pub fn screen_data<'a, C>(
    changes: C,
    context: impl Into<Arc<Context>>,
) -> impl Differential<Key, State<Datum>> + 'a
where
    C: Differential<Key, State<Datum>> + 'a,
{
    let context: Arc<Context> = context.into();
    // Boxed, as what it reads is (`PersistentTree::compare_within`).
    Box::pin(async_stream::try_stream! {
        futures_util::pin_mut!(changes);
        // The remove just read, until the change after it says whether the
        // upstream dropped the entry or changed it.
        let mut held: Option<Entry<Key, State<Datum>>> = None;
        while let Some(change) = futures_util::StreamExt::next(&mut changes).await {
            match change? {
                Change::Remove(entry) => {
                    if let Some(removed) = held.replace(entry) {
                        yield Change::Remove(removed);
                    }
                }
                Change::Add(entry) => {
                    let replaced = held.take_if(|old| old.key == entry.key);
                    if let Some(removed) = held.take() {
                        yield Change::Remove(removed);
                    }
                    match screen_entry(&entry, &context) {
                        News::Whole => {
                            if let Some(old) = replaced
                                && !(versioned(&old) && versioned(&entry))
                            {
                                yield Change::Remove(old);
                            }
                            yield Change::Add(entry);
                        }
                        News::Part(datum) => {
                            yield Change::Add(Entry::new(entry.key, State::Added(*datum)));
                        }
                        News::Nothing => {}
                        News::Tombstone => {
                            if let Some(old) = replaced {
                                yield Change::Remove(old);
                            }
                        }
                    }
                }
            }
        }
        // R2: guarded removes pass through; integrate applies them only
        // when the local bytes match exactly.
        if let Some(removed) = held {
            yield Change::Remove(removed);
        }
    })
}

/// What of an entry the upstream holds is news to the receiver.
enum News {
    /// All of it.
    Whole,
    /// The writes the receiver has not seen.
    Part(Box<Datum>),
    /// None of it: the receiver has seen every write.
    Nothing,
    /// A legacy tombstone, from before observed removes. It never
    /// propagates: deletion travels as history now.
    Tombstone,
}

/// Whether `entry` holds writes told apart by version.
fn versioned(entry: &Entry<Key, State<Datum>>) -> bool {
    matches!(&entry.value, State::Added(datum) if datum.version.is_some())
}

/// Screen one entry the upstream holds and the sync base does not, by the
/// receiver's `context` (R1).
///
/// R1 is per CLAIM: an entry stands for every claim version it collapses
/// (same-value claims share one key), and each is screened independently.
/// An observed claim is never news: either it is still live locally (the
/// contest fuses it back in) or some local record covered it (re-applying it
/// would resurrect a deletion). So observed versions are stripped; the entry
/// passes on its unobserved claims alone, and is dropped when none remain.
/// Entries without version tags (unversioned writes) cannot be reasoned
/// about and pass through.
///
/// An entry of the sync base that this one replaces is never removed when
/// both hold versions: the upstream still holds the fact, and of the versions
/// it dropped, the records that cover them retire the receiver's copies (R3).
/// Removing it would retire the versions both sides hold, which nothing
/// covered, and with them, in the end, a fact nobody retracted.
fn screen_entry(entry: &Entry<Key, State<Datum>>, context: &Context) -> News {
    let State::Added(datum) = &entry.value else {
        return News::Tombstone;
    };
    let observed: Vec<Version> = datum
        .versions()
        .filter(|version| context.observes(version))
        .copied()
        .collect();
    if observed.is_empty() {
        return News::Whole;
    }
    datum
        .retire_covered(&observed)
        .map_or(News::Nothing, |datum| News::Part(Box::new(datum)))
}

/// Wrap a data-region differential, collecting the version of every
/// revision record riding it into `observed`.
///
/// The revision records in an upstream delta are exactly the
/// upstream-ancestry revisions the receiver may lack: a tree's records
/// are a subset of its head's ancestry, and records at or below the
/// sync base arrived with the pulls that established it. So the local
/// context [`absorb`](Context::absorb)ing `observed` is the context of
/// a head that adopts or merges this upstream — derived while the
/// differential streams anyway, at zero extra reads, in place of the
/// O(ancestry) `context_of` walk. The versions are collected as a SET
/// (not folded into a context on the fly) because the count half of the
/// watermark needs to know how many distinct new revisions arrived, and
/// only the receiver's own watermark can screen which are new.
///
/// Versions are derived from record *contents* (`RevisionRecord::version`,
/// the same derivation the read-side check binds records with), not
/// trusted from the datum's version tag. A record that fails to decode
/// fails the merge — the same strictness the durable history reader
/// applies.
///
/// A record whose value spilled out of its key (a tree whose `inline_n`
/// is below the record's size) is read back from `store`, the raw block
/// backend the differential's tree is read through, from `archive`'s blobs.
pub fn observe_revisions<'a, C, S>(
    changes: C,
    observed: Arc<Mutex<BTreeSet<Version>>>,
    store: S,
    archive: ArchiveScope,
) -> impl Differential<Key, State<Datum>> + 'a
where
    C: Differential<Key, State<Datum>> + 'a,
    S: Provider<blob::Load> + ConditionalSync + 'a,
{
    // Boxed, as what it reads is (`PersistentTree::compare_within`).
    Box::pin(async_stream::try_stream! {
        futures_util::pin_mut!(changes);
        while let Some(change) = futures_util::StreamExt::next(&mut changes).await {
            let change = change?;
            // The attribute and the value both live in the key now, so the
            // revision record is recognised and decoded from the key rather
            // than from the payload.
            if let Change::Add(entry) = &change
                && let State::Added(_) = &entry.value
                && let Some(parts) = parse_key_ref(entry.key.as_ref())
                && parts.attribute.as_ref() == REVISION_ATTRIBUTE.as_bytes()
            {
                // The inline payload is the ORDER-PRESERVING encoding, not the
                // raw record bytes: decode it back to a value first; a
                // spilled payload is the raw value bytes in an archive
                // block. Every arm that cannot produce the record's version
                // FAILS the merge rather than skipping: the context derived
                // here is published under the merged head's signature, and
                // a silently omitted version understates the watermark — a
                // later pull would then treat facts this head has seen as
                // news and resurrect deletions.
                let bytes = match &parts.value {
                    ValueRef::Inline(inline) => {
                        match decode_value(parts.value_type, inline) {
                            Some((Value::Record(bytes), _)) => bytes,
                            _ => Err(DialogSearchTreeError::Node(
                                "revision record payload does not decode to a record value"
                                    .to_string(),
                            ))?,
                        }
                    }
                    ValueRef::Spilled { .. } => {
                        let spilled = fetch_spilled(&store, &archive, &entry.key)
                            .await
                            .map_err(|error| {
                                DialogSearchTreeError::Node(format!(
                                    "spilled revision record: {error}"
                                ))
                            })?;
                        match spilled.map(|bytes| Value::try_from((parts.value_type, bytes))) {
                            Some(Ok(Value::Record(bytes))) => bytes,
                            _ => Err(DialogSearchTreeError::Node(
                                "spilled revision record does not decode to a record value"
                                    .to_string(),
                            ))?,
                        }
                    }
                };
                let record = RevisionRecord::try_from_bytes(&bytes).map_err(|error| {
                    DialogSearchTreeError::Node(format!("revision record: {error}"))
                })?;
                observed
                    .lock()
                    .expect("the revision observer mutex is never poisoned")
                    .insert(record.version());
            }
            yield change;
        }
    })
}

/// Whether `key` is that of a revision's signed record.
pub fn is_revision_record(key: &Key) -> bool {
    parse_key_ref(key.as_ref())
        .is_some_and(|parts| parts.attribute.as_ref() == REVISION_ATTRIBUTE.as_bytes())
}

/// Which source a key span of a three-way merge is taken from.
///
/// The partition below classifies the whole key space against the two
/// sides' divergence spans (the key ranges where each side's tree
/// differs from the shared base). Spans only one side changed are
/// adopted from that side wholesale; spans both sides changed need the
/// screened merge; spans neither side changed are identical in all
/// three trees, so either side serves (the partition says `Theirs` so
/// unchanged space fuses with adopted upstream spans).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpanSource {
    /// Only our side diverged from the base here: take our subtree.
    Ours,
    /// Only the upstream diverged, or neither did: take its subtree.
    Theirs,
    /// Both sides diverged: the span needs the screened merge.
    Contested,
}

/// The immediate successor of a key, or `None` at the top of the key
/// space.
fn key_successor(key: &Key) -> Option<Key> {
    // The inverse of [`below`]. A key ending in the maximal filler tail is
    // `below(k)` for the key that drops the tail and increments the byte
    // before it; anything else gains a `0x00` (nothing sorts between).
    let bytes = key.as_ref();
    if bytes.len() >= KEY_SPAN_FILLER && bytes.iter().all(|byte| *byte == u8::MAX) {
        // `top_key()` (or above): nothing sorts higher. Returning a
        // successor here would hand `partition_spans` a cursor above the
        // top, closing a degenerate final piece whose start sorts above
        // its end — and a divergence span reaching the top is the common
        // case, since the history-side regions sort highest.
        return None;
    }
    let filler_at = bytes.len().checked_sub(KEY_SPAN_FILLER);
    if let Some(at) = filler_at
        && at > 0
        && bytes[at..].iter().all(|byte| *byte == u8::MAX)
    {
        let mut next = bytes[..at].to_vec();
        let last = next.len() - 1;
        next[last] += 1;
        return Some(Key::from(next));
    }
    let mut next = bytes.to_vec();
    next.push(u8::MIN);
    Some(Key::from(next))
}

/// Sort and coalesce a list of inclusive spans: overlapping or adjacent
/// spans fuse into one.
fn normalize_spans(spans: &[RangeInclusive<Key>]) -> Vec<RangeInclusive<Key>> {
    let mut spans: Vec<_> = spans.to_vec();
    spans.sort_by(|a, b| a.start().cmp(b.start()));
    let mut normalized: Vec<RangeInclusive<Key>> = Vec::with_capacity(spans.len());
    for span in spans {
        match normalized.last_mut() {
            Some(last)
                if *span.start()
                    <= key_successor(last.end()).unwrap_or_else(|| last.end().clone()) =>
            {
                if span.end() > last.end() {
                    *last = last.start().clone()..=span.end().clone();
                }
            }
            _ => normalized.push(span),
        }
    }
    normalized
}

/// Partition the entire key space by the two sides' divergence spans,
/// producing an ordered, gap-free, non-overlapping run of
/// `(span, source)` pieces with adjacent same-source pieces coalesced.
///
/// The inputs are conservative divergence spans (a span that contains
/// no real change is harmless: it only shifts work between the adopt
/// and screen paths, never the outcome), typically derived from the
/// divergent node bounds of two tree differentials.
pub fn partition_spans(
    ours: &[RangeInclusive<Key>],
    theirs: &[RangeInclusive<Key>],
) -> Vec<(RangeInclusive<Key>, SpanSource)> {
    let ours = normalize_spans(ours);
    let theirs = normalize_spans(theirs);

    // Work in EXCLUSIVE upper bounds internally. On a variable-length key
    // there is no general predecessor (`key_successor` appends `0x00`, and not
    // every key is some other key's successor), so deriving an inclusive end
    // from a boundary is lossy. Collecting `[start, end)` pieces and closing
    // them at the end keeps the tiling exact: each piece's inclusive end is
    // the previous byte-string below the next piece's start, which is exactly
    // what `key_successor` inverts.
    let mut cuts: Vec<(Key, SpanSource)> = Vec::new();
    let mut cursor = bottom_key();
    let mut ours_at = 0;
    let mut theirs_at = 0;

    loop {
        while ours_at < ours.len() && ours[ours_at].end() < &cursor {
            ours_at += 1;
        }
        while theirs_at < theirs.len() && theirs[theirs_at].end() < &cursor {
            theirs_at += 1;
        }

        let in_ours = ours_at < ours.len() && ours[ours_at].start() <= &cursor;
        let in_theirs = theirs_at < theirs.len() && theirs[theirs_at].start() <= &cursor;
        let source = match (in_ours, in_theirs) {
            (true, true) => SpanSource::Contested,
            (true, false) => SpanSource::Ours,
            _ => SpanSource::Theirs,
        };

        match cuts.last() {
            Some((_, last)) if *last == source => {}
            _ => cuts.push((cursor.clone(), source)),
        }

        // The classification holds until the next boundary: the key just past
        // the end of a span the cursor is inside, or the start of the next
        // span ahead. Taken from the spans themselves, never by stepping the
        // key — the byte successor never overtakes a span start, so stepping
        // would not terminate.
        let next = [
            in_ours
                .then(|| key_successor(ours[ours_at].end()))
                .flatten(),
            (!in_ours && ours_at < ours.len()).then(|| ours[ours_at].start().clone()),
            in_theirs
                .then(|| key_successor(theirs[theirs_at].end()))
                .flatten(),
            (!in_theirs && theirs_at < theirs.len()).then(|| theirs[theirs_at].start().clone()),
        ]
        .into_iter()
        .flatten()
        .filter(|candidate| candidate > &cursor)
        .min();

        match next {
            Some(next) => cursor = next,
            None => break,
        }
    }

    // Close each piece just below the next one's start, and the last at the
    // top of the key space.
    let mut pieces = Vec::with_capacity(cuts.len());
    for (at, (start, source)) in cuts.iter().enumerate() {
        let end = match cuts.get(at + 1) {
            Some((next_start, _)) => below(next_start),
            None => top_key(),
        };
        pieces.push((start.clone()..=end, *source));
    }
    pieces
}

/// The greatest key strictly below `key`, as the inverse of
/// [`key_successor`]: that function appends `0x00`, so a key ending in `0x00`
/// is the successor of the key without it. Any other key is not a successor,
/// and the key below it is itself with a maximal filler tail appended to the
/// decremented last byte.
fn below(key: &Key) -> Key {
    let bytes = key.as_ref();
    match bytes.split_last() {
        None => Key::from(Vec::new()),
        Some((0x00, head)) => Key::from(head.to_vec()),
        Some((last, head)) => {
            let mut previous = head.to_vec();
            previous.push(last - 1);
            previous.extend(repeat_n(u8::MAX, KEY_SPAN_FILLER));
            Key::from(previous)
        }
    }
}

/// The immediate predecessor of a key, or `None` for the empty key (the
/// bottom of the key space). [`below`] restricted to keys that have a
/// predecessor.
fn predecessor_of(key: &Key) -> Option<Key> {
    (!key.as_ref().is_empty()).then(|| below(key))
}

#[cfg(test)]
mod span_tests {
    use super::*;
    use crate::context_key;
    use crate::history::Origin;

    fn key(at: u8) -> Key {
        Key::from(vec![at])
    }

    fn top() -> Key {
        top_key()
    }

    fn bottom() -> Key {
        bottom_key()
    }

    /// Cutting the context region out of a span leaves exactly the keys
    /// on either side of it: a span inside the region vanishes, one
    /// across it splits in two, and one beside it is untouched.
    #[test]
    fn it_cuts_the_context_region_out_of_spans() {
        let [region] = context_scope();
        let inside = context_key(&Origin::from([7u8; 32]));
        assert!(region.contains(&inside));

        assert!(without_context(vec![inside.clone()..=inside.clone()]).is_empty());
        assert_eq!(
            without_context(vec![key(0)..=key(4)]),
            vec![key(0)..=key(4)],
            "a span below the region is untouched"
        );

        let split = without_context(vec![bottom()..=top()]);
        assert_eq!(split.len(), 2);
        assert!(split.iter().all(|span| !span.contains(&inside)));
        assert!(split[0].contains(&key(5)), "coverage keys stay in");
        assert!(split[1].contains(&key(7)), "keys above the region stay in");
        assert!(split[0].end() < region.start() && split[1].start() > region.end());
    }

    #[test]
    fn it_defaults_the_whole_space_to_theirs() {
        let pieces = partition_spans(&[], &[]);
        assert_eq!(pieces, vec![(bottom()..=top(), SpanSource::Theirs)]);
    }

    #[test]
    fn it_carves_our_spans_out_of_their_space() {
        let pieces = partition_spans(&[key(2)..=key(3)], &[]);
        assert_eq!(
            pieces,
            vec![
                (
                    bottom()..=predecessor_of(&key(2)).expect("a tag key has a predecessor"),
                    SpanSource::Theirs
                ),
                (key(2)..=key(3), SpanSource::Ours),
                (key_successor(&key(3)).unwrap()..=top(), SpanSource::Theirs),
            ]
        );
    }

    #[test]
    fn it_marks_overlap_contested_and_splits_the_rest() {
        let pieces = partition_spans(&[key(2)..=key(5)], &[key(4)..=key(8)]);
        assert_eq!(
            pieces,
            vec![
                (
                    bottom()..=predecessor_of(&key(2)).expect("a tag key has a predecessor"),
                    SpanSource::Theirs
                ),
                (
                    key(2)..=predecessor_of(&key(4)).expect("a tag key has a predecessor"),
                    SpanSource::Ours
                ),
                (key(4)..=key(5), SpanSource::Contested),
                (key_successor(&key(5)).unwrap()..=top(), SpanSource::Theirs),
            ]
        );
    }

    #[test]
    fn it_coalesces_their_spans_with_unchanged_space() {
        // A theirs-divergence span fuses with the surrounding unchanged
        // space into one piece.
        let pieces = partition_spans(&[key(6)..=key(6)], &[key(1)..=key(2)]);
        assert_eq!(
            pieces,
            vec![
                (
                    bottom()..=predecessor_of(&key(6)).expect("a tag key has a predecessor"),
                    SpanSource::Theirs
                ),
                (key(6)..=key(6), SpanSource::Ours),
                (key_successor(&key(6)).unwrap()..=top(), SpanSource::Theirs),
            ]
        );
    }

    #[test]
    fn it_normalizes_unsorted_and_overlapping_inputs() {
        let pieces = partition_spans(&[key(5)..=key(6), key(2)..=key(4), key(4)..=key(5)], &[]);
        assert_eq!(
            pieces,
            vec![
                (
                    bottom()..=predecessor_of(&key(2)).expect("a tag key has a predecessor"),
                    SpanSource::Theirs
                ),
                (key(2)..=key(6), SpanSource::Ours),
                (key_successor(&key(6)).unwrap()..=top(), SpanSource::Theirs),
            ]
        );
    }

    /// A divergence span that reaches the top of the key space is the
    /// common case, not an edge: the coverage region is the highest
    /// region, so any covering write since base puts the rightmost node
    /// in the diff frontier and the span closes at `top_key()`. The
    /// partition must not emit a degenerate trailing piece whose start
    /// sorts above its end.
    #[test]
    fn it_partitions_spans_reaching_the_top_of_the_key_space() {
        let pieces = partition_spans(&[key(5)..=top()], &[]);
        for (span, _) in &pieces {
            assert!(
                span.start() <= span.end(),
                "no degenerate piece: {:?} > {:?}",
                span.start(),
                span.end()
            );
        }
        assert_eq!(*pieces.last().unwrap().0.end(), top());
    }

    #[test]
    fn it_partitions_gap_free_and_in_order() {
        let pieces = partition_spans(
            &[key(1)..=key(3), key(10)..=key(20)],
            &[key(2)..=key(12), key(30)..=key(40)],
        );
        // Gap-free coverage in ascending order, alternating sources.
        let mut cursor = bottom();
        for (span, _) in &pieces {
            assert_eq!(*span.start(), cursor, "no gaps between pieces");
            cursor = key_successor(span.end()).unwrap_or(top());
        }
        assert_eq!(*pieces.last().unwrap().0.end(), top());
        // No two adjacent pieces share a source.
        for window in pieces.windows(2) {
            assert_ne!(window[0].1, window[1].1, "adjacent pieces coalesce");
        }
    }
}

#[cfg(test)]
mod unparsed_record_tests;

#[cfg(test)]
mod screen_tests {
    use super::*;
    use crate::ArchiveDelta;
    use crate::history::{Edition, Origin, Version};
    use crate::tree::CorpusExt as _;
    use crate::{Entity, Fact, Instruction, Relation, Value};
    use anyhow::Result;
    use dialog_search_tree::helpers::Blocks;
    use dialog_search_tree::helpers::ObservingBlocks;
    use dialog_search_tree::helpers::test_subject;
    use futures_util::{StreamExt as _, stream};

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// Writes everything `delta` staged into `store`, and mirrors it into
    /// `observing` so reads through it can be counted.
    fn mirror(delta: &mut ArchiveDelta, store: &Blocks, observing: &ObservingBlocks) {
        let blocks: Vec<_> = delta
            .flush_nodes()
            .into_iter()
            .map(|node| {
                node.buffer()
                    .expect("a staged node is read from its block")
                    .clone()
            })
            .collect();
        let blobs: Vec<_> = delta.flush_blobs().collect();
        for block in blocks.into_iter().chain(blobs) {
            store.store(block.clone());
            observing.store(block);
        }
    }

    /// An entry several records cover stands on the claims none of them takes
    /// out, and goes when together they take out all, though each was settled
    /// against the whole entry.
    #[dialog_common::test]
    fn it_keeps_the_claims_no_record_takes_out() -> Result<()> {
        let fact = Fact {
            the: "task/label".parse()?,
            of: Entity::new()?,
            is: Value::String("label".into()),
        };
        let versions = [1u8, 2, 3].map(|at| Version::new(Origin::from([at; 32]), Edition::new(0)));
        let mut held = Datum::for_fact(&fact);
        held.version = Some(versions[0]);
        held.collapsed = versions[1..].to_vec();
        let covered = |key: u8, taken: &[Version]| Covered {
            key: Key::from(vec![key]),
            held: held.clone(),
            taken: taken.to_vec(),
        };

        let left = surviving([
            covered(1, &versions[..1]),
            covered(2, &versions[..2]),
            covered(1, &versions[1..2]),
            covered(2, &versions[2..]),
            covered(2, &versions[..1]),
        ]);
        let standing: Vec<(Key, Vec<Version>)> = left
            .into_iter()
            .map(|(key, datum)| {
                let versions = datum.iter().flat_map(Datum::versions).copied().collect();
                (key, versions)
            })
            .collect();
        assert_eq!(
            standing,
            [
                (Key::from(vec![1]), vec![versions[2]]),
                (Key::from(vec![2]), Vec::new()),
            ]
        );
        Ok(())
    }

    /// Screening covering records must scan their slots concurrently, and
    /// must emit exactly what screening them one at a time emits, in the
    /// same order.
    ///
    /// Each covering record costs one scan of the receiver's tree, and on
    /// a partial replica that scan is a round trip. A pull whose upstream
    /// retracted many facts used to pay those round trips one after
    /// another, ahead of the integrate the screened stream feeds. The
    /// order pins what the integrate relies on: a record's append precedes
    /// the removes it causes, and records keep their stream order.
    #[dialog_common::test]
    async fn it_screens_covering_records_concurrently_and_in_order() -> Result<()> {
        // Built through the tree's own store, mirrored block for block into
        // the observing backend the screen reads through.
        let observing = ObservingBlocks::new();
        let store = Blocks::new();
        let the: Relation = "task/label".parse()?;
        let writer = Version::new(Origin::from([1u8; 32]), Edition::new(0));
        let retractor = Version::new(Origin::from([2u8; 32]), Edition::new(1));

        // The receiver holds one fact per entity ...
        let facts: Vec<Fact> = (0..24u32)
            .map(|index| {
                Ok(Fact {
                    the: the.clone(),
                    of: Entity::new()?,
                    is: Value::String(format!("label {index}")),
                })
            })
            .collect::<Result<_>>()?;
        let mut local = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        local
            .apply_versioned(
                &store,
                &mut delta,
                Some(writer),
                stream::iter(
                    facts
                        .iter()
                        .cloned()
                        .map(|fact| Instruction::Assert(fact, crate::Cardinality::Many)),
                ),
            )
            .await?;
        mirror(&mut delta, &store, &observing);

        // ... and the upstream retracted every one of them, so its history
        // delta is a run of covering records.
        let mut upstream = local.clone();
        let mut delta = ArchiveDelta::zero();
        upstream
            .apply_versioned(
                &store,
                &mut delta,
                Some(retractor),
                stream::iter(facts.iter().cloned().map(Instruction::Retract)),
            )
            .await?;
        mirror(&mut delta, &store, &observing);

        let storage = observing.clone();
        let scope = history_scope();
        let incoming = local
            .differentiate_within(&upstream, &scope, &storage, &storage)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let records: Vec<Key> = incoming
            .iter()
            .filter_map(|change| match change {
                Change::Add(entry) if entry.key.as_ref().first() == Some(&HISTORY_KEY_TAG) => {
                    Some(entry.key.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            records.len(),
            facts.len(),
            "one covering record per retraction"
        );

        // Screen against a COLD copy of the receiver's tree, so every slot
        // scan has to read.
        let cold = Corpus::at(test_subject(), local.root().clone());
        observing.reset();
        let screened = screen_history(
            stream::iter(incoming.into_iter().map(Ok)),
            cold,
            storage.clone(),
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

        let peak = observing.peak_reads_in_flight();
        assert!(
            peak > 1,
            "the covering records' slot scans must overlap, but only {peak} \
             read was ever in flight: one round trip per record"
        );

        // The records come out in their stream order, each ahead of the
        // removes it causes, and every retraction retires its fact at all
        // three orderings.
        let mut order = Vec::new();
        let mut removes = 0usize;
        let mut pending_record = false;
        for change in &screened {
            match change {
                Change::Add(entry) if entry.key.as_ref().first() == Some(&HISTORY_KEY_TAG) => {
                    order.push(entry.key.clone());
                    pending_record = true;
                }
                Change::Remove(_) => {
                    assert!(pending_record, "a remove follows the record that causes it");
                    removes += 1;
                }
                Change::Add(_) => {}
            }
        }
        assert_eq!(order, records, "records keep their stream order");
        assert_eq!(
            removes,
            facts.len() * 3,
            "each fact is retired at EAV, AEV and VAE"
        );
        Ok(())
    }
}

#[cfg(test)]
mod changed_entry_tests;
#[cfg(test)]
mod model_tests;
#[cfg(test)]
mod replacement_tests;
#[cfg(test)]
mod shared_coverage_tests;
