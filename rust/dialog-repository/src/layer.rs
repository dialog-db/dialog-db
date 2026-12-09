//! Streaming merge + tombstone helpers for query-time source composition.
//!
//! Everything here works on `Stream<Item = Result<FactView, _>>` —
//! [`FactStream`]s — and is agnostic to where the streams came
//! from (a branch's tree scan, an [`Ephemeral`](crate::Ephemeral)
//! overlay, anything else that implements `Provider<Select>`). Rows travel as borrowed-access
//! [`FactView`]s; nothing in this layer materializes an owned
//! `Fact`, and merge order comes from each row's
//! [`sort_key`](FactView::sort_key) — derived straight from a scanned
//! row's stored key bytes, with no per-row value decode or re-encode.
//!
//! Every helper takes the format [`Manifest`] of the trees the streams are
//! read from. A scanned row's key already carries that format; an owned
//! row (an overlay fact) and a retracted fact are keyed under it, so they
//! order and match exactly as the tree's own rows do.
//!
//! - [`merge_grouped`] is the k-way merge that backs query-time
//!   union of multiple sources. It preserves the "as-if merged into a
//!   single physical tree" order via [`sort_key`](dialog_corpus::sort_key)
//!   and dedupes identical `(the, of, is, cause)` facts within
//!   each `(the, of)` run.
//! - [`Hidden`] + [`filter_hidden`] apply the tombstones an overlay
//!   holds, with a transaction's staged retracts, to a source stream as
//!   a filter — the mechanism that lets a
//!   [`Transaction::retract`](crate::repository::branch::Transaction::retract)
//!   suppress facts in the underlying branch view.

use std::collections::HashSet;
use std::hash::Hash;
use std::pin::Pin;
use std::sync::Arc;

use dialog_common::ConditionalSend;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Cause, DialogCorpusError, FactStream, FactView, Selector, SortKey, sort_key};
use dialog_search_tree::Manifest;
use futures_util::{Stream, StreamExt, stream};

/// Merge sorted fact streams into one stream whose order matches
/// what a single physical probabilistic search tree containing every input would
/// produce, deduplicating identical claims that appear in more than one
/// source.
///
/// Each input is assumed sorted by [`sort_key`] under `manifest` — true
/// of scans of trees written under `manifest` by construction (the
/// probabilistic search tree stores entries in that order), and of in-memory overlays
/// read with that manifest (`Ephemeral::select`, `Staged::select`),
/// which sort their materialized rows by it. Implemented as a streaming k-way
/// merge over per-stream head slots, each holding the front row and its
/// sort key.
///
/// # Order: "as-if merged into one tree"
///
/// The k-way merge picks the minimum head by [`sort_key`], not by
/// [`group_key`]. That distinction matters within a `(the, of)` group
/// with cardinality > 1: two items from different streams sharing the
/// same `(the, of)` but different values would otherwise come out in
/// arbitrary (stream-index) order. Concretely, two sources each
/// holding `(alice, name, "Bob")` and `(alice, name, "Alice")` would
/// yield `["Bob", "Alice"]` if the merge tiebroke on stream index,
/// but a single physical tree yields `["Alice", "Bob"]` (sorted by
/// `value_reference`).
///
/// `sort_key` works as the comparator here *for any selector* because
/// it is the one total order consistent with all three tree index
/// layouts — see the [`SortKey`](dialog_corpus::SortKey) docs for
/// the full why. Every stream reaching this merge was produced by the
/// same selector, so they're all already in `sort_key` order; the
/// merge just interleaves them.
///
/// # Dedup: "same claim from two sources is still one claim"
///
/// When the same `(the, of, is, cause)` claim appears in multiple
/// inputs, only the first occurrence within a `(the, of)` run is
/// yielded. The dedup region is the `(the, of)` run, tracked by the sort
/// key's leading components; the fingerprint is the full [`SortKey`] plus
/// the row's cause. The sort key's value tail identifies the value exactly
/// (an inline tail is the value's lossless order-preserving encoding; a
/// spilled tail carries the whole-value content hash), so two rows share a
/// fingerprint iff they are the same `(the, of, is, cause)` claim — no
/// value decode needed.
///
/// # Keys
///
/// With [`MergeKeys::Stored`] a scanned row's key is read off its stored key
/// bytes, which is exact when every scanned input was written under
/// `manifest`. Inputs written under different manifests carry keys that do
/// not compare, so [`MergeKeys::Fields`] derives every row's key from its
/// fields under `manifest` instead: slower (each row's value is
/// materialized), but the dedup fingerprint then identifies a claim across
/// formats. Each input stays grouped by `(the, of)` whatever its format, so
/// runs still merge whole; only the order of values within a run may differ
/// from a single tree's.
///
/// # Order
///
/// Every input runs in `order`. Under [`Order::Descending`] each input runs
/// from its greatest sort key down, as a reverse scan reads, and the merge
/// takes the greatest head first. It dedupes within each `(the, of)` run as
/// the ascending merge does, and on a tie it takes the head of the first
/// stream, so the precedence of the streams is the same in each order.
#[inline]
pub(crate) fn merge_grouped<'a>(
    streams: Vec<FactStream<'a>>,
    manifest: Manifest,
    keys: MergeKeys,
    order: Order,
) -> FactStream<'a> {
    if streams.is_empty() {
        return Box::pin(stream::empty());
    }
    if streams.len() == 1 {
        // A single-stream merge can still surface duplicates if the
        // caller passes an already-unioned stream, but for branch /
        // overlay scans every key is unique within a single stream so
        // the dedup pass would be pure overhead. Pass through unchanged.
        return streams.into_iter().next().expect("len == 1");
    }
    match order {
        Order::Ascending => Box::pin(merged(
            streams,
            manifest,
            keys,
            |view, _| view,
            before,
            claim,
        )),
        Order::Descending => Box::pin(merged(
            streams,
            manifest,
            keys,
            |view, _| view,
            after,
            claim,
        )),
    }
}

/// The order of the rows of a read: the order of a tree's keys, or its
/// reverse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Order {
    /// The least sort key first, as a forward scan reads.
    Ascending,
    /// The greatest sort key first, as a reverse scan reads.
    Descending,
}

/// Whether a head of key `key` goes before the head of key `best` in an
/// ascending merge.
fn before(key: &SortKey, best: &SortKey) -> bool {
    key < best
}

/// Whether a head of key `key` goes before the head of key `best` in a
/// descending merge.
fn after(key: &SortKey, best: &SortKey) -> bool {
    key > best
}

/// [`merge_grouped`], with each row paired with the index of the input
/// it came from: what a read that binds each row's layer merges by,
/// each input being one layer's rows. A claim held by more than one
/// input comes out once, from the first input holding it.
pub(crate) fn merge_grouped_in<'a>(
    streams: Vec<FactStream<'a>>,
    manifest: Manifest,
    keys: MergeKeys,
    order: Order,
) -> IndexedStream<'a> {
    if streams.is_empty() {
        return Box::pin(stream::empty());
    }
    if streams.len() == 1 {
        let rows = streams.into_iter().next().expect("len == 1");
        return Box::pin(rows.map(|row| row.map(|view| (view, 0))));
    }
    match order {
        Order::Ascending => Box::pin(merged(
            streams,
            manifest,
            keys,
            |view, index| (view, index),
            before,
            claim,
        )),
        Order::Descending => Box::pin(merged(
            streams,
            manifest,
            keys,
            |view, index| (view, index),
            after,
            claim,
        )),
    }
}

/// [`merge_grouped_in`], a claim held by more than one input coming out
/// once from each group of inputs: `groups` gives each input's group,
/// the layer it reads. A read asking where each row came from of a set
/// of layers reads a claim two layers hold as two rows, one per layer.
pub(crate) fn merge_grouped_apart<'a>(
    streams: Vec<FactStream<'a>>,
    groups: Vec<usize>,
    manifest: Manifest,
    keys: MergeKeys,
    order: Order,
) -> IndexedStream<'a> {
    if streams.len() < 2 {
        return merge_grouped_in(streams, manifest, keys, order);
    }
    let held = move |tail, cause, index: usize| (tail, cause, groups[index]);
    match order {
        Order::Ascending => Box::pin(merged(
            streams,
            manifest,
            keys,
            |view, index| (view, index),
            before,
            held,
        )),
        Order::Descending => Box::pin(merged(
            streams,
            manifest,
            keys,
            |view, index| (view, index),
            after,
            held,
        )),
    }
}

/// The fingerprint a merge dedupes a claim by within its `(the, of)`
/// run: its value tail and cause, whichever input it was read from.
#[inline(always)]
fn claim(tail: Vec<u8>, cause: Option<Cause>, _: usize) -> (Vec<u8>, Option<Cause>) {
    (tail, cause)
}

/// A boxed stream of rows, each with the index of the input it came
/// from: what [`merge_grouped_in`] yields.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) type IndexedStream<'a> =
    Pin<Box<dyn Stream<Item = Result<(FactView, usize), DialogCorpusError>> + Send + 'a>>;

/// A boxed stream of rows, each with the index of the input it came
/// from: what [`merge_grouped_in`] yields.
#[cfg(target_arch = "wasm32")]
pub(crate) type IndexedStream<'a> =
    Pin<Box<dyn Stream<Item = Result<(FactView, usize), DialogCorpusError>> + 'a>>;

/// The k-way merge behind [`merge_grouped`] and [`merge_grouped_in`],
/// over two or more inputs; `emit` makes each yielded row from the
/// winning head and the index of the input it was read from, and `goes`
/// says whether one head goes before another: [`before`] for an ascending
/// merge, [`after`] for a descending one. Generic over it, so each order
/// compiles to its own merge and neither pays for the other. `print`
/// makes the fingerprint a row is deduplicated by within its `(the, of)`
/// run from its value tail, cause and input: [`claim`] for every merge
/// but [`merge_grouped_apart`]'s.
fn merged<'a, Row, Emit, Goes, Print, Fingerprint>(
    mut streams: Vec<FactStream<'a>>,
    manifest: Manifest,
    keys: MergeKeys,
    emit: Emit,
    goes: Goes,
    print: Print,
) -> impl Stream<Item = Result<Row, DialogCorpusError>> + ConditionalSend + 'a
where
    Row: ConditionalSend + 'a,
    Emit: Fn(FactView, usize) -> Row + ConditionalSend + 'a,
    Goes: Fn(&SortKey, &SortKey) -> bool + ConditionalSend + 'a,
    Print: Fn(Vec<u8>, Option<Cause>, usize) -> Fingerprint + ConditionalSend + 'a,
    Fingerprint: Eq + Hash + ConditionalSend + 'a,
{
    async_stream::try_stream! {
        // One head slot per input: the stream's current front row paired
        // with its sort key, computed ONCE per row as the slot fills. The
        // minimum-head scan below compares slots by reference and the
        // winner is moved out — no per-round key clone, no re-derivation
        // (the pre-view code re-encoded each head's value once per
        // competing stream per yielded item; the peekable-based merge
        // after it still cloned the winning key on every beat).
        let mut heads: Vec<Option<(SortKey, FactView)>> = Vec::with_capacity(streams.len());
        for stream in &mut streams {
            heads.push(match stream.next().await {
                None => None,
                Some(row) => {
                    let view = row?;
                    let key = keys.of(&view, &manifest)?;
                    Some((key, view))
                }
            });
        }

        // Fingerprints already yielded within the current (the, of) run.
        // Cleared whenever the run advances to a new group.
        let mut current_group: Option<(Vec<u8>, Vec<u8>)> = None;
        let mut seen: HashSet<Fingerprint> = HashSet::new();

        loop {
            let mut min_idx: Option<usize> = None;
            for (i, slot) in heads.iter().enumerate() {
                if let Some((key, _)) = slot {
                    let beats = match min_idx {
                        Some(min) => {
                            let (min_key, _) = heads[min].as_ref().expect("min slot filled");
                            goes(key, min_key)
                        }
                        None => true,
                    };
                    if beats {
                        min_idx = Some(i);
                    }
                }
            }
            let Some(idx) = min_idx else { break };
            let (key, view) = heads[idx].take().expect("minimum chosen from filled slot");
            // Refill the winner's slot from its stream before yielding, so
            // the next round sees every live head.
            heads[idx] = match streams[idx].next().await {
                None => None,
                Some(row) => {
                    let next_view = row?;
                    let next_key = keys.of(&next_view, &manifest)?;
                    Some((next_key, next_view))
                }
            };

            let (the, of, tail) = key;
            let group = (the, of);
            if current_group.as_ref() != Some(&group) {
                current_group = Some(group);
                seen.clear();
            }
            // Within the (the, of) run the value tail + cause identify the
            // claim, so the fingerprint needs only those.
            if seen.insert(print(tail, view.cause().cloned(), idx)) {
                yield emit(view, idx);
            }
        }
    }
}

/// Where [`merge_grouped`] reads each row's [`SortKey`] from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MergeKeys {
    /// Off a scanned row's stored key bytes: every scanned input was
    /// written under the merge's manifest.
    Stored,
    /// From every row's fields under the merge's manifest: the scanned
    /// inputs were written under different manifests.
    Fields,
}

impl MergeKeys {
    fn of(
        self,
        view: &FactView,
        manifest: &Manifest,
    ) -> Result<SortKey, dialog_corpus::DialogCorpusError> {
        match self {
            MergeKeys::Stored => view.sort_key(manifest),
            MergeKeys::Fields => Ok(sort_key(&view.to_owned()?, manifest)),
        }
    }
}

/// What a query's upper layers hide in the streams beneath them: exact
/// facts, by sort key. Holds each layer's set as shared, rather than
/// one merged copy, so building it never copies a set.
#[derive(Clone, Debug, Default)]
pub(crate) struct Hidden {
    facts: Vec<Arc<HashSet<SortKey>>>,
}

impl Hidden {
    /// Also hide the facts in `tombstones`.
    pub(crate) fn facts(mut self, tombstones: Arc<HashSet<SortKey>>) -> Self {
        if !tombstones.is_empty() {
            self.facts.push(tombstones);
        }
        self
    }

    /// Whether nothing is hidden.
    pub(crate) fn is_empty(&self) -> bool {
        self.facts.is_empty()
    }

    /// What of this can hide a row `selector` matches: every hidden
    /// fact, since a tombstone is keyed by the whole fact.
    pub(crate) fn within(&self, _selector: &Selector<Constrained>) -> Self {
        self.clone()
    }

    /// Whether `view` is hidden: its sort key names a hidden fact.
    fn hides(
        &self,
        view: &FactView,
        manifest: &Manifest,
    ) -> Result<bool, dialog_corpus::DialogCorpusError> {
        if self.facts.is_empty() {
            return Ok(false);
        }
        let key = view.sort_key(manifest)?;
        Ok(self.facts.iter().any(|facts| facts.contains(&key)))
    }
}

/// Wrap a fact stream in a filter that drops any item `hidden`
/// hides, its sort key taken under `manifest` (which the hidden facts
/// must be keyed under too).
/// No-op when nothing is hidden.
pub(crate) fn filter_hidden<'a>(
    inner: FactStream<'a>,
    hidden: Hidden,
    manifest: Manifest,
) -> FactStream<'a> {
    if hidden.is_empty() {
        return inner;
    }
    Box::pin(stream::unfold(
        (inner, hidden, manifest),
        |(mut inner, hidden, manifest)| async move {
            loop {
                match inner.next().await {
                    None => return None,
                    Some(Err(e)) => {
                        return Some((Err::<FactView, _>(e), (inner, hidden, manifest)));
                    }
                    Some(Ok(view)) => {
                        // A scanned row's sort key comes straight from its
                        // stored key bytes, written under the tree's
                        // manifest; the tombstones were keyed under that
                        // same manifest (see `FactView::sort_key`).
                        match hidden.hides(&view, &manifest) {
                            Err(e) => return Some((Err(e), (inner, hidden, manifest))),
                            Ok(true) => continue,
                            Ok(false) => {}
                        }
                        return Some((Ok(view), (inner, hidden, manifest)));
                    }
                }
            }
        },
    ))
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::Ephemeral;
    use dialog_corpus::ArchiveDelta;
    use dialog_corpus::tree::Corpus;
    use dialog_corpus::{
        Changes, DialogCorpusError, Entity, Fact, Instruction, Update as _, Value,
    };
    use dialog_search_tree::helpers::Blocks;

    fn fact(of: &str, the: &str, is: &str) -> Fact {
        Fact {
            the: the.parse().expect("attribute"),
            of: of.parse().expect("entity"),
            is: Value::String(is.into()),
            cause: None,
        }
    }

    fn stream_of(items: Vec<Fact>) -> FactStream<'static> {
        Box::pin(stream::iter(
            items
                .into_iter()
                .map(|fact| Ok::<_, DialogCorpusError>(fact.into())),
        ))
    }

    async fn collect(s: FactStream<'_>) -> anyhow::Result<Vec<Fact>> {
        Ok(s.collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|row| row.and_then(|view| view.to_owned()))
            .collect::<Result<_, _>>()?)
    }

    #[dialog_common::test]
    async fn it_yields_empty_stream_when_no_inputs() -> anyhow::Result<()> {
        let merged = merge_grouped(
            vec![],
            Manifest::default(),
            MergeKeys::Stored,
            Order::Ascending,
        );
        let items = collect(merged).await?;
        assert!(items.is_empty());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_passes_single_stream_through_without_dedup() -> anyhow::Result<()> {
        // A single input is returned as-is — even if it has duplicates,
        // since branch / overlay scans are duplicate-free by
        // construction.
        let a = fact("id:a", "test/name", "Alice");
        let merged = merge_grouped(
            vec![stream_of(vec![a.clone(), a.clone()])],
            Manifest::default(),
            MergeKeys::Stored,
            Order::Ascending,
        );
        let items = collect(merged).await?;
        assert_eq!(items.len(), 2);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_dedupes_identical_facts_across_streams() -> anyhow::Result<()> {
        // Same fact from two streams collapses to one in the
        // merged output.
        let a = fact("id:a", "test/name", "Alice");
        let merged = merge_grouped(
            vec![stream_of(vec![a.clone()]), stream_of(vec![a.clone()])],
            Manifest::default(),
            MergeKeys::Stored,
            Order::Ascending,
        );
        let items = collect(merged).await?;
        assert_eq!(items.len(), 1);
        Ok(())
    }

    /// Two streams, each from its greatest sort key down, merge greatest
    /// first, and a claim both hold comes out once, as in an ascending
    /// merge.
    #[dialog_common::test]
    async fn it_merges_descending_streams_greatest_first() -> anyhow::Result<()> {
        let a = fact("id:a", "test/name", "Alice");
        let b = fact("id:b", "test/name", "Bob");
        let c = fact("id:c", "test/name", "Carol");
        let d = fact("id:d", "test/name", "Dan");
        let ascending = collect(merge_grouped(
            vec![
                stream_of(vec![a.clone(), c.clone()]),
                stream_of(vec![b.clone(), c.clone(), d.clone()]),
            ],
            Manifest::default(),
            MergeKeys::Stored,
            Order::Ascending,
        ))
        .await?;
        let descending = collect(merge_grouped(
            vec![
                stream_of(vec![c.clone(), a.clone()]),
                stream_of(vec![d.clone(), c.clone(), b.clone()]),
            ],
            Manifest::default(),
            MergeKeys::Stored,
            Order::Descending,
        ))
        .await?;
        assert_eq!(ascending.len(), 4, "the claim both hold comes out once");
        let mut reversed = ascending;
        reversed.reverse();
        assert_eq!(descending, reversed);
        Ok(())
    }

    #[dialog_common::test]
    fn it_holds_tombstones_for_retracts_only() -> anyhow::Result<()> {
        let mut changes = Changes::new();
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        changes.associate(
            "test/name".parse()?,
            alice.clone(),
            Value::String("Alice".into()),
            dialog_corpus::Cardinality::Many,
        );
        changes.dissociate(
            "test/name".parse()?,
            bob.clone(),
            Value::String("Bob".into()),
        );

        let tombstones = Ephemeral::holding(changes).tombstones(&Manifest::default());
        assert_eq!(tombstones.len(), 1, "only the retract contributes");
        // The lone tombstone matches the retracted fact.
        let retracted = fact("id:bob", "test/name", "Bob");
        assert!(tombstones.contains(&sort_key(&retracted, &Manifest::default())));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_filters_matching_facts_via_tombstones() -> anyhow::Result<()> {
        let keep = fact("id:a", "test/name", "Keep");
        let drop = fact("id:b", "test/name", "Drop");
        let mut tombstones = HashSet::new();
        tombstones.insert(sort_key(&drop, &Manifest::default()));

        let filtered = filter_hidden(
            stream_of(vec![keep.clone(), drop]),
            Hidden::default().facts(Arc::new(tombstones)),
            Manifest::default(),
        );
        let items = collect(filtered).await?;
        assert_eq!(items, vec![keep]);
        Ok(())
    }

    /// A tree holding `facts`, written under `manifest`, and its store.
    async fn tree_under(manifest: Manifest, facts: Vec<Fact>) -> anyhow::Result<(Corpus, Blocks)> {
        use dialog_corpus::tree::CorpusExt as _;

        let store = Blocks::new();
        let mut delta = ArchiveDelta::zero();
        let mut tree = Corpus::empty_with_manifest(store.subject(), manifest);
        tree.apply(
            &store,
            &mut delta,
            stream::iter(
                facts
                    .into_iter()
                    .map(|fact| Instruction::Assert(fact, dialog_corpus::Cardinality::Many)),
            ),
        )
        .await?;
        delta.flush_into(&store);
        Ok((tree, store))
    }

    /// Lines written under different manifests carry different stored keys
    /// for the same fact (here one spills its value, the other inlines it),
    /// so their rows are keyed from fields: the shared fact comes out once,
    /// and a retract keyed under a line's own manifest hides it from that
    /// line.
    #[dialog_common::test]
    async fn it_merges_and_filters_lines_written_under_different_manifests() -> anyhow::Result<()> {
        use dialog_corpus::Selector;
        use dialog_corpus::tree::{CorpusExt as _, spill_cache};

        let long = "x".repeat(100);
        let shared = fact("id:a", "test/bio", &long);
        let other = fact("id:b", "test/bio", "short");
        let small = Manifest {
            inline_n: 32,
            ..Manifest::default()
        };
        let (spilling, spilling_store) = tree_under(small.clone(), vec![shared.clone()]).await?;
        let (inlining, inlining_store) =
            tree_under(Manifest::default(), vec![shared.clone(), other.clone()]).await?;
        let selector = || Selector::new().the("test/bio".parse().expect("attribute"));
        let scans = || -> Vec<FactStream<'static>> {
            vec![
                Box::pin(
                    spilling
                        .clone()
                        .scan(spilling_store.clone(), spill_cache(), selector()),
                ),
                Box::pin(
                    inlining
                        .clone()
                        .scan(inlining_store.clone(), spill_cache(), selector()),
                ),
            ]
        };

        let merged = collect(merge_grouped(
            scans(),
            small.clone(),
            MergeKeys::Fields,
            Order::Ascending,
        ))
        .await?;
        assert_eq!(
            merged,
            vec![shared.clone(), other.clone()],
            "the shared fact comes out once"
        );

        let stored = collect(merge_grouped(
            scans(),
            small.clone(),
            MergeKeys::Stored,
            Order::Ascending,
        ))
        .await?;
        assert_eq!(
            stored.len(),
            3,
            "stored keys do not match across the formats"
        );

        let mut changes = Changes::new();
        changes.dissociate(shared.the.clone(), shared.of.clone(), shared.is.clone());
        let hidden = filter_hidden(
            Box::pin(
                spilling
                    .clone()
                    .scan(spilling_store.clone(), spill_cache(), selector()),
            ),
            Hidden::default().facts(Ephemeral::holding(changes).tombstones(&small)),
            small,
        );
        assert!(
            collect(hidden).await?.is_empty(),
            "a retract keyed under the line's format hides it"
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_passes_stream_through_when_tombstones_are_empty() -> anyhow::Result<()> {
        let a = fact("id:a", "test/name", "Alice");
        let b = fact("id:b", "test/name", "Bob");
        let filtered = filter_hidden(
            stream_of(vec![a.clone(), b.clone()]),
            Hidden::default().facts(Arc::new(HashSet::new())),
            Manifest::default(),
        );
        let items = collect(filtered).await?;
        assert_eq!(items, vec![a, b]);
        Ok(())
    }
}
