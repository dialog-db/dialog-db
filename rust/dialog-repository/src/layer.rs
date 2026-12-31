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
//!   and dedupes identical `(the, of, is)` facts within each
//!   `(the, of)` run; [`merge_grouped_in`] dedupes them within each layer.
//! - [`Hidden`] + [`filter_hidden`] apply the tombstones an overlay
//!   holds, with a transaction's staged retracts, to a source stream as
//!   a filter — the mechanism that lets a
//!   [`Transaction::retract`](crate::repository::branch::Transaction::retract)
//!   suppress facts in the underlying branch view.

use dialog_common::Arrange as _;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};
use std::future::poll_fn;
use std::hash::Hash;
use std::sync::Arc;
use std::task::{Context, Poll};

use dialog_common::ConditionalSend;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    DialogCorpusError, FactStream, FactView, LayerIndex, LayeredStream, Selector, SortKey,
    ValueDataType, ValueView, sort_key,
};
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
/// When the same `(the, of, is)` claim appears in multiple inputs, only
/// the first occurrence within a `(the, of)` run is yielded. The dedup
/// region is the `(the, of)` run, tracked by the sort key's leading
/// components; the fingerprint is the sort key's value tail. The tail
/// identifies the value exactly (an inline tail is the value's lossless
/// order-preserving encoding; a spilled tail carries the whole-value
/// content hash), so two rows share a fingerprint iff they are the same
/// `(the, of, is)` claim — no value decode needed.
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
/// runs still merge whole; an input written under another manifest may order
/// the values of a run otherwise, and [`runs_in_order`] puts them in the
/// merge's order first.
///
/// # Order
///
/// Every input runs in `order`. Under [`Order::Descending`] each input runs
/// from its greatest sort key down, as a reverse scan reads, and the merge
/// takes the greatest head first. It dedupes within each `(the, of)` run as
/// the ascending merge does, and it takes the same copy of a claim.
///
/// # Copies
///
/// Of a claim several inputs hold, the copy that stands highest comes out,
/// whatever the order of the inputs: an election over the rows weighs the
/// claim at its newest version. Among copies that stand equal it is the one
/// of the first input.
///
/// Copies are compared while each stands at the head of its input, so this
/// takes inputs that order a run alike, as inputs under one manifest do, and
/// as [`runs_in_order`] makes one under another manifest do.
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
            |tail, _| tail,
            newer,
            (before, order),
        )),
        Order::Descending => Box::pin(merged(
            streams,
            manifest,
            keys,
            |view, _| view,
            |tail, _| tail,
            newer,
            (after, order),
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

/// How a head of key `key` goes beside the head of key `best` in an
/// ascending merge: `Less` before it.
fn before(key: &SortKey, best: &SortKey) -> Ordering {
    key.cmp(best)
}

/// How a head of key `key` goes beside the head of key `best` in a
/// descending merge: `Less` before it.
fn after(key: &SortKey, best: &SortKey) -> Ordering {
    best.cmp(key)
}

/// Whether `copy` of a claim stands higher than `kept`, another copy of it,
/// as an election compares them.
fn newer(copy: &FactView, kept: &FactView) -> bool {
    copy.standing() > kept.standing()
}

/// [`merge_grouped`], with each row paired with the layer it was read
/// from, `layers` naming each input's: what a read that binds each row's
/// layer merges by. A claim is one a layer: held in two layers it comes
/// out once for each, and held by two inputs of one layer (a line and its
/// session overlay) once, from the first of them.
pub(crate) fn merge_grouped_in<'a>(
    streams: Vec<FactStream<'a>>,
    layers: Vec<LayerIndex>,
    manifest: Manifest,
    keys: MergeKeys,
    order: Order,
) -> LayeredStream<'a> {
    if streams.is_empty() {
        return Box::pin(stream::empty());
    }
    if streams.len() == 1 {
        let rows = streams.into_iter().next().expect("len == 1");
        let layer = layers[0];
        return Box::pin(rows.map(move |row| row.map(|view| (view, layer))));
    }
    let named = layers.clone();
    let emit = move |view: FactView, index: usize| (view, layers[index]);
    let identify = move |tail: Vec<u8>, index: usize| (tail, named[index]);
    // The copies of a claim in two layers are each a row, and the inputs of
    // one layer run from the highest standing down.
    let first = |_: &FactView, _: &FactView| false;
    match order {
        Order::Ascending => Box::pin(merged(
            streams,
            manifest,
            keys,
            emit,
            identify,
            first,
            (before, order),
        )),
        Order::Descending => Box::pin(merged(
            streams,
            manifest,
            keys,
            emit,
            identify,
            first,
            (after, order),
        )),
    }
}

/// The k-way merge behind [`merge_grouped`] and [`merge_grouped_in`],
/// over two or more inputs; `emit` makes each yielded row from the
/// winning head and the index of the input it was read from; `identify`
/// makes, from its value tail and that index, what tells its claim apart
/// from the others of its `(the, of)` run; `newer` says whether a copy of a
/// claim is yielded in place of the copy of an earlier input; and `goes`
/// says how one head goes beside another: [`before`] for an ascending merge,
/// [`after`] for a descending one, as `order` has it. Generic over them, so
/// each merge compiles to its own and none pays for another.
fn merged<'a, Row, Emit, Claim, Identify, Newer, Goes>(
    mut streams: Vec<FactStream<'a>>,
    manifest: Manifest,
    keys: MergeKeys,
    emit: Emit,
    identify: Identify,
    newer: Newer,
    (goes, order): (Goes, Order),
) -> impl Stream<Item = Result<Row, DialogCorpusError>> + ConditionalSend + 'a
where
    Row: ConditionalSend + 'a,
    Emit: Fn(FactView, usize) -> Row + ConditionalSend + 'a,
    Claim: Eq + Hash + ConditionalSend + 'a,
    Identify: Fn(Vec<u8>, usize) -> Claim + ConditionalSend + 'a,
    Newer: Fn(&FactView, &FactView) -> bool + ConditionalSend + 'a,
    Goes: Fn(&SortKey, &SortKey) -> Ordering + ConditionalSend + 'a,
{
    async_stream::try_stream! {
        // What each input answered while another was waited for: nothing,
        // and never allocated, until one is.
        let mut ahead: Vec<Answered> = Vec::new();
        // One head slot per input: the stream's current front row paired
        // with its sort key, computed ONCE per row as the slot fills. The
        // minimum-head scan below compares slots by reference and the
        // winner is moved out — no per-round key clone, no re-derivation
        // (the pre-view code re-encoded each head's value once per
        // competing stream per yielded item; the peekable-based merge
        // after it still cloned the winning key on every beat).
        let mut heads = first_heads(&mut streams, keys, &manifest, order, &mut ahead).await?;

        // Fingerprints already yielded within the current (the, of) run.
        // Cleared whenever the run advances to a new group.
        let mut current_group: Option<(Vec<u8>, Vec<u8>)> = None;
        let mut seen: HashSet<Claim> = HashSet::new();

        loop {
            let mut min_idx: Option<usize> = None;
            for (i, slot) in heads.iter().enumerate() {
                if let Some((key, view)) = slot {
                    let beats = match min_idx {
                        Some(min) => {
                            let (min_key, kept) = heads[min].as_ref().expect("min slot filled");
                            match goes(key, min_key) {
                                Ordering::Less => true,
                                Ordering::Equal => newer(view, kept),
                                Ordering::Greater => false,
                            }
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
            // The row goes from its stream into its slot in one move: carried
            // out of the wait, each row of a warm read would be moved again.
            poll_fn(|context| {
                let held = match ahead.is_empty() {
                    true => None,
                    false => ahead[idx].pop(),
                };
                let polled = match held {
                    Some(answered) => Poll::Ready(answered),
                    None => streams[idx].poll_next_unpin(context),
                };
                match polled {
                    Poll::Ready(None) => Poll::Ready(Ok(())),
                    Poll::Ready(Some(Ok(view))) => {
                        heads[idx] = Some(match keys.of(&view, &manifest) {
                            Ok(key) => (key, view),
                            Err(error) => return Poll::Ready(Err(error)),
                        });
                        Poll::Ready(Ok(()))
                    }
                    Poll::Ready(Some(Err(error))) => Poll::Ready(Err(error)),
                    Poll::Pending => {
                        if order == Order::Ascending {
                            read_on(&mut streams, &heads, &mut ahead, context);
                        }
                        Poll::Pending
                    }
                }
            })
            .await?;

            let (the, of, tail) = key;
            let group = (the, of);
            if current_group.as_ref() != Some(&group) {
                current_group = Some(group);
                seen.clear();
            }
            // Within the (the, of) run the value tail identifies the claim,
            // so the fingerprint needs only that, and the layer where a
            // claim is one a layer.
            if seen.insert(identify(tail, idx)) {
                yield emit(view, idx);
            }
        }
    }
}

/// How many rows a merge holds at most of the inputs it reads on while it
/// waits for another, an even share of each.
const ROWS_AHEAD: usize = 16_384;

/// How many bytes of keys and values those rows take at most, shared alike.
/// An input passes its share by one row at most, so that a value larger than
/// it is still read.
const BYTES_AHEAD: usize = 8 * 1_024 * 1_024;

/// What an input answered before its turn, in order: rows, and that it ended
/// or failed, which nothing follows.
#[derive(Default)]
struct Answered {
    rows: VecDeque<Option<Result<FactView, DialogCorpusError>>>,
    /// The bytes of the rows held, see [`bytes_of`].
    bytes: usize,
}

impl Answered {
    /// Holds `row`, and nothing beside it: a row that shares the keys of its
    /// leaf would keep them all, uncounted.
    fn push(&mut self, row: Option<Result<FactView, DialogCorpusError>>) {
        let row = row.map(|row| row.map(FactView::detached));
        self.bytes += bytes_of(&row);
        self.rows.push_back(row);
    }

    fn pop(&mut self) -> Option<Option<Result<FactView, DialogCorpusError>>> {
        let row = self.rows.pop_front()?;
        self.bytes -= bytes_of(&row);
        Some(row)
    }

    /// Whether the input is asked for more, where it is one of `inputs`.
    fn takes_more(&self, inputs: usize) -> bool {
        self.rows.len() < ROWS_AHEAD / inputs
            && self.bytes < BYTES_AHEAD / inputs
            && !matches!(self.rows.back(), Some(None | Some(Err(_))))
    }
}

/// The bytes a row holds. A scanned one holds its key, which carries a short
/// value, and a value stored beside the tree. An owned one, such as every row
/// of a layer that says which it came from, holds its fact.
fn bytes_of(row: &Option<Result<FactView, DialogCorpusError>>) -> usize {
    let Some(Ok(row)) = row else {
        return 0;
    };
    if let Some(key) = row.key() {
        return key.len() + row.spilled().map_or(0, <[u8]>::len);
    }
    let named = |bytes: Result<Cow<'_, [u8]>, _>| bytes.map_or(0, |bytes| bytes.len());
    let value = match row.value_view() {
        Ok(ValueView::Bytes(bytes) | ValueView::Record(bytes)) => bytes.len(),
        Ok(ValueView::String(text) | ValueView::Entity(text) | ValueView::Symbol(text)) => {
            text.len()
        }
        Ok(ValueView::Composite(composite)) => composite.to_bytes().len(),
        _ => 0,
    };
    named(row.the_bytes()) + named(row.of_bytes()) + value
}

/// The most large rows a merge on this thread held ahead of their turn.
#[cfg(test)]
pub(crate) mod held_ahead {
    use std::cell::Cell;

    use dialog_corpus::Value;

    use super::Answered;

    /// The bytes from which on a text is large.
    const LARGE: usize = 512 * 1_024;

    thread_local! {
        static MOST: Cell<usize> = const { Cell::new(0) };
    }

    /// Notes what a merge holds of its inputs. Small rows are left out: how
    /// many of those it holds depends on which input answers first. The text
    /// is measured here and not by [`bytes_of`](super::bytes_of), which this
    /// is to check.
    pub(super) fn note(held: &[Answered]) {
        let rows = held.iter().flat_map(|input| &input.rows);
        let large = rows.filter(|row| {
            let Some(Ok(row)) = row else {
                return false;
            };
            matches!(row.value(), Ok(Value::String(text)) if text.len() >= LARGE)
        });
        MOST.set(MOST.get().max(large.count()));
    }

    /// The most noted since this was asked last.
    pub(crate) fn take() -> usize {
        MOST.take()
    }
}

/// Reads the inputs of an ascending merge on, while the one without a head in
/// `heads` is waited for, into `ahead`, for as many rows as [`ROWS_AHEAD`]
/// and [`BYTES_AHEAD`] allow. The merge reads those rows next whatever the
/// awaited one brings. A scan asks for the blocks it lacks when it comes to
/// the first of them, so without this the layers that lack some would be
/// waited for one after another.
///
/// The inputs of a descending merge are left alone. Its reader stops after a
/// few rows, and its scans ask ahead only for as much as they have read, for
/// that reason.
#[cold]
#[inline(never)]
fn read_on(
    streams: &mut [FactStream<'_>],
    heads: &[Option<(SortKey, FactView)>],
    ahead: &mut Vec<Answered>,
    context: &mut Context<'_>,
) {
    let inputs = streams.len();
    ahead.resize_with(inputs, Answered::default);
    for ((stream, held), head) in streams.iter_mut().zip(ahead.iter_mut()).zip(heads) {
        // The input waited for has no head, nor has one that ended. One
        // that ended or failed ahead of its turn is asked no more.
        while head.is_some() && held.takes_more(inputs) {
            match stream.poll_next_unpin(context) {
                Poll::Ready(row) => held.push(row),
                Poll::Pending => break,
            }
        }
    }
    #[cfg(test)]
    held_ahead::note(ahead);
}

/// The first row of each of `streams`, with its sort key, `None` for one
/// that has none. A merge yields nothing before it holds all of them, so
/// they are asked for together: over layers that are not local, the merge
/// waits as long as the slowest of them takes, not for one after another.
/// Meanwhile an ascending merge reads on those that have answered
/// ([`read_on`]), into `ahead`: one whose first row is at hand asks for the
/// blocks it lacks beside the others, and not after them.
///
/// When some fail, the error is that of the earliest of them in the order
/// of `streams`, whichever arrives first.
async fn first_heads(
    streams: &mut [FactStream<'_>],
    keys: MergeKeys,
    manifest: &Manifest,
    order: Order,
    ahead: &mut Vec<Answered>,
) -> Result<Vec<Option<(SortKey, FactView)>>, DialogCorpusError> {
    let mut heads: Vec<Option<(SortKey, FactView)>> = Vec::with_capacity(streams.len());
    // The streams that have not answered yet, in order. Empty, and never
    // allocated, where every one is local.
    let mut waiting: Vec<usize> = Vec::new();
    let mut failed: Option<(usize, DialogCorpusError)> = None;
    let mut asked = false;
    let count = streams.len();
    poll_fn(|context| {
        let mut ask = |index: usize, heads: &mut Vec<Option<(SortKey, FactView)>>| {
            let Poll::Ready(row) = streams[index].poll_next_unpin(context) else {
                return false;
            };
            let head = row.transpose().and_then(|row| {
                row.map(|view| Ok((keys.of(&view, manifest)?, view)))
                    .transpose()
            });
            match head {
                Ok(head) => heads[index] = head,
                Err(error) if failed.as_ref().is_none_or(|(first, _)| index < *first) => {
                    failed = Some((index, error));
                }
                Err(_) => {}
            }
            true
        };
        if asked {
            waiting.retain(|index| !ask(*index, &mut heads));
        } else {
            asked = true;
            for index in 0..count {
                heads.push(None);
                if !ask(index, &mut heads) {
                    waiting.push(index);
                }
            }
        }
        // An error is the answer once no earlier stream can still fail.
        let settled = match (&failed, waiting.first()) {
            (_, None) => true,
            (Some((first, _)), Some(earliest)) => first < earliest,
            (None, Some(_)) => false,
        };
        if settled {
            return Poll::Ready(());
        }
        if order == Order::Ascending {
            read_on(streams, &heads, ahead, context);
        }
        Poll::Pending
    })
    .await;
    match failed {
        Some((_, error)) => Err(error),
        None => Ok(heads),
    }
}

/// The manifest that trees written under `lines` merge under: of those in the
/// newest value encoding, the first. So which numbers are one claim, and
/// which trees are put in order, is not up to which tree comes first.
pub(crate) fn newest_format(lines: &[Manifest]) -> Option<&Manifest> {
    let encoding = lines.iter().map(|line| line.value_encoding).max()?;
    lines.iter().find(|line| line.value_encoding == encoding)
}

/// Whether trees written under `one` and `other` order the values of a
/// `(the, of)` run alike: whether they key a value in the same bytes. The
/// other fields of a manifest shape the tree and not its keys.
pub(crate) fn order_alike(one: &Manifest, other: &Manifest) -> bool {
    one.value_encoding == other.value_encoding && spill_alike(one, other)
}

/// Whether `one` and `other` keep the same values whole in a key.
fn spill_alike(one: &Manifest, other: &Manifest) -> bool {
    one.inline_n == other.inline_n && one.spill_prefix == other.spill_prefix
}

/// `rows`, read from a tree written under `from`, with each `(the, of)` run
/// in the order `manifest` gives it: what an ascending [`merge_grouped`]
/// takes from every input. Trees of different formats
/// group runs alike and order the values of one differently: up to v0.2.0
/// the naturals, the integers and the floats of a run were each apart.
///
/// Of two rows that are one claim under `manifest`, the one that stands
/// higher goes first, and the merge drops the other.
///
/// Only the rows that may change places are held to be put in order: the
/// types from the naturals to the number band ([`moves`]). Text, entities,
/// booleans and bytes go through as they are read, so a reader that stops
/// within a long list of them has read no more of it. One that stops within
/// a run of numbers has read all of them, and holds them: the numbers,
/// symbols and records of one cell, with no bound but the cell's own size.
pub(crate) fn runs_in_order<'a>(
    mut rows: FactStream<'a>,
    from: &Manifest,
    manifest: Manifest,
) -> FactStream<'a> {
    let whole = !spill_alike(from, &manifest);
    Box::pin(async_stream::try_stream! {
        let mut group: Option<(Vec<u8>, Vec<u8>)> = None;
        let mut held: Vec<(Vec<u8>, FactView)> = Vec::new();
        while let Some(row) = rows.next().await {
            let view = row?;
            let (the, of, tail) = MergeKeys::Fields.of(&view, &manifest)?;
            let same = group.as_ref().is_some_and(|(a, b)| *a == the && *b == of);
            let holds = whole || moves(&tail);
            if !same || !holds {
                for view in taken_in_order(&mut held) {
                    yield view;
                }
            }
            if !same {
                group = Some((the, of));
            }
            match holds {
                true => held.push((tail, view)),
                false => yield view,
            }
        }
        for view in taken_in_order(&mut held) {
            yield view;
        }
    })
}

/// Whether a value of the key tail `tail` may stand elsewhere among the
/// values of its run in a tree of the other `value_encoding`. Its first
/// byte is the value's type. The number types keyed apart and the one band
/// they are keyed in lie at two ends of a span of types, with records and
/// symbols between them; every type outside the span keeps its place.
fn moves(tail: &[u8]) -> bool {
    let span = u8::from(ValueDataType::UnsignedInt)..=u8::from(ValueDataType::Number);
    tail.first().is_some_and(|kind| span.contains(kind))
}

/// The rows of `held`, each by its key tail, taken out of it in order.
fn taken_in_order(held: &mut Vec<(Vec<u8>, FactView)>) -> Vec<FactView> {
    held.arrange_by(|(tail, view), (other, beside)| {
        let goes = tail.cmp(other);
        goes.then_with(|| beside.standing().cmp(&view.standing()))
    });
    held.drain(..).map(|(_, view)| view).collect()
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
    use dialog_corpus::history::Edition;
    use dialog_corpus::tree::Corpus;
    use dialog_corpus::{
        Changes, DialogCorpusError, Entity, Fact, Instruction, Update as _, Value,
    };
    use dialog_search_tree::helpers::Blocks;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    fn fact(of: &str, the: &str, is: &str) -> Fact {
        Fact {
            the: the.parse().expect("attribute"),
            of: of.parse().expect("entity"),
            is: Value::String(is.into()),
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

    /// A stream that fails with `reason`, once it has been polled `waits`
    /// times.
    fn failing(reason: &'static str, waits: usize) -> FactStream<'static> {
        let mut waits = waits;
        Box::pin(stream::poll_fn(move |context| {
            if waits > 0 {
                waits -= 1;
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Some(Err(DialogCorpusError::InvalidValue(reason.into()))))
        }))
    }

    /// Where several of the merged streams fail, the merge fails with the
    /// error of the earliest of them in their order, whichever arrives
    /// first and whatever a stream before them answers.
    #[dialog_common::test]
    async fn it_fails_with_the_earliest_streams_error() -> anyhow::Result<()> {
        let row = || stream_of(vec![fact("id:a", "test/name", "Alice")]);
        for (one, two) in [(0, 0), (0, 3), (3, 0), (2, 3), (3, 2)] {
            let merged = merge_grouped(
                vec![row(), failing("one", one), failing("two", two)],
                Manifest::default(),
                MergeKeys::Stored,
                Order::Ascending,
            );
            let failed = merged.map(|row| row.map(|_| ())).next().await;
            assert!(
                matches!(&failed, Some(Err(DialogCorpusError::InvalidValue(reason))) if reason == "one"),
                "the first failing after {one} polls and the second after {two}: {failed:?}"
            );
        }
        Ok(())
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

    /// The first rows are asked for together: an input that waits does not
    /// keep the ones after it from being asked.
    #[dialog_common::test]
    async fn it_asks_every_input_for_its_first_row_together() -> anyhow::Result<()> {
        let asked = Arc::new(AtomicUsize::new(0));
        // Answers once it was asked `polls` times and all three were asked.
        let waiting = |polls: usize, row: Result<Fact, DialogCorpusError>| -> FactStream<'static> {
            let asked = asked.clone();
            let (mut polled, mut row) = (0, Some(row));
            Box::pin(stream::poll_fn(move |context| {
                polled += 1;
                if polled == 1 {
                    asked.fetch_add(1, AtomicOrdering::Relaxed);
                }
                if polled <= polls {
                    context.waker().wake_by_ref();
                    return Poll::Pending;
                }
                assert_eq!(asked.load(AtomicOrdering::Relaxed), 3);
                Poll::Ready(row.take().map(|row| row.map(FactView::from)))
            }))
        };
        let of = |name: &str| fact(name, "test/name", "Alice");
        let merge = |streams| {
            let order = Order::Ascending;
            merge_grouped(streams, Manifest::default(), MergeKeys::Stored, order)
        };
        let rows = collect(merge(vec![
            waiting(3, Ok(of("id:c"))),
            waiting(1, Ok(of("id:a"))),
            waiting(2, Ok(of("id:b"))),
        ]))
        .await?;
        assert_eq!(rows, [of("id:a"), of("id:b"), of("id:c")]);
        Ok(())
    }

    /// An input that waits in the middle of its rows does not keep the
    /// others from being read on to where they wait too. Each is read to its
    /// end once, and the rows come in the order of a merge that never waits.
    #[dialog_common::test]
    async fn it_waits_for_every_input_that_lacks_something_together() -> anyhow::Result<()> {
        let of = |name: &str| fact(name, "test/name", "Alice");
        let waiting = Arc::new(AtomicUsize::new(0));
        // Answers what follows its first rows once all three wait for it.
        let input = |first: &[&str], rest: &[&str]| -> FactStream<'static> {
            let named = |names: &[&str]| names.iter().map(|name| of(name)).collect::<Vec<_>>();
            let mut left = first.len();
            let mut rows = named(first).into_iter().chain(named(rest));
            let (waiting, mut polled, mut ended) = (waiting.clone(), 0, false);
            Box::pin(stream::poll_fn(move |context| {
                assert!(!ended, "an input is asked for nothing after its end");
                if left == 0 && (polled == 0 || waiting.load(AtomicOrdering::Relaxed) < 3) {
                    polled += 1;
                    assert!(polled < 100, "an input waits alone");
                    if polled == 1 {
                        waiting.fetch_add(1, AtomicOrdering::Relaxed);
                    }
                    context.waker().wake_by_ref();
                    return Poll::Pending;
                }
                left = left.wrapping_sub(1);
                let row = rows.next();
                ended = row.is_none();
                Poll::Ready(row.map(|row| Ok(row.into())))
            }))
        };
        let merged = merge_grouped(
            vec![
                input(&["id:a", "id:d"], &["id:g"]),
                input(&["id:b", "id:c", "id:e"], &["id:h", "id:j"]),
                input(&["id:a", "id:f"], &[]),
            ],
            Manifest::default(),
            MergeKeys::Stored,
            Order::Ascending,
        );
        let rows = collect(merged).await?;
        let expected = [
            "id:a", "id:b", "id:c", "id:d", "id:e", "id:f", "id:g", "id:h", "id:j",
        ];
        assert_eq!(rows, expected.map(of));
        Ok(())
    }

    /// An error an input answers ahead of its turn comes in its turn: after
    /// the rows that go before it, and not before them.
    #[dialog_common::test]
    async fn it_fails_where_an_input_read_ahead_failed() -> anyhow::Result<()> {
        let of = |name: &str| fact(name, "test/name", "Alice");
        let mut waits = 3;
        let rest = stream::poll_fn(move |context| {
            waits -= 1;
            if waits > 0 {
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(None::<Result<FactView, DialogCorpusError>>)
        });
        let slow = stream_of(vec![of("id:a")]).chain(rest);
        let broken = stream_of(vec![of("id:b"), of("id:c")]).chain(failing("broken", 0));
        let mut merged = merge_grouped(
            vec![Box::pin(slow), Box::pin(broken)],
            Manifest::default(),
            MergeKeys::Stored,
            Order::Ascending,
        );
        for name in ["id:a", "id:b"] {
            let row = merged.next().await.expect("a row")?;
            assert_eq!(row.to_owned()?, of(name));
        }
        let failed = merged.next().await.map(|row| row.map(|_| ()));
        assert!(
            matches!(&failed, Some(Err(DialogCorpusError::InvalidValue(reason))) if reason == "broken"),
            "{failed:?}"
        );
        Ok(())
    }

    /// The rows read ahead are few where they are large: an input stops at
    /// its share of the bytes, or one row past it, and the rest are read in
    /// their turn. So for the rows of a scan, and for those that say which
    /// layer they came from and own their value for it.
    #[dialog_common::test]
    async fn it_reads_ahead_no_more_than_its_share_of_bytes() -> anyhow::Result<()> {
        use dialog_corpus::Selector;
        use dialog_corpus::tree::{CorpusExt as _, spill_cache};

        // Two inputs, so each may hold half of the bytes: four such rows.
        const LARGE: usize = BYTES_AHEAD / 2 / 4;
        let facts = (0..20)
            .map(|at| fact(&format!("id:{at:02}"), "test/name", &"x".repeat(LARGE)))
            .collect();
        let (tree, store) = tree_under(Manifest::default(), facts).await?;
        for layered in [false, true] {
            let selector = Selector::new().the("test/name".parse()?);
            let rows = tree.clone().scan(store.clone(), spill_cache(), selector);
            let layer: Entity = "memory:notes".parse()?;
            let mut rows = Box::pin(rows.map(move |row| match layered {
                true => row.map(|row| row.in_layer(layer.clone())),
                false => row,
            }));

            let read = Arc::new(AtomicUsize::new(0));
            let counted = read.clone();
            let large: FactStream<'_> = Box::pin(stream::poll_fn(move |context| {
                let row = rows.poll_next_unpin(context);
                if let Poll::Ready(Some(_)) = &row {
                    counted.fetch_add(1, AtomicOrdering::Relaxed);
                }
                row
            }));
            // Waits for as long as the other takes any more.
            let (seen, mut most, mut waits) = (read.clone(), 0, 0);
            let held = Arc::new(AtomicUsize::new(0));
            let ahead = held.clone();
            let rest = stream::poll_fn(move |context| {
                let now = seen.load(AtomicOrdering::Relaxed);
                waits = if now > most { 0 } else { waits + 1 };
                most = now;
                if waits < 1_000 {
                    context.waker().wake_by_ref();
                    return Poll::Pending;
                }
                ahead.store(now, AtomicOrdering::Relaxed);
                Poll::Ready(None::<Result<FactView, DialogCorpusError>>)
            });
            let slow = stream_of(vec![fact("id:!", "test/name", "first")]).chain(rest);
            let merged = merge_grouped(
                vec![Box::pin(slow), large],
                Manifest::default(),
                MergeKeys::Stored,
                Order::Ascending,
            );
            assert_eq!(collect(merged).await?.len(), 21);
            let held = held.load(AtomicOrdering::Relaxed);
            assert_eq!(held, 5, "the head of its input and four rows");
        }
        Ok(())
    }

    /// What the inputs wait for changes nothing of what a merge answers:
    /// inputs of random rows, some ending in an error, give row for row what
    /// the same ones give that never wait.
    #[dialog_common::test]
    async fn it_answers_what_a_merge_that_never_waits_answers() -> anyhow::Result<()> {
        for seed in 1..=2_000u64 {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            // A number below `below`, by xorshift.
            let mut any = move |below: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 16) % below
            };
            let manifest = Manifest::default();
            let order = [Order::Ascending, Order::Descending][any(2) as usize];
            let keys = [MergeKeys::Stored, MergeKeys::Fields][any(2) as usize];
            let entities = [2, 5, 40][any(3) as usize];
            let inputs: Vec<(Vec<FactView>, bool)> = (0..2 + any(5))
                .map(|_| {
                    let mut rows: Vec<_> = (0..any(30))
                        .map(|_| {
                            let of = format!("id:{:02}", any(entities));
                            let the = ["test/name", "test/nick"][any(2) as usize];
                            let row = fact(&of, the, &format!("v{}", any(4)));
                            (sort_key(&row, &manifest), row)
                        })
                        .collect();
                    rows.sort_by(|(one, _), (other, _)| one.cmp(other));
                    rows.dedup_by(|(one, _), (other, _)| one == other);
                    if order == Order::Descending {
                        rows.reverse();
                    }
                    let rows = rows
                        .into_iter()
                        .map(|(_, row)| FactView::pending(row, Edition::new(any(3))));
                    (rows.collect(), any(6) == 0)
                })
                .collect();
            let mut answers = Vec::new();
            for waits in [false, true] {
                let streams = inputs.iter().map(|(rows, fails)| -> FactStream<'static> {
                    let failure = || DialogCorpusError::InvalidValue("broken".into());
                    let mut rows = rows
                        .clone()
                        .into_iter()
                        .map(Ok)
                        .chain(fails.then(|| Err(failure())))
                        .collect::<VecDeque<_>>();
                    let (mut left, mut ended) = (0, false);
                    let mut lacks = (0..rows.len() + 1)
                        .map(|_| if waits { any(12).saturating_sub(6) } else { 0 })
                        .collect::<VecDeque<_>>();
                    Box::pin(stream::poll_fn(move |context| {
                        assert!(!ended, "an input is asked for nothing after its end");
                        if left == 0 {
                            left = lacks.pop_front().expect("one a row");
                        }
                        if left > 1 {
                            left -= 1;
                            context.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        left = 0;
                        let row = rows.pop_front();
                        ended = !matches!(row, Some(Ok(_)));
                        Poll::Ready(row)
                    }))
                });
                let merged = merge_grouped(streams.collect(), manifest.clone(), keys, order);
                let rows: Vec<_> = merged.collect().await;
                answers.push(format!("{rows:?}"));
            }
            assert_eq!(answers[0], answers[1], "seed {seed}");
        }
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

    /// Of a claim two streams hold, the copy that stands highest comes out
    /// whole: the layer it says it was read from is the one whose version
    /// it carries, whichever stream is first and in either order.
    #[dialog_common::test]
    async fn it_keeps_the_copy_that_stands_highest() -> anyhow::Result<()> {
        let copy = |edition: u64, layer: &str| {
            FactView::pending(fact("id:a", "test/name", "Alice"), Edition::new(edition))
                .in_layer(layer.parse().expect("a layer"))
        };
        for order in [Order::Ascending, Order::Descending] {
            for [first, second] in [
                [(1, "memory:a"), (3, "memory:z")],
                [(3, "memory:z"), (1, "memory:a")],
            ] {
                let streams = [first, second]
                    .map(|(edition, layer)| -> FactStream<'static> {
                        Box::pin(stream::iter([Ok(copy(edition, layer))]))
                    })
                    .into();
                let merged = merge_grouped(streams, Manifest::default(), MergeKeys::Stored, order);
                let rows: Vec<FactView> = merged
                    .collect::<Vec<_>>()
                    .await
                    .into_iter()
                    .collect::<Result<_, _>>()?;
                let kept: Vec<_> = rows
                    .iter()
                    .map(|row| {
                        (
                            row.standing().map(|(edition, _)| edition),
                            row.layer().map(ToString::to_string),
                        )
                    })
                    .collect();
                assert_eq!(
                    kept,
                    [(Some(Edition::new(3)), Some("memory:z".to_string()))]
                );
            }
        }
        Ok(())
    }

    /// Inputs written under the two value encodings merge as one tree of the
    /// newest would hold their rows: a claim once, at its highest standing,
    /// in that tree's order, whichever input comes first. `5` and `5.0` are
    /// two claims of the older encoding and one of the newer, and records
    /// and symbols lie between the numbers of the one and before those of
    /// the other (#1282).
    #[dialog_common::test]
    async fn it_merges_inputs_of_two_encodings_as_one_tree_holds_them() -> anyhow::Result<()> {
        let older = Manifest {
            value_encoding: 0,
            ..Manifest::default()
        };
        // Another inline length too, so that text may stand elsewhere.
        let shorter = Manifest {
            inline_n: 1,
            ..older.clone()
        };
        let newest = Manifest::default();
        let values = [
            Value::String("text".into()),
            Value::String("text of a longer sort".into()),
            Value::Boolean(true),
            Value::UnsignedInt(5),
            Value::Float(5.0),
            Value::SignedInt(5),
            Value::SignedInt(-3),
            Value::Float(1.5),
            Value::Float(-3.25),
            Value::UnsignedInt(7),
            Value::Symbol("doc/tag".parse()?),
            Value::Record(vec![1, 2, 3]),
        ];
        let mut mix = 1282_u64;
        let mut next = move |below: usize| {
            mix = mix.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (mix >> 33) as usize % below
        };
        for _ in 0..500 {
            let mut inputs = Vec::new();
            let mut expected: Vec<(SortKey, Edition)> = Vec::new();
            for from in [&older, &newest, &shorter] {
                let mut held: Vec<(SortKey, FactView)> = Vec::new();
                for _ in 0..next(9) {
                    let edition = Edition::new(next(1_000) as u64);
                    let fact = Fact {
                        the: "test/tag".parse()?,
                        of: ["id:a", "id:b"][next(2)].parse()?,
                        is: values[next(values.len())].clone(),
                    };
                    let key = sort_key(&fact, from);
                    if held.iter().any(|(other, _)| *other == key) {
                        continue;
                    }
                    let claim = sort_key(&fact, &newest);
                    match expected.iter_mut().find(|(other, _)| *other == claim) {
                        Some((_, highest)) => *highest = edition.max(*highest),
                        None => expected.push((claim, edition)),
                    }
                    held.push((key, FactView::pending(fact, edition)));
                }
                held.sort_by(|(one, _), (other, _)| one.cmp(other));
                let rows: Vec<FactView> = held.into_iter().map(|(_, row)| row).collect();
                inputs.push((from, rows));
            }
            expected.sort_by(|(one, _), (other, _)| one.cmp(other));
            for first in 0..inputs.len() {
                inputs.rotate_left(first);
                let lines: Vec<Manifest> = inputs.iter().map(|(from, _)| (*from).clone()).collect();
                assert_eq!(newest_format(&lines), Some(&newest));
                let streams = inputs.iter().map(|(from, rows)| {
                    let rows: FactStream<'static> =
                        Box::pin(stream::iter(rows.clone().into_iter().map(Ok)));
                    match order_alike(from, &newest) {
                        true => rows,
                        false => runs_in_order(rows, from, newest.clone()),
                    }
                });
                let merged = merge_grouped(
                    streams.collect(),
                    newest.clone(),
                    MergeKeys::Fields,
                    Order::Ascending,
                );
                let mut found = Vec::new();
                for row in merged.collect::<Vec<_>>().await {
                    let row = row?;
                    let (edition, _) = row.standing().expect("a pending row stands");
                    found.push((sort_key(&row.to_owned()?, &newest), edition));
                }
                assert_eq!(found, expected, "{inputs:?}");
            }
        }
        Ok(())
    }

    /// An input that fails within the numbers of a cell fails the merge, and
    /// is not taken for one that ended there.
    #[dialog_common::test]
    async fn it_fails_where_an_input_put_in_order_fails() -> anyhow::Result<()> {
        let older = Manifest {
            value_encoding: 0,
            ..Manifest::default()
        };
        let row = |value: u128| {
            let fact = Fact {
                the: "test/tag".parse().expect("a relation"),
                of: "id:a".parse().expect("an entity"),
                is: Value::UnsignedInt(value),
            };
            FactView::pending(fact, Edition::new(1))
        };
        let failing: FactStream<'static> = Box::pin(stream::iter([
            Ok(row(1)),
            Err(DialogCorpusError::Storage("a block is missing".into())),
        ]));
        let streams: Vec<FactStream<'static>> = vec![
            Box::pin(stream::iter([Ok(row(2))])),
            runs_in_order(failing, &older, Manifest::default()),
        ];
        let rows = merge_grouped(
            streams,
            Manifest::default(),
            MergeKeys::Fields,
            Order::Ascending,
        );
        let found = rows.collect::<Vec<_>>().await;
        assert!(
            matches!(found.last(), Some(Err(DialogCorpusError::Storage(_)))),
            "{found:?}"
        );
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
