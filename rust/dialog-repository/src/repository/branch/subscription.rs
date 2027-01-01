//! Standing query subscriptions, incrementally gated by demand.
//!
//! A [`Subscription`] registers a query once and is then *polled*:
//! each poll compares the branch's current revision against the
//! revision the subscription last evaluated at. Re-evaluation is
//! gated by the subscription's **demand cover** — the set of index
//! key ranges the previous evaluation read, recorded at the `Select`
//! boundary — intersected with the tree diff between the pinned root
//! and the new one:
//!
//! - no root change → nothing to do;
//! - root changed but no diff entry falls inside the cover → the
//!   result cannot have changed; the pin advances without
//!   re-evaluating (this is the point: unrelated writes are free);
//! - a diff entry falls inside a *fact* range → maintain
//!   incrementally when the query supports it (see below), emit the
//!   result [`Delta`], advance the pin;
//! - a diff entry falls inside a range of a fact that *decided* what
//!   the evaluation read (a rule-discovery read, or the pointer of a
//!   durable layer read through a stack) → the rule set or the tree a
//!   layer is read at may have changed, which can affect any row: the
//!   moved pointers are read again, then a full re-evaluation, cover
//!   re-recorded;
//! - a durable layer the evaluation read no fact in moved → a rule derives
//!   what it concludes from any layer that holds it, so the layer's trees
//!   are compared over the ranges of the rules it looked for, beside the
//!   diff above, and a rule that came or went there is a full
//!   re-evaluation too ([`Subscription::rules_stand`]).
//!
//! The cover is the *demanded* range, not the touched data: a scan
//! that came back empty still recorded its range, so absence reads
//! (a fact that wasn't there yet, a rule that wasn't installed yet)
//! are invalidated by later writes into the demanded range.
//!
//! # Incremental maintenance (DRed / FBF)
//!
//! For fact changes, the delta is derived without re-evaluating the
//! whole query: the changed datums name their subject entities, and
//! for each touched entity the retained rows are over-deleted and
//! re-derived by evaluating the query *restricted to that entity*
//! ([`Application::restrict`]) — DRed's delete / re-derive / insert,
//! with the goal-directed re-evaluation playing both the re-derive
//! and insert steps. A row with surviving alternate derivations is
//! simply re-derived, which handles the multi-derivation retraction
//! case (FBF's concern) exactly, without counting.
//!
//! For attribute queries the affected entities are the changed
//! facts' subjects. For concept queries they are discovered against
//! the resolved rule set
//! ([`affected_entities`]): entity-local rules
//! ([`AnalyzedRule::is_entity_local`]) contribute the changed
//! subjects, and non-local rules — concept premises reading *other*
//! entities' facts (a conformance check, a variant's negation) —
//! contribute delta-join heads: the changed fact bound into the
//! premise it matches, the remaining premises joined sideways, the
//! head variable projected. The join reads the state the derivation
//! it looks for holds in: the branch as it is for a fact that became
//! readable, and for one that stopped, the pinned revision under the
//! session overlay rewound to the pinned sequence
//! ([`Branch::view`], [`rewound`]). Recursion and shapes the
//! discovery does not handle fall back to a full recompute, which is
//! always sound.
//! [`recomputes`](Subscription::recomputes) and
//! [`maintenances`](Subscription::maintenances) expose which path
//! each poll took.
//!
//! Deliberately pull-driven: nothing here retains operator state or
//! integrated inputs. Demand transformation over the existing
//! top-down engine is the architecture; the diff is the signal, the
//! cover is the gate, and per-entity re-derivation is the
//! maintenance step. Dynamically maintained demand (cones that grow
//! with data) builds on this same surface.
//!
//! [`AnalyzedRule::is_entity_local`]: dialog_query::rule::analyzer::AnalyzedRule::is_entity_local

use dialog_corpus::tree::CorpusNode;
use dialog_corpus::tree::is_source_storage;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_search_tree::{Manifest, nodes};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::mem::{replace, take};
use std::ops::RangeInclusive;
use std::pin::{Pin, pin};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use super::held_nowhere::Listed;
use crate::placement::{branch_revision_attr, branch_tree_attr, is_discovery, layer_type_attr};
use crate::repository::fetch::Driven;
use dialog_capability::{Fork, Provider};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::{fetch_spilled, selector_range};
use dialog_corpus::{
    AttributeKey, Changes, Entity, EntityKey, Fact, Key, LayerIndex, Overlaid, Selector,
    Speculation, State, Statement, ValueKey,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::archive::{Get, Put};
use dialog_effects::authority::Identify;
use dialog_effects::memory::Resolve;
use dialog_query::concept::query::affected::{
    Elected, affected_by_body, affected_entities, elected_attributes, elected_attributes_of_body,
    rules_about_the_head,
};
use dialog_query::concept::query::fixpoint::{Continuation, Retained};
use dialog_query::error::EvaluationError;
use dialog_query::query::{Application, Output as _, Restriction};
use dialog_query::source::SelectRules;
use dialog_query::{ConceptDescriptor, ConceptQuery, Conclusion, Parameters, QueryHash};
use dialog_search_tree::{Change, KeyRanges};
use dialog_storage::Blake3Hash;
use futures_util::future::{Either, select};
use futures_util::stream::{self, FuturesUnordered};
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde::Serialize;
use tokio::sync::OnceCell;

use super::Erased;
use super::missing::Missing;
use super::moves::Moves;
use super::session::nearby::Nearby;
use super::session::{
    Capabilities, Composite, QueryEnv, QueryLayer, layer_unread, refuse_laid, refused_laid,
};
use crate::repository::archive::erased;
use crate::repository::source::Source;
use crate::rules::is_noted_attribute;
use crate::stack::durable::Noted;
use crate::{
    Branch, Entry, Ephemeral, Frozen, Index, Instant, RemoteSite, Report, Revision, Stack,
};

mod kept;
use kept::Kept;
mod pace;
mod passed;
mod walked;
use pace::{Costs, Meter, Way};
use passed::Passed;
pub(crate) use walked::Walked;

/// How many touched entities a maintained poll re-derives at once.
/// Measured on the catch-up soak's hundred-entity poll (#646): a
/// window of 16 comes within 2% of the best modeled time on mobile,
/// and a wider one holds more reads open for little gain.
const MAINTAIN_WINDOW: usize = 16;

/// How many things a maintained poll looks at for the report alone, in what
/// this replica holds: those the search for the things to derive again left a
/// row out of for a value past a limit.
const DOUBTFUL: usize = 64;

/// The demand cover of one evaluation: every index key range the
/// evaluation's selects read, recorded at the `Select` boundary.
/// Shared (cheaply clonable) so the query environment can append
/// while the evaluation streams.
#[derive(Clone, Debug, Default)]
pub struct Demand {
    /// Every range read: by fact scans (the query's data demand) and by
    /// rule-discovery scans alike. Kept sorted and disjoint as ranges are
    /// recorded, behind a shared handle a poll borrows
    /// ([`Demand::snapshot`]): the scope of a poll's diff is the cover as
    /// it stands, with nothing copied, merged or dropped, and each test
    /// against it is one search.
    all: Arc<Mutex<Arc<Ranges>>>,
    /// Ranges of the facts that decided what the evaluation read, rather
    /// than being read as rows of its answer, again on their own because
    /// a change of one can change any row: it invalidates the whole
    /// result, not one entity's slice. Five kinds are recorded here: the
    /// rule-discovery scans (`dialog.rule/*`), since a change there can
    /// install a rule, the reads of source maps (`dialog.source/names`),
    /// since a change there can change what is said of a rule left out,
    /// the reads of declarations and revocations a report makes, since a
    /// change there can change what is said of any rule,
    /// and, through a stack, the pointer facts of each
    /// durable layer the evaluation read ([`record_pointer`](Self::record_pointer)),
    /// since a change there moves the tree the layer is read at, and what
    /// decides what each layer name the evaluation read stands for
    /// ([`record_layer`](Self::record_layer)). A change
    /// is checked against these first; one that misses them and lands in
    /// [`all`](Self::all) is a fact change.
    decided: Arc<Mutex<Arc<Ranges>>>,
    /// Of those, the ranges of the rule-discovery scans and of the reads of
    /// source maps: what of them a durable layer can hold. The others are of
    /// facts that say where a layer stands and what its name means, and of
    /// declarations, which are read of the primary, `session:` and the stack's
    /// own layer, and never of a durable layer. Only a read through a stack has such layers, so
    /// any other keeps none ([`layered`](Self::layered)).
    rules: Option<Arc<Mutex<Arc<Ranges>>>>,
    /// Whether a fact among those ranges is of an attribute that no note in
    /// the primary speaks of ([`is_noted_attribute`]), so that the notes
    /// alone cannot say that what decided the read stands.
    unnoted: Arc<AtomicBool>,
    /// The durable layers whose pointer this cover holds, by the index of
    /// the line the evaluation read each at, as bits: a read of a layer
    /// already recorded checks one bit and records nothing.
    pointers: Arc<AtomicU64>,
    /// Whether this cover holds what every layer name of a stack stands
    /// for ([`record_layer`](Self::record_layer)): what a read through a
    /// stack naming no layer depends on.
    layers: Arc<AtomicBool>,
    /// The layer names whose resolution this cover holds, each recorded
    /// once: what a read through a stack naming one layer depends on.
    named: Arc<Mutex<Vec<Entity>>>,
    /// The format the recorded ranges are keyed under: the manifest of
    /// the tree the evaluation read. `None` until something is recorded.
    /// Keys checked against the cover are built under it.
    manifest: Arc<Mutex<Option<dialog_search_tree::Manifest>>>,
    /// Whether the evaluation read a revision-bearing metadata
    /// attribute (`dialog.branch/tree` & co). Those facts are
    /// overlay-injected — never in the tree — so no tree diff can
    /// register that they changed; the flag routes the poll straight
    /// to re-evaluation when the head moves. See
    /// [`Subscription::poll`].
    head: Arc<AtomicBool>,
    /// The overlay-injected branch entities whose EAV slices carry
    /// the head-bearing attributes — anchored by the subscription
    /// before evaluation ([`Demand::anchor_metadata`]). An
    /// attribute-unconstrained scan reads every attribute of the
    /// entities it covers, so it must flip `head` — but only when its
    /// entity slice can actually hold one of these entities. Without
    /// the anchor set, every dynamic-attribute probe (e.g. an
    /// optional premise expanding an entity's attributes) would flip
    /// `head` permanently and silently disable incremental
    /// maintenance for the subscription.
    metadata: Arc<Mutex<BTreeSet<Entity>>>,
    /// The rows that the fact scans of this cover's subscription gave to its
    /// evaluations so far, whichever cover recorded them, when the
    /// subscription counts them, and the limit it may set them. A cover of
    /// something other than a subscription counts none.
    meter: Option<Arc<Meter>>,
}

/// The overlay-injected attributes whose values change whenever the
/// branch head moves. `dialog.branch/name` and `dialog.branch/replica`
/// are deliberately NOT here: they are stable per branch, so a query
/// reading only them need not re-evaluate per commit.
const HEAD_ATTRIBUTES: [&str; 3] = [
    "dialog.branch/tree",
    "dialog.branch/edition",
    "dialog.branch/revision",
];

/// Whether a selector could read a head-bearing metadata attribute:
/// an exact `the` match, a covering `the` prefix, or no attribute
/// constraint over an entity slice that can hold the metadata
/// entities (`metadata` — the anchored branch entities). A `the`
/// range that leaves each such attribute out reads none of them.
fn selects_head(selector: &Selector<Constrained>, metadata: &BTreeSet<Entity>) -> bool {
    if let Some(attribute) = selector.attribute() {
        return HEAD_ATTRIBUTES.contains(&attribute.as_str());
    }
    // An attribute range that holds no head-bearing attribute reads none.
    let within = |attribute: &&str| {
        selector
            .attribute_lower()
            .is_none_or(|bound| bound.admits(attribute.as_bytes(), true))
            && selector
                .attribute_upper()
                .is_none_or(|bound| bound.admits(attribute.as_bytes(), false))
    };
    if !HEAD_ATTRIBUTES.iter().any(within) {
        return false;
    }
    if let Some(prefix) = selector.attribute_prefix() {
        return HEAD_ATTRIBUTES
            .iter()
            .any(|attribute| attribute.starts_with(prefix));
    }
    // No attribute constraint: the scan reads every attribute in its
    // entity slice, the metadata included — unless the slice is
    // pinned to an entity that carries none of it (the common
    // dynamic-attribute probe over an ordinary entity). Entity-
    // unconstrained (including value-keyed) scans stay conservative.
    match selector.entity() {
        Some(entity) => metadata.contains(entity),
        None => true,
    }
}

/// Disjoint, sorted ranges, merged as they are recorded, so a cover
/// cannot grow beyond the number of genuinely distinct demanded regions
/// no matter how many (nested, repeated) selectors record into it.
/// Recording and checking a range cost a search each, however many an
/// evaluation records, and a range the cover holds already changes
/// nothing.
type Ranges = KeyRanges<Key>;

/// Record `range` into a cover. A poll's snapshot of the cover is
/// dropped before anything records again, so the shared set is written
/// in place; were one still held, the set would be copied first and the
/// snapshot left as it was taken.
fn record_range(ranges: &Mutex<Arc<Ranges>>, range: RangeInclusive<Key>) {
    // A scan of bounds that cross, such as `>= 10` and `< 1`, reads no key,
    // so no change of a key can change what it read.
    if range.start() > range.end() {
        return;
    }
    let mut ranges = ranges.lock().expect("demand lock");
    if ranges.contains_range(&range) {
        return;
    }
    Arc::make_mut(&mut ranges).insert(range);
}

/// Record `range` into a cover as [`record_range`] does, copying it only where
/// the cover does not hold it yet: an evaluation looks for the same rules
/// again and again, and all but the first find them recorded.
fn record_copy(ranges: &Mutex<Arc<Ranges>>, range: &RangeInclusive<Key>) {
    if ranges.lock().expect("demand lock").contains_range(range) {
        return;
    }
    record_range(ranges, range.clone());
}

fn covers_key(ranges: &Mutex<Arc<Ranges>>, key: &Key) -> bool {
    ranges.lock().expect("demand lock").contains(key.as_ref())
}

impl Demand {
    /// An empty cover.
    pub fn new() -> Self {
        Self::default()
    }

    /// A cover that counts the rows its reads give into `rows`, for a
    /// test measuring what an evaluation outside a subscription reads.
    #[cfg(test)]
    pub(crate) fn counting_into(rows: Arc<AtomicUsize>) -> Self {
        Self {
            meter: Some(Arc::new(Meter::new(rows))),
            ..Self::default()
        }
    }

    /// What counts the rows this cover's reads give, when they are counted.
    ///
    /// A scan the meter counts gives nothing more once the limit is reached,
    /// and wakes nobody. It is for work driven by [`Meter::run`], which drops
    /// it then; awaited any other way it would never end.
    pub(crate) fn meter(&self) -> Option<&Arc<Meter>> {
        self.meter.as_ref().filter(|meter| meter.counts())
    }

    /// An empty cover whose reads `meter` counts.
    fn metered(meter: &Arc<Meter>) -> Self {
        Self {
            meter: Some(meter.clone()),
            ..Self::default()
        }
    }

    /// A cover of a read through a stack, if `layered`: one that keeps the
    /// ranges a durable layer can hold on their own ([`rules`](Self::rules)).
    fn layered(mut self, layered: bool) -> Self {
        self.rules = layered.then(Arc::default);
        self
    }

    /// Record a fact scan's demanded range. The range covers
    /// everything the selector's scan would touch — including where
    /// no entries exist, so misses are demanded too.
    ///
    /// The range is built under `manifest`, the format of the tree the
    /// scan reads (the query environment resolves it from the branch's
    /// root). A range built under another format's `inline_n` or
    /// `spill_prefix` would bracket the wrong keys for a value-constrained
    /// selector, so a write inside the real scanned range would fail to
    /// invalidate the reader.
    pub(crate) fn record(
        &self,
        selector: &Selector<Constrained>,
        manifest: &dialog_search_tree::Manifest,
    ) {
        self.keyed_under(manifest);
        // A tree with a band for each number type scans some selectors without
        // their bounds, and one with a band for all of them scans a number as
        // a range: of every type that holds it, and of every number its places
        // read as it. The cover must hold what the scan reads.
        let ranged = selector
            .value()
            .is_some_and(|value| value.data_type().is_number());
        let fitted;
        let selector = if manifest.value_encoding == dialog_corpus::NUMBER_BAND && !ranged {
            selector
        } else {
            fitted = selector.clone().for_manifest(manifest);
            &fitted
        };
        record_range(&self.all, selector_range(selector, manifest));
        let metadata = self.metadata.lock().expect("demand metadata lock");
        if selects_head(selector, &metadata) {
            self.head.store(true, Ordering::Relaxed);
        }
    }

    /// Anchor the branch entity that carries the head-bearing
    /// metadata attributes, so entity-pinned attribute-unconstrained
    /// scans over *other* entities do not flip the head flag. Called
    /// by the subscription before each evaluation; idempotent, and
    /// sticky across the Arc-backed clones recording flows through.
    pub(crate) fn anchor_metadata(&self, entity: Entity) {
        self.metadata
            .lock()
            .expect("demand metadata lock")
            .insert(entity);
    }

    /// Record the demanded range of a rule-discovery scan, or of a read
    /// of source maps, built under `manifest` as in [`Demand::record`].
    pub(crate) fn record_rules(
        &self,
        selector: &Selector<Constrained>,
        manifest: &dialog_search_tree::Manifest,
    ) {
        self.keyed_under(manifest);
        if !selector.attribute().is_some_and(is_noted_attribute) {
            self.record_unnoted();
        }
        self.record_deciding(&selector_range(selector, manifest));
    }

    /// Record the demanded range of a read of the primary alone that decides
    /// what is said of rules, a declaration's or a revocation's, built under
    /// `manifest` as in [`Demand::record`]. No durable layer is compared for
    /// it.
    pub(crate) fn record_judged(
        &self,
        selector: &Selector<Constrained>,
        manifest: &dialog_search_tree::Manifest,
    ) {
        self.keyed_under(manifest);
        let range = selector_range(selector, manifest);
        record_copy(&self.all, &range);
        record_copy(&self.decided, &range);
    }

    /// Record `range`, of facts that decide what is read and that a durable
    /// layer can hold.
    fn record_deciding(&self, range: &RangeInclusive<Key>) {
        record_copy(&self.all, range);
        record_copy(&self.decided, range);
        if let Some(rules) = &self.rules {
            record_copy(rules, range);
        }
    }

    /// Record that a fact no note speaks of decided the read.
    pub(crate) fn record_unnoted(&self) {
        self.unnoted.store(true, Ordering::Relaxed);
    }

    /// Whether a fact no note speaks of decided the read.
    pub(crate) fn unnoted(&self) -> bool {
        self.unnoted.load(Ordering::Relaxed)
    }

    /// Record rule-discovery ranges already built under `manifest`: what
    /// a rule set served from a cache demanded when it was assembled.
    pub(crate) fn record_rule_ranges(
        &self,
        manifest: &dialog_search_tree::Manifest,
        ranges: &[RangeInclusive<Key>],
    ) {
        self.keyed_under(manifest);
        for range in ranges {
            self.record_deciding(range);
        }
    }

    /// The ranges of the facts that decided what was read and that a durable
    /// layer can hold ([`rules`](Self::rules)); `None` for a read through no
    /// stack.
    fn rule_ranges(&self) -> Option<Arc<Ranges>> {
        let rules = self.rules.as_ref()?;
        Some(rules.lock().expect("demand lock").clone())
    }

    /// Record that the evaluation read the durable layer `layer`, read
    /// at the line at `line` of its composite: the range of the layer's
    /// entity in the primary, built under `manifest`, the primary's,
    /// which holds the layer's pointer facts (`dialog.branch/revision`
    /// and `dialog.branch/tree`, see [`Pointer`](crate::placement::Pointer))
    /// and nothing else but its declaration, joins the facts that
    /// decided what was read. One range per layer, recorded once per
    /// cover: a later read of the same line checks a bit.
    pub(crate) fn record_pointer(
        &self,
        line: usize,
        layer: &Entity,
        manifest: &dialog_search_tree::Manifest,
    ) {
        let bit = 1u64.checked_shl(line as u32).unwrap_or(0);
        if bit != 0 && self.pointers.load(Ordering::Relaxed) & bit != 0 {
            return;
        }
        self.keyed_under(manifest);
        let range = selector_range(&Selector::new().of(layer.clone()), manifest);
        record_range(&self.all, range.clone());
        record_range(&self.decided, range);
        self.pointers.fetch_or(bit, Ordering::Relaxed);
    }

    /// Record that the evaluation, reading through a stack, resolved
    /// `layer`, the layer its read names, or with none every layer name
    /// (see [`layout`](crate::stack::layout)): what decides what a name
    /// stands for joins the facts that decided what was read, so a
    /// change to it re-evaluates. For one name, its `dialog.layer/type`
    /// cell and its pointer cells (`dialog.branch/revision` and
    /// `dialog.branch/tree`), wherever they lie: the primary's tree, its
    /// session store, the stack's own layer. For none, the
    /// `dialog.layer/type` cell of every name. A name that resolves to no
    /// layer reads empty and is recorded all the same, so its declaration
    /// arriving re-evaluates the read. A stack's own declarations lie in
    /// no store: a change to them moves the stack's generation, which a
    /// poll compares instead. Recorded once per name per cover, at the
    /// first read naming it, never per row: a later read checks a flag or
    /// a short list.
    pub(crate) fn record_layer(
        &self,
        layer: Option<&Entity>,
        manifest: &dialog_search_tree::Manifest,
    ) {
        let selectors = match layer {
            None => {
                if self.layers.swap(true, Ordering::Relaxed) {
                    return;
                }
                vec![Selector::new().the(layer_type_attr())]
            }
            Some(layer) => {
                let mut named = self.named.lock().expect("demand lock");
                if named.contains(layer) {
                    return;
                }
                named.push(layer.clone());
                [
                    layer_type_attr(),
                    branch_revision_attr(),
                    branch_tree_attr(),
                ]
                .into_iter()
                .map(|the| Selector::new().the(the).of(layer.clone()))
                .collect()
            }
        };
        self.keyed_under(manifest);
        for selector in selectors {
            let range = selector_range(&selector, manifest);
            record_range(&self.all, range.clone());
            record_range(&self.decided, range);
        }
    }

    /// Note the format a range is recorded under. One evaluation reads
    /// one branch, so every range shares it.
    fn keyed_under(&self, manifest: &dialog_search_tree::Manifest) {
        let mut recorded = self.manifest.lock().expect("demand manifest lock");
        debug_assert!(
            recorded
                .as_ref()
                .is_none_or(|recorded| recorded == manifest),
            "one demand cover must be keyed under one format"
        );
        *recorded = Some(manifest.clone());
    }

    /// The format the recorded ranges are keyed under, or `None` while
    /// nothing is recorded. A key checked against the cover is built
    /// under it: one built under another format brackets other bytes,
    /// and would miss a range the evaluation really read.
    pub(crate) fn manifest(&self) -> Option<dialog_search_tree::Manifest> {
        self.manifest.lock().expect("demand manifest lock").clone()
    }

    /// Whether the key falls inside any recorded range.
    pub fn covers(&self, key: &Key) -> bool {
        covers_key(&self.all, key)
    }

    fn covers_decided(&self, key: &Key) -> bool {
        covers_key(&self.decided, key)
    }

    /// The cover as it stands, and the ranges of what decided the read
    /// (see [`decided`](Self::decided)), each sorted and disjoint: the
    /// first is the scope a cover-gated tree diff walks. Taking them
    /// shares the sets, copying no range, so a poll whose evaluations
    /// recorded nothing new does no work in the size of its cover to
    /// build its scope, or to drop it.
    pub(crate) fn snapshot(&self) -> (Arc<Ranges>, Arc<Ranges>) {
        (
            self.all.lock().expect("demand lock").clone(),
            self.decided.lock().expect("demand lock").clone(),
        )
    }

    /// Every recorded range (facts and rules), sorted and disjoint.
    #[cfg(test)]
    pub(crate) fn ranges(&self) -> Vec<RangeInclusive<Key>> {
        self.snapshot()
            .0
            .iter()
            .map(|(start, end)| start.clone()..=end.clone())
            .collect()
    }

    /// Number of distinct recorded ranges.
    pub fn len(&self) -> usize {
        self.all.lock().expect("demand lock").len()
    }

    /// Whether nothing was demanded.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether the evaluation read a revision-bearing metadata
    /// attribute, making the result head-dependent.
    pub fn depends_on_head(&self) -> bool {
        self.head.load(Ordering::Relaxed)
    }
}

/// The change to a subscription's result set between two polls, kept
/// in dialog-query so that what reads a subscription need not name this
/// crate. Re-exported here, at the path it had.
pub use dialog_query::query::Delta;

/// A standing query over a branch. Created by
/// [`Branch::subscribe`]; driven by [`poll`](Subscription::poll).
pub struct Subscription<Q: Application> {
    branch: Arc<Branch>,
    query: Q,
    /// What changed between the last heads, shared with every live query of
    /// the branch.
    moves: Arc<Moves>,
    /// The revision the retained results were evaluated at. `None`
    /// until the first poll.
    revision: Option<Revision>,
    /// The [`Ephemeral`](crate::Ephemeral) sequence the retained results
    /// were evaluated at. The branch's session overlay is off-tree, so
    /// its changes are invisible to the tree diff; the instants it
    /// minted since this sequence are the delta instead
    /// ([`Ephemeral::since`](crate::Ephemeral::since)).
    overlay_sequence: u64,
    /// The stack the subscription reads through, if any: its memory
    /// layers are read beside the branch, each attribute from the layer
    /// it is placed on, and each layer is observed as the branch's
    /// session overlay is (see [`Stack::subscription`]).
    stack: Option<Stack>,
    /// The sequence each of the stack's memory layers stood at when
    /// the retained results were evaluated, parallel to the stack's
    /// layers: what a maintained poll rewinds each layer to. The stack
    /// holds the same layers while its generation stands, and a poll at
    /// another generation evaluates afresh, so the two stay parallel. A
    /// durable layer has no entry: its pointer facts
    /// in the primary are in the demand cover, so the primary's diff
    /// says when it moved (see [`Demand::record_pointer`]).
    memory_sequences: Vec<u64>,
    /// The tree each of the stack's durable layers stood at when its rules
    /// were last compared, or the results evaluated: what says which rules
    /// a layer whose pointer moved has gained or lost. A layer not listed
    /// held none.
    placed: Vec<(Entity, Placed)>,
    /// What the primary said of each durable layer at the revision the
    /// results are held at ([`Noted`]): where it says the same of a layer's
    /// rules, a poll believes that none changed and reads no layer.
    noted: HashMap<Entity, Noted>,
    /// Whether a poll believed the primary since [`placed`](Self::placed)
    /// was read, so a [`Check`] has something to look at.
    believed: bool,
    /// Whether a check found that a rule changed all the same: the next poll
    /// evaluates afresh.
    misled: bool,
    /// The generation of the stack's layers the retained results were
    /// evaluated at (see [`layout`](crate::stack::layout)): what each
    /// layer name the evaluation read stood for. A poll that finds
    /// another evaluates afresh, as for a change among what decided the
    /// read. None without a stack.
    generation: u64,
    /// The demand cover recorded during the last evaluation.
    demand: Demand,
    /// What was read before that, and is fetched still.
    passed: Passed,
    /// The last evaluation's full result, retained to compute the
    /// next delta, indexed by the entity each row is about.
    results: Kept<Q::Conclusion>,
    /// The retained fixpoint answer tables when the subscribed
    /// concept is recursive: additions extend them semi-naively;
    /// recomputes rebuild them.
    fixpoint: Arc<Mutex<Retained>>,
    initialized: bool,
    /// Full evaluations performed (first poll + fallbacks).
    recomputes: usize,
    /// Polls maintained incrementally (per-entity re-derivation).
    maintenances: usize,
    /// How many touched entities a maintained poll re-derives at once.
    window: usize,
    /// What [`with`](Self::with) laid over every evaluation: read beside
    /// the branch as a query layer's changes are, and written nowhere.
    laid: Changes,
    /// Whether something was laid after an evaluation: what is retained
    /// was evaluated without it, so the next poll evaluates afresh.
    relaid: bool,
    /// What was held nowhere when the retained results were evaluated: they
    /// were evaluated without it (see [`Branch::held_nowhere`]).
    lacking: Arc<Listed>,
    /// What the retained results left out: what the last full evaluation
    /// reported, and every poll maintained since added to it. A full
    /// evaluation begins a new one, so a rule left out that is gone since
    /// is no longer said.
    report: Report,
    /// How many blocks the env had fetched when the last poll that found
    /// something changed began.
    began: u64,
    /// Counts the rows the evaluations read, across covers.
    meter: Arc<Meter>,
    /// Whether the count is told ([`counting`](Self::counting)).
    counting: bool,
    /// What each way to answer a change that touches every row read when
    /// it was last taken.
    costs: Costs,
    /// The rows the retained results miss for a value past a limit.
    missing: Missing,
}

impl Branch {
    /// Register a standing query over this branch. The subscription
    /// evaluates on its first [`poll`](Subscription::poll) and is
    /// incrementally gated afterwards.
    ///
    /// Reads observe the branch's transient session overlay
    /// ([`Branch::overlay`]) like every other read path, and a poll
    /// picks up overlay changes: asserting an ephemeral fact into
    /// the overlay propagates to the branch's subscriptions as a
    /// result delta on their next poll, maintained incrementally from
    /// the overlay's instants like a tree change.
    pub fn subscribe<Q: Application>(&self, query: Q) -> Subscription<Q> {
        Subscription::over(self.clone(), None, query)
    }
}

impl Stack {
    /// A standing query over this stack, the stack's alone: the primary
    /// and every layer it holds, each attribute read from the layer it
    /// is placed on. The subscription evaluates on its first
    /// [`poll`](Subscription::poll) and is incrementally gated
    /// afterwards: a commit to the primary, a share a dispatch lands in
    /// a memory layer, and a write to the primary's session overlay each
    /// propagate as a result delta, maintained incrementally from the
    /// layer's instants like a tree change. A placement that moved
    /// re-evaluates the query, since which layer a row is read from
    /// changed.
    ///
    /// This is the evaluation itself, polled by whoever holds it. To
    /// share one evaluation of a query among every reader of it, polled
    /// once per [`settle`](Stack::settle) and delivered to each, use
    /// [`Stack::subscribe`].
    pub fn subscription<Q: Application>(&self, query: Q) -> Subscription<Q> {
        Subscription::over(self.primary().clone(), Some(self.clone()), query)
    }
}

impl<Q: Application> Subscription<Q> {
    /// A standing query over `branch`, read through `stack` when there
    /// is one.
    fn over(branch: impl Into<Arc<Branch>>, stack: Option<Stack>, query: Q) -> Self {
        let meter = Arc::new(Meter::new(Arc::default()));
        let branch = branch.into();
        Subscription {
            moves: branch.moves(),
            branch,
            query,
            revision: None,
            overlay_sequence: 0,
            stack,
            // The first poll evaluates, and pins the layers the stack
            // holds then.
            memory_sequences: Vec::new(),
            placed: Vec::new(),
            noted: HashMap::new(),
            believed: false,
            misled: false,
            generation: 0,
            demand: Demand::metered(&meter),
            passed: Passed::default(),
            results: Kept::default(),
            fixpoint: Arc::default(),
            initialized: false,
            recomputes: 0,
            maintenances: 0,
            window: MAINTAIN_WINDOW,
            laid: Changes::new(),
            relaid: false,
            lacking: Arc::default(),
            report: Report::default(),
            meter,
            began: 0,
            counting: false,
            costs: Costs::default(),
            missing: Missing::default(),
        }
    }

    /// This subscription with `statement` laid over every evaluation of
    /// it, as [`QueryLayer::with`] lays one over a query. A deductive
    /// rule laid so is resolved by each poll and derives through what it
    /// reads: a change to a fact it reads arrives as a delta, as a change
    /// to a fact the query reads does. It is not committed and not
    /// written to the session overlay, so no other subscription or query
    /// sees it. Chainable. Laid after a poll, it makes the next poll
    /// evaluate afresh, not maintain what was kept without it, and
    /// answer the change between the two: what the statement adds and
    /// takes away. What is laid is part of the subscription's
    /// [`identity`](Self::identity).
    ///
    /// A rule a commit would refuse for what it concludes fails the next
    /// poll, as it fails a select [`QueryLayer::with`] lays it over.
    pub fn with<S: Statement>(mut self, statement: S) -> Self {
        statement.assert(&mut Overlaid(&mut self.laid));
        if self.initialized {
            self.relaid = true;
            // The retained fixpoint was reached without what is laid.
            self.fixpoint = Arc::default();
        }
        self
    }

    /// What identifies this subscription: its query's [`QueryHash`]
    /// with nothing laid, as the shared [`Stack::subscribe`] names it,
    /// and with statements laid, [`QueryHash::laid`] of the writes they
    /// make, each once and in one order, so the order they were laid in
    /// does not name it apart. Two
    /// subscriptions of one query with different statements laid answer
    /// differently, and are named apart. A rule's source map is no part
    /// of what names it ([`laid_writes`]): one rule laid under two
    /// spellings is one identity, and the two subscriptions answer alike,
    /// though a refusal of the rule may be said in either spelling
    /// (`EvaluationError::RefusedRule`'s text differs). `None` when the
    /// query, or what is laid, has no encoding to hash.
    pub fn identity(&self) -> Option<QueryHash>
    where
        Q: Serialize,
    {
        let query = QueryHash::of(&self.query)?;
        if self.laid.is_empty() {
            return Some(query);
        }
        let writes = laid_writes(&self.laid)?;
        Some(query.laid(writes.iter().map(Vec::as_slice)))
    }
}

/// Each write `laid` makes, in its canonical (DAG-CBOR) encoding, each
/// once and sorted: what [`QueryHash::laid`] names a subscription by, so
/// statements laid in any order, or one laid twice, name it alike. A
/// batch keeps the claims of one entity's attribute in the order they
/// were made, which is no part of what is laid. `None` when a write has
/// no such encoding.
pub(crate) fn laid_writes(laid: &Changes) -> Option<Vec<Vec<u8>>> {
    // A rule's source map is how it was written, never what it is: two
    // spellings of one rule laid are one subscription.
    let names = |relation: &dialog_corpus::Relation| is_source_storage(relation.as_str());
    let mut writes = Vec::new();
    for (entity, relation, change) in laid.iter() {
        if names(relation) {
            continue;
        }
        writes.push(serde_ipld_dagcbor::to_vec(&(None::<&Entity>, entity, relation, change)).ok()?);
    }
    for (layer, entity, relation, change) in laid.iter_in() {
        if names(relation) {
            continue;
        }
        writes.push(serde_ipld_dagcbor::to_vec(&(Some(layer), entity, relation, change)).ok()?);
    }
    for asset in laid.assets() {
        writes.push(serde_ipld_dagcbor::to_vec(&("asset", asset)).ok()?);
    }
    writes.sort_unstable();
    writes.dedup();
    Some(writes)
}

/// Classify what `instants` of a session overlay changed within
/// `demand`'s cover: the exact facts they asserted and retracted,
/// filtered by their index keys against the cover, with no diff to
/// compute. A change inside a range of what decided the read is
/// [`Touched::Decided`].
///
/// The keys are built under the manifest the cover was recorded in
/// ([`Demand::manifest`]): the cover brackets keys of that format, and a
/// key built under another one (the default, say, for a tree whose
/// values spill at another length) would fall outside a range the
/// evaluation really read. A cover nothing was recorded in covers no
/// key, so it is touched by nothing.
fn touched_by(demand: &Demand, instants: Vec<crate::Instant>) -> Touched {
    let Some(manifest) = demand.manifest() else {
        return Touched::Nothing;
    };
    let mut subjects = BTreeSet::new();
    let mut asserted = Vec::new();
    let mut retracted = Vec::new();
    let mut seen = BTreeSet::new();
    let declares = layer_type_attr();
    for instant in instants {
        for (arriving, facts) in [(true, instant.asserted), (false, instant.retracted)] {
            for fact in facts {
                let keys = [
                    EntityKey::from_fact(&fact, &manifest).into_key(),
                    AttributeKey::from_fact(&fact, &manifest).into_key(),
                    ValueKey::from_fact(&fact, &manifest).into_key(),
                ];
                // A session layer's or a channel's discovery record
                // declares nothing: the layer reads as empty before it
                // exists, so its coming to exist changes no read's
                // meaning, and the record is a fact like any other.
                let recorded = fact.the == declares && is_discovery(&fact.of, &fact.is);
                if !recorded && keys.iter().any(|key| demand.covers_decided(key)) {
                    return Touched::Decided;
                }
                // A key outside the ranges of what decided the read is a
                // fact change if it is in the cover at all.
                if !keys.iter().any(|key| demand.covers(key)) {
                    continue;
                }
                if !seen.insert((
                    arriving,
                    fact.of.to_string(),
                    fact.the.to_string(),
                    fact.is.to_bytes(),
                )) {
                    continue;
                }
                subjects.insert(fact.of.clone());
                if arriving {
                    asserted.push(fact);
                } else {
                    retracted.push(fact);
                }
            }
        }
    }
    if subjects.is_empty() {
        Touched::Nothing
    } else {
        Touched::Facts {
            subjects,
            asserted,
            retracted,
        }
    }
}

/// `asserted` and `retracted` widened to the readable change under
/// `elected`: for each touched cell of an attribute read as
/// single-valued, every claim the cell holds now, read through `env`,
/// is asserted, and every claim it held before, the same less the
/// raw assertions plus the raw retractions, is retracted. A claim the
/// move left in place lands on both sides, since which claim the read
/// elects may have changed either way; re-derivation settles it. A
/// cell of an attribute read as many-valued is left as the moves
/// report it: every claim is read, so the moves are the change.
///
/// A claim is named here without its layer. Where more than one layer holds
/// claims of a cell, one asserted in a layer may have stood in another
/// before, and is retracted too: the session takes the value the primary
/// was read as, and the primary moves on. Where one layer holds them all, a
/// claim that stood in another is among the raw retractions.
async fn widened<'a>(
    env: &QueryEnv<'a>,
    asserted: &[Fact],
    retracted: &[Fact],
    elected: &Elected,
) -> Result<(Vec<Fact>, Vec<Fact>), EvaluationError> {
    let identity = |fact: &Fact| {
        (
            fact.of.to_string(),
            fact.the.to_string(),
            fact.is.to_bytes(),
        )
    };
    let mut cells: Vec<(Entity, dialog_corpus::Relation)> = Vec::new();
    for fact in asserted.iter().chain(retracted) {
        if elected.includes(&fact.the)
            && !cells
                .iter()
                .any(|(of, the)| *of == fact.of && *the == fact.the)
        {
            cells.push((fact.of.clone(), fact.the.clone()));
        }
    }
    let mut widened_asserted = asserted.to_vec();
    let mut widened_retracted = retracted.to_vec();
    if cells.is_empty() {
        return Ok((widened_asserted, widened_retracted));
    }
    let raw_asserted: BTreeSet<_> = asserted.iter().map(identity).collect();
    let mut have_asserted = raw_asserted.clone();
    let mut have_retracted: BTreeSet<_> = retracted.iter().map(identity).collect();
    for (of, the) in cells {
        let selector = Selector::new().the(the).of(of);
        let failed = |error| EvaluationError::Store(format!("cell read: {error}"));
        let claims: Vec<(Fact, LayerIndex)> =
            Provider::<dialog_corpus::SelectIn<'_>>::execute(env, selector)
                .await
                .map_err(failed)?
                .rows
                .map(|row| row.and_then(|(view, layer)| Ok((view.to_owned()?, layer))))
                .try_collect()
                .await
                .map_err(failed)?;
        let several = claims.windows(2).any(|pair| pair[0].1 != pair[1].1);
        for (claim, _) in claims {
            let key = identity(&claim);
            if (several || !raw_asserted.contains(&key)) && have_retracted.insert(key.clone()) {
                widened_retracted.push(claim.clone());
            }
            if have_asserted.insert(key) {
                widened_asserted.push(claim);
            }
        }
    }
    Ok((widened_asserted, widened_retracted))
}

/// A memory line as one poll reads it: as it stood when the poll began,
/// whatever is written into it meanwhile.
struct Fixed {
    /// The line itself, for the instants it keeps.
    live: Ephemeral,
    /// The line as it stood.
    now: Frozen,
}

impl Fixed {
    fn of(line: &Ephemeral) -> Self {
        Self {
            live: line.clone(),
            now: line.frozen(),
        }
    }

    /// The sequence the poll reads the line at.
    fn sequence(&self) -> u64 {
        self.now.revision().sequence
    }

    /// The instants after `sequence` the poll reads, oldest first, and
    /// none that landed since it began: a fact one of those wrote is in
    /// nothing the poll reads. `None` when the ring no longer reaches back
    /// to `sequence`.
    fn since(&self, sequence: u64) -> Option<Vec<Instant>> {
        let last = self.sequence();
        if sequence == last {
            return Some(Vec::new());
        }
        let mut instants = self.live.since(sequence)?;
        instants.retain(|instant| instant.sequence <= last);
        Some(instants)
    }

    /// The line as the poll reads it, in a handle no write reaches.
    fn line(&self) -> Ephemeral {
        Ephemeral::from(self.now.clone())
    }

    /// The line as it stood at `sequence`: a copy with every move its
    /// instants since then made undone ([`Ephemeral::rewound`]), so a
    /// read of the copy sees what a read at `sequence` saw. The line as
    /// the poll reads it when nothing moved since, and `None` when the
    /// ring no longer reaches `sequence`.
    fn rewound(&self, sequence: u64) -> Option<Ephemeral> {
        let instants = self.since(sequence)?;
        if instants.is_empty() {
            return Some(self.line());
        }
        Some(self.line().rewound(&instants))
    }
}

/// The one state a poll reads, however many evaluations it makes: the
/// branch at the head the poll found, its session overlay and each memory
/// layer of the stack as they stood then, and each durable layer where
/// that head points it. Every evaluation of the poll reads this, so none
/// sees a commit that lands between two of them (#678).
///
/// The head and the memory layers are taken together
/// ([`Shown`](super::shown::Shown)), so a dispatch into both on
/// another thread is in all of them or in none (#1910).
struct Reading<'a> {
    /// The branch at the poll's head.
    primary: Source,
    /// The entity that carries the branch's head-bearing attributes.
    branch: Entity,
    /// The stack's durable layers, by the names their rows bind `in` to.
    durables: Vec<(Entity, Source)>,
    session: Ephemeral,
    memories: Vec<(Entity, Ephemeral)>,
    /// The memory lines above, for what the poll before this one read of
    /// them.
    lines: (&'a Fixed, &'a [(Entity, Fixed)]),
    /// What is laid over the query, with the branch's metadata as of the
    /// poll's head.
    overlay: Ephemeral,
}

impl Reading<'_> {
    /// An environment that reads this state, and says in `report` what is
    /// left out.
    fn environment<'e>(&self, env: &'e Erased<'e>, report: &Report) -> QueryEnv<'e> {
        let composite = self.over(
            self.primary.clone(),
            Some(self.session.clone()),
            self.memories.clone(),
        );
        QueryEnv::reporting(composite, self.overlay.clone(), env, report.clone())
    }

    /// `primary`, with `session` for its session overlay, and `memories`,
    /// over this state's durable layers.
    fn over(
        &self,
        primary: Source,
        session: Option<Ephemeral>,
        memories: Vec<(Entity, Ephemeral)>,
    ) -> Composite {
        let mut sources = vec![primary];
        let mut names = vec![None];
        for (layer, source) in &self.durables {
            sources.push(source.clone());
            names.push(Some(layer.clone()));
        }
        Composite {
            sources,
            memories,
            names,
            channels: Vec::new(),
            session,
            unshared: Vec::new(),
            earlier: None,
        }
    }
}

/// Where a durable layer stands, for telling whether its rules changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Placed {
    /// At this tree, or at none yet.
    At(Option<Blake3Hash>),
    /// At a claim this replica cannot read.
    Unread,
}

/// Where each of `durables` stands, by name.
fn placed(durables: &[(Entity, Source)]) -> Vec<(Entity, Placed)> {
    let layers = durables.iter();
    let layers = layers.map(|(layer, source)| {
        let placed = match source.unread() {
            Some(_) => Placed::Unread,
            None => Placed::At(source.revision().map(|held| *held.tree.hash())),
        };
        (layer.clone(), placed)
    });
    layers.collect()
}

/// What a poll that kept its rows learned of the durable layers' rules.
struct Stand {
    /// What the primary says of the layers.
    noted: HashMap<Entity, Noted>,
    /// Where the layers stand, when they were compared and not believed.
    placed: Option<Vec<(Entity, Placed)>>,
}

/// A comparison of the rules a subscription depends on in the durable layers
/// of its stack, from where the layers stood `before` to where `head` points
/// them. It holds what it needs, so it can run with no hold on the
/// subscription.
pub(crate) struct Check {
    stack: Stack,
    branch: Arc<Branch>,
    head: Option<Revision>,
    before: Vec<(Entity, Placed)>,
    /// The ranges of the rule facts that decided the read, keyed under
    /// `manifest` ([`Demand::rule_ranges`]).
    rules: Arc<Ranges>,
    manifest: Manifest,
}

impl Check {
    /// Compare each layer whose pointer moved: its trees, before and now, over
    /// the ranges of the rule facts that decided the read, and nothing else of
    /// them. So a write of facts into a layer the query reads no fact in is no change.
    ///
    /// A layer another release keyed otherwise than the primary counts as
    /// changed. One whose newest claim this replica cannot read, before or
    /// now, or whose tree misses a block, is [`Rules::Unknown`].
    ///
    /// The layers are compared together: how many were written into does not
    /// add to the round trips.
    pub(crate) async fn run<Env>(&self, env: &Env) -> Result<Rules, EvaluationError>
    where
        Env: crate::OpenStackEnv,
    {
        let durables = self.stack.durables_at(self.head.as_ref(), env).await;
        let durables = durables
            .map_err(|error| EvaluationError::Store(format!("durable layer pointer: {error}")))?;
        let now = placed(&durables);
        let before = &self.before;
        let manifest = &self.manifest;
        let cover = [&*self.rules];
        let subject = self.branch.subject();
        let storage = erased(env);
        let index_at = |hash: Option<Blake3Hash>| match hash {
            Some(hash) => Index::at(subject.clone(), NodeHash::from(hash)),
            None => Index::empty_in(subject.clone()),
        };
        let stood = |layer: &Entity| {
            let found = before.iter().find(|(held, _)| held == layer);
            found.map_or(Placed::At(None), |(_, placed)| *placed)
        };
        // A layer the stack holds no more took its rules with it.
        let gone = (before.iter())
            .filter(|(layer, _)| now.iter().all(|(held, _)| held != layer))
            .map(|(_, placed)| (*placed, Placed::At(None)));
        let moves = (now.iter()).map(|(layer, placed)| (stood(layer), *placed));
        let moved = moves.chain(gone).filter(|(from, to)| from != to);
        // Whether a rule changed, where that can be told.
        let compared = moved.map(async |(from, to)| {
            let (Placed::At(from), Placed::At(to)) = (from, to) else {
                return None;
            };
            let (previous, next) = (index_at(from), index_at(to));
            for (root, tree) in [(from, &previous), (to, &next)] {
                if root.is_some() && tree.manifest(&storage).await.ok()? != *manifest {
                    return Some(true);
                }
            }
            let changes = previous.differentiate_covered(&next, &cover, &storage, &storage);
            let first = Box::pin(changes).try_next().await.ok()?;
            Some(first.is_some())
        });
        let mut compared: FuturesUnordered<_> = compared.collect();
        let mut unknown = false;
        while let Some(changed) = compared.next().await {
            match changed {
                Some(true) => return Ok(Rules::Moved),
                Some(false) => {}
                None => unknown = true,
            }
        }
        drop(compared);
        Ok(match unknown {
            true => Rules::Unknown,
            false => Rules::Stand(now),
        })
    }
}

/// What a comparison of the durable layers' rules found.
pub(crate) enum Rules {
    /// A rule fact the retained results depend on came or went. Where the layers stand is not kept: the
    /// evaluation that follows may fail, and the next poll has to find the
    /// same.
    Moved,
    /// None is known to have, and a layer could not be compared.
    Unknown,
    /// None did, with the layers where they are given.
    Stand(Vec<(Entity, Placed)>),
}

/// What the in-cover changes between two roots touched.
enum Touched {
    /// Nothing inside the cover changed (or the changes cannot
    /// alter any read: tombstones over never-asserted keys).
    Nothing,
    /// A range of what decided the read changed (see
    /// [`Demand::decided`]): the rule set, or the tree a durable layer
    /// is read at, may differ, so any row may be affected.
    Decided,
    /// Only fact ranges changed: the changed facts (deduplicated
    /// across the three index orders) and their subject entities.
    Facts {
        /// Subjects of the changed facts.
        subjects: BTreeSet<Entity>,
        /// Facts that became readable.
        asserted: Vec<Fact>,
        /// Facts that stopped being readable.
        retracted: Vec<Fact>,
    },
}

impl Touched {
    /// Fold another verdict into this one: a rule hit on either side
    /// dominates; fact changes union; nothing is the identity.
    fn merge(self, other: Touched) -> Touched {
        match (self, other) {
            (Touched::Decided, _) | (_, Touched::Decided) => Touched::Decided,
            (Touched::Nothing, other) | (other, Touched::Nothing) => other,
            (
                Touched::Facts {
                    mut subjects,
                    mut asserted,
                    mut retracted,
                },
                Touched::Facts {
                    subjects: more_subjects,
                    asserted: more_asserted,
                    retracted: more_retracted,
                },
            ) => {
                subjects.extend(more_subjects);
                asserted.extend(more_asserted);
                retracted.extend(more_retracted);
                Touched::Facts {
                    subjects,
                    asserted,
                    retracted,
                }
            }
        }
    }
}

/// The rows about one entity as they are derived again, and those missing;
/// `None` where the query says nothing of it.
type Rederived<C> = Option<(Vec<C>, Missing)>;

/// Rows told apart by the entity they are about, each taken out once.
type About<C> = Mutex<HashMap<Entity, Vec<C>>>;

/// The fewest entities a query for several of them is tried for, where the
/// window is smaller.
const SHARE: usize = 16;

/// Some of the entities that a change touches, next to one another in the tree.
struct Share<Q: Application> {
    /// The query for all of them, where it can be asked for several.
    together: Option<Q>,
    /// The rows it found of each, once the first of them is asked for; `None`
    /// where it couldn't tell.
    rows: OnceCell<Option<About<Q::Conclusion>>>,
    /// What it leaves out.
    report: Report,
}

/// A boxed evaluation future. The poll chain's inner evaluations are
/// boxed (rather than returned as `impl Future`) deliberately: an
/// opaque future carries its defining function's `Env:
/// Provider<Select<'s>>` where-clauses, and re-proving those during
/// the *caller's* `Send` check erases every lifetime into
/// independent placeholders — rustc's #100013 limitation, which
/// would make the poll future `!Send` on native. Boxing to `dyn
/// Future + Send` proves `Send` eagerly at the definition site,
/// where the lifetime relations are still known.
#[cfg(not(target_arch = "wasm32"))]
type EvaluationFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, EvaluationError>> + Send + 'a>>;

/// A boxed evaluation future (see the native alias for why).
#[cfg(target_arch = "wasm32")]
type EvaluationFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, EvaluationError>> + 'a>>;

/// Where everything a subscription reads stands at one moment: the
/// branch's head, its session overlay's sequence, and through a stack
/// each memory layer's sequence and each durable layer's head. A poll
/// reads what stands at its start, so polls that all begin while one
/// stamp stands, with it still standing after the last, read one state
/// (see [`LevelSubscription::stamp`]).
#[derive(Clone, Debug, PartialEq)]
pub struct ReadStamp {
    revision: Option<Revision>,
    overlay: u64,
    memories: Vec<u64>,
    durables: Vec<Option<Revision>>,
    /// What is held nowhere, and so left out of what is read.
    lacking: Arc<Listed>,
}

/// The index root a revision pins — `None` for an unborn branch,
/// which has no tree at all.
fn tree_hash(revision: &Option<Revision>) -> Option<Blake3Hash> {
    revision.as_ref().map(|revision| *revision.tree.hash())
}

impl<Q> Subscription<Q>
where
    Q: Application + Clone + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    /// Report each of several equal rows, from now.
    ///
    /// A query may answer one row more than once: an entity a collection
    /// holds under two keys, read without its key. The first poll reports
    /// every row. After that a [`Delta`] says by default which rows are
    /// answered at all, for a reader that keeps a set: of two equal rows,
    /// one that goes is not reported, and the second is. A reader that
    /// keeps every row, or counts them, needs each one that comes or goes,
    /// which is what this reports. Ask for it before the first poll.
    pub fn reporting_each(mut self) -> Self {
        self.results.count();
        self
    }

    /// The retained result of the last evaluation.
    pub fn results(&self) -> &[Q::Conclusion] {
        self.results.rows()
    }

    /// The demand cover recorded by the last evaluation.
    pub fn demand(&self) -> &Demand {
        &self.demand
    }

    /// What the retained results left out: what the last full evaluation
    /// reported, and what each poll maintained since reported, each once.
    /// The evaluation that gave the rows reported it, so reading it
    /// evaluates nothing again.
    ///
    /// Of the rows left out for a value past a limit
    /// ([`Entry::RowsLeftOut`]), a maintained poll says what it finds of the
    /// things it derives again, and no poll derives anything for the report
    /// alone. A rule is said to leave rows out until each thing it left one
    /// out of is derived again without it. Where the thing is not known, as
    /// of a rule the query reads through another thing, of a group, on a
    /// cycle, or past the first 256 things, it is said until the query is
    /// evaluated whole again. A premise that the query never came to ask,
    /// since it left the row out first, is no part of its
    /// [`demand`](Self::demand): a fact of that premise alone wakes no poll,
    /// and changes what is said once the thing is derived again. What was not
    /// looked at, as it lies in blocks that are not on this replica, is not
    /// said.
    pub fn report(&self) -> &Report {
        &self.report
    }

    /// This subscription, counting the rows that its evaluations read from
    /// each fact scan, for [`rows_read`](Self::rows_read).
    pub fn counting(mut self) -> Self {
        self.counting = true;
        self
    }

    /// The rows that the evaluations of this subscription read so far, from
    /// each fact scan, when it counts them ([`counting`](Self::counting)).
    /// A host can compare it across two polls, to measure what one
    /// evaluation costs. `None` for a subscription that does not count.
    pub fn rows_read(&self) -> Option<usize> {
        self.counting.then(|| self.meter.read())
    }

    /// Full evaluations performed so far (the first poll plus every
    /// fallback from incremental maintenance).
    pub fn recomputes(&self) -> usize {
        self.recomputes
    }

    /// Polls that were maintained incrementally: the delta was
    /// derived by re-evaluating only the touched entities (DRed's
    /// delete/re-derive, goal-directed per subject) instead of the
    /// whole query.
    pub fn maintenances(&self) -> usize {
        self.maintenances
    }

    /// Answer the next change that touches every row by the join first, or
    /// with `whole` by the whole evaluation, and turn to the other where it
    /// reads more than `most` rows.
    #[cfg(test)]
    pub(crate) fn answer_first(&mut self, whole: bool, most: usize) {
        let way = if whole { Way::Whole } else { Way::Join };
        self.costs = Costs::beginning_with(way, most, self.results.entities());
    }

    /// How many kept rows the comparisons of re-derived entities and
    /// recomputes have read so far.
    #[cfg(test)]
    pub(super) fn kept_reads(&self) -> usize {
        self.results.reads.load(Ordering::Relaxed)
    }

    /// How many pairs of rows the comparisons of re-derived entities and
    /// recomputes have told equal or not so far.
    #[cfg(test)]
    pub(super) fn kept_comparisons(&self) -> usize {
        self.results.compared.load(Ordering::Relaxed)
    }

    /// Re-derive at most `window` touched entities at once; 1 is the
    /// one-at-a-time order the window replaced.
    #[cfg(test)]
    pub(crate) fn with_window(mut self, window: usize) -> Self {
        self.window = window.max(1);
        self
    }

    /// Poll the subscription against the branch's current state.
    ///
    /// Returns `Ok(None)` when the result is known unchanged: the
    /// branch is at the pinned revision with the session overlay at
    /// the pinned sequence, or the tree or the overlay moved but no
    /// change intersects the demand cover (the pins advance
    /// silently). Returns
    /// `Ok(Some(delta))` after a (re-)evaluation — the first poll
    /// always evaluates, reporting the initial result as `asserted`
    /// rows.
    ///
    /// The poll reads one state, taken before it evaluates anything (see
    /// [`Reading`]), however many evaluations it makes: what it answers
    /// held at one head. A commit or an overlay mutation that lands
    /// meanwhile is read by none of them and re-triggers on the next
    /// poll, so changes are never missed.
    // The `self` and `env` lifetimes are deliberately unified into
    // one named `'a`: the poll future must stay `Send` on native (an
    // axum handler drains subscription polls), and its inner
    // evaluations are boxed `EvaluationFuture`s for the same reason.
    pub async fn poll<'a, Env>(
        &'a mut self,
        env: &'a Env,
    ) -> Result<Option<Delta<Q::Conclusion>>, EvaluationError>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        // What is laid over the query is judged before anything is read,
        // at the first poll it is laid for.
        if !self.laid.is_empty() && (!self.initialized || self.relaid) {
            let laid = Ephemeral::holding(self.laid.clone());
            if let Some(refused) = refused_laid(&laid, Some(self.branch.rule_cache())) {
                let line = Source::from(Arc::clone(&self.branch));
                return Err(Box::pin(refuse_laid(refused, laid, vec![line], env)).await);
            }
        }
        // What each layer name stands for, resolved where `current` and
        // the primary's session store stand: a resolution that changed
        // re-evaluates, whatever else moved. When the head moved while it
        // was read, and the stack holds what the new one declares, the
        // poll begins again at the head there is now. A commit that lands
        // meanwhile and declares nothing is the next poll's to find, and so
        // is what is written into a memory line: a poll that waited for the
        // head to rest would last as long as its writer.
        let mut told = false;
        let (current, generation, session, memories) = loop {
            // The head and the lines as they stand together: a write into
            // the branch and a layer is in both or in neither. Taken in
            // place, as every poll does it, whatever changed.
            let (current, session, memories): (_, _, Vec<(Entity, Fixed)>);
            {
                let _whole = self.branch.shown().whole();
                current = self.branch.revision();
                session = Fixed::of(self.branch.overlay());
                memories = self
                    .memories()
                    .iter()
                    .map(|(layer, memory)| (layer.clone(), Fixed::of(memory)))
                    .collect();
            }
            // Taken where the poll first finds something changed: one that
            // finds nothing asks the env for nothing. What `resolve` fetched
            // before the head moved under it is not counted.
            let sequences = memories.iter().map(|(_, memory)| memory.sequence());
            if !told
                && (current != self.revision
                    || session.sequence() != self.overlay_sequence
                    || sequences.ne(self.memory_sequences.iter().copied()))
            {
                self.began = Provider::<Speculation>::execute(env, ()).await.fetched();
                told = true;
            }
            if let Some(generation) = self.resolve(env, current.as_ref()).await? {
                break (current, generation, session, memories);
            }
        };
        let sequence = session.sequence();
        let sequences: Vec<u64> = memories
            .iter()
            .map(|(_, memory)| memory.sequence())
            .collect();
        // A session layer the stack created since the last poll, by the
        // first write into it, stood empty at sequence 0 when it was
        // pinned: the stack lists its layers in the order it created
        // them, so the new ones are the last.
        if self.memory_sequences.len() < sequences.len() {
            self.memory_sequences.resize(sequences.len(), 0);
        }
        // A fixed read can keep its rows across unrelated catalog changes.
        // Still run the normal data-diff path: a title write and a layer
        // declaration can be coalesced into this very poll.
        if self.initialized
            && generation != self.generation
            && !self.demand.layers.load(Ordering::Relaxed)
        {
            self.repoint(env, current.as_ref()).await?;
            let named = self.demand.named.lock().expect("demand lock");
            if !named.is_empty()
                && self.stack.as_ref().is_some_and(|stack| {
                    stack.retains_layer_bindings(self.generation, &named, current.as_ref())
                })
            {
                self.generation = generation;
                // Durable positions can move. The recorded ranges remain valid.
                self.demand.pointers.store(0, Ordering::Relaxed);
            }
        }
        // What was set aside and is not any more is here since, or left with
        // the head that named it. No diff of two trees says the first, and
        // the tree that held the second reads no more: evaluate afresh.
        let lacking = self.branch.writer().held_nowhere();
        let arrived = self.initialized && !lacking.covers(&self.lacking);
        // Rows that say which layers they leave out stand while those do.
        let unread_moved = self.initialized && self.unread_moved(env, current.as_ref()).await?;
        if self.initialized
            && !self.relaid
            && !self.misled
            && !unread_moved
            && !arrived
            && generation == self.generation
        {
            let head_moved = current != self.revision;
            let overlay_moved = sequence != self.overlay_sequence;
            let memories_moved = sequences != self.memory_sequences;
            if !head_moved && !overlay_moved && !memories_moved {
                return Ok(None);
            }
            // A head-dependent result — one that read
            // `dialog.branch/tree` & co — changes on every commit by
            // construction (the binding itself moves), and those
            // metadata facts are overlay-injected, invisible to the
            // tree diff below. Skip the gate and re-evaluate when the
            // head moved; an overlay-only move leaves them alone.
            // A durable layer stands where the primary's pointer facts
            // of it say, and the cover holds those facts of each layer
            // the evaluation read (see `Demand::record_pointer`): a head
            // that moved one is a change the diff below finds among what
            // decided the read, whoever moved it, this stack, another
            // stack or another handle. The layer is then read where the
            // new head points it, and the query re-evaluates.
            // A branch that held nothing holds only what arrived, and with no
            // row kept there is none to maintain. The first query polled then
            // walks what arrived, which is every fact there is, and so brings
            // the tree here in a few wide rounds. One polled after it is asked
            // anew, which reads what it asks for alone, unless it lacks a
            // block of that.
            let arrived = head_moved && self.revision.is_none() && self.results.is_empty();
            let anew = arrived && self.branch.walked().is(current.as_ref()) && {
                let reading = self
                    .reading(env, current.as_ref(), &session, &memories)
                    .await?;
                self.is_held(env, &reading).await?
            };
            if !anew && !(head_moved && self.demand.depends_on_head()) {
                let mut touched = Touched::Nothing;
                let mut stand = None;
                if head_moved {
                    let (facts, rules) = self.touched_with_rules(env, &current).await?;
                    touched = touched.merge(facts);
                    stand = rules;
                }
                if overlay_moved && !matches!(touched, Touched::Decided) {
                    touched = touched.merge(self.touched_overlay(&session));
                }
                if memories_moved && !matches!(touched, Touched::Decided) {
                    touched = touched.merge(self.touched_memories(&memories));
                }
                match touched {
                    Touched::Nothing => {
                        self.lacking = lacking;
                        self.stand(stand);
                        self.revision = current;
                        self.overlay_sequence = sequence;
                        self.memory_sequences = sequences;
                        return Ok(None);
                    }
                    Touched::Facts {
                        subjects,
                        asserted,
                        retracted,
                    } => {
                        let reading = self
                            .reading(env, current.as_ref(), &session, &memories)
                            .await?;
                        let whole = self.recomputes;
                        let answered = self
                            .answer(env, &reading, &subjects, &asserted, &retracted)
                            .await?;
                        if let Some(delta) = answered {
                            self.lacking = lacking;
                            match (stand, self.recomputes > whole) {
                                // It read the layers' rules where they stand,
                                // so nothing is believed of them.
                                (Some(stand), true) => self.noted = stand.noted,
                                (stand, _) => self.stand(stand),
                            }
                            self.moves.read(&self.demand.snapshot().0);
                            self.revision = current;
                            self.overlay_sequence = sequence;
                            self.memory_sequences = sequences;
                            return Ok(Some(delta));
                        }
                        // Not maintainable for this query/rule shape:
                        // fall through to a full recompute.
                    }
                    // A change to what decided the read can install or
                    // change a rule, or move a durable layer, which can
                    // affect any row: recompute.
                    Touched::Decided => {}
                }
            }
        }

        // A full evaluation reads the durable layers where `current`
        // points them: read again when the stack last read them at
        // another head, which only a head moved outside the stack leaves.
        let reading = self
            .reading(env, current.as_ref(), &session, &memories)
            .await?;
        let noted = self.noted(env, current.as_ref()).await?;
        let delta = self.recompute(env, &reading, None).await?;
        self.noted = noted;
        self.moves.read(&self.demand.snapshot().0);
        self.revision = current;
        self.overlay_sequence = sequence;
        self.memory_sequences = sequences;
        self.generation = generation;
        self.lacking = lacking;
        self.initialized = true;
        self.relaid = false;
        Ok(delta)
    }

    /// Evaluate the query whole and keep what it answers, reading at most
    /// `most` rows where a limit is given. `None`, with everything kept as
    /// it was, when it came to the limit.
    async fn recompute<'a, Env>(
        &'a mut self,
        env: &'a Env,
        reading: &Reading<'_>,
        most: Option<usize>,
    ) -> Result<Option<Delta<Q::Conclusion>>, EvaluationError>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let placed = placed(&reading.durables);
        let demand = Demand::metered(&self.meter).layered(self.stack.is_some());
        // A full evaluation says afresh what it leaves out. One that fails, is
        // stopped, or is dropped before it ends, leaves the rows as they were,
        // and so what is said of them: the next poll finds by it that a layer
        // reads since.
        let report = Report::default();
        // One that is stopped does not settle, so no table is held ahead of
        // the rows.
        let fixpoint = Continuation::new(self.fixpoint.clone());
        let start = self.meter.read();
        self.meter.watch();
        match most {
            Some(most) => self.meter.stop_after(most),
            None => self.meter.free(),
        }
        let results = self
            .meter
            .run(self.evaluate(
                env,
                reading,
                &demand,
                &self.query,
                &report,
                fixpoint.clone(),
            ))
            .await;
        let Some(results) = results else {
            return Ok(None);
        };
        let (results, missing) = results?;
        report.miss(&missing);
        self.recomputes += 1;
        let rows = self.meter.read() - start;
        self.costs
            .answered(Way::Whole, rows, self.results.entities());
        let delta = self.results.replace(results);
        fixpoint.settle();
        self.report = report;
        self.missing = missing;
        let last = replace(&mut self.demand, demand);
        self.placed = placed;
        self.believed = false;
        self.misled = false;
        // An evaluation with no limit is the first, or follows a change that
        // can point the read at other data altogether.
        if most.is_some() && last.manifest() == self.demand.manifest() {
            self.passed
                .moved(&last.snapshot().0, &self.demand.snapshot().0);
        } else {
            self.passed = Passed::default();
        }
        Ok(Some(delta))
    }

    /// Answer changed facts: by deriving again the rows they touch, or,
    /// where they touch every row, by that or a whole evaluation, whichever
    /// is found to read less (see [`pace`]). `None` where only an
    /// evaluation with no limit will do.
    async fn answer<'a, Env>(
        &'a mut self,
        env: &'a Env,
        reading: &Reading<'_>,
        subjects: &BTreeSet<Entity>,
        asserted: &[Fact],
        retracted: &[Fact],
    ) -> Result<Option<Delta<Q::Conclusion>>, EvaluationError>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let meter = self.meter.clone();
        let kept = self.results.entities();
        let start = meter.read();
        meter.free();
        meter.watch();
        // Told by the discovery, once it finds that every row is touched.
        let costs = Mutex::new(self.costs.clone());
        let begun = OnceLock::new();
        let weigh = |facts: usize| {
            let (way, most) =
                *begun.get_or_init(|| costs.lock().expect("costs lock").begin(facts, kept));
            if way == Way::Join {
                meter.stop_after(most);
            }
            way == Way::Whole
        };
        let joined = meter
            .run(self.maintain(env, reading, subjects, asserted, retracted, &weigh))
            .await
            .transpose()?;
        self.costs = costs.into_inner().expect("costs lock");
        let Some((mut way, mut most)) = begun.get().copied() else {
            // Some rows are touched and not all.
            let delta = joined.flatten();
            self.maintenances += usize::from(delta.is_some());
            return Ok(delta);
        };
        if way == Way::Join {
            match joined {
                Some(Some(delta)) => {
                    self.maintenances += 1;
                    let rows = self.meter.read() - start;
                    self.costs.answered(Way::Join, rows, kept);
                    return Ok(Some(delta));
                }
                Some(None) => return Ok(None),
                None => {
                    self.costs.stopped(way, most, kept);
                    way = way.other();
                    most = most.saturating_mul(2);
                }
            }
        }
        // Each way in turn, with twice the limit of the one before: what is
        // read in all stays within a few times the cheaper of the two,
        // however far off what is known of them is.
        loop {
            let start = self.meter.read();
            match way {
                Way::Whole => {
                    if let Some(delta) = self.recompute(env, reading, Some(most)).await? {
                        return Ok(Some(delta));
                    }
                }
                Way::Join => {
                    let meter = self.meter.clone();
                    let weigh = |_: usize| {
                        meter.stop_after(most);
                        false
                    };
                    let joined = meter
                        .run(self.maintain(env, reading, subjects, asserted, retracted, &weigh))
                        .await;
                    match joined.transpose()? {
                        Some(Some(delta)) => {
                            self.maintenances += 1;
                            let rows = self.meter.read() - start;
                            self.costs.answered(Way::Join, rows, kept);
                            return Ok(Some(delta));
                        }
                        Some(None) => return Ok(None),
                        None => {}
                    }
                }
            }
            self.costs.stopped(way, most, kept);
            way = way.other();
            most = most.saturating_mul(2);
        }
    }

    /// Where everything this subscription reads stands now: the
    /// branch's head, its session overlay's sequence, and through a
    /// stack each memory layer's sequence and each durable layer's head.
    /// A poll pins what it reads at what it finds at its start, so two
    /// polls that begin at one stamp, with the stamp unmoved after both,
    /// read one state.
    fn stamp(&self) -> ReadStamp {
        ReadStamp {
            revision: self.branch.revision(),
            overlay: self.branch.overlay().revision().sequence,
            memories: self.memory_sequences_now(),
            durables: self.durable_heads_now(),
            lacking: self.branch.writer().held_nowhere(),
        }
    }

    /// The memory layers the subscription reads through its stack, by
    /// name, in the stack's order; none without a stack.
    fn memories(&self) -> Vec<(Entity, Ephemeral)> {
        self.stack.as_ref().map(Stack::memories).unwrap_or_default()
    }

    /// The sequence each memory layer stands at now, parallel to
    /// [`memories`](Self::memories).
    fn memory_sequences_now(&self) -> Vec<u64> {
        self.memories()
            .iter()
            .map(|(_, memory)| memory.revision().sequence)
            .collect()
    }

    /// The sequence the memory layer at `at`, in the stack's order,
    /// stood at when the retained results were evaluated: none, the
    /// sequence of an empty layer, for one past the end of what was
    /// pinned.
    fn pinned_sequence(&self, at: usize) -> u64 {
        self.memory_sequences.get(at).copied().unwrap_or(0)
    }

    /// Resolve the stack's layer names again where `head`, the primary's
    /// head this poll reads, and the primary's session store stand, when
    /// the stack last resolved them elsewhere, and answer the generation
    /// of its layers (see [`layout`](crate::stack::layout)); `None` when
    /// the primary has left `head`, and the stack holds what a later one
    /// declares. A comparison of two trees and of two sequences when
    /// nothing moved; nothing without a stack.
    async fn resolve<Env: crate::OpenStackEnv>(
        &self,
        env: &Env,
        head: Option<&Revision>,
    ) -> Result<Option<u64>, EvaluationError> {
        let Some(stack) = &self.stack else {
            return Ok(Some(0));
        };
        let resolved = stack
            .resolve_at(head, env)
            .await
            .map_err(|error| EvaluationError::Store(format!("layer resolution: {error}")))?;
        Ok(resolved.held.then(|| stack.generation()))
    }

    /// Read the stack's durable layers again where `head`, the primary's
    /// head this poll reads, points them, when the stack last read them
    /// at another head. Nothing without a stack, and a comparison of two
    /// trees when the stack read them at `head`.
    async fn repoint<Env: crate::OpenStackEnv>(
        &self,
        env: &Env,
        head: Option<&Revision>,
    ) -> Result<(), EvaluationError> {
        if let Some(stack) = &self.stack {
            stack.repoint_at(head, env).await.map_err(|error| {
                EvaluationError::Store(format!("durable layer pointer: {error}"))
            })?;
        }
        Ok(())
    }

    /// The stack's durable layers where `head`, the primary's head this poll
    /// reads, points them, by name; none without a stack.
    async fn durables<Env: crate::OpenStackEnv>(
        &self,
        env: &Env,
        head: Option<&Revision>,
    ) -> Result<Vec<(Entity, Source)>, EvaluationError> {
        let Some(stack) = &self.stack else {
            return Ok(Vec::new());
        };
        let read = stack.durables_at(head, env).await;
        read.map_err(|error| EvaluationError::Store(format!("durable layer pointer: {error}")))
    }

    /// What the primary at `head` says of the stack's durable layers
    /// ([`Noted`]): none without a stack.
    async fn noted<Env: crate::OpenStackEnv>(
        &self,
        env: &Env,
        head: Option<&Revision>,
    ) -> Result<HashMap<Entity, Noted>, EvaluationError> {
        let Some(stack) = &self.stack else {
            return Ok(HashMap::new());
        };
        let read = stack.noted_at(head, env).await;
        read.map_err(|error| EvaluationError::Store(format!("durable layer notes: {error}")))
    }

    /// Hold what a poll that kept its rows learned of the layers' rules.
    fn stand(&mut self, learned: Option<Stand>) {
        let Some(Stand { noted, placed }) = learned else {
            return;
        };
        self.noted = noted;
        self.believed = placed.is_none();
        if let Some(placed) = placed {
            self.placed = placed;
        }
    }

    /// What the changes up to `current` touched ([`touched`](Self::touched)),
    /// with the rules of the durable layers looked at beside it
    /// ([`rules_stand`](Self::rules_stand)), so that a poll waits for the
    /// longer of the two and not for one after the other. Answers what was
    /// learned of the layers too, where they were looked at and no rule
    /// moved.
    async fn touched_with_rules<'a, Env>(
        &'a self,
        env: &'a Env,
        current: &'a Option<Revision>,
    ) -> Result<(Touched, Option<Stand>), EvaluationError>
    where
        Env: crate::OpenStackEnv + Provider<BlobRead> + 'static,
    {
        // An evaluation that recorded nothing looked for no rule either.
        if self.stack.is_none() || self.demand.manifest().is_none() {
            return Ok((self.touched(env, current).await?, None));
        }
        let touched = pin!(self.touched(env, current));
        let rules = pin!(self.rules_stand(env, current.as_ref()));
        // What one alone says ends the other: a rule that moved decides the
        // poll, and so does a change among what decided the read.
        match select(touched, rules).await {
            Either::Left((touched, rules)) => match touched? {
                Touched::Decided => Ok((Touched::Decided, None)),
                touched => match rules.await? {
                    None => Ok((Touched::Decided, None)),
                    stand => Ok((touched, stand)),
                },
            },
            Either::Right((rules, touched)) => match rules? {
                None => Ok((Touched::Decided, None)),
                stand => Ok((touched.await?, stand)),
            },
        }
    }

    /// Whether the rules the retained results depend on stand in every
    /// durable layer up to `head`; `None` where one came or went, or where
    /// that cannot be told.
    ///
    /// The primary says it of a layer by a note ([`Noted::vouches`]), which
    /// lies beside the layer's pointer, so no layer is read. It is believed
    /// here and looked into after ([`check`](Subscription::check)). Where it
    /// says nothing of one, the layers are compared
    /// ([`Check::run`]), one that cannot be compared counting as changed:
    /// the query is then evaluated, and says what is wrong if anything is.
    async fn rules_stand<Env>(
        &self,
        env: &Env,
        head: Option<&Revision>,
    ) -> Result<Option<Stand>, EvaluationError>
    where
        Env: crate::OpenStackEnv,
    {
        let noted = self.noted(env, head).await?;
        let nothing = Noted::default();
        let mut layers = self.noted.keys().chain(noted.keys());
        let vouched = !self.demand.unnoted()
            && layers.all(|layer| {
                let before = self.noted.get(layer).unwrap_or(&nothing);
                before.vouches(noted.get(layer).unwrap_or(&nothing))
            });
        if vouched {
            // Where nothing moved there is nothing to look into either. A
            // primary that did may point a layer to another tree and name the
            // same revision, which only the look tells.
            let unmoved = head == self.revision.as_ref() || noted.is_empty();
            let same = unmoved && noted == self.noted && !self.believed;
            let placed = same.then(|| self.placed.clone());
            return Ok(Some(Stand { noted, placed }));
        }
        let Some(check) = self.check_to(head) else {
            return Ok(None);
        };
        match check.run(env).await? {
            Rules::Stand(placed) => Ok(Some(Stand {
                noted,
                placed: Some(placed),
            })),
            Rules::Moved | Rules::Unknown => Ok(None),
        }
    }

    /// The comparison of the layers' rules from where they were last read to
    /// where `head` points them.
    fn check_to(&self, head: Option<&Revision>) -> Option<Check> {
        Some(Check {
            stack: self.stack.clone()?,
            branch: Arc::clone(&self.branch),
            head: head.cloned(),
            before: self.placed.clone(),
            rules: self.demand.rule_ranges()?,
            manifest: self.demand.manifest()?,
        })
    }

    /// What there is to look into since a poll believed the primary; `None`
    /// where none did, or where a check found already that it was misled.
    pub(crate) fn checking(&self) -> Option<Check> {
        (self.believed && !self.misled)
            .then(|| self.check_to(self.revision.as_ref()))
            .flatten()
    }

    /// Hold what `check` found. Answers whether the next poll evaluates
    /// afresh for it. A check of what an evaluation has replaced since says
    /// nothing any more.
    pub(crate) fn checked(&mut self, check: &Check, found: Rules) -> bool {
        if !self.believed || self.placed != check.before {
            return self.misled;
        }
        match found {
            Rules::Moved => self.misled = true,
            Rules::Stand(placed) => {
                self.placed = placed;
                self.believed = self.revision != check.head;
            }
            Rules::Unknown => {}
        }
        self.misled
    }

    /// Look into what the polls since the last evaluation believed: that no
    /// rule changed in a durable layer whose notes in the primary say so.
    /// Answers whether one did, and then the next [`poll`](Self::poll)
    /// evaluates afresh.
    ///
    /// The notes are written by whichever replica writes a rule into the
    /// layer, so this finds something only where a faulty peer wrote a wrong
    /// one, or a release from before there were notes wrote none, or where a
    /// peer pointed a layer to another tree under the name of the revision it
    /// stood at. Without it a rule hidden so shows once something else has the
    /// query evaluated. It reads where the primary points the layers and then
    /// those that moved, up to two round trips, and nothing where no poll
    /// believed anything; call it when nobody waits.
    /// A layer whose blocks cannot be fetched now is left for the next
    /// check.
    ///
    /// [`Stack::settle`] starts this by itself for the subscriptions it
    /// polls. It is for a host that polls a [`Subscription`] by hand.
    pub async fn check<Env: crate::OpenStackEnv>(
        &mut self,
        env: &Env,
    ) -> Result<bool, EvaluationError> {
        let Some(check) = self.checking() else {
            return Ok(self.misled);
        };
        let found = check.run(env).await?;
        Ok(self.checked(&check, found))
    }

    /// Whether the layers that do not read are others than those the report
    /// of the retained rows names ([`Entry::LayerUnread`]). Where it names
    /// none, nothing is looked at.
    async fn unread_moved<Env: crate::OpenStackEnv>(
        &self,
        env: &Env,
        head: Option<&Revision>,
    ) -> Result<bool, EvaluationError> {
        // Asked at every poll, and there is mostly nothing to copy.
        if self.report.is_empty() {
            return Ok(false);
        }
        let mut said = self.report.entries();
        said.retain(|entry| matches!(entry, Entry::LayerUnread { .. }));
        if said.is_empty() {
            return Ok(false);
        }
        let durables = self.durables(env, head).await?;
        let read = durables.iter().map(|(_, source)| source);
        let now: Vec<_> = read.filter_map(layer_unread).collect();
        Ok(now.len() != said.len() || now.iter().any(|entry| !said.contains(entry)))
    }

    /// The revision the primary points each of the stack's durable
    /// layers at now, as the stack last read it, in the stack's order;
    /// none without a stack.
    fn durable_heads_now(&self) -> Vec<Option<Revision>> {
        self.stack
            .iter()
            .flat_map(|stack| stack.durables().pinned().revisions)
            .collect()
    }

    /// What a poll reads that found the primary at `head`, its session
    /// overlay at `session` and the stack's memory layers at `memories`:
    /// each durable layer where `head` points it, read again when the
    /// stack last read the pointers at another head, and a comparison of
    /// two trees when it read them at this one.
    async fn reading<'r, Env>(
        &self,
        env: &Env,
        head: Option<&Revision>,
        session: &'r Fixed,
        memories: &'r [(Entity, Fixed)],
    ) -> Result<Reading<'r>, EvaluationError>
    where
        Env: crate::OpenStackEnv + Provider<Identify>,
    {
        let operator = Identify
            .perform(env)
            .await
            .map_err(|error| EvaluationError::Store(format!("identify: {error}")))?;
        let primary = Source::at(Arc::clone(&self.branch), head.cloned());
        let layer = QueryLayer::from(self.laid.clone());
        let overlay = layer.overlay_at(&[primary.as_view()], &operator);
        let branch = self.branch.metadata_at(&operator, head).branch.this;
        let durables = self.durables(env, head).await?;
        Ok(Reading {
            primary,
            branch,
            durables,
            session: session.line(),
            memories: memories
                .iter()
                .map(|(layer, memory)| (layer.clone(), memory.line()))
                .collect(),
            lines: (session, memories),
            overlay,
        })
    }

    /// The state the retained results were evaluated at: `reading` with
    /// the branch at its pinned revision under its session overlay rewound
    /// to the pinned sequence, and each memory layer rewound the same way,
    /// in the same order, so the guide still names each layer. `None` when
    /// nothing is pinned yet, or a store's ring no longer reaches back to
    /// its pinned sequence.
    fn before(&self, reading: &Reading<'_>) -> Option<Composite> {
        let pinned = self.revision.clone()?;
        let (session, memories) = reading.lines;
        let overlay = session.rewound(self.overlay_sequence)?;
        let memories = memories
            .iter()
            .enumerate()
            .map(|(at, (layer, memory))| {
                Some((layer.clone(), memory.rewound(self.pinned_sequence(at))?))
            })
            .collect::<Option<Vec<_>>>()?;
        // The durable layers stand where they were pinned: a poll whose
        // head moved one re-evaluates instead of maintaining.
        let primary = Source::from(self.branch.view(pinned, overlay));
        Some(reading.over(primary, None, memories))
    }

    /// Classify what `memories`, the stack's memory layers, changed since
    /// their pinned sequences, within the demand cover, as
    /// [`touched_overlay`](Self::touched_overlay) does for the branch's
    /// session overlay. A pin a layer's ring no longer reaches is
    /// [`Touched::Decided`], which recomputes.
    fn touched_memories(&self, memories: &[(Entity, Fixed)]) -> Touched {
        let mut touched = Touched::Nothing;
        for (at, (_, memory)) in memories.iter().enumerate() {
            let Some(instants) = memory.since(self.pinned_sequence(at)) else {
                return Touched::Decided;
            };
            touched = touched.merge(touched_by(&self.demand, instants));
            if matches!(touched, Touched::Decided) {
                return touched;
            }
        }
        touched
    }

    /// Classify what the changes between the pinned root and
    /// `current` touched within the demand cover.
    ///
    /// The diff is *scoped to the cover*
    /// ([`differentiate_within`]): subtrees whose key span misses
    /// every demanded range are dropped from the comparison without
    /// being loaded, so on a partial replica the poll never fetches
    /// subtrees the subscription didn't demand — the walk is bounded
    /// by the changes *within the cover*, not the full delta between
    /// the roots.
    ///
    /// A change inside a rule-discovery range short-circuits to
    /// [`Touched::Decided`]. Fact changes collect the subject entities
    /// of the changed datums; changes with no datum on either side
    /// (a tombstone written where nothing was asserted, or a
    /// tombstone entry disappearing) never alter what a scan reads
    /// and are skipped.
    ///
    /// [`differentiate_within`]: dialog_search_tree::PersistentTree::differentiate_within
    async fn touched<'a, Env>(
        &'a self,
        env: &'a Env,
        current: &'a Option<Revision>,
    ) -> Result<Touched, EvaluationError>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        let pinned = tree_hash(&self.revision);
        let target = tree_hash(current);
        if pinned == target {
            return Ok(Touched::Nothing);
        }
        // The cover as it stands, shared: the diff borrows its sets, so
        // a poll builds, walks with and drops a scope of any size at the
        // cost of a search per test against it.
        let (all, decided) = self.demand.snapshot();
        if all.is_empty() {
            return Ok(Touched::Nothing);
        }
        // What was read before is fetched with it, for a window that comes
        // back there. A change there is not one of this read.
        let passed = self.passed.watched();
        let both = [&*all, &*passed];
        let cover = if passed.is_empty() {
            &both[..1]
        } else {
            &both[..]
        };

        // Read exactly as a select does: a pull replicates tree nodes
        // along changed paths but never spilled value blocks, so the first
        // poll after a pull that lands a spilled fact inside the cover must
        // be able to hydrate the block through the env from the remote the
        // branch tracks. A remote that failed to load fails only a read
        // that misses, with the load failure as its cause.
        let archive = ArchiveScope::new(self.branch.subject());
        let subject = self.branch.subject();
        let store = erased(env);
        // Keep the raw backend to fetch spilled value blocks by reference.
        let raw_store = store;
        let storage = store;
        let index_at = |hash: Option<Blake3Hash>| match hash {
            Some(hash) => Index::at(subject.clone(), NodeHash::from(hash)),
            // An unborn side of the diff has no tree; the differential
            // runs against the empty index.
            None => Index::empty_in(subject.clone()),
        };
        let previous = index_at(pinned);
        let next = index_at(target);

        // What another live query already found of these heads may say that
        // nothing in the cover changed. What was read before isn't among what
        // they share, so a query that keeps it walks for itself.
        if passed.is_empty() {
            let heads = (pinned, target);
            let (from, to) = (previous.clone(), next.clone());
            let moved = self.moves.between(heads, &all, from, to, store).await;
            if moved.is_some_and(|keys| !keys.iter().any(|key| all.contains(key.as_ref()))) {
                return Ok(Touched::Nothing);
            }
        }

        let changes = previous.differentiate_covered(&next, cover, &storage, &storage);
        let mut changes = Box::pin(changes);
        let mut subjects = BTreeSet::new();
        let mut asserted = Vec::new();
        let mut retracted = Vec::new();
        // A fact change surfaces once per index order; dedup on the
        // datum triple, per direction.
        let mut seen = BTreeSet::new();
        while let Some(change) = changes
            .try_next()
            .await
            .map_err(|error| EvaluationError::Store(format!("subscription diff: {error}")))?
        {
            let entry = match &change {
                Change::Add(entry) => entry,
                Change::Remove(entry) => entry,
            };
            if decided.contains(entry.key.as_ref()) {
                return Ok(Touched::Decided);
            }
            if cover.len() > 1 && !all.contains(entry.key.as_ref()) {
                continue;
            }
            // An entry arriving with a datum became readable; an
            // entry leaving with a datum stopped being readable.
            // Tombstone-valued entries carry no datum: their effect
            // (if any) surfaces as the paired datum-bearing change
            // at the same key.
            let arriving = matches!(&change, Change::Add(_));
            if let State::Added(datum) = &entry.value {
                let spilled = match fetch_spilled(&raw_store, &archive, &entry.key).await {
                    Ok(spilled) => spilled,
                    // A claim whose key does not parse, such as one of a
                    // value type this release does not know, changes no
                    // answer.
                    Err(dialog_corpus::DialogCorpusError::CorruptEntry(reason)) => {
                        dialog_corpus::pass_over(Some(entry.key.as_ref()), reason);
                        continue;
                    }
                    Err(error) => {
                        return Err(EvaluationError::Store(format!("spilled fetch: {error:?}")));
                    }
                };
                let fact = match Fact::from_key_datum_with_value(&entry.key, datum, spilled) {
                    Ok(fact) => fact,
                    // A claim this replica cannot read yet changes no answer.
                    Err(dialog_corpus::DialogCorpusError::CorruptEntry(reason)) => {
                        dialog_corpus::pass_over(Some(entry.key.as_ref()), reason);
                        continue;
                    }
                    Err(error) => {
                        return Err(EvaluationError::Store(format!("changed datum: {error:?}")));
                    }
                };
                // Dedup on the fact's identity (entity, attribute, value), all
                // now reconstructed from the key.
                if !seen.insert((
                    arriving,
                    fact.of.to_string(),
                    fact.the.to_string(),
                    fact.is.to_bytes(),
                )) {
                    continue;
                }
                subjects.insert(fact.of.clone());
                if arriving {
                    asserted.push(fact);
                } else {
                    retracted.push(fact);
                }
            }
        }

        if pinned.is_none() {
            self.branch.walked().set(current.as_ref());
        }
        if subjects.is_empty() {
            Ok(Touched::Nothing)
        } else {
            Ok(Touched::Facts {
                subjects,
                asserted,
                retracted,
            })
        }
    }

    /// Classify what `session`, the session overlay, changed since the
    /// pinned sequence, within the demand cover: the exact facts its
    /// instants asserted and retracted, filtered by their index keys
    /// against the cover, with no diff to compute. A change inside a
    /// rule-discovery range, or a pin the overlay's ring no longer
    /// reaches, is [`Touched::Decided`], which recomputes.
    fn touched_overlay(&self, session: &Fixed) -> Touched {
        let Some(instants) = session.since(self.overlay_sequence) else {
            return Touched::Decided;
        };
        touched_by(&self.demand, instants)
    }

    /// Maintain the retained result incrementally: for each touched
    /// entity, over-delete its retained rows and re-derive them with
    /// the query restricted to that entity (DRed's delete /
    /// re-derive / insert, with the goal-directed re-evaluation
    /// playing both the re-derive and insert steps — a row with
    /// surviving alternate derivations is simply re-derived, which
    /// is what makes multi-derivation retractions exact without
    /// counting).
    ///
    /// Returns `Ok(None)` when the affected set cannot be bounded —
    /// the query is not restrictable, the concept is recursive, or
    /// the delta-join discovery hit a shape it does not handle — in
    /// which case the caller falls back to a full recompute, or `weigh`
    /// declined the join: it is asked where the changes touch every row,
    /// with the least facts a row is derived from.
    fn maintain<'a, Env, Weigh>(
        &'a mut self,
        env: &'a Env,
        reading: &'a Reading<'a>,
        subjects: &'a BTreeSet<Entity>,
        asserted: &'a [Fact],
        retracted: &'a [Fact],
        weigh: &'a Weigh,
    ) -> EvaluationFuture<'a, Option<Delta<Q::Conclusion>>>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
        Weigh: Fn(usize) -> bool + ConditionalSync,
    {
        Box::pin(async move {
            self.demand.anchor_metadata(reading.branch.clone());
            let queue = Provider::<Speculation>::execute(env, ()).await;
            let began = self.began;
            // For a concept query the affected heads are discovered
            // against the resolved rule set: entity-local rules
            // contribute the changed subjects, non-local rules (assert
            // premises: conformance checks, variant negations)
            // contribute delta-join heads — the changed fact bound into
            // the premise it matches, remaining premises joined
            // sideways, head projected. `None` (recursion, unhandled
            // shape) falls back to full recompute. For a plain attribute
            // query the affected heads are just the changed subjects.
            //
            // The discovery evaluates against the demand-recording
            // environment, so the reads it depends on join the cover.
            // The things a row was left out of for a value past a limit, which
            // the search did not find for it, and the rules whose missing rows
            // are of the thing that is derived again.
            let mut doubtful: BTreeSet<Entity> = BTreeSet::new();
            let mut direct: BTreeSet<Option<Entity>> = BTreeSet::new();
            let entities: BTreeSet<Entity> = if let Some(concept) = self.query.concept() {
                // Typed with the *named* env lifetime (owned branch
                // clone, no generator-local borrows) so the poll
                // future stays Send-general on native — see the note
                // on `QueryEnv::branches`.
                let query_env: QueryEnv<'a> = reading
                    .environment(env, &self.report)
                    .with_demand(self.demand.clone())
                    .within_poll(queue.clone(), began);
                // A concept of one field that picks moves for an entity
                // exactly when the relation it picks from does, so what
                // a change touches is discovered over that relation, one
                // rule nearer the facts, and the concept's own rules are
                // not resolved. A relation its own cycle derives is left
                // to the concept's selecting rule.
                // A field that takes its layer from the query's terms says it
                // nowhere in its relation.
                let picked = match concept.picked_relation() {
                    Some(relation) if !relation.takes_a_layer() => {
                        let rules =
                            Provider::<SelectRules>::execute(&query_env, relation.clone()).await?;
                        rules.recursion().is_none().then_some((relation, rules))
                    }
                    _ => None,
                };
                let applied = |predicate: &ConceptDescriptor, terms: Parameters| ConceptQuery {
                    predicate: predicate.clone(),
                    terms,
                };
                let read = match &picked {
                    Some((relation, _)) => applied(relation, Parameters::new()),
                    None => applied(concept, self.query.terms().cloned().unwrap_or_default()),
                };
                let (concept, rules) = match picked {
                    Some(picked) => picked,
                    None => (
                        concept,
                        Provider::<SelectRules>::execute(&query_env, concept.clone()).await?,
                    ),
                };
                // The poll reports the rows that moved. What a rule
                // reads of a single-valued attribute is the one claim
                // the read elects from the cell, so a row moving can
                // change what is read of the cell's other claims: a
                // session value outvoting a committed one, a retracted
                // winner uncovering the claim beneath it. For every
                // touched cell of an attribute some reachable rule reads
                // that way, every claim the cell holds now counts as
                // asserted and every claim it held before as retracted,
                // so the discovery and the fixpoint learn of the readable
                // change, not the stored one.
                let elected = elected_attributes(concept, &query_env).await?;
                let (asserted, retracted) =
                    widened(&query_env, asserted, retracted, &elected).await?;
                let (asserted, retracted) = (asserted.as_slice(), retracted.as_slice());
                if rules.recursion().is_some() {
                    // Fixpoint continuation: deletions retract via DRed,
                    // additions extend semi-naively — rebuilding into
                    // the retained table when either phase declines.
                    drop(query_env);
                    let mut continuation = Continuation::new(self.fixpoint.clone())
                        .answering(&read, &rules)
                        .with_changes(Arc::new(asserted.to_vec()), Arc::new(retracted.to_vec()));
                    // A field that may be absent answers for one row that
                    // there is none, so for all the rows at once.
                    let absent =
                        |terms: &Parameters| terms.iter().any(|(_, term)| term.is_optional());
                    if self.query.terms().is_some_and(absent) {
                        continuation = continuation.whole();
                    }
                    let (results, missing) = self
                        .evaluate(
                            env,
                            reading,
                            &self.demand,
                            &self.query,
                            &self.report,
                            continuation.clone(),
                        )
                        .await?;
                    self.missing.extend(missing);
                    self.say_missing();
                    let delta = self.take_in(results, continuation.moved());
                    continuation.settle();
                    return Ok(Some(delta));
                }
                if !self.missing.is_empty() {
                    let rules = rules_about_the_head(Some(&read), None, &query_env).await?;
                    direct.extend(rules.into_iter().map(Some));
                }
                // The state the changes were applied to: the pinned
                // revision under the session overlay as it stood at
                // the pinned sequence. A derivation a retracted fact
                // supported held there and nowhere else, so that is
                // where the discovery joins it (#708). Built the first
                // time a join asks for it, since rewinding the overlay
                // copies it: a poll whose changes all join against the
                // branch as it is never pays for it. A pin from before
                // the branch's first commit, or one the overlay's ring
                // no longer reaches, has no such view, and the poll
                // recomputes.
                let before: OnceLock<Option<QueryEnv<'a>>> = OnceLock::new();
                let view = || {
                    Some(
                        QueryEnv::over(self.before(reading)?, reading.overlay.clone(), env)
                            .with_demand(self.demand.clone())
                            .within_poll(queue.clone(), began),
                    )
                };
                let before_view = || before.get_or_init(view).as_ref();
                let found =
                    affected_entities(&read, asserted, retracted, &query_env, before_view, weigh);
                let Some(entities) = found.await? else {
                    return Ok(None);
                };
                let before = before.get().and_then(Option::as_ref);
                for env in [&query_env].into_iter().chain(before) {
                    doubtful.extend(env.doubtful_things(DOUBTFUL).await);
                }
                entities
            } else if let Some(body) = self.query.body() {
                // A body asked with no rule (a premise query): its heads
                // are found over its premises as a rule's are over the
                // rule's, against the same two states, with the cells of
                // what it reads as single-valued widened the same way.
                // Named env lifetime, as for a concept above.
                let query_env: QueryEnv<'a> = reading
                    .environment(env, &self.report)
                    .with_demand(self.demand.clone())
                    .within_poll(queue.clone(), began);
                let elected = elected_attributes_of_body(body, &query_env).await?;
                if !self.missing.is_empty() {
                    let rules = rules_about_the_head(None, Some(body), &query_env).await?;
                    direct.extend(rules.into_iter().map(Some).chain([None]));
                }
                let (asserted, retracted) =
                    widened(&query_env, asserted, retracted, &elected).await?;
                let before: OnceLock<Option<QueryEnv<'a>>> = OnceLock::new();
                let view = || {
                    Some(
                        QueryEnv::over(self.before(reading)?, reading.overlay.clone(), env)
                            .with_demand(self.demand.clone())
                            .within_poll(queue.clone(), began),
                    )
                };
                let before_view = || before.get_or_init(view).as_ref();
                let found =
                    affected_by_body(body, &asserted, &retracted, &query_env, before_view, weigh);
                let Some(entities) = found.await? else {
                    return Ok(None);
                };
                let before = before.get().and_then(Option::as_ref);
                for env in [&query_env].into_iter().chain(before) {
                    doubtful.extend(env.doubtful_things(DOUBTFUL).await);
                }
                entities
            } else {
                subjects.clone()
            };

            // The rows are found. Where they are not all the rows kept, no
            // other way to answer is weighed against what is read from here.
            if !self.counting {
                self.meter.rest();
            }

            // The touched entities are re-derived by goal-directed
            // evaluations, recording into the existing cover (the
            // standing demand only grows between recomputes), and each
            // row is put back in the open query's shape so it reads
            // exactly like a recomputed one. The evaluations are
            // independent (each reads its own entities' facts, and the
            // cover they record is a union), so they run together, a
            // window at a time: on a cold replica each entity is a point
            // read of its leaf, and run one after another they cost
            // a round trip per entity. Every fallible step finishes
            // before the retained results change, so a failure leaves
            // them as they were and the next poll re-derives the same
            // entities into the same delta.
            let mut rederived = Vec::with_capacity(entities.len());
            let mut found = Vec::new();
            let each: Vec<Entity> = entities.iter().cloned().collect();
            let Some(derived) = self.rederive(env, reading, &each).await? else {
                return Ok(None);
            };
            for (entity, derived) in each.iter().zip(derived) {
                // `None`: the query says nothing of this entity.
                let Some((rows, missing)) = derived else {
                    continue;
                };
                if !missing.is_empty() || !self.missing.is_empty() {
                    found.push((entity.clone(), missing));
                }
                rederived.push((entity, rows));
            }

            // What is said of a thing the search left out is looked at in
            // what is here, and its rows, which did not move, are not.
            for thing in doubtful.difference(&entities).take(DOUBTFUL) {
                if let Restriction::Scoped(query) = self.query.restrict(thing)
                    && let Ok(missing) = self.look_for_missing(env, reading, &query).await
                {
                    found.push((thing.clone(), missing));
                }
            }
            for (thing, missing) in found {
                self.missing.forget(&thing, &direct);
                self.missing.extend(missing);
            }
            self.say_missing();

            // Over-delete every retained row of each entity, then put
            // back what it re-derived, in entity order, exactly as a
            // recompute would read. Each entity is compared with the rows
            // kept for it alone.
            let mut asserted = Vec::new();
            let mut retracted = Vec::new();
            for (entity, after) in rederived {
                self.results
                    .rederive(entity, after, &mut asserted, &mut retracted);
            }
            Ok(Some(Delta {
                asserted,
                retracted,
            }))
        })
    }

    /// The rows of each of `entities`, in their order, as this query reads
    /// them, and those it misses; `None` for an entity it says nothing of.
    /// The whole is `None` where the query can't be asked for one entity.
    ///
    /// Each is asked for by a query of its own, a window of them at a time.
    /// Where more than a window is asked for, the query for the next share of
    /// them together is tried first, over what this replica holds
    /// ([`held_rows`](Self::held_rows)): one evaluation answers the share, and
    /// where a block isn't here, nothing has been waited for, and each entity
    /// of it is asked for as it would have been.
    fn rederive<'a, Env>(
        &'a self,
        env: &'a Env,
        reading: &'a Reading<'a>,
        entities: &'a [Entity],
    ) -> EvaluationFuture<'a, Option<Vec<Rederived<Q::Conclusion>>>>
    where
        Env: crate::OpenStackEnv,
    {
        Box::pin(async move {
            let many = entities.len() > self.window && self.missing.is_empty();
            let mut shares = Vec::new();
            let mut asked = Vec::with_capacity(entities.len());
            for (at, share) in entities.chunks(self.window.max(SHARE)).enumerate() {
                let together = match many && share.len() > 1 {
                    true => self.query.restrict_to_each(share),
                    false => None,
                };
                shares.push(Share {
                    together,
                    rows: OnceCell::new(),
                    report: Report::default(),
                });
                for entity in share {
                    let alone = match self.query.restrict(entity) {
                        Restriction::Scoped(query) => Some(query),
                        Restriction::Unaffected => None,
                        Restriction::Unsupported => return Ok(None),
                    };
                    // Each says what it leaves out apart, so that which thing
                    // it is of is known.
                    asked.push((entity, alone, at, Report::default()));
                }
            }
            let demand = self.demand.clone();
            let (shares, demand) = (&shares, &demand);
            let evaluations = asked.iter().map(|(entity, alone, at, report)| {
                let answer: EvaluationFuture<'_, _> = Box::pin(async move {
                    let Some(alone) = alone else {
                        return Ok(None);
                    };
                    let share = &shares[*at];
                    if let Some(query) = &share.together {
                        let held = self.held_rows(env, reading, demand, query, &share.report);
                        if let Some(rows) = share.rows.get_or_init(|| held).await {
                            let rows = rows.lock().expect("share lock").remove(entity);
                            return Ok(Some((rows.unwrap_or_default(), Missing::default())));
                        }
                    }
                    let fixpoint = Continuation::new(self.fixpoint.clone());
                    let (rows, missing) = self
                        .evaluate(env, reading, demand, alone, report, fixpoint)
                        .await?;
                    let rows = rows.into_iter().map(|row| self.query.adopt(row));
                    Ok(Some((rows.collect::<Result<_, _>>()?, missing)))
                });
                answer
            });
            let derived = stream::iter(evaluations.collect::<Vec<_>>())
                .buffered(self.window)
                .try_collect()
                .await?;
            let together = shares
                .iter()
                .filter(|share| matches!(share.rows.get(), Some(Some(_))));
            let reports = together.map(|share| &share.report);
            for report in reports.chain(asked.iter().map(|(.., report)| report)) {
                for entry in report.entries() {
                    self.report.record(entry);
                }
            }
            Ok(Some(derived))
        })
    }

    /// The rows of `query`, this one restricted to several entities, as this
    /// one reads them, told apart by the entity they are about: what this
    /// replica holds says it. `None` where a block isn't here, where the
    /// evaluation fails, which is for the query of one entity to say, or where
    /// a row is missing for a value past a limit, which is said of the thing
    /// it is of.
    async fn held_rows<Env>(
        &self,
        env: &Env,
        reading: &Reading<'_>,
        demand: &Demand,
        query: &Q,
        report: &Report,
    ) -> Option<About<Q::Conclusion>>
    where
        Env: Capabilities + 'static,
    {
        let near = Nearby(env);
        let query_env = reading
            .environment(&near, report)
            .with_demand(demand.clone());
        let found = query.clone().perform(&query_env).try_vec().await.ok()?;
        if !query_env.missing_rows().await.is_empty() {
            return None;
        }
        let mut rows: HashMap<Entity, Vec<Q::Conclusion>> = HashMap::new();
        for row in found {
            let row = self.query.adopt(row).ok()?;
            rows.entry(row.this().clone()).or_default().push(row);
        }
        Some(Mutex::new(rows))
    }

    /// Say in the report what is missing now, and nothing that is not.
    fn say_missing(&mut self) {
        self.report = take(&mut self.report).missing(&self.missing);
    }

    /// The rows of `query` that `reading` misses for a value past a limit, as
    /// far as what this replica holds says. One whose blocks are not here
    /// fails.
    async fn look_for_missing<'a, Env>(
        &'a self,
        env: &'a Env,
        reading: &'a Reading<'a>,
        query: &'a Q,
    ) -> Result<Missing, EvaluationError>
    where
        Env: Capabilities + 'static,
    {
        let near = Nearby(env);
        let query_env = reading.environment(env, &Report::default());
        let query_env = query_env.nearby(&near);
        let rows = query.clone().perform(&query_env);
        let mut rows = pin!(rows);
        while rows.try_next().await?.is_some() {}
        Ok(query_env.missing_rows().await)
    }

    /// Whether this replica holds every block the query reads of `reading`.
    /// Nothing is fetched to tell.
    fn is_held<'a, Env>(
        &'a self,
        env: &'a Env,
        reading: &'a Reading<'a>,
    ) -> EvaluationFuture<'a, bool>
    where
        Env: crate::OpenStackEnv,
    {
        Box::pin(async move {
            let read = self.look_for_missing(env, reading, &self.query);
            Ok(read.await.is_ok())
        })
    }

    /// Keep `rows`, a recursion's answer carried over a change, and say what
    /// changed. They are every row about each of `moved`, whose kept rows
    /// they replace, or the whole answer where nothing says what moved.
    fn take_in(
        &mut self,
        rows: Vec<Q::Conclusion>,
        moved: Option<BTreeSet<Entity>>,
    ) -> Delta<Q::Conclusion> {
        let Some(moved) = moved else {
            return self.results.replace(rows);
        };
        let mut about: BTreeMap<Entity, Vec<Q::Conclusion>> = BTreeMap::new();
        for row in rows {
            about.entry(row.this().clone()).or_default().push(row);
        }
        let (mut asserted, mut retracted) = (Vec::new(), Vec::new());
        for entity in &moved {
            let after = about.remove(entity).unwrap_or_default();
            self.results
                .rederive(entity, after, &mut asserted, &mut retracted);
        }
        Delta {
            asserted,
            retracted,
        }
    }

    /// Evaluate the query against `reading`, recording every
    /// demanded range into `demand` and what is left out into `report`, but
    /// for the rows missing for a value past a limit, which it answers.
    /// Mirrors the ordinary `branch.select(query).perform(env)` path
    /// with a demand-recording environment. A recursive concept's rows are
    /// read as `fixpoint` carries them.
    fn evaluate<'a, Env>(
        &'a self,
        env: &'a Env,
        reading: &'a Reading<'a>,
        demand: &'a Demand,
        query: &'a Q,
        report: &'a Report,
        fixpoint: Continuation,
    ) -> EvaluationFuture<'a, (Vec<Q::Conclusion>, Missing)>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        Box::pin(async move {
            demand.anchor_metadata(reading.branch.clone());
            // Named env lifetime: keeps the poll future Send-general
            // on native — see the note on `QueryEnv::branches`.
            let queue = Provider::<Speculation>::execute(env, ()).await;
            let mut query_env: QueryEnv<'a> = reading
                .environment(env, report)
                .with_demand(demand.clone())
                .within_poll(queue.clone(), self.began);
            // Recursive concept subscriptions retain their fixpoint
            // across polls, and `fixpoint` says how this one is carried
            // on: one with no changes builds it anew.
            if let Some(concept) = query.concept() {
                query_env = query_env.with_fixpoint(concept.this(), fixpoint);
            }
            // The evaluation's own stream drives the env's preload
            // queue, so a standing query's cold poll overlaps
            // replication with evaluation exactly as a plain query
            // does (see `crate::repository::fetch`).
            let results = Box::pin(query.clone().perform(&query_env));
            let rows = Driven::new(
                results,
                vec![reading.primary.clone()],
                env,
                queue,
                query_env.ahead(),
            )
            .try_vec()
            .await?;
            Ok((rows, query_env.missing_rows().await))
        })
    }
}

#[cfg(test)]
mod tests {
    use dialog_corpus::tree::CorpusNode;
    use dialog_effects::archive::ArchiveError;
    use dialog_effects::archive::Load as ArchiveLoad;
    use dialog_effects::blob::Load as BlobLoad;
    use dialog_search_tree::nodes;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::Delta;
    use crate::helpers::test_repo;
    use crate::{Ephemeral, RemoteSite};
    use dialog_capability::Command;
    use dialog_capability::{Fork, Provider};
    use dialog_common::Held;
    use dialog_common::{ConditionalSend, ConditionalSync, Holds};
    use dialog_corpus::{Changes, Entity, Selector, Value};
    use dialog_corpus::{NameShape, Relation as CorpusRelation, Symbol};
    use dialog_effects::archive::{Get, Put};
    use dialog_effects::authority::Identify;
    use dialog_effects::blob::Read as BlobRead;
    use dialog_effects::memory::Resolve;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::attribute::Relation;
    use dialog_query::attribute::{AttributeDescriptor, Keyed, The};
    use dialog_query::concept::descriptor::ConceptFieldDescriptor;
    use dialog_query::error::EvaluationError;
    use dialog_query::query::{PremiseQuery, PremiseRow};
    use dialog_query::type_system::Type as Kind;
    use dialog_query::types::{Any, Type as ValueType};
    use dialog_query::{AttributeQuery, Claim, Term, the};
    use dialog_query::{Cardinality, ConceptDescriptor, ConceptQuery, Output as _};
    use dialog_storage::provider::storage::VolatileSpace;
    use std::collections::BTreeSet;
    use std::future::poll_fn;
    use std::str::FromStr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    /// The head flag flips only for scans that can actually read the
    /// overlay-injected metadata: a head attribute pinned by `the`,
    /// or an attribute-unconstrained scan whose entity slice can hold
    /// the anchored branch entity. An entity-pinned dynamic-attribute
    /// scan over an ordinary entity (the shape every optional-premise
    /// probe records) must NOT flip it — that would silently disable
    /// incremental maintenance for the whole subscription.
    #[dialog_common::test]
    fn it_keeps_entity_pinned_attribute_scans_head_independent() -> anyhow::Result<()> {
        use dialog_corpus::Selector;

        let branch_entity = Entity::new()?;
        let ordinary = Entity::new()?;

        let demand = super::Demand::new();
        demand.anchor_metadata(branch_entity.clone());

        demand.record(
            &Selector::new().of(ordinary),
            &dialog_search_tree::Manifest::default(),
        );
        assert!(
            !demand.depends_on_head(),
            "a dynamic-attribute scan of an ordinary entity must stay incremental"
        );

        demand.record(
            &Selector::new().the("dialog.branch/name".parse()?),
            &dialog_search_tree::Manifest::default(),
        );
        assert!(
            !demand.depends_on_head(),
            "stable branch attributes are deliberately not head-bearing"
        );

        demand.record(
            &Selector::new().of(branch_entity),
            &dialog_search_tree::Manifest::default(),
        );
        assert!(
            demand.depends_on_head(),
            "the branch entity's own slice carries the head attributes"
        );
        Ok(())
    }

    /// Compile-time proof that the poll future is `Send` on native
    /// (`ConditionalSend` = `Send` there, nothing on wasm): the
    /// consumer drains subscription polls from axum handlers, whose
    /// futures must be `Send`. Generic over the env so the guarantee
    /// holds for any consumer's environment, not just the test
    /// operator. Exercised by
    /// [`it_keeps_the_poll_future_send_general`].
    fn require_send_poll<Env>(subscription: &mut super::Subscription<AttributeQuery>, env: &Env)
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + ConditionalSend
            + Holds
            + ConditionalSync
            + 'static,
    {
        fn assert_send<T: ConditionalSend>(_: T) {}
        assert_send(subscription.poll(env));
    }

    /// The poll future stays `Send`-general: the reactor's native
    /// build drives polls from axum handlers, so a regression here
    /// is a compile error in [`require_send_poll`], and the
    /// subscription still evaluates normally afterwards.
    #[dialog_common::test]
    async fn it_keeps_the_poll_future_send_general() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        // Builds (and drops) a poll future through the Send-requiring
        // bound; the compile is the assertion.
        require_send_poll(&mut subscription, &operator);

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("first poll evaluates");
        assert_eq!(names(&delta.asserted), vec![(alice, "Alice".to_string())]);
        Ok(())
    }

    /// A standing query over every `person/name` fact.
    fn names_query() -> AttributeQuery {
        AttributeQuery::from(
            Term::<Relation>::from(the!("person/name"))
                .of(Term::<Entity>::var("e"))
                .is(Term::<String>::var("v")),
        )
    }

    /// A scan of one half of the `todo.list` domain: the attribute is
    /// a variable refined by the domain prefix and a name shape, which
    /// is how an ordered collection (or a dictionary) is queried.
    fn members_query(shape: NameShape) -> AttributeQuery {
        let kind = Kind::from(ValueType::Symbol)
            .with_prefix("todo.list/")
            .expect("symbol is textual")
            .with_name_shape(shape)
            .expect("shapes compose with prefixes");
        AttributeQuery::from(
            Term::<Relation>::var("a")
                .with_kind(kind)
                .of(Term::<Entity>::var("e"))
                .is(Term::<String>::var("v")),
        )
    }

    /// Project claims to comparable `(entity, name)` pairs.
    fn names(claims: &[Claim]) -> Vec<(Entity, String)> {
        claims
            .iter()
            .map(|claim| {
                let Value::String(name) = claim.is.clone() else {
                    panic!("expected a string value, got {:?}", claim.is)
                };
                (claim.of.clone(), name)
            })
            .collect()
    }

    /// The branch's session overlay participates in subscription
    /// results: ephemeral facts surface alongside tree facts from
    /// the first poll, without ever being committed.
    #[dialog_common::test]
    async fn it_folds_the_overlay_into_subscription_results() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // An ephemeral fact: participates in reads, never committed.
        let bob = Entity::new()?;
        branch
            .overlay()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;

        let mut subscription = branch.subscribe(names_query());
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("first poll evaluates");
        let mut asserted = names(&delta.asserted);
        asserted.sort();
        let mut expected = vec![
            (alice.clone(), "Alice".to_string()),
            (bob.clone(), "Bob".to_string()),
        ];
        expected.sort();
        assert_eq!(
            asserted, expected,
            "overlay facts surface alongside tree facts"
        );
        Ok(())
    }

    /// Asserting into the branch overlay propagates to the branch's
    /// subscriptions: every standing query the ephemeral fact
    /// affects reports it as a delta on its next poll, with no tree
    /// movement at all — and clearing the overlay retracts exactly
    /// the ephemeral rows.
    #[dialog_common::test]
    async fn it_propagates_overlay_updates_to_subscriptions() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        let mut sibling = branch.subscribe(names_query());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            names(&initial.asserted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        sibling.poll(&operator).await?.expect("sibling initial");

        // An ephemeral fact lands in the branch overlay: both
        // standing queries report it against their retained results.
        let bob = Entity::new()?;
        branch
            .overlay()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("overlay change propagates");
        assert_eq!(
            names(&delta.asserted),
            vec![(bob.clone(), "Bob".to_string())]
        );
        assert!(delta.retracted.is_empty());
        let sibling_delta = sibling
            .poll(&operator)
            .await?
            .expect("every subscription on the branch observes the overlay");
        assert_eq!(
            names(&sibling_delta.asserted),
            vec![(bob.clone(), "Bob".to_string())]
        );

        let mut retained = names(subscription.results());
        retained.sort();
        let mut expected = vec![
            (alice.clone(), "Alice".to_string()),
            (bob.clone(), "Bob".to_string()),
        ];
        expected.sort();
        assert_eq!(retained, expected);

        // Clearing the overlay retracts exactly the ephemeral rows.
        branch.overlay().clear();
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("overlay removal propagates");
        assert!(delta.asserted.is_empty());
        assert_eq!(
            names(&delta.retracted),
            vec![(bob.clone(), "Bob".to_string())]
        );
        assert_eq!(
            names(subscription.results()),
            vec![(alice.clone(), "Alice".to_string())],
            "tree facts persist through overlay changes"
        );

        // With the overlay quiet the gates still hold: polling again
        // is a revision + epoch no-op.
        assert!(subscription.poll(&operator).await?.is_none());
        Ok(())
    }

    /// Retracting into the branch overlay tombstones matching tree
    /// facts for readers — the subscription retracts the row on its
    /// next poll while the tree keeps the fact.
    #[dialog_common::test]
    async fn it_tombstones_tree_facts_retracted_in_the_overlay() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");

        branch.overlay().retract(
            the!("person/name")
                .of(alice.clone())
                .is("Alice".to_string()),
        )?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("overlay retract propagates");
        assert!(delta.asserted.is_empty());
        assert_eq!(
            names(&delta.retracted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        assert!(subscription.results().is_empty());

        // The tree is untouched: dropping the session retract brings
        // the fact back.
        branch.overlay().clear();
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("clearing the session retract restores the row");
        assert_eq!(
            names(&delta.asserted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        Ok(())
    }

    /// One-shot reads see the session overlay too: `branch.select`
    /// and a transaction's as-if-committed view both fold it, so
    /// every read path of the branch agrees on what exists.
    #[dialog_common::test]
    async fn it_folds_the_overlay_into_queries_and_transactions() -> anyhow::Result<()> {
        use dialog_query::query::Output as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let bob = Entity::new()?;
        branch
            .overlay()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;

        let mut read = names(
            &branch
                .select(names_query())
                .perform(&operator)
                .try_vec()
                .await?,
        );
        read.sort();
        let mut expected = vec![
            (alice.clone(), "Alice".to_string()),
            (bob.clone(), "Bob".to_string()),
        ];
        expected.sort();
        assert_eq!(read, expected, "plain queries fold the session overlay");

        let carol = Entity::new()?;
        let transaction = branch.transaction().assert(
            the!("person/name")
                .of(carol.clone())
                .is("Carol".to_string()),
        );
        let mut staged = names(
            &transaction
                .query()
                .select(names_query())
                .perform(&operator)
                .try_vec()
                .await?,
        );
        staged.sort();
        let mut expected = vec![
            (alice.clone(), "Alice".to_string()),
            (bob.clone(), "Bob".to_string()),
            (carol.clone(), "Carol".to_string()),
        ];
        expected.sort();
        assert_eq!(
            staged, expected,
            "a transaction's view folds the session overlay under its pending changes"
        );
        Ok(())
    }

    /// Spilled (blob-backed) values must merge across overlay and
    /// branch backings exactly like inline ones: the overlay derives
    /// its sort keys under the default manifest while the scan reads
    /// stored bytes, and this is where a divergence would silently
    /// resurrect or duplicate a fact. A staged re-assert of a
    /// committed spilled fact yields the row once (merge fingerprint
    /// agreement), and an overlay retract suppresses the committed
    /// row (tombstone key agreement).
    #[dialog_common::test]
    async fn it_merges_spilled_values_across_overlay_and_branch() -> anyhow::Result<()> {
        use dialog_query::query::Output as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let spilled = "z".repeat(dialog_search_tree::Manifest::default().inline_n as usize + 1);
        branch
            .transaction()
            .assert(the!("person/name").of(alice.clone()).is(spilled.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let committed = names(
            &branch
                .select(names_query())
                .perform(&operator)
                .try_vec()
                .await?,
        );
        assert_eq!(
            committed,
            vec![(alice.clone(), spilled.clone())],
            "the committed spilled fact reads back"
        );

        // Dedup across backings: the same spilled fact staged in a
        // transaction and committed in the tree merges to one row.
        let transaction = branch
            .transaction()
            .assert(the!("person/name").of(alice.clone()).is(spilled.clone()));
        let staged = names(
            &transaction
                .query()
                .select(names_query())
                .perform(&operator)
                .try_vec()
                .await?,
        );
        assert_eq!(
            staged,
            vec![(alice.clone(), spilled.clone())],
            "a staged duplicate of a committed spilled fact must not double the row"
        );

        // Tombstone across backings: an overlay retract must suppress
        // the committed spilled row.
        branch
            .overlay()
            .retract(the!("person/name").of(alice.clone()).is(spilled.clone()))?;
        let hidden = names(
            &branch
                .select(names_query())
                .perform(&operator)
                .try_vec()
                .await?,
        );
        assert_eq!(
            hidden,
            Vec::<(Entity, String)>::new(),
            "an overlay tombstone must suppress the committed spilled fact"
        );
        Ok(())
    }

    /// The first poll evaluates and reports the initial result;
    /// polling again without a commit is a no-op.
    #[dialog_common::test]
    async fn it_evaluates_on_first_poll_and_idles_after() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("first poll evaluates");
        assert_eq!(
            names(&delta.asserted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        assert!(delta.retracted.is_empty());
        assert!(
            !subscription.demand().is_empty(),
            "the evaluation recorded its demand cover"
        );

        assert!(
            subscription.poll(&operator).await?.is_none(),
            "no commit, no work"
        );
        Ok(())
    }

    /// A commit outside the demand cover advances the pin without
    /// re-evaluating: unrelated writes are free.
    #[dialog_common::test]
    async fn it_ignores_writes_outside_the_demand_cover() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");

        // An unrelated attribute: outside the person/name cover.
        branch
            .transaction()
            .assert(
                the!("misc/tag")
                    .of(Entity::new()?)
                    .is("unrelated".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert!(
            subscription.poll(&operator).await?.is_none(),
            "a write outside the cover must not re-evaluate"
        );
        assert_eq!(
            names(subscription.results()),
            vec![(alice.clone(), "Alice".to_string())],
            "results retained across the gated poll"
        );

        // The pin advanced: polling again is a revision-equality
        // no-op, not another diff.
        assert!(subscription.poll(&operator).await?.is_none());
        Ok(())
    }

    /// A subscription whose query names an attribute and a value prefix
    /// (`person/name` beginning with `Al`: a read of the attribute and a
    /// `starts-with` on its value, which the planner pushes into the scan)
    /// demands every key a matching value is stored under, so a later
    /// write of such a value re-evaluates and emits it. The demanded
    /// range's lower edge once put the attribute after the prefix's
    /// unterminated fragment (`Al ‖ person/name`), which sorts above the
    /// value key of `Alice` (`i` < `p`) and of `Al` itself: a write of
    /// either fell outside the cover, and the poll skipped it. The read is
    /// of cardinality many, whose scan is the prefix range; a read of
    /// cardinality one elects each entity's winner over the whole
    /// attribute, so its cover holds every write to it.
    #[dialog_common::test]
    async fn it_emits_a_value_matching_the_prefix_on_a_named_attribute() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alzbeta = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alzbeta.clone())
                    .is("Alzbeta".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query = PremiseQuery::new(
            vec![
                AttributeQuery::new(
                    Term::from(the!("person/name")),
                    Term::<Entity>::var("this"),
                    Term::<String>::var("name").into(),
                    Term::blank(),
                    Some(Cardinality::Many),
                )
                .into(),
                Term::<Any>::var("name").starts_with("Al"),
            ],
            ["name"],
        )?
        .this("this")?;
        let mut subscription = branch.subscribe(query);
        subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            prefixed(subscription.results()),
            vec![(alzbeta.clone(), "Alzbeta".to_string())],
            "the one name beginning with Al"
        );

        // Both sort below `Al ‖ person/name` in the value-ordered index.
        let alice = Entity::new()?;
        let al = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/name").of(al.clone()).is("Al".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        subscription
            .poll(&operator)
            .await?
            .expect("a write of a matching value is inside the demand cover");
        let mut expected = vec![
            (al, "Al".to_string()),
            (alice, "Alice".to_string()),
            (alzbeta, "Alzbeta".to_string()),
        ];
        expected.sort();
        assert_eq!(
            prefixed(subscription.results()),
            expected,
            "both new names are in the result"
        );
        Ok(())
    }

    /// The `(this, name)` of each row of a premise query, sorted.
    fn prefixed(rows: &[PremiseRow]) -> Vec<(Entity, String)> {
        let mut pairs: Vec<(Entity, String)> = rows
            .iter()
            .map(|row| {
                let Some(Value::String(name)) = row.get("name") else {
                    panic!("expected a string name, got {:?}", row.get("name"))
                };
                (row.entity().cloned().expect("an entity"), name.clone())
            })
            .collect();
        pairs.sort();
        pairs
    }

    /// A subscription over one half of a mixed domain demands only
    /// that half. Positions and symbols occupy disjoint first-byte
    /// classes, so the demand cover is the shape's contiguous
    /// sub-range: writing the OTHER half is as irrelevant as writing
    /// an unrelated attribute, and must not re-evaluate.
    ///
    /// This is what makes an ordered collection cheap to watch. A
    /// list's members and its named fields share one domain; without
    /// the shape narrowing, renaming the list would wake every
    /// subscription watching its contents.
    #[dialog_common::test]
    async fn it_ignores_the_other_half_of_a_mixed_domain() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        branch
            .transaction()
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(members_query(NameShape::Position));
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            initial.asserted.len(),
            1,
            "the one member is the initial result"
        );

        // A symbol-named fact in the SAME domain: the dictionary half.
        branch
            .transaction()
            .assert(
                the!("todo.list/title")
                    .of(list.clone())
                    .is("Groceries".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert!(
            subscription.poll(&operator).await?.is_none(),
            "the dictionary half is outside an ordered scan's cover"
        );
        assert_eq!(
            subscription.results().len(),
            1,
            "results retained across the gated poll"
        );
        Ok(())
    }

    /// The complement: a write to the half the subscription DOES
    /// demand re-evaluates and emits the new member. Without this the
    /// test above would pass for a subscription that had simply
    /// stopped working.
    #[dialog_common::test]
    async fn it_emits_a_new_member_of_the_demanded_half() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        branch
            .transaction()
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(members_query(NameShape::Position));
        subscription.poll(&operator).await?.expect("initial");

        // A second ordered member, appended after the first.
        let second = Relation::from(CorpusRelation::try_from("todo.list/N5".to_string())?);
        branch
            .transaction()
            .assert(second.of(list.clone()).is("Bread".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("a member landed in the demanded half");
        assert_eq!(delta.asserted.len(), 1, "one new member");
        assert!(delta.retracted.is_empty(), "nothing was removed");
        assert_eq!(
            subscription.results().len(),
            2,
            "both members are now in the result"
        );
        Ok(())
    }

    /// A domain scan must not flip the head flag. `selects_head`
    /// treats an attribute-unconstrained scan conservatively, and a
    /// scan that flipped it would recompute on EVERY commit —
    /// silently turning incremental maintenance back into polling.
    #[dialog_common::test]
    async fn it_does_not_trip_the_head_gate_on_a_domain_scan() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        branch
            .transaction()
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(members_query(NameShape::Position));
        subscription.poll(&operator).await?.expect("initial");
        let baseline = subscription.recomputes();

        // A commit in an entirely unrelated domain. A head-gated
        // subscription would recompute here; a properly covered one
        // advances its pin and does nothing.
        branch
            .transaction()
            .assert(
                the!("misc/tag")
                    .of(Entity::new()?)
                    .is("unrelated".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert!(
            subscription.poll(&operator).await?.is_none(),
            "an unrelated commit must not re-evaluate a domain scan"
        );
        assert_eq!(
            subscription.recomputes(),
            baseline,
            "and must not force a recompute"
        );
        Ok(())
    }

    /// A concept whose field is a keyed collection: one field, many
    /// facts, one per ordered member. This is the end-to-end shape —
    /// the descriptor holds a `The::Collection`, its `term()`
    /// lowers to a domain scan refined by name shape, and the query
    /// comes back with one conclusion per member, each carrying the
    /// entry as `(key, value)`: the wire form `member: {?key: ?member}`.
    fn ordered_query() -> ConceptQuery {
        serde_json::from_value(serde_json::json!({
            "assert": ordered_members(),
            "where": {
                "this": {"?": {"name": "this"}},
                "member": {"the": {"?": {"name": "key"}}, "is": {"?": {"name": "member"}}}
            }
        }))
        .expect("the entry form parses")
    }

    /// The `(key, value)` entries a frame holds, in key order — which
    /// for positions is list order.
    fn entries(rows: &[dialog_query::ConceptConclusion]) -> Vec<(String, String)> {
        let mut entries: Vec<(String, String)> = rows
            .iter()
            .map(|row| {
                (
                    row.get::<String>("member/key").expect("the key is bound"),
                    row.get::<String>("member").expect("the member is bound"),
                )
            })
            .collect();
        entries.sort();
        entries
    }

    fn ordered_members() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "member".to_owned(),
            ConceptFieldDescriptor::required(AttributeDescriptor::over(
                The::collection(
                    Symbol::from_str("todo.list").expect("a valid domain"),
                    Keyed::Sequence,
                ),
                "the list's members, in order",
                Cardinality::Many,
                Some(ValueType::String),
            )),
        )])
        .expect("a collection field builds a concept")
    }

    /// Assert one member, and the concept query returns it — the
    /// whole path from a stored fact under a position-named attribute
    /// to a bound conclusion field.
    #[dialog_common::test]
    async fn it_queries_a_concept_over_a_collection() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        let second = Relation::from(CorpusRelation::try_from("todo.list/N5".to_string())?);
        branch
            .transaction()
            // A named field in the same domain: the dictionary half,
            // which an ordered field must not pick up.
            .assert(
                the!("todo.list/title")
                    .of(list.clone())
                    .is("Groceries".to_string()),
            )
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .assert(second.of(list.clone()).is("Bread".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let rows = branch
            .query()
            .select(ordered_query())
            .perform(&operator)
            .try_vec()
            .await?;

        assert_eq!(
            entries(&rows),
            vec![
                ("N".to_string(), "Milk".to_string()),
                ("N5".to_string(), "Bread".to_string()),
            ],
            "both ordered members bind with their keys, in list order, \
             and the dictionary entry does not"
        );
        Ok(())
    }

    /// A subscription over a collection-field concept maintains
    /// incrementally: appending a member emits it as a delta, and a
    /// write to the domain's other half does not wake the
    /// subscription at all.
    #[dialog_common::test]
    async fn it_maintains_a_collection_subscription() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        branch
            .transaction()
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(ordered_query());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(initial.asserted.len(), 1, "the one member");
        let baseline = subscription.recomputes();

        // Appending a member is inside the cover: it must arrive.
        let second = Relation::from(CorpusRelation::try_from("todo.list/N5".to_string())?);
        branch
            .transaction()
            .assert(second.of(list.clone()).is("Bread".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("a new member");
        assert_eq!(delta.asserted.len(), 1, "the appended member");
        assert!(delta.retracted.is_empty(), "nothing was removed");
        assert_eq!(subscription.results().len(), 2, "both members retained");

        // The dictionary half of the same domain is outside the
        // cover: an ordered subscription must not wake for it.
        branch
            .transaction()
            .assert(
                the!("todo.list/title")
                    .of(list.clone())
                    .is("Groceries".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert!(
            subscription.poll(&operator).await?.is_none(),
            "the other half of the domain is not this subscription's demand"
        );
        assert_eq!(
            subscription.results().len(),
            2,
            "results retained across the gated poll"
        );
        let _ = baseline;
        Ok(())
    }

    /// Retracting a member removes it from a live subscription: the
    /// collection scan maintains in both directions, not just on
    /// append.
    #[dialog_common::test]
    async fn it_retracts_a_member_from_a_collection_subscription() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        let second = Relation::from(CorpusRelation::try_from("todo.list/N5".to_string())?);
        branch
            .transaction()
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .assert(second.clone().of(list.clone()).is("Bread".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(ordered_query());
        assert_eq!(
            subscription
                .poll(&operator)
                .await?
                .expect("initial")
                .asserted
                .len(),
            2
        );

        branch
            .transaction()
            .retract(second.of(list.clone()).is("Bread".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("a retraction");
        assert_eq!(delta.retracted.len(), 1, "the removed member");
        assert_eq!(subscription.results().len(), 1, "one member remains");
        Ok(())
    }

    /// A field picking `max` or `min` over an attribute that lists its
    /// values, least first, reads the claim holding the last or the
    /// first listed value present, and a subscription over it moves to
    /// the next once that claim is retracted.
    #[dialog_common::test]
    async fn it_updates_a_listed_max_and_min_when_the_winner_is_retracted() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        for (pick, winner, next) in [("max", "high", "medium"), ("min", "low", "medium")] {
            let branch = repo.branch(pick).open().perform(&operator).await?;
            let task = Entity::new()?;
            let mut transaction = branch.transaction();
            for level in ["low", "medium", "high"] {
                transaction = transaction
                    .assert(the!("task/priority").of(task.clone()).is(level.to_string()));
            }
            transaction.commit().publish().perform(&operator).await?;

            let mut subscription = branch.subscribe(concept_query(
                serde_json::json!({ "with": { "priority": {
                    "the": "task/priority",
                    "as": ["low", "medium", "high"],
                    "cardinality": "many",
                    "pick": pick
                } } }),
                &["priority"],
            ));
            let priorities = |rows: &[dialog_query::ConceptConclusion]| {
                rows.iter()
                    .map(|row| row.get::<String>("priority"))
                    .collect::<Result<Vec<_>, _>>()
            };
            let initial = subscription.poll(&operator).await?.expect("initial");
            assert_eq!(priorities(&initial.asserted)?, vec![winner], "{pick}");

            branch
                .transaction()
                .retract(
                    the!("task/priority")
                        .of(task.clone())
                        .is(winner.to_string()),
                )
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            let delta = subscription.poll(&operator).await?.expect("a retraction");
            assert_eq!(priorities(&delta.retracted)?, vec![winner], "{pick}");
            assert_eq!(priorities(&delta.asserted)?, vec![next], "{pick}");
        }
        Ok(())
    }

    /// A subscription standing on a ranked attribute read, the read a
    /// `claim/max` premise makes, keeps electing by rank when a write
    /// re-derives one entity: the restricted re-read keeps the ranking.
    /// A newer claim of a lower rank leaves the elected claim as it is,
    /// and a claim of a higher rank replaces it. Unranked, the re-read
    /// would elect the newer claim, whatever its rank.
    #[dialog_common::test]
    async fn it_keeps_electing_by_rank_when_a_ranked_read_is_rederived() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let doc = Entity::new()?;
        let rank = |rank: u32| the!("doc/rank").of(doc.clone()).is(rank);
        branch
            .transaction()
            .assert(rank(10))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let proposition: dialog_query::Proposition = serde_json::from_value(serde_json::json!({
            "assert": {
                "the": { "symbol:": "doc/rank" },
                "cardinality": "one",
                "pick": { "aggregate": "max", "listed": [] }
            },
            "where": { "of": { "?": { "name": "of" } }, "is": { "?": { "name": "is" } } }
        }))?;
        let dialog_query::Proposition::Attribute(query) = proposition else {
            anyhow::bail!("an attribute read: {proposition:?}");
        };
        let mut subscription = branch.subscribe(*query);
        let elected = |claims: &[Claim]| -> Vec<Value> {
            claims.iter().map(|claim| claim.is.clone()).collect()
        };
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(elected(&initial.asserted), vec![Value::from(10u32)]);

        // A newer claim of a lower rank: the election stands.
        branch
            .transaction()
            .assert(rank(3))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        if let Some(delta) = subscription.poll(&operator).await? {
            assert!(
                delta.asserted.is_empty() && delta.retracted.is_empty(),
                "a lower rank moves nothing: {delta:?}"
            );
        }
        assert_eq!(elected(subscription.results()), vec![Value::from(10u32)]);

        // A claim of a higher rank replaces the elected one.
        branch
            .transaction()
            .assert(rank(20))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("a higher rank");
        assert_eq!(elected(&delta.retracted), vec![Value::from(10u32)]);
        assert_eq!(elected(&delta.asserted), vec![Value::from(20u32)]);
        assert_eq!(elected(subscription.results()), vec![Value::from(20u32)]);
        assert_eq!(
            subscription.recomputes(),
            1,
            "each write was re-derived for its entity, through the restricted read"
        );
        Ok(())
    }

    /// A literal key selects one entry: `member: {N5: ?member}` binds
    /// only the member stored under `todo.list/N5`.
    #[dialog_common::test]
    async fn it_selects_one_entry_by_literal_key() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let first = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        let second = Relation::from(CorpusRelation::try_from("todo.list/N5".to_string())?);
        branch
            .transaction()
            .assert(first.of(list.clone()).is("Milk".to_string()))
            .assert(second.of(list.clone()).is("Bread".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let query: ConceptQuery = serde_json::from_value(serde_json::json!({
            "assert": ordered_members(),
            "where": {
                "this": {"?": {"name": "this"}},
                "member": {"the": "N5", "is": {"?": {"name": "member"}}}
            }
        }))?;
        let rows = branch
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            entries(&rows),
            vec![("N5".to_string(), "Bread".to_string())],
            "a literal key matches exactly one entry"
        );
        Ok(())
    }

    /// A dictionary field selects the symbol-named half of the same
    /// domain, keyed by name, and leaves the ordered members alone.
    #[dialog_common::test]
    async fn it_queries_a_dictionary_field() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let member = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        branch
            .transaction()
            .assert(
                the!("todo.list/title")
                    .of(list.clone())
                    .is("Groceries".to_string()),
            )
            .assert(
                the!("todo.list/owner")
                    .of(list.clone())
                    .is("Alice".to_string()),
            )
            .assert(member.of(list.clone()).is("Milk".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let fields = ConceptDescriptor::try_from(vec![(
            "field".to_owned(),
            ConceptFieldDescriptor::required(AttributeDescriptor::over(
                The::collection(
                    Symbol::from_str("todo.list").expect("a valid domain"),
                    Keyed::Dictionary,
                ),
                "the list's named fields",
                Cardinality::Many,
                Some(ValueType::String),
            )),
        )])?;
        let query: ConceptQuery = serde_json::from_value(serde_json::json!({
            "assert": fields,
            "where": {
                "this": {"?": {"name": "this"}},
                "field": {"the": {"?": {"name": "name"}}, "is": {"?": {"name": "value"}}}
            }
        }))?;
        let rows = branch
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?;
        let mut named: Vec<(String, String)> = rows
            .iter()
            .map(|row| {
                (
                    row.get::<String>("field/key").expect("the name is bound"),
                    row.get::<String>("field").expect("the value is bound"),
                )
            })
            .collect();
        named.sort();
        assert_eq!(
            named,
            vec![
                ("owner".to_string(), "Alice".to_string()),
                ("title".to_string(), "Groceries".to_string()),
            ],
            "the dictionary half, by name, without the ordered member"
        );
        Ok(())
    }

    /// Two collection fields on one concept scan independently: each
    /// has its own attribute variable, so their entries cross rather
    /// than unify on a shared name.
    #[dialog_common::test]
    async fn it_scans_two_collection_fields_independently() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let member = Relation::from(CorpusRelation::try_from("todo.list/N".to_string())?);
        branch
            .transaction()
            .assert(
                the!("todo.list/title")
                    .of(list.clone())
                    .is("Groceries".to_string()),
            )
            .assert(member.of(list.clone()).is("Milk".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let collection = |keyed: Keyed, description: &str| {
            ConceptFieldDescriptor::required(AttributeDescriptor::over(
                The::collection(
                    Symbol::from_str("todo.list").expect("a valid domain"),
                    keyed,
                ),
                description,
                Cardinality::Many,
                Some(ValueType::String),
            ))
        };
        let both = ConceptDescriptor::try_from(vec![
            ("member".to_owned(), collection(Keyed::Sequence, "members")),
            ("field".to_owned(), collection(Keyed::Dictionary, "fields")),
        ])?;
        let query: ConceptQuery = serde_json::from_value(serde_json::json!({
            "assert": both,
            "where": {
                "this": {"?": {"name": "this"}},
                "member": {"the": {"?": {"name": "position"}}, "is": {"?": {"name": "member"}}},
                "field": {"the": {"?": {"name": "name"}}, "is": {"?": {"name": "value"}}}
            }
        }))?;
        let rows = branch
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(rows.len(), 1, "one member crossed with one field");
        let row = &rows[0];
        assert_eq!(row.get::<String>("member/key")?, "N");
        assert_eq!(row.get::<String>("member")?, "Milk");
        assert_eq!(row.get::<String>("field/key")?, "title");
        assert_eq!(row.get::<String>("field")?, "Groceries");
        Ok(())
    }

    /// A commit inside the cover re-evaluates and emits the delta:
    /// asserted rows on assert, retracted rows on retract.
    #[dialog_common::test]
    async fn it_emits_deltas_for_writes_inside_the_cover() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");

        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("covered write re-evaluates");
        assert_eq!(
            names(&delta.asserted),
            vec![(bob.clone(), "Bob".to_string())]
        );
        assert!(delta.retracted.is_empty());

        branch
            .transaction()
            .retract(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("retraction re-evaluates");
        assert!(delta.asserted.is_empty());
        assert_eq!(
            names(&delta.retracted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        assert_eq!(
            names(subscription.results()),
            vec![(bob.clone(), "Bob".to_string())]
        );
        Ok(())
    }

    /// The cover is the *demanded* range, not the touched data: a
    /// subscription whose query currently matches nothing still
    /// re-triggers when a fact lands in the demanded range.
    #[dialog_common::test]
    async fn it_invalidates_absence_reads() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Something unrelated so the branch has a first commit.
        branch
            .transaction()
            .assert(the!("misc/tag").of(Entity::new()?).is("seed".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        let delta = subscription.poll(&operator).await?.expect("initial");
        assert!(delta.is_empty(), "nothing matches yet");
        assert!(
            !subscription.demand().is_empty(),
            "the miss was still demanded"
        );

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("a write into the demanded (empty) range re-triggers");
        assert_eq!(
            names(&delta.asserted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        Ok(())
    }

    /// Covered writes are maintained incrementally: after the first
    /// full evaluation, deltas come from per-entity re-derivation,
    /// never a whole-query recompute.
    #[dialog_common::test]
    async fn it_maintains_covered_writes_without_recompute() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 0);

        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("covered write");
        assert_eq!(
            names(&delta.asserted),
            vec![(bob.clone(), "Bob".to_string())]
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "the delta came from per-entity re-derivation, not a recompute"
        );
        assert_eq!(subscription.maintenances(), 1);

        branch
            .transaction()
            .retract(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("retraction");
        assert_eq!(
            names(&delta.retracted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        assert!(delta.asserted.is_empty());
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 2);
        assert_eq!(
            names(subscription.results()),
            vec![(bob, "Bob".to_string())],
            "retained results track the maintained state"
        );
        Ok(())
    }

    /// The multi-derivation retraction case (what FBF solves without
    /// counting): an entity carries two values for the same
    /// attribute; retracting one must retract exactly that row and
    /// keep the other, because the survivor re-derives during the
    /// per-entity re-evaluation.
    #[dialog_common::test]
    async fn it_rederives_surviving_rows_on_partial_retraction() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(the!("person/name").of(alice.clone()).is("Ali".to_string()))
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(initial.asserted.len(), 2, "both values surface");

        branch
            .transaction()
            .retract(the!("person/name").of(alice.clone()).is("Ali".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("retraction");
        assert_eq!(
            names(&delta.retracted),
            vec![(alice.clone(), "Ali".to_string())],
            "only the retracted value goes"
        );
        assert!(delta.asserted.is_empty());
        assert_eq!(
            names(subscription.results()),
            vec![(alice.clone(), "Alice".to_string())],
            "the surviving value re-derived"
        );
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 1);
        Ok(())
    }

    /// A write touching only *other* entities' facts inside the
    /// cover maintains just those entities: the untouched entity's
    /// rows are never re-derived, and the delta is scoped to what
    /// changed.
    #[dialog_common::test]
    async fn it_scopes_maintenance_to_touched_entities() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");

        branch
            .transaction()
            .assert(the!("person/name").of(bob.clone()).is("Bobby".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("covered write");
        assert_eq!(
            names(&delta.asserted),
            vec![(bob.clone(), "Bobby".to_string())]
        );
        assert!(
            delta.retracted.is_empty(),
            "cardinality-many: the prior value stays"
        );
        let mut retained = names(subscription.results());
        retained.sort();
        let mut expected = vec![
            (alice.clone(), "Alice".to_string()),
            (bob.clone(), "Bob".to_string()),
            (bob.clone(), "Bobby".to_string()),
        ];
        expected.sort();
        assert_eq!(retained, expected);
        assert_eq!(subscription.maintenances(), 1);
        Ok(())
    }

    /// The scope a cover-gated diff walks is the facts' and the rules'
    /// ranges merged into one sorted, disjoint list, as recording every
    /// range into one cover would leave it, whether the two interleave,
    /// overlap, nest, touch or keep to themselves.
    #[dialog_common::test]
    fn it_merges_the_fact_and_rule_ranges_into_one_cover() {
        use dialog_corpus::Key;
        let key = |at: u8| Key::from(vec![at]);
        type Cover = &'static [(u8, u8)];
        let cases: [(Cover, Cover); 6] = [
            (&[], &[]),
            (&[(1, 2), (5, 6)], &[]),
            (&[], &[(3, 4)]),
            (&[(1, 2), (7, 9)], &[(3, 4), (10, 11)]),
            (&[(1, 5), (8, 9)], &[(2, 3), (4, 8), (12, 12)]),
            (&[(2, 4)], &[(1, 2), (4, 6)]),
        ];
        for (facts, rules) in cases {
            let demand = super::Demand::new();
            let mut expected = super::Ranges::new();
            for (start, end) in facts {
                super::record_range(&demand.all, key(*start)..=key(*end));
                expected.insert(key(*start)..=key(*end));
            }
            for (start, end) in rules {
                demand.record_rule_ranges(
                    &dialog_search_tree::Manifest::default(),
                    &[key(*start)..=key(*end)],
                );
                expected.insert(key(*start)..=key(*end));
            }
            let expected: Vec<_> = expected
                .iter()
                .map(|(start, end)| start.clone()..=end.clone())
                .collect();
            assert_eq!(
                demand.ranges(),
                expected,
                "facts {facts:?}, rules {rules:?}"
            );
        }
    }

    /// A maintained poll compares each entity it re-derived with the rows
    /// kept for that entity, and reads no other kept row: renaming one
    /// person among many reads that person's row, and renaming a tenth of
    /// them reads their rows, not a tenth of the people times every row.
    /// The maintained answer still reads as a fresh evaluation does.
    #[dialog_common::test]
    async fn it_compares_a_rederived_entity_with_its_own_rows() -> anyhow::Result<()> {
        const PEOPLE: usize = 400;
        const TOUCHED: usize = 40;
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let people = (0..PEOPLE)
            .map(|index| format!("id:person-{index:04}").parse())
            .collect::<Result<Vec<Entity>, _>>()?;
        let mut seed = branch.transaction();
        for (index, person) in people.iter().enumerate() {
            seed = seed.assert(
                the!("person/name")
                    .of(person.clone())
                    .is(format!("name-{index}")),
            );
        }
        seed.commit().publish().perform(&operator).await?;

        let mut subscription = branch.subscribe(people_query());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(initial.asserted.len(), PEOPLE);

        // Each round renames the first `touched` people from the name they
        // hold to one no round gave them before, so every touched person's
        // row changes: one row retracted and one asserted per person.
        let mut names: Vec<String> = (0..PEOPLE).map(|index| format!("name-{index}")).collect();
        let mut renamed = 0;
        for touched in [1, TOUCHED] {
            let mut changes = branch.transaction();
            for (index, person) in people.iter().enumerate().take(touched) {
                let name = format!("renamed-{renamed}-{index}");
                changes = changes
                    .retract(
                        the!("person/name")
                            .of(person.clone())
                            .is(names[index].clone()),
                    )
                    .assert(the!("person/name").of(person.clone()).is(name.clone()));
                names[index] = name;
            }
            changes.commit().publish().perform(&operator).await?;

            let reads = subscription.kept_reads();
            let delta = subscription.poll(&operator).await?.expect("renamed");
            let reads = subscription.kept_reads() - reads;
            renamed += 1;
            assert_eq!(subscription.maintenances(), renamed, "maintained");
            assert_eq!(subscription.recomputes(), 1, "never recomputed");
            assert_eq!(delta.asserted.len(), touched);
            assert_eq!(delta.retracted.len(), touched);
            assert!(
                reads <= 2 * touched,
                "comparing {touched} re-derived entities must read their rows, \
                 not every kept row: {reads} kept rows read among {PEOPLE}"
            );

            let fresh = branch
                .query()
                .select(people_query())
                .perform(&operator)
                .try_vec()
                .await?;
            assert_eq!(bindings(subscription.results()), bindings(&fresh));
        }
        Ok(())
    }

    /// A poll walks its diff with the cover as it stands: it builds no
    /// scope from it, so the ranges a poll compares against or builds from
    /// do not grow with the cover. One rename under a cover of a hundred,
    /// a thousand and ten thousand ranges (the people's own, and point
    /// ranges for entities that hold nothing, as a rule keyed by entity
    /// records them) costs within a small constant of the same work.
    /// Before, every poll merged the cover into a list and the diff
    /// checked the list's order twice: 1,550, 4,160 and 23,360 ranges
    /// compared against or built from at the three sizes. A poll now
    /// builds from none and compares against 1,413, 2,220 and 3,440, the
    /// steps of its binary searches.
    #[dialog_common::test]
    async fn it_polls_a_large_cover_as_it_polls_a_small_one() -> anyhow::Result<()> {
        use dialog_corpus::tree::selector_range;
        use dialog_search_tree::helpers::{scope_builds, scope_probes};
        const PEOPLE: usize = 8;
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let people = (0..PEOPLE)
            .map(|index| format!("id:person-{index:04}").parse())
            .collect::<Result<Vec<Entity>, _>>()?;
        let mut seed = branch.transaction();
        for (index, person) in people.iter().enumerate() {
            seed = seed.assert(
                the!("person/name")
                    .of(person.clone())
                    .is(format!("name-{index}")),
            );
        }
        seed.commit().publish().perform(&operator).await?;

        let padding = CorpusRelation::try_from("person/padding".to_string())?;
        let mut work = Vec::new();
        for cover in [100usize, 1_000, 10_000] {
            let mut subscription = branch.subscribe(people_query());
            subscription.poll(&operator).await?.expect("initial");
            let manifest = subscription.demand().manifest().expect("recorded");
            let mut index = 0;
            while subscription.demand().len() < cover {
                let entity: Entity = format!("id:pad-{index:06}").parse()?;
                let selector = Selector::new().the(padding.clone()).of(entity);
                super::record_range(
                    &subscription.demand().all,
                    selector_range(&selector, &manifest),
                );
                index += 1;
            }

            let person = &people[0];
            branch
                .transaction()
                .assert(
                    the!("person/name")
                        .of(person.clone())
                        .is(format!("renamed-{cover}")),
                )
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            let (probes, builds) = (scope_probes(), scope_builds());
            let delta = subscription.poll(&operator).await?.expect("renamed");
            let built = scope_builds() - builds;
            work.push(scope_probes() - probes + built);
            assert_eq!(built, 0, "a poll builds no scope from its cover of {cover}");
            assert_eq!(delta.asserted.len(), 1);
            assert_eq!(subscription.maintenances(), 1, "maintained");
            assert!(subscription.demand().len() >= cover);
        }
        let [small, _, large] = work[..] else {
            unreachable!("three covers")
        };
        assert!(
            large <= 3 * small.max(1),
            "a poll under a cover of 10,000 ranges must cost what one under 100 \
             does: ranges compared against or built from per poll {work:?} \
             at 100 / 1,000 / 10,000"
        );
        Ok(())
    }

    mod concepts {
        //! Derived concepts + attributes shared by the incremental
        //! maintenance tests below.

        use dialog_corpus::Entity;
        use dialog_query::{Attribute, Concept};

        /// A badge number (`credential/badge`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("credential")]
        pub struct Badge(pub String);

        /// A report's display name (`report/name`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("report")]
        pub struct Name(pub String);

        /// The report's manager (`report/manager`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("report")]
        pub struct Manager(pub Entity);

        /// Someone holding a badge.
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct BadgeHolder {
            /// The badge holder entity.
            pub this: Entity,
            /// Their badge number.
            pub badge: Badge,
        }

        /// Someone reporting to a badge holder.
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct Report {
            /// The report entity.
            pub this: Entity,
            /// Their display name.
            pub name: Name,
            /// Their manager, who must hold a badge.
            #[dialog(conforms = BadgeHolder)]
            pub manager: Manager,
        }

        /// The report's mentor (`report/mentor`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("report")]
        pub struct Mentor(pub Entity);

        /// Someone whose manager and mentor must both hold a badge:
        /// two conformance premises in one non-local rule.
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct Mentored {
            /// The report entity.
            pub this: Entity,
            /// Their display name.
            pub name: Name,
            /// Their manager, who must hold a badge.
            #[dialog(conforms = BadgeHolder)]
            pub manager: Manager,
            /// Their mentor, who must hold a badge.
            #[dialog(conforms = BadgeHolder)]
            pub mentor: Mentor,
        }

        /// The chief's deputy (`chief/deputy`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("chief")]
        pub struct Deputy(pub Entity);

        /// The chief's title (`chief/title`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("chief")]
        pub struct Title(pub String);

        /// Someone whose deputy is a valid report — two conformance
        /// layers deep (Chief -> Report -> BadgeHolder).
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct Chief {
            /// The chief entity.
            pub this: Entity,
            /// Their title.
            pub title: Title,
            /// Their deputy, who must be a valid report.
            #[dialog(conforms = Report)]
            pub deputy: Deputy,
        }

        /// An email handle (`comm/email`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("comm")]
        pub struct Email(pub String);

        /// A phone handle (`comm/phone`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("comm")]
        pub struct Phone(pub String);

        /// An employee's department (`staff/dept`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("staff")]
        pub struct Dept(pub Entity);

        /// An employee's salary (`staff/salary`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("staff")]
        pub struct Salary(pub u32);

        /// An employee's bonus (`staff/bonus`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("staff")]
        pub struct Bonus(pub u32);

        /// A consumer projection of the department total
        /// (`payroll/report-total`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("payroll")]
        pub struct ReportTotal(pub u32);

        /// An employee with a department and salary — the base
        /// relation the reducing rules fold.
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct Staffed {
            /// The employee entity.
            pub this: Entity,
            /// Their department.
            pub dept: Dept,
            /// Their salary.
            pub salary: Salary,
        }

        /// An employee's biography (`staff/bio`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("staff")]
        pub struct Bio(pub String);

        /// An employee with a salary and a biography, which is read from
        /// the blob store where it is longer than a row holds.
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct Described {
            /// The employee entity.
            pub this: Entity,
            /// Their salary.
            pub salary: Salary,
            /// Their biography.
            pub bio: Bio,
        }

        /// A depth-2 consumer of [`DeptTotal`].
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct DeptReport {
            /// The department entity.
            pub this: Entity,
            /// The projected total.
            pub total: ReportTotal,
        }

        /// A parent edge (`family/parent`).
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("family")]
        pub struct Parent(pub Entity);

        /// An ancestor edge (`family/ancestor`) — the recursive
        /// conclusion. Every ancestor is one, so the relation is read
        /// as a set: under the default cardinality, one, a reader
        /// outside the recursion elects one ancestor.
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("family")]
        #[cardinality(many)]
        pub struct Ancestor(pub Entity);

        /// Direct parenthood.
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct HasParent {
            /// The child entity.
            pub this: Entity,
            /// Their parent.
            pub parent: Parent,
        }

        /// The transitive closure of parenthood.
        #[derive(Concept, Debug, Clone, PartialEq)]
        pub struct HasAncestor {
            /// The descendant entity.
            pub this: Entity,
            /// One of their ancestors.
            pub ancestor: Ancestor,
        }
    }

    /// Stage the `dialog.rule/*` facts that persist a deductive rule
    /// durably — a rule is a [`Statement`](dialog_corpus::Statement),
    /// so installing it is asserting it.
    fn with_rule<'t>(
        transaction: crate::Transaction<&'t crate::Branch>,
        rule: &dialog_query::DeductiveRule,
    ) -> crate::Transaction<&'t crate::Branch> {
        transaction.assert(rule)
    }

    /// A rule `conclusion :- Concept(target, terms)` built from
    /// derived concept descriptors, storable as a durable rule.
    fn concept_rule(
        conclusion: &dialog_query::ConceptDescriptor,
        premises: Vec<dialog_query::Premise>,
    ) -> dialog_query::DeductiveRule {
        dialog_query::DeductiveRule::new(conclusion.clone(), premises).expect("rule compiles")
    }

    fn concept_premise(
        target: &dialog_query::ConceptDescriptor,
        bindings: &[(&str, &str)],
    ) -> dialog_query::Premise {
        let mut terms = dialog_query::Parameters::new();
        for (param, variable) in bindings {
            terms.insert((*param).to_string(), Term::<Any>::var(*variable));
        }
        dialog_query::Premise::Assert(dialog_query::Proposition::Concept(
            dialog_query::ConceptQuery {
                terms,
                predicate: target.clone(),
            },
        ))
    }

    /// Piece 1: a derived `Query<C>` subscription over an
    /// entity-local concept is maintained incrementally.
    #[dialog_common::test]
    async fn it_maintains_derived_concept_subscriptions() -> anyhow::Result<()> {
        use concepts::{Badge, BadgeHolder};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(Badge::of(alice.clone()).is("A-1"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(Query::<BadgeHolder>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            initial.asserted,
            vec![BadgeHolder {
                this: alice.clone(),
                badge: Badge("A-1".into()),
            }]
        );
        assert_eq!(subscription.recomputes(), 1);

        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(Badge::of(bob.clone()).is("B-2"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("covered write");
        assert_eq!(
            delta.asserted,
            vec![BadgeHolder {
                this: bob.clone(),
                badge: Badge("B-2".into()),
            }]
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "the derived query restricted to the touched entity"
        );
        assert_eq!(subscription.maintenances(), 1);
        Ok(())
    }

    /// Piece 2, conformance: a badge change for a *manager* affects
    /// the *report* entity's rows (cross-entity), discovered by the
    /// delta-join and maintained without a recompute.
    #[dialog_common::test]
    async fn it_maintains_cross_entity_conformance() -> anyhow::Result<()> {
        use concepts::{Badge, Manager, Name, Report};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?; // manager WITH a badge
        let carol = Entity::new()?; // manager WITHOUT a badge (yet)
        let bob = Entity::new()?; // reports to alice
        let mallory = Entity::new()?; // reports to carol

        branch
            .transaction()
            .assert(Badge::of(alice.clone()).is("A-1"))
            .assert(Name::of(bob.clone()).is("Bob"))
            .assert(Manager::of(bob.clone()).is(alice.clone()))
            .assert(Name::of(mallory.clone()).is("Mallory"))
            .assert(Manager::of(mallory.clone()).is(carol.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(Query::<Report>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            initial.asserted,
            vec![Report {
                this: bob.clone(),
                name: Name("Bob".into()),
                manager: Manager(alice.clone()),
            }],
            "only the report whose manager holds a badge conforms"
        );

        // Carol gets a badge: mallory's row appears, though the
        // changed fact's subject is carol, not mallory.
        branch
            .transaction()
            .assert(Badge::of(carol.clone()).is("C-3"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("cross-entity effect");
        assert_eq!(
            delta.asserted,
            vec![Report {
                this: mallory.clone(),
                name: Name("Mallory".into()),
                manager: Manager(carol.clone()),
            }]
        );
        assert!(delta.retracted.is_empty());
        assert_eq!(
            subscription.recomputes(),
            1,
            "the affected report was discovered by the delta-join, not a recompute"
        );
        assert_eq!(subscription.maintenances(), 1);

        // And the retraction flows back the same way.
        branch
            .transaction()
            .retract(Badge::of(carol.clone()).is("C-3"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription.poll(&operator).await?.expect("retraction");
        assert_eq!(
            delta.retracted,
            vec![Report {
                this: mallory.clone(),
                name: Name("Mallory".into()),
                manager: Manager(carol.clone()),
            }]
        );
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 2);
        Ok(())
    }

    /// Two facts retracted in one commit, each feeding a different
    /// conformance premise of the same non-local rule, retract the
    /// row they jointly supported (#708). Bound into its premise,
    /// each joins the rest of the rule against the state before the
    /// change, where the other still holds; joined against the new
    /// state, where the other is already gone, neither would find
    /// the head and the row would never be over-deleted.
    #[dialog_common::test]
    async fn it_retracts_a_row_when_two_supporting_facts_go_together() -> anyhow::Result<()> {
        use concepts::{Badge, Manager, Mentor, Mentored, Name};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?; // bob's manager, holds a badge
        let dave = Entity::new()?; // bob's mentor, holds a badge
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(Badge::of(alice.clone()).is("A-1"))
            .assert(Badge::of(dave.clone()).is("D-4"))
            .assert(Name::of(bob.clone()).is("Bob"))
            .assert(Manager::of(bob.clone()).is(alice.clone()))
            .assert(Mentor::of(bob.clone()).is(dave.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let row = Mentored {
            this: bob.clone(),
            name: Name("Bob".into()),
            manager: Manager(alice.clone()),
            mentor: Mentor(dave.clone()),
        };
        let mut subscription = branch.subscribe(Query::<Mentored>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(initial.asserted, vec![row.clone()]);

        // Both badges go in one commit: bob no longer conforms.
        branch
            .transaction()
            .retract(Badge::of(alice.clone()).is("A-1"))
            .retract(Badge::of(dave.clone()).is("D-4"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let fresh: Vec<Mentored> = branch
            .query()
            .select(Query::<Mentored>::default())
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(fresh.is_empty(), "a fresh evaluation has no rows");

        let delta = subscription.poll(&operator).await?.expect("co-retraction");
        assert_eq!(delta.retracted, vec![row]);
        assert!(delta.asserted.is_empty());
        assert_eq!(
            subscription.results(),
            fresh.as_slice(),
            "the maintained result matches a fresh evaluation"
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "the row was reached by the delta-join, not a recompute"
        );
        assert_eq!(subscription.maintenances(), 1);
        Ok(())
    }

    /// The same two facts retracted together through the session
    /// overlay, as tombstones over the committed badges: the state
    /// before the change is the pinned revision under the overlay
    /// rewound to the pinned sequence, where both badges still hold.
    #[dialog_common::test]
    async fn it_retracts_a_row_when_two_supporting_facts_go_together_in_the_overlay()
    -> anyhow::Result<()> {
        use concepts::{Badge, Manager, Mentor, Mentored, Name};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let dave = Entity::new()?;
        let bob = Entity::new()?;

        branch
            .transaction()
            .assert(Badge::of(alice.clone()).is("A-1"))
            .assert(Badge::of(dave.clone()).is("D-4"))
            .assert(Name::of(bob.clone()).is("Bob"))
            .assert(Manager::of(bob.clone()).is(alice.clone()))
            .assert(Mentor::of(bob.clone()).is(dave.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let row = Mentored {
            this: bob.clone(),
            name: Name("Bob".into()),
            manager: Manager(alice.clone()),
            mentor: Mentor(dave.clone()),
        };
        let mut subscription = branch.subscribe(Query::<Mentored>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(initial.asserted, vec![row.clone()]);

        // Both badges go in one instant of the session overlay.
        let mut changes = Changes::new();
        changes.retract(Badge::of(alice.clone()).is("A-1"));
        changes.retract(Badge::of(dave.clone()).is("D-4"));
        branch.overlay().apply(changes)?;

        let fresh: Vec<Mentored> = branch
            .query()
            .select(Query::<Mentored>::default())
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(fresh.is_empty(), "a fresh evaluation has no rows");

        let delta = subscription.poll(&operator).await?.expect("co-retraction");
        assert_eq!(delta.retracted, vec![row.clone()]);
        assert_eq!(subscription.results(), fresh.as_slice());
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 1);

        // Both come back in one instant: the row returns, and the
        // state before that change is the overlay as the last poll
        // left it, with both badges hidden.
        let mut changes = Changes::new();
        changes.assert(Badge::of(alice.clone()).is("A-1"));
        changes.assert(Badge::of(dave.clone()).is("D-4"));
        branch.overlay().apply(changes)?;

        let delta = subscription.poll(&operator).await?.expect("co-assertion");
        assert_eq!(delta.asserted, vec![row]);
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 2);
        Ok(())
    }

    /// `overlay` as a poll that found it as it stands now reads it back at
    /// `sequence`.
    fn rewound_to(overlay: &crate::Ephemeral, sequence: u64) -> Option<crate::Ephemeral> {
        super::Fixed::of(overlay).rewound(sequence)
    }

    /// Rewinding a session overlay to an earlier sequence undoes what
    /// its instants since then changed: facts they added are gone and
    /// facts they removed are back. The overlay itself is left as it
    /// is.
    #[dialog_common::test]
    fn it_rewinds_an_overlay_to_a_pinned_sequence() -> anyhow::Result<()> {
        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let overlay = Ephemeral::new();
        overlay
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )?
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;
        let pinned = overlay.revision().sequence;

        // Three instants: a second name beside alice's, a new entity,
        // a removal.
        overlay.assert(
            the!("person/name")
                .of(alice.clone())
                .is("Alicia".to_string()),
        )?;
        let carol = Entity::new()?;
        overlay.assert(
            the!("person/name")
                .of(carol.clone())
                .is("Carol".to_string()),
        )?;
        overlay.retract(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;

        let names = |line: &Ephemeral| -> anyhow::Result<Vec<(String, Value)>> {
            let selector =
                Selector::new().the(CorpusRelation::try_from("person/name".to_string())?);
            let mut names: Vec<(String, Value)> = line
                .scan(&selector)
                .into_iter()
                .map(|fact| (fact.of.to_string(), fact.is))
                .collect();
            names.sort_by(|left, right| left.0.cmp(&right.0));
            Ok(names)
        };
        let named = |who: &Entity, name: &str| (who.to_string(), Value::String(name.to_string()));
        let rewound = rewound_to(&overlay, pinned).expect("the ring reaches the pin");
        let mut expected = vec![named(&alice, "Alice"), named(&bob, "Bob")];
        expected.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(
            names(&rewound)?,
            expected,
            "the rewound line reads as it did"
        );
        let mut now = vec![
            named(&alice, "Alice"),
            named(&alice, "Alicia"),
            named(&carol, "Carol"),
        ];
        now.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(names(&overlay)?, now, "the overlay is left as it is");

        assert!(
            rewound_to(&overlay, overlay.revision().sequence)
                .is_some_and(|same| same.revision() == overlay.revision()),
            "an up-to-date pin rewinds to the line itself"
        );
        Ok(())
    }

    /// Rewinding undoes a tombstone the way it was laid: a committed
    /// fact the overlay hid since the pin is readable again beneath
    /// the rewound line, not stored in it, so it stands at its own
    /// edition; and a tombstone the overlay lifted since the pin is
    /// laid again. The rewound line's export is the pinned line's.
    #[dialog_common::test]
    fn it_rewinds_tombstones_as_they_were_laid() -> anyhow::Result<()> {
        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let committed =
            |who: &Entity, name: &str| the!("person/name").of(who.clone()).is(name.to_string());
        let overlay = Ephemeral::new();
        // Bob's committed name is hidden at the pin; alice's is not.
        overlay.retract(committed(&bob, "Bob"))?;
        let pinned = overlay.export();
        let sequence = overlay.revision().sequence;

        overlay.retract(committed(&alice, "Alice"))?;
        overlay.assert(committed(&bob, "Bob"))?;
        // A fact hidden and shown again in one instant stands as it did.
        let mut churn = Changes::new();
        churn.retract(committed(&alice, "Alice"));
        churn.assert(committed(&alice, "Alice"));
        overlay.apply(churn)?;

        let rewound = rewound_to(&overlay, sequence).expect("the ring reaches the pin");
        assert_eq!(
            rewound.export(),
            pinned,
            "the rewound line is the pinned line"
        );
        Ok(())
    }

    /// A fact asserted over its own tombstone is stored and hidden at
    /// once. Rewinding past an instant that moved such a fact gets
    /// both back: a commit that takes the stored copy out leaves the
    /// tombstone, which must not be mistaken for the tombstone having
    /// been laid; and clearing the line lists the fact as removed and
    /// un-hidden at once, which must not be mistaken for no move.
    #[dialog_common::test]
    fn it_rewinds_a_fact_stored_over_its_own_tombstone() -> anyhow::Result<()> {
        let alice = Entity::new()?;
        let committed = the!("person/name")
            .of(alice.clone())
            .is("Alice".to_string());
        let overlay = Ephemeral::new();
        overlay
            .retract(committed.clone())?
            .assert(committed.clone())?;
        let pinned = overlay.export();
        let sequence = overlay.revision().sequence;

        // The stored copy goes, as a commit retracting the fact takes
        // it out; the tombstone stays.
        overlay.retract(committed.clone())?;
        let rewound = rewound_to(&overlay, sequence).expect("the ring reaches the pin");
        assert_eq!(
            rewound.export(),
            pinned,
            "the stored copy is back, the tombstone kept"
        );

        // Back to both, then everything goes at once.
        overlay.assert(committed)?;
        let sequence = overlay.revision().sequence;
        overlay.clear();
        assert!(overlay.export().is_empty(), "the line is clear");
        let rewound = rewound_to(&overlay, sequence).expect("the ring reaches the pin");
        assert_eq!(
            rewound.export(),
            pinned,
            "both the copy and the tombstone are back"
        );
        Ok(())
    }

    /// A concept subscription first polled before the branch's first
    /// commit has no revision to read the state before a change from.
    /// A poll whose changes all join against the branch as it is
    /// still maintains; one that needs the state before, here a
    /// retraction through the session overlay, recomputes instead,
    /// with the same result. Once the branch has a revision, the same
    /// retraction maintains, under the overlay rewound to the pin.
    #[dialog_common::test]
    async fn it_recomputes_when_a_join_needs_the_state_before_an_unborn_branch()
    -> anyhow::Result<()> {
        use concepts::{Badge, Manager, Name, Report};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut subscription = branch.subscribe(Query::<Report>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert!(initial.asserted.is_empty(), "an unborn branch has no rows");
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (1, 0)
        );

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let row = Report {
            this: bob.clone(),
            name: Name("Bob".into()),
            manager: Manager(alice.clone()),
        };
        let mut arrival = Changes::new();
        arrival.assert(Badge::of(alice.clone()).is("A-1"));
        arrival.assert(Name::of(bob.clone()).is("Bob"));
        arrival.assert(Manager::of(bob.clone()).is(alice.clone()));
        branch.overlay().apply(arrival)?;
        let delta = subscription.poll(&operator).await?.expect("arrival");
        assert_eq!(delta.asserted, vec![row.clone()]);
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (1, 1),
            "facts arriving join against the branch as it is: maintained"
        );

        branch
            .overlay()
            .retract(Badge::of(alice.clone()).is("A-1"))?;
        let delta = subscription.poll(&operator).await?.expect("retraction");
        assert_eq!(delta.retracted, vec![row.clone()]);
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (2, 1),
            "a retraction needs the state before, and an unborn branch has none to view"
        );

        // A first commit gives the branch a revision to view.
        let carol = Entity::new()?;
        branch
            .transaction()
            .assert(Name::of(carol.clone()).is("Carol"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // Carol's name may fall outside the cover; what matters is the
        // pin the poll leaves.
        subscription.poll(&operator).await?;
        let (recomputes, maintenances) = (subscription.recomputes(), subscription.maintenances());
        branch
            .overlay()
            .assert(Badge::of(alice.clone()).is("A-1"))?;
        let delta = subscription.poll(&operator).await?.expect("badge back");
        assert_eq!(delta.asserted, vec![row.clone()]);
        branch
            .overlay()
            .retract(Badge::of(alice.clone()).is("A-1"))?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("badge gone again");
        assert_eq!(delta.retracted, vec![row]);
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (recomputes, maintenances + 2),
            "pinned to a revision, the retraction maintains under the rewound overlay"
        );
        Ok(())
    }

    /// A choice between relations over however many candidates: twenty
    /// contacts have a phone, seven of them an email as well, and the
    /// handle is the email where there is one and the phone otherwise.
    /// Two rules say so, the second reading the phone `unless` an email
    /// is there.
    #[dialog_common::test]
    async fn it_ranks_many_candidates_by_relation() -> anyhow::Result<()> {
        use concepts::{Email, Phone};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut transaction = branch.transaction();
        for rule in handle_rules() {
            transaction = with_rule(transaction, &rule);
        }
        let mut expected: Vec<(Entity, String)> = Vec::new();
        for index in 0..20 {
            let contact: Entity = format!("id:contact-{index}").parse()?;
            transaction =
                transaction.assert(Phone::of(contact.clone()).is(format!("555-{index:04}")));
            if index % 3 == 0 {
                transaction =
                    transaction.assert(Email::of(contact.clone()).is(format!("c{index}@mail")));
                expected.push((contact, format!("c{index}@mail")));
            } else {
                expected.push((contact, format!("555-{index:04}")));
            }
        }
        transaction.commit().publish().perform(&operator).await?;

        let rows: Vec<dialog_query::ConceptConclusion> = branch
            .select(handle_query())
            .perform(&operator)
            .try_vec()
            .await?;
        let mut found = handles(&rows);
        found.sort();
        expected.sort();
        assert_eq!(
            found, expected,
            "the seven with an email read it, the rest their phone"
        );
        Ok(())
    }

    /// `contact/handle(c) := e :- comm/email(c) = e` and
    /// `contact/handle(c) := p :- comm/phone(c) = p, unless
    /// comm/email(c)`: the email, else the phone.
    fn handle_rules() -> Vec<dialog_query::DeductiveRule> {
        use dialog_query::rule::DeductiveRuleDescriptor;
        let handle = serde_json::json!({ "with": {
            "handle": { "the": "contact/handle", "as": "text:" }
        }});
        let read = |the: &str, binds: Option<&str>| {
            let mut field = serde_json::json!({ "this": { "?": { "name": "this" } } });
            if let Some(name) = binds {
                field["value"] = serde_json::json!({ "?": { "name": name } });
            }
            serde_json::json!({
                "assert": { "with": { "value": { "the": the, "as": "text:" } } },
                "where": field
            })
        };
        let rule = |json: serde_json::Value| -> dialog_query::DeductiveRule {
            let descriptor: DeductiveRuleDescriptor =
                serde_json::from_value(json).expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        };
        vec![
            rule(serde_json::json!({
                "deduce": handle,
                "when": [read("comm/email", Some("handle"))]
            })),
            rule(serde_json::json!({
                "deduce": handle,
                "when": [read("comm/phone", Some("handle"))],
                "unless": [read("comm/email", None)]
            })),
        ]
    }

    /// `contact/handle`: the email, else the phone.
    fn handle_query() -> ConceptQuery {
        concept_query(
            serde_json::json!({ "with": {
                "handle": { "the": "contact/handle", "as": "text:" }
            }}),
            &["handle"],
        )
    }

    /// Project handle rows to comparable `(contact, handle)` pairs.
    fn handles(rows: &[dialog_query::ConceptConclusion]) -> Vec<(Entity, String)> {
        rows.iter()
            .map(|row| {
                (
                    row.entity().clone(),
                    row.get::<String>("handle").expect("a handle"),
                )
            })
            .collect()
    }

    /// A choice between relations flips as its better relation fills
    /// in: Bob's handle is his phone until his email arrives, and then
    /// it is the email, the phone row retracted and the email row asserted
    /// in one delta. The flip is maintained for the touched entity,
    /// not recomputed.
    #[dialog_common::test]
    async fn it_maintains_a_choice_flip() -> anyhow::Result<()> {
        use concepts::{Email, Phone};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let bob = Entity::new()?;
        let mut transaction = branch.transaction();
        for rule in handle_rules() {
            transaction = with_rule(transaction, &rule);
        }
        transaction
            .assert(Phone::of(bob.clone()).is("555-0100"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(handle_query());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            handles(&initial.asserted),
            vec![(bob.clone(), "555-0100".to_string())],
            "the phone is the handle while there is no email"
        );
        assert_eq!(subscription.recomputes(), 1);

        // An email for bob outranks his phone: the phone row retracts
        // and the email row asserts.
        branch
            .transaction()
            .assert(Email::of(bob.clone()).is("bob@mail"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("the choice flips");
        assert_eq!(
            handles(&delta.asserted),
            vec![(bob.clone(), "bob@mail".to_string())]
        );
        assert_eq!(
            handles(&delta.retracted),
            vec![(bob.clone(), "555-0100".to_string())]
        );
        assert_eq!(subscription.recomputes(), 1, "the flip was maintained");
        assert_eq!(subscription.maintenances(), 1);
        Ok(())
    }

    /// A row lost under a recursion that reads a concept under `unless`
    /// costs no more than asking anew: a title goes from the end of a
    /// chain, or a document of its middle is hidden, and the poll reads no
    /// more rows than a new subscription does.
    #[dialog_common::test]
    async fn it_reads_no_more_for_a_loss_under_an_absent_concept_than_anew() -> anyhow::Result<()> {
        use dialog_query::rule::DeductiveRuleDescriptor;
        const LINKS: usize = 24;
        let field = |the: &str, kind: &str| {
            serde_json::json!({ "with": {
                "value": { "the": the, "as": kind, "cardinality": "many" }
            }})
        };
        let read = |the: &str, kind: &str, this: &str, value: serde_json::Value| {
            serde_json::json!({
                "assert": field(the, kind),
                "where": { "this": { "?": { "name": this } }, "value": value }
            })
        };
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let reach = field("reach/title", "text:");
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        for rule in [
            serde_json::json!({
                "deduce": reach,
                "when": [read("doc/title", "text:", "this", var("value"))],
                "unless": [read("doc/hidden", "text:", "this", serde_json::json!({ "?": {} }))]
            }),
            serde_json::json!({
                "deduce": reach,
                "when": [
                    read("doc/next", "entity:", "this", var("to")),
                    read("reach/title", "text:", "to", var("value"))
                ]
            }),
        ] {
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
            transaction = with_rule(transaction, &descriptor.compile()?);
        }
        let documents = (0..LINKS)
            .map(|at| format!("doc:{at:03}").parse())
            .collect::<Result<Vec<Entity>, _>>()?;
        for pair in documents.windows(2) {
            transaction =
                transaction.assert(the!("doc/next").of(pair[0].clone()).is(pair[1].clone()));
        }
        for (at, document) in documents.iter().enumerate() {
            let title = format!("title {at}");
            transaction = transaction.assert(the!("doc/title").of(document.clone()).is(title));
        }
        transaction.commit().publish().perform(&operator).await?;

        let query = || concept_query(field("reach/title", "text:"), &["value"]);
        let mut kept = branch.subscribe(query()).counting();
        let initial = kept.poll(&operator).await?.expect("initial");
        assert_eq!(initial.asserted.len(), LINKS * (LINKS + 1) / 2);

        let last = documents[LINKS - 1].clone();
        let title = the!("doc/title")
            .of(last)
            .is(format!("title {}", LINKS - 1));
        let middle = documents[LINKS / 2].clone();
        let hidden = the!("doc/hidden").of(middle).is("yes".to_string());
        for lost in [LINKS, LINKS / 2 + 1] {
            let transaction = branch.transaction();
            let transaction = match lost {
                LINKS => transaction.retract(title.clone()),
                _ => transaction.assert(hidden.clone()),
            };
            transaction.commit().publish().perform(&operator).await?;
            let before = kept.rows_read().expect("it counts");
            let delta = kept.poll(&operator).await?.expect("rows are lost");
            let read = kept.rows_read().expect("it counts") - before;
            assert_eq!((delta.asserted.len(), delta.retracted.len()), (0, lost));
            let mut anew = branch.subscribe(query()).counting();
            anew.poll(&operator).await?;
            let anew = anew.rows_read().expect("it counts");
            assert!(read <= anew, "the poll read {read} rows, anew {anew}");
        }
        Ok(())
    }

    /// Piece 3, dynamic demand: a subscription over a recursive
    /// concept keeps answering as its demand cone grows with the
    /// data — each edge extending the chain re-triggers and derives
    /// exactly the new closure pairs. (Recursive closures re-derive
    /// via the fixpoint; incremental fixpoint continuation is a
    /// recorded follow-up.)
    #[dialog_common::test]
    async fn it_grows_the_demand_cone_with_recursive_rules() -> anyhow::Result<()> {
        use concepts::{Ancestor, HasAncestor, HasParent, Parent};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let ancestor = HasAncestor::descriptor().clone();
        let parent = HasParent::descriptor().clone();

        let base = concept_rule(
            &ancestor,
            vec![concept_premise(
                &parent,
                &[("this", "this"), ("parent", "ancestor")],
            )],
        );
        let step = concept_rule(
            &ancestor,
            vec![
                concept_premise(&parent, &[("this", "this"), ("parent", "p")]),
                concept_premise(&ancestor, &[("this", "p"), ("ancestor", "ancestor")]),
            ],
        );

        let a = Entity::new()?;
        let b = Entity::new()?;
        let c = Entity::new()?;
        let d = Entity::new()?;
        let transaction = branch
            .transaction()
            .assert(Parent::of(b.clone()).is(a.clone()));
        with_rule(with_rule(transaction, &base), &step)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(Query::<HasAncestor>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            initial.asserted,
            vec![HasAncestor {
                this: b.clone(),
                ancestor: Ancestor(a.clone()),
            }]
        );

        // Extend the chain: the closure grows by two pairs.
        branch
            .transaction()
            .assert(Parent::of(c.clone()).is(b.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(subscription.recomputes(), 1);
        let delta = subscription.poll(&operator).await?.expect("cone grows");
        assert_eq!(
            subscription.recomputes(),
            1,
            "the closure extended via fixpoint continuation, not a re-fixpoint"
        );
        assert_eq!(subscription.maintenances(), 1);
        let mut asserted = delta.asserted.clone();
        asserted.sort_by_key(|row| format!("{row:?}"));
        let mut expected = vec![
            HasAncestor {
                this: c.clone(),
                ancestor: Ancestor(b.clone()),
            },
            HasAncestor {
                this: c.clone(),
                ancestor: Ancestor(a.clone()),
            },
        ];
        expected.sort_by_key(|row| format!("{row:?}"));
        assert_eq!(asserted, expected);
        assert!(delta.retracted.is_empty());

        // And again: the frontier extended by the previous poll is
        // itself demanded, so the next extension re-triggers too.
        branch
            .transaction()
            .assert(Parent::of(d.clone()).is(c.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("cone grows again");
        assert_eq!(delta.asserted.len(), 3, "(d,c), (d,b), (d,a)");
        assert!(delta.retracted.is_empty());
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 2);

        // A deletion shrinks the closure: DRed over the retained
        // table — over-delete forward from the removed edge,
        // re-derive survivors — retracting exactly what was
        // derivable through it, still without a recompute.
        branch
            .transaction()
            .retract(Parent::of(c.clone()).is(b.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("cone shrinks");
        assert!(delta.asserted.is_empty());
        assert_eq!(
            delta.retracted.len(),
            4,
            "everything derived through the removed edge goes: \
             (c,b), (c,a), (d,b), (d,a); (d,c) survives"
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "the deletion was retracted via DRed, not a rebuild"
        );
        assert_eq!(subscription.maintenances(), 3);

        // And the retracted table continues extending afterwards.
        let e = Entity::new()?;
        branch
            .transaction()
            .assert(Parent::of(e.clone()).is(d.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("extends again");
        let mut asserted = delta.asserted.clone();
        asserted.sort_by_key(|row| format!("{row:?}"));
        let mut expected = vec![
            HasAncestor {
                this: e.clone(),
                ancestor: Ancestor(d.clone()),
            },
            HasAncestor {
                this: e.clone(),
                ancestor: Ancestor(c.clone()),
            },
        ];
        expected.sort_by_key(|row| format!("{row:?}"));
        assert_eq!(
            asserted, expected,
            "e's ancestors follow the surviving chain"
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "never recomputed after the first poll"
        );
        assert_eq!(subscription.maintenances(), 4);
        Ok(())
    }

    /// Deep nesting: a badge change three derivation layers away
    /// (badge -> BadgeHolder -> Report -> Chief) propagates through
    /// the bottom-up affected discovery and maintains without a
    /// recompute.
    #[dialog_common::test]
    async fn it_maintains_deeply_nested_conformance() -> anyhow::Result<()> {
        use concepts::{Badge, Chief, Deputy, Manager, Name, Title};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let carol = Entity::new()?; // manager, unbadged (yet)
        let mallory = Entity::new()?; // reports to carol
        let frank = Entity::new()?; // chief whose deputy is mallory

        branch
            .transaction()
            .assert(Name::of(mallory.clone()).is("Mallory"))
            .assert(Manager::of(mallory.clone()).is(carol.clone()))
            .assert(Title::of(frank.clone()).is("Frank"))
            .assert(Deputy::of(frank.clone()).is(mallory.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(Query::<Chief>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert!(
            initial.asserted.is_empty(),
            "mallory is not a valid report while carol is unbadged"
        );

        // Badge carol: mallory becomes a Report, so frank becomes a
        // Chief — two layers above the changed fact's subject.
        branch
            .transaction()
            .assert(Badge::of(carol.clone()).is("C-3"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("deeply nested effect");
        assert_eq!(
            delta.asserted,
            vec![Chief {
                this: frank.clone(),
                title: Title("Frank".into()),
                deputy: Deputy(mallory.clone()),
            }]
        );
        assert_eq!(
            subscription.recomputes(),
            1,
            "discovered through two conformance layers, not recomputed"
        );
        assert_eq!(subscription.maintenances(), 1);

        // And back out again.
        branch
            .transaction()
            .retract(Badge::of(carol.clone()).is("C-3"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("retraction");
        assert_eq!(delta.retracted.len(), 1);
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 2);
        Ok(())
    }

    /// `payroll/salary(dept) := salary` for every member of the
    /// department: the relation a query elects over, one candidate per
    /// distinct salary.
    fn dept_salary_rule() -> dialog_query::DeductiveRule {
        use concepts::Staffed;
        concept_rule(
            &dept_salary(),
            vec![concept_premise(
                Staffed::descriptor(),
                &[("this", "employee"), ("dept", "this"), ("salary", "salary")],
            )],
        )
    }

    /// The relation `dept_salary_rule` derives into, read as the set.
    fn dept_salary() -> ConceptDescriptor {
        serde_json::from_value(serde_json::json!({ "with": {
            "salary": { "the": "payroll/salary", "as": "natural:", "cardinality": "many" }
        }}))
        .expect("descriptor parses")
    }

    /// `payroll/salary` read under cardinality one: a department's
    /// newest salary.
    fn dept_top() -> ConceptQuery {
        concept_query(
            serde_json::json!({ "with": {
                "top": { "the": "payroll/salary", "as": "natural:" }
            }}),
            &["top"],
        )
    }

    /// A concept query over `descriptor`, `this` and each named field
    /// bound to a variable of its own name.
    fn concept_query(descriptor: serde_json::Value, fields: &[&str]) -> ConceptQuery {
        let predicate: ConceptDescriptor =
            serde_json::from_value(descriptor).expect("descriptor parses");
        let mut terms = dialog_query::Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        for field in fields {
            terms.insert((*field).to_string(), Term::<Any>::var(*field));
        }
        ConceptQuery { predicate, terms }
    }

    /// Project elected rows to comparable `(department, top)` pairs.
    fn tops(rows: &[dialog_query::ConceptConclusion]) -> Vec<(Entity, u64)> {
        let mut pairs: Vec<(Entity, u64)> = rows
            .iter()
            .map(|row| {
                (
                    row.entity().clone(),
                    row.get::<u64>("top").expect("a top salary"),
                )
            })
            .collect();
        pairs.sort();
        pairs
    }

    /// Election lifecycle, assertion side: asserting a candidate that
    /// wins retracts the group's old elected row and asserts the new
    /// one; a fact for a fresh group asserts a new row. The election is
    /// the subscription's read, not a rule's: the rule derives one
    /// candidate per member, and the cardinality-one read takes the
    /// newest. It is per group, the row's entity, so the group is
    /// maintained like any other head: its candidates re-derived and the
    /// election taken again.
    #[dialog_common::test]
    async fn it_updates_an_electing_subscription_on_asserts() -> anyhow::Result<()> {
        use concepts::{Dept, Salary, Staffed};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let dept_a: Entity = "id:dept-a".parse()?;
        let dept_b: Entity = "id:dept-b".parse()?;
        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let carol = Entity::new()?;

        with_rule(branch.transaction(), &dept_salary_rule())
            .assert(Staffed {
                this: alice.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(100),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(dept_top());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(tops(&initial.asserted), vec![(dept_a.clone(), 100)]);
        assert!(initial.retracted.is_empty());
        assert_eq!(subscription.recomputes(), 1);

        // A second, newer candidate: the old elected row is retracted
        // and the new one asserted in the same delta.
        branch
            .transaction()
            .assert(Staffed {
                this: bob.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(150),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("covered write");
        assert_eq!(tops(&delta.retracted), vec![(dept_a.clone(), 100)]);
        assert_eq!(tops(&delta.asserted), vec![(dept_a.clone(), 150)]);
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (1, 1),
            "the elected delta comes from re-deriving the group, not a recompute"
        );

        // A fresh group appears without touching the existing one.
        branch
            .transaction()
            .assert(Staffed {
                this: carol.clone(),
                dept: Dept(dept_b.clone()),
                salary: Salary(70),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("new group");
        assert_eq!(tops(&delta.asserted), vec![(dept_b.clone(), 70)]);
        assert!(delta.retracted.is_empty(), "dept-a's row is unchanged");
        assert!(
            tops(subscription.results()).contains(&(dept_a.clone(), 150)),
            "the retained result still carries dept-a's row"
        );
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (1, 2)
        );
        Ok(())
    }

    /// Election lifecycle, retraction side: retracting the elected
    /// candidate hands the group's row to the runner-up; retracting a
    /// group's last candidate makes the group's row disappear from the
    /// subscription, since an election over no candidates is no row.
    #[dialog_common::test]
    async fn it_updates_an_electing_subscription_on_retractions() -> anyhow::Result<()> {
        use concepts::{Dept, Salary, Staffed};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let dept_a: Entity = "id:dept-a".parse()?;
        let dept_b: Entity = "id:dept-b".parse()?;
        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let carol = Entity::new()?;

        let bob_row = Staffed {
            this: bob.clone(),
            dept: Dept(dept_a.clone()),
            salary: Salary(150),
        };
        let carol_row = Staffed {
            this: carol.clone(),
            dept: Dept(dept_b.clone()),
            salary: Salary(70),
        };
        with_rule(branch.transaction(), &dept_salary_rule())
            .assert(Staffed {
                this: alice.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(100),
            })
            .assert(carol_row.clone())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // Bob joins later, so his is the newest candidate of dept-a.
        branch
            .transaction()
            .assert(bob_row.clone())
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(dept_top());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            tops(&initial.asserted),
            vec![(dept_a.clone(), 150), (dept_b.clone(), 70)]
        );

        // Retracting the winner hands the row to the runner-up.
        branch
            .transaction()
            .retract(bob_row)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("contributor gone");
        assert_eq!(tops(&delta.retracted), vec![(dept_a.clone(), 150)]);
        assert_eq!(tops(&delta.asserted), vec![(dept_a.clone(), 100)]);

        // Retracting the group's last candidate removes the group's
        // row entirely: no empty groups.
        branch
            .transaction()
            .retract(carol_row)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("group emptied");
        assert_eq!(tops(&delta.retracted), vec![(dept_b.clone(), 70)]);
        assert!(delta.asserted.is_empty(), "an empty group yields no row");
        assert_eq!(tops(subscription.results()), vec![(dept_a.clone(), 100)]);
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (1, 2),
            "each group is re-derived, the emptied one to no row"
        );
        Ok(())
    }

    /// A head-dependent subscription — one that reads the
    /// overlay-injected `BranchRevision` metadata — re-fires on every
    /// commit. Those facts never live in the tree, so the demand-cover
    /// diff can never register that they changed: without
    /// [`Demand::depends_on_head`] routing the poll straight to
    /// re-evaluation, this subscription would silently pin the stale
    /// revision forever (the gap documented in
    /// `notes/tree-relations.md`).
    #[dialog_common::test]
    async fn it_refires_head_dependent_subscriptions_on_commit() -> anyhow::Result<()> {
        use crate::schema;
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(Entity::new()?)
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let replica = schema::Replica::new(profile.did(), branch.of().clone());
        let branch_concept = schema::Branch::new(&replica, "main");
        let mut subscription = branch.subscribe(Query::<schema::BranchRevision> {
            this: branch_concept.this.clone().into(),
            tree: Term::var("tree"),
            edition: Term::var("edition"),
            revision: Term::var("revision"),
        });

        let initial = subscription
            .poll(&operator)
            .await?
            .expect("first poll evaluates");
        assert_eq!(initial.asserted.len(), 1, "one revision row");
        let first_tree = initial.asserted[0].tree.clone();
        assert!(
            subscription.demand().depends_on_head(),
            "reading BranchRevision marks the demand head-dependent"
        );

        // The commit's fact writes are irrelevant to the query; only
        // the overlay-injected revision metadata moves.
        branch
            .transaction()
            .assert(the!("person/name").of(Entity::new()?).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let delta = subscription
            .poll(&operator)
            .await?
            .expect("a head-dependent subscription re-fires on commit");
        assert_eq!(delta.asserted.len(), 1, "the new revision row arrives");
        assert_ne!(
            delta.asserted[0].tree, first_tree,
            "the tree binding moved to the new root"
        );
        assert_eq!(delta.retracted.len(), 1, "the old revision row retracts");
        Ok(())
    }

    /// Optional elections across polls: a department's newest bonus is
    /// absent while no member has a bonus, present once the first
    /// arrives, and absent again when it is retracted. The member
    /// read, over a relation every member contributes to, keeps the
    /// department's row throughout.
    #[dialog_common::test]
    async fn it_transitions_an_optional_election_between_present_and_absent() -> anyhow::Result<()>
    {
        use concepts::{Bonus, Dept};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let dept_a: Entity = "id:dept-a".parse()?;
        let alice = Entity::new()?;

        // payroll/member(dept) := employee, for every employee;
        // payroll/bonus(dept) := bonus, for every employee with one.
        let staffed: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "dept": { "the": "staff/dept", "as": "entity:" }
        }}))?;
        let bonused: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "dept": { "the": "staff/dept", "as": "entity:" },
            "bonus": { "the": "staff/bonus", "as": "natural:" }
        }}))?;
        let members: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "member": { "the": "payroll/member", "as": "entity:", "cardinality": "many" }
        }}))?;
        let bonuses: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
            "bonus": { "the": "payroll/bonus", "as": "natural:", "cardinality": "many" }
        }}))?;
        let member_rule = concept_rule(
            &members,
            vec![concept_premise(
                &staffed,
                &[("this", "member"), ("dept", "this")],
            )],
        );
        let bonus_rule = concept_rule(
            &bonuses,
            vec![concept_premise(
                &bonused,
                &[("this", "employee"), ("dept", "this"), ("bonus", "bonus")],
            )],
        );
        let transaction = with_rule(branch.transaction(), &member_rule);
        with_rule(transaction, &bonus_rule)
            .assert(Dept::of(alice.clone()).is(dept_a.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let stats = concept_query(
            serde_json::json!({ "with": {
                "member": { "the": "payroll/member", "as": "entity:", "cardinality": "many" },
                "top": {
                    "the": "payroll/bonus", "as": "natural:",
                    "optional": true
                }
            }}),
            &["member", "top"],
        );
        let stats_of =
            |rows: &[dialog_query::ConceptConclusion]| -> Vec<(Entity, Entity, Option<u64>)> {
                rows.iter()
                    .map(|row| {
                        (
                            row.entity().clone(),
                            row.get::<Entity>("member").expect("a member"),
                            row.get::<u64>("top").ok(),
                        )
                    })
                    .collect()
            };

        let mut subscription = branch.subscribe(stats);
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            stats_of(&initial.asserted),
            vec![(dept_a.clone(), alice.clone(), None)],
            "a department with no bonus has a row, its optional election absent"
        );

        // The first bonus flips `top` to Present.
        branch
            .transaction()
            .assert(Bonus::of(alice.clone()).is(25u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("bonus arrived");
        assert_eq!(
            stats_of(&delta.retracted),
            vec![(dept_a.clone(), alice.clone(), None)]
        );
        assert_eq!(
            stats_of(&delta.asserted),
            vec![(dept_a.clone(), alice.clone(), Some(25))]
        );

        // Retracting it flips back to Absent.
        branch
            .transaction()
            .retract(Bonus::of(alice.clone()).is(25u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("bonus retracted");
        assert_eq!(
            stats_of(&delta.asserted),
            vec![(dept_a.clone(), alice.clone(), None)]
        );
        assert_eq!(delta.retracted.len(), 1);
        Ok(())
    }

    /// Composition depth 2 under subscriptions: a deductive rule reads
    /// a cardinality-one attribute over a derived relation, so a consumer
    /// concept projects the department's newest salary, and a standing query over
    /// the consumer updates when the base facts change, through both
    /// the election and the projection.
    #[dialog_common::test]
    async fn it_updates_depth_two_consumer_subscriptions() -> anyhow::Result<()> {
        use concepts::{Dept, DeptReport, ReportTotal, Salary, Staffed};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let dept_a: Entity = "id:dept-a".parse()?;
        let alice = Entity::new()?;
        let bob = Entity::new()?;

        // The rule derives the members' salaries; the consumer reads
        // their maximum and projects it.
        let consumer = concept_rule(
            DeptReport::descriptor(),
            vec![concept_premise(
                &dept_top().predicate,
                &[("this", "this"), ("top", "total")],
            )],
        );
        let tx = with_rule(branch.transaction(), &dept_salary_rule());
        with_rule(tx, &consumer)
            .assert(Staffed {
                this: alice.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(100),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(Query::<DeptReport>::default());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            initial.asserted,
            vec![DeptReport {
                this: dept_a.clone(),
                total: ReportTotal(100),
            }]
        );

        // A base-fact change two steps below the subscribed concept
        // propagates to the consumer's rows.
        branch
            .transaction()
            .assert(Staffed {
                this: bob.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(150),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("base change");
        assert_eq!(
            delta.retracted,
            vec![DeptReport {
                this: dept_a.clone(),
                total: ReportTotal(100),
            }]
        );
        assert_eq!(
            delta.asserted,
            vec![DeptReport {
                this: dept_a.clone(),
                total: ReportTotal(150),
            }]
        );
        Ok(())
    }

    /// A subscription electing over a recursive relation stays correct
    /// through change in both directions. A child department inherits
    /// its parent's salaries through a step rule reading the relation
    /// it derives into, so the component yields each department's
    /// candidate set and the subscription's cardinality-one read chooses
    /// the newest at the exit:
    /// a new winner replaces both departments' elected rows, and
    /// retracting it hands both back to the runner-up.
    #[dialog_common::test]
    async fn it_elects_over_a_recursive_relation_at_its_exit() -> anyhow::Result<()> {
        use concepts::{Dept, HasParent, Parent, Salary, Staffed};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let dept_a: Entity = "id:dept-a".parse()?;
        let dept_b: Entity = "id:dept-b".parse()?;
        let alice = Entity::new()?;
        let bob = Entity::new()?;

        // Step rule closing the recursive component: a child
        // department inherits its parent's salaries.
        let step = concept_rule(
            &dept_salary(),
            vec![
                concept_premise(
                    HasParent::descriptor(),
                    &[("this", "this"), ("parent", "p")],
                ),
                concept_premise(&dept_salary(), &[("this", "p"), ("salary", "salary")]),
            ],
        );

        let transaction = branch
            .transaction()
            .assert(Staffed {
                this: alice.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(100),
            })
            .assert(Parent::of(dept_b.clone()).is(dept_a.clone()));
        with_rule(with_rule(transaction, &dept_salary_rule()), &step)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(dept_top());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            tops(&initial.asserted),
            vec![(dept_a.clone(), 100), (dept_b.clone(), 100)],
            "the child inherits the parent's candidates and the exit elects among them"
        );
        assert_eq!(subscription.recomputes(), 1);

        // Growth: a higher candidate flows through the step and the
        // election.
        branch
            .transaction()
            .assert(Staffed {
                this: bob.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(150),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("growth");
        assert_eq!(
            tops(&delta.asserted),
            vec![(dept_a.clone(), 150), (dept_b.clone(), 150)]
        );
        assert_eq!(
            tops(&delta.retracted),
            vec![(dept_a.clone(), 100), (dept_b.clone(), 100)]
        );

        // Shrinkage: retracting the winner hands both rows back to
        // the runner-up.
        branch
            .transaction()
            .retract(Staffed {
                this: bob.clone(),
                dept: Dept(dept_a.clone()),
                salary: Salary(150),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("shrinkage");
        assert_eq!(
            tops(&delta.asserted),
            vec![(dept_a.clone(), 100), (dept_b.clone(), 100)]
        );
        assert_eq!(
            tops(&delta.retracted),
            vec![(dept_a.clone(), 150), (dept_b.clone(), 150)]
        );

        assert!(
            tops(subscription.results()).contains(&(dept_b.clone(), 100)),
            "the retained table carries the recursively derived row"
        );
        Ok(())
    }

    /// What a fresh one-shot read of `names_query` returns now, sorted:
    /// the result a maintained subscription must agree with.
    async fn fresh_names(
        branch: &crate::Branch,
        operator: &dialog_peer::Peer<VolatileSpace, dialog_peer::Session>,
    ) -> anyhow::Result<Vec<(Entity, String)>> {
        use dialog_query::query::Output as _;
        let claims: Vec<Claim> = branch
            .select(names_query())
            .perform(operator)
            .try_vec()
            .await?;
        let mut rows = names(&claims);
        rows.sort();
        Ok(rows)
    }

    /// The subscription's retained result, sorted.
    fn retained_names(subscription: &super::Subscription<AttributeQuery>) -> Vec<(Entity, String)> {
        let mut rows = names(subscription.results());
        rows.sort();
        rows
    }

    /// A session write inside the cover is maintained from the store's
    /// instants, per touched entity, with no recompute and no tree
    /// diff; one outside the cover advances the pin for free.
    #[dialog_common::test]
    async fn it_maintains_session_changes_incrementally() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");
        assert_eq!(subscription.recomputes(), 1);

        let bob = Entity::new()?;
        branch
            .overlay()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("a covered session write propagates");
        assert_eq!(
            names(&delta.asserted),
            vec![(bob.clone(), "Bob".to_string())]
        );
        assert_eq!(subscription.recomputes(), 1, "maintained, not recomputed");
        assert_eq!(subscription.maintenances(), 1);
        assert_eq!(
            retained_names(&subscription),
            fresh_names(&branch, &operator).await?
        );

        // Outside the cover: the pin advances silently.
        branch.overlay().assert(
            the!("misc/tag")
                .of(Entity::new()?)
                .is("unrelated".to_string()),
        )?;
        assert!(
            subscription.poll(&operator).await?.is_none(),
            "an uncovered session write is free"
        );
        assert_eq!(subscription.maintenances(), 1);
        assert_eq!(subscription.recomputes(), 1);

        // A session retract of a session fact: maintained the same way.
        branch
            .overlay()
            .retract(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("retract propagates");
        assert!(delta.asserted.is_empty());
        assert_eq!(names(&delta.retracted), vec![(bob, "Bob".to_string())]);
        assert_eq!(subscription.maintenances(), 2);
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(
            retained_names(&subscription),
            vec![(alice, "Alice".to_string())]
        );
        Ok(())
    }

    /// A pin the store's ring no longer reaches falls back to a full
    /// recompute and still lands on the right result.
    #[dialog_common::test]
    async fn it_recomputes_when_the_session_ring_is_exhausted() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");

        let bob = Entity::new()?;
        branch
            .overlay()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;
        // Push the ring past its capacity with unrelated instants.
        for index in 0..2048u32 {
            branch.overlay().assert(
                the!("misc/tag")
                    .of(Entity::new()?)
                    .is(format!("tag-{index}")),
            )?;
        }
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("the change is reported even though the ring lost it");
        assert_eq!(names(&delta.asserted), vec![(bob, "Bob".to_string())]);
        assert_eq!(subscription.recomputes(), 2, "fell back to a recompute");
        assert!(subscription.poll(&operator).await?.is_none());
        Ok(())
    }

    /// A cardinality-one replace in the session supersedes the prior
    /// session value: the maintained delta retracts the old row and
    /// asserts the new one, without a recompute.
    #[dialog_common::test]
    async fn it_maintains_a_session_replace() -> anyhow::Result<()> {
        use dialog_corpus::{Changes, Update as _};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let here = Entity::new()?;
        let status = |value: &str| {
            let mut changes = Changes::new();
            changes.associate(
                "person/name".parse().expect("attribute"),
                here.clone(),
                Value::String(value.into()),
                dialog_corpus::Cardinality::One,
            );
            changes
        };
        branch.overlay().assert(status("pending"))?;

        let mut subscription = branch.subscribe(names_query());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            names(&initial.asserted),
            vec![(here.clone(), "pending".to_string())]
        );

        branch.overlay().assert(status("settled"))?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("the replace propagates");
        assert_eq!(
            names(&delta.retracted),
            vec![(here.clone(), "pending".to_string())]
        );
        assert_eq!(
            names(&delta.asserted),
            vec![(here.clone(), "settled".to_string())]
        );
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 1);
        assert_eq!(
            retained_names(&subscription),
            fresh_names(&branch, &operator).await?
        );
        Ok(())
    }

    /// Clearing the overlay is one instant retracting every session
    /// fact and lifting every tombstone: maintained, not recomputed,
    /// and the tree fact a tombstone hid comes back.
    #[dialog_common::test]
    async fn it_maintains_a_session_clear() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let bob = Entity::new()?;
        branch
            .overlay()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?
            .retract(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )?;

        let mut subscription = branch.subscribe(names_query());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            names(&initial.asserted),
            vec![(bob.clone(), "Bob".to_string())]
        );

        branch.overlay().clear();
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("clear propagates");
        assert_eq!(names(&delta.retracted), vec![(bob, "Bob".to_string())]);
        assert_eq!(
            names(&delta.asserted),
            vec![(alice.clone(), "Alice".to_string())]
        );
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 1);
        assert_eq!(
            retained_names(&subscription),
            vec![(alice, "Alice".to_string())]
        );
        Ok(())
    }

    /// A commit and a session write landing between two polls are
    /// maintained together: the tree diff and the overlay's instants
    /// merge into one verdict.
    #[dialog_common::test]
    async fn it_maintains_a_commit_and_a_session_write_together() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch
            .overlay()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))?;

        let delta = subscription.poll(&operator).await?.expect("both propagate");
        let mut asserted = names(&delta.asserted);
        asserted.sort();
        let mut expected = vec![(alice, "Alice".to_string()), (bob, "Bob".to_string())];
        expected.sort();
        assert_eq!(asserted, expected);
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 1);
        assert!(subscription.poll(&operator).await?.is_none());
        Ok(())
    }

    /// A recursive subscription maintained from session instants must
    /// agree with a fresh evaluation. Lifting a tombstone reports the
    /// hidden fact as asserted even when nothing beneath held it, so
    /// the fixpoint continuation must not take instants as facts that
    /// are readable.
    #[dialog_common::test]
    async fn it_does_not_derive_from_a_lifted_tombstone_of_an_absent_fact() -> anyhow::Result<()> {
        use concepts::{HasAncestor, HasParent, Parent};
        use dialog_query::Query;
        use dialog_query::query::Output as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let ancestor = HasAncestor::descriptor().clone();
        let parent = HasParent::descriptor().clone();
        let base = concept_rule(
            &ancestor,
            vec![concept_premise(
                &parent,
                &[("this", "this"), ("parent", "ancestor")],
            )],
        );
        let step = concept_rule(
            &ancestor,
            vec![
                concept_premise(&parent, &[("this", "this"), ("parent", "p")]),
                concept_premise(&ancestor, &[("this", "p"), ("ancestor", "ancestor")]),
            ],
        );

        let a = Entity::new()?;
        let b = Entity::new()?;
        let c = Entity::new()?;
        let transaction = branch
            .transaction()
            .assert(Parent::of(b.clone()).is(a.clone()));
        with_rule(with_rule(transaction, &base), &step)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Hide an edge that was never there, then lift the tombstone:
        // nothing readable changed at all.
        branch
            .overlay()
            .retract(Parent::of(c.clone()).is(b.clone()))?;
        let mut subscription = branch.subscribe(Query::<HasAncestor>::default());
        subscription.poll(&operator).await?.expect("initial");
        branch.overlay().clear();
        subscription.poll(&operator).await?;
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (1, 1),
            "the lifted tombstone reached the fixpoint continuation"
        );

        let sorted = |rows: &[HasAncestor]| {
            let mut rows = rows.to_vec();
            rows.sort_by_key(|row| format!("{row:?}"));
            rows
        };
        let fresh: Vec<HasAncestor> = branch
            .select(Query::<HasAncestor>::default())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            sorted(subscription.results()),
            sorted(&fresh),
            "no ancestor row derives from an edge nobody can read"
        );
        Ok(())
    }

    /// The regression this port fixes: every overlay write used to bump
    /// an epoch that sent every subscription on the branch into a full
    /// recompute, even ones that never read the written facts. A
    /// session status flipping on one entity, and per-client stamps
    /// being written and garbage-collected, must leave subscriptions
    /// over other facts, and head-dependent ones, untouched.
    #[dialog_common::test]
    async fn it_does_not_recompute_on_unrelated_overlay_writes() -> anyhow::Result<()> {
        use crate::schema;
        use dialog_corpus::{Changes, Update as _};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(Entity::new()?)
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut names = branch.subscribe(names_query());
        let replica = schema::Replica::new(profile.did(), branch.of().clone());
        let branch_concept = schema::Branch::new(&replica, "main");
        let mut revision = branch.subscribe(Query::<schema::BranchRevision> {
            this: branch_concept.this.clone().into(),
            tree: Term::var("tree"),
            edition: Term::var("edition"),
            revision: Term::var("revision"),
        });
        names.poll(&operator).await?.expect("initial");
        revision.poll(&operator).await?.expect("initial");
        assert!(revision.demand().depends_on_head());

        let here = Entity::new()?;
        for status in ["pending", "settled", "pending", "settled"] {
            let mut changes = Changes::new();
            changes.associate(
                "sync/status".parse()?,
                here.clone(),
                Value::String(status.into()),
                dialog_corpus::Cardinality::One,
            );
            branch.overlay().assert(changes)?;
            let site = Entity::new()?;
            branch
                .overlay()
                .assert(the!("site/path").of(site.clone()).is("/".to_string()))?;
            branch.overlay().retain_entities(|entity| *entity != site);

            assert!(
                names.poll(&operator).await?.is_none(),
                "an overlay write the query never reads changes nothing"
            );
            assert!(
                revision.poll(&operator).await?.is_none(),
                "an overlay-only move leaves a head-dependent result alone"
            );
        }
        assert_eq!(names.recomputes(), 1, "no recompute for unrelated writes");
        assert_eq!(names.maintenances(), 0, "and no per-entity work either");
        assert_eq!(revision.recomputes(), 1);
        assert_eq!(revision.maintenances(), 0);

        // The head-dependent subscription still re-fires on a commit.
        branch
            .transaction()
            .assert(the!("person/name").of(Entity::new()?).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        revision
            .poll(&operator)
            .await?
            .expect("a commit moves the head");
        assert_eq!(revision.recomputes(), 2);
        Ok(())
    }

    /// Every maintained step agrees with a fresh evaluation, across the
    /// whole overlay vocabulary interleaved with commits: session
    /// asserts, idempotent re-asserts, cardinality-one replaces,
    /// tombstones over committed facts, a session copy of a tombstoned
    /// fact, retracts of session facts, entity garbage collection, and
    /// clear. None of it recomputes.
    #[dialog_common::test]
    async fn it_agrees_with_a_fresh_evaluation_through_overlay_churn() -> anyhow::Result<()> {
        use dialog_corpus::{Changes, Update as _};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let carol = Entity::new()?;
        let dave = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(names_query());
        subscription.poll(&operator).await?.expect("initial");

        let name = |of: &Entity, is: &str| the!("person/name").of(of.clone()).is(is.to_string());
        let rename = |of: &Entity, is: &str| {
            let mut changes = Changes::new();
            changes.associate(
                "person/name".parse().expect("attribute"),
                of.clone(),
                Value::String(is.into()),
                dialog_corpus::Cardinality::One,
            );
            changes
        };

        let mut step = 0;
        let mut check = async |subscription: &mut super::Subscription<AttributeQuery>,
                               label: &str|
               -> anyhow::Result<()> {
            step += 1;
            subscription.poll(&operator).await?;
            assert_eq!(
                retained_names(subscription),
                fresh_names(&branch, &operator).await?,
                "step {step} ({label}): the maintained result drifted from a fresh evaluation"
            );
            Ok(())
        };

        branch.overlay().assert(name(&carol, "Carol"))?;
        check(&mut subscription, "session assert").await?;
        branch.overlay().assert(name(&carol, "Carol"))?;
        check(&mut subscription, "idempotent re-assert").await?;
        branch.overlay().assert(rename(&carol, "Caroline"))?;
        check(&mut subscription, "session replace").await?;
        branch.overlay().retract(name(&alice, "Alice"))?;
        check(&mut subscription, "tombstone over a committed fact").await?;
        branch.overlay().assert(name(&alice, "Alice"))?;
        check(&mut subscription, "session copy of a tombstoned fact").await?;
        branch.overlay().retract(name(&alice, "Alice"))?;
        check(&mut subscription, "retract the session copy").await?;
        branch
            .transaction()
            .assert(name(&dave, "Dave"))
            .retract(name(&bob, "Bob"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.overlay().assert(name(&bob, "Robert"))?;
        check(&mut subscription, "commit and session write together").await?;
        branch.overlay().retain_entities(|entity| *entity != carol);
        check(&mut subscription, "garbage-collect an entity").await?;
        branch.overlay().clear();
        check(&mut subscription, "clear").await?;

        assert_eq!(
            subscription.recomputes(),
            1,
            "every step was maintained, none recomputed"
        );
        Ok(())
    }

    /// A concept query over `person/name` with `this` and `name` both
    /// left as variables: the shape a UI subscribes with.
    fn people_query() -> ConceptQuery {
        serde_json::from_value(serde_json::json!({
            "assert": { "with": { "name": { "the": "person/name", "as": "text:" } } },
            "where": {
                "this": {"?": {"name": "this"}},
                "name": {"?": {"name": "name"}}
            }
        }))
        .expect("the people query parses")
    }

    /// Every variable a row's match binds for the query's operands,
    /// sorted: what a consumer reading `source()` sees. A row whose
    /// match lacks a binding the query names shows it as `None`.
    fn bindings(rows: &[dialog_query::ConceptConclusion]) -> Vec<Vec<(String, Option<Value>)>> {
        let mut rows: Vec<Vec<(String, Option<Value>)>> = rows
            .iter()
            .map(|row| {
                ["this", "name"]
                    .into_iter()
                    .map(|variable| {
                        let value = match row.source().lookup(&Term::<Any>::var(variable)) {
                            Ok(dialog_query::Binding::Present(value)) => Some(value),
                            _ => None,
                        };
                        (variable.to_string(), value)
                    })
                    .collect()
            })
            .collect();
        rows.sort_by_key(|row| format!("{row:?}"));
        rows
    }

    /// A row re-derived for one entity must have the shape a full
    /// evaluation gives it, not just compare equal to it. Maintenance
    /// narrows the query by pinning `this` to the entity, and a row
    /// realized through that narrowed query has no `this` binding in
    /// its match; consumers reading `source()` then see maintained and
    /// recomputed rows disagree.
    #[dialog_common::test]
    async fn it_maintains_rows_in_the_shape_a_recompute_gives_them() -> anyhow::Result<()> {
        use dialog_query::query::Output as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(people_query());
        subscription.poll(&operator).await?.expect("initial");

        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let delta = subscription.poll(&operator).await?.expect("covered write");
        assert_eq!(
            (subscription.recomputes(), subscription.maintenances()),
            (1, 1),
            "the new row came from per-entity maintenance"
        );

        let fresh: Vec<dialog_query::ConceptConclusion> = branch
            .select(people_query())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            bindings(&delta.asserted),
            vec![vec![
                ("this".to_string(), Some(Value::Entity(bob))),
                ("name".to_string(), Some(Value::String("Bob".into()))),
            ]],
            "the maintained row binds every variable the query names"
        );
        assert_eq!(
            bindings(subscription.results()),
            bindings(&fresh),
            "maintained rows read exactly like recomputed ones"
        );
        Ok(())
    }

    /// A session overlay's changes are keyed under the manifest the
    /// demand cover was recorded in. A value the tree's manifest keeps
    /// inline spills under the default one, and its key then carries a
    /// prefix and a hash instead of the value: a cover checked with
    /// default-keyed changes would miss a fact the evaluation really
    /// read.
    #[dialog_common::test]
    fn it_keys_overlay_changes_under_the_demands_manifest() -> anyhow::Result<()> {
        let default = dialog_search_tree::Manifest::default();
        let inlining = dialog_search_tree::Manifest {
            inline_n: default.inline_n * 2,
            ..default.clone()
        };
        let alice = Entity::new()?;
        let fact = dialog_corpus::Fact {
            the: "person/bio".parse()?,
            of: alice.clone(),
            is: Value::String("x".repeat(default.inline_n as usize + 1)),
        };
        let demand = super::Demand::new();
        demand.record(
            &dialog_corpus::Selector::new()
                .the(fact.the.clone())
                .is(fact.is.clone()),
            &inlining,
        );
        assert_eq!(demand.manifest(), Some(inlining.clone()));
        assert!(
            !demand.covers(&dialog_corpus::ValueKey::from_fact(&fact, &default).into_key()),
            "keyed under the default manifest the fact spills and falls outside the cover"
        );

        let instant = crate::Instant {
            sequence: 1,
            hash: dialog_common::Blake3Hash::from([0u8; 32]),
            asserted: vec![fact],
            retracted: Vec::new(),
            found: Vec::new(),
        };
        match super::touched_by(&demand, vec![instant.clone()]) {
            super::Touched::Facts { subjects, .. } => {
                assert_eq!(subjects, BTreeSet::from([alice]));
            }
            _ => panic!("a session fact inside the cover touches it"),
        }

        let untouched = super::Demand::new();
        assert!(
            matches!(
                super::touched_by(&untouched, vec![instant]),
                super::Touched::Nothing
            ),
            "a cover nothing was recorded in is touched by nothing"
        );
        Ok(())
    }

    /// A small seeded generator, so a randomized test replays exactly.
    struct Xorshift(u64);

    impl Xorshift {
        fn below(&mut self, bound: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % bound as u64) as usize
        }
    }

    /// Re-deriving the touched entities a window at a time yields what
    /// re-deriving them one at a time yields: the same deltas, rows in
    /// the same order, and the same retained results, poll after poll.
    /// Each round commits a random mix of salary and department changes,
    /// asserted and retracted, to a random subset of people; the window
    /// of 1 is the one-at-a-time order the window replaced. The windowed
    /// subscription reads through an env whose commands finish out of
    /// order, so re-derivations complete in an order other than the
    /// entities'.
    #[dialog_common::test]
    async fn it_maintains_a_window_of_entities_as_it_does_one_at_a_time() -> anyhow::Result<()> {
        use concepts::{Dept, Salary, Staffed};
        use dialog_query::Query;

        const PEOPLE: usize = 40;
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let people = (0..PEOPLE)
            .map(|index| format!("id:person-{index:02}").parse())
            .collect::<Result<Vec<Entity>, _>>()?;
        let depts = (0..4)
            .map(|index| format!("id:dept-{index}").parse())
            .collect::<Result<Vec<Entity>, _>>()?;
        let mut salary: Vec<Option<u32>> = vec![None; PEOPLE];
        let mut dept: Vec<Option<usize>> = vec![None; PEOPLE];
        let mut random = Xorshift(0x9e37_79b9_7f4a_7c15);

        let mut seed = branch.transaction();
        for (index, person) in people.iter().enumerate() {
            if random.below(4) != 0 {
                let value = 100 + random.below(50) as u32;
                seed = seed.assert(Salary::of(person.clone()).is(value));
                salary[index] = Some(value);
            }
            if random.below(4) != 0 {
                let which = random.below(depts.len());
                seed = seed.assert(Dept::of(person.clone()).is(depts[which].clone()));
                dept[index] = Some(which);
            }
        }
        seed.commit().publish().perform(&operator).await?;

        let jittery = Unreliable {
            jitter: true,
            ..Unreliable::new(operator.clone())
        };
        let mut one = branch.subscribe(Query::<Staffed>::default()).with_window(1);
        let mut many = branch
            .subscribe(Query::<Staffed>::default())
            .with_window(16);
        let first = one.poll(&operator).await?.expect("initial");
        let other = many.poll(&jittery).await?.expect("initial");
        assert_eq!(first.asserted, other.asserted);

        for round in 0..12 {
            let mut changes = branch.transaction();
            for _ in 0..1 + random.below(24) {
                let index = random.below(PEOPLE);
                let person = people[index].clone();
                match random.below(4) {
                    0 => {
                        if let Some(old) = salary[index] {
                            changes = changes.retract(Salary::of(person.clone()).is(old));
                        }
                        let value = 100 + random.below(50) as u32;
                        changes = changes.assert(Salary::of(person).is(value));
                        salary[index] = Some(value);
                    }
                    1 => {
                        if let Some(old) = salary[index].take() {
                            changes = changes.retract(Salary::of(person).is(old));
                        }
                    }
                    2 => {
                        if let Some(old) = dept[index] {
                            changes =
                                changes.retract(Dept::of(person.clone()).is(depts[old].clone()));
                        }
                        let which = random.below(depts.len());
                        changes = changes.assert(Dept::of(person).is(depts[which].clone()));
                        dept[index] = Some(which);
                    }
                    _ => {
                        if let Some(old) = dept[index].take() {
                            changes = changes.retract(Dept::of(person).is(depts[old].clone()));
                        }
                    }
                }
            }
            changes.commit().publish().perform(&operator).await?;

            let sequential = one.poll(&operator).await?;
            let windowed = many.poll(&jittery).await?;
            let rows = |delta: Option<Delta<Staffed>>| {
                delta.map(|delta| (delta.asserted, delta.retracted))
            };
            assert_eq!(
                rows(sequential),
                rows(windowed),
                "round {round}: the deltas differ"
            );
            assert_eq!(
                one.results(),
                many.results(),
                "round {round}: the retained results differ"
            );
            assert_eq!(
                (one.recomputes(), one.maintenances()),
                (many.recomputes(), many.maintenances()),
                "round {round}: the two took different paths"
            );
        }
        assert!(
            many.maintenances() > 0,
            "the rounds were maintained, not recomputed"
        );
        Ok(())
    }

    /// A command an [`Unreliable`] env forwards, failing it when the
    /// env says so. Only a [`BlobLoad`] ever fails: over entities that each
    /// hold one long value and no value held already, every restricted
    /// re-derivation performs one, so the count of them picks out which
    /// entity's re-derivation fails.
    trait Fault: Command {
        fn fault() -> Option<Self::Output> {
            None
        }
    }

    impl Fault for BlobLoad {
        fn fault() -> Option<Self::Output> {
            Some(Err(ArchiveError::Storage("injected".into())))
        }
    }
    impl Fault for Identify {}
    impl Fault for BlobRead {}
    impl Fault for Get {}
    impl Fault for Put {}
    impl Fault for Resolve {}
    impl Fault for ArchiveLoad {}
    impl Fault for nodes::Read<CorpusNode> {}
    impl Fault for nodes::Preload<CorpusNode> {}
    impl Fault for nodes::Write<CorpusNode> {}
    impl Fault for dialog_corpus::Preload {}
    impl Fault for dialog_corpus::Speculation {}
    impl Fault for Fork<RemoteSite, Resolve> {}

    /// An env that forwards to `inner` and fails every command whose
    /// [`Fault`] says it can fail, once `allowed` of them have passed.
    /// With `jitter`, every command first yields to the executor a
    /// varying number of times, so reads that start in one order finish
    /// in another, as they do over a network.
    struct Unreliable<P> {
        inner: P,
        passed: AtomicUsize,
        allowed: usize,
        jitter: bool,
        calls: AtomicUsize,
    }

    impl<P> Unreliable<P> {
        fn new(inner: P) -> Self {
            Self {
                inner,
                passed: AtomicUsize::new(0),
                allowed: usize::MAX,
                jitter: false,
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl<P: Holds> Holds for Unreliable<P> {
        fn held(&self, key: &str) -> Option<Held> {
            self.inner.held(key)
        }

        fn hold(&self, key: String, handle: Held) {
            self.inner.hold(key, handle)
        }

        fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
            self.inner.held_or(key, make)
        }
    }

    #[dialog_capability::provider]
    impl<C, P> Provider<C> for Unreliable<P>
    where
        C: Fault + 'static,
        C::Input: ConditionalSend,
        C::Output: ConditionalSend,
        P: Provider<C> + ConditionalSync,
    {
        async fn execute(&self, input: C::Input) -> C::Output {
            if self.jitter {
                let call = self.calls.fetch_add(1, Ordering::SeqCst);
                let mut pending = call.wrapping_mul(2_654_435_761) % 7;
                poll_fn(|context| {
                    if pending == 0 {
                        return Poll::Ready(());
                    }
                    pending -= 1;
                    context.waker().wake_by_ref();
                    Poll::Pending
                })
                .await;
            }
            if let Some(fault) = C::fault() {
                let seen = self.passed.fetch_add(1, Ordering::SeqCst);
                if seen >= self.allowed {
                    return fault;
                }
            }
            self.inner.execute(input).await
        }
    }

    /// A poll that fails while re-deriving a touched entity reports the
    /// failure and leaves the retained results as they were, including
    /// the entities whose re-derivation had already succeeded, so the
    /// next poll re-derives every touched entity and emits the whole
    /// delta. Applying the entities that succeeded before the failure
    /// would make the retry find them unchanged and never emit their
    /// rows.
    #[dialog_common::test]
    async fn it_keeps_its_results_when_a_rederivation_fails() -> anyhow::Result<()> {
        use crate::repository::caches::HeldCaches;
        use concepts::{Bio, Described, Salary};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let people = (0..6)
            .map(|index| format!("id:person-{index}").parse())
            .collect::<Result<Vec<Entity>, _>>()?;

        let mut seed = branch.transaction();
        for person in &people {
            // Longer than a row holds inline (4096 bytes).
            let bio = format!("{} {person} ", branch.of()).repeat(100);
            assert!(bio.len() > 4096, "the biography spills");
            seed = seed
                .assert(Bio::of(person.clone()).is(bio))
                .assert(Salary::of(person.clone()).is(100u32));
        }
        seed.commit().publish().perform(&operator).await?;

        for (round, window) in [1, 16].into_iter().enumerate() {
            let mut reference = branch
                .subscribe(Query::<Described>::default())
                .with_window(window);
            let mut failing = branch
                .subscribe(Query::<Described>::default())
                .with_window(window);
            reference.poll(&operator).await?.expect("initial");
            failing.poll(&operator).await?.expect("initial");

            let mut raise = branch.transaction();
            for person in &people {
                raise = raise
                    .retract(Salary::of(person.clone()).is(100 + round as u32))
                    .assert(Salary::of(person.clone()).is(101 + round as u32));
            }
            raise.commit().publish().perform(&operator).await?;

            // A clean poll reads one biography for each touched entity.
            HeldCaches::of(&operator).clear();
            let counted = Unreliable::new(operator.clone());
            let expected = reference.poll(&counted).await?.expect("covered write");
            assert_eq!(counted.passed.load(Ordering::SeqCst), people.len());

            // Let the first two entities re-derive, then fail the third.
            HeldCaches::of(&operator).clear();
            let unreliable = Unreliable {
                allowed: 2,
                ..Unreliable::new(operator.clone())
            };
            let retained = failing.results().to_vec();
            let outcome = failing.poll(&unreliable).await;
            assert!(
                matches!(&outcome, Err(EvaluationError::Store(reason)) if reason.contains("injected")),
                "window {window}: the failure is reported, got {outcome:?}"
            );
            assert_eq!(
                failing.results(),
                retained.as_slice(),
                "window {window}: a failed poll leaves the retained results as they were"
            );

            let retried = failing
                .poll(&operator)
                .await?
                .expect("the retry re-derives");
            assert_eq!(
                (retried.asserted, retried.retracted),
                (expected.asserted, expected.retracted),
                "window {window}: the retry emits the whole delta"
            );
            assert_eq!(failing.results(), reference.results());
        }
        Ok(())
    }

    /// A store that does not read a block fails the poll that needs it. The
    /// search for the rows a change reaches gives up where the state before
    /// cannot be read, and the poll then reads the query whole: whichever
    /// block does not read, the poll raises the store's error or answers what
    /// a clean one does, and one that raised it answers so once the store
    /// reads again.
    #[dialog_common::test]
    async fn it_raises_a_storage_error_a_maintained_poll_meets() -> anyhow::Result<()> {
        use crate::helpers::Failing;
        use crate::repository::caches::HeldCaches;
        use concepts::{Badge, Manager, Name, Report};
        use dialog_query::Query;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let manager: Entity = "id:manager".parse()?;
        let mut seed = branch
            .transaction()
            .assert(Badge::of(manager.clone()).is("A-1"));
        for index in 0..400 {
            let report: Entity = format!("id:report-{index}").parse()?;
            seed = seed.assert(Name::of(report.clone()).is(format!("Report {index}")));
            if index < 3 {
                seed = seed.assert(Manager::of(report).is(manager.clone()));
            }
        }
        seed.commit().publish().perform(&operator).await?;

        let mut subscriptions = Vec::new();
        for _ in 0..65 {
            let mut subscription = branch.subscribe(Query::<Report>::default());
            subscription.poll(&operator).await?.expect("initial");
            subscriptions.push(subscription);
        }
        branch
            .transaction()
            .retract(Badge::of(manager.clone()).is("A-1"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let cold = || HeldCaches::of(&operator).release(branch.of());
        cold();
        let recording = Failing::new(operator.clone());
        let mut reference = subscriptions.pop().expect("one subscription");
        reference.poll(&recording).await?.expect("covered write");
        assert_eq!(reference.maintenances(), 1, "the poll was maintained");
        assert!(reference.results().is_empty());
        let nodes = recording.asked();
        assert!(!nodes.is_empty() && nodes.len() <= subscriptions.len());

        let mut raised = 0;
        for (node, mut subscription) in nodes.into_iter().zip(subscriptions) {
            cold();
            let failing = Failing::new(operator.clone());
            failing.fail(node);
            match subscription.poll(&failing).await {
                Ok(_) => {}
                Err(EvaluationError::Store(reason)) if reason.contains("the disk failed") => {
                    raised += 1;
                    assert_eq!(subscription.results().len(), 3, "as they were");
                    failing.heal();
                    subscription.poll(&failing).await?;
                }
                Err(error) => anyhow::bail!("the store's own error, got {error:?}"),
            }
            assert!(failing.failed() > 0, "the poll read the block");
            assert_eq!(subscription.results(), reference.results());
        }
        assert!(raised > 0, "some block is read by the poll alone");
        Ok(())
    }
}

#[cfg(test)]
mod invariants;
#[cfg(test)]
mod sequence_tests;

mod fold;
pub use fold::{
    DeepSubscription, FoldInput, FoldSubscription, LevelBatch, LevelBroadcast, LevelChange,
    LevelCounts, LevelNode, LevelRefused, LevelReplica, LevelRow, LevelSnapshot, LevelSubscription,
    Lifted, Lineage, NestedFoldSubscription, RowKey, Standing,
};
