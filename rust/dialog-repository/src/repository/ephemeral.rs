//! The ephemeral line: a memory-backed store with a head and an
//! instant log, no history, gone with the process.
//!
//! Every branch and snapshot carries one ([`Branch::overlay`],
//! [`Snapshot::overlay`](crate::Snapshot::overlay)): the home of
//! session facts folded into every read of the line but never
//! committed to its tree. It is built to sit under a reactive UI:
//!
//! - **Reads are range scans in the tree's own order.** Facts are held
//!   under the same three index keys the tree uses (entity, attribute,
//!   and value orders), so a selector's [`selector_range`] applies
//!   unchanged and the rows come out in exactly the order a tree scan
//!   would produce them, which is what lets the query layer's k-way
//!   merge interleave this store with branch scans.
//! - **Writes are set operations with the tree's semantics.** An
//!   assert is idempotent, a replace supersedes the value of its type
//!   that a read of its `(entity, attribute)` cell elects, a retract
//!   removes the exact triple. A retract of a fact the store does not
//!   hold is a *tombstone* that hides the same fact in the lines
//!   beneath, which is how a session shadows a committed fact without
//!   touching the tree.
//! - **Every change is an instant.** A write that changes what readers
//!   see mints one [`Instant`]: the facts that became readable, the
//!   facts that stopped being readable, a sequence number, and a
//!   chained hash. Instants are kept in a bounded ring so a
//!   subscription pinned at an earlier sequence reads the exact delta
//!   since its pin ([`Ephemeral::since`]) and maintains its result per
//!   touched entity instead of recomputing. Nothing is hashed but the
//!   delta, so a commit costs the delta, never the store.
//!
//! A [`Revision`](EphemeralRevision) here is an identity, not a
//! persistence claim: the sequence plus the chained hash of every
//! instant so far. Two stores reaching the same state by different
//! paths carry different hashes, which is the trade for never hashing
//! the fold.
//!
//! [`selector_range`]: dialog_corpus::tree::selector_range
//! [`Branch::overlay`]: crate::Branch::overlay

use std::borrow::Borrow;
use std::cell::OnceCell;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::iter::repeat_n;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use dialog_common::Blake3Hash;
use dialog_corpus::history::Edition;
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::selector_range;
use dialog_corpus::{
    Cardinality, Changes, Contender, DialogCorpusError, Entity, EntityKey, Fact, Instruction, Key,
    KeyViewConstruct, Relation, Selector, Settled, SortKey, Standing, Statement, Update, Value,
    Written, fact_index_keys, order_bytes, selector_admits_key, sort_key,
};
use dialog_search_tree::Manifest;
use parking_lot::RwLock;

mod chunks;

use chunks::Chunks;

use crate::placement::refuse_unbuildable_layers;
use crate::rules::is_rule_attribute;

/// How many instants the ring retains. A subscription pinned further
/// back than this recomputes from the fold instead of maintaining.
const LOG_CAPACITY: usize = 1024;

/// The identity of an ephemeral line at some instant: how many
/// instants have been minted and the hash chained through all of
/// them. The hash of the empty store is the all-zero hash.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct EphemeralRevision {
    /// Instants minted so far; zero for a store nothing has changed.
    pub sequence: u64,
    /// `blake3(previous ‖ sequence ‖ delta)`, chained from zero. The delta
    /// says of each fact whether it was stored or removed, or hidden
    /// beneath the line or shown again, so two lines that hold different
    /// facts do not have one hash.
    pub hash: Blake3Hash,
}

/// When a row of an ephemeral line was written: the number of the commit
/// that wrote it, counted over the process. A row has no version, so this
/// is what says which of two rows of a cell is the newer: a read of one
/// value, and a write under cardinality one, take the row of the greater
/// number, and of two rows with one number the one whose value wins an
/// election's tie ([`Value::tiebreak`](dialog_corpus::Value::tiebreak)),
/// as the tree does between two values of one revision.
///
/// A commit takes one number for every line it writes, however many
/// writes, layers and ticks it has, so no order of the writes and no
/// order of the layers changes what a read answers. One count serves
/// every line, since a read across lines compares their rows. The number
/// is compared and nothing else: no hash, export or answer carries it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Moment(u64);

impl Moment {
    /// The number of a write no commit has landed yet: past every row a
    /// line holds, and equal among the writes of one transaction.
    pub(crate) const PENDING: Self = Self(u64::MAX);

    /// The number of a commit that lands now.
    pub(crate) fn next() -> Self {
        static COMMITS: AtomicU64 = AtomicU64::new(1);
        Self(COMMITS.fetch_add(1, Ordering::Relaxed))
    }

    /// The number `rank` before this one, for a row that stood below
    /// `rank` others of its cell when it was exported.
    fn before(self, rank: usize) -> Self {
        Self(self.0.saturating_sub(rank as u64))
    }

    /// The count, as a standing orders it.
    pub(crate) fn count(self) -> u64 {
        self.0
    }
}

/// A fact a line holds, and when it was written.
#[derive(Clone, Debug)]
pub(crate) struct Row {
    pub(crate) fact: Fact,
    pub(crate) written: Moment,
}

impl Borrow<Fact> for Row {
    fn borrow(&self) -> &Fact {
        &self.fact
    }
}

impl Row {
    pub(crate) fn standing(&self) -> Standing {
        standing(self.written)
    }
}

/// What a row written at `written` stands at.
fn standing(written: Moment) -> Standing {
    Standing::new(Some((Edition::GENESIS, order_bytes(written.count()))))
}

/// `rows`, all of a cell, which stand at `standings`, as claims an election
/// compares.
fn contending<'a>(
    rows: &'a [Row],
    standings: &'a [Standing],
) -> impl Iterator<Item = Contender<'a>> + Clone {
    let rows = rows.iter().zip(standings);
    rows.map(|(row, standing)| (&row.fact.is, Some(standing)))
}

/// Where each of `rows` stands.
fn standings(rows: &[Row]) -> Vec<Standing> {
    rows.iter().map(Row::standing).collect()
}

/// How a line holds one fact: stored in it, hidden beneath it by a
/// tombstone, both, or neither. The two are independent: a fact
/// asserted over its own tombstone is stored and hidden at once, so
/// it reads from the line while whatever lies beneath stays hidden,
/// and removing the stored copy leaves it hidden.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Hold {
    stored: bool,
    hidden: bool,
    /// When the stored copy was written; the zero number without one.
    written: Moment,
}

impl Hold {
    /// Whether the line stores the fact.
    pub fn stored(&self) -> bool {
        self.stored
    }

    /// Whether the line hides the fact beneath it.
    pub fn hidden(&self) -> bool {
        self.hidden
    }
}

/// One change to what readers of the line see.
#[derive(Clone, Debug, PartialEq)]
pub struct Instant {
    /// The sequence this instant minted; the store's revision after
    /// it is `(sequence, hash)`.
    pub sequence: u64,
    /// The chained hash after this instant.
    pub hash: Blake3Hash,
    /// Facts that became readable: stored, or un-shadowed beneath.
    pub asserted: Vec<Fact>,
    /// Facts that stopped being readable: removed, or shadowed
    /// beneath by a tombstone.
    pub retracted: Vec<Fact>,
    /// How the line held each fact this instant moved, before it did,
    /// one entry per fact: what undoing the instant restores
    /// ([`Ephemeral::rewound`]). The readable moves above do not
    /// determine it, since a fact both stored and hidden reports a
    /// removal like one merely stored, and clearing the line reports
    /// it removed and un-hidden at once.
    pub found: Vec<(Fact, Hold)>,
}

/// A memory-backed line. Cheap to clone: clones share the store, so a
/// fact asserted through any handle is visible to readers of all of
/// them. See the [module docs](self).
#[derive(Clone, Debug, Default)]
pub struct Ephemeral {
    state: Arc<RwLock<State>>,
    /// Whether this line is a branch's session store, which a stack
    /// reads layer declarations from: one refuses a declaration no stack
    /// can build ([`Ephemeral::session_store`]).
    guarded: bool,
}

#[derive(Debug, Default)]
struct State {
    /// What the line holds now. Every read of the line reads it, and
    /// [`Ephemeral::frozen`] hands out a clone of it.
    now: Frozen,
    /// The most recent instants, oldest first, at most
    /// [`LOG_CAPACITY`].
    log: VecDeque<Instant>,
}

/// An ephemeral line as it stood at one instant: its facts, its
/// tombstones and its revision, taken by [`Ephemeral::frozen`]. It
/// answers every read the line answers, as the line answered it when
/// the value was taken, and never changes after: writes to the line
/// land in the line's own state, which shares with this value only
/// what neither changes.
///
/// Taking one costs a few reference counts, whatever the line holds.
/// What a write to the line costs while one is held is the part of the
/// line it changes: the chunk of facts it touches (at most a hundred
/// and twenty-eight index entries) and the list of chunks, one pointer
/// per chunk; a tombstone placed or lifted copies the line's
/// tombstones; a count of facts per attribute is copied whenever a
/// fact is added or removed.
#[derive(Clone, Debug)]
pub struct Frozen {
    /// Every held fact under each of its three index keys.
    facts: Facts,
    /// Facts held beneath this line that the session hides, by sort
    /// key. Shared with readers by `Arc` and updated in place (copied
    /// only while a reader holds it), so a read never copies the set
    /// and a write never rebuilds it.
    tombstones: Arc<HashSet<SortKey>>,
    /// The same facts by sort key, with the fact kept so lifting the
    /// tombstone can report what became readable again.
    shadowed: Shadowed,
    sequence: u64,
    hash: Blake3Hash,
    /// The hash as of the last instant that was not a record (see
    /// [`Ephemeral::record`]): what [`Ephemeral::settled`] answers.
    settled: Blake3Hash,
    /// The hash of the rule facts held and hidden ([`Facts::rules`]),
    /// once read; reset by an instant that changes one.
    rules: OnceLock<Option<Blake3Hash>>,
}

impl Default for Frozen {
    fn default() -> Self {
        Self {
            facts: Facts::default(),
            tombstones: Arc::new(HashSet::new()),
            shadowed: Shadowed::default(),
            sequence: 0,
            hash: Blake3Hash::from([0u8; 32]),
            settled: Blake3Hash::from([0u8; 32]),
            rules: OnceLock::new(),
        }
    }
}

/// The facts a line hides beneath it, by sort key, shared by `Arc` and
/// copied on a write only while a [`Frozen`] line holds them. `None`
/// until the first tombstone, so a line that hides nothing allocates
/// nothing for them.
#[derive(Clone, Debug, Default)]
struct Shadowed(Option<Arc<HashMap<SortKey, Fact>>>);

impl Shadowed {
    fn contains_key(&self, key: &SortKey) -> bool {
        self.0.as_ref().is_some_and(|map| map.contains_key(key))
    }

    fn get(&self, key: &SortKey) -> Option<&Fact> {
        self.0.as_ref()?.get(key)
    }

    fn iter(&self) -> impl Iterator<Item = (&SortKey, &Fact)> {
        self.0.iter().flat_map(|map| map.iter())
    }

    fn keys(&self) -> impl Iterator<Item = &SortKey> {
        self.iter().map(|(key, _)| key)
    }

    fn values(&self) -> impl Iterator<Item = &Fact> {
        self.iter().map(|(_, fact)| fact)
    }

    fn insert(&mut self, key: SortKey, fact: Fact) {
        Arc::make_mut(self.0.get_or_insert_default()).insert(key, fact);
    }

    fn remove(&mut self, key: &SortKey) {
        if let Some(map) = self.0.as_mut()
            && map.contains_key(key)
        {
            Arc::make_mut(map).remove(key);
        }
    }
}

/// The three index keys of a fact under `manifest`.
fn index_keys(fact: &Fact, manifest: &Manifest) -> [Key; 3] {
    let (entity, attribute, value) = fact_index_keys(fact, manifest);
    [entity, attribute, value]
}

/// Facts held under the tree's three index keys, in one ordered map.
/// The key's tag byte keeps the three orders apart, so one map serves
/// every selector shape and a scan comes out in tree order. Shared by
/// [`Ephemeral`] and a transaction's [`Staged`](crate::Staged) store.
///
/// A clone shares everything it holds ([`Chunks`]), so a [`Frozen`]
/// line costs nothing to take, and a write after it copies the chunk
/// it changes rather than the map.
#[derive(Clone, Debug, Default)]
pub(crate) struct Facts {
    map: Chunks<Key, Row>,
    /// How many held facts each attribute has. A read names an
    /// attribute far more often than not, and most stores (a query's
    /// metadata, a session overlay) hold none of the ones it names, so
    /// the read is answered from here without building its range.
    /// `None` until the first fact, so an empty store allocates nothing.
    attributes: Option<Arc<HashMap<Relation, usize>>>,
    /// The key format facts are keyed under. Fixed to the default
    /// manifest, the same one every tree carries today and the one
    /// [`Demand`](crate::Demand) ranges are built under.
    manifest: Manifest,
}

impl Facts {
    /// The format facts are keyed under.
    pub(crate) fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Whether this exact triple is held.
    pub(crate) fn holds(&self, fact: &Fact) -> bool {
        self.map
            .contains_key(&EntityKey::from_fact(fact, &self.manifest).into_key())
    }

    /// When the held copy of this exact triple was written.
    fn written(&self, fact: &Fact) -> Option<Moment> {
        self.map
            .get(&EntityKey::from_fact(fact, &self.manifest).into_key())
            .map(|row| row.written)
    }

    /// Hold `fact`, in a store whose rows have no order. Returns whether
    /// it was not held before.
    pub(crate) fn insert(&mut self, fact: Fact) -> bool {
        self.insert_at(fact, Moment::default())
    }

    /// Say that the held `fact` was written at `written`.
    fn rewrite(&mut self, fact: &Fact, written: Moment) {
        for key in index_keys(fact, &self.manifest) {
            let fact = fact.clone();
            self.map.insert(key, Row { fact, written });
        }
    }

    /// Hold `fact`, written at `written`. Returns whether it was not held
    /// before; one that was keeps the number it has.
    fn insert_at(&mut self, fact: Fact, written: Moment) -> bool {
        let [entity, attribute, value] = index_keys(&fact, &self.manifest);
        let the = fact.the.clone();
        let row = Row { fact, written };
        if !self.map.insert_absent(entity, row.clone()) {
            return false;
        }
        *Arc::make_mut(self.attributes.get_or_insert_default())
            .entry(the)
            .or_default() += 1;
        self.map
            .insert_new([(attribute, row.clone()), (value, row)]);
        true
    }

    /// Drop `fact`. Returns whether it was held.
    pub(crate) fn remove(&mut self, fact: &Fact) -> bool {
        if !self.holds(fact) {
            return false;
        }
        for key in index_keys(fact, &self.manifest) {
            self.map.remove(&key);
        }
        if let Some(attributes) = self.attributes.as_mut()
            && let Entry::Occupied(mut held) = Arc::make_mut(attributes).entry(fact.the.clone())
        {
            *held.get_mut() -= 1;
            if *held.get() == 0 {
                held.remove();
            }
        }
        true
    }

    /// Every held row of an `(entity, attribute)` cell.
    fn cell(&self, of: &Entity, the: &Relation) -> Vec<Row> {
        let selector = Selector::new().of(of.clone()).the(the.clone());
        self.scan_within(&Window::new(&selector), Row::clone)
    }

    /// The values the cell `the` of `of` holds, the one a read returns last.
    fn values(&self, the: &Relation, of: &Entity) -> Vec<Value> {
        let rows = self.cell(of, the).into_iter();
        Cardinality::ordered(
            rows.map(|row| {
                let standing = row.standing();
                (row.fact.is, Some(standing))
            })
            .collect(),
        )
    }

    /// The held rows of the cell of `fact` a write of it under
    /// cardinality one is weighed against, of every kind of value
    /// ([`Cardinality::settle`]).
    fn rivals(&self, fact: &Fact) -> Vec<Row> {
        self.cell(&fact.of, &fact.the)
    }

    /// The facts a selector matches, in the store's own key order.
    pub(crate) fn scan(&self, selector: &Selector<Constrained>) -> Vec<Fact> {
        self.scan_within(&Window::new(selector), |row| row.fact.clone())
    }

    /// Whether any held fact is of attribute `the`.
    pub(crate) fn holds_attribute(&self, the: &Relation) -> bool {
        self.attributes
            .as_ref()
            .is_some_and(|attributes| attributes.contains_key(the))
    }

    /// What `take` makes of each row a window's selector matches, in the
    /// store's own key order. A store with no fact of the selector's
    /// attribute answers without building the range.
    fn scan_within<T>(&self, window: &Window<'_>, take: impl Fn(&Row) -> T) -> Vec<T> {
        if self.map.is_empty() {
            return Vec::new();
        }
        if let Some(the) = window.selector.attribute()
            && !self.holds_attribute(the)
        {
            return Vec::new();
        }
        let range = window.range(&self.manifest);
        // Bounds that cross hold no key, and a map refuses such a range.
        if range.start() > range.end() {
            return Vec::new();
        }
        let rows = self.map.range(range.start(), range.end());
        if range_is_exact(window.selector) {
            return rows.map(|(_, row)| take(row)).collect();
        }
        // The range holds entries the selector excludes (an exact value
        // after an attribute prefix, an entity after a value, bounds on a
        // value, whose range spans every attribute since the value leads
        // the key of the value index): each entry takes the check that a
        // scan of a tree gives it.
        let selector = window.selector.clone().for_manifest(&self.manifest);
        rows.filter(|(key, _)| selector_admits_key(&selector, key.as_ref(), &self.manifest))
            .map(|(_, row)| take(row))
            .collect()
    }

    /// The facts a selector matches, in the order a scan of a tree
    /// written under `manifest` would produce them. A fact's index keys
    /// differ between formats only in their value tail, so under
    /// another format than the store's own the rows are re-keyed, and
    /// only the order of values within a cell can change.
    pub(crate) fn select(
        &self,
        selector: &Selector<Constrained>,
        manifest: &Manifest,
    ) -> Vec<Fact> {
        self.select_facts(&Window::new(selector), manifest)
    }

    /// [`select`](Self::select) over a window shared with the other
    /// stores one read meets, so the range is built once per read.
    pub(crate) fn select_facts(&self, window: &Window<'_>, manifest: &Manifest) -> Vec<Fact> {
        self.select_as(window, manifest, |row| row.fact.clone())
    }

    /// [`select_facts`](Self::select_facts), each fact with when it was
    /// written.
    pub(crate) fn select_within(&self, window: &Window<'_>, manifest: &Manifest) -> Vec<Row> {
        self.select_as(window, manifest, Row::clone)
    }

    /// What `take` makes of each row a window's selector matches, in the
    /// order of a tree written under `manifest`.
    fn select_as<T: Borrow<Fact>>(
        &self,
        window: &Window<'_>,
        manifest: &Manifest,
        take: impl Fn(&Row) -> T,
    ) -> Vec<T> {
        let mut rows = self.scan_within(window, take);
        if !rows.is_empty() && *manifest != self.manifest {
            let range = selector_range(window.selector, manifest);
            rows.sort_by_cached_key(|row| {
                index_keys(row.borrow(), manifest)
                    .into_iter()
                    .find(|key| range.contains(key))
            });
        }
        rows
    }

    /// A hash of the rule facts held here ([`is_rule_attribute`]) and of
    /// those among `hidden`, the facts the store hides beneath it: what
    /// names every rule set assembled over the store (see
    /// [`RuleKey`](crate::rules::RuleKey)). Equal for stores holding and
    /// hiding the same rule facts, however they came to, and `None` for a
    /// store with none, which names no rule set.
    pub(crate) fn rules<'h>(&self, hidden: impl Iterator<Item = &'h Fact>) -> Option<Blake3Hash> {
        let row = |polarity: u8, fact: &Fact| {
            let (the, of, tail) = sort_key(fact, &self.manifest);
            let mut row = vec![polarity];
            for part in [&the, &of, &tail] {
                row.extend((part.len() as u64).to_be_bytes());
                row.extend(part);
            }
            // The 32 bytes a fact's cause took, which every fact left
            // empty: kept so a rule set hashes as it did.
            row.extend([0; 32]);
            row
        };
        let mut rows: Vec<Vec<u8>> = Vec::new();
        for the in self
            .attributes
            .iter()
            .flat_map(|attributes| attributes.keys())
            .filter(|the| is_rule_attribute(the))
        {
            for fact in self.scan(&Selector::new().the(the.clone())) {
                rows.push(row(b'+', &fact));
            }
        }
        for fact in hidden.filter(|fact| is_rule_attribute(&fact.the)) {
            rows.push(row(b'-', fact));
        }
        if rows.is_empty() {
            return None;
        }
        rows.sort();
        Some(Blake3Hash::hash_iter(rows.iter().map(Vec::as_slice)))
    }

    /// Every held fact once, in entity order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Fact> {
        self.rows().map(|row| &row.fact)
    }

    /// Every held row once, in entity order.
    fn rows(&self) -> impl Iterator<Item = &Row> {
        self.map
            .range(entity_order().start(), entity_order().end())
            .map(|(_, row)| row)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        // Every fact sits under exactly three keys.
        self.map.len() / 3
    }
}

/// Take the rows of one cell out of `cell` and into `changes`, oldest
/// first, so the last is the one a read returns.
fn export_cell(cell: &mut Vec<&Row>, changes: &mut Changes) {
    if cell.len() > 1 {
        cell.sort_by_cached_key(|row| (row.written, row.fact.is.tiebreak()));
    }
    for Row { fact, .. } in cell.drain(..) {
        changes.associate(
            fact.the.clone(),
            fact.of.clone(),
            fact.is.clone(),
            Cardinality::Many,
        );
    }
}

/// Every key of the entity order: the range [`Facts::iter`] walks to
/// see each fact once. Built once, since a walk borrows its bounds.
fn entity_order() -> &'static RangeInclusive<Key> {
    static ORDER: OnceLock<RangeInclusive<Key>> = OnceLock::new();
    ORDER.get_or_init(|| {
        <EntityKey<Key> as KeyViewConstruct>::min().into_key()
            ..=<EntityKey<Key> as KeyViewConstruct>::max().into_key()
    })
}

/// A selector with the key range it covers in an in-memory store, built
/// on first use. One read meets several stores (each line's session
/// overlay, the query's own, the staged writes) that all key facts under
/// the same format, and most of them are empty or miss; sharing one
/// window builds the range at most once per read instead of once per
/// store.
pub(crate) struct Window<'s> {
    selector: &'s Selector<Constrained>,
    range: OnceCell<(Manifest, RangeInclusive<Key>)>,
}

impl<'s> Window<'s> {
    pub(crate) fn new(selector: &'s Selector<Constrained>) -> Self {
        Self {
            selector,
            range: OnceCell::new(),
        }
    }

    /// The selector's range under `manifest`. Every store keys under the
    /// default format today, so the first range built serves the rest;
    /// a store under another format gets its own.
    fn range(&self, manifest: &Manifest) -> RangeInclusive<Key> {
        let (keyed, range) = self
            .range
            .get_or_init(|| (manifest.clone(), selector_range(self.selector, manifest)));
        if keyed == manifest {
            range.clone()
        } else {
            selector_range(self.selector, manifest)
        }
    }
}

/// Whether every entry inside `selector`'s range matches it, so a read
/// can take the range as it is. True only for the shapes whose range is a
/// run of exact leading components of the index it reads: an entity, with
/// its attribute and value or its attribute alone; an attribute alone, or
/// a domain prefix alone; a value with its attribute or alone; nothing at
/// all (a read of a whole layer). Any other prefix, name, name shape,
/// value bound or attribute range (whose range takes an exclusive end in,
/// for the per-entry check to drop), and an exact component behind a free
/// one (a value behind an entity whose attribute is free), leave entries
/// in the range the selector excludes.
fn range_is_exact(selector: &Selector<Constrained>) -> bool {
    let narrowed = selector.entity_prefix().is_some()
        || selector.attribute_name().is_some()
        || selector.name_shape().is_some()
        || selector.value_prefix().is_some()
        || selector.value_lower().is_some()
        || selector.value_upper().is_some()
        || selector.attribute_lower().is_some()
        || selector.attribute_upper().is_some();
    if narrowed {
        return false;
    }
    if selector.attribute_prefix().is_some() {
        return selector.entity().is_none()
            && selector.attribute().is_none()
            && selector.value().is_none();
    }
    match (selector.entity(), selector.attribute(), selector.value()) {
        (Some(_), Some(_), _)
        | (Some(_), None, None)
        | (None, Some(_), _)
        | (None, None, Some(_))
        | (None, None, None) => true,
        (Some(_), None, Some(_)) => false,
    }
}

/// The delta one write is accumulating, before it is minted.
struct Delta {
    /// When the facts it stores are written.
    written: Moment,
    asserted: Vec<Fact>,
    retracted: Vec<Fact>,
    /// The rows written again that stand where they stood: the facts of
    /// `asserted` by which this line alone reads as before.
    renewed: usize,
    /// Which of `asserted` became readable as their tombstones were lifted,
    /// and which of `retracted` stopped being so as they were hidden, by
    /// place, in order: the others were stored, and removed.
    shown: Vec<usize>,
    hidden: Vec<usize>,
    /// Whether to record how the line held each fact the write moves.
    /// A session line records, since a subscription rewinds it by what
    /// its instants found ([`Ephemeral::rewound`]); a line built for
    /// one query ([`holding`](Ephemeral::holding),
    /// [`extending`](Ephemeral::extending)) or by a rewind is never
    /// rewound, and a query builds one every time, so it does not.
    record: bool,
    /// How the line held each fact the write touches, as of its first
    /// touch, keyed to record each fact once.
    found: Vec<(Fact, Hold)>,
    touched: HashSet<SortKey>,
}

impl Delta {
    /// A delta for a write to a line a subscription may rewind.
    fn recorded(written: Moment) -> Self {
        Self {
            written,
            asserted: Vec::new(),
            retracted: Vec::new(),
            renewed: 0,
            shown: Vec::new(),
            hidden: Vec::new(),
            record: true,
            found: Vec::new(),
            touched: HashSet::new(),
        }
    }

    /// A delta for a write to a line nothing rewinds.
    fn unrecorded(written: Moment) -> Self {
        Self {
            record: false,
            ..Self::recorded(written)
        }
    }

    fn is_empty(&self) -> bool {
        self.asserted.is_empty() && self.retracted.is_empty()
    }
}

impl Frozen {
    /// How this line holds `fact`, whose sort key is `key`, now.
    fn hold(&self, fact: &Fact, key: &SortKey) -> Hold {
        let written = self.facts.written(fact);
        Hold {
            stored: written.is_some(),
            hidden: self.shadowed.contains_key(key),
            written: written.unwrap_or_default(),
        }
    }

    /// Record how `fact` is held before a write first moves it, when
    /// the write records.
    fn note(&self, fact: &Fact, delta: &mut Delta) {
        if !delta.record {
            return;
        }
        let key = sort_key(fact, self.facts.manifest());
        let hold = self.hold(fact, &key);
        if delta.touched.insert(key) {
            delta.found.push((fact.clone(), hold));
        }
    }

    /// Store `fact`. Returns it where it is stored already.
    fn insert(&mut self, fact: Fact, delta: &mut Delta) -> Option<Fact> {
        self.note(&fact, delta);
        if !self.facts.insert_at(fact.clone(), delta.written) {
            return Some(fact);
        }
        delta.asserted.push(fact);
        None
    }

    /// Store `fact`, or, when it is stored already, write it again: its row
    /// takes the number of this commit, as a claim the tree folds a later
    /// version into does. Readers see that as the fact arriving, since a read
    /// of one value may return it now: of this line, or, where the row was
    /// the newest of its cell here already, of several. The line has not
    /// moved then ([`Ephemeral::settled`]).
    fn write(&mut self, fact: Fact, delta: &mut Delta) {
        let Some(fact) = self.insert(fact, delta) else {
            return;
        };
        let held = self.facts.written(&fact).unwrap_or_default();
        if held >= delta.written {
            return;
        }
        let stands = (self.facts.cell(&fact.of, &fact.the).iter())
            .all(|row| row.written < held || row.fact.is == fact.is);
        delta.renewed += usize::from(stands);
        self.facts.rewrite(&fact, delta.written);
        delta.asserted.push(fact);
    }

    fn remove(&mut self, fact: &Fact, delta: &mut Delta) -> bool {
        self.note(fact, delta);
        if !self.facts.remove(fact) {
            return false;
        }
        delta.retracted.push(fact.clone());
        true
    }

    /// Hide `fact` beneath this line, if it is not hidden already. A
    /// tombstone is a change readers see (the fact disappears), so it
    /// is reported as retracted.
    fn shadow(&mut self, fact: Fact, delta: &mut Delta) {
        let key = sort_key(&fact, self.facts.manifest());
        if self.shadowed.contains_key(&key) {
            return;
        }
        self.note(&fact, delta);
        self.shadowed.insert(key.clone(), fact.clone());
        Arc::make_mut(&mut self.tombstones).insert(key);
        delta.hidden.push(delta.retracted.len());
        delta.retracted.push(fact);
    }

    /// Stop hiding the fact under `key`, if it was hidden.
    fn lift(&mut self, key: &SortKey, delta: &mut Delta) {
        let Some(fact) = self.shadowed.get(key).cloned() else {
            return;
        };
        self.note(&fact, delta);
        self.shadowed.remove(key);
        Arc::make_mut(&mut self.tombstones).remove(key);
        delta.shown.push(delta.asserted.len());
        delta.asserted.push(fact);
    }

    /// Hold `fact` as `hold`: store or remove it, hide or show it,
    /// whichever of the two differ from how it is held now.
    fn restore(&mut self, fact: &Fact, hold: Hold, delta: &mut Delta) {
        let now = self.hold(fact, &sort_key(fact, self.facts.manifest()));
        if hold.stored && !now.stored {
            self.insert(fact.clone(), delta);
        } else if !hold.stored && now.stored {
            self.remove(fact, delta);
        }
        if hold.stored && self.facts.written(fact) != Some(hold.written) {
            self.facts.rewrite(fact, hold.written);
        }
        if hold.hidden && !now.hidden {
            self.shadow(fact.clone(), delta);
        } else if !hold.hidden && now.hidden {
            self.lift(&sort_key(fact, self.facts.manifest()), delta);
        }
    }

    /// Apply `instructions`, a batch, which names a cell's writes one after
    /// the other. Those of one cell are one question where they are of several
    /// kinds of value ([`Written::several`]): whether those it holds stand as
    /// they are ([`Cardinality::stands`]).
    fn apply(&mut self, instructions: Vec<Instruction>, delta: &mut Delta) {
        let same = |one: &Instruction, other: &Instruction| {
            let (one, other) = (one.fact(), other.fact());
            one.of == other.of && one.the == other.the
        };
        let mut stands = Vec::with_capacity(instructions.len());
        for cell in instructions.chunk_by(same) {
            let several = Written::several(cell.iter().map(Written::from));
            let held = several.then(|| {
                let rivals = self.facts.rivals(cell[0].fact());
                let standings = standings(&rivals);
                let claims = contending(&rivals, &standings);
                Cardinality::stands(claims, cell.iter().map(Written::from))
            });
            stands.extend(repeat_n(held, cell.len()));
        }
        for (instruction, stands) in instructions.into_iter().zip(stands) {
            self.write_one(instruction, stands, delta);
        }
    }

    /// Apply one write of a batch, of whose writes to the cell `stands` tells
    /// whether those the line holds stand as they are, where they are weighed
    /// together.
    fn write_one(&mut self, instruction: Instruction, stands: Option<bool>, delta: &mut Delta) {
        let lens = instruction.lens();
        match instruction {
            Instruction::Assert(fact, Cardinality::Many) => self.write(fact, delta),
            // A write under cardinality one: the row a read of its type
            // returns gives way to the value, as in the tree.
            Instruction::Assert(fact, Cardinality::One) | Instruction::AssertThrough(fact, _) => {
                let rivals = self.facts.rivals(&fact);
                let standings = standings(&rivals);
                let claims = contending(&rivals, &standings);
                let settled = match stands {
                    Some(stands) => Cardinality::settle_beside(claims, &fact.is, lens, stands),
                    None => Cardinality::settle(claims, &fact.is, lens),
                };
                match settled {
                    // The cell reads as the value already, as an integer 4
                    // written over a held 4.3: nothing is written, as in the
                    // tree, and the row keeps its number.
                    Settled::Held(_) => return,
                    Settled::Renews(held) => {
                        self.remove(&rivals[held].fact, delta);
                    }
                    Settled::Succeeds(newest) => {
                        if let Some(newest) = newest {
                            self.remove(&rivals[newest].fact, delta);
                        }
                    }
                }
                self.write(fact, delta);
            }
            Instruction::Retract(fact) => {
                if self.remove(&fact, delta) {
                    return;
                }
                // Not held here: hide it beneath.
                self.shadow(fact, delta);
            }
        }
    }

    /// What `changes` does to the line, a retraction as one of each fact
    /// held here that it takes ([`Changes::name_retracted`]). Where the line
    /// holds none it hides the value itself beneath: a commit, which reads
    /// what is beneath, names that fact before.
    fn instructions(&self, mut changes: Changes) -> Vec<Instruction> {
        for (the, of) in changes.cells_retracted_through() {
            changes.name_retracted(&the, &of, self.facts.values(&the, &of));
        }
        changes.into_instructions()
    }

    /// Read the rules anew where `delta` moved a rule's fact.
    fn forget_rules(&mut self, delta: &Delta) {
        let mut moved = delta.asserted.iter().chain(&delta.retracted);
        if moved.any(|fact| is_rule_attribute(&fact.the)) {
            self.rules = OnceLock::new();
        }
    }

    /// Name this line as one its last `instants` were undone in. The name is
    /// its own, and no line has it that got where this one stands by writes:
    /// what is undone may be only when a fact was written, which no move
    /// tells, and which a read of one value goes by.
    fn undone(&mut self, instants: usize) {
        self.sequence += 1;
        let mut named = Vec::with_capacity(49);
        named.extend(self.hash.as_bytes());
        named.extend(self.sequence.to_be_bytes());
        named.push(b'u');
        named.extend((instants as u64).to_be_bytes());
        self.hash = Blake3Hash::hash(&named);
        self.settled = self.hash.clone();
    }

    /// Mint an instant for a non-empty delta, advancing the sequence
    /// and the chained hash. Returns the instant, or `None` when
    /// nothing readers see changed.
    fn mint(&mut self, delta: Delta) -> Option<Instant> {
        if delta.is_empty() {
            return None;
        }
        self.forget_rules(&delta);
        self.sequence += 1;
        let mut chunks: Vec<Vec<u8>> =
            Vec::with_capacity(2 + delta.asserted.len() + delta.retracted.len());
        chunks.push(self.hash.as_bytes().to_vec());
        chunks.push(self.sequence.to_be_bytes().to_vec());
        // Storing a fact and lifting its tombstone both make it readable, and
        // the line then holds different facts, so the two are named apart.
        let moves = [
            (b'+', b'^', &delta.asserted, &delta.shown),
            (b'-', b'~', &delta.retracted, &delta.hidden),
        ];
        for (held, beneath, facts, places) in moves {
            let mut places = places.iter().peekable();
            for (at, fact) in facts.iter().enumerate() {
                let polarity = match places.next_if_eq(&&at) {
                    Some(_) => beneath,
                    None => held,
                };
                let (the, of, tail) = sort_key(fact, self.facts.manifest());
                let mut chunk = Vec::with_capacity(1 + the.len() + of.len() + tail.len() + 2);
                chunk.push(polarity);
                chunk.extend(the);
                chunk.push(0);
                chunk.extend(of);
                chunk.push(0);
                chunk.extend(tail);
                chunks.push(chunk);
            }
        }
        self.hash = Blake3Hash::hash_iter(chunks.iter().map(Vec::as_slice));
        if delta.renewed < delta.asserted.len() + delta.retracted.len() {
            self.settled = self.hash.clone();
        }
        Some(Instant {
            sequence: self.sequence,
            hash: self.hash.clone(),
            asserted: delta.asserted,
            retracted: delta.retracted,
            found: delta.found,
        })
    }
}

impl State {
    /// A line standing as `now`, with no instant in its ring.
    fn from(now: Frozen) -> Self {
        Self {
            now,
            log: VecDeque::new(),
        }
    }

    fn apply(&mut self, instructions: Vec<Instruction>, delta: &mut Delta) {
        self.now.apply(instructions, delta);
    }

    /// Mint an instant for a non-empty delta ([`Frozen::mint`]) and
    /// record it in the ring. Returns the instant, or `None` when
    /// nothing readers see changed.
    fn mint(&mut self, delta: Delta) -> Option<Instant> {
        let instant = self.now.mint(delta)?;
        if self.log.len() == LOG_CAPACITY {
            self.log.pop_front();
        }
        self.log.push_back(instant.clone());
        Some(instant)
    }
}

impl Ephemeral {
    /// What a row no commit has landed yet stands at, as a read of a line
    /// with it applied compares it ([`Moment::PENDING`]).
    pub(crate) fn pending() -> Standing {
        standing(Moment::PENDING)
    }

    /// An empty line.
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty line kept as a branch's session store: a stack reads the
    /// layers it builds from it, beside the primary's tree, so a write
    /// declaring a layer no stack can build (a `dialog.layer/type` a
    /// commit refuses) is refused with
    /// [`UnbuildableLayer`](DialogCorpusError::UnbuildableLayer) and
    /// nothing in its batch lands.
    pub(crate) fn session_store() -> Self {
        Self {
            guarded: true,
            ..Self::default()
        }
    }

    /// A line holding the facts of `changes` as one instant, with its
    /// asset changes dropped: what a query reads beside its lines, which
    /// is facts only. Lines built from equal batches carry equal
    /// revisions, so a cache keyed by the revision serves both.
    pub(crate) fn holding(mut changes: Changes) -> Self {
        changes.take_assets();
        let line = Self::new();
        {
            let mut state = line.state.write();
            let mut delta = Delta::unrecorded(Moment::PENDING);
            let instructions = state.now.instructions(changes);
            state.apply(instructions, &mut delta);
            state.mint(delta);
        }
        line
    }

    /// A new line holding this one's facts and tombstones with the
    /// facts of `changes` applied over them as one instant, its asset
    /// changes dropped. This line is left as it was. Copying the held
    /// facts costs less than re-keying them, so a line that adds a few
    /// facts to a larger one that is shared starts from a copy of it.
    /// The new line's revision chains from this one's, so lines built
    /// from the same line and equal batches carry equal revisions. The
    /// facts are writes no commit has landed ([`Moment::PENDING`]).
    pub(crate) fn extending(&self, changes: Changes) -> Self {
        self.extending_at(changes, Moment::PENDING)
    }

    /// [`extending`](Self::extending), the facts of `changes` written at
    /// `written`.
    pub(crate) fn extending_at(&self, mut changes: Changes, written: Moment) -> Self {
        changes.take_assets();
        let mut state = State::from(self.frozen());
        let mut delta = Delta::unrecorded(written);
        let instructions = state.now.instructions(changes);
        state.apply(instructions, &mut delta);
        state.mint(delta);
        Self {
            state: Arc::new(RwLock::new(state)),
            guarded: false,
        }
    }

    /// This line as it stood before `instants`, its most recent
    /// instants oldest first (see [`since`](Self::since)): a copy with
    /// each fact they moved held again as the instant that first moved
    /// it found it, newest instant first. What an instant found is
    /// recorded as it lands ([`Instant::found`]), so the copy is exact
    /// whatever the moves were: a fact stored over its own tombstone
    /// gets both back, one the line was cleared of gets back whatever
    /// of the two it had. This line is left as it was. The copy's revision
    /// is its own ([`Frozen::undone`]): it is not the one this line had
    /// then, and no line that made other writes has it.
    pub(crate) fn rewound(&self, instants: &[Instant]) -> Self {
        let mut state = State::from(self.frozen());
        let mut delta = Delta::unrecorded(Moment::default());
        for instant in instants.iter().rev() {
            for (fact, hold) in &instant.found {
                state.now.restore(fact, *hold, &mut delta);
            }
        }
        if !instants.is_empty() {
            state.now.forget_rules(&delta);
            state.now.undone(instants.len());
        }
        Self {
            state: Arc::new(RwLock::new(state)),
            guarded: false,
        }
    }

    /// Assert a statement: its asserts and replaces land in the store
    /// with the tree's semantics, its retracts remove or tombstone.
    /// Chainable; use [`apply`](Self::apply) to get the instant minted.
    ///
    /// A line holds facts only, so a statement that changes an asset is
    /// refused (see [`apply`](Self::apply)).
    pub fn assert<S: Statement>(&self, statement: S) -> Result<&Self, DialogCorpusError> {
        let mut changes = Changes::new();
        statement.assert(&mut changes);
        self.apply(changes)?;
        Ok(self)
    }

    /// Retract a statement: each of its facts is removed from the
    /// store if held here, and otherwise hidden beneath by a
    /// tombstone. Chainable. A statement that changes an asset is refused.
    pub fn retract<S: Statement>(&self, statement: S) -> Result<&Self, DialogCorpusError> {
        let mut changes = Changes::new();
        statement.retract(&mut changes);
        self.apply(changes)?;
        Ok(self)
    }

    /// Land a batch of instructions as one instant.
    ///
    /// Assets are stored only by a transaction's commit. A batch that
    /// changes one is refused with
    /// [`AssetsUnsupported`](DialogCorpusError::AssetsUnsupported) and
    /// nothing in it lands, rather than landing its facts and dropping its
    /// assets.
    pub fn apply(&self, changes: Changes) -> Result<Option<Instant>, DialogCorpusError> {
        self.apply_at(changes, Moment::next())
    }

    /// [`apply`](Self::apply) as part of the commit numbered `written`,
    /// which lands in other lines too.
    pub(crate) fn apply_at(
        &self,
        changes: Changes,
        written: Moment,
    ) -> Result<Option<Instant>, DialogCorpusError> {
        if changes.has_assets() {
            return Err(DialogCorpusError::AssetsUnsupported(
                "an ephemeral line".into(),
            ));
        }
        if changes.is_empty() {
            return Ok(None);
        }
        if self.guarded {
            refuse_unbuildable_layers(changes.iter())
                .map_err(|error| DialogCorpusError::UnbuildableLayer(error.to_string()))?;
        }
        Ok(self.land(changes, written))
    }

    /// Land `changes` as one instant, its facts written at `written`.
    fn land(&self, changes: Changes, written: Moment) -> Option<Instant> {
        let mut state = self.state.write();
        let mut delta = Delta::recorded(written);
        let instructions = state.now.instructions(changes);
        state.apply(instructions, &mut delta);
        state.mint(delta)
    }

    /// Land what [`export`](Self::export) took of a line as one instant,
    /// each cell's rows in the order they stood in there: the last of a
    /// cell is written at `written`, and each before it earlier.
    pub(crate) fn replay(
        &self,
        changes: Changes,
        written: Moment,
    ) -> Result<Option<Instant>, DialogCorpusError> {
        if self.guarded {
            refuse_unbuildable_layers(changes.iter())
                .map_err(|error| DialogCorpusError::UnbuildableLayer(error.to_string()))?;
        }
        let mut state = self.state.write();
        let mut delta = Delta::recorded(written);
        let mut cells: HashMap<(Relation, Entity), Vec<Fact>> = HashMap::new();
        for instruction in state.now.instructions(changes) {
            match instruction {
                Instruction::Assert(fact, Cardinality::Many) => cells
                    .entry((fact.the.clone(), fact.of.clone()))
                    .or_default()
                    .push(fact),
                other => state.now.write_one(other, None, &mut delta),
            }
        }
        for rows in cells.into_values() {
            for (rank, fact) in rows.into_iter().rev().enumerate() {
                delta.written = written.before(rank);
                state.now.write(fact, &mut delta);
            }
        }
        Ok(state.mint(delta))
    }

    /// [`apply`](Self::apply), with no layer declaration refused: what a
    /// test plants in a session store to stand for one another release
    /// wrote.
    #[cfg(test)]
    pub(crate) fn apply_unguarded(
        &self,
        changes: Changes,
    ) -> Result<Option<Instant>, DialogCorpusError> {
        if changes.is_empty() {
            return Ok(None);
        }
        Ok(self.land(changes, Moment::next()))
    }

    /// Land a batch of instructions as one instant that records
    /// something about the line rather than changing it: the revision
    /// moves, as for any instant, and the instant is read as any other
    /// is, but [`settled`](Self::settled) stays where it was. What a
    /// stack writes when it records its layers' revisions in its own
    /// layer, so the recording is not itself a move of that layer.
    pub(crate) fn record(&self, changes: Changes) -> Result<Option<Instant>, DialogCorpusError> {
        if changes.has_assets() {
            return Err(DialogCorpusError::AssetsUnsupported(
                "an ephemeral line".into(),
            ));
        }
        if changes.is_empty() {
            return Ok(None);
        }
        let mut state = self.state.write();
        let settled = state.now.settled.clone();
        let mut delta = Delta::recorded(Moment::next());
        let instructions = state.now.instructions(changes);
        state.apply(instructions, &mut delta);
        let instant = state.mint(delta);
        state.now.settled = settled;
        Ok(instant)
    }

    /// The line as it stands now, as a value that never changes: what
    /// every read of the line answers now, it answers after any later
    /// write. Taking one costs a few reference counts, whatever the line
    /// holds (see [`Frozen`]).
    pub fn frozen(&self) -> Frozen {
        self.state.read().now.clone()
    }

    /// The line's hash as of its last instant that changed what it reads: no
    /// record ([`record`](Self::record)), and no write of facts that stood
    /// as written already. The hash of its revision before the
    /// records that followed its last change, the all-zero hash for a
    /// line no instant but records has changed.
    pub(crate) fn settled(&self) -> Blake3Hash {
        self.state.read().now.settled()
    }

    /// Everything this line holds, as one batch: each tombstone as the
    /// retraction that hides its fact beneath, then each held fact as an
    /// assertion. The batch serializes (see [`Changes`]), so a session can
    /// outlive the process holding it: export, carry the bytes, and
    /// [`apply`](Self::apply) them to a successor's line, which reproduces
    /// both the facts and the tombstones as one instant. The rows of a cell
    /// come oldest first; applied, they are writes of one commit, of which
    /// none is the newer.
    pub fn export(&self) -> Changes {
        self.state.read().now.export()
    }

    /// Drop every fact and tombstone recorded for entities that fail
    /// `keep`, outright rather than by tombstoning. The
    /// garbage-collection primitive for per-client facts keyed by
    /// short-lived entities. Returns whether anything was dropped.
    pub fn retain_entities<F: FnMut(&Entity) -> bool>(&self, mut keep: F) -> bool {
        let mut state = self.state.write();
        let mut delta = Delta::recorded(Moment::default());
        let dropped: Vec<Fact> = state
            .now
            .facts
            .iter()
            .filter(|fact| !keep(&fact.of))
            .cloned()
            .collect();
        for fact in dropped {
            state.now.remove(&fact, &mut delta);
        }
        let lifted: Vec<SortKey> = state
            .now
            .shadowed
            .iter()
            .filter(|(_, fact)| !keep(&fact.of))
            .map(|(key, _)| key.clone())
            .collect();
        for key in lifted {
            state.now.lift(&key, &mut delta);
        }
        state.mint(delta).is_some()
    }

    /// Drop every fact and tombstone. Chainable.
    pub fn clear(&self) -> &Self {
        let mut state = self.state.write();
        let mut delta = Delta::recorded(Moment::default());
        let held: Vec<Fact> = state.now.facts.iter().cloned().collect();
        for fact in held {
            state.now.remove(&fact, &mut delta);
        }
        let lifted: Vec<SortKey> = state.now.shadowed.keys().cloned().collect();
        for key in lifted {
            state.now.lift(&key, &mut delta);
        }
        state.mint(delta);
        self
    }

    /// The hash of the rule facts this line holds and hides, or `None`
    /// when it has none (see [`Facts::rules`]). Kept until an instant
    /// changes a rule fact, so a line of plain facts answers at once.
    pub(crate) fn rules(&self) -> Option<Blake3Hash> {
        self.state.read().now.rules()
    }

    /// The line's identity now.
    pub fn revision(&self) -> EphemeralRevision {
        self.state.read().now.revision()
    }

    /// The instants minted after `sequence`, oldest first, or `None`
    /// when the ring no longer reaches back that far and a reader
    /// pinned there must recompute from the fold. An up-to-date pin
    /// yields an empty vector.
    pub fn since(&self, sequence: u64) -> Option<Vec<Instant>> {
        let state = self.state.read();
        if sequence >= state.now.sequence {
            return Some(Vec::new());
        }
        match state.log.front() {
            Some(oldest) if oldest.sequence > sequence + 1 => None,
            // An empty ring with a moved sequence cannot happen: every
            // sequence advance records an instant, and the ring only
            // drops from the front once full.
            None => None,
            Some(_) => Some(
                state
                    .log
                    .iter()
                    .filter(|instant| instant.sequence > sequence)
                    .cloned()
                    .collect(),
            ),
        }
    }

    /// Whether this line hides no fact beneath it.
    pub(crate) fn hides_nothing(&self) -> bool {
        self.state.read().now.tombstones.is_empty()
    }

    /// Whether this line may have changed a fact of one of `relations` since
    /// it was at `before`: also where that is no revision it went through, or
    /// one it no longer remembers.
    pub(crate) fn touched_since(
        &self,
        before: &EphemeralRevision,
        relations: &BTreeSet<Relation>,
    ) -> bool {
        self.touched_between(before, &self.revision(), relations)
    }

    /// [`touched_since`](Self::touched_since), of what the instants after
    /// `before` up to `after` changed and none that followed: also `true`
    /// where `after` is no revision this line remembers.
    pub(crate) fn touched_between(
        &self,
        before: &EphemeralRevision,
        after: &EphemeralRevision,
        relations: &BTreeSet<Relation>,
    ) -> bool {
        if before == after {
            return false;
        }
        let state = self.state.read();
        let started = EphemeralRevision {
            sequence: 0,
            hash: Blake3Hash::from([0; 32]),
        };
        let at = |instant: &Instant, revision: &EphemeralRevision| {
            instant.sequence == revision.sequence && instant.hash == revision.hash
        };
        let mut log = state.log.iter();
        // The instants after `before`, which the log holds or began with.
        let known = (*before == started && log.clone().next().is_some_and(|at| at.sequence == 1))
            || log.any(|instant| at(instant, before));
        if !known {
            return true;
        }
        for instant in log {
            let mut moved = instant.asserted.iter().chain(&instant.retracted);
            if moved.any(|fact| relations.contains(&fact.the)) {
                return true;
            }
            if at(instant, after) {
                return false;
            }
        }
        true
    }

    /// Sort keys of every fact this line hides beneath it, keyed under
    /// `manifest`: the format of the tree whose rows they are checked
    /// against. Shared when that is the store's own format, so a read
    /// never copies the set; keyed afresh under another.
    pub(crate) fn tombstones(&self, manifest: &Manifest) -> Arc<HashSet<SortKey>> {
        self.state.read().now.tombstones(manifest)
    }

    /// Whether the store holds no facts (tombstones aside).
    pub fn is_empty(&self) -> bool {
        self.state.read().now.is_empty()
    }

    /// The number of facts held.
    pub fn len(&self) -> usize {
        self.state.read().now.len()
    }

    /// The facts a selector matches, in the order a tree scan of the
    /// same selector would produce them under the store's own format.
    /// For rows merged with a tree's, see [`select`](Self::select).
    pub fn scan(&self, selector: &Selector<Constrained>) -> Vec<Fact> {
        self.state.read().now.scan(selector)
    }

    /// The values the cell `the` of `of` holds, the one a read returns last.
    pub(crate) fn values(&self, the: &Relation, of: &Entity) -> Vec<Value> {
        self.state.read().now.facts.values(the, of)
    }

    /// What `take` makes of each fact of attribute `the` this line holds, in
    /// entity order. The facts are read where they are held, under the lock
    /// `take` runs in, and the whole line is gone through: for a line of a
    /// few facts, such as what one query lays over its lines.
    pub(crate) fn each_of<T>(
        &self,
        the: &Relation,
        take: impl FnMut(&Fact) -> Option<T>,
    ) -> Vec<T> {
        let state = self.state.read();
        let facts = &state.now.facts;
        if !facts.holds_attribute(the) {
            return Vec::new();
        }
        let held = facts.iter().filter(|fact| fact.the == *the);
        held.filter_map(take).collect()
    }

    /// The facts a selector matches, in the order a scan of a tree
    /// written under `manifest` would produce them: what a query merges
    /// with that tree's rows. A fact's index keys differ between formats
    /// only in their value tail, so under another format than the
    /// store's own the rows are re-keyed, and only the order of values
    /// within a cell can change.
    pub fn select(&self, selector: &Selector<Constrained>, manifest: &Manifest) -> Vec<Fact> {
        self.state.read().now.select(selector, manifest)
    }

    /// [`select`](Self::select) over a window shared with the other
    /// stores one read meets.
    pub(crate) fn select_within(&self, window: &Window<'_>, manifest: &Manifest) -> Vec<Row> {
        self.state.read().now.select_within(window, manifest)
    }
}

/// The reads of a line, answered from the state they read: the live
/// line reads its current one, under its lock, and a [`Frozen`] value
/// the one it was taken at. See the matching methods of [`Ephemeral`].
impl From<Frozen> for Ephemeral {
    /// A line of its own that stands as `line` did, at its revision and
    /// with none of its instants: a write into the line `line` was taken of
    /// never reaches it.
    fn from(line: Frozen) -> Self {
        Self {
            state: Arc::new(RwLock::new(State::from(line))),
            guarded: false,
        }
    }
}

impl Frozen {
    /// The line's identity as of this value.
    pub fn revision(&self) -> EphemeralRevision {
        EphemeralRevision {
            sequence: self.sequence,
            hash: self.hash.clone(),
        }
    }

    /// See [`Ephemeral::settled`].
    pub(crate) fn settled(&self) -> Blake3Hash {
        self.settled.clone()
    }

    /// Everything the line held, as one batch: see [`Ephemeral::export`].
    pub fn export(&self) -> Changes {
        let mut changes = Changes::new();
        for fact in self.shadowed.values() {
            changes.dissociate(fact.the.clone(), fact.of.clone(), fact.is.clone());
        }
        // The rows of a cell lie together in the entity order.
        let mut cell: Vec<&Row> = Vec::new();
        for row in self.facts.rows() {
            if cell
                .first()
                .is_some_and(|held| held.fact.of != row.fact.of || held.fact.the != row.fact.the)
            {
                export_cell(&mut cell, &mut changes);
            }
            cell.push(row);
        }
        export_cell(&mut cell, &mut changes);
        changes
    }

    /// See [`Ephemeral::rules`].
    pub(crate) fn rules(&self) -> Option<Blake3Hash> {
        self.rules
            .get_or_init(|| self.facts.rules(self.shadowed.values()))
            .clone()
    }

    /// See [`Ephemeral::tombstones`].
    pub(crate) fn tombstones(&self, manifest: &Manifest) -> Arc<HashSet<SortKey>> {
        if manifest == self.facts.manifest() {
            return self.tombstones.clone();
        }
        Arc::new(
            self.shadowed
                .values()
                .map(|fact| sort_key(fact, manifest))
                .collect(),
        )
    }

    /// Whether the line held no facts (tombstones aside).
    pub fn is_empty(&self) -> bool {
        self.facts.is_empty()
    }

    /// The number of facts the line held.
    pub fn len(&self) -> usize {
        self.facts.len()
    }

    /// See [`Ephemeral::scan`].
    pub fn scan(&self, selector: &Selector<Constrained>) -> Vec<Fact> {
        self.facts.scan(selector)
    }

    /// See [`Ephemeral::select`].
    pub fn select(&self, selector: &Selector<Constrained>, manifest: &Manifest) -> Vec<Fact> {
        self.facts.select(selector, manifest)
    }

    /// See [`Ephemeral::select_within`].
    pub(crate) fn select_within(&self, window: &Window<'_>, manifest: &Manifest) -> Vec<Row> {
        self.facts.select_within(window, manifest)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use dialog_corpus::Value;
    use dialog_query::the;
    use std::collections::BTreeSet;

    fn fact(of: &str, the_: &str, is: &str) -> Fact {
        Fact {
            the: the_.parse().expect("attribute"),
            of: of.parse().expect("entity"),
            is: Value::String(is.into()),
        }
    }

    /// A raw fact as a statement.
    struct Claim(Fact);

    impl Statement for Claim {
        fn assert(self, update: &mut impl dialog_corpus::Update) {
            update.associate(
                self.0.the,
                self.0.of,
                self.0.is,
                dialog_corpus::Cardinality::Many,
            );
        }

        fn retract(self, update: &mut impl dialog_corpus::Update) {
            update.dissociate(self.0.the, self.0.of, self.0.is);
        }
    }

    fn claim(of: &str, the_: &str, is: &str) -> Claim {
        Claim(fact(of, the_, is))
    }

    fn values(line: &Ephemeral, of: &str, the_: &str) -> Vec<Value> {
        let selector = Selector::new()
            .of(of.parse().expect("entity"))
            .the(the_.parse().expect("attribute"));
        line.scan(&selector).into_iter().map(|f| f.is).collect()
    }

    /// An in-memory line reads a bound below an attribute as a tree does:
    /// under one entity, the facts whose attribute sorts below the bound,
    /// without the one at it; with no entity, the attribute index below it.
    #[dialog_common::test]
    fn it_scans_below_an_attribute_as_a_tree_does() -> anyhow::Result<()> {
        let line = Ephemeral::new();
        for (of, the_, is) in [
            ("id:a", "chat.channel/name", "general"),
            ("id:a", "chat.channel.log/n1", "one"),
            ("id:a", "chat.channel.log/n2", "two"),
            ("id:a", "chat.channel.log/n3", "three"),
            ("id:a", "chat.channel.zone/n2", "zone"),
            ("id:b", "chat.channel.log/n2", "other"),
        ] {
            line.assert(claim(of, the_, is))?;
        }
        let read = |selector: Selector<Constrained>| -> Vec<String> {
            line.scan(&selector)
                .into_iter()
                .map(|fact| format!("{} {}", fact.of, fact.the))
                .collect()
        };
        let of =
            || -> anyhow::Result<Selector<Constrained>> { Ok(Selector::new().of("id:a".parse()?)) };
        assert_eq!(
            read(
                of()?
                    .with_domain(&"chat.channel.log".parse()?)
                    .the_less_than("chat.channel.log/n3")
            ),
            vec!["id:a chat.channel.log/n1", "id:a chat.channel.log/n2"]
        );
        assert_eq!(
            read(of()?.the_less_than("chat.channel.log/n2")),
            vec!["id:a chat.channel.log/n1"]
        );
        let mut indexed = read(
            Selector::new()
                .the_starting_with("chat.channel.log/")
                .the_less_than("chat.channel.log/n3"),
        );
        indexed.sort();
        assert_eq!(
            indexed,
            vec![
                "id:a chat.channel.log/n1",
                "id:a chat.channel.log/n2",
                "id:b chat.channel.log/n2"
            ]
        );
        Ok(())
    }

    #[dialog_common::test]
    fn it_asserts_idempotently_and_succeeds_per_cell() {
        let line = Ephemeral::new();
        line.assert(
            the!("person/name")
                .of("id:a".parse().unwrap())
                .is("A".to_string()),
        )
        .unwrap();
        let first = &line.since(0).expect("in the ring")[0];
        assert_eq!(first.sequence, 1);
        assert_eq!(first.asserted, vec![fact("id:a", "person/name", "A")]);
        line.assert(
            the!("person/name")
                .of("id:a".parse().unwrap())
                .is("A".to_string()),
        )
        .unwrap();
        assert_eq!(
            line.revision().sequence,
            2,
            "re-asserting a held fact writes it again: a read across lines may return it now"
        );
        assert_eq!(line.settled(), first.hash, "the line reads as before");
        assert_eq!(line.len(), 1);

        // A second value accumulates; a write under `last` succeeds the
        // one transient the read elects and leaves the other.
        line.assert(
            the!("person/name")
                .of("id:a".parse().unwrap())
                .is("B".to_string()),
        )
        .unwrap();
        assert_eq!(values(&line, "id:a", "person/name").len(), 2);
        let mut changes = Changes::new();
        changes.associate(
            "person/name".parse().unwrap(),
            "id:a".parse().unwrap(),
            Value::String("C".into()),
            dialog_corpus::Cardinality::One,
        );
        let succeeded = line.apply(changes).unwrap().expect("the write mints");
        assert_eq!(succeeded.retracted.len(), 1);
        assert_eq!(succeeded.asserted, vec![fact("id:a", "person/name", "C")]);
        let after = values(&line, "id:a", "person/name");
        assert_eq!(after.len(), 2);
        assert!(after.contains(&Value::String("C".into())));
        assert_eq!(line.revision().sequence, 4);
    }

    /// A read naming an attribute is answered from the count of facts
    /// held per attribute when the store holds none of it, so the count
    /// must follow every write: a replace under cardinality one (the
    /// session write), a retract of the attribute's last fact and its
    /// re-assert, a tombstone over a fact held only beneath, and the
    /// lift of everything by `clear`.
    #[dialog_common::test]
    fn it_reads_an_attribute_through_every_write_to_it() {
        let names = |line: &Ephemeral| -> Vec<Value> {
            line.scan(&Selector::new().the("person/name".parse().unwrap()))
                .into_iter()
                .map(|fact| fact.is)
                .collect()
        };
        let roles =
            |line: &Ephemeral| line.scan(&Selector::new().the("person/role".parse().unwrap()));
        let line = Ephemeral::new();
        line.assert(claim("id:a", "person/name", "A")).unwrap();
        assert_eq!(names(&line), vec![Value::String("A".into())]);

        let mut replace = Changes::new();
        replace.associate(
            "person/name".parse().unwrap(),
            "id:a".parse().unwrap(),
            Value::String("B".into()),
            dialog_corpus::Cardinality::One,
        );
        line.apply(replace).unwrap();
        assert_eq!(
            names(&line),
            vec![Value::String("B".into())],
            "a replace removes the value it succeeds and holds its own"
        );

        line.retract(claim("id:a", "person/name", "B")).unwrap();
        assert!(names(&line).is_empty(), "the attribute's last fact is gone");
        line.assert(claim("id:a", "person/name", "C")).unwrap();
        assert_eq!(
            names(&line),
            vec![Value::String("C".into())],
            "a re-assert after the last retract is read"
        );

        line.retract(claim("id:b", "person/role", "Engineer"))
            .unwrap();
        assert!(roles(&line).is_empty(), "a tombstone holds no fact");
        assert_eq!(names(&line), vec![Value::String("C".into())]);

        line.clear();
        assert!(names(&line).is_empty() && roles(&line).is_empty());
        line.assert(claim("id:b", "person/role", "Engineer"))
            .unwrap();
        assert_eq!(roles(&line).len(), 1, "an assert after the lift is read");
    }

    #[dialog_common::test]
    fn it_exports_held_facts_and_tombstones_for_another_line() {
        let source = Ephemeral::new();
        source
            .assert(
                the!("person/name")
                    .of("id:a".parse().unwrap())
                    .is("A".to_string()),
            )
            .unwrap();
        source
            .assert(
                the!("person/name")
                    .of("id:a".parse().unwrap())
                    .is("Ann".to_string()),
            )
            .unwrap();
        source
            .retract(
                the!("person/name")
                    .of("id:b".parse().unwrap())
                    .is("B".to_string()),
            )
            .unwrap();

        let exported = source.export();
        let target = Ephemeral::new();
        let restored = target.apply(exported).unwrap().expect("a restore mints");
        assert_eq!(
            restored.sequence, 1,
            "the whole session lands as one instant"
        );
        assert_eq!(target.len(), source.len(), "each held fact once");
        assert_eq!(
            values(&target, "id:a", "person/name"),
            values(&source, "id:a", "person/name")
        );
        assert_eq!(
            *target.tombstones(&Manifest::default()),
            *source.tombstones(&Manifest::default()),
            "the tombstone hiding id:b travels too"
        );
    }

    #[dialog_common::test]
    fn it_removes_held_facts_and_tombstones_absent_ones() {
        let line = Ephemeral::new();
        line.assert(
            the!("person/name")
                .of("id:a".parse().unwrap())
                .is("A".to_string()),
        )
        .unwrap();
        line.retract(
            the!("person/name")
                .of("id:a".parse().unwrap())
                .is("A".to_string()),
        )
        .unwrap();
        let removed = &line.since(1).expect("in the ring")[0];
        assert_eq!(removed.retracted, vec![fact("id:a", "person/name", "A")]);
        assert!(line.is_empty());
        assert!(
            line.tombstones(&Manifest::default()).is_empty(),
            "a held fact is removed, not shadowed"
        );

        line.retract(
            the!("person/name")
                .of("id:b".parse().unwrap())
                .is("B".to_string()),
        )
        .unwrap();
        let shadowed = &line.since(2).expect("a tombstone is a visible change")[0];
        assert_eq!(shadowed.retracted, vec![fact("id:b", "person/name", "B")]);
        assert_eq!(line.tombstones(&Manifest::default()).len(), 1);
        line.retract(
            the!("person/name")
                .of("id:b".parse().unwrap())
                .is("B".to_string()),
        )
        .unwrap();
        assert_eq!(
            line.revision().sequence,
            3,
            "a standing tombstone changes nothing"
        );

        line.clear();
        let lifted = &line.since(3).expect("lifting a tombstone is visible")[0];
        assert_eq!(lifted.asserted, vec![fact("id:b", "person/name", "B")]);
        assert!(line.tombstones(&Manifest::default()).is_empty());
    }

    #[dialog_common::test]
    fn it_scans_in_tree_order_for_every_selector_shape() {
        let line = Ephemeral::new();
        for (of, the_, is) in [
            ("id:b", "person/name", "Bob"),
            ("id:a", "person/name", "Alice"),
            ("id:a", "person/role", "Admin"),
            ("id:c", "person/role", "Admin"),
        ] {
            line.assert(claim(of, the_, is)).unwrap();
        }
        // Attribute scan: entity order within the attribute.
        let by_attr: Vec<String> = line
            .scan(&Selector::new().the("person/name".parse().unwrap()))
            .into_iter()
            .map(|f| f.of.to_string())
            .collect();
        assert_eq!(by_attr, vec!["id:a", "id:b"]);
        // Entity scan: attribute order within the entity.
        let by_entity: Vec<String> = line
            .scan(&Selector::new().of("id:a".parse().unwrap()))
            .into_iter()
            .map(|f| f.the.to_string())
            .collect();
        assert_eq!(by_entity, vec!["person/name", "person/role"]);
        // Value scan: every entity holding the value.
        let by_value: Vec<String> = line
            .scan(
                &Selector::new()
                    .the("person/role".parse().unwrap())
                    .is(Value::String("Admin".into())),
            )
            .into_iter()
            .map(|f| f.of.to_string())
            .collect();
        assert_eq!(by_value, vec!["id:a", "id:c"]);
        // Exact triple.
        assert_eq!(
            line.scan(
                &Selector::new()
                    .of("id:b".parse().unwrap())
                    .the("person/name".parse().unwrap())
                    .is(Value::String("Bob".into()))
            )
            .len(),
            1
        );
        assert_eq!(line.len(), 4);
    }

    /// An in-memory store reads an attribute range as a tree does: the
    /// facts of the entity between the bounds, without the attribute at
    /// an exclusive bound.
    #[dialog_common::test]
    fn it_scans_an_attribute_range_as_a_tree_does() {
        let line = Ephemeral::new();
        for (of, the_, is) in [
            ("id:a", "chat.channel/name", "general"),
            ("id:a", "chat.channel.log/n1", "one"),
            ("id:a", "chat.channel.log/n2", "two"),
            ("id:a", "chat.channel.log/n3", "three"),
            ("id:a", "chat.channel.zone/n2", "zone"),
            ("id:b", "chat.channel.log/n2", "other"),
        ] {
            line.assert(claim(of, the_, is)).unwrap();
        }
        let read = |selector: Selector<Constrained>| -> Vec<String> {
            line.scan(&selector)
                .into_iter()
                .map(|fact| format!("{} {}", fact.of, fact.the))
                .collect()
        };
        let of = || Selector::new().of("id:a".parse().unwrap());
        assert_eq!(
            read(
                of().the_at_least("chat.channel.log/n1")
                    .the_less_than("chat.channel.log/n3")
            ),
            vec!["id:a chat.channel.log/n1", "id:a chat.channel.log/n2"]
        );
        assert_eq!(
            read(
                of().the_greater_than("chat.channel.log/n1")
                    .the_at_most("chat.channel.log/n3")
            ),
            vec!["id:a chat.channel.log/n2", "id:a chat.channel.log/n3"]
        );
        // With no entity the range is of the attribute index.
        assert_eq!(
            read(
                Selector::new()
                    .the_at_least("chat.channel.log/n2")
                    .the_less_than("chat.channel.log/n3")
            ),
            vec!["id:a chat.channel.log/n2", "id:b chat.channel.log/n2"]
        );
    }

    #[dialog_common::test]
    fn it_reports_instants_since_a_pin_and_gaps_past_the_ring() {
        let line = Ephemeral::new();
        assert_eq!(line.since(0), Some(Vec::new()));
        line.assert(claim("id:a", "person/name", "A")).unwrap();
        line.assert(claim("id:b", "person/name", "B")).unwrap();
        let since = line.since(0).expect("within the ring");
        assert_eq!(since.len(), 2);
        assert_eq!(since[0].sequence, 1);
        assert_eq!(since[1].asserted, vec![fact("id:b", "person/name", "B")]);
        assert_eq!(line.since(1).expect("within the ring").len(), 1);
        assert_eq!(line.since(2), Some(Vec::new()));

        for index in 0..LOG_CAPACITY {
            line.assert(claim(&format!("id:{index}"), "person/tag", "x"))
                .unwrap();
        }
        assert!(
            line.since(1).is_none(),
            "a pin older than the ring must recompute"
        );
        let head = line.revision().sequence;
        assert_eq!(line.since(head - 1).expect("the newest instant").len(), 1);
    }

    #[dialog_common::test]
    fn it_chains_the_hash_through_instants() {
        let a = Ephemeral::new();
        let b = Ephemeral::new();
        assert_eq!(a.revision(), b.revision());
        a.assert(claim("id:a", "person/name", "A")).unwrap();
        b.assert(claim("id:a", "person/name", "A")).unwrap();
        assert_eq!(a.revision(), b.revision(), "same instants, same identity");
        b.assert(claim("id:b", "person/name", "B")).unwrap();
        assert_ne!(a.revision(), b.revision());
        let before = b.revision();
        b.retract(claim("id:c", "person/name", "C")).unwrap();
        let hidden = b.revision();
        assert_ne!(hidden, before);
        b.retract(claim("id:c", "person/name", "C")).unwrap();
        assert_eq!(b.revision(), hidden, "a no-op mints nothing");
    }

    /// A line that stopped hiding a fact and one that stored it both made it
    /// readable, and hold different facts, so they have two names (#1900):
    /// where the hiding was undone, and where it was cleared.
    #[dialog_common::test]
    fn it_names_a_fact_shown_again_and_one_stored_apart() {
        let hiding = || {
            let line = Ephemeral::new();
            line.retract(claim("id:a", "person/name", "A")).unwrap();
            line
        };
        let written = hiding();
        written.assert(claim("id:a", "person/name", "A")).unwrap();
        let cleared = hiding();
        cleared.clear();
        let hidden = hiding();
        let undone = hidden.rewound(&hidden.since(0).expect("in the ring"));

        assert_eq!(values(&written, "id:a", "person/name").len(), 1);
        for (line, how) in [(&cleared, "cleared"), (&undone, "undone")] {
            assert!(line.is_empty(), "{how}");
            assert_eq!(line.revision().sequence, 2, "{how}");
            assert_ne!(line.revision(), written.revision(), "{how}");
        }

        let again = hiding();
        again.assert(claim("id:a", "person/name", "A")).unwrap();
        assert_eq!(again.revision(), written.revision(), "the same writes");
        let same = hidden.rewound(&hidden.since(0).expect("in the ring"));
        assert_eq!(same.revision(), undone.revision(), "undone alike");
    }

    /// Undoing a write of a fact the line held already moves no fact, and
    /// still changes which value a read of one returns: the line undone has
    /// not the name of the line as it stands (#1900).
    #[dialog_common::test]
    fn it_names_a_line_apart_whose_newest_value_is_undone() {
        let line = Ephemeral::new();
        let newest = |line: &Ephemeral| {
            let cell = line.state.read().now.facts.cell(
                &"id:a".parse().expect("entity"),
                &"person/name".parse().expect("attribute"),
            );
            let newest = cell.into_iter().max_by_key(|row| row.written);
            newest.expect("a value").fact.is
        };
        let many = |value: &str| {
            let mut changes = Changes::new();
            changes.associate(
                "person/name".parse().expect("attribute"),
                "id:a".parse().expect("entity"),
                Value::String(value.into()),
                Cardinality::Many,
            );
            changes
        };
        for value in ["A", "B", "A"] {
            line.apply(many(value)).unwrap();
        }
        let undone = line.rewound(&line.since(2).expect("in the ring"));
        assert_eq!(newest(&line), Value::String("A".into()));
        assert_eq!(newest(&undone), Value::String("B".into()));
        assert_ne!(undone.revision(), line.revision());
    }

    #[dialog_common::test]
    fn it_retains_entities_and_reports_the_drop() {
        let line = Ephemeral::new();
        line.assert(claim("site:1", "site/path", "/a")).unwrap();
        line.assert(claim("site:2", "site/path", "/b")).unwrap();
        line.retract(claim("doc:1", "doc/title", "T")).unwrap();
        let pinned = line.revision().sequence;
        assert!(line.retain_entities(|entity| entity.to_string() != "site:1"));
        let dropped = &line.since(pinned).expect("in the ring")[0];
        assert_eq!(dropped.retracted, vec![fact("site:1", "site/path", "/a")]);
        assert!(
            dropped.asserted.is_empty(),
            "the doc tombstone is unrelated"
        );
        assert_eq!(line.len(), 1);
        assert_eq!(line.tombstones(&Manifest::default()).len(), 1);
        assert!(
            !line.retain_entities(|_| true),
            "keeping everything changes nothing"
        );
    }

    #[dialog_common::test]
    fn it_shares_the_store_across_clones() {
        let line = Ephemeral::new();
        let handle = line.clone();
        handle.assert(claim("id:a", "person/name", "A")).unwrap();
        assert_eq!(line.len(), 1);
        assert_eq!(line.revision(), handle.revision());
    }

    /// Reads for a tree of another format are keyed under that format:
    /// a value that spills there and inlines here gets a different sort
    /// key, and the tombstone set and row order follow the reader's
    /// manifest, not the store's own.
    #[dialog_common::test]
    fn it_keys_reads_under_the_readers_manifest() {
        let spilling = Manifest {
            inline_n: 8,
            ..Manifest::default()
        };
        let long = "x".repeat(64);
        let hidden = fact("id:a", "person/bio", &long);
        let line = Ephemeral::new();
        line.retract(claim("id:a", "person/bio", &long)).unwrap();
        line.assert(claim("id:b", "person/bio", &long)).unwrap();
        line.assert(claim("id:b", "person/bio", "short")).unwrap();

        let own = line.tombstones(&Manifest::default());
        let theirs = line.tombstones(&spilling);
        assert!(own.contains(&sort_key(&hidden, &Manifest::default())));
        assert!(theirs.contains(&sort_key(&hidden, &spilling)));
        assert_ne!(
            *own, *theirs,
            "a spilled value keys differently from an inline one"
        );
        assert!(
            Arc::ptr_eq(&own, &line.tombstones(&Manifest::default())),
            "the store's own format shares its set"
        );

        let selector = Selector::new().of("id:b".parse().unwrap());
        let rows: Vec<Vec<u8>> = line
            .select(&selector, &spilling)
            .iter()
            .map(|row| sort_key(row, &spilling).2)
            .collect();
        let mut sorted = rows.clone();
        sorted.sort();
        assert_eq!(rows, sorted, "rows come out in the reader's key order");
        assert_eq!(line.select(&selector, &spilling).len(), 2);
    }

    /// A line holds facts only: a batch that changes an asset is refused
    /// whole, facts and all, rather than landing without the asset.
    #[dialog_common::test]
    fn it_refuses_a_batch_that_changes_an_asset() {
        let line = Ephemeral::new();
        let before = line.revision();
        let asset = dialog_corpus::Asset::from(b"not a fact".to_vec());

        let mut changes = Changes::new();
        the!("person/name")
            .of("id:a".parse().unwrap())
            .is("A".to_string())
            .assert(&mut changes);
        asset.clone().assert(&mut changes);
        assert!(matches!(
            line.apply(changes),
            Err(DialogCorpusError::AssetsUnsupported(_))
        ));
        assert!(matches!(
            line.assert(asset.clone()),
            Err(DialogCorpusError::AssetsUnsupported(_))
        ));
        assert!(matches!(
            line.retract(asset),
            Err(DialogCorpusError::AssetsUnsupported(_))
        ));

        assert_eq!(line.len(), 0, "nothing in the batch landed");
        assert_eq!(line.revision(), before, "no instant was minted");
    }

    /// A line holding a batch is named by what the batch holds: lines
    /// built from equal batches carry equal revisions, so a cache keyed
    /// by a query overlay's revision serves every query folding in the
    /// same facts, and a different batch carries a different revision.
    /// The batch's asset changes are dropped, since a read sees facts
    /// only, and its retracts hide the facts beneath.
    #[dialog_common::test]
    fn it_names_a_held_batch_by_its_facts() {
        let batch = |name: &str| {
            let mut changes = Changes::new();
            the!("person/name")
                .of("id:a".parse().unwrap())
                .is(name.to_string())
                .assert(&mut changes);
            claim("id:b", "person/name", "B").retract(&mut changes);
            dialog_corpus::Asset::from(b"not a fact".to_vec()).assert(&mut changes);
            changes
        };

        let first = Ephemeral::holding(batch("A"));
        let second = Ephemeral::holding(batch("A"));
        assert_eq!(first.revision(), second.revision());
        assert_ne!(first.revision(), Ephemeral::holding(batch("Z")).revision());

        assert_eq!(
            values(&first, "id:a", "person/name"),
            vec![Value::String("A".into())]
        );
        assert_eq!(first.len(), 1, "the asset change is dropped");
        assert!(
            first.tombstones(&Manifest::default()).contains(&sort_key(
                &fact("id:b", "person/name", "B"),
                &Manifest::default()
            )),
            "the retract hides the fact beneath"
        );
    }

    /// What a plain model of a line holds: the facts stored in it and
    /// the facts it hides beneath it, each a set of triples.
    #[derive(Clone, Debug, Default)]
    struct Model {
        stored: BTreeSet<(String, String, String)>,
        hidden: BTreeSet<(String, String, String)>,
    }

    const ENTITIES: u64 = 12;
    const ATTRIBUTES: [&str; 3] = ["person/name", "person/role", "person/team"];
    const VALUES: u64 = 4;

    /// Every read a frozen line answers, compared with the model it
    /// was taken at: its size, each entity's, attribute's and value's
    /// scan, its tombstones and its export.
    fn agrees(frozen: &Frozen, model: &Model) {
        let triple = |fact: &Fact| {
            let Value::String(is) = &fact.is else {
                panic!("a string value");
            };
            (fact.of.to_string(), fact.the.to_string(), is.clone())
        };
        assert_eq!(frozen.len(), model.stored.len());
        assert_eq!(frozen.is_empty(), model.stored.is_empty());
        for entity in 0..ENTITIES {
            let of = format!("id:{entity}");
            let rows: Vec<_> = frozen
                .scan(&Selector::new().of(of.parse().unwrap()))
                .iter()
                .map(triple)
                .collect();
            let expected: Vec<_> = model.stored.iter().filter(|t| t.0 == of).cloned().collect();
            let mut sorted = rows.clone();
            sorted.sort();
            assert_eq!(sorted, expected, "the facts of {of}");
        }
        for the in ATTRIBUTES {
            let rows = frozen.scan(&Selector::new().the(the.parse().unwrap()));
            assert_eq!(
                rows.len(),
                model.stored.iter().filter(|t| t.1 == the).count(),
                "the facts of {the}"
            );
            for value in 0..VALUES {
                let is = format!("v{value}");
                let rows = frozen.scan(
                    &Selector::new()
                        .the(the.parse().unwrap())
                        .is(Value::String(is.clone())),
                );
                assert_eq!(
                    rows.len(),
                    model
                        .stored
                        .iter()
                        .filter(|t| t.1 == the && t.2 == is)
                        .count()
                );
            }
        }
        let hidden: HashSet<SortKey> = model
            .hidden
            .iter()
            .map(|(of, the_, is)| sort_key(&fact(of, the_, is), &Manifest::default()))
            .collect();
        assert_eq!(*frozen.tombstones(&Manifest::default()), hidden);
        let exported = Ephemeral::new();
        exported.apply(frozen.export()).unwrap();
        assert_eq!(exported.len(), model.stored.len());
        assert_eq!(
            exported.tombstones(&Manifest::default()).len(),
            hidden.len()
        );
    }

    /// A frozen line answers as the line did when it was taken, after
    /// any number of later writes, retractions, tombstones and drops:
    /// a few hundred seeded steps, a value taken every few, each held
    /// to a plain model of the line as of its taking.
    #[dialog_common::test]
    fn it_keeps_a_frozen_line_as_the_line_stood() {
        let mut rng = chunks::tests::Xorshift::new(11);
        let line = Ephemeral::new();
        let mut model = Model::default();
        let mut held: Vec<(Frozen, Model, EphemeralRevision)> = Vec::new();
        for step in 0..600 {
            let triple = (
                format!("id:{}", rng.below(ENTITIES)),
                ATTRIBUTES[rng.below(ATTRIBUTES.len() as u64) as usize].to_string(),
                format!("v{}", rng.below(VALUES)),
            );
            let (of, the_, is) = (&triple.0, &triple.1, &triple.2);
            match rng.below(100) {
                0..55 => {
                    line.assert(claim(of, the_, is)).unwrap();
                    model.stored.insert(triple);
                }
                55..96 => {
                    line.retract(claim(of, the_, is)).unwrap();
                    if !model.stored.remove(&triple) {
                        model.hidden.insert(triple);
                    }
                }
                96..99 => {
                    let gone = format!("id:{}", rng.below(ENTITIES));
                    line.retain_entities(|entity| entity.to_string() != gone);
                    model.stored.retain(|t| t.0 != gone);
                    model.hidden.retain(|t| t.0 != gone);
                }
                _ => {
                    line.clear();
                    model = Model::default();
                }
            }
            if step % 5 == 0 {
                held.push((line.frozen(), model.clone(), line.revision()));
            }
        }
        agrees(&line.frozen(), &model);
        for (frozen, model, revision) in &held {
            assert_eq!(frozen.revision(), *revision);
            agrees(frozen, model);
        }
    }

    /// Taking a frozen line copies nothing: it shares the line's every
    /// chunk of facts, its tombstones and its counts. A write after it
    /// copies only the chunks it changes into the line, and leaves the
    /// frozen value's own parts as they were.
    #[dialog_common::test]
    fn it_freezes_a_line_without_copying_it() {
        let line = Ephemeral::new();
        for index in 0..500 {
            line.assert(claim(&format!("id:{index}"), "person/name", "A"))
                .unwrap();
        }
        line.retract(claim("id:hidden", "person/name", "B"))
            .unwrap();
        let frozen = line.frozen();
        {
            let state = line.state.read();
            let (shared, total) = frozen.facts.map.shared_with(&state.now.facts.map);
            assert_eq!(shared, total, "every chunk is shared");
            assert!(total > 10, "fifteen hundred entries span many chunks");
            assert!(Arc::ptr_eq(&frozen.tombstones, &state.now.tombstones));
            let parts = |frozen: &Frozen| {
                (
                    frozen.facts.attributes.clone().expect("counted"),
                    frozen.shadowed.0.clone().expect("hidden"),
                )
            };
            let (attributes, shadowed) = parts(&frozen);
            let (live_attributes, live_shadowed) = parts(&state.now);
            assert!(Arc::ptr_eq(&attributes, &live_attributes));
            assert!(Arc::ptr_eq(&shadowed, &live_shadowed));
        }
        let tombstones = frozen.tombstones.clone();

        line.assert(claim("id:new", "person/name", "A")).unwrap();
        {
            let state = line.state.read();
            let (shared, total) = frozen.facts.map.shared_with(&state.now.facts.map);
            assert!(
                shared + 3 >= total,
                "a fact's three keys copy at most three chunks: {shared} of {total} shared"
            );
            assert!(
                Arc::ptr_eq(&frozen.tombstones, &state.now.tombstones),
                "a fact write leaves the tombstones shared"
            );
        }
        line.retract(claim("id:other", "person/name", "C")).unwrap();
        assert!(
            Arc::ptr_eq(&frozen.tombstones, &tombstones),
            "a tombstone placed after copies the line's set, not the frozen one"
        );
        assert_eq!(frozen.len(), 500);
        assert_eq!(frozen.tombstones(&Manifest::default()).len(), 1);
        assert_eq!(line.len(), 501);
        assert_eq!(line.tombstones(&Manifest::default()).len(), 2);
    }

    /// The ring answers across its capacity as it always has: the
    /// instants after a pin within its reach, oldest first, and `None`
    /// past it. Within its reach, rewinding the line by them gives back
    /// the line a frozen value taken at the pin holds.
    #[dialog_common::test]
    fn it_reaches_back_the_ring_to_the_frozen_lines() {
        let line = Ephemeral::new();
        let mut held = vec![line.frozen()];
        let total = LOG_CAPACITY as u64 + 40;
        for index in 0..total {
            if index % 3 == 2 {
                line.retract(claim(&format!("id:{}", index - 1), "person/tag", "x"))
                    .unwrap();
            } else {
                line.assert(claim(&format!("id:{index}"), "person/tag", "x"))
                    .unwrap();
            }
            held.push(line.frozen());
        }
        let head = line.revision().sequence;
        assert_eq!(head, total);
        for (sequence, frozen) in held.iter().enumerate() {
            let sequence = sequence as u64;
            assert_eq!(frozen.revision().sequence, sequence);
            match line.since(sequence) {
                Some(instants) => {
                    assert!(head - sequence <= LOG_CAPACITY as u64);
                    let sequences: Vec<u64> =
                        instants.iter().map(|instant| instant.sequence).collect();
                    assert_eq!(sequences, (sequence + 1..=head).collect::<Vec<_>>());
                    let rewound = line.rewound(&instants);
                    let tags = Selector::new().the("person/tag".parse().unwrap());
                    assert_eq!(rewound.scan(&tags), frozen.scan(&tags));
                    assert_eq!(
                        *rewound.tombstones(&Manifest::default()),
                        *frozen.tombstones(&Manifest::default())
                    );
                }
                None => assert!(
                    head - sequence > LOG_CAPACITY as u64,
                    "the ring reaches {sequence}"
                ),
            }
        }
    }

    /// A line's rules hash names the rule facts it holds and hides: none
    /// for a line of plain facts, unchanged by a plain write, moved by a
    /// rule write or a tombstone over one, and equal for lines holding
    /// the same rule facts however they came to.
    #[dialog_common::test]
    fn it_names_its_rule_facts() {
        let line = Ephemeral::new();
        line.assert(claim("id:a", "person/name", "A")).unwrap();
        assert_eq!(line.rules(), None, "plain facts name no rule set");

        let rule = || claim("id:rule", "dialog.rule/conclusion", "id:concept");
        line.assert(rule()).unwrap();
        let named = line.rules();
        assert!(named.is_some());
        line.assert(claim("id:b", "person/name", "B")).unwrap();
        assert_eq!(line.rules(), named, "a plain write leaves it");

        let other = Ephemeral::new();
        let extra = || claim("id:extra", "dialog.rule/conclusion", "id:other");
        other.assert(extra()).unwrap();
        other.assert(claim("id:c", "person/name", "C")).unwrap();
        other.assert(rule()).unwrap();
        other.retract(extra()).unwrap();
        assert_eq!(
            other.rules(),
            named,
            "the same rule facts reached by other writes, the same name"
        );

        line.retract(rule()).unwrap();
        assert_eq!(line.rules(), None, "the rule fact is gone");
        line.retract(claim("id:other", "dialog.concept/transient", "x"))
            .unwrap();
        assert!(line.rules().is_some(), "a tombstone over a rule fact names");
    }

    /// A store holding `facts`.
    fn holding(facts: &[Fact]) -> Facts {
        let mut held = Facts::default();
        for fact in facts {
            held.insert(fact.clone());
        }
        held
    }

    /// An exact entity and an exact value with the attribute free: the
    /// entity's range holds its other attributes' entries between the
    /// value's bounds, and the scan answers only the entry the selector
    /// admits.
    #[dialog_common::test]
    fn it_checks_a_value_behind_a_free_attribute_entry_by_entry() {
        let held = holding(&[
            fact("id:a", "doc/a", "x"),
            fact("id:a", "doc/b", "y"),
            fact("id:a", "doc/c", "x"),
            fact("id:b", "doc/a", "x"),
        ]);
        let selector = Selector::new()
            .of("id:a".parse().expect("entity"))
            .is(Value::String("x".into()));
        assert!(!range_is_exact(&selector), "the attribute stands between");
        let mut answered: Vec<(String, String)> = held
            .scan(&selector)
            .into_iter()
            .map(|fact| (fact.of.to_string(), fact.the.to_string()))
            .collect();
        answered.sort();
        assert_eq!(
            answered,
            vec![
                ("id:a".to_string(), "doc/a".to_string()),
                ("id:a".to_string(), "doc/c".to_string()),
            ],
            "the entity's entry of another value is not answered"
        );
    }

    /// A value bound reads the value index, whose range spans every
    /// attribute: an entry of another attribute inside the bounds is
    /// not answered.
    #[dialog_common::test]
    fn it_checks_a_value_bound_entry_by_entry() {
        let held = holding(&[
            fact("id:a", "doc/a", "m"),
            fact("id:b", "doc/b", "m"),
            fact("id:c", "doc/a", "z"),
        ]);
        let selector = Selector::new()
            .the("doc/a".parse().expect("attribute"))
            .is_at_least(Value::String("k".into()))
            .is_at_most(Value::String("p".into()));
        assert!(!range_is_exact(&selector), "a bound is no exact component");
        let answered: Vec<(String, String)> = held
            .scan(&selector)
            .into_iter()
            .map(|fact| (fact.of.to_string(), fact.the.to_string()))
            .collect();
        assert_eq!(
            answered,
            vec![("id:a".to_string(), "doc/a".to_string())],
            "the other attribute's entry inside the bounds is not answered"
        );
    }
}
