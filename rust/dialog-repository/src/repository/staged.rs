//! The staged store: a transaction's writes, held so that reading them
//! costs what reading the tree does.
//!
//! A transaction is read "as if committed" before it commits, often
//! once per statement it applies, so its writes are held the way
//! [`Ephemeral`](crate::Ephemeral) holds session facts: under the
//! corpus's three index keys, so a selector is a range read
//! that comes out in tree order. What differs is what a write means:
//!
//! - **The last write to a fact wins.** An assert holds the fact; a
//!   retract drops it and hides it in the lines beneath (a tombstone),
//!   whether or not this store held it. A retract followed by an
//!   assert keeps both, so the commit retracts then re-asserts, exactly
//!   as the writes were issued.
//! - **A replace claims its cell.** A cardinality-one replace drops
//!   every other value this store holds at its `(entity, attribute)`
//!   and hides every value the lines beneath hold there, so a read
//!   sees only what the commit will leave.
//! - **Asset changes ride along.** An import or discard is held as the
//!   batch holds it, the later change to an asset winning, and handed
//!   to the commit with the facts. It is not read: the asset's fact is
//!   recorded only when the commit stores the asset.
//!
//! Nothing is logged or hashed: nothing subscribes to a transaction.
//! Clones share the store until one of them writes ([`Arc::make_mut`]),
//! so a query takes the transaction's view without copying it.

use core::fmt;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem::take;
use std::sync::{Arc, OnceLock};

use dialog_common::Blake3Hash;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    AssetChange, Cardinality, Change, Changes, Entity, Fact, HeldValues, Instruction, Relation,
    Selector, SortKey, Statement, Update, Value, sort_key,
};
use dialog_search_tree::Manifest;

use super::ephemeral::{EphemeralRevision, Facts, Window};
use crate::repository::branch::ReadSettlement;
use crate::repository::branch::attributes::Declarations;
use crate::rules::{derives_attr, is_rule_attribute, on_attr};
use crate::{Report, Revision};

mod electing;

use electing::ElectingCells;

/// A transaction's writes. See the [module docs](self).
#[derive(Clone, Debug, Default)]
pub(crate) struct Staged(Arc<State>);

#[derive(Clone, Debug, Default)]
struct State {
    /// What the transaction asserted and has not retracted since.
    facts: Facts,
    /// What the transaction retracted, by sort key under the store's
    /// format: hidden in the lines beneath, and retracted at commit.
    retracted: BTreeMap<SortKey, Fact>,
    /// The sort keys of `retracted`, shared with readers.
    tombstones: Arc<HashSet<SortKey>>,
    /// The asset changes, held as a batch with no facts.
    assets: Changes,
    /// Every write in the order the transaction made it, cell by cell:
    /// what the commit applies, so a write that succeeds a claim is
    /// settled against the line and the writes before it, in order.
    log: Vec<(Relation, Entity, Change)>,
    /// The cells a write under cardinality one asserted, kept past
    /// their retraction: the cells a read of a range must settle,
    /// found by the range's entity and attribute bounds.
    electing: ElectingCells,
    /// The log's writes by cell, in the order the transaction made
    /// them: what a read settles one cell by. Beside each, whether the
    /// engine alone wrote the cell
    /// ([`Update::record`](dialog_corpus::Update::record)): what the
    /// commit writes as machinery.
    by_cell: HashMap<(Relation, Entity), (Vec<Change>, bool)>,
    /// The settlement of these writes a read or commit made, with what
    /// it observed of the lines. Shared by the clones a query takes; a
    /// write to a shared store detaches its own copy, which keeps
    /// settling where the shared one stopped, the log being append-only.
    cells: Arc<parking_lot::Mutex<Option<SettlementMemo>>>,
    /// The hash of the rule facts held and retracted ([`Facts::rules`]),
    /// once read; reset by a write of one.
    rules: OnceLock<Option<Blake3Hash>>,
    /// The layer this store's own facts are read as (`in:`), when it
    /// holds one layer's share; the primary's writes have none.
    layer: Option<Entity>,
    /// What few stores hold (see [`Rare`]): `None` when a store holds
    /// none of it, as nearly every one does.
    rare: Option<Box<Rare>>,
}

/// The parts of a store few stores hold, boxed together so a store
/// without them carries one pointer for all of them.
#[derive(Clone, Debug, Default)]
struct Rare {
    /// The writes into layers (`in:`), by layer, as batches: a transaction
    /// holds them beside its writes bound for the primary and the commit
    /// routes each to its layer (see [`Changes::take_shares`]).
    shares: Vec<(Entity, Changes)>,
    /// The attributes the transaction declares and withdraws
    /// (`Transaction::declare`): staged with its writes so they commit
    /// with them, and written at the commit as machinery, never as one of
    /// the writes above, which a read or an export sees.
    declarations: Declarations,
    /// See [`Staged::restates`].
    restates: bool,
    /// See [`Staged::report`].
    report: Option<Report>,
}

/// The declarations of a store that holds none.
static NO_DECLARATIONS: Declarations = Declarations::none();

/// A settlement of a store's writes under one observation of the lines.
#[derive(Clone)]
struct SettlementMemo {
    observed: ReadObservation,
    settlement: ReadSettlement,
}

impl fmt::Debug for SettlementMemo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SettlementMemo")
            .field("observed", &self.observed)
            .finish_non_exhaustive()
    }
}

/// How a read sees one cell's writes settled: the claims the writes
/// succeed, hidden from the line and from the store's own rows (a
/// succeeded claim is the line's, or an earlier write of the cell the
/// commit squashes away); and the values written under cardinality
/// one the line already held as claims, hidden from the store's own
/// rows, since the commit writes nothing for them and the line's row
/// is the read's.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct CellSettlement {
    /// The claims the cell's writes succeed.
    pub(crate) succeeded: Vec<Fact>,
    /// The written facts the cell already held as claims.
    pub(crate) held: Vec<Fact>,
    /// The line's claims of values the cell's writes succeeded and then
    /// wrote back: the staged row replaces the line's, so only the
    /// line's is hidden.
    pub(crate) replaced: Vec<Fact>,
    /// The line's claims a write asserts again in place of what it wrote:
    /// rows the staged store does not hold, which stand as its rows do.
    pub(crate) renewed: Vec<Fact>,
}

/// What a read settlement observed: the lines it settled against and
/// the overlays it read with. A later read with the same observation
/// settles to the same writes.
#[derive(Clone, Debug)]
pub(crate) struct ReadObservation {
    /// Each line's head.
    pub(crate) heads: Vec<Option<Revision>>,
    /// Each line's session overlay, then the query's own overlay (the
    /// metadata and facts the read folded in).
    pub(crate) overlays: Vec<EphemeralRevision>,
}

impl ReadObservation {
    fn matches(&self, other: &ReadObservation) -> bool {
        self.heads == other.heads && self.overlays == other.overlays
    }
}

impl State {
    /// Apply one recorded write: hold or drop its fact for reads, give
    /// it its place among the transaction's writes, and log it. A
    /// write under cardinality one holds its value as one more
    /// candidate until the commit settles which claim it succeeds; a
    /// read over the
    /// transaction settles the same way (see
    /// [`succession`](crate::repository::branch::transaction)).
    fn apply_change(&mut self, the: &Relation, of: &Entity, change: &Change, recorded: bool) {
        // A write that repeats the cell's latest write exactly, value and
        // cardinality alike, is the same write: the facts already hold the
        // value, the tree would fold the two asserts into one claim, and
        // a commit would otherwise settle the cell in the transactor as a
        // cell written twice. tonk seeds a library's schema into a
        // transaction and then evaluates the document that asserts the
        // same facts, so every cell of a library install arrives twice.
        if change.asserted().is_some()
            && let Some((writes, engine)) = self.by_cell.get_mut(&(the.clone(), of.clone()))
            && writes.last().is_some_and(|latest| latest == change)
        {
            *engine &= recorded;
            return;
        }
        // A settlement survives the writes after it: the log is
        // append-only, and the next read settles only what it has not.
        // A clone taken before the write keeps the memo it shares; this
        // store continues in its own copy, since the two logs diverge
        // from here.
        if Arc::get_mut(&mut self.cells).is_none() {
            let memo = self.cells.lock().clone();
            self.cells = Arc::new(parking_lot::Mutex::new(memo));
        }
        if is_rule_attribute(the) {
            self.rules = OnceLock::new();
        }
        let fact = |value: &Value| Fact {
            the: the.clone(),
            of: of.clone(),
            is: value.clone(),
        };
        match change {
            Change::Assert(value, cardinality) => {
                if cardinality.elects() {
                    self.electing.insert(the, of);
                }
                self.apply(Instruction::Assert(fact(value), *cardinality));
            }
            Change::AssertThrough(value, lens) => {
                self.electing.insert(the, of);
                self.apply(Instruction::AssertThrough(fact(value), *lens));
            }
            Change::Retract(value) | Change::RetractThrough(value, ..) => {
                self.apply(Instruction::Retract(fact(value)));
            }
        }
        self.log.push((the.clone(), of.clone(), change.clone()));
        match self.by_cell.entry((the.clone(), of.clone())) {
            Entry::Occupied(cell) => {
                let (writes, engine) = cell.into_mut();
                writes.push(change.clone());
                *engine &= recorded;
            }
            Entry::Vacant(cell) => {
                cell.insert((Vec::new(), recorded)).0.push(change.clone());
            }
        }
    }

    fn apply(&mut self, instruction: Instruction) {
        match instruction {
            // A write holds its value here and retires nothing: what a
            // cardinality one succeeds is settled against the line when
            // the store is read or committed.
            Instruction::Assert(fact, _) | Instruction::AssertThrough(fact, _) => {
                self.facts.insert(fact);
            }
            Instruction::Retract(fact) => {
                self.facts.remove(&fact);
                let key = sort_key(&fact, self.facts.manifest());
                if !self.retracted.contains_key(&key) {
                    Arc::make_mut(&mut self.tombstones).insert(key.clone());
                    self.retracted.insert(key, fact);
                }
            }
        }
    }
}

impl Staged {
    /// Assert a statement: its asserts hold, its replaces claim their
    /// cells, its retracts hide.
    pub(crate) fn assert<S: Statement>(&mut self, statement: S) {
        let mut changes = Changes::new();
        statement.assert(&mut changes);
        self.apply(changes);
    }

    /// Retract a statement: each of its facts is dropped and hidden.
    pub(crate) fn retract<S: Statement>(&mut self, statement: S) {
        let mut changes = Changes::new();
        statement.retract(&mut changes);
        self.apply(changes);
    }

    pub(crate) fn apply(&mut self, mut changes: Changes) {
        if changes.is_empty() {
            return;
        }
        let state = Arc::make_mut(&mut self.0);
        for (layer, share) in changes.take_shares() {
            let shares = &mut state.rare.get_or_insert_with(Box::default).shares;
            match shares.iter_mut().find(|(held, _)| *held == layer) {
                Some((_, held)) => held.merge(share),
                None => shares.push((layer, share)),
            }
        }
        for change in changes.take_assets() {
            match change {
                AssetChange::Import(asset) => state.assets.import(asset),
                AssetChange::Discard(asset) => state.assets.discard(asset),
            }
        }
        // A batch keeps its cells in a hash map: taken in that order,
        // the log, and the order the tree is handed its writes, would
        // differ from run to run, and a buffered tree's shape follows
        // the order of its writes. The cells are taken by entity and
        // attribute instead, each cell's writes in the order they were
        // recorded, so the same batch commits the same tree.
        let mut writes: Vec<(&Entity, &Relation, &Change)> = changes.iter().collect();
        writes.sort_by(|(of, the, _), (other_of, other_the, _)| {
            (*of, *the).cmp(&(*other_of, *other_the))
        });
        // A cell is the engine's while every write of it is
        // (`State::apply_change`); a batch of the application's writes
        // alone looks no mark up.
        let marking = changes.has_recorded();
        for (entity, attribute, change) in writes {
            let recorded = marking && changes.records(None, attribute, entity);
            state.apply_change(attribute, entity, change, recorded);
        }
    }

    /// Apply one write, as [`apply`](Self::apply) does for a batch: the
    /// application's.
    pub(crate) fn apply_change(&mut self, the: &Relation, of: &Entity, change: &Change) {
        Arc::make_mut(&mut self.0).apply_change(the, of, change, false);
    }

    /// The hash of the rule facts this store holds and retracts, or
    /// `None` when it has none (see [`Facts::rules`]). Kept until a
    /// write of a rule fact, so a transaction staging plain facts
    /// answers at once.
    pub(crate) fn rules(&self) -> Option<Blake3Hash> {
        self.0
            .rules
            .get_or_init(|| self.0.facts.rules(self.0.retracted.values()))
            .clone()
    }

    /// The cells bound for the primary that hold a retraction whose
    /// facts are not named, each once, in order.
    pub(crate) fn cells_retracted_through(&self) -> Vec<(Relation, Entity)> {
        let log = self.0.log.iter();
        let mut cells: Vec<(Relation, Entity)> = log
            .filter(|(_, _, change)| change.unnamed())
            .map(|(the, of, _)| (the.clone(), of.clone()))
            .collect();
        cells.sort();
        cells.dedup();
        cells
    }

    /// The writes of one cell, in the order the transaction made them.
    pub(crate) fn cell(&self, the: &Relation, of: &Entity) -> &[Change] {
        let cell = self.0.by_cell.get(&(the.clone(), of.clone()));
        cell.map_or(&[], |(writes, _)| writes)
    }

    /// Put in place of each such retraction the retractions
    /// of the facts it takes, of `held`, the values each such cell holds, and
    /// of what the transaction asserts there before it. The store reads and
    /// commits as if they had been made.
    pub(crate) fn name_retracted(&mut self, held: HashMap<(Relation, Entity), Vec<Value>>) {
        if held.is_empty() {
            return;
        }
        let mut named = State {
            assets: self.0.assets.clone(),
            layer: self.0.layer.clone(),
            rare: self.0.rare.clone(),
            ..State::default()
        };
        let mut held: HashMap<_, HeldValues> = held
            .into_iter()
            .map(|(cell, held)| (cell, HeldValues::from(held)))
            .collect();
        for (the, of, change) in &self.0.log {
            let cell = (the.clone(), of.clone());
            let recorded = self.0.by_cell.get(&cell).is_some_and(|(_, engine)| *engine);
            match held.get_mut(&cell) {
                Some(held) => {
                    for change in change.clone().named(held) {
                        named.apply_change(the, of, &change, recorded);
                    }
                }
                None => named.apply_change(the, of, change, recorded),
            }
        }
        self.0 = Arc::new(named);
    }

    /// Every write in the order the transaction made it.
    pub(crate) fn log(&self) -> &[(Relation, Entity, Change)] {
        &self.0.log
    }

    /// The attributes the transaction declares and withdraws.
    pub(crate) fn declarations(&self) -> &Declarations {
        self.0
            .rare
            .as_ref()
            .map_or(&NO_DECLARATIONS, |rare| &rare.declarations)
    }

    /// The declarations, to stage one more: a write, so a store shared
    /// with a reader detaches its own copy first.
    pub(crate) fn declarations_mut(&mut self) -> &mut Declarations {
        &mut Arc::make_mut(&mut self.0)
            .rare
            .get_or_insert_with(Box::default)
            .declarations
    }

    /// The writes into layers (`in:`), by layer, in the order the layers
    /// were first written.
    pub(crate) fn shares(&self) -> &[(Entity, Changes)] {
        self.0.rare.as_ref().map_or(&[], |rare| &rare.shares)
    }

    /// Take the writes into layers out of the store, leaving the writes
    /// bound for the primary.
    pub(crate) fn take_shares(&mut self) -> Vec<(Entity, Changes)> {
        if self.shares().is_empty() {
            return Vec::new();
        }
        match &mut Arc::make_mut(&mut self.0).rare {
            Some(rare) => take(&mut rare.shares),
            None => Vec::new(),
        }
    }

    /// This store read as the layer named `layer` (`in:`): what a read
    /// over a transaction stamps on the rows of one share.
    pub(crate) fn in_layer(mut self, layer: Entity) -> Self {
        Arc::make_mut(&mut self.0).layer = Some(layer);
        self
    }

    /// The layer this store's rows are read as, when it holds one
    /// layer's share. See [`in_layer`](Self::in_layer).
    pub(crate) fn layer(&self) -> Option<&Entity> {
        self.0.layer.as_ref()
    }

    /// Whether any write succeeds a claim the commit has yet to settle.
    pub(crate) fn has_successions(&self) -> bool {
        !self.0.electing.is_empty()
    }

    /// The writes as the batch a commit applies: each cell's writes in
    /// the order the transaction made them, squashed as one commit's
    /// are ([`squash`]), a choosing write as it was written, for the
    /// transactor or the tree to settle. Applying it to a line leaves
    /// what this store reads as over it.
    pub(crate) fn export(&self) -> Changes {
        let mut changes = self.0.assets.clone();
        self.put_cells(&mut changes, |_| true);
        for (layer, share) in self.shares() {
            changes.merge(share.clone().into_layer(layer.clone()));
        }
        changes
    }

    fn put_cells<F: Fn(&Relation) -> bool>(&self, changes: &mut Changes, selects: F) {
        // Each cell's writes in the order the transaction made them, as
        // the log holds them: a batch keeps its cells in a hash map, so
        // the order the cells are put in is no order of the commit's.
        for ((the, of), (writes, engine)) in &self.0.by_cell {
            if !selects(the) {
                continue;
            }
            if *engine {
                changes.mark_recorded(None, the, of);
            }
            changes.put_cell(the.clone(), of.clone(), squash(writes.clone(), &|_| true));
        }
    }

    /// Whether the transaction retracted a fact of `of` under `the`, one
    /// it asserted again since among them.
    pub(crate) fn retracts(&self, the: &Relation, of: &Entity) -> bool {
        // A sort key is the attribute, the entity and the value, in turn.
        let (the, of) = (the.as_str().as_bytes(), of.as_str().as_bytes());
        let first: SortKey = (the.to_vec(), of.to_vec(), Vec::new());
        self.0
            .retracted
            .range(first..)
            .next()
            .is_some_and(|((attribute, entity, _), _)| attribute == the && entity == of)
    }

    /// Mark the rules written as ones the line holds already, in the
    /// form an earlier release stored them (see
    /// [`restates`](Self::restates)).
    pub(crate) fn restate(&mut self) {
        Arc::make_mut(&mut self.0)
            .rare
            .get_or_insert_with(Box::default)
            .restates = true;
    }

    /// Whether the rules written are ones the line holds already, rewritten
    /// by [`Branch::upgrade_rules`](crate::Branch::upgrade_rules): what they
    /// amount to together was there before the commit, which is not judged
    /// for it.
    pub(crate) fn restates(&self) -> bool {
        self.0.rare.as_ref().is_some_and(|rare| rare.restates)
    }

    /// Report into `report` what the commit of these writes could not
    /// check.
    pub(crate) fn report_into(&mut self, report: Report) {
        Arc::make_mut(&mut self.0)
            .rare
            .get_or_insert_with(Box::default)
            .report = Some(report);
    }

    /// Where the commit reports what it could not check, if its author
    /// asked (see [`Transaction::reporting`](crate::Transaction::reporting)).
    pub(crate) fn report(&self) -> Option<&Report> {
        self.0.rare.as_ref()?.report.as_ref()
    }

    /// Whether nothing was written.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.log.is_empty()
            && !self.0.assets.has_assets()
            && self.shares().is_empty()
            && self.declarations().is_empty()
    }

    /// The held facts a selector matches, in the store's own key order.
    pub(crate) fn scan(&self, selector: &Selector<Constrained>) -> Vec<Fact> {
        self.0.facts.scan(selector)
    }

    /// Whether any written fact is of attribute `the`: a look that
    /// builds nothing.
    pub(crate) fn holds_attribute(&self, the: &Relation) -> bool {
        self.0.facts.holds_attribute(the)
    }

    /// The held facts a window's selector matches, in the order a scan
    /// of a tree written under `manifest` would produce them: what a
    /// query merges with that tree's rows. The window is shared with the
    /// other stores one read meets.
    pub(crate) fn select_within(&self, window: &Window<'_>, manifest: &Manifest) -> Vec<Fact> {
        self.0.facts.select_facts(window, manifest)
    }

    /// Sort keys of every fact this store hides beneath it, keyed under
    /// `manifest`: the format of the tree whose rows they are checked
    /// against. Shared when that is the store's own format, so a read
    /// never copies the set; keyed afresh under another.
    pub(crate) fn tombstones(&self, manifest: &Manifest) -> Arc<HashSet<SortKey>> {
        if manifest == self.0.facts.manifest() {
            return self.0.tombstones.clone();
        }
        Arc::new(
            self.0
                .retracted
                .values()
                .map(|fact| sort_key(fact, manifest))
                .collect(),
        )
    }

    /// The cells written under cardinality one that `selector`
    /// reaches, retracted since or not: what a read of that range
    /// settles. A bound on the value is no bound on the cell, since a
    /// write may succeed a claim of a value it does not share, so the
    /// cells are found by the entity and attribute bounds alone.
    pub(crate) fn electing_cells_within(
        &self,
        selector: &Selector<Constrained>,
    ) -> Vec<(Relation, Entity)> {
        self.0.electing.within(selector)
    }

    /// The writes of one cell, in the order the transaction made them.
    #[cfg(test)]
    pub(crate) fn writes_of(&self, the: &Relation, of: &Entity) -> Vec<Change> {
        self.0
            .by_cell
            .get(&(the.clone(), of.clone()))
            .map(|(writes, _)| writes.clone())
            .unwrap_or_default()
    }

    /// The settlement of these writes made under `observed`, taken out
    /// of the store for the caller to advance and put back; `None` when
    /// none was kept under that observation.
    pub(crate) fn take_settlement(&self, observed: &ReadObservation) -> Option<ReadSettlement> {
        let mut memo = self.0.cells.lock();
        if memo
            .as_ref()
            .is_some_and(|memo| memo.observed.matches(observed))
        {
            memo.take().map(|memo| memo.settlement)
        } else {
            None
        }
    }

    /// Keep `settlement`, made under `observed`, for the next read or
    /// the commit.
    pub(crate) fn put_settlement(&self, observed: &ReadObservation, settlement: ReadSettlement) {
        *self.0.cells.lock() = Some(SettlementMemo {
            observed: observed.clone(),
            settlement,
        });
    }

    /// Whether this store holds any deduction, of any relation. It is asked by
    /// the fact that resolution finds one by: a later release may store none of
    /// `dialog.rule/conclusion` (#2358).
    pub(crate) fn holds_rules(&self) -> bool {
        !self.scan(&Selector::new().the(derives_attr())).is_empty()
    }

    /// Whether this store files an effect under a trigger.
    pub(crate) fn holds_effects(&self) -> bool {
        !self.scan(&Selector::new().the(on_attr())).is_empty()
    }
}

/// One cell's writes squashed as the writes of one commit are: a
/// transaction is a commit that has not been flushed. An assertion a
/// later retraction of the same value cancels is dropped; the
/// retraction stays when `held` says the line holds the value, and is
/// dropped too when it does not, as the value then never reached the
/// line. A write repeating the cell's standing change for its value is
/// dropped. A retraction followed by an assertion of the same value
/// keeps both: the commit retracts the line's claim and asserts afresh.
///
/// A cell holding an assertion under cardinality one is kept as
/// written, every write in order, for the transactor or the tree to
/// settle. The rules above reason about one value at a time, which is
/// exact only while the writes of different values commute; a
/// cardinality-one write succeeds whichever claim is newest at its
/// place in the order, and that may be a value an earlier write of the
/// cell asserted, so no write of the cell is dropped by value alone.
pub(crate) fn squash(cell: Vec<Change>, held: &dyn Fn(&Value) -> bool) -> Vec<Change> {
    if cell.iter().any(Change::elects) {
        return cell;
    }
    let mut out: Vec<Change> = Vec::with_capacity(cell.len());
    for change in cell {
        let last = out
            .iter()
            .rposition(|prior| prior.value().same_number(change.value()));
        match (&change, last.map(|at| &out[at])) {
            (Change::Assert(_, cardinality), Some(Change::Assert(_, prior)))
                if cardinality == prior => {}
            (Change::Retract(_), Some(Change::Retract(_))) => {}
            (Change::Retract(value), Some(Change::Assert(_, Cardinality::Many))) => {
                out.remove(last.expect("a prior write"));
                let before = out
                    .iter()
                    .rposition(|prior| prior.value().same_number(change.value()));
                let retracted = matches!(before.map(|at| &out[at]), Some(Change::Retract(_)));
                if !retracted && held(value) {
                    out.push(change);
                }
            }
            _ => out.push(change),
        }
    }
    out
}

impl From<Changes> for Staged {
    fn from(changes: Changes) -> Self {
        let mut staged = Staged::default();
        staged.apply(changes);
        staged
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use dialog_corpus::history::Edition;
    use dialog_corpus::{Asset, Cardinality, Change, Value};

    fn fact(of: &str, the: &str, is: &str) -> Fact {
        Fact {
            the: the.parse().expect("attribute"),
            of: of.parse().expect("entity"),
            is: Value::String(is.into()),
        }
    }

    fn apply(staged: &mut Staged, instruction: Instruction) {
        let mut changes = Changes::new();
        match instruction {
            Instruction::Assert(f, cardinality) => {
                changes.associate(f.the, f.of, f.is, cardinality)
            }
            Instruction::AssertThrough(f, lens) => {
                changes.associate_through(f.the, f.of, f.is, Cardinality::One, Some(lens))
            }
            Instruction::Retract(f) => changes.dissociate(f.the, f.of, f.is),
        }
        staged.apply(changes);
    }

    fn held(staged: &Staged, of: &str, the: &str) -> Vec<Value> {
        let selector = Selector::new()
            .of(of.parse().expect("entity"))
            .the(the.parse().expect("attribute"));
        staged.scan(&selector).into_iter().map(|f| f.is).collect()
    }

    /// The exported batch, per fact: what the commit does to it.
    fn exported(staged: &Staged) -> Vec<(String, Change)> {
        let mut out: Vec<(String, Change)> = staged
            .export()
            .iter()
            .map(|(of, the, change)| (format!("{of} {the}"), change.clone()))
            .collect();
        out.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        out
    }

    /// A read finds the cells it must settle by the log's choosing
    /// writes, a retracted one included; the settlement is kept for a
    /// read observing the same lines, missed by one observing other
    /// metadata, and a write to a shared store continues in a copy.
    #[dialog_common::test]
    fn it_finds_electing_cells_by_their_writes_and_keeps_their_settlement() {
        let mut staged = Staged::default();
        let the: Relation = "person/name".parse().expect("attribute");
        let a: Entity = "id:a".parse().expect("entity");
        let b: Entity = "id:b".parse().expect("entity");
        staged.apply_change(
            &the,
            &a,
            &Change::Assert(Value::String("A".into()), Cardinality::One),
        );
        staged.apply_change(
            &the,
            &b,
            &Change::Assert(Value::String("B".into()), Cardinality::One),
        );
        staged.apply_change(&the, &b, &Change::Retract(Value::String("B".into())));
        staged.apply_change(
            &the,
            &a,
            &Change::Assert(Value::String("C".into()), Cardinality::Many),
        );

        let mut cells = staged.electing_cells_within(&Selector::new().the(the.clone()));
        cells.sort();
        assert_eq!(
            cells,
            vec![(the.clone(), a.clone()), (the.clone(), b.clone())],
            "both cells, the retracted write's included"
        );
        assert_eq!(
            staged.electing_cells_within(&Selector::new().the(the.clone()).of(b.clone())),
            vec![(the.clone(), b.clone())]
        );
        assert_eq!(
            staged.writes_of(&the, &b),
            vec![
                Change::Assert(Value::String("B".into()), Cardinality::One),
                Change::Retract(Value::String("B".into()))
            ]
        );

        let overlay = super::super::ephemeral::Ephemeral::new();
        let observed = ReadObservation {
            heads: vec![None],
            overlays: vec![overlay.revision(), overlay.revision()],
        };
        assert!(staged.take_settlement(&observed).is_none());
        let settlement = ReadSettlement::new(Edition::GENESIS);
        staged.put_settlement(&observed, settlement.clone());

        // Another observation of the lines misses it.
        let elsewhere = ReadObservation {
            overlays: vec![
                overlay.revision(),
                super::super::ephemeral::Ephemeral::holding({
                    let mut changes = Changes::new();
                    changes.associate(
                        the.clone(),
                        a.clone(),
                        Value::String("x".into()),
                        Cardinality::Many,
                    );
                    changes
                })
                .revision(),
            ],
            ..observed.clone()
        };
        assert!(staged.take_settlement(&elsewhere).is_none());

        // A clone shares it; a write to the clone continues in a copy of
        // its own, so taking the clone's leaves the original's.
        let mut shared = staged.clone();
        shared.apply_change(
            &the,
            &a,
            &Change::Assert(Value::String("D".into()), Cardinality::One),
        );
        assert!(shared.take_settlement(&observed).is_some());
        assert!(
            staged.take_settlement(&observed).is_some(),
            "the store written before the clone keeps its own"
        );
        assert!(staged.take_settlement(&observed).is_none(), "taken once");
    }

    /// A write that repeats the cell's latest write exactly is the same
    /// write: it is recorded once, and the cell is not written twice.
    #[dialog_common::test]
    fn it_records_a_repeated_write_once() {
        let mut staged = Staged::default();
        let the: Relation = "person/name".parse().expect("attribute");
        let a: Entity = "id:a".parse().expect("entity");
        let write = Change::Assert(Value::String("A".into()), Cardinality::One);
        staged.apply_change(&the, &a, &write);
        staged.apply_change(&the, &a, &write);
        assert_eq!(staged.writes_of(&the, &a), vec![write.clone()]);
        assert_eq!(staged.log().len(), 1, "the repeat is no write");
        assert_eq!(
            exported(&staged),
            vec![("id:a person/name".into(), write.clone())]
        );

        let other = Change::Assert(Value::String("A".into()), Cardinality::Many);
        staged.apply_change(&the, &a, &other);
        assert_eq!(
            staged.writes_of(&the, &a),
            vec![write.clone(), other.clone()],
            "the same value under another cardinality is another write"
        );
        staged.apply_change(&the, &a, &write);
        assert_eq!(
            staged.writes_of(&the, &a),
            vec![write.clone(), other, write],
            "only the latest write folds a repeat"
        );
    }

    /// A store's rules hash names the rule facts it holds and retracts:
    /// none for a store of plain facts, unchanged by a plain write, moved
    /// by a rule write, and equal for stores that staged the same rule
    /// facts.
    #[dialog_common::test]
    fn it_names_its_rule_facts() {
        let mut staged = Staged::default();
        apply(
            &mut staged,
            Instruction::Assert(fact("id:a", "person/name", "A"), Cardinality::Many),
        );
        assert_eq!(staged.rules(), None, "plain facts name no rule set");
        let rule = fact("id:rule", "dialog.rule/conclusion", "id:concept");
        apply(
            &mut staged,
            Instruction::Assert(rule.clone(), Cardinality::Many),
        );
        let named = staged.rules();
        assert!(named.is_some());
        apply(
            &mut staged,
            Instruction::Assert(fact("id:b", "person/name", "B"), Cardinality::Many),
        );
        assert_eq!(staged.rules(), named, "a plain write leaves it");
        let mut other = Staged::default();
        apply(
            &mut other,
            Instruction::Assert(rule.clone(), Cardinality::Many),
        );
        assert_eq!(other.rules(), named, "same rule facts, same name");
        apply(&mut staged, Instruction::Retract(rule));
        assert_ne!(staged.rules(), named, "a rule write moves it");
        assert_ne!(staged.rules(), None, "a retracted rule fact still names");
    }

    #[dialog_common::test]
    fn it_holds_a_rule_stored_without_its_conclusion() {
        let mut staged = Staged::default();
        for plain in [
            fact("id:a", "person/name", "A"),
            fact("id:effect", "dialog.rule/on", "on:person/name"),
        ] {
            apply(&mut staged, Instruction::Assert(plain, Cardinality::Many));
        }
        assert!(!staged.holds_rules(), "an effect derives nothing");
        let derives = fact("id:rule", "dialog.rule/derives", "on:person/name");
        apply(&mut staged, Instruction::Assert(derives, Cardinality::Many));
        assert!(staged.holds_rules());
    }

    #[dialog_common::test]
    fn it_retracts_what_was_asserted_before() {
        let mut staged = Staged::default();
        let x = fact("id:a", "person/name", "A");
        apply(
            &mut staged,
            Instruction::Assert(x.clone(), dialog_corpus::Cardinality::Many),
        );
        apply(&mut staged, Instruction::Retract(x.clone()));
        assert!(held(&staged, "id:a", "person/name").is_empty());
        assert!(
            staged
                .tombstones(&Manifest::default())
                .contains(&sort_key(&x, &Manifest::default())),
            "a retract hides the fact beneath even when this store held it"
        );
        assert_eq!(
            exported(&staged),
            vec![(
                "id:a person/name".into(),
                Change::Retract(Value::String("A".into()))
            )]
        );
    }

    #[dialog_common::test]
    fn it_squashes_a_cell_as_one_commit() {
        let a = || Value::String("A".into());
        let b = || Value::String("B".into());
        let unknown = |_: &Value| true;
        // A later retraction cancels the assertion; the retraction stays
        // for the line's claim, unless the line is known not to hold it.
        assert_eq!(
            squash(
                vec![
                    Change::Assert(a(), dialog_corpus::Cardinality::Many),
                    Change::Retract(a())
                ],
                &unknown
            ),
            vec![Change::Retract(a())]
        );
        assert_eq!(
            squash(
                vec![
                    Change::Assert(a(), dialog_corpus::Cardinality::Many),
                    Change::Retract(a())
                ],
                &|_| false
            ),
            Vec::<Change>::new()
        );
        // A write repeated under one cardinality is one write.
        assert_eq!(
            squash(
                vec![
                    Change::Assert(a(), dialog_corpus::Cardinality::Many),
                    Change::Assert(a(), dialog_corpus::Cardinality::Many)
                ],
                &unknown
            ),
            vec![Change::Assert(a(), dialog_corpus::Cardinality::Many)]
        );
        // Retract then assert keeps both: the commit retracts the
        // line's claim and asserts afresh.
        assert_eq!(
            squash(
                vec![
                    Change::Retract(a()),
                    Change::Assert(a(), dialog_corpus::Cardinality::Many)
                ],
                &unknown
            ),
            vec![
                Change::Retract(a()),
                Change::Assert(a(), dialog_corpus::Cardinality::Many)
            ]
        );
        // Retract, assert, retract: the second retraction cancels the
        // assertion and repeats the first.
        assert_eq!(
            squash(
                vec![
                    Change::Retract(a()),
                    Change::Assert(a(), dialog_corpus::Cardinality::Many),
                    Change::Retract(a())
                ],
                &unknown
            ),
            vec![Change::Retract(a())]
        );
        // Repeating a write is dropped; other values are untouched.
        assert_eq!(
            squash(
                vec![
                    Change::Assert(a(), dialog_corpus::Cardinality::Many),
                    Change::Assert(b(), dialog_corpus::Cardinality::Many),
                    Change::Assert(a(), dialog_corpus::Cardinality::Many),
                    Change::Retract(b()),
                    Change::Retract(b())
                ],
                &unknown
            ),
            vec![
                Change::Assert(a(), dialog_corpus::Cardinality::Many),
                Change::Retract(b())
            ]
        );
        // A choosing write does not reset the cell: it is kept as
        // written beside the writes before it, a later retraction too.
        assert_eq!(
            squash(
                vec![
                    Change::Assert(a(), dialog_corpus::Cardinality::Many),
                    Change::Assert(b(), dialog_corpus::Cardinality::One),
                    Change::Retract(b())
                ],
                &unknown
            ),
            vec![
                Change::Assert(a(), dialog_corpus::Cardinality::Many),
                Change::Assert(b(), dialog_corpus::Cardinality::One),
                Change::Retract(b())
            ]
        );
        // A choosing write is kept for the transactor, retraction or not.
        assert_eq!(
            squash(
                vec![Change::Assert(a(), Cardinality::One), Change::Retract(a())],
                &unknown
            ),
            vec![Change::Assert(a(), Cardinality::One), Change::Retract(a())]
        );
        // A cell with a choosing write is kept as written: the choosing
        // write may succeed what an earlier write asserted, so a repeat
        // after it asserts afresh and a retraction after it does not
        // cancel what it succeeded.
        for cell in [
            vec![
                Change::Assert(a(), Cardinality::Many),
                Change::Assert(b(), Cardinality::One),
                Change::Assert(a(), Cardinality::Many),
            ],
            vec![
                Change::Assert(a(), Cardinality::One),
                Change::Assert(b(), Cardinality::Many),
                Change::Assert(a(), Cardinality::One),
            ],
            vec![
                Change::Assert(a(), Cardinality::Many),
                Change::Assert(b(), Cardinality::One),
                Change::Retract(a()),
            ],
        ] {
            assert_eq!(squash(cell.clone(), &unknown), cell);
        }
        // A write repeated after a retraction of another value is one
        // write: nothing between changes what the first stands for.
        assert_eq!(
            squash(
                vec![
                    Change::Assert(a(), Cardinality::Many),
                    Change::Retract(b()),
                    Change::Assert(a(), Cardinality::Many)
                ],
                &unknown
            ),
            vec![Change::Assert(a(), Cardinality::Many), Change::Retract(b())]
        );
    }

    #[dialog_common::test]
    fn it_reasserts_what_was_retracted_before() {
        let mut staged = Staged::default();
        let x = fact("id:a", "person/name", "A");
        apply(&mut staged, Instruction::Retract(x.clone()));
        apply(
            &mut staged,
            Instruction::Assert(x.clone(), dialog_corpus::Cardinality::Many),
        );
        assert_eq!(
            held(&staged, "id:a", "person/name"),
            vec![Value::String("A".into())]
        );
        // The commit retracts, then asserts: the fact survives.
        let changes: Vec<Change> = staged
            .export()
            .iter()
            .map(|(_, _, change)| change.clone())
            .collect();
        assert_eq!(
            changes,
            vec![
                Change::Retract(Value::String("A".into())),
                Change::Assert(Value::String("A".into()), dialog_corpus::Cardinality::Many)
            ]
        );
    }

    /// A write under cardinality one holds its value beside the
    /// cell's other staged claims and retires nothing here: what it
    /// succeeds is settled against the line when the store is read or
    /// committed. A retraction of a fact the store does not hold still
    /// hides it beneath.
    #[dialog_common::test]
    fn it_holds_a_choosing_write_beside_the_cell() {
        let mut staged = Staged::default();
        apply(
            &mut staged,
            Instruction::Assert(fact("id:a", "person/name", "A"), Cardinality::Many),
        );
        apply(
            &mut staged,
            Instruction::Retract(fact("id:a", "person/name", "old")),
        );
        apply(
            &mut staged,
            Instruction::Assert(fact("id:a", "person/name", "B"), Cardinality::One),
        );
        assert_eq!(
            held(&staged, "id:a", "person/name"),
            vec![Value::String("A".into()), Value::String("B".into())]
        );
        assert_eq!(
            staged.tombstones(&Manifest::default()).len(),
            1,
            "the retract of a fact the store does not hold hides it beneath"
        );
        assert_eq!(
            exported(&staged),
            vec![
                (
                    "id:a person/name".into(),
                    Change::Assert(Value::String("A".into()), Cardinality::Many)
                ),
                (
                    "id:a person/name".into(),
                    Change::Assert(Value::String("B".into()), Cardinality::One)
                ),
                (
                    "id:a person/name".into(),
                    Change::Retract(Value::String("old".into()))
                ),
            ]
        );
    }

    #[dialog_common::test]
    fn it_keeps_later_writes_to_a_cell_written_under_last() {
        let mut staged = Staged::default();
        apply(
            &mut staged,
            Instruction::Assert(
                fact("id:a", "person/name", "B"),
                dialog_corpus::Cardinality::One,
            ),
        );
        apply(
            &mut staged,
            Instruction::Retract(fact("id:a", "person/name", "B")),
        );
        apply(
            &mut staged,
            Instruction::Assert(
                fact("id:a", "person/name", "C"),
                dialog_corpus::Cardinality::Many,
            ),
        );
        assert_eq!(
            held(&staged, "id:a", "person/name"),
            vec![Value::String("C".into())]
        );
        // The choosing write is kept as written, then the retract and the assert.
        let changes: Vec<Change> = staged
            .export()
            .iter()
            .map(|(_, _, change)| change.clone())
            .collect();
        assert_eq!(
            changes,
            vec![
                Change::Assert(Value::String("B".into()), dialog_corpus::Cardinality::One),
                Change::Retract(Value::String("B".into())),
                Change::Assert(Value::String("C".into()), dialog_corpus::Cardinality::Many)
            ]
        );
    }

    #[dialog_common::test]
    fn it_shares_the_store_until_a_clone_writes() {
        let mut staged = Staged::default();
        apply(
            &mut staged,
            Instruction::Assert(
                fact("id:a", "person/name", "A"),
                dialog_corpus::Cardinality::Many,
            ),
        );
        let view = staged.clone();
        apply(
            &mut staged,
            Instruction::Assert(
                fact("id:b", "person/name", "B"),
                dialog_corpus::Cardinality::Many,
            ),
        );
        assert!(held(&view, "id:b", "person/name").is_empty());
        assert_eq!(
            held(&staged, "id:b", "person/name"),
            vec![Value::String("B".into())]
        );
    }

    #[dialog_common::test]
    fn it_hands_its_asset_changes_to_the_commit() {
        let kept = Asset::new(b"kept".to_vec());
        let dropped = Asset::new(b"dropped".to_vec());
        let mut staged = Staged::default();

        let mut first = Changes::new();
        first.import(kept.clone());
        first.import(dropped.clone());
        staged.apply(first);
        assert!(!staged.is_empty());

        let mut second = Changes::new();
        second.discard(dropped.clone());
        staged.apply(second);

        let exported = staged.export();
        let assets: Vec<AssetChange> = exported.assets().cloned().collect();
        assert_eq!(assets.len(), 2);
        assert!(assets.contains(&AssetChange::Import(kept)));
        assert!(assets.contains(&AssetChange::Discard(dropped)));
        assert!(exported.iter().next().is_none());
    }
}
