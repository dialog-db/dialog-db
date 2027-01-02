//! A standing fold: a [`Fold`] kept current from a subscription of each
//! of its two queries, each group folded again in memory when a row of
//! it moves.
//!
//! A [`Subscription`] of a fold asks the whole fold again on every poll
//! that touches it, since a fold cannot be restricted to one entity: a
//! change to one group reads every group. A [`FoldSubscription`] keeps
//! what the fold is made of instead:
//!
//! - a subscription of the groups query and one of the inputs query,
//!   each maintained as any subscription is;
//! - the bindings of every input row, by the key of its group, whether
//!   or not that group holds;
//! - the bindings of every group row that holds, by its key;
//! - the folded row each group last gave, to report it retracted when
//!   it changes.
//!
//! A poll polls both subscriptions, applies what each reports to the
//! rows it keeps, and folds each group a moved row is of again with
//! [`Fold::fold_groups`], the function [`Fold`]'s own evaluation folds
//! with, over the rows it keeps: no read. A group whose folded row
//! changed reports the old row retracted and the new one asserted, one
//! that started to hold is asserted, one that stopped is retracted, and
//! one whose row is unchanged reports nothing. Its keys and its rows are
//! made by [`Fold::key`] and [`Application::realize`] as a
//! [`select`](crate::Branch::query) of the fold makes them, so a
//! maintained row and a selected one are the same.
//!
//! The inner subscriptions report conclusions, and a fold joins and
//! folds bindings: each conclusion is turned back into the bindings it
//! was realized from by [`Application::bindings`], which attribute
//! queries, concept queries and folds give. A poll that meets a
//! conclusion without them fails.
//!
//! A group of ten thousand rows folded again for each row that moved
//! costs ten thousand rows a change. Where every entry of the fold has a
//! [`Running`] value (`count`, `count-distinct`, `sum`, `min`, `max`; see
//! [`Reduce::runs`]), a group is kept by one once it has moved: the poll
//! notes each input row it adds to a group and takes away, and the
//! group's running value takes those rows in, joined with its group row,
//! and gives its row; no fold. It keeps exactly what a fold of the
//! group's rows needs, so it gives the row such a fold gives, and the
//! poll reports it as it reports a folded one. A group is read whole
//! again instead, its running value made again from all its rows (and
//! its rows folded where none can be made), when the
//! value cannot take a change in (an integer `sum` met by a float, the
//! last row holding a `max` taken away, a value a `min` cannot order),
//! when a row of its groups query moved, when it has no input row or
//! more than one group row, and on the first poll, which gives no group
//! a running value: a group gets one when it first moves.
//!
//! What it keeps, beside the rows: for each group that has a running
//! value, a number for `count` and `sum` and the chosen value for `min`
//! and `max`, and for `count-distinct` the bytes of each distinct value
//! with the number of rows holding it, no more entries than the group
//! has input rows.
//!
//! A fold with an entry that orders by standing (`last`, `top`, and
//! `max` or `min` over a listing; see
//! [`ReduceEntry::orders_by_standing`]) is not folded again from the
//! rows kept here, which carry no standing: a poll in which a row of
//! either query moved evaluates the whole fold afresh, as a `select`
//! does, and reports how its rows differ from the ones last reported.
//! Each such evaluation counts as a recompute.
//!
//! [`ReduceEntry::orders_by_standing`]: dialog_query::reduce::ReduceEntry::orders_by_standing
//!
//! An inner subscription reports a row once, however many derivations
//! it has, so the rows kept here are a set: a query whose evaluation
//! yields one row twice is folded once here and twice by a `select`.
//! Attribute and concept queries yield each row once.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::mem;

use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::{Changes, Overlaid, Statement};
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::attribute::query::only::AttributeQueryOnly;
use dialog_query::error::EvaluationError;
use dialog_query::query::{Application, PremiseQuery};
use dialog_query::reduce::{Reduce, ReduceEntry, Running};
use dialog_query::selection::Match;
use dialog_query::unmade::LimitsMet;
use dialog_query::{ConceptQuery, Conclusion, DynamicAttributeQuery, Fold, FoldConclusion};

use super::{Delta, Subscription};
use crate::{Branch, Entry, OpenStackEnv, Stack};

/// How many times one poll polls both inner subscriptions again when
/// something they read moved while they were polled. Past it the poll
/// reports what it folded; the move is a change the inner subscriptions
/// report on the next poll, which folds the groups it touches again.
const ROUNDS: usize = 8;

/// The rows of one query a fold keeps, by group key: each conclusion
/// with the bindings it was realized from.
type Rows<C> = HashMap<Vec<u8>, Vec<(C, Match)>>;

/// The changes to one group not yet taken into its running value.
#[derive(Default)]
struct Journal {
    /// The bindings of each input row added (`true`) or taken away, in
    /// the order the inner subscription reported them.
    inputs: Vec<(bool, Match)>,
    /// Whether a row of the groups query moved under this key.
    regrouped: bool,
}

/// A standing [`Fold`] over a branch, kept current from a subscription
/// of its groups query and one of its inputs query (see the [module
/// docs](self)). Created by [`Branch::subscribe_fold`] or
/// [`Stack::fold_subscription`]; driven by [`poll`](Self::poll).
pub struct FoldSubscription<G: Application, Q: Application, I = Subscription<Q>> {
    fold: Fold<G, Q>,
    groups: Subscription<G>,
    inputs: I,
    /// The group rows that hold, by key.
    held: Rows<G::Conclusion>,
    /// Every input row, by the key of its group. Empty for a fold over
    /// one query, whose group rows are its inputs (see
    /// [`joined`](Self::joined)).
    rows: Rows<Q::Conclusion>,
    /// The folded row each group last reported, by key.
    folded: HashMap<Vec<u8>, FoldConclusion>,
    /// The limits met by each group left out because a value it folds to,
    /// or its projection, is past one.
    outgrown: HashMap<Vec<u8>, LimitsMet>,
    /// What the last fresh evaluation of the whole fold left out.
    whole: Vec<Entry>,
    /// The keys of groups a moved row is of, not yet folded again: kept
    /// across a poll that failed, so the next one folds them.
    pending: BTreeSet<Vec<u8>>,
    initialized: bool,
    /// Groups folded again in memory so far.
    refolds: usize,
    /// Whether every entry of the fold has a running value (see
    /// [`Reduce::runs`]), so that a group can be kept by one.
    runs: bool,
    /// The running value of each group that has one, by key: what its
    /// kept input rows fold to, as of the rows kept before the changes
    /// [`journal`](Self::journal) holds for it.
    running: HashMap<Vec<u8>, Running>,
    /// Each pending group's changes not yet taken into its running
    /// value: the input rows added (`true`) and taken away, in the
    /// order they were, and whether a group row of its key moved.
    journal: HashMap<Vec<u8>, Journal>,
    /// Groups whose row was given by their running value so far.
    steps: usize,
    /// Whether an entry of the fold orders by standing, so that a poll
    /// that moved a row evaluates the fold afresh (see the [module
    /// docs](self)).
    afresh: bool,
    /// Fresh evaluations of the whole fold so far.
    evaluations: usize,
    /// What a [`LevelSubscription`] keeps of this level, when one stands
    /// over it; `None` otherwise, and then nothing of it is computed.
    levels: Option<Box<levels::Levelling>>,
}

/// A standing fold whose inputs are another fold, kept by a standing fold
/// of their own, level by level to whatever depth the fold has: see
/// [`Standing`].
pub type NestedFoldSubscription<G, Q> = FoldSubscription<G, Q, <Q as Standing>::Standing>;

/// A query a standing fold reads its input rows from, with what keeps
/// them current: a plain query is kept by a [`Subscription`], and a
/// [`Fold`] by a [`FoldSubscription`] over its own inputs, kept the same
/// way. So a fold whose inputs are a fold whose inputs are a fold stands
/// level by level from the one nested value, to any depth, and a change
/// is folded again at each level in memory, never by evaluating a level
/// again whole.
///
/// The levels are the fold's type, walked when it compiles: no level is
/// boxed and nothing is dispatched at run time. A query type of another
/// crate stands as a plain query does, kept by a [`Subscription`], by
/// implementing this trait with `type Standing = Subscription<Self>`.
pub trait Standing: Application + Sized {
    /// What keeps this query's rows current under a standing fold.
    type Standing: FoldInput<Self::Conclusion> + ConditionalSync;

    /// Keep this query current over `branch`, as [`Branch::subscribe`]
    /// reads it.
    fn stand_over_branch(self, branch: &Branch) -> Self::Standing;

    /// Keep this query current over `stack`, the stack's alone, as
    /// [`Stack::subscription`] reads it.
    fn stand_over_stack(self, stack: &Stack) -> Self::Standing;
}

/// A query that stands as itself, kept by a [`Subscription`].
macro_rules! standing_query {
    ($($query:ty),* $(,)?) => {
        $(
            impl Standing for $query {
                type Standing = Subscription<Self>;

                fn stand_over_branch(self, branch: &Branch) -> Subscription<Self> {
                    branch.subscribe(self)
                }

                fn stand_over_stack(self, stack: &Stack) -> Subscription<Self> {
                    stack.subscription(self)
                }
            }
        )*
    };
}

standing_query!(
    DynamicAttributeQuery,
    AttributeQueryAll,
    AttributeQueryOnly,
    ConceptQuery,
    PremiseQuery,
);

impl<G, Q> Standing for Fold<G, Q>
where
    G: Application + Clone + ConditionalSync,
    G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    Q: Standing + Clone + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    type Standing = FoldSubscription<G, Q, Q::Standing>;

    fn stand_over_branch(self, branch: &Branch) -> Self::Standing {
        FoldSubscription::new(
            branch.subscribe(self.groups().clone()),
            self.inputs().clone().stand_over_branch(branch),
            self,
        )
    }

    fn stand_over_stack(self, stack: &Stack) -> Self::Standing {
        FoldSubscription::new(
            stack.subscription(self.groups().clone()),
            self.inputs().clone().stand_over_stack(stack),
            self,
        )
    }
}

impl Branch {
    /// Register a standing fold over this branch: a
    /// [`FoldSubscription`], which keeps `fold` current from a
    /// subscription of each of its two queries and folds again only the
    /// groups a change moved a row of. The queries read the branch as
    /// [`Branch::subscribe`] does, its session overlay included, and so
    /// the rules laid on it.
    pub fn subscribe_fold<G: Application, Q: Application>(
        &self,
        fold: Fold<G, Q>,
    ) -> FoldSubscription<G, Q> {
        FoldSubscription::new(
            self.subscribe(fold.groups().clone()),
            self.subscribe(fold.inputs().clone()),
            fold,
        )
    }

    /// Register a standing fold whose inputs are a fold, to any depth:
    /// each level is a standing fold over the level below (see
    /// [`Standing`]), which keeps its own groups current and sends only
    /// their changes up.
    pub fn subscribe_nested_fold<G, Q>(&self, fold: Fold<G, Q>) -> NestedFoldSubscription<G, Q>
    where
        G: Application,
        Fold<G, Q>: Standing<Standing = NestedFoldSubscription<G, Q>>,
        Q: Standing,
    {
        fold.stand_over_branch(self)
    }
}

impl Stack {
    /// A standing fold over this stack, the stack's alone, as
    /// [`Stack::subscription`] is of a query: each of the fold's two
    /// queries is such a subscription.
    pub fn fold_subscription<G: Application, Q: Application>(
        &self,
        fold: Fold<G, Q>,
    ) -> FoldSubscription<G, Q> {
        FoldSubscription::new(
            self.subscription(fold.groups().clone()),
            self.subscription(fold.inputs().clone()),
            fold,
        )
    }

    /// Keep every level of a nested fold current over this stack, to
    /// any depth (see [`Standing`]).
    pub fn nested_fold_subscription<G, Q>(&self, fold: Fold<G, Q>) -> NestedFoldSubscription<G, Q>
    where
        G: Application,
        Fold<G, Q>: Standing<Standing = NestedFoldSubscription<G, Q>>,
        Q: Standing,
    {
        fold.stand_over_stack(self)
    }
}

impl<G, Q, I> FoldSubscription<G, Q, I>
where
    G: Application,
    Q: Application,
    I: FoldInput<Q::Conclusion>,
{
    /// This fold with `statement` laid over every evaluation of its
    /// queries, at every level of a nested fold, as
    /// [`Subscription::with`] lays one over a subscription: a deductive
    /// rule laid so derives what any level reads, and is written nowhere.
    /// Chainable. Laid after a poll, each query below evaluates afresh at
    /// the next poll and answers the change the statement makes, which
    /// the fold folds as it folds any other.
    ///
    /// A fold subscription is identified by its fold and what is laid
    /// over it, as a [`Subscription`] is by its query and what is laid
    /// ([`Subscription::identity`]): two fold subscriptions of one fold
    /// with different statements laid are different standing queries.
    pub fn with<S: Statement>(self, statement: S) -> Self {
        let mut laid = Changes::new();
        statement.assert(&mut Overlaid(&mut laid));
        self.laid_over(laid)
    }

    /// This fold with `laid` laid over its groups query and every level
    /// of its inputs.
    fn laid_over(mut self, laid: Changes) -> Self {
        self.groups = self.groups.with(laid.clone());
        self.inputs = self.inputs.lay(laid);
        self
    }
}

impl<G: Application, Q: Application, I> FoldSubscription<G, Q, I> {
    fn new(groups: Subscription<G>, inputs: I, fold: Fold<G, Q>) -> Self {
        let afresh = fold
            .reduce()
            .entries
            .iter()
            .any(ReduceEntry::orders_by_standing);
        let runs = !afresh && fold.reduce().runs();
        Self {
            fold,
            groups,
            inputs,
            held: HashMap::new(),
            rows: HashMap::new(),
            folded: HashMap::new(),
            outgrown: HashMap::new(),
            whole: Vec::new(),
            pending: BTreeSet::new(),
            initialized: false,
            refolds: 0,
            runs,
            running: HashMap::new(),
            journal: HashMap::new(),
            steps: 0,
            afresh,
            evaluations: 0,
            levels: None,
        }
    }

    /// The fold this subscription keeps.
    pub fn fold(&self) -> &Fold<G, Q> {
        &self.fold
    }

    /// The subscription of the fold's groups query.
    pub fn groups(&self) -> &Subscription<G> {
        &self.groups
    }

    /// The subscription of the fold's inputs query, which can itself
    /// be a standing fold. Never polled for a fold over one query
    /// ([`Fold::is_over_one`]): its groups' subscription gives its inputs.
    pub fn inputs(&self) -> &I {
        &self.inputs
    }

    /// The input rows kept for the group of `key`.
    fn joined<'k>(&'k self, key: &[u8]) -> impl Iterator<Item = &'k Match> + use<'k, G, Q, I> {
        let one = self.fold.is_over_one();
        let groups = self.held.get(key).filter(|_| one);
        let inputs = self.rows.get(key).filter(|_| !one);
        groups
            .into_iter()
            .flatten()
            .map(|(_, row)| row)
            .chain(inputs.into_iter().flatten().map(|(_, row)| row))
    }

    /// The folded rows as the last poll left them, one for each group.
    pub fn results(&self) -> impl Iterator<Item = &FoldConclusion> {
        self.folded.values()
    }

    /// How many groups have been folded so far: every group on the
    /// first poll, and on each later one the groups a moved row is of.
    pub fn refolds(&self) -> usize {
        self.refolds
    }

    /// How many times a group's row has been given by its running value
    /// instead of folded again (see the [module docs](self)).
    pub fn steps(&self) -> usize {
        self.steps
    }
}

mod sealed {
    use super::{Application, FoldSubscription, Subscription};

    pub trait Sealed {}
    impl<Q: Application> Sealed for Subscription<Q> {}
    impl<G: Application, Q: Application, I> Sealed for FoldSubscription<G, Q, I> {}
}

/// The source of a standing fold's input deltas.
#[doc(hidden)]
pub trait FoldInput<C>: sealed::Sealed + ConditionalSend {
    /// Poll the source for changes.
    fn poll_input<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> impl Future<Output = Result<Option<Delta<C>>, EvaluationError>> + ConditionalSend + 'a;

    /// Whole evaluations performed by this source.
    fn recomputes(&self) -> usize;

    /// Incremental maintenances performed by this source.
    fn maintenances(&self) -> usize;

    /// The field this source's rows project, when it is a fold level.
    fn projection(&self) -> Option<&str> {
        None
    }

    /// Keep this source as a level of a [`LevelSubscription`] (see
    /// [`levels`]): `outer` are the grouping fields of the level above,
    /// and `read_whole` whether that level reads this one's projection
    /// otherwise than through a collecting `distinct`.
    fn enter_levels(&mut self, _outer: &[String], _read_whole: bool) {}

    /// The changes this source's last poll made, as a level.
    fn take_lifted(&mut self) -> Vec<Lifted> {
        Vec::new()
    }

    /// Every row this source holds as a level, with its bindings.
    fn level_rows(&self) -> Result<Vec<(Match, LevelRow)>, EvaluationError> {
        Ok(Vec::new())
    }
    /// Rows this source and the levels below it have built as levels.
    fn rows_built(&self) -> usize {
        0
    }

    /// The counts of this source and every fold level below it,
    /// outermost first: none for a plain query.
    fn level_counts(&self, _counts: &mut Vec<LevelCounts>) {}

    /// What the rows this source and every level below it hold left
    /// out, added to `into`, each once: what their evaluations reported
    /// (see [`Subscription::report`]).
    fn left_out(&self, into: &mut Vec<Entry>);

    /// This source with `laid` laid over every evaluation of it, at
    /// every level below.
    fn lay(self, laid: Changes) -> Self
    where
        Self: Sized;
}

impl<Q> FoldInput<Q::Conclusion> for Subscription<Q>
where
    Q: Application + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
{
    fn poll_input<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> impl Future<Output = Result<Option<Delta<Q::Conclusion>>, EvaluationError>> + ConditionalSend + 'a
    {
        self.results.count();
        self.poll(env)
    }

    fn recomputes(&self) -> usize {
        self.recomputes()
    }

    fn maintenances(&self) -> usize {
        self.maintenances()
    }

    fn left_out(&self, into: &mut Vec<Entry>) {
        for entry in self.report.entries() {
            if !into.contains(&entry) {
                into.push(entry);
            }
        }
    }

    fn lay(self, laid: Changes) -> Self {
        self.with(laid)
    }
}

impl<G, Q, I> FoldSubscription<G, Q, I>
where
    G: Application + ConditionalSync,
    G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    Q: Application + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    I: FoldInput<Q::Conclusion> + ConditionalSync,
{
    /// What the rows this subscription holds left out, each once: what its
    /// group rows and its input rows did ([`Subscription::report`]), and
    /// what folding them does now, a group left out because a value of it
    /// would be past a limit ([`Entry::RowsLeftOut`]).
    pub fn leaves_out(&self) -> Vec<Entry> {
        let mut left_out = Vec::new();
        self.left_out(&mut left_out);
        left_out
    }
}

impl<G, Q, I> FoldInput<FoldConclusion> for FoldSubscription<G, Q, I>
where
    G: Application + ConditionalSync,
    G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    Q: Application + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    I: FoldInput<Q::Conclusion> + ConditionalSync,
{
    fn poll_input<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> impl Future<Output = Result<Option<Delta<FoldConclusion>>, EvaluationError>>
    + ConditionalSend
    + 'a {
        self.poll(env)
    }

    fn recomputes(&self) -> usize {
        self.recomputes()
    }

    fn maintenances(&self) -> usize {
        self.maintenances()
    }

    fn projection(&self) -> Option<&str> {
        self.fold.projection_field()
    }

    fn enter_levels(&mut self, outer: &[String], read_whole: bool) {
        self.enter(outer, read_whole);
    }

    fn take_lifted(&mut self) -> Vec<Lifted> {
        self.take_levelled()
    }

    fn level_rows(&self) -> Result<Vec<(Match, LevelRow)>, EvaluationError> {
        self.level()
    }

    fn rows_built(&self) -> usize {
        self.built()
    }

    fn level_counts(&self, counts: &mut Vec<LevelCounts>) {
        counts.push(LevelCounts {
            refolds: self.refolds(),
            recomputes: self.recomputes(),
        });
        self.inputs.level_counts(counts);
    }

    fn left_out(&self, into: &mut Vec<Entry>) {
        self.groups.left_out(into);
        self.inputs.left_out(into);
        let met: LimitsMet = self.outgrown.values().flatten().copied().collect();
        let own = met
            .into_iter()
            .map(|limit| Entry::RowsLeftOut { rule: None, limit });
        for entry in own.chain(self.whole.iter().cloned()) {
            if !into.contains(&entry) {
                into.push(entry);
            }
        }
    }

    fn lay(self, laid: Changes) -> Self {
        self.laid_over(laid)
    }
}

/// Which query's rows a delta [`apply`] applies is of.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Groups,
    Inputs,
}

/// Add a conclusion's bindings to `rows` under its group's key, or take
/// them away, and note the key; with a journal, note there too that a
/// group row of the key moved, or each input row added and taken away.
fn apply<C: PartialEq>(
    rows: &mut Rows<C>,
    touched: &mut BTreeSet<Vec<u8>>,
    mut journal: Option<(&mut HashMap<Vec<u8>, Journal>, Side)>,
    key: impl Fn(&Match) -> Result<Vec<u8>, EvaluationError>,
    bindings: impl Fn(&C) -> Option<Match>,
    delta: Delta<C>,
) -> Result<(), EvaluationError> {
    let unbound = || EvaluationError::Planning {
        message: "a fold under a subscription folds the bindings behind each row of its \
                  queries, and this query does not give them (Application::bindings)"
            .to_string(),
    };
    for conclusion in delta.retracted {
        let row = bindings(&conclusion).ok_or_else(unbound)?;
        let key = key(&row)?;
        if let Some(kept) = rows.get_mut(&key) {
            if let Some(at) = kept.iter().position(|(held, _)| *held == conclusion) {
                let (_, row) = kept.swap_remove(at);
                if let Some((journal, side)) = journal.as_mut() {
                    note(journal, *side, &key, false, row);
                }
            }
            if kept.is_empty() {
                rows.remove(&key);
            }
        }
        touched.insert(key);
    }
    for conclusion in delta.asserted {
        let row = bindings(&conclusion).ok_or_else(unbound)?;
        let key = key(&row)?;
        if let Some((journal, side)) = journal.as_mut() {
            note(journal, *side, &key, true, row.clone());
        }
        rows.entry(key.clone()).or_default().push((conclusion, row));
        touched.insert(key);
    }
    Ok(())
}

/// Note in `journal` a row of `side` added under `key`, or taken away.
fn note(journal: &mut HashMap<Vec<u8>, Journal>, side: Side, key: &[u8], added: bool, row: Match) {
    let entry = journal.entry(key.to_vec()).or_default();
    match side {
        Side::Groups => entry.regrouped = true,
        Side::Inputs => entry.inputs.push((added, row)),
    }
}

/// Take a group's input changes into its running value, as joined with
/// its one group row, and give the row the value now folds to; `None`
/// when it cannot, having dropped what it could not keep: the group is
/// then folded again.
fn step(
    reduce: &Reduce,
    group: &Match,
    running: &mut Running,
    journal: Journal,
) -> Result<Option<Match>, EvaluationError> {
    if journal.regrouped {
        return Ok(None);
    }
    for (added, input) in journal.inputs {
        // An input row that does not join the group row is no row of
        // the group, as a fold of the group drops it.
        let Some(row) = group.clone().combine(&input) else {
            continue;
        };
        let took = if added {
            running.add(reduce, &row)
        } else {
            running.remove(reduce, &row)
        };
        if !took {
            return Ok(None);
        }
    }
    running.finish(reduce)
}

/// The running value of a group, from its one group row and every input
/// row it keeps, joined as a fold of the group joins them; `None` when
/// a row is one it cannot take, or none joins.
fn build<'r>(
    reduce: &Reduce,
    group: &Match,
    inputs: impl IntoIterator<Item = &'r Match>,
) -> Option<Running> {
    let mut running = Running::new(reduce)?;
    for input in inputs {
        if let Some(row) = group.clone().combine(input)
            && !running.add(reduce, &row)
        {
            return None;
        }
    }
    (running.rows() > 0).then_some(running)
}

impl<G, Q, I> FoldSubscription<G, Q, I>
where
    G: Application + Clone + ConditionalSync,
    G::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    Q: Application + Clone + ConditionalSync,
    Q::Conclusion: Conclusion + PartialEq + Clone + ConditionalSync,
    I: FoldInput<Q::Conclusion> + ConditionalSync,
{
    /// Full evaluations so far: of the inner queries, both together,
    /// each one's first poll and every fallback from its maintenance;
    /// and of the whole fold, for one that orders by standing.
    pub fn recomputes(&self) -> usize {
        self.groups.recomputes() + self.inputs.recomputes() + self.evaluations
    }

    /// Polls of the inner queries maintained incrementally so far, of
    /// both together.
    pub fn maintenances(&self) -> usize {
        self.groups.maintenances() + self.inputs.maintenances()
    }

    /// Poll the fold against the branch's current state, as
    /// [`Subscription::poll`] polls a query.
    ///
    /// Returns `Ok(None)` when neither inner subscription reports a
    /// change and no group is waiting to be folded again. Otherwise
    /// returns `Ok(Some(delta))`: the first poll asserts every group's
    /// row, and a later one reports each group whose row moved.
    ///
    /// The two inner subscriptions read one state. Each pins what it
    /// reads at the state it finds when its poll begins, so the poll
    /// notes where the branch, its overlay and the stack's layers stand
    /// before polling both and checks they stand there still after: when
    /// something moved in between, it polls both again, and their
    /// reports add up, until a pair of polls begins and ends at one
    /// stamp, or for [`ROUNDS`] pairs.
    ///
    /// What one inner subscription reported is applied to the rows kept
    /// before the other is polled, and the groups it moved are kept until
    /// they are folded, so a poll that fails loses nothing: the next one
    /// folds them, and reports their rows against the ones last reported.
    pub async fn poll<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> Result<Option<Delta<FoldConclusion>>, EvaluationError> {
        let mut reported = false;
        // The changes the level below made, when this is a level.
        let mut below = Vec::new();
        for _ in 0..ROUNDS {
            let stamp = self.groups.stamp();
            if let Some(delta) = self.groups.poll_input(env).await? {
                reported = true;
                if let Some(levels) = self.levels.as_mut() {
                    for conclusion in delta.asserted.iter().chain(&delta.retracted) {
                        if let Some(row) = self.groups.query.bindings(conclusion) {
                            levels.regrouped.insert(self.fold.key(&row)?);
                        }
                    }
                }
                let (fold, groups) = (&self.fold, &self.groups);
                apply(
                    &mut self.held,
                    &mut self.pending,
                    self.runs.then_some((&mut self.journal, Side::Groups)),
                    |row| fold.key(row),
                    |conclusion| groups.query.bindings(conclusion),
                    delta,
                )?;
            }
            // A fold over one query has what moved among its inputs in
            // what moved among its groups.
            let polled = if self.fold.is_over_one() {
                None
            } else {
                self.inputs.poll_input(env).await?
            };
            if self.levels.is_some() {
                below.extend(self.inputs.take_lifted());
            }
            if let Some(delta) = polled {
                reported = true;
                let fold = &self.fold;
                apply(
                    &mut self.rows,
                    &mut self.pending,
                    self.runs.then_some((&mut self.journal, Side::Inputs)),
                    |row| fold.key(row),
                    |conclusion| fold.inputs().bindings(conclusion),
                    delta,
                )?;
            }
            if self.groups.stamp() == stamp {
                break;
            }
        }
        if self.initialized && !reported && self.pending.is_empty() {
            return Ok(None);
        }
        if self.afresh {
            let first = !self.initialized;
            let delta = self.evaluate_afresh(env).await?;
            if self.levels.is_some() && !first {
                let mut moved: HashMap<Vec<u8>, (Option<FoldConclusion>, Option<FoldConclusion>)> =
                    HashMap::new();
                for (side, rows) in [(false, &delta.retracted), (true, &delta.asserted)] {
                    for row in rows {
                        let bindings =
                            self.fold
                                .bindings(row)
                                .ok_or_else(|| EvaluationError::Planning {
                                    message: "a folded row gives its bindings".to_string(),
                                })?;
                        let slot = moved.entry(self.fold.key(&bindings)?).or_default();
                        if side {
                            slot.1 = Some(row.clone());
                        } else {
                            slot.0 = Some(row.clone());
                        }
                    }
                }
                let moved = moved
                    .into_iter()
                    .map(|(key, (before, after))| (key, before, after))
                    .collect();
                self.record_levels(moved, below, false)?;
            } else {
                self.record_levels(Vec::new(), below, first)?;
            }
            return Ok(Some(delta));
        }

        // Every fallible step runs before what was reported changes, so
        // a fold that fails leaves the last reported rows in place.
        // A group's running value takes its changes in as it gives its
        // row, and is consistent with the rows kept whether or not a
        // later group's fold fails: a key it has taken in is still
        // pending, with nothing left to take in.
        let mut now = Vec::with_capacity(self.pending.len());
        let (mut refolds, mut steps) = (0, 0);
        let reduce = self.fold.reduce();
        for key in &self.pending {
            // A level that only collects the level below, or reads its
            // group row, leaves a group whose own rows did not move
            // unfolded: its holes did not change (see [`levels`]).
            if self.initialized
                && self
                    .levels
                    .as_deref()
                    .is_some_and(|levels| levels.skips && !levels.regrouped.contains(key))
                && self.folded.contains_key(key)
                && self.held.contains_key(key)
            {
                self.journal.remove(key);
                self.running.remove(key);
                now.push(None);
                continue;
            }
            let journal = self.journal.remove(key).unwrap_or_default();
            let mut met = LimitsMet::new();
            let row = match self.held.get(key) {
                Some(groups) => {
                    let filled = self.joined(key).next().is_some();
                    // A running value keeps a group of one group row with
                    // inputs: one of no inputs is folded over inputs all
                    // absent, and one of two group rows over each.
                    let one = match groups.as_slice() {
                        [(_, group)] if filled => Some(group),
                        _ => None,
                    };
                    let stepped = match (one, self.running.get_mut(key)) {
                        (Some(group), Some(running)) => step(reduce, group, running, journal)?,
                        _ => None,
                    };
                    let folded = match stepped {
                        Some(row) => {
                            steps += 1;
                            Some(row)
                        }
                        None => {
                            self.running.remove(key);
                            refolds += 1;
                            // Past the first poll a group folded again is
                            // one that moved: it gets a running value for
                            // its next change, made from its rows, which
                            // gives its row as a fold of them would. Where
                            // none can be made the rows are folded.
                            let built = match one {
                                Some(group) if self.runs && self.initialized => {
                                    build(reduce, group, self.joined(key))
                                }
                                _ => None,
                            };
                            let row = match &built {
                                Some(running) => running.finish(reduce)?,
                                None => None,
                            };
                            match (built, row) {
                                (Some(running), Some(row)) => {
                                    self.running.insert(key.clone(), running);
                                    Some(row)
                                }
                                _ => self
                                    .fold
                                    .fold_groups(
                                        groups.iter().map(|(_, row)| row),
                                        |key| self.joined(key),
                                        &mut met,
                                    )?
                                    .into_iter()
                                    .next(),
                            }
                        }
                    };
                    match folded {
                        Some(row) => self.fold.realize_group(row, &mut met)?,
                        None => None,
                    }
                }
                None => {
                    self.running.remove(key);
                    None
                }
            };
            match met.is_empty() {
                true => self.outgrown.remove(key),
                false => self.outgrown.insert(key.clone(), met),
            };
            now.push(Some(row));
        }
        self.refolds += refolds;
        self.steps += steps;

        let mut delta = Delta {
            asserted: Vec::new(),
            retracted: Vec::new(),
        };
        // A first poll's rows go out as the snapshot, so it notes no
        // change of a group (see [`levels`]).
        let first = !self.initialized;
        let levelled = self.levels.is_some() && !first;
        let mut moved = Vec::new();
        for (key, row) in mem::take(&mut self.pending).into_iter().zip(now) {
            // A group left unfolded (see above).
            let Some(row) = row else {
                continue;
            };
            let after = if levelled { row.clone() } else { None };
            let kept = levelled.then(|| key.clone());
            let before = match row {
                Some(row) => {
                    if self.folded.get(&key) == Some(&row) {
                        continue;
                    }
                    delta.asserted.push(row.clone());
                    self.folded.insert(key, row)
                }
                None => self.folded.remove(&key),
            };
            if let Some(key) = kept {
                moved.push((key, before.clone(), after));
            }
            if let Some(before) = before {
                delta.retracted.push(before);
            }
        }
        self.initialized = true;
        self.record_levels(moved, below, first)?;
        Ok(Some(delta))
    }

    /// Evaluate the whole fold afresh, over what the inner queries read,
    /// and report how its rows differ from the ones last reported: what
    /// a poll of a fold that orders by standing does.
    async fn evaluate_afresh<'a, Env: OpenStackEnv>(
        &'a mut self,
        env: &'a Env,
    ) -> Result<Delta<FoldConclusion>, EvaluationError> {
        // A subscription's first poll is a whole evaluation, read as the
        // inner subscriptions read: the same branch, and the same stack.
        let mut whole = Subscription::over(
            self.groups.branch.clone(),
            self.groups.stack.clone(),
            self.fold.clone(),
        );
        let rows = whole
            .poll(env)
            .await?
            .map(|delta| delta.asserted)
            .unwrap_or_default();
        let mut now = HashMap::with_capacity(rows.len());
        for row in rows {
            let bindings = self
                .fold
                .bindings(&row)
                .ok_or_else(|| EvaluationError::Planning {
                    message: "a folded row gives its bindings".to_string(),
                })?;
            now.insert(self.fold.key(&bindings)?, row);
        }
        self.evaluations += 1;
        self.whole = whole.report.entries();
        let mut delta = Delta {
            asserted: Vec::new(),
            retracted: Vec::new(),
        };
        for (key, before) in &self.folded {
            if now.get(key) != Some(before) {
                delta.retracted.push(before.clone());
            }
        }
        for (key, row) in &now {
            if self.folded.get(key) != Some(row) {
                delta.asserted.push(row.clone());
            }
        }
        self.folded = now;
        self.pending.clear();
        self.initialized = true;
        Ok(delta)
    }
}

mod deep;
pub use deep::DeepSubscription;

mod levels;
pub use levels::{
    LevelBatch, LevelBroadcast, LevelChange, LevelCounts, LevelNode, LevelRefused, LevelReplica,
    LevelRow, LevelSnapshot, LevelSubscription, Lifted, Lineage, RowKey,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod running_tests;
