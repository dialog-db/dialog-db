use super::Plan;
use super::conclusion::{Conclusion, concluding};
use super::fit::{PlanChecks, fitting};
use super::segments::{SEGMENT, Segments};
use crate::attribute::The;
use crate::attribute::query::all::pushes_interval;
use crate::attribute::query::{DynamicAttributeQuery, PROBE_LOOKAHEAD};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::affected::reads_of_premise;
use crate::concept::query::nesting::Descent;
use crate::concept::query::{ConceptNarrowing, ConceptQuery};
use crate::corpus::CorpusRelation;
use crate::merge_join::{Missing, held_merge_join, left_merge_join, multi_merge_join_repeating};
use crate::notation::is_gathered;
use crate::optional::OptionalAttributeQuery;
use crate::recall::Recall;
use crate::rule::statement::Reach;
use crate::schema::Requirement;
use crate::selection::{Match, Run, Selection, Unread};
use crate::source::DerivesRelation;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::unmade::Maker;
use crate::{Binding, Environment, EvaluationError, Parameters, SortOrder, Term};
use core::pin::{Pin, pin};
use dialog_capability::{Pending, Provider};
use dialog_common::ConditionalSync;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    AtHand, AtMost, Estimate, Likelihood, Narrowest, Preload, PreloadRequest, Select, Selector,
    Value,
};
use futures_util::future::{self, Either, join_all, ready, try_join, try_join_all};
use futures_util::stream::Fuse;
use futures_util::{FutureExt, StreamExt, TryFutureExt, TryStreamExt, ready, stream};
use std::cell::OnceCell;
use std::collections::{BTreeSet, HashSet};
use std::future::{Future, poll_fn};
use std::mem;
use std::ops::Range;
use std::ptr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::vec::IntoIter;

/// The rows given to a plan that may be left for another, which is then given
/// the same ones: they are kept until it is told which plan goes on.
struct Replayed<'a> {
    rows: Fuse<Pin<Box<dyn Selection + 'a>>>,
    /// The rows given so far, while they may have to be given again.
    kept: Option<Vec<Result<Match, EvaluationError>>>,
    /// What is given before more of `rows`.
    next: IntoIter<Result<Match, EvaluationError>>,
}

impl<'a> Replayed<'a> {
    /// `first` and then the `rest`.
    fn new(first: Match, rest: Pin<Box<dyn Selection + 'a>>) -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            rows: rest.fuse(),
            kept: Some(vec![Ok(first.clone())]),
            next: vec![Ok(first)].into_iter(),
        }))
    }

    /// The rows that are still to be given.
    fn rows(given: &Arc<Mutex<Self>>) -> impl Selection + use<'a> {
        let given = given.clone();
        stream::poll_fn(move |context| {
            let mut given = lock(&given);
            if let Some(row) = given.next.next() {
                return Poll::Ready(Some(row));
            }
            let row = ready!(given.rows.poll_next_unpin(context));
            if let (Some(kept), Some(row)) = (&mut given.kept, &row) {
                kept.push(row.clone());
            }
            Poll::Ready(row)
        })
    }

    /// Give every row again, once.
    fn again(&mut self) {
        self.next = self.kept.take().unwrap_or_default().into_iter();
    }

    /// Keep none any more: the plan they are given to goes on.
    fn settle(&mut self) {
        self.kept = None;
    }
}

fn lock<'l, 'a>(given: &'l Mutex<Replayed<'a>>) -> MutexGuard<'l, Replayed<'a>> {
    given.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Largest ratio of the widest to narrowest scan range estimate that still
/// takes the merge path. Above it, one scan is selective enough that a nested
/// loop driving from it reads fewer blocks than a merge scanning every range
/// in full.
///
/// The estimates come from the tree (per-child
/// [`Scale`](dialog_search_tree::Scale) sums with exact edges, a couple of
/// blocks per level per scan), so an
/// all-broad concept join — every attribute a full entity range — has a ratio
/// near 1, while pinning one attribute to a value collapses that scan's range
/// to a narrow band and pushes the ratio well past this threshold.
const MERGE_COST_BALANCE: usize = 3;

/// The ratio up to which the scans are merged where the narrow one is of one
/// number and the loop's probes read leaves nothing else reads (see
/// [`checks_cells`]), whatever is held: a merge hands over its first row at
/// once and takes no more round trips.
const MERGE_NUMBER_BALANCE: usize = 20;

/// The ratio up to which they are merged where those leaves would have to be
/// fetched: about how many facts a leaf holds.
///
/// The loop reads up to a leaf for each row of the narrow scan, and a merge
/// the leaves the widest scan's facts lie on. Up to this ratio the merge reads
/// the fewer of them, and so takes no more round trips, a site answering a
/// bounded number of reads at once. With the leaves at hand the loop is many
/// times the faster.
const MERGE_FETCHING_BALANCE: usize = 256;

/// How many rows are looked up at once. A range that holds no more is read as
/// a range whatever is estimated of it.
pub(crate) const LOOKED_UP: usize = 1024;

/// A range is kept, and the plan without it not taken. See
/// [`Conjunction::ranges_widely`].
struct Kept;

/// Up to how many entities the loop drives from beside a read that picks a
/// claim of each: it looks these up in a group or two, in no more round trips
/// than a merge takes ([`PROBE_LOOKAHEAD`]).
const PICKED_FOR: usize = PROBE_LOOKAHEAD;

/// The ratio of the claims to pick from to the entities up to which the two
/// are merged where the tree is at hand. Above it the loop is the faster
/// there, and a merge is taken only where the tree is waited for, up to
/// [`MERGE_FETCHING_BALANCE`].
const PICKED_BALANCE: usize = 8;

/// How many rows of the narrow scan are looked at to say whether what the
/// loop reads is at hand. The first row waits for the look, so it is short. A
/// replica may hold the leaves of these rows alone, and the loop then fetches
/// the rest: it takes the trips it always took there.
const LOOKED_AT: usize = 8;

/// Whether `query`, reading `selector`, checks each fact it finds against the
/// fact's cell: a scan of one value, or a range of them, under cardinality
/// one. It reads the entity leaf of every fact it admits, and the other
/// fields of that entity lie on the same leaf, so a nested loop probes them
/// for nothing and a merge only adds a range to read.
fn checks_cells(query: &DynamicAttributeQuery, selector: &Selector<Constrained>) -> bool {
    matches!(query, DynamicAttributeQuery::Only(_))
        && selector.entity().is_none()
        && (selector.value().is_some()
            || selector.value_lower().is_some()
            || selector.value_upper().is_some())
}

/// Whether `query` reads one number, written in it or bound by `base`.
fn asks_a_number(query: &DynamicAttributeQuery, base: &Match) -> bool {
    let value = match query.is() {
        Term::Constant(value) => Some(value),
        Term::Variable { name, .. } => name
            .as_ref()
            .and_then(|name| base.get(name))
            .and_then(Binding::as_value),
    };
    value.is_some_and(|value| value.data_type().is_number())
}

/// Whether `step` works on the row it is given and asks the store nothing: a
/// formula, a constraint, or either under `unless`.
fn is_computed(step: &Plan) -> bool {
    match step {
        Plan::Formula(..) | Plan::Constraint(..) => true,
        Plan::Negate(_, inner) => is_computed(inner),
        _ => false,
    }
}

/// The computed steps of a plan met so far, and what a read after them needs
/// of them.
#[derive(Default)]
struct Computed<'a> {
    /// The variables they bind.
    binds: Vec<&'a Environment>,
    /// Whether one of them binds nothing, and so only leaves rows out.
    selects: bool,
}

impl<'a> Computed<'a> {
    fn add(&mut self, step: &'a Plan) {
        match step.binds().is_empty() {
            true => self.selects |= !gives_unasked(step),
            false => self.binds.push(step.binds()),
        }
    }

    /// Whether `read` has to stay after them. It does where it looks up what
    /// one of them binds. It does too where one leaves rows out: the loop
    /// then looks up the rows that are left, which may be few, and a merge
    /// would read all of them.
    fn precedes(&self, read: &Plan) -> bool {
        self.selects
            || (!self.binds.is_empty()
                && terms_of(read)
                    .iter()
                    .filter_map(|(_, term)| term.name())
                    .any(|name| self.binds.iter().any(|binds| binds.contains(name))))
    }
}

/// Whether `step` is a formula that gives what nothing asks for, a blank, and
/// so compares nothing: that it binds nothing does not say that it leaves rows
/// out.
fn gives_unasked(step: &Plan) -> bool {
    let Plan::Formula(_, query) = step else {
        return false;
    };
    let (cells, terms) = (query.cells(), query.parameters());
    let given = terms.iter().filter(|(cell, _)| {
        let cell = cells.get(cell.as_str());
        cell.is_some_and(|cell| matches!(cell.requirement(), Requirement::Optional))
    });
    let mut given = given.peekable();
    given.peek().is_some()
        && given.all(|(_, term)| matches!(term, Term::Variable { name: None, .. }))
}

/// The terms of a step that can be an input of a merge.
fn terms_of(read: &Plan) -> Parameters {
    match read {
        Plan::Scan(_, query) => query.parameters(),
        Plan::OptionalScan(_, optional) => optional.query().parameters(),
        Plan::Concept(_, query) => query.parameters(),
        _ => Parameters::new(),
    }
}

/// An ordered sequence of [`Plan`] steps produced by the query planner.
///
/// A `Conjunction` is the main execution plan for a conjunction of premises.
/// The planner orders the steps so that each step's prerequisites are
/// satisfied by the bindings produced by earlier steps. At evaluation time,
/// the join feeds an initial [`Match`](crate::selection::Match) stream
/// through each step in order, progressively binding more variables.
///
/// The `cost` field is the sum of all step costs and is used when comparing
/// alternative plans (e.g. across different rule bodies in a [`Disjunction`](super::Disjunction)).
///
/// Create a `Conjunction` via [`Planner::plan`](super::Planner::plan). To
/// re-plan for a different scope, plan the rule's premises again; a
/// `Conjunction` is a finalized plan, not a re-planner.
#[derive(Debug, Clone, PartialEq)]
pub struct Conjunction {
    /// The ordered steps to execute
    pub steps: Vec<Plan>,
    /// Total execution cost
    pub cost: usize,
    /// Variables provided/bound by this join
    pub binds: Environment,
    /// Variables required in the environment to execute this join
    pub env: Environment,
    /// What the steps and the rule the plan is of check of the values they
    /// are given ([`PlanChecks`]). `None` for most plans, which are then
    /// evaluated as they are.
    pub checks: Option<Arc<PlanChecks>>,
    /// The fields of the rule the plan is of that a sized number type reads
    /// from what the steps bind ([`Conclusion`]). `None` for most plans.
    pub conclusions: Option<Arc<Vec<Conclusion>>>,
    /// Whether two steps or more can answer one binding with several rows,
    /// once for each value a blank meets, or for each layer a value is in
    /// where nothing reads which, and so multiply each other's rows: then the
    /// variables that nothing reads ([`TypeEnv::unread`]), by which no two
    /// rows are told apart. Said by the plan, which is evaluated far more
    /// often than it is made.
    ///
    /// [`TypeEnv::unread`]: crate::rule::types::TypeEnv::unread
    pub repeats: Option<Unread>,
    /// The plans that begin with each of the other reads this one might as
    /// well have begun with: reads by a value of what no more than how many
    /// facts hold it tells apart. `None` for most plans. Which one runs is
    /// chosen where it runs ([`begun_narrowest`](Self::begun_narrowest)), by
    /// what is stored then; the plan and the rule stay what they are.
    pub others: Option<Arc<Vec<Conjunction>>>,
}

impl Conjunction {
    /// What `change` makes of this plan, and of each of the
    /// [`others`](Self::others) of it that may run in its place.
    fn with_others(mut self, change: impl Fn(&Self) -> Self) -> Self {
        if let Some(others) = &self.others {
            self.others = Some(Arc::new(others.iter().map(change).collect()));
        }
        self
    }

    /// This plan, begun with the read it was planned with, whichever of its
    /// [`others`](Self::others) finds fewest: for the rules of a recursion. Its
    /// rounds follow one another through entities that no round knows ahead, so
    /// each may wait for a block of its own, and one that a longer read had
    /// fetched is one it need not wait for. And for the body of an effect,
    /// which a save waits for.
    pub fn as_planned(mut self) -> Self {
        self.others = None;
        self
    }

    /// This plan, each step of it that makes a value told apart as
    /// `maker`'s: what a row left out because the value is past a limit is
    /// said to be left out of ([`LeavesOut`]). `maker` is asked for only
    /// where a step makes one.
    ///
    /// [`LeavesOut`]: crate::unmade::LeavesOut
    pub fn made_by(self, maker: impl Fn() -> Maker) -> Self {
        // One for every step: it holds the whole body.
        let made = OnceCell::new();
        let hold = |mut plan: Self| {
            for step in plan.steps.iter_mut().filter(|step| step.makes()) {
                step.hold(made.get_or_init(&maker).clone());
            }
            plan
        };
        hold(self).with_others(|other| hold(other.clone()))
    }

    /// This plan with the kind of each named value narrowed on its scans:
    /// `bounds` names a scan's value variable and the kind a caller proved
    /// of it. A range reaches the scan through the kind, as in an attribute
    /// premise. A scan whose kinds have no meet keeps its own, and the
    /// comparison above still filters its rows.
    ///
    /// A bound can also name the attribute variable of a collection's scan,
    /// with the kind that holds the range of its keys as a range of the
    /// attribute (see `ConceptQuery::bounds`).
    pub fn bounded(&self, bounds: &[(String, Kind)]) -> Self {
        let mut bounded = self.clone();
        for step in &mut bounded.steps {
            let Plan::Scan(_, query) = step else {
                continue;
            };
            // A bound that names a scan's attribute variable is the range of
            // the keys of a collection, restated over the attribute. It
            // reaches the scan through the kind of the attribute slot.
            if let Some(name) = query.the().name()
                && let Some((_, caller)) = bounds.iter().find(|(field, _)| field == name)
            {
                let narrowed = match query.the().kind() {
                    Some(own) => own.intersect(caller),
                    None => Some(caller.clone()),
                };
                if let Some(kind) = narrowed {
                    **query = (**query).clone().with_subject_kinds(Some(kind), None);
                }
                continue;
            }
            let Some(name) = query.is().name() else {
                continue;
            };
            let Some((_, caller)) = bounds.iter().find(|(field, _)| field == name) else {
                continue;
            };
            let narrowed = match query.is().kind() {
                Some(own) => own.intersect(caller),
                None => Some(caller.clone()),
            };
            if let Some(kind) = narrowed
                && pushes_interval(&Term::<Any>::typed_var(name.to_string(), kind.clone()))
            {
                **query = (**query).clone().with_type(kind).ranged();
            }
        }
        bounded.with_others(|other| other.bounded(bounds))
    }

    /// This plan of a concept's own rule, which copies its stored facts, with
    /// each value read as it is stored, for a read that meets a number
    /// written out: the reader reads it through the type the field declares.
    pub(crate) fn reading_stored(&self) -> Self {
        let mut plan = self.clone();
        for step in &mut plan.steps {
            match step {
                Plan::Scan(_, query) => **query = (**query).clone().holding_stored(),
                Plan::Concept(header, query) => {
                    if let Some((stored, narrowing)) = query.holding_stored() {
                        *query = stored;
                        header.narrowing = Some(narrowing);
                    }
                }
                _ => {}
            }
        }
        plan.with_others(Self::reading_stored)
    }

    /// This plan where a variable of `named` is the entity it is given with,
    /// each read of what a step gathers ([`is_gathered`]) for it asking for
    /// that one. `None` where no step is read for one of them.
    ///
    /// A fold reads whole groups, and is made for the groups a read writes out
    /// and for every one where it writes out none, as the rows that read it
    /// may each bind another. So an entity the caller writes out has to reach
    /// the step as one written out.
    pub(crate) fn gathering_for(&self, named: &[(&str, &Value)]) -> Option<Self> {
        if named.is_empty() {
            return None;
        }
        let given = |name: Option<&str>| {
            let (_, value) = named.iter().find(|(given, _)| Some(*given) == name)?;
            Some((*value).clone())
        };
        let gathers = |query: &DynamicAttributeQuery| match query.the() {
            Term::Constant(Value::Symbol(the)) => is_gathered(the.as_str()),
            _ => false,
        };
        let mut plan: Option<Self> = None;
        for (at, step) in self.steps.iter().enumerate() {
            let asking = match step {
                Plan::Scan(header, query) if gathers(query) => given(query.of().name()).map(|of| {
                    let query = (**query).clone().of_entity(Term::Constant(of));
                    Plan::Scan(header.clone(), Box::new(query))
                }),
                Plan::OptionalScan(header, query) if gathers(query.query()) => {
                    given(query.of().name()).map(|of| {
                        let query = (**query).clone().of_entity(Term::Constant(of));
                        Plan::OptionalScan(header.clone(), Box::new(query))
                    })
                }
                Plan::Concept(header, query) if query.gathers() => {
                    let of = query.terms.get("this").and_then(Term::name);
                    given(of).map(|of| {
                        let mut query = query.clone();
                        query.terms.insert("this".into(), Term::Constant(of));
                        Plan::Concept(header.clone(), query)
                    })
                }
                Plan::Recall(header, recall) if recall.bound => {
                    let entity = recall.entity.name();
                    given(Some("this")).and_then(|this| {
                        let body = recall.body.gathering_for(&[(entity?, &this)])?;
                        let recall = Recall {
                            body: Arc::new(body),
                            ..recall.clone()
                        };
                        Some(Plan::Recall(header.clone(), recall))
                    })
                }
                _ => None,
            };
            if let Some(asking) = asking {
                plan.get_or_insert_with(|| self.clone()).steps[at] = asking;
            }
        }
        let others = plan.as_mut().and_then(|plan| plan.others.as_mut());
        if let Some(others) = others {
            let asking = |other: &Self| other.gathering_for(named).unwrap_or_else(|| other.clone());
            *others = Arc::new(others.iter().map(asking).collect());
        }
        plan
    }

    /// This plan with each named variable narrowed on its scans and nested
    /// concept reads: `narrowed` names a field whose caller narrowed it to a
    /// type (a primitive, sized number view, prefix, or other refinement)
    /// narrower than what the concept's own declaration carried. Stamping it
    /// on the inner scan lets election ignore values of other types and lets
    /// a value-pinned float lookup scan the widened interval of stored
    /// numbers that read as the value instead of doing an exact key lookup on
    /// the rounded representation.
    pub fn narrowed(&self, narrowed: &[(String, Kind)]) -> Self {
        let mut plan = self.clone();
        for step in &mut plan.steps {
            match step {
                Plan::Scan(_, query) => {
                    let Some(name) = query.is().name() else {
                        continue;
                    };
                    let Some((_, caller)) = narrowed.iter().find(|(field, _)| field == name) else {
                        continue;
                    };
                    let caller = caller.clone().required();
                    let met = match query.is().kind() {
                        Some(own) => own.intersect(&caller),
                        None => Some(caller),
                    };
                    if let Some(kind) = met {
                        **query = (**query).clone().with_type(kind);
                    }
                }
                Plan::Concept(header, query) => {
                    let touches = query.terms.iter().any(|(_, term)| {
                        term.name()
                            .is_some_and(|name| narrowed.iter().any(|(field, _)| field == name))
                    });
                    if !touches {
                        continue;
                    }
                    query.terms = query.terms.map_terms(|term| {
                        let Some(name) = term.name() else {
                            return term.clone();
                        };
                        let Some((_, caller)) = narrowed.iter().find(|(field, _)| field == name)
                        else {
                            return term.clone();
                        };
                        let met = match term.kind() {
                            Some(own) => own.intersect(caller),
                            None => Some(caller.clone()),
                        };
                        match met {
                            Some(kind) => Term::typed_var(name.to_string(), kind),
                            None => term.clone(),
                        }
                    });
                    header.narrowing = query.narrowing();
                }
                _ => {}
            }
        }
        plan.with_others(|other| other.narrowed(narrowed))
    }

    /// Evaluate this conjunction by executing all steps in order.
    /// Each step feeds its output as input to the next, building up bindings.
    ///
    /// Returns `Pin<Box<...>>` because each step's output type depends on the
    /// previous step. Boxing erases the nesting from the type and keeps each
    /// step at pointer size on the stack.
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate_within(selection, env, Descent::default())
    }

    /// [`evaluate`](Self::evaluate), the reads the steps make polled on
    /// `descent`: that of the read whose body this conjunction is, or
    /// none where it is evaluated by itself (see
    /// [`nesting`](crate::concept::query::nesting)).
    pub(crate) fn evaluate_within<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        // Evaluated by itself, a conjunction is the top of its
        // evaluation, and each step that reads is polled inside the
        // next as its input: with more than one, they are given one
        // descent to share, so that however many they are they are
        // polled with a bounded stack. One alone starts its own, when
        // it comes to read a concept.
        let descent = match self.steps.iter().filter(|step| step.reads()).nth(1) {
            Some(_) => descent.root(),
            None => descent,
        };
        if self.others.is_some() {
            return self.begun_narrowest(Box::pin(selection), env, descent);
        }

        // A conjunction whose every step is an attribute scan sorted on the
        // same free variable is an equi-join on that variable (the shape a
        // concept's implicit rule always has). Such a run *can* be evaluated
        // as an N-way merge: each scan runs once and the sorted outputs are
        // intersected, rather than probing the later scans once per row of
        // the earlier ones. Whether the merge actually wins depends on the
        // incoming row's bindings (a pinned selective attribute favors the
        // nested loop), so that choice is made per query inside
        // `evaluate_maybe_merge`. Any structurally ineligible conjunction
        // keeps the fold unchanged.
        let conclusion = self
            .checks
            .as_deref()
            .and_then(|checks| checks.conclusion());
        let conclusions = self.conclusions.clone();
        let rows = match self.merge_variable() {
            Some(variable) => self.evaluate_maybe_merge(selection, env, variable, descent),
            None => self.fold_within(selection, env, descent),
        };
        concluding(fitting(rows, conclusion), conclusions)
    }

    /// The rows of this plan, or of one of its [`others`](Self::others) whose
    /// first read finds clearly fewer facts for the first row of `selection`.
    /// Every one of them finds the same rows. They differ in how many facts
    /// the first read gives, for each of which the others are looked up.
    ///
    /// This plan runs while it is told which one that is, and goes on where it
    /// is this one or where its first row is there before. So it waits for
    /// nothing longer than if nobody had asked: over several layers a first
    /// row may be looked up while the range is still read in another layer.
    /// Where all that tells it is held it is told at once, and nothing is run
    /// for nothing.
    ///
    /// It is asked anew each time a plan runs: a live query that runs again
    /// reads the nodes that tell it from what is held.
    fn begun_narrowest<'a, Env>(
        mut self,
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let others = self.others.take().unwrap_or_default();
        Box::pin(crate::try_stream! {
            let mut selection = selection;
            let Some(first) = selection.next().await else {
                return;
            };
            let first = first?;
            let given = Replayed::new(first.clone(), selection);
            let mut rows = self
                .clone()
                .evaluate_within(Replayed::rows(&given), env, descent.clone());
            let told = Box::pin(self.narrowest_of(&others, &first, env));
            let (told, row) = match future::select(told, rows.next()).await {
                Either::Left((told, _)) => (told, None),
                Either::Right((None, _)) => return,
                Either::Right((row, _)) => (None, row),
            };
            match told.and_then(|at| others.get(at)) {
                Some(plan) => {
                    // Dropped first: it is asked for nothing more.
                    drop(rows);
                    lock(&given).again();
                    rows = plan.clone().evaluate_within(Replayed::rows(&given), env, descent);
                }
                None => lock(&given).settle(),
            }
            if let Some(row) = row {
                yield row?;
            }
            for await row in rows {
                yield row?;
            }
        })
    }

    /// Which of `others` to begin with for `row`, as its first read finds
    /// nothing, or clearly fewer facts than that of this plan (see
    /// [`Narrowest`]), or `None` for this plan, also where that is not known.
    async fn narrowest_of<'a, Env>(
        &self,
        others: &[Self],
        row: &Match,
        env: &'a Env,
    ) -> Option<usize>
    where
        Env: crate::Scope<'a>,
    {
        let plans = [self].into_iter().chain(others);
        let ranges = join_all(plans.map(|plan| plan.first_range(row, env))).await;
        let ranges: Option<Vec<_>> = ranges.into_iter().collect();
        // One that fails to be read is met again, and reported, by the plan.
        let narrowest = Provider::<Narrowest>::execute(env, ranges?).await.ok()??;
        let other = narrowest.checked_sub(1)?;
        (!self.reads_the_same(row, env).await).then_some(other)
    }

    /// Whether this plan waits for no less where it begins with another read:
    ///
    /// - where it merges for `row`, it reads every range in full, side by
    ///   side, whichever is first;
    /// - where a step reads what a rule derives of itself, the rounds follow
    ///   one another through entities that no round knows ahead, and what a
    ///   longer read fetched is what they need not wait for (see
    ///   [`as_planned`](Self::as_planned)).
    async fn reads_the_same<'a, Env>(&self, row: &Match, env: &'a Env) -> bool
    where
        Env: crate::Scope<'a>,
    {
        let merged = self
            .merge_variable()
            .is_some_and(|variable| row.value_of(&variable).is_none());
        // Begun with the narrowest read, it is that one the loop drives from.
        let merged = merged
            && self
                .scans_balanced_by(row, env, Driver::Narrowest, true)
                .await
                .unwrap_or(false);
        if merged {
            return true;
        }
        for step in self.steps.iter().filter(|step| step.reads()) {
            // One that fails to be read is met again, and reported, by the plan.
            let recurs = match step {
                Plan::Recall(..) => true,
                step => reads_of_premise(&step.as_premise(), env)
                    .await
                    .map_or(true, |reads| reads.recurs()),
            };
            if recurs {
                return true;
            }
        }
        false
    }

    /// Whether this plan may merge its reads, as it does for the rows whose
    /// ranges are balanced ([`merges`](Self::merges)).
    pub(crate) fn may_merge(&self) -> bool {
        self.merge_variable().is_some()
    }

    /// Whether this plan merges its reads for `row`, and does not go from what
    /// one finds to the next.
    pub(crate) async fn merges<'a, Env>(
        &self,
        row: &Match,
        env: &'a Env,
    ) -> Result<bool, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        match self.merge_variable() {
            Some(variable) if row.value_of(&variable).is_none() => {
                // Erased, as it is awaited deep within a recursion, whose
                // type is long already.
                let balanced: Pending<'_, _> = Box::pin(self.scans_balanced_for(row, env));
                balanced.await
            }
            _ => Ok(false),
        }
    }

    /// What this plan, of one read, reads of what is stored for each of `rows`,
    /// or `None` where it is of more, or a rule derives what it reads.
    pub(crate) async fn stored_ranges<'a, Env>(
        &self,
        rows: impl Iterator<Item = &Match>,
        env: &'a Env,
    ) -> Option<Vec<Selector<Constrained>>>
    where
        Env: crate::Scope<'a>,
    {
        let [step] = &self.steps[..] else {
            return None;
        };
        let mut ranges = Vec::new();
        for row in rows {
            ranges.push(match step {
                Plan::Scan(_, query) => query.stored_range(row, env).await?,
                Plan::Concept(header, query) => {
                    let narrowing = header.narrowing.as_deref();
                    let bounds = header.ranges.as_deref();
                    query.stored_range(row, bounds, narrowing, env).await?
                }
                _ => return None,
            });
        }
        Some(ranges)
    }

    /// What the first read of this plan reads of what is stored for `row`,
    /// or `None` where something else answers it too, as a rule may.
    async fn first_range<'a, Env>(&self, row: &Match, env: &'a Env) -> Option<Selector<Constrained>>
    where
        Env: crate::Scope<'a>,
    {
        let at = self.steps.iter().position(Plan::reads)?;
        // What stands before it only computes, and may bind its value.
        let mut row = row.clone();
        for step in &self.steps[..at] {
            let rows = stream::iter([Ok(row)]);
            let mut rows =
                step.clone()
                    .evaluate_boxed_within(Box::pin(rows), env, Descent::default());
            row = rows.next().await?.ok()?;
        }
        match &self.steps[at] {
            Plan::Scan(_, query) => query.stored_range(&row, env).await,
            Plan::Concept(header, query) => {
                let narrowing = header.narrowing.as_deref();
                query
                    .stored_range(&row, header.ranges.as_deref(), narrowing, env)
                    .await
            }
            _ => None,
        }
    }

    /// The nested-loop fold: each step feeds its output to the next.
    #[cfg(test)]
    fn into_fold<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        self.fold_within(selection, env, Descent::default())
    }

    /// The nested-loop fold: each step feeds its output to the next,
    /// and the reads the steps make are polled on `descent`. The steps of a
    /// long plan are run in [`Segments`], so that they take no more stack
    /// than those of a short one.
    fn fold_within<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let selection = Box::pin(selection) as Pin<Box<dyn Selection + 'a>>;
        if self.repeats.is_some() || self.steps.len() > SEGMENT {
            return self.fold_apart(selection, env, descent);
        }
        let Some(checks) = self.checks else {
            return self.steps.into_iter().fold(selection, |selection, plan| {
                plan.evaluate_boxed_within(selection, env, descent.clone())
            });
        };
        self.steps
            .into_iter()
            .enumerate()
            .fold(selection, |selection, (index, plan)| {
                let selection = fitting(selection, checks.step(index));
                plan.evaluate_boxed_within(selection, env, descent.clone())
            })
    }

    /// [`fold_within`](Self::fold_within) for the plans whose steps are not
    /// all nested in one another as they are. One of more than [`SEGMENT`]
    /// steps is run in [`Segments`]. Where several steps can answer one
    /// binding with several rows, each multiplies the rows of the ones before
    /// it, so what comes out of it is kept to one row for each binding.
    fn fold_apart<'a, Env>(
        self,
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let first = self.repeats.as_ref().and_then(|unread| {
            let mut steps = self.steps.iter();
            steps.position(|step| step.repeats(unread))
        });
        let Conjunction {
            steps,
            checks,
            repeats,
            ..
        } = self;
        let unread = repeats.unwrap_or_default();
        let count = steps.len();
        let mut steps = steps.into_iter().enumerate();
        let mut nest = |input: Pin<Box<dyn Selection + 'a>>| {
            steps
                .by_ref()
                .take(SEGMENT)
                .fold(input, |selection, (index, plan)| {
                    let selection = match &checks {
                        Some(checks) => fitting(selection, checks.step(index)),
                        None => selection,
                    };
                    let settles = first.is_some_and(|first| index > first) && plan.repeats(&unread);
                    let rows = plan.evaluate_boxed_within(selection, env, descent.clone());
                    match settles {
                        true => settled(rows, unread.clone()),
                        false => rows,
                    }
                })
        };
        if count <= SEGMENT {
            return nest(selection);
        }
        Box::pin(Segments::over(selection, count.div_ceil(SEGMENT), nest))
    }

    /// The single variable every step is sorted on, if this conjunction is
    /// *structurally* a merge-eligible equi-join, else `None`.
    ///
    /// Eligible when at least two steps read, and each that does is a scan of
    /// an attribute, required or optional, or a read of an attribute concept,
    /// and reports the *same* [`SortOrder::On`] variable. Because they all
    /// sort on that shared variable and none is a chained probe, they are
    /// independent inputs to an intersection.
    ///
    /// A [computed](is_computed) step reads nothing and is no input: it is run
    /// over the rows the inputs merge to, wherever it stands, unless an input
    /// after it needs it ([`Computed::precedes`]).
    ///
    /// This is only the structural test. Whether a merge actually reads fewer
    /// blocks than the nested loop depends on the incoming row's bindings (a
    /// pinned selective attribute favors the loop), which are not known until
    /// evaluation; that decision is made per query in
    /// [`evaluate_maybe_merge`](Self::evaluate_maybe_merge).
    fn merge_variable(&self) -> Option<String> {
        // Most plans read one relation: said before anything is allocated.
        if self.steps.iter().filter(|step| !is_computed(step)).count() < 2 {
            return None;
        }

        let mut shared: Option<String> = None;
        let mut required = false;
        let mut computed = Computed::default();
        for step in &self.steps[self.screens()..] {
            if is_computed(step) {
                computed.add(step);
                continue;
            }
            let variable = match step {
                Plan::Scan(_, query) => match query.sort_order() {
                    SortOrder::On(name) => {
                        required = true;
                        name
                    }
                    SortOrder::None => return None,
                },
                // An optional field whose scan is sorted on the same
                // variable is left-merged: read once in order, an entity it
                // lacks bound Absent, instead of probed once per entity.
                Plan::OptionalScan(_, optional) => match optional.query().sort_order() {
                    SortOrder::On(name) => name,
                    SortOrder::None => return None,
                },
                // An attribute concept read with its entity free yields
                // its rows sorted on the entity, stored and derived alike
                // (see `ConceptQuery::evaluate`), so it merges on that
                // variable like a scan of the attribute would. The merge
                // sorts the few that do not (`relation_unsorted`).
                Plan::Concept(_, query) => {
                    required = true;
                    MergeInput::relation_variable(query)?
                }
                _ => return None,
            };
            match &shared {
                None => shared = Some(variable),
                Some(existing) if *existing == variable => {}
                Some(_) => return None,
            }
            if computed.precedes(step) {
                return None;
            }
        }
        // Something must say which entities there are: optional fields
        // alone only widen.
        if required { shared } else { None }
    }

    /// How many steps this plan begins with that compute and bind nothing:
    /// they tell of an incoming row, before anything is read, whether it is
    /// one at all. So they say nothing about how many rows a read leaves.
    fn screens(&self) -> usize {
        let steps = self.steps.iter();
        steps
            .take_while(|step| is_computed(step) && step.binds().is_empty())
            .count()
    }

    /// The [computed](is_computed) steps among those `at` of this conjunction
    /// as one of their own, each with its checks, in the order they stand.
    /// `None` where there are none, as in most that merge.
    fn computed(&self, at: Range<usize>) -> Option<Conjunction> {
        let (at, steps): (Vec<usize>, Vec<Plan>) = self
            .steps
            .iter()
            .enumerate()
            .filter(|(index, _)| at.contains(index))
            .filter(|(_, step)| is_computed(step))
            .map(|(index, step)| (index, step.clone()))
            .unzip();
        (!steps.is_empty()).then(|| Conjunction {
            cost: steps.iter().map(Plan::cost).sum(),
            steps,
            binds: self.binds.clone(),
            env: self.env.clone(),
            checks: self
                .checks
                .as_deref()
                .and_then(|checks| checks.of_steps(&at)),
            // The whole plan gives the head its numbers, after its last step.
            conclusions: None,
            repeats: None,
            others: None,
        })
    }

    /// Whether the scans are balanced enough to merge, given a row's
    /// bindings, measured from the tree rather than the cost model's fixed
    /// constants.
    ///
    /// A merge reads every input range in full, in parallel; the nested loop
    /// reads one range and probes the others only at surviving entities. So
    /// when one scan is far more selective than the rest, the loop touches
    /// far fewer blocks. Each scan is resolved against `base` (binding any
    /// value the caller pinned) and its range size estimated via
    /// [`Estimate`] — the range's edge paths per scan, an advisory upper
    /// bound from the tree's per-child [`Scale`](dialog_search_tree::Scale)s
    /// with the edges counted exactly. The
    /// merge is taken only when the widest scan's estimate is within a small
    /// multiple of the one the loop drives from, the first. That one is read
    /// in full either way, so a scan narrower than it only ever ends the merge
    /// sooner. A scan a caller pinned to a value is planned first, estimates
    /// far narrower than the others and pushes the ratio past the threshold,
    /// so the query keeps the fold.
    ///
    /// A scan that cannot be turned into a selector (no bound field) or that
    /// the store cannot estimate is treated as maximally broad, which keeps
    /// the balanced (all-broad) case eligible and only ever errs toward the
    /// fold.
    async fn scans_balanced_for<'a, Env>(
        &self,
        base: &Match,
        env: &'a Env,
    ) -> Result<bool, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        self.scans_balanced_below(base, env, true).await
    }

    /// [`scans_balanced_for`](Self::scans_balanced_for), where what two reads
    /// both derive is derived twice only if they `may_repeat` it.
    async fn scans_balanced_below<'a, Env>(
        &self,
        base: &Match,
        env: &'a Env,
        may_repeat: bool,
    ) -> Result<bool, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        // The rows a plan of plain reads looks up are weighed by the narrowest
        // of them: where a rule's rows are looked up by entity afterwards, its
        // loop has fetched the blocks they lie on, and a merge has not.
        let by = match self.reads_beside() {
            true => Driver::First,
            false => Driver::Narrowest,
        };
        self.scans_balanced_by(base, env, by, may_repeat).await
    }

    /// [`scans_balanced_for`](Self::scans_balanced_for), weighed against a
    /// loop that drives from `by`.
    async fn scans_balanced_by<'a, Env>(
        &self,
        base: &Match,
        env: &'a Env,
        by: Driver,
        may_repeat: bool,
    ) -> Result<bool, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let selectors: Vec<_> = self
            .steps
            .iter()
            .filter_map(|step| match step {
                Plan::Scan(_, query) => Some((query.as_ref(), query.resolved_selector(base))),
                _ => None,
            })
            .collect();
        // A left-merged optional field reads its whole range, where the
        // fold probes it once per entity the required scans admit. A
        // narrow optional range is cheap to read either way, so it is
        // weighed against the required scans' size, not as one of them.
        let optional: Vec<_> = self
            .steps
            .iter()
            .filter_map(|step| match step {
                Plan::OptionalScan(_, optional) => Some(optional.query().resolved_selector(base)),
                _ => None,
            })
            .collect();

        // A cardinality-one scan with its entity and attribute both bound
        // reads at most one live value. Scans that are all like that are
        // the same size by construction, so they are balanced, and walking
        // the tree to estimate each range would only confirm it -- a second
        // walk per scan, per row, on the lookups rules are made of.
        let point = selectors.iter().all(|(query, selector)| {
            matches!(query, DynamicAttributeQuery::Only(_))
                && selector.as_ref().is_ok_and(|selector| {
                    selector.entity().is_some() && selector.attribute().is_some()
                })
        });
        if !selectors.is_empty() && point {
            return Ok(true);
        }

        // A required scan pinned to a value or an entity admits a handful of
        // entities: a left merge would read every optional field's whole
        // range for them, and the fold probes each once. Decided without
        // estimating, as it was decided before optional fields could merge:
        // on a cold replica an estimate is a walk of the range's edges.
        let pinned = selectors.iter().any(|(_, selector)| {
            selector.as_ref().is_ok_and(|selector| {
                selector.entity().is_some()
                    || selector.value().is_some()
                    || selector.value_prefix().is_some()
                    || selector.value_lower().is_some()
                    || selector.value_upper().is_some()
            })
        });
        if !optional.is_empty() && pinned {
            return Ok(false);
        }

        // A concept read has no range to estimate before it runs: a rule
        // may derive its rows. One whose value the row pins is read by
        // that value and admits the entities that hold it, where a merge
        // would read every other input up to them in entity order. So the
        // fold drives from it and looks the others up by entity, as a
        // pinned scan does. Without an estimate this is decided by the
        // pin alone, as an optional field's is above.
        let relation_pinned = self.steps.iter().any(|step| match step {
            Plan::Concept(_, query) => MergeInput::relation_pinned(query, base),
            _ => false,
        });
        if relation_pinned || self.picks_for_few(base, env).await {
            return Ok(false);
        }

        // An estimate counts what is stored, and says nothing of what a rule
        // derives. A plan that computes, or that reads an optional field in a
        // layer it names, is not merged over a derived relation: how much of
        // it a merge would read for a scan that gives a few is not known.
        let reads_more = self.steps.iter().any(|step| match step {
            Plan::OptionalScan(_, optional) => optional.query().layer().is_constant(),
            _ => is_computed(step),
        });
        let mut scans = pin!(self.may_be_derived(env));
        let at_once = scans.as_mut().now_or_never().transpose()?;
        if at_once == Some(true) && reads_more {
            return Ok(false);
        }

        let estimate =
            async |selector: Result<Selector<Constrained>, EvaluationError>| match selector {
                Ok(selector) => Provider::<Estimate>::execute(env, selector)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or(u64::MAX),
                Err(_) => u64::MAX,
            };
        // Each estimate descends the tree on its own, so the descents are made
        // together: one after another each would wait for the one before it.
        let checks: Vec<bool> = selectors
            .iter()
            .map(|(query, selector)| {
                selector
                    .as_ref()
                    .is_ok_and(|selector| checks_cells(query, selector))
            })
            .collect();
        let (queries, selectors): (Vec<_>, Vec<_>) = selectors.into_iter().unzip();
        // The optional fields are weighed against the narrowest required scan,
        // and estimated beside them all: after, they would be a round trip
        // more, where a plan that is looped over needs none of it.
        let mut estimates = pin!(future::join3(
            join_all(selectors.into_iter().map(&estimate)),
            join_all(optional.into_iter().map(&estimate)),
            self.derives_far_more(base, env, may_repeat),
        ));
        let made = match at_once {
            Some(_) => estimates.as_mut().now_or_never(),
            None => None,
        };
        // Asked while the estimates are made, and waited for only where the
        // choice rests on it. The rules of the first read are read meanwhile,
        // as either plan reads them: where nothing is waited for, that is
        // left to the plan.
        // Side by side with the question begun above: that one may be what
        // fetches a block these rules are in, and brings it only while it is
        // polled.
        let mut asking = pin!(async {
            let scans = async {
                match at_once {
                    Some(derived) => Ok(derived),
                    None => scans.await,
                }
            };
            let (told, derived) = future::join(self.read_first_rules(env), scans).await;
            told?;
            derived
        });
        let mut derived = match made {
            Some(_) => at_once,
            None => asking.as_mut().now_or_never().transpose()?,
        };
        let (sizes, optional, derives) = match made {
            Some(sizes) => sizes,
            None => match derived {
                Some(_) => estimates.await,
                None => match future::select(asking.as_mut(), estimates).await {
                    // Where the rules fail to be read, what is under way still
                    // lands: dropped, the read made again would ask for it
                    // again.
                    future::Either::Left((told, estimates)) => {
                        let sizes = estimates.await;
                        derived = Some(told?);
                        sizes
                    }
                    future::Either::Right((sizes, _)) => sizes,
                },
            },
        };
        if derives? {
            return Ok(false);
        }
        // A selector build failure or an unavailable estimate means
        // "range size unknown"; treat as maximally broad so an all-broad
        // join stays eligible and a genuinely selective one is never
        // wrongly merged on a missing estimate.
        let narrowest = (0..sizes.len()).min_by_key(|at| sizes[*at]);
        // The scan the loop drives from. It reads the whole of it, however
        // narrow the others are, so they are weighed against it. Where a
        // concept read is what it drives from, or a rule derives one of them,
        // the narrowest stands for it.
        let size_of = |at: Option<usize>| at.map_or(u64::MAX, |at| sizes[at]);
        let widest = sizes.iter().copied().max().unwrap_or(0);
        let balanced_by = |driven: u64| widest <= driven.saturating_mul(MERGE_COST_BALANCE as u64);
        let driver = match self.first_scan().filter(|_| by == Driver::First) {
            Some(_) if balanced_by(size_of(Some(0))) != balanced_by(size_of(narrowest)) => {
                let derived = match derived {
                    Some(derived) => derived,
                    None => *derived.insert(asking.as_mut().await?),
                };
                if derived { narrowest } else { Some(0) }
            }
            Some(_) if derived != Some(true) => Some(0),
            _ => narrowest,
        };
        let (min_size, driven) = (size_of(narrowest), size_of(driver));
        // Where it is of a number whose rows the loop would look up in leaves
        // of their own.
        let number = driver
            .filter(|at| !checks[*at] && asks_a_number(queries[*at], base))
            .map(|at| queries[at]);
        let within = |balance: usize| widest <= driven.saturating_mul(balance as u64);
        if driven == 0 {
            return Ok(false);
        }
        if !within(MERGE_COST_BALANCE) {
            let fetching = match number {
                Some(_) if within(MERGE_NUMBER_BALANCE) => true,
                Some(number) if within(MERGE_FETCHING_BALANCE) => {
                    !self.probes_at_hand(number, base, env).await
                }
                _ => false,
            };
            if !fetching {
                return Ok(false);
            }
        }
        let balances = |size: u64| size <= min_size.saturating_mul(MERGE_COST_BALANCE as u64);
        if !optional.into_iter().all(balances) {
            return Ok(false);
        }
        // A plan that reads no more than what is estimated may merge whatever
        // derives its relations.
        if !reads_more {
            return Ok(true);
        }
        let derived = match derived {
            Some(derived) => derived,
            None => asking.await?,
        };
        Ok(!derived)
    }

    /// Whether to run `rows` by the loop or a merge, as
    /// [`weigh`](Self::weigh) finds by the sizes of what the plan reads.
    ///
    /// A plan that computes something may not need to weigh. Its first read is
    /// made whichever way is chosen, and where that finds few rows
    /// ([`begins_with_few`](Self::begins_with_few)) the loop looks these up.
    /// Weighing reads the others from their starts meanwhile, so a page that
    /// names one entity fetched the rows its lists hold of every other. That
    /// begins once it can't be for nothing, or costs little
    /// ([`begins_beside_first`](Self::begins_beside_first)).
    async fn decide<'a, Env>(
        &self,
        rows: &[Match],
        whole: bool,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Choice<'a>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some(row) = rows.first() else {
            return Ok(Choice::Loop);
        };
        if !self.weighs_beside_computed(row, env).await {
            return self.weigh(rows, whole, env, descent).await;
        }
        let mut first = Box::pin(self.begins_with_few(row, env, descent));
        let begun = {
            let beside = self.begins_beside_first(row, env);
            match future::select(first.as_mut(), pin!(beside)).await {
                Either::Left((few, _)) => Some(few),
                Either::Right(((), _)) => None,
            }
        };
        match begun {
            Some(few) => match few? {
                true => Ok(Choice::Loop),
                false => self.weigh(rows, whole, env, descent).await,
            },
            // Weighed while the first read goes on. Where that ends first with
            // few rows, they are the answer.
            None => {
                match future::select(first, Box::pin(self.weigh(rows, whole, env, descent))).await {
                    Either::Left((few, weighed)) => match few? {
                        true => Ok(Choice::Loop),
                        false => weighed.await,
                    },
                    Either::Right((choice, _)) => choice,
                }
            }
        }
    }

    /// Whether the choice of [`decide`](Self::decide) is about a plan that
    /// computes, and would wait: such a plan looped at once if it were not
    /// weighed. One that picks a claim of each entity
    /// ([`picks`](Self::picks)) asks for how many itself.
    async fn weighs_beside_computed<'a, Env>(&self, row: &Match, env: &'a Env) -> bool
    where
        Env: crate::Scope<'a>,
    {
        if !self.steps.iter().any(is_computed) || self.picks() {
            return false;
        }
        for step in self.steps.iter().filter(|step| !is_computed(step)) {
            if let Some(selector) = Self::stored_range(step, row)
                && !Provider::<AtHand>::execute(env, selector).await
            {
                return true;
            }
        }
        false
    }

    /// What `step` reads of the stored facts, given what `row` binds.
    fn stored_range(step: &Plan, row: &Match) -> Option<Selector<Constrained>> {
        match step {
            Plan::Scan(_, query) => query.resolved_selector(row).ok(),
            Plan::OptionalScan(_, optional) => optional.query().resolved_selector(row).ok(),
            Plan::Concept(_, query) => match MergeInput::relation_field(query)?.1.the() {
                The::Relation(the) => Some(Selector::new().the(the.into())),
                _ => None,
            },
            _ => None,
        }
    }

    /// Ends once the other reads may begin beside the first: a rule is found to
    /// derive what that reads, or what is held says that it may find more rows
    /// than [`READ_ON`], or that none of the others is much larger
    /// ([`MUCH_LARGER`]), which makes it cheap to read them from their starts.
    /// It is asked again whenever something arrives, and doesn't end where none
    /// of these is so.
    fn begins_beside_first<'a, Env>(
        &self,
        row: &Match,
        env: &'a Env,
    ) -> impl Future<Output = ()> + use<'a, Env>
    where
        Env: crate::Scope<'a>,
    {
        let mut reads = self.steps.iter().filter(|step| !is_computed(step));
        let first = reads.next();
        let range = first.and_then(|first| Self::stored_range(first, row));
        let reach = match first {
            Some(Plan::Concept(_, query)) => {
                MergeInput::relation_field(query).map(|(_, field)| Reach::of(field.the()))
            }
            _ => None,
        };
        let others: Vec<_> = reads
            .filter_map(|step| Self::stored_range(step, row))
            .collect();
        Self::begins_beside(range, reach, others, env)
    }

    /// [`begins_beside_first`](Self::begins_beside_first) of what the first
    /// read is of and the ranges of the others.
    async fn begins_beside<'a, Env>(
        range: Option<Selector<Constrained>>,
        reach: Option<Reach>,
        others: Vec<Selector<Constrained>>,
        env: &'a Env,
    ) where
        Env: crate::Scope<'a>,
    {
        let Some(range) = range else {
            return;
        };
        let derived = async {
            let Some(reach) = reach else {
                return false;
            };
            matches!(
                Provider::<DerivesRelation>::execute(env, reach).await,
                Ok(true)
            )
        };
        let mut derived = pin!(derived.fuse());
        poll_fn(|context| {
            if let Poll::Ready(true) = derived.as_mut().poll(context) {
                return Poll::Ready(());
            }
            let most = |range: &Selector<Constrained>| {
                let most = Provider::<AtMost>::execute(env, range.clone());
                most.now_or_never().flatten()
            };
            let Some(first) = most(&range) else {
                return Poll::Pending;
            };
            let larger =
                |other| most(other).is_none_or(|other| other > first.saturating_mul(MUCH_LARGER));
            if first >= READ_ON as u64 || !others.iter().any(larger) {
                return Poll::Ready(());
            }
            Poll::Pending
        })
        .await;
    }

    /// Whether the first read finds so few rows for `row` that the loop looks
    /// them up without weighing a merge: [`FEW`], or no more than are looked up
    /// together ([`PROBE_LOOKAHEAD`]) where another read may find far more, as
    /// [`derives_far_more`](Self::derives_far_more) says of what is merged.
    async fn begins_with_few<'a, Env>(
        &self,
        row: &Match,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<bool, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some(first) = self.steps.iter().find(|step| !is_computed(step)) else {
            return Ok(false);
        };
        let rows = row.clone().seed();
        let rows = first
            .clone()
            .evaluate_boxed_within(rows, env, descent.clone());
        let mut rows = pin!(rows.take(PROBE_LOOKAHEAD + 1));
        let mut found = 0;
        while rows.try_next().await?.is_some() {
            found += 1;
        }
        if found <= FEW || found > PROBE_LOOKAHEAD {
            return Ok(found <= FEW);
        }
        let far_more = found as u64 * MERGE_NUMBER_BALANCE as u64;
        let others = self.steps.iter().filter(|step| !is_computed(step)).skip(1);
        for range in others.filter_map(|step| Self::stored_range(step, row)) {
            let most = Provider::<AtMost>::execute(env, range).await;
            if most.is_some_and(|most| most > far_more) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether to merge, by what `row` binds
    /// ([`scans_balanced_for`](Self::scans_balanced_for)).
    ///
    /// Where the plan computes or reads an optional field, what either way
    /// reads is fetched meanwhile, so that over a cold replica the choice is no
    /// round trip of its own: such a plan would loop at once if it were not
    /// weighed. Where the estimates wait for no block, nothing is begun.
    ///
    /// The first read is made from its beginning whichever way is chosen: a
    /// merge steps through it and the loop drives from it. The estimates read
    /// the leaves its range begins and ends on, and it reads those between.
    /// Where it ends before the estimates do, it is narrow, and the loop is
    /// begun over `rows`, the first of the run. Where what is held says
    /// beforehand that it is ([`is_narrow`](Self::is_narrow)), the loop is
    /// begun in its place, and looks up for its first rows while its last are
    /// fetched. So it is where an optional field stands beside several scans
    /// ([`widens_several`](Self::widens_several)): the loop looks up for the
    /// first row that comes, which a read of the first scan alone does not.
    /// So it is beside a read that picks a claim of each entity
    /// ([`picks`](Self::picks)): the choice waits for how many entities there
    /// are, and where they are few the lookups are the better plan.
    /// Neither is done where it is of one number and more than
    /// [`LOOKED_AT`] rows hold it: such a plan is merged unless the leaves of
    /// those rows are at hand, and a loop begun and dropped leaves them held,
    /// so the next read would loop and fetch the rest one row after another.
    ///
    /// Handed back with the choice is what is still being read and the plan
    /// chosen reads too. Dropped, the request it waits for would bring nothing
    /// and be made again. Where `rows` are the `whole` run, the loop begun is
    /// the loop: a second one beside it would look up less at a time, since
    /// what one evaluation holds ahead is shared by its reads
    /// ([`Lookahead`](dialog_corpus::Lookahead)). Where it ends before the
    /// estimates do, what it found is the answer, and nothing waits for them.
    ///
    /// Either way needs the first read's first row, so an error in place of it
    /// is the answer, and the block that failed is not asked for again.
    async fn weigh<'a, Env>(
        &self,
        rows: &[Match],
        whole: bool,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Choice<'a>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Some(row) = rows.first() else {
            return Ok(Choice::Loop);
        };
        let chosen = |balanced: bool| match balanced {
            true => Choice::Merge,
            false => Choice::Loop,
        };
        let mut estimates = pin!(self.scans_balanced_below(row, env, descent.may_repeat()));
        // Where nothing is estimated nothing is read ahead: a read begun and
        // dropped is a request that brings nothing.
        if let Some(balanced) = estimates.as_mut().now_or_never() {
            return Ok(chosen(balanced?));
        }
        let picks = self.picks();
        if !self.reads_beside() {
            return Ok(chosen(estimates.await?));
        }
        // Reads through a concept have no range that is estimated as a scan's
        // is: only what they are derived from is weighed. A merge reads them
        // all, and a loop begins with one of them, so all are read on for it.
        // In a plan that computes the others wait until they may begin beside
        // the first, as in `decide`: that may find few rows of a long relation.
        // One that a rule derives begins the reads of its rules, which begin
        // those of theirs, so that a chain of rules would begin more at every
        // link. So the outermost read alone begins those.
        let reads = || self.steps.iter().filter(|step| !is_computed(step));
        if !picks && reads().all(|step| matches!(step, Plan::Concept(..))) {
            let ahead = descent.reads_ahead();
            let below = descent.clone().read_ahead();
            let computes = self.steps.iter().any(is_computed);
            let inputs = reads().enumerate().map(|(at, step)| {
                let field = match step {
                    Plan::Concept(_, query) => MergeInput::relation_field(query),
                    _ => None,
                };
                let relation = field.map(|(_, field)| Reach::of(field.the()));
                let rows = row.clone().seed();
                let rows = step.clone().evaluate_boxed_within(rows, env, below.clone());
                let beside = (computes && at > 0).then(|| self.begins_beside_first(row, env));
                let rows = async move {
                    if let Some(beside) = beside {
                        beside.await;
                    }
                    let begun = match relation {
                        _ if ahead => true,
                        Some(relation) => {
                            !Provider::<DerivesRelation>::execute(env, relation).await?
                        }
                        None => false,
                    };
                    Ok::<_, EvaluationError>(rows.take(if begun { READ_ON } else { 0 }))
                };
                Box::pin(rows.try_flatten_stream())
            });
            let mut reading = stream::select_all(inputs);
            let fetching = async {
                // The plan that is chosen meets an error again, and reports it.
                while let Some(Ok(_)) = reading.next().await {}
                future::pending::<()>().await
            };
            let balanced = match future::select(estimates, pin!(fetching)).await {
                Either::Left((balanced, _)) => balanced?,
                Either::Right(((), estimates)) => estimates.await?,
            };
            return Ok(Choice::Reading(balanced, Box::pin(reading), below));
        }
        let mut reading: Option<Pin<Box<dyn Selection + 'a>>> = None;
        let mut looping: Option<Begun<'a>> = None;
        let balanced = {
            let fetching = async {
                if let Some(first) = self.steps.iter().find(|step| !is_computed(step))
                    && (picks || !self.edges_at_hand(row, env).await)
                {
                    let number = self.asks_a_number(row);
                    let mut narrow = picks
                        || !number && (self.widens_several() || self.is_narrow(row, env).await);
                    if !narrow {
                        let begun = first.clone().evaluate_boxed_within(
                            row.clone().seed(),
                            env,
                            descent.clone(),
                        );
                        let begun = reading.insert(Box::pin(begun.take(READ_ON)));
                        let found = read_on(begun).await?;
                        reading = None;
                        narrow = found < READ_ON && (found <= LOOKED_AT || !number);
                        // The estimates may have come with the last of the
                        // rows, and the choice is made then.
                        if narrow {
                            give_way().await;
                        }
                    }
                    if narrow {
                        let rows = stream::iter(rows.iter().cloned().map(Ok).collect::<Vec<_>>());
                        let begun = looping.insert(Begun {
                            found: Vec::new(),
                            rest: self.clone().fold_within(rows, env, descent.clone()),
                            ended: false,
                        });
                        begun.read_on().await;
                        if begun.ended && whole {
                            return Ok::<(), EvaluationError>(());
                        }
                    }
                }
                future::pending().await
            };
            // The first read is polled first from here: where it and an
            // estimate wait for one block, an estimate that fails says nothing
            // of it.
            match future::select(pin!(fetching), estimates).await {
                future::Either::Left((ended, estimates)) => {
                    // As above, what the estimates have under way lands.
                    if ended.is_err() {
                        let _ = estimates.await;
                    }
                    ended?;
                    false
                }
                future::Either::Right((balanced, _)) => balanced?,
            }
        };
        Ok(match (balanced, looping, reading) {
            // A merge reads nothing of what the loop looks up.
            (true, Some(_), _) | (true, None, None) => Choice::Merge,
            (false, Some(begun), _) if whole => Choice::Looping(begun),
            (false, Some(begun), _) => {
                Choice::Reading(false, Box::pin(begun.rest.take(READ_ON)), descent.clone())
            }
            (balanced, None, Some(reading)) => Choice::Reading(balanced, reading, descent.clone()),
            (false, None, None) => Choice::Loop,
        })
    }

    /// Whether a rule may derive one of the relations the scans read. One of
    /// which that cannot be told is taken for derived.
    ///
    /// Either plan reads the rules of its first read, so where those of the
    /// first scan fail to be read, that is the answer: taken for derived, the
    /// plan chosen would ask for the block that failed again.
    async fn may_be_derived<'a, Env>(&self, env: &'a Env) -> Result<bool, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let first = self.steps.iter().position(|step| !is_computed(step));
        let asked = self.steps.iter().enumerate().filter_map(|(at, step)| {
            let query = match step {
                Plan::Scan(_, query) => query.as_ref(),
                Plan::OptionalScan(_, optional) => optional.query(),
                _ => return None,
            };
            Some((Some(at) == first, query))
        });
        let asking = asked.map(async |(first, query)| {
            let derived = query.may_be_derived(env).await;
            match first {
                true => derived,
                false => Ok(derived.unwrap_or(true)),
            }
        });
        let derived: Vec<bool> = join_all(asking)
            .await
            .into_iter()
            .collect::<Result<_, _>>()?;
        Ok(derived.contains(&true))
    }

    /// Read the rules of the first read where it is one of an attribute's
    /// concept, which is no scan and so not asked by
    /// [`may_be_derived`](Self::may_be_derived). It says only whether they
    /// are read: where that fails, it is the answer, as above.
    async fn read_first_rules<'a, Env>(&self, env: &'a Env) -> Result<(), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let first = self.steps.iter().find(|step| !is_computed(step));
        if let Some(Plan::Concept(_, query)) = first
            && let Some((_, field)) = MergeInput::relation_field(query)
        {
            Provider::<DerivesRelation>::execute(env, Reach::of(field.the())).await?;
        }
        Ok(())
    }

    /// Whether a rule derives one of the relations that two reads are derived
    /// from: the one that is derived from `first`, or one of `others`. One of
    /// which that cannot be told is taken for derived.
    async fn share_derived<'a, Env>(
        first: &BTreeSet<CorpusRelation>,
        others: &[BTreeSet<CorpusRelation>],
        env: &'a Env,
    ) -> bool
    where
        Env: crate::Scope<'a>,
    {
        let mut met = first.clone();
        let shared: BTreeSet<_> = others
            .iter()
            .flatten()
            .filter(|the| !met.insert((*the).clone()))
            .collect();
        let derived = shared.into_iter().map(async |the| {
            Provider::<DerivesRelation>::execute(env, Reach::Relation(the.clone()))
                .await
                .unwrap_or(true)
        });
        join_all(derived).await.contains(&true)
    }

    /// Whether a relation this plan reads through a concept is derived from far
    /// more facts than its first read finds for `row`, more than
    /// [`MERGE_NUMBER_BALANCE`] times as many. How many rows a rule derives is
    /// not known, but what its rules read is, at any depth.
    ///
    /// A merge derives the whole of each such relation, where the loop asks
    /// for the entities the first read gives. Where the reads may not
    /// [repeat](Descent::may_repeat) what they derive, so it does for two that
    /// are derived from one relation which is itself derived, whatever that is
    /// derived from. It is asked only where a step
    /// computes: a plan of reads alone is merged whatever they are derived
    /// from. One of which it is not known is taken to be derived from more.
    async fn derives_far_more<'a, Env>(
        &self,
        row: &Match,
        env: &'a Env,
        may_repeat: bool,
    ) -> Result<bool, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        if !self.steps.iter().any(is_computed) {
            return Ok(false);
        }
        let Some(at) = self.steps.iter().position(|step| !is_computed(step)) else {
            return Ok(false);
        };
        let first = &self.steps[at];
        let others: Vec<&Plan> = self.steps[at + 1..]
            .iter()
            .filter(|step| matches!(step, Plan::Concept(..)))
            .collect();
        if others.is_empty() {
            return Ok(false);
        }
        let relations = async |step: &Plan| {
            let reads = reads_of_premise(&step.as_premise(), env).await?;
            // A read of a collection is of any relation of its domain, but for
            // one of the entry whose key is written out. Where a rule reads
            // one of its own choice too, that is not known.
            let any = |the: &&Term<_>| !matches!(the, Term::Constant(Value::Symbol(_)));
            let mut entry = match step {
                Plan::Concept(_, query) if reads.attributes().iter().filter(any).count() == 1 => {
                    MergeInput::relation_field(query)
                        .and_then(|(name, field)| query.entry_named(name, field))
                }
                _ => None,
            };
            let relations = reads.attributes().iter().map(|the| match the {
                Term::Constant(Value::Symbol(the)) => Some(the.clone()),
                _ => entry.take(),
            });
            Ok::<Option<BTreeSet<_>>, EvaluationError>(relations.collect())
        };
        let begun = async {
            match first {
                // One of no bound field is taken for the largest.
                Plan::Scan(_, query) => {
                    let selector = query.resolved_selector(row).ok();
                    Ok((selector.into_iter().collect(), BTreeSet::new()))
                }
                step => relations(step).await.map(|known| {
                    let known = known.unwrap_or_default();
                    let each = known.iter().cloned();
                    (each.map(|the| Selector::new().the(the)).collect(), known)
                }),
            }
        };
        let (begun, others) =
            future::join(begun, join_all(others.into_iter().map(&relations))).await;
        // Either plan reads the rules of its first read, and only one that
        // finds something reads those of the others.
        let (begun, read) = begun?;
        let Ok(Some(others)) = others
            .into_iter()
            .collect::<Result<Option<Vec<_>>, EvaluationError>>()
        else {
            return Ok(true);
        };
        // Two reads derived from one relation that a rule derives each derive
        // it where they are merged: a chain of rules, each reading the one
        // before it twice, would do twice the work at every link. Below the
        // first of them the loop looks it up.
        if !may_repeat && Self::share_derived(&read, &others, env).await {
            return Ok(true);
        }
        // What the first read is of itself makes no other read the larger.
        let others: BTreeSet<_> = others.into_iter().flatten().collect();
        let others: Vec<_> = others
            .difference(&read)
            .map(|the| Selector::new().the(the.clone()))
            .collect();
        if others.is_empty() {
            return Ok(false);
        }
        let largest = async |ranges: Vec<Selector<Constrained>>| {
            let sizes = ranges.into_iter().map(async |range| {
                let size = Provider::<Estimate>::execute(env, range).await;
                size.ok().flatten().unwrap_or(u64::MAX)
            });
            join_all(sizes).await.into_iter().max().unwrap_or(u64::MAX)
        };
        let (begun, others) = future::join(largest(begun), largest(others)).await;
        Ok(others > begun.saturating_mul(MERGE_NUMBER_BALANCE as u64))
    }

    /// The scan the loop drives from and a merge reads first, where the first
    /// step that reads is one.
    fn first_scan(&self) -> Option<&DynamicAttributeQuery> {
        match self.steps.iter().find(|step| !is_computed(step)) {
            Some(Plan::Scan(_, query)) => Some(query.as_ref()),
            _ => None,
        }
    }

    /// Whether the scan the loop drives from, given what `row` binds, gives
    /// fewer than [`READ_ON`] rows by what is held locally.
    async fn is_narrow<'a, Env>(&self, row: &Match, env: &'a Env) -> bool
    where
        Env: crate::Scope<'a>,
    {
        let Some(query) = self.first_scan() else {
            return false;
        };
        let Ok(selector) = query.resolved_selector(row) else {
            return false;
        };
        let most = Provider::<AtMost>::execute(env, selector).await;
        most.is_some_and(|most| most < READ_ON as u64)
    }

    /// Whether the loop drives from a scan of one number that does not check
    /// its cells, given what `row` binds: the one
    /// [`probes_at_hand`](Self::probes_at_hand) is asked of.
    fn asks_a_number(&self, row: &Match) -> bool {
        self.first_scan().is_some_and(|query| {
            asks_a_number(query, row)
                && !query
                    .resolved_selector(row)
                    .is_ok_and(|selector| checks_cells(query, &selector))
        })
    }

    /// Whether something stands beside the plain reads of this plan: a step
    /// that computes, an optional field, or a read that picks a claim of each
    /// entity.
    fn reads_beside(&self) -> bool {
        let beside = |step: &Plan| is_computed(step) || matches!(step, Plan::OptionalScan(..));
        self.picks() || self.steps.iter().any(beside)
    }

    /// Whether an optional field stands beside more than one scan that says
    /// which entities there are.
    fn widens_several(&self) -> bool {
        let scans = self
            .steps
            .iter()
            .filter(|step| matches!(step, Plan::Scan(..)));
        scans.count() > 1 && (self.steps.iter()).any(|step| matches!(step, Plan::OptionalScan(..)))
    }

    /// Whether every block the estimates read, given what `row` binds, is held
    /// locally.
    async fn edges_at_hand<'a, Env>(&self, row: &Match, env: &'a Env) -> bool
    where
        Env: crate::Scope<'a>,
    {
        for step in &self.steps {
            let query = match step {
                Plan::Scan(_, query) => query,
                Plan::OptionalScan(_, optional) => optional.query(),
                _ => continue,
            };
            if let Ok(selector) = query.resolved_selector(row)
                && !Provider::<AtHand>::execute(env, selector).await
            {
                return false;
            }
        }
        true
    }

    /// Whether [`ranges_widely`](Self::ranges_widely) is worth asking, as the
    /// plans tell without a read: `whole` can merge, and no one entity is asked
    /// for, which is looked up whatever its other values are.
    pub(crate) fn may_range_widely(&self, whole: &Self, base: &Match) -> bool {
        let merged = whole.merge_variable();
        self.steps.len() > 1 && merged.is_some_and(|by| base.value_of(&by).is_none())
    }

    /// Whether a range this plan reads by value leaves so many rows that
    /// `whole`, the same plan without it, answers sooner by a merge.
    ///
    /// Rows found by their value come in no order of their entity, so every
    /// other field is looked up for each of them, so many at a time and each
    /// time a round trip. The merge reads the fields side by side.
    ///
    /// The estimate of a range counts the facts of other relations that hold
    /// the same values, so it alone does not say that rows are many: they are
    /// counted, up to [`LOOKED_UP`].
    ///
    /// Asked where [`may_range_widely`](Self::may_range_widely) says so.
    pub(crate) async fn ranges_widely<'a, Env>(
        &self,
        whole: &Self,
        base: &Match,
        env: &'a Env,
    ) -> bool
    where
        Env: crate::Scope<'a>,
    {
        let scans = |plan: &Self, ranged: bool| -> Result<Vec<_>, Kept> {
            let scans = plan.steps.iter().filter_map(|step| match step {
                Plan::Scan(_, query) => Some(query),
                _ => None,
            });
            scans
                .filter(|query| !ranged || query.is_ranged())
                .map(|query| query.resolved_selector(base).map_err(|_| Kept))
                .collect()
        };
        let (Ok(ranged), Ok(all)) = (scans(self, true), scans(whole, false)) else {
            return false;
        };
        let size = async |selector: &Selector<Constrained>| {
            let estimate = Provider::<Estimate>::execute(env, selector.clone());
            estimate.await.ok().flatten().ok_or(Kept)
        };
        let compared = async {
            let (ranged, all) = try_join(
                try_join_all(ranged.iter().map(&size)),
                try_join_all(all.iter().map(&size)),
            )
            .await?;
            let range = ranged.into_iter().min().ok_or(Kept)?;
            let widest = all.into_iter().max().ok_or(Kept)?;
            // An estimate is never too low.
            let many = range > LOOKED_UP as u64;
            let near = many && widest <= range.saturating_mul(MERGE_NUMBER_BALANCE as u64);
            near.then_some(()).ok_or(Kept)
        };
        // The whole plan is of use only where it merges.
        let merges = async {
            let merges = whole.scans_balanced_for(base, env).await;
            merges.map_err(|_| Kept)?.then_some(()).ok_or(Kept)
        };
        // Asked side by side, and the first that says no ends the question. An
        // error does too: the read of the range meets it again and reports it.
        if try_join(compared, merges).await.is_err() {
            return false;
        }
        // Counted last, so that few rows are read twice. The read of the range
        // has asked for these blocks by now.
        let many = try_join_all(ranged.iter().map(async |selector| {
            let rows = Provider::<Select>::execute(env, selector.clone()).await;
            let mut rows = rows.map_err(|_| Kept)?.take(LOOKED_UP + 1);
            let mut found = 0;
            while let Some(row) = rows.next().await {
                row.map_err(|_| Kept)?;
                found += 1;
            }
            (found > LOOKED_UP).then_some(()).ok_or(Kept)
        }));
        many.await.is_ok()
    }

    /// Whether a step picks a claim of each entity (`max`).
    fn picks(&self) -> bool {
        self.steps.iter().any(|step| {
            matches!(step, Plan::Concept(_, query) if query.predicate.picked_relation().is_some())
        })
    }

    /// Whether a step picks a claim of each entity (`max`), and the loop
    /// drives from so few of them that it is the better plan: a merge reads
    /// every claim there is to pick from.
    ///
    /// Asked are the sizes of what the steps read, and beside them the first
    /// rows the loop drives from, which either plan reads. Where either says
    /// that there are no more than [`PICKED_FOR`], nothing else is waited for.
    /// The sizes count the stored claims: of a relation that rules derive the
    /// size is unknown, and the loop is kept where that is the one it drives
    /// from.
    async fn picks_for_few<'a, Env>(&self, base: &Match, env: &'a Env) -> bool
    where
        Env: crate::Scope<'a>,
    {
        if !self.picks() {
            return false;
        }
        // What each step reads, and the relation a rule may derive.
        let reads: Option<Vec<_>> = self
            .steps
            .iter()
            .filter(|step| !matches!(step, Plan::OptionalScan(..)))
            .map(|step| match step {
                Plan::Scan(_, query) => Some((query.resolved_selector(base).ok()?, None)),
                Plan::Concept(_, query) => {
                    let (_, field) = MergeInput::relation_field(query)?;
                    let The::Relation(the) = field.the() else {
                        return None;
                    };
                    let selector = Selector::new().the(the.into());
                    Some((selector, Some(Reach::of(field.the()))))
                }
                _ => None,
            })
            .collect();
        let Some(reads) = reads else {
            return true;
        };
        let Some((driven, _)) = reads.first().cloned() else {
            return true;
        };
        let size = async |(selector, derived)| {
            let derived = async {
                match derived {
                    Some(reach) => Provider::<DerivesRelation>::execute(env, reach).await,
                    None => Ok(false),
                }
            };
            let stored = Provider::<Estimate>::execute(env, selector);
            match future::join(derived, stored).await {
                (Ok(false), Ok(size)) => size,
                _ => None,
            }
        };
        let mut reads = reads.into_iter().map(size);
        let Some(driving) = reads.next() else {
            return true;
        };
        let rows = async {
            match Provider::<Select>::execute(env, driven).await {
                Ok(rows) => rows.take(PICKED_FOR + 1).count().await,
                // The plan that is chosen meets the error again.
                Err(_) => 0,
            }
        };
        // Whichever says first that there are few.
        let driving = async {
            match future::select(pin!(driving), pin!(rows)).await {
                future::Either::Left((driving, _)) => driving,
                future::Either::Right((rows, _)) if rows <= PICKED_FOR => None,
                future::Either::Right((_, driving)) => driving.await,
            }
            .filter(|driving| *driving > PICKED_FOR as u64)
        };
        let mut sizes = pin!(async {
            match future::select(pin!(driving), pin!(join_all(reads))).await {
                future::Either::Left((driving, others)) => Some((driving?, others.await)),
                future::Either::Right((others, driving)) => Some((driving.await?, others)),
            }
        });
        // Sizes that are waited for are of a tree that is not at hand.
        let (sizes, balance) = match sizes.as_mut().now_or_never() {
            Some(sizes) => (sizes, PICKED_BALANCE),
            None => (sizes.await, MERGE_FETCHING_BALANCE),
        };
        let Some((driving, others)) = sizes else {
            return true;
        };
        let widest = others.into_iter().flatten().max().unwrap_or(driving);
        widest > driving.saturating_mul(balance as u64)
    }

    /// Whether what the loop would look up for the first rows of `narrow`,
    /// the scan it drives from, is held locally. Those rows are at hand once
    /// the scan is estimated, which reads the leaves its range begins and ends
    /// on.
    async fn probes_at_hand<'a, Env>(
        &self,
        narrow: &DynamicAttributeQuery,
        base: &Match,
        env: &'a Env,
    ) -> bool
    where
        Env: crate::Scope<'a>,
    {
        // The plan that is chosen meets an error again, and reports it.
        let Ok(selector) = narrow.resolved_selector(base) else {
            return true;
        };
        let Ok(rows) = Provider::<Select>::execute(env, selector).await else {
            return true;
        };
        let entity = Term::<Any>::from(narrow.of());
        let mut rows = rows.take(LOOKED_AT);
        while let Some(row) = rows.next().await {
            let Some(of) = row.ok().and_then(|row| row.entity().ok()) else {
                return true;
            };
            let mut found = base.clone();
            if found.bind(&entity, Value::Entity(of)).is_err() {
                continue;
            }
            for step in &self.steps {
                let Plan::Scan(_, query) = step else { continue };
                if ptr::eq(query.as_ref(), narrow) {
                    continue;
                }
                if let Ok(selector) = query.resolved_selector(&found)
                    && !Provider::<AtHand>::execute(env, selector).await
                {
                    return false;
                }
            }
        }
        true
    }

    /// Evaluate a structurally merge-eligible conjunction, choosing per query
    /// between the N-way merge and the nested-loop fold by the incoming
    /// rows' selectivity.
    ///
    /// Every match in a selection shares one binding pattern, but the bound
    /// values differ, and a value decides how wide a scan's range is: so the
    /// choice is made per distinct set of resolved ranges via
    /// [`scans_balanced_for`](Self::scans_balanced_for), and consecutive rows
    /// resolving to the same ranges run under one decision (a fold run keeps
    /// its probe pipelining). An empty selection yields nothing either way.
    /// On the merge path, each scan is resolved against the incoming row
    /// (binding any variables the caller already supplied), evaluated
    /// independently, and
    /// the sorted outputs are intersected on `variable`'s encoded value via
    /// [`multi_merge_join`](crate::multi_merge_join); the incoming row's own bindings are folded back
    /// in, preserving the caller's context exactly as the fold would.
    fn evaluate_maybe_merge<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        variable: String,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        // Erased at the entry; see `ConceptQuery::evaluate`.
        self.evaluate_maybe_merge_erased(Box::pin(selection), env, variable, descent, None)
    }

    /// [`evaluate_maybe_merge`](Self::evaluate_maybe_merge), where `chosen`
    /// says whether to merge once that is known.
    fn evaluate_maybe_merge_erased<'a, Env>(
        self,
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        variable: String,
        descent: Descent<'a>,
        chosen: Option<bool>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        Box::pin(crate::try_stream! {
            // Every scan reads each row, so a row one of them cannot read
            // by is no match of any.
            let every = self.checks.as_deref().and_then(|checks| checks.all());
            let mut selection = fitting(selection, every);
            // Nor is a row that the steps before every read leave out. A
            // merge would read all its inputs for it.
            if let Some(screen) = self.computed(0..self.screens()) {
                selection = screen.fold_within(selection, env, descent.clone());
            }
            let mut selection = Box::pin(selection.peekable());

            // Rows share one binding pattern, so the first says whether the
            // caller already bound the join variable. If it did, every scan
            // is a lookup on that one entity: the merge would read exactly
            // what the fold reads, after resolving and estimating every scan
            // per row and running each as a stream of its own. Fold instead.
            let bound = matches!(
                selection.as_mut().peek().await,
                Some(Ok(first)) if first.value_of(&variable).is_some()
            );
            if bound {
                for await row in self.fold_within(selection, env, descent) {
                    yield row?;
                }
                return;
            }

            let repeats = self.repeats.clone();
            let scans: Vec<MergeInput> = self
                .steps
                .iter()
                .filter_map(|step| match step {
                    Plan::Scan(_, query) => Some(MergeInput::Scan(query.clone())),
                    Plan::Concept(header, query) => {
                        Some(MergeInput::Relation(query.clone(), header.narrowing.clone()))
                    }
                    Plan::OptionalScan(..) => None,
                    step if is_computed(step) => None,
                    // merge_variable already proved every step merges.
                    _ => unreachable!("merge eligibility guarantees every step merges"),
                })
                .collect();
            let optional: Vec<OptionalAttributeQuery> = self
                .steps
                .iter()
                .filter_map(|step| match step {
                    Plan::OptionalScan(_, query) => Some((**query).clone()),
                    _ => None,
                })
                .collect();

            // The other steps that read nothing, run over what the inputs
            // merge to.
            let computed = self.computed(self.screens()..self.steps.len());

            // What each scan will read given a row's bindings. Every row of
            // a selection shares one binding PATTERN, but the bound VALUES
            // can differ from row to row, and the consecutive rows that
            // resolve to one set of ranges are evaluated as a run (the
            // fold keeps its probe pipelining across the run's rows). The
            // merge-versus-fold choice is made once, on the first row:
            // how wide a scan's range is follows mostly from which
            // attribute it reads and which fields pin it, which every row
            // shares, and estimating every scan's range again for every
            // row walks the tree about as much as the scan itself would.
            let fingerprint = |row: &Match| -> Vec<Option<Selector<Constrained>>> {
                scans.iter().map(|scan| scan.resolved_selector(row)).collect()
            };
            let mut decided = chosen;
            // Joined on a number, no read is in order: each reads the numbers
            // it finds through its own type, and an index may keep those of one
            // type apart from those of another.
            let numbers = {
                let read = scans.iter().filter_map(|scan| match scan {
                    MergeInput::Scan(scan) => Some(&**scan),
                    MergeInput::Relation(..) => None,
                });
                read.chain(optional.iter().map(OptionalAttributeQuery::query))
                    .any(|query| reads_numbers(query, &variable))
            };

            // The merge ends with the first input that does.
            // Two that rules derive may each derive the same.
            let relations = scans.iter().filter(|scan| matches!(scan, MergeInput::Relation(..)));
            let partial = match relations.count() {
                0 | 1 => descent.clone().in_part(),
                _ => descent.clone().repeating().in_part(),
            };
            let mut listening = true;
            let mut hinted: HashSet<Selector<Constrained>> = HashSet::new();
            // Which inputs do not answer in order, the optional sides after the
            // others.
            // Asked once, of the first row that merges: the rules are the
            // same for every row, and so is which variables a row binds.
            let mut unsorted: Option<Vec<bool>> = None;
            while let Some(first) = selection.next().await {
                let first = first?;
                let shape = fingerprint(&first);
                // A merge runs each scan by what this row binds alone. One
                // that needs what another step binds, as a scan of `?this`
                // under a variable relation does, has nothing to look up by
                // on its own: the fold runs it after that step.
                let dependent = scans
                    .iter()
                    .zip(&shape)
                    .any(|(scan, selector)| {
                        matches!(scan, MergeInput::Scan(_)) && selector.is_none()
                    })
                    || optional
                        .iter()
                        .any(|optional| optional.query().resolved_selector(&first).is_err());
                let mut run = vec![first];
                let balanced = match decided {
                    _ if dependent => false,
                    Some(balanced) => balanced,
                    None => {
                        // The rows of the run that are here, and whether they
                        // are all of it.
                        let whole = loop {
                            match selection.as_mut().peek().now_or_never() {
                                Some(Some(Ok(next))) if fingerprint(next) == shape => {}
                                Some(_) => break true,
                                None => break false,
                            }
                            if let Some(Some(Ok(next))) = selection.next().now_or_never() {
                                run.push(next);
                            }
                        };
                        match Box::pin(self.decide(&run, whole, env, &descent)).await? {
                            Choice::Reading(balanced, reading, descent) => {
                                let run = stream::iter(run.into_iter().map(Ok));
                                let rows = self.clone().evaluate_maybe_merge_erased(
                                    Box::pin(run.chain(selection)),
                                    env,
                                    variable,
                                    descent,
                                    Some(balanced),
                                );
                                for await row in reading_beside(rows, reading) {
                                    yield row?;
                                }
                                return;
                            }
                            Choice::Looping(begun) => {
                                // One that ended first left the choice open.
                                if !begun.ended {
                                    decided = Some(false);
                                }
                                for row in begun.found {
                                    yield row?;
                                }
                                for await row in begun.rest {
                                    yield row?;
                                }
                                continue;
                            }
                            Choice::Merge => *decided.insert(true),
                            Choice::Loop => *decided.insert(false),
                        }
                    }
                };
                loop {
                    let same = match selection.as_mut().peek().await {
                        Some(Ok(next)) => fingerprint(next) == shape,
                        // The end, or an error the next pull surfaces.
                        _ => false,
                    };
                    if !same {
                        break;
                    }
                    let Some(next) = selection.next().await else {
                        break;
                    };
                    run.push(next?);
                }

                // An optional field merges only when the row leaves its
                // value, cause and layer free: a pinned or Absent-claimed one
                // is a check of one entity's fact, which the fold makes. So is
                // an Absent-claimed `deduced`. One the row holds as a value is
                // half of the facts, and the merge compares it.
                // A layer the premise names itself is no more than where the
                // field is read, as every premise of a rule names one.
                let free = run.iter().all(|row| {
                    optional.iter().all(|optional| {
                        let query = optional.query();
                        !row.contains(query.is())
                            && !row.contains(&Term::<Any>::from(query.cause()))
                            && (query.layer().is_constant()
                                || !row.contains(&Term::<Any>::from(query.layer())))
                            && query
                                .deduced()
                                .name()
                                .is_none_or(|name| row.presence(name) != Some(false))
                    })
                });

                if !balanced || !free {
                    // A selective attribute is pinned: the nested-loop fold
                    // reads fewer blocks by driving from the narrow scan.
                    let run = stream::iter(run.into_iter().map(Ok));
                    for await row in self.clone().fold_within(run, env, descent.clone()) {
                        yield row?;
                    }
                    continue;
                }

                for base in run {
                    // The merge will read every input range in full, so each
                    // range is committed work: hint it Likely, and a driven
                    // plan replicates it level-parallel while the merge's own
                    // streams consume — the demand reads join the in-flight
                    // hydrations or find the blocks local. Hinting stops on
                    // the env's first refusal, exactly as probe pipelining
                    // does, and a range this merge already hinted (rows that
                    // bind nothing the scans resolve against all name the
                    // same ranges) is not hinted again.
                    if listening {
                        for scan in &scans {
                            let Some(selector) = scan.resolved_selector(&base) else {
                                continue;
                            };
                            if !hinted.insert(selector.clone()) {
                                continue;
                            }
                            listening = Provider::<Preload>::execute(
                                env,
                                PreloadRequest {
                                    selector,
                                    likelihood: Likelihood::Likely,
                                },
                            )
                            .await;
                            if !listening {
                                break;
                            }
                        }
                    }

                    // Each scan seeded from the incoming row so any
                    // caller-supplied bindings resolve into the scan's
                    // constants; the shared join variable stays free and
                    // drives the merge.
                    let mut inputs: Vec<Pin<Box<dyn Selection + 'a>>> =
                        Vec::with_capacity(scans.len() + optional.len());
                    for scan in &scans {
                        let seeded = base.clone().seed();
                        inputs.push(match scan {
                            MergeInput::Scan(scan) => {
                                (**scan).clone().evaluate_within(env, seeded, partial.clone())
                            }
                            MergeInput::Relation(query, narrowing) => {
                                Box::pin(query.clone().evaluate_proved(
                                    seeded,
                                    env,
                                    None,
                                    narrowing.clone(),
                                    partial.clone(),
                                ))
                            }
                        });
                    }
                    for optional in &optional {
                        inputs.push(optional.query().clone().evaluate_within(
                            env,
                            base.clone().seed(),
                            partial.clone(),
                        ));
                    }
                    // Whether a rule derives a relation is itself read from the
                    // tree. Asked while the inputs open, it is fetched beside
                    // what they read first, and not in a round trip before it.
                    if unsorted.is_none() {
                        let (asked, opened) = asked_beside(
                            async {
                                let scans = scans.iter().map(async |scan| match scan {
                                    MergeInput::Scan(scan) => {
                                        scan.answers_unsorted(env, &variable, &base).await
                                    }
                                    MergeInput::Relation(query, narrowing) => {
                                        Ok(MergeInput::relation_unsorted(query, narrowing.as_deref())
                                            || MergeInput::picks_derived(query, env).await?)
                                    }
                                });
                                let optional = optional.iter().map(async |optional| {
                                    optional.query().answers_unsorted(env, &variable, &base).await
                                });
                                let (mut scans, optional) =
                                    try_join(try_join_all(scans), try_join_all(optional)).await?;
                                scans.extend(optional);
                                Ok::<_, EvaluationError>(scans)
                            },
                            inputs,
                        )
                        .await;
                        inputs = opened;
                        unsorted = Some(asked?);
                    }
                    let Some(asked) = &unsorted else {
                        continue;
                    };
                    // And a value this row binds may name a range of numbers,
                    // whose rows are in value order and not in that of the
                    // entity (#1071, #1320). Another row's may not.
                    let ranged = scans
                        .iter()
                        .map(|scan| match scan {
                            MergeInput::Scan(scan) => scan.pinned_by(&base),
                            MergeInput::Relation(..) => false,
                        })
                        .chain(optional.iter().map(|optional| optional.query().pinned_by(&base)));
                    let unsorted: Vec<bool> = asked
                        .iter()
                        .zip(ranged)
                        .map(|(unsorted, ranged)| numbers || *unsorted || ranged)
                        .collect();
                    // One input out of order leads: it is joined as it
                    // streams. An optional field cannot lead, since it does
                    // not say which entities there are, nor can two inputs,
                    // and the rows of a key are to be together where they
                    // are kept to one a binding: there each is sorted.
                    let mut out_of_order =
                        unsorted.iter().enumerate().filter(|(_, unsorted)| **unsorted);
                    let leading = match (out_of_order.next(), out_of_order.next()) {
                        (Some((at, _)), None) if at < scans.len() && repeats.is_none() => Some(at),
                        (None, _) => None,
                        _ => {
                            inputs = sorted_on(inputs, &unsorted, &variable, &descent).await?;
                            None
                        }
                    };
                    let sides = inputs.split_off(scans.len());

                    let variable = variable.clone();
                    // The key reads a scanned entity in place: ordering rows
                    // by an encoding of a materialized entity built one, and
                    // hashed its URI, for every row of every input.
                    let key = Arc::new(move |m: &Match| m.join_key(&variable));
                    let key = {
                        let key = key.clone();
                        move |m: &Match| key(m)
                    };

                    let sides: Vec<_> = optional
                        .iter()
                        .zip(sides)
                        .map(|(optional, side)| {
                            let query = optional.query();
                            // The terms the probe's fallback binds Absent
                            // (see `left_merge_join`).
                            let absent = Missing {
                                value: query.is().clone(),
                                cause: Term::<Any>::from(query.cause()),
                                layer: Term::<Any>::from(query.layer()),
                                deduced: Term::<Any>::from(query.deduced()),
                            };
                            (side, absent)
                        })
                        .collect();
                    let merged: Pin<Box<dyn Selection + 'a>> = if let Some(at) = leading {
                        Box::pin(held_merge_join(inputs, at, sides, key))
                    } else if sides.is_empty() {
                        Box::pin(multi_merge_join_repeating(inputs, key, repeats.clone()))
                    } else {
                        let left_key = key.clone();
                        Box::pin(left_merge_join(
                            multi_merge_join_repeating(inputs, key, repeats.clone()),
                            sides,
                            left_key,
                            repeats.clone(),
                        ))
                    };
                    // Fold the joined bindings back onto the incoming row
                    // so the caller's context (and provenance) is
                    // preserved.
                    let merged: Pin<Box<dyn Selection + 'a>> = Box::pin(
                        merged.try_filter_map(move |row| ready(Ok(base.clone().combine(&row)))),
                    );
                    let rows = match &computed {
                        Some(computed) => {
                            computed.clone().fold_within(merged, env, descent.clone())
                        }
                        None => merged,
                    };
                    for await row in rows {
                        yield row?;
                    }
                }
            }
        })
    }
}

/// Whether `query` can bind `variable` to a number that it reads as a value.
fn reads_numbers(query: &DynamicAttributeQuery, variable: &str) -> bool {
    query.is().name() == Some(variable)
        && query.is().kind().is_none_or(|kind| {
            let read = kind.primitive_part();
            read.intersect(Primitive::NUMBERS).is_some()
        })
}

/// The scan a loop would drive from, which a merge is weighed against.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Driver {
    /// The first of the plan.
    First,
    /// The one that finds fewest, which another plan may begin with.
    Narrowest,
}

/// How a conjunction is read for a run of rows ([`Conjunction::decide`]).
enum Choice<'a> {
    /// By a merge of its reads.
    Merge,
    /// Each read looked up for the rows of the one before it.
    Loop,
    /// By a loop, which is begun over the whole run.
    Looping(Begun<'a>),
    /// By a merge, or else by a loop, beside a read that is under way and
    /// brings blocks the plan reads. The plan makes its reads on the descent.
    Reading(bool, Pin<Box<dyn Selection + 'a>>, Descent<'a>),
}

/// A read that is begun, and what it found until now.
struct Begun<'a> {
    /// The rows found, an error last.
    found: Vec<Result<Match, EvaluationError>>,
    /// Those that follow.
    rest: Pin<Box<dyn Selection + 'a>>,
    /// Whether there is no more to read.
    ended: bool,
}

impl Begun<'_> {
    /// Reads on to the end, an error or [`READ_ON`] rows.
    async fn read_on(&mut self) {
        while !self.ended && self.found.len() < READ_ON {
            let row = self.rest.next().await;
            self.ended = !matches!(row, Some(Ok(_)));
            self.found.extend(row);
        }
    }
}

/// Waits for one turn of the task: what is polled beside this is polled before
/// this goes on.
async fn give_way() {
    let mut gave = false;
    future::poll_fn(move |context| {
        if mem::replace(&mut gave, true) {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// How many rows are read on for while a plan is chosen: enough to be through
/// the leaf a scan begins on, and so to ask for the next ones.
const READ_ON: usize = 1024;

/// How many rows of its first read a plan that computes looks up in the others
/// at once, without weighing a merge. Chosen by counting waves of fetches over
/// random reads: looking up 64 or 256 rows waits for more of them.
const FEW: usize = 16;

/// How many times more rows than the first read another read of such a plan may
/// have and still be begun from its start beside it.
const MUCH_LARGER: u64 = 3;

/// Reads `rows` for the blocks they lie on, up to an error after the first of
/// them, and says how many there were. An error in place of the first is the
/// answer.
async fn read_on<'a>(rows: &mut Pin<Box<dyn Selection + 'a>>) -> Result<usize, EvaluationError> {
    let mut found = 0;
    while let Some(row) = rows.next().await {
        match row {
            Err(error) if found == 0 => return Err(error),
            // The plan that is chosen meets it if it reads that far.
            Err(_) => return Ok(READ_ON),
            Ok(_) => found += 1,
        }
    }
    Ok(found)
}

/// `rows`, with `reading` read on for the blocks its rows lie on whenever
/// `rows` waits.
fn reading_beside<'a>(
    mut rows: Pin<Box<dyn Selection + 'a>>,
    reading: Pin<Box<dyn Selection + 'a>>,
) -> Pin<Box<dyn Selection + 'a>> {
    let mut reading = Some(reading);
    Box::pin(stream::poll_fn(move |context| {
        let row = rows.poll_next_unpin(context);
        if row.is_pending() {
            while let Some(begun) = &mut reading {
                match begun.poll_next_unpin(context) {
                    Poll::Ready(Some(Ok(_))) => {}
                    Poll::Ready(_) => reading = None,
                    Poll::Pending => break,
                }
            }
        }
        row
    }))
}

/// What `question` answers, and `inputs`, which have read on towards their
/// first rows meanwhile. It is over when the question is, whatever the inputs
/// still wait for.
async fn asked_beside<'a, Answer>(
    question: impl Future<Output = Answer>,
    inputs: Vec<Pin<Box<dyn Selection + 'a>>>,
) -> (Answer, Vec<Pin<Box<dyn Selection + 'a>>>) {
    let mut inputs: Vec<_> = inputs
        .into_iter()
        .map(|input| Box::pin(input.peekable()))
        .collect();
    let opening = async {
        join_all(inputs.iter_mut().map(|input| input.as_mut().peek())).await;
        future::pending::<()>().await
    };
    let answer = match future::select(pin!(question), pin!(opening)).await {
        future::Either::Left((answer, _)) => answer,
        future::Either::Right(((), question)) => question.await,
    };
    let inputs = inputs
        .into_iter()
        .map(|input| -> Pin<Box<dyn Selection + 'a>> { input })
        .collect();
    (answer, inputs)
}

/// The `inputs` of a merge join on `variable`, those that `unsorted` marks
/// read whole and put in the order of what each row binds it to, which the
/// join steps through its inputs in. Rows that bind it alike keep their
/// order.
///
/// The other inputs read on meanwhile and what they answer is held for the
/// join. Left waiting for it, all but their first read would come after the
/// last of the sorted ones, and over a cold replica each is a round trip.
/// Where nothing waits for a remote, the sorted inputs are read before any
/// other is asked for a row.
async fn sorted_on<'a>(
    inputs: Vec<Pin<Box<dyn Selection + 'a>>>,
    unsorted: &[bool],
    variable: &str,
    descent: &Descent<'a>,
) -> Result<Vec<Pin<Box<dyn Selection + 'a>>>, EvaluationError> {
    let mut held: Vec<_> = inputs
        .into_iter()
        .map(|input| (input.fuse(), Vec::new()))
        .collect();
    let mut sorting = Vec::new();
    let mut waiting = Vec::new();
    for ((input, rows), unsorted) in held.iter_mut().zip(unsorted) {
        // An error is the last thing an input answers.
        let read = async move {
            while let Some(row) = input.next().await {
                let failed = row.is_err();
                if let Ok(row) = &row {
                    descent.hold(row).await;
                }
                rows.push(row);
                if failed {
                    break;
                }
            }
        };
        if *unsorted {
            sorting.push(read);
        } else {
            waiting.push(read);
        }
    }
    // It is over when the sorted ones are, and not when the others are.
    let waiting = async move {
        join_all(waiting).await;
        future::pending::<()>().await
    };
    future::select(join_all(sorting), pin!(waiting)).await;
    let mut inputs: Vec<Pin<Box<dyn Selection + 'a>>> = Vec::with_capacity(held.len());
    for ((input, rows), unsorted) in held.into_iter().zip(unsorted) {
        if *unsorted {
            let mut rows = rows.into_iter().collect::<Result<Vec<Match>, _>>()?;
            rows.sort_by_cached_key(|row| row.join_key(variable));
            inputs.push(Box::pin(stream::iter(rows.into_iter().map(Ok))));
        } else {
            inputs.push(Box::pin(stream::iter(rows).chain(input)));
        }
    }
    Ok(inputs)
}

/// `rows`, each run of them that binds the same but for what `unread` names
/// made one ([`Run`]), as it ends.
///
/// A step that binds nothing new answers the rows of one binding one after
/// another, so this is all of them, and no read waits for the rows past the
/// ones it asks for.
fn settled<'a>(rows: Pin<Box<dyn Selection + 'a>>, unread: Unread) -> Pin<Box<dyn Selection + 'a>> {
    Box::pin(crate::try_stream! {
        let mut run = Run::but_for(unread);
        for await row in rows {
            if let Some(row) = run.add(row?) {
                yield row;
            }
        }
        if let Some(row) = run.end() {
            yield row;
        }
    })
}

/// One input of an N-way merge: a stored attribute scan, or an attribute
/// concept read whose rows, stored and derived, arrive sorted on the
/// entity.
#[derive(Debug, Clone)]
enum MergeInput {
    Scan(Box<DynamicAttributeQuery>),
    Relation(ConceptQuery, Option<Arc<ConceptNarrowing>>),
}

impl MergeInput {
    /// The field of the one attribute that `query` reads, one that picks a
    /// claim of each entity among them.
    fn relation_field(query: &ConceptQuery) -> Option<(&str, &ConceptFieldDescriptor)> {
        let concept = &query.predicate;
        let mut fields = concept.with().iter();
        concept
            .attribute_field()
            .or_else(|| concept.picked_relation().and_then(|_| fields.next()))
    }

    /// Whether a rule derives the relation that `query` picks claims of. Such
    /// a read answers in the order the relation's candidates are gathered in.
    async fn picks_derived<Env>(query: &ConceptQuery, env: &Env) -> Result<bool, EvaluationError>
    where
        Env: Provider<DerivesRelation> + ConditionalSync,
    {
        let picked = query.predicate.picked_relation();
        let Some((_, field)) = picked.and_then(ConceptDescriptor::attribute_field) else {
            return Ok(false);
        };
        Provider::<DerivesRelation>::execute(env, Reach::of(field.the())).await
    }

    /// The variable an attribute concept read is sorted on: its entity
    /// term's name, when the read is over an attribute concept with a
    /// named entity variable. A set-widened read is not an input: it
    /// yields a row for an entity nothing matched, so it extends the
    /// other inputs' rows rather than intersecting with them.
    fn relation_variable(query: &ConceptQuery) -> Option<String> {
        Self::relation_field(query)?;
        if query.widens() {
            return None;
        }
        query
            .terms
            .get("this")
            .and_then(|term| term.name())
            .map(str::to_string)
    }

    /// Whether an attribute concept read may answer out of the order of its
    /// entity. It sorts what rules derive, and reads what is stored by a
    /// scan, which walks the entities in order unless something else
    /// leads its index: the entry, for a read of a keyed collection at more
    /// than one key, or the value, where a kind bounds it.
    fn relation_unsorted(query: &ConceptQuery, narrowing: Option<&ConceptNarrowing>) -> bool {
        let Some((name, field)) = Self::relation_field(query) else {
            return true;
        };
        let bounds = |kind: Option<&Kind>| kind.is_some_and(|kind| kind.refinement().is_some());
        let one_relation = matches!(field.the(), The::Relation(_))
            || query
                .terms
                .get(&The::key_operand(name))
                .is_some_and(Term::is_constant);
        !one_relation
            || bounds(query.terms.get(name).and_then(Term::kind).as_ref())
            || bounds(field.content_type().map(Kind::from).as_ref())
            || narrowing.is_some_and(|narrowing| {
                narrowing.fields.iter().any(|(_, kind)| bounds(Some(kind)))
            })
    }

    /// Whether `row` pins what an attribute concept read reads: its value,
    /// or a collection's key, is a constant or a variable the row binds.
    ///
    /// A key written out pins nothing where the read is ranged by it
    /// ([`ConceptQuery::reads_one_entry`]): it reads what a read of the
    /// relation of that entry's name does, and merges as that one does.
    fn relation_pinned(query: &ConceptQuery, row: &Match) -> bool {
        let Some((name, _)) = Self::relation_field(query) else {
            return false;
        };
        let pins = |operand: &str| {
            let term = query.terms.get(operand);
            term.is_some_and(|term| row.contains(term))
        };
        pins(name) || (pins(&The::key_operand(name)) && !query.reads_one_entry())
    }

    /// What this input reads given a row's bindings, for a stored scan;
    /// a relation resolves nothing ahead of evaluation.
    fn resolved_selector(&self, row: &Match) -> Option<Selector<Constrained>> {
        match self {
            MergeInput::Scan(scan) => scan.resolved_selector(row).ok(),
            MergeInput::Relation(..) => None,
        }
    }
}

#[cfg(test)]
mod input_order_tests;

/// End-to-end regression tests for the optionality bug family: each
/// test asserts the *agreed* observable semantics of set-widening
/// through a planned conjunction. Tests that pin a known-broken
/// behavior are `#[ignore]`d with the Beads issue that fixes them;
/// remove the attribute when the fix lands.
///
/// The agreed semantics: body premises are *filters*,
/// a slot that demands a present value excludes rows where the
/// variable is Absent (occurrence-typing narrowing); `Coalesce` is
/// the explicit opt-in for treating a missing value as a default;
/// absence is only ever read relative to a known entity.
#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Replayed, lock};
    use crate::attribute::Relation;
    use crate::attribute::query::AttributeQuery;
    use crate::constraint::{Constraint, Equality};
    use crate::formula::math::Sum;
    use crate::formula::string::Uppercase;
    use crate::optional::OptionalAttributeQuery;
    use crate::pattern::Pattern;
    use crate::planner::{Plan, Planner};
    use crate::query::Application;
    use crate::rule::DeductiveRuleDescriptor;
    use crate::selection::Match;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use crate::types::Any;
    use crate::{
        AttributeDescriptor, Binding, Cardinality, ConceptDescriptor, ConceptFieldDescriptor,
        ConceptQuery, DeductiveRule, Environment, EvaluationError, Formula, Negation, Parameters,
        Premise, Proposition, Term, Type, Value,
    };
    use dialog_corpus::Entity;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use dialog_peer::{Peer, Session};
    use dialog_repository::{Branch, Transaction};
    use dialog_storage::provider::storage::VolatileSpace;
    use futures_util::{StreamExt, TryStreamExt, stream};
    use std::collections::BTreeSet;

    /// A two-attribute conjunction over a shared entity is structurally merge
    /// eligible, and the tree-derived balance check picks merge only when
    /// neither scan is selective. This pins the regression the merge
    /// introduced: with a value pinned on one scan, `scans_balanced_for` must
    /// report imbalance (from the real range estimates) so the query falls
    /// back to the nested-loop fold instead of scanning every range in full.
    #[dialog_common::test]
    async fn it_prefers_the_fold_when_one_scan_is_selective() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Seed a spread of entities, each with a name and a role, so the two
        // attribute ranges are broad and comparably sized, while any single
        // value ("name-7") is selective.
        // Deterministic entities, so the tree's shape (and with it the
        // estimates the guard compares) is the same on every run.
        let mut tx = branch.transaction();
        for i in 0..2000 {
            let entity: Entity = format!("id:thing-{i}").parse()?;
            tx = tx
                .assert(
                    the!("thing/name")
                        .of(entity.clone())
                        .is(format!("name-{i}")),
                )
                .assert(the!("thing/role").of(entity).is(format!("role-{}", i % 4)));
        }
        tx.commit().publish().perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let name_scan = AttributeQuery::new(
            Term::from(the!("thing/name")),
            Term::<Entity>::var("this"),
            Term::<Any>::var("name"),
            Term::var("c1"),
            Some(Cardinality::One),
        );
        let role_scan = AttributeQuery::new(
            Term::from(the!("thing/role")),
            Term::<Entity>::var("this"),
            Term::<Any>::var("role"),
            Term::var("c2"),
            Some(Cardinality::One),
        );

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(name_scan))),
            Premise::Assert(Proposition::Attribute(Box::new(role_scan))),
        ])
        .plan(&Environment::new())?;

        // Both scans sort on the shared entity, so the conjunction is
        // structurally eligible.
        assert_eq!(plan.merge_variable().as_deref(), Some("this"));

        // Nothing pinned: both ranges are the full attribute range,
        // comparably sized, so the estimates are balanced and the merge is
        // taken.
        assert!(
            plan.scans_balanced_for(&Match::new(), &env).await?,
            "with no value pinned the ranges are comparable and should merge"
        );

        // Pin the name value, which is unique per entity: the name scan
        // collapses to a single-entity band while the role scan stays a full
        // range, so the tree estimates are decisively imbalanced and the
        // fold is preferred. (A near-unique value makes the ratio
        // unambiguous, unlike a low-cardinality one near the threshold.)
        let mut pinned = Match::new();
        pinned.bind(
            &Term::<Any>::var("name"),
            Value::String("name-7".to_string()),
        )?;
        assert!(
            !plan.scans_balanced_for(&pinned, &env).await?,
            "with the name value pinned the name scan is selective and should fold"
        );

        Ok(())
    }

    /// A number that an eighth of the entities hold is merged. What fewer hold
    /// is looped over where all the loop looks up is at hand. Where it has to
    /// be fetched, a number that one in 64 holds is merged, which reads fewer
    /// leaves. Under cardinality one it is
    /// not: its scan checks each fact against its cell, and so reads the
    /// leaves of the look-ups anyway. Nor is a number that one entity holds,
    /// of which there are fewer than a leaf's facts.
    #[dialog_common::test]
    async fn it_merges_a_number_few_hold_where_its_look_ups_are_fetched() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut tx = branch.transaction();
        for i in 0..2000 {
            let entity: Entity = format!("id:thing-{i}").parse()?;
            tx = tx
                .assert(
                    the!("thing/name")
                        .of(entity.clone())
                        .is(format!("name-{i}")),
                )
                .assert(
                    the!("thing/role")
                        .of(entity.clone())
                        .is(format!("role-{}", i % 8)),
                )
                .assert(the!("thing/rank").of(entity.clone()).is((i % 8) as u128))
                .assert(the!("thing/shelf").of(entity.clone()).is((i % 64) as u128))
                .assert(the!("thing/place").of(entity).is(i as u128));
        }
        tx.commit().publish().perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // The planner is told what the rows bind, so the loop drives from it.
        let mut bound = Environment::new();
        bound.add("pinned");
        let role = Value::String("role-1".to_string());
        let rank = Value::UnsignedInt(1);
        let cold = TestEnv::new(&branch, &operator, RuleRegistry::new()).holding_nothing();
        // Held by one in 8, one in 64 and a single one: whether it merges with
        // what it looks up at hand, and where that has to be fetched.
        for (cardinality, pinned_by, value, held, merges) in [
            (Cardinality::Many, the!("thing/rank"), &rank, true, true),
            (Cardinality::Many, the!("thing/shelf"), &rank, false, true),
            (Cardinality::Many, the!("thing/place"), &rank, false, false),
            (Cardinality::One, the!("thing/shelf"), &rank, false, false),
            (Cardinality::Many, the!("thing/role"), &role, false, false),
        ] {
            let scan = |the, value: &str, cause: &str| {
                Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                    Term::from(the),
                    Term::<Entity>::var("this"),
                    Term::<Any>::var(value),
                    Term::var(cause),
                    Some(cardinality),
                ))))
            };
            let plan = Planner::from(vec![
                scan(the!("thing/name"), "name", "c1"),
                scan(pinned_by.clone(), "pinned", "c2"),
            ])
            .plan(&bound)?;
            let mut pinned = Match::new();
            pinned.bind(&Term::<Any>::var("pinned"), value.clone())?;
            assert_eq!(
                plan.scans_balanced_for(&pinned, &env).await?,
                held,
                "at hand: {cardinality:?} {pinned_by} {value:?}"
            );
            assert_eq!(
                plan.scans_balanced_for(&pinned, &cold).await?,
                merges,
                "to fetch: {cardinality:?} {pinned_by} {value:?}"
            );
        }
        Ok(())
    }

    /// Reads of written values of three relations: `a` of `test/a`, `b` of
    /// `test/b`, and of `test/c` one that every fourth entity has.
    fn reads_by_value(a: &str, b: &str) -> [Premise; 3] {
        [
            (the!("test/a"), a, "c1"),
            (the!("test/b"), b, "c2"),
            (the!("test/c"), "four", "c3"),
        ]
        .map(|(the, value, cause)| {
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the),
                Term::<Entity>::var("this"),
                Term::constant(value.to_string()),
                Term::var(cause),
                Some(Cardinality::Many),
            ))))
        })
    }

    /// 2,000 entities. Of `test/a` and of `test/b` each has `most`, and one in
    /// 100 has `rare` beside it; of `test/c` one in four has `four`.
    async fn held_by_value() -> anyhow::Result<(TestPeer, Branch)> {
        fixture(|mut tx| {
            for at in 0..2000 {
                let entity: Entity = format!("id:thing-{at}").parse().expect("an entity");
                for the in [the!("test/a"), the!("test/b")] {
                    tx = tx.assert(the.clone().of(entity.clone()).is("most".to_string()));
                    if at % 100 == 0 {
                        tx = tx.assert(the.of(entity.clone()).is("rare".to_string()));
                    }
                }
                if at % 4 == 0 {
                    tx = tx.assert(the!("test/c").of(entity).is("four".to_string()));
                }
            }
            tx
        })
        .await
    }

    const WRITTEN: [[usize; 3]; 6] = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];

    /// A join of reads by a written value is one plan in whatever order it is
    /// written, and finds the same rows in the same order whichever of them
    /// it begins with, also where they find as many facts.
    #[dialog_common::test]
    async fn it_finds_the_same_rows_whichever_read_a_join_begins_with() -> anyhow::Result<()> {
        let (operator, branch) = held_by_value().await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());
        for (a, b, found) in [
            ("most", "most", 500),
            ("rare", "rare", 20),
            ("most", "rare", 20),
            ("rare", "most", 20),
            ("rare", "none", 0),
        ] {
            let premises = reads_by_value(a, b);
            let planned = |order: [usize; 3]| {
                Planner::from(order.map(|at| premises[at].clone()).to_vec())
                    .plan(&Environment::new())
            };
            let plan = planned(WRITTEN[0])?;
            for order in WRITTEN {
                assert_eq!(planned(order)?, plan, "{a} {b} written as {order:?}");
            }
            let others = plan.others.clone().expect("three reads to begin with");
            assert_eq!(others.len(), 2);
            let mut alone = plan.clone();
            alone.others = None;
            let mut begun = Vec::new();
            let mut answers = Vec::new();
            for plan in [&alone].into_iter().chain(others.iter()).chain([&plan]) {
                begun.push(plan.steps[0].as_premise().to_string());
                let rows: Vec<Match> = plan
                    .clone()
                    .evaluate(stream::iter([Ok(Match::new())]), &env)
                    .try_collect()
                    .await?;
                let this = Term::<Any>::var("this");
                let rows: Vec<Binding> = rows
                    .iter()
                    .map(|row| row.lookup(&this))
                    .collect::<Result<_, _>>()?;
                answers.push(rows);
            }
            begun.truncate(3);
            assert_eq!(begun.iter().collect::<BTreeSet<_>>().len(), 3, "{begun:?}");
            assert_eq!(answers[0].len(), found, "{a} {b}");
            for (at, rows) in answers.iter().enumerate() {
                assert_eq!(rows, &answers[0], "{a} {b}, begun with the read {at}");
            }
        }
        Ok(())
    }

    /// Two reads by a value that find different entities are no two ways to
    /// begin one join: whichever is read later is read for each row of the
    /// other, so counting what each finds says nothing of which to take first.
    #[dialog_common::test]
    fn it_begins_with_a_read_of_other_entities_for_no_count() -> anyhow::Result<()> {
        let read = |the: Relation, of: &str, value: &str, cause: &str| {
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the),
                Term::<Entity>::var(of),
                Term::constant(value.to_string()),
                Term::var(cause),
                Some(Cardinality::Many),
            ))))
        };
        for (second, begun) in [("this", Some(1)), ("that", None)] {
            let premises = vec![
                read(the!("test/a"), "this", "most", "c1"),
                read(the!("test/b"), second, "rare", "c2"),
            ];
            let plan = Planner::from(premises).plan(&Environment::new())?;
            let others = plan.others.as_ref().map(|it| it.len());
            assert_eq!(others, begun, "the second read finds ?{second}");
        }
        Ok(())
    }

    /// The rows and their order are the same however late it is told which
    /// read to begin with, and are there where that is never told: nothing
    /// waits for it. Over several layers it is told late, once the last of
    /// them is read.
    #[dialog_common::test]
    async fn it_waits_for_no_read_that_it_may_begin_with() -> anyhow::Result<()> {
        let (operator, branch) = held_by_value().await?;
        let registry = RuleRegistry::new();
        let given = |count: i64| {
            let rows = (0..count).map(|at| {
                let mut row = Match::new();
                row.bind(&Term::<Any>::var("given"), Value::from(at))?;
                Ok(row)
            });
            rows.collect::<Result<Vec<_>, EvaluationError>>()
        };
        let mut told: Vec<Option<(usize, Option<usize>)>> = vec![None];
        for polls in [0, 1, 2, 5, 40, 400] {
            told.extend([None, Some(0), Some(1), Some(2)].map(|at| Some((polls, at))));
        }
        for (a, b, found) in [
            ("most", "rare", 20),
            ("rare", "rare", 20),
            ("rare", "none", 0),
        ] {
            let plan = Planner::from(reads_by_value(a, b).to_vec()).plan(&Environment::new())?;
            for count in [1, 3] {
                let mut answers = Vec::new();
                for told in &told {
                    let env = TestEnv::new(&branch, &operator, registry.clone());
                    let env = env.telling_narrowest(*told);
                    let rows = stream::iter(given(count)?.into_iter().map(Ok));
                    let rows: Vec<Match> = plan.clone().evaluate(rows, &env).try_collect().await?;
                    let rows = rows.iter().map(|row| {
                        let bound =
                            ["given", "this"].map(|name| row.lookup(&Term::<Any>::var(name)));
                        let [given, this] = bound;
                        Ok((given?, this?))
                    });
                    answers
                        .push(rows.collect::<Result<Vec<(Binding, Binding)>, EvaluationError>>()?);
                }
                assert_eq!(answers[0].len(), found * count as usize, "{a} {b}");
                for (told, rows) in told.iter().zip(&answers) {
                    assert_eq!(rows, &answers[0], "{a} {b} of {count}, told {told:?}");
                }
            }
        }
        Ok(())
    }

    /// What was given to a plan that is left is given again, an error among
    /// it, and then what was not given yet.
    #[dialog_common::test]
    async fn it_gives_the_rows_again_to_the_plan_that_goes_on() -> anyhow::Result<()> {
        let row = |at: i64| {
            let mut row = Match::new();
            row.bind(&Term::<Any>::var("given"), Value::from(at))?;
            Ok::<_, EvaluationError>(row)
        };
        let error = || EvaluationError::Store("lost".into());
        let rest = || Box::pin(stream::iter([row(1), Err(error()), row(2)]));
        let all = [row(0), row(1), Err(error()), row(2)];
        for taken in 0..=4 {
            let given = Replayed::new(row(0)?, rest());
            let before: Vec<_> = Replayed::rows(&given).take(taken).collect().await;
            assert_eq!(before, all[..taken]);
            lock(&given).again();
            let again: Vec<_> = Replayed::rows(&given).collect().await;
            assert_eq!(again, all, "after {taken}");
        }
        let given = Replayed::new(row(0)?, rest());
        lock(&given).settle();
        let rows: Vec<_> = Replayed::rows(&given).collect().await;
        assert_eq!(rows, all);
        assert!(
            lock(&given).kept.is_none(),
            "nothing is kept once it is told"
        );
        Ok(())
    }

    /// Of reads by a written value the one that finds fewest facts is begun
    /// with, whichever relation it is of.
    #[dialog_common::test]
    async fn it_begins_a_join_with_the_read_that_finds_fewest() -> anyhow::Result<()> {
        let (operator, branch) = held_by_value().await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());
        for (a, b, fewest) in [
            ("most", "rare", "test/b"),
            ("rare", "most", "test/a"),
            ("most", "most", "test/c"),
        ] {
            let plan = Planner::from(reads_by_value(a, b).to_vec()).plan(&Environment::new())?;
            let others = plan.others.clone().expect("three reads to begin with");
            let begun = plan.narrowest_of(&others, &Match::new(), &env).await;
            let begun = begun.map_or(&plan, |at| &others[at]);
            let first = begun.steps[0].as_premise().to_string();
            assert!(first.contains(fewest), "{a} {b}: {first}");
        }
        Ok(())
    }

    /// How few facts are stored of a relation says nothing where a rule derives
    /// more of it, so a join that reads one begins as it was planned.
    #[dialog_common::test]
    async fn it_counts_no_stored_facts_of_a_derived_relation() -> anyhow::Result<()> {
        let (operator, branch) = held_by_value().await?;
        let derives: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "is": { "the": "test/b", "as": "text:", "cardinality": "many" } } },
            "when": [{
                "assert": { "the": { "symbol:": "test/a" }, "cardinality": "many" },
                "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "is" } } }
            }]
        }))?;
        let mut rules = RuleRegistry::new();
        rules.register(derives.compile()?)?;
        let plan =
            Planner::from(reads_by_value("most", "rare").to_vec()).plan(&Environment::new())?;
        let others = plan.others.clone().expect("three reads to begin with");
        for (rules, chosen) in [(RuleRegistry::new(), true), (rules, false)] {
            let env = TestEnv::new(&branch, &operator, rules);
            let begun = plan.narrowest_of(&others, &Match::new(), &env).await;
            assert_eq!(begun.is_some(), chosen);
        }
        Ok(())
    }

    /// The body of an effect a save fires begins as it was planned, with the
    /// row that fired it as without.
    #[dialog_common::test]
    fn it_plans_no_other_beginning_for_what_a_save_fires() -> anyhow::Result<()> {
        let body = || Planner::from(reads_by_value("most", "rare").to_vec());
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("fired"), Value::from(1i64))?;
        let mut scope = Environment::new();
        scope.add("fired");
        assert!(body().plan(&scope)?.others.is_some());
        let seeded = body().plan_seeded(&scope, &row)?.expect("it can match");
        assert!(seeded.others.is_none());
        Ok(())
    }

    /// Two attribute concept reads over one entity merge when nothing pins
    /// them, and fold when the row pins the value of one: a concept read
    /// has no range to estimate, so a pinned one must not count as
    /// balanced against the other (#966).
    #[dialog_common::test]
    async fn it_folds_concept_reads_when_one_is_pinned() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let read = |the: &str, field: &str| -> anyhow::Result<Premise> {
            let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
                "with": { field: { "the": the } }
            }))?;
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert(field.into(), Term::var(field));
            Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
                terms,
                predicate,
            })))
        };
        let plan = Planner::from(vec![
            read("stock/title", "title")?,
            read("stock/price", "price")?,
        ])
        .plan(&Environment::new())?;
        assert!(
            plan.steps
                .iter()
                .all(|step| matches!(step, Plan::Concept(..)))
        );
        assert_eq!(plan.merge_variable().as_deref(), Some("this"));

        assert!(
            plan.scans_balanced_for(&Match::new(), &env).await?,
            "nothing pinned: the reads merge on the entity"
        );
        let mut pinned = Match::new();
        pinned.bind(&Term::<Any>::var("title"), Value::String("Milk".into()))?;
        assert!(
            !plan.scans_balanced_for(&pinned, &env).await?,
            "the title pinned: the fold drives from it"
        );
        Ok(())
    }

    /// Two reads of which a rule derives both from one relation loop where a
    /// step computes of them and they may not repeat what they derive, if that
    /// relation is derived itself: merged, each would derive it, and so on down
    /// a chain of such rules. So do two reads of one derived relation. Two that
    /// share only what is stored merge, and so do all at the head of a chain.
    #[dialog_common::test]
    async fn it_loops_over_reads_that_would_derive_one_relation_twice() -> anyhow::Result<()> {
        let (operator, branch) = held_by_value().await?;
        let mut rules = RuleRegistry::new();
        for (derived, of) in [
            ("test/once", "test/a"),
            ("test/other", "test/a"),
            ("test/left", "test/once"),
            ("test/right", "test/once"),
        ] {
            let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
                "deduce": { "with": { "is": { "the": derived, "as": "text:" } } },
                "when": [{
                    "assert": { "with": { "is": { "the": of, "as": "text:" } } },
                    "where": { "this": variable("this"), "is": variable("is") }
                }]
            }))?;
            rules.register(rule.compile()?)?;
        }
        let env = TestEnv::new(&branch, &operator, rules);
        for (one, other, merged) in [
            ("test/left", "test/right", false),
            ("test/left", "test/once", false),
            ("test/once", "test/once", false),
            ("test/once", "test/other", true),
        ] {
            let read = |the: &str, is: &str| -> anyhow::Result<Premise> {
                let read = serde_json::json!({
                    "assert": { "with": { "is": { "the": the, "as": "text:" } } },
                    "where": { "this": variable("this"), "is": variable(is) }
                });
                Ok(Premise::Assert(serde_json::from_value(read)?))
            };
            let computed = serde_json::json!({
                "assert": "text/upper-case",
                "where": { "of": variable("x"), "is": variable("upper") }
            });
            let plan = Planner::from(vec![
                read(one, "x")?,
                read(other, "y")?,
                Premise::Assert(serde_json::from_value(computed)?),
            ])
            .plan(&Environment::new())?;
            assert_eq!(plan.merge_variable().as_deref(), Some("this"));
            for (may_repeat, merged) in [(true, true), (false, merged)] {
                let balanced = plan
                    .scans_balanced_below(&Match::new(), &env, may_repeat)
                    .await?;
                assert_eq!(balanced, merged, "{one} beside {other}, {may_repeat}");
            }
        }
        Ok(())
    }

    /// The merge-versus-fold choice follows the rows' bound VALUES, not
    /// just the first row: a run of rows pinning a broad value merges, a
    /// run pinning a rare one folds, and either way every row's rows come
    /// out exactly as the fold alone produces them.
    #[dialog_common::test]
    async fn it_decides_merge_or_fold_per_run_of_bindings() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Names unique per entity; half the roles share one broad value,
        // the other half are unique to their entity (a unique value makes
        // the ratio unambiguous; a merely rare one sits near the guard once
        // the estimate's edge inflation is counted).
        let mut tx = branch.transaction();
        for i in 0..1200 {
            let entity: Entity = format!("id:thing-{i}").parse()?;
            let role = if i % 2 == 0 {
                "even".to_string()
            } else {
                format!("solo-{i}")
            };
            tx = tx
                .assert(
                    the!("thing/name")
                        .of(entity.clone())
                        .is(format!("name-{i}")),
                )
                .assert(the!("thing/role").of(entity).is(role));
        }
        tx.commit().publish().perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the!("thing/name")),
                Term::<Entity>::var("this"),
                Term::<Any>::var("name"),
                Term::var("c1"),
                Some(Cardinality::One),
            )))),
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the!("thing/role")),
                Term::<Entity>::var("this"),
                Term::<Any>::var("role"),
                Term::var("c2"),
                Some(Cardinality::One),
            )))),
        ])
        .plan(&Environment::new())?;

        let pinned = |role: &str| -> anyhow::Result<Match> {
            let mut row = Match::new();
            row.bind(&Term::<Any>::var("role"), Value::String(role.to_string()))?;
            Ok(row)
        };
        // A broad value merges, a unique one folds: the runs below are
        // decided differently.
        assert!(plan.scans_balanced_for(&pinned("even")?, &env).await?);
        assert!(!plan.scans_balanced_for(&pinned("solo-7")?, &env).await?);

        let rows = vec![
            pinned("even")?,
            pinned("even")?,
            pinned("solo-7")?,
            pinned("even")?,
        ];
        let normalize = |rows: Vec<Match>| {
            let mut keyed: Vec<(String, String, String)> = rows
                .into_iter()
                .map(|row| {
                    (
                        format!("{:?}", row.value_of("this")),
                        format!("{:?}", row.value_of("name")),
                        format!("{:?}", row.value_of("role")),
                    )
                })
                .collect();
            keyed.sort();
            keyed
        };
        let chosen = plan
            .clone()
            .evaluate(stream::iter(rows.clone().into_iter().map(Ok)), &env)
            .try_collect::<Vec<_>>()
            .await?;
        let oracle = plan
            .into_fold(stream::iter(rows.into_iter().map(Ok)), &env)
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(chosen.len(), 600 * 3 + 1, "every row's matches");
        assert_eq!(normalize(chosen), normalize(oracle));
        Ok(())
    }

    /// Rows that bind the join variable read one entity per scan, so the
    /// conjunction evaluates them as the fold does, row by row, and yields
    /// each bound entity's own values and nothing else.
    #[dialog_common::test]
    async fn it_folds_rows_that_bind_the_join_variable() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut tx = branch.transaction();
        for i in 0..50 {
            let entity: Entity = format!("id:thing-{i}").parse()?;
            tx = tx
                .assert(
                    the!("thing/name")
                        .of(entity.clone())
                        .is(format!("name-{i}")),
                )
                .assert(the!("thing/role").of(entity).is(format!("role-{i}")));
        }
        tx.commit().publish().perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the!("thing/name")),
                Term::<Entity>::var("this"),
                Term::<Any>::var("name"),
                Term::var("c1"),
                Some(Cardinality::One),
            )))),
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the!("thing/role")),
                Term::<Entity>::var("this"),
                Term::<Any>::var("role"),
                Term::var("c2"),
                Some(Cardinality::One),
            )))),
        ])
        .plan(&Environment::new())?;
        assert_eq!(plan.merge_variable().as_deref(), Some("this"));

        let bound = |i: usize| -> anyhow::Result<Match> {
            let mut row = Match::new();
            row.bind(
                &Term::<Any>::var("this"),
                Value::Entity(format!("id:thing-{i}").parse()?),
            )?;
            Ok(row)
        };
        let rows = vec![bound(3)?, bound(17)?, bound(3)?, bound(42)?];
        let chosen = plan
            .clone()
            .evaluate(stream::iter(rows.clone().into_iter().map(Ok)), &env)
            .try_collect::<Vec<_>>()
            .await?;
        let oracle = plan
            .into_fold(stream::iter(rows.into_iter().map(Ok)), &env)
            .try_collect::<Vec<_>>()
            .await?;

        let values = |rows: &[Match]| -> Vec<(String, String)> {
            rows.iter()
                .map(|row| {
                    (
                        format!("{:?}", row.value_of("name")),
                        format!("{:?}", row.value_of("role")),
                    )
                })
                .collect()
        };
        let expected: Vec<(String, String)> = [3, 17, 3, 42]
            .iter()
            .map(|i| {
                (
                    format!("{:?}", Some(&Value::String(format!("name-{i}")))),
                    format!("{:?}", Some(&Value::String(format!("role-{i}")))),
                )
            })
            .collect();
        assert_eq!(
            values(&chosen),
            expected,
            "one row per bound entity, in order"
        );
        assert_eq!(chosen, oracle);
        Ok(())
    }

    /// Coalesce must take the *source* when the lookup finds a value
    /// and the fallback only when it does not. The coalesce's source
    /// slot is a hard requirement, so the planner orders it after
    /// the left-join that binds `?nickname`.
    #[dialog_common::test]
    async fn it_takes_present_source_over_coalesce_fallback() -> anyhow::Result<()> {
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
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let name_scan = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("person"),
            Term::<String>::var("name").into(),
            Term::var("c1"),
            Some(Cardinality::One),
        );
        let optional_nickname = OptionalAttributeQuery::new(
            Term::from(the!("person/nickname")),
            Term::<Entity>::var("person"),
            Term::<String>::var("nickname").into(),
            Term::blank(),
            Some(Cardinality::One),
        );
        let coalesce = Term::<Option<String>>::var("nickname")
            .unwrap_or("Anon".to_string())
            .is(Term::<String>::var("display"));

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(name_scan))),
            optional_nickname.into(),
            coalesce,
        ])
        .plan(&Environment::new())?;
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(results.len(), 2, "both people produce a row");
        let mut found_alice = false;
        let mut found_bob = false;
        for row in &results {
            let name = row.lookup(&Term::var("name"))?.content()?;
            let display = row.lookup(&Term::var("display"))?.content()?;
            match (&name, &display) {
                (Value::String(n), Value::String(d)) if n == "Alice" => {
                    assert!(
                        d == "Ali",
                        "Present nickname must win over the fallback, got {d:?}"
                    );
                    found_alice = true;
                }
                (Value::String(n), Value::String(d)) if n == "Bob" => {
                    assert!(
                        d == "Anon",
                        "missing nickname takes the fallback, got {d:?}"
                    );
                    found_bob = true;
                }
                other => panic!("unexpected (name, display): {other:?}"),
            }
        }
        assert!(found_alice && found_bob);
        Ok(())
    }

    /// An `Absent` binding flowing into a negated premise matches
    /// nothing: the negation's inner query is filtered for that row
    /// (a scalar slot demands a present value), so the row *passes*
    /// the negation. An entity with no nickname is not treated as if
    /// it had every banned one.
    #[dialog_common::test]
    async fn it_negates_absent_as_matching_nothing() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        let club = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("club/banned").of(club.clone()).is("Ali".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let name_scan = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("person"),
            Term::<String>::var("name").into(),
            Term::var("c1"),
            Some(Cardinality::One),
        );
        let optional_nickname = OptionalAttributeQuery::new(
            Term::from(the!("person/nickname")),
            Term::<Entity>::var("person"),
            Term::<String>::var("nickname").into(),
            Term::blank(),
            Some(Cardinality::One),
        );
        let banned_scan = AttributeQuery::new(
            Term::from(the!("club/banned")),
            Term::blank(),
            Term::<String>::var("nickname").into(),
            Term::blank(),
            Some(Cardinality::One),
        );

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(name_scan))),
            optional_nickname.into(),
            Premise::Unless(Negation::not(Proposition::Attribute(Box::new(banned_scan)))),
        ])
        .plan(&Environment::new())?;
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(
            results.len(),
            1,
            "Alice (banned nickname) is filtered; Bob (no nickname) passes"
        );
        let name = results[0].lookup(&Term::var("name"))?.content()?;
        assert!(
            matches!(&name, Value::String(n) if n == "Bob"),
            "the surviving row is Bob, got {name:?}"
        );
        Ok(())
    }

    /// A concept's optional field crossing into a premise that
    /// demands a present value *filters* the rows where it is
    /// Absent: it must not abort the stream. The concept boundary
    /// delivers Bob's `Absent`, and the formula (a scalar context)
    /// excludes his row, the same filter-by-default semantics that
    /// the within-rule narrowing produces.
    #[dialog_common::test]
    async fn it_filters_concept_rows_with_absent_field_from_required_formula() -> anyhow::Result<()>
    {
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
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "nickname".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("person/nickname"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
        ])?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        terms.insert("nickname".to_string(), Term::var("nickname"));
        let concept_premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }));

        let mut formula_terms = Parameters::new();
        formula_terms.insert("of".to_string(), Term::var("nickname"));
        formula_terms.insert("is".to_string(), Term::var("upper"));
        let uppercase = Premise::Assert(Proposition::Formula(
            Uppercase::apply(formula_terms)?.into(),
        ));

        let plan = Planner::from(vec![concept_premise, uppercase]).plan(&Environment::new())?;
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(
            results.len(),
            1,
            "Bob (Absent nickname) is filtered by the formula's required input; the stream must not error"
        );
        let name = results[0].lookup(&Term::var("name"))?.content()?;
        let upper = results[0].lookup(&Term::var("upper"))?.content()?;
        assert!(
            matches!(&name, Value::String(n) if n == "Alice"),
            "the surviving row is Alice, got {name:?}"
        );
        assert!(
            matches!(&upper, Value::String(u) if u == "ALI"),
            "the formula computed over the Present value, got {upper:?}"
        );
        Ok(())
    }

    /// Formulas are polymorphic over the numeric types: one
    /// math/sum premise computes over signed-integer facts (its
    /// scheme instantiates per row), and a row whose inputs cannot
    /// share a single type is a non-match — no promotion, no error.
    #[dialog_common::test]
    async fn it_sums_signed_integers_and_mixed_rows_as_floats() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(the!("game/score").of(alice.clone()).is(-5i64))
            .assert(the!("game/bonus").of(alice.clone()).is(-3i64))
            .assert(the!("game/score").of(bob.clone()).is(2i64))
            // Bob's bonus is a float: his row computes as floats.
            .assert(the!("game/bonus").of(bob.clone()).is(0.5f64))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let score_scan = AttributeQuery::new(
            Term::from(the!("game/score")),
            Term::<Entity>::var("player"),
            Term::var("score"),
            Term::var("c1"),
            Some(Cardinality::One),
        );
        let bonus_scan = AttributeQuery::new(
            Term::from(the!("game/bonus")),
            Term::<Entity>::var("player"),
            Term::var("bonus"),
            Term::var("c2"),
            Some(Cardinality::One),
        );
        let mut sum_terms = Parameters::new();
        sum_terms.insert("of".to_string(), Term::var("score"));
        sum_terms.insert("with".to_string(), Term::var("bonus"));
        sum_terms.insert("is".to_string(), Term::var("total"));
        let sum = Premise::Assert(Proposition::Formula(Sum::apply(sum_terms)?.into()));

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(score_scan))),
            Premise::Assert(Proposition::Attribute(Box::new(bonus_scan))),
            sum,
        ])
        .plan(&Environment::new())?;
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(
            results.len(),
            2,
            "Alice computes within one type; Bob's mixed row as floats"
        );
        let total = |player: &Entity| -> anyhow::Result<Value> {
            let row = results
                .iter()
                .find(|row| {
                    row.lookup(&Term::var("player"))
                        .ok()
                        .and_then(|binding| binding.content().ok())
                        == Some(Value::Entity(player.clone()))
                })
                .ok_or_else(|| anyhow::anyhow!("no row for {player:?}"))?;
            Ok(row.lookup(&Term::var("total"))?.content()?)
        };
        assert_eq!(total(&bob)?, Value::Float(2.5), "2 + 0.5 as floats");
        assert_eq!(
            total(&alice)?,
            Value::SignedInt(-8),
            "signed arithmetic, previously inexpressible, just works"
        );
        Ok(())
    }

    /// Polymorphic literals: an integer literal adapts losslessly to
    /// each row's instantiation, so one premise with a literal works
    /// over signed data — the literal follows the data, never the
    /// other way around.
    #[dialog_common::test]
    async fn it_adapts_integer_literals_to_the_rows_type() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(the!("game/score").of(alice.clone()).is(-5i64))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let score_scan = AttributeQuery::new(
            Term::from(the!("game/score")),
            Term::<Entity>::var("player"),
            Term::var("score"),
            Term::var("c1"),
            Some(Cardinality::One),
        );
        let mut sum_terms = Parameters::new();
        sum_terms.insert("of".to_string(), Term::var("score"));
        // An unsigned literal over signed data: adapts to -5 + 1.
        sum_terms.insert(
            "with".to_string(),
            Term::<Any>::Constant(Value::UnsignedInt(1)),
        );
        sum_terms.insert("is".to_string(), Term::var("total"));
        let sum = Premise::Assert(Proposition::Formula(Sum::apply(sum_terms)?.into()));

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(score_scan))),
            sum,
        ])
        .plan(&Environment::new())?;
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].lookup(&Term::var("total"))?.content()?,
            Value::SignedInt(-4),
            "the literal instantiated to the row's signed type"
        );
        Ok(())
    }

    /// A type predicate filters heterogeneous data and narrows the
    /// feeding scan: `?tag.number()` keeps the numeric facts and the
    /// narrowing stamps the scan so non-numeric facts never reach
    /// the predicate.
    #[dialog_common::test]
    async fn it_filters_rows_through_type_predicates() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(the!("misc/tag").of(alice.clone()).is("blue".to_string()))
            .assert(the!("misc/tag").of(alice.clone()).is(7u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let scan = AttributeQuery::new(
            Term::from(the!("misc/tag")),
            Term::<Entity>::var("this"),
            Term::var("tag"),
            Term::var("c1"),
            Some(Cardinality::Many),
        );
        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(scan))),
            Term::<Any>::var("tag").number(),
        ])
        .plan(&Environment::new())?;
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(results.len(), 1, "only the numeric fact survives");
        assert_eq!(
            results[0].lookup(&Term::var("tag"))?.content()?,
            Value::UnsignedInt(7)
        );
        Ok(())
    }

    /// Characterization of the agreed filter semantics, passing
    /// today: a formula slot demanding a present value narrows a
    /// set-widened attribute variable rule-wide (occurrence typing),
    /// so entities lacking the optional fact are excluded: no
    /// Absent fallback row is emitted and no Absent reaches the
    /// formula. `Coalesce` remains the explicit opt-in for a
    /// default instead of exclusion.
    #[dialog_common::test]
    async fn it_narrows_optional_formula_input_to_a_filter() -> anyhow::Result<()> {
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
            .assert(the!("person/age").of(alice.clone()).is(25u32))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let name_scan = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("person"),
            Term::<String>::var("name").into(),
            Term::var("c1"),
            Some(Cardinality::One),
        );
        let optional_age = OptionalAttributeQuery::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("person"),
            Term::<u32>::var("age").into(),
            Term::blank(),
            Some(Cardinality::One),
        );
        let mut sum_terms = Parameters::new();
        sum_terms.insert("of".to_string(), Term::var("age"));
        sum_terms.insert("with".to_string(), Term::<Any>::constant(1u32));
        sum_terms.insert("is".to_string(), Term::var("total"));
        let sum = Premise::Assert(Proposition::Formula(Sum::apply(sum_terms)?.into()));

        let plan = Planner::from(vec![
            Premise::Assert(Proposition::Attribute(Box::new(name_scan))),
            optional_age.into(),
            sum,
        ])
        .plan(&Environment::new())?;
        let results: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;

        assert_eq!(
            results.len(),
            1,
            "Bob lacks the optional age the formula requires; only Alice survives"
        );
        let name = results[0].lookup(&Term::var("name"))?.content()?;
        let total = results[0].lookup(&Term::var("total"))?.content()?;
        assert!(
            matches!(&name, Value::String(n) if n == "Alice"),
            "the surviving row is Alice, got {name:?}"
        );
        assert_eq!(
            u32::try_from(total.clone()).ok(),
            Some(26),
            "the formula computed over the Present value"
        );
        Ok(())
    }

    /// A required scan of `the` over `?e`, its value in `value` and its
    /// cause in `cause`.
    fn required(the: Term<Relation>, value: &str, cause: &str) -> Premise {
        Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
            the,
            Term::<Entity>::var("e"),
            Term::<Any>::var(value),
            Term::var(cause),
            Some(Cardinality::Many),
        ))))
    }

    /// An optional field `the` of `?e`, its value in `value` and its cause
    /// in `cause`, of the given cardinality.
    fn optional(
        the: Term<Relation>,
        value: &str,
        cause: &str,
        cardinality: Cardinality,
    ) -> OptionalAttributeQuery {
        OptionalAttributeQuery::new(
            the,
            Term::<Entity>::var("e"),
            Term::<Any>::var(value),
            Term::var(cause),
            Some(cardinality),
        )
    }

    /// How many filler entities, each with a `person/name` and nothing
    /// else, the fixtures below add: enough that the name range's
    /// estimate is not zero, so the balance check admits the merge.
    const FILLER: usize = 400;

    type TestPeer = Peer<VolatileSpace, Session>;

    /// A branch holding `FILLER` named entities plus what `facts` adds.
    async fn fixture<F>(facts: F) -> anyhow::Result<(TestPeer, Branch)>
    where
        F: for<'b> FnOnce(Transaction<&'b Branch>) -> Transaction<&'b Branch>,
    {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut tx = branch.transaction();
        for i in 0..FILLER {
            let entity: Entity = format!("id:filler-{i:04}").parse()?;
            tx = tx.assert(the!("person/name").of(entity).is(format!("filler-{i}")));
        }
        facts(tx).commit().publish().perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Ok((operator, branch))
    }

    /// What evaluating one selection through the chosen path and through
    /// the fold gave, with the plan's optional steps.
    struct Outcomes {
        optional: Vec<OptionalAttributeQuery>,
        merge: Result<Vec<Match>, EvaluationError>,
        fold: Result<Vec<Match>, EvaluationError>,
    }

    fn variable(name: &str) -> serde_json::Value {
        serde_json::json!({ "?": { "name": name } })
    }

    /// The read `(?this the ?is)`.
    fn read_of(the: &str, is: &str) -> serde_json::Value {
        serde_json::json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": variable("this"), "is": variable(is) }
        })
    }

    /// A formula or a constraint of `terms`.
    fn computed_of(name: &str, terms: serde_json::Value) -> serde_json::Value {
        serde_json::json!({ "assert": name, "where": terms })
    }

    /// The rule that concludes `r` of `when` and not of `unless`.
    fn concluding_r(
        when: Vec<serde_json::Value>,
        unless: Vec<serde_json::Value>,
    ) -> anyhow::Result<DeductiveRule> {
        let mut rule = serde_json::json!({
            "deduce": { "with": { "r": { "the": "cell/seen" } } },
            "when": when
        });
        if !unless.is_empty() {
            rule["unless"] = unless.into();
        }
        Ok(serde_json::from_value(rule)?)
    }

    /// Two numbers of a cell, of which either may lack, a zero among them.
    async fn cells() -> anyhow::Result<(TestPeer, Branch)> {
        fixture(|mut tx| {
            for at in 0..FILLER as u128 {
                let of: Entity = format!("id:cell-{at:04}").parse().expect("an entity");
                if at % 7 != 0 {
                    tx = tx.assert(the!("cell/one").of(of.clone()).is(at % 13));
                }
                if at % 5 != 0 {
                    tx = tx.assert(the!("cell/two").of(of).is(at % 11));
                }
            }
            tx
        })
        .await
    }

    /// What is computed of the numbers two reads give is computed of the
    /// rows they merge to, and answers what the fold does: a formula, a chain
    /// of them, a comparison, a coalesce, and each under `unless`, asked for
    /// every number or for one.
    #[dialog_common::test]
    async fn it_merges_reads_beside_what_is_computed_of_them() -> anyhow::Result<()> {
        let (operator, branch) = cells().await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let v = variable;
        let reads = || vec![read_of("cell/one", "a"), read_of("cell/two", "b")];
        let sum = |of: &str, with: serde_json::Value, is: &str| {
            computed_of(
                "math/sum",
                serde_json::json!({ "of": v(of), "with": with, "is": v(is) }),
            )
        };
        let quotient = computed_of(
            "math/quotient",
            serde_json::json!({ "of": v("a"), "by": v("b"), "is": v("r") }),
        );
        let compared =
            |name: &str| computed_of(name, serde_json::json!({ "of": v("a"), "with": v("b") }));
        let coalesce = computed_of(
            "coalesce",
            serde_json::json!({ "source": v("a"), "fallback": v("b"), "is": v("r") }),
        );
        let ten = computed_of(
            "math/sum",
            serde_json::json!({ "of": v("a"), "with": v("b"), "is": 10 }),
        );
        let same =
            |name: &str| computed_of("==", serde_json::json!({ "this": v("r"), "is": v(name) }));
        for (computed, unless) in [
            (vec![sum("a", v("b"), "r")], vec![]),
            (vec![sum("a", v("b"), "c"), sum("c", v("a"), "r")], vec![]),
            (vec![sum("a", 1.into(), "r")], vec![]),
            (vec![quotient], vec![]),
            (vec![compared("<="), same("a")], vec![]),
            (vec![same("b")], vec![compared("<=")]),
            (vec![same("b")], vec![ten.clone()]),
            (vec![ten, same("a")], vec![]),
            (vec![coalesce], vec![]),
        ] {
            let when: Vec<_> = reads().into_iter().chain(computed).collect();
            let rule = concluding_r(when.clone(), unless.clone())?;
            for asked in [None, Some(3u128), Some(400)] {
                let mut row = Match::new();
                let mut scope = Environment::new();
                if let Some(asked) = asked {
                    row.bind(&Term::var("r"), Value::UnsignedInt(asked))?;
                    scope.add("r");
                }
                let plan = rule.plan(&scope);
                let told = |rows: &[Match]| {
                    let mut told = shown(rows, &["this", "a", "b", "r"]);
                    told.sort();
                    told
                };
                if asked.is_none() {
                    assert_eq!(
                        plan.merge_variable().as_deref(),
                        Some("this"),
                        "{when:?} {unless:?}"
                    );
                    assert!(plan.scans_balanced_for(&row, &env).await?, "{when:?}");
                }
                let merge: Vec<Match> = plan
                    .clone()
                    .evaluate(row.clone().seed(), &env)
                    .try_collect()
                    .await?;
                let fold: Vec<Match> = plan.into_fold(row.seed(), &env).try_collect().await?;
                assert_eq!(told(&merge), told(&fold), "{when:?} {unless:?} {asked:?}");
                assert_eq!(
                    merge.is_empty(),
                    asked == Some(400),
                    "{when:?} {unless:?} {asked:?}"
                );
            }
        }
        Ok(())
    }

    /// Reads are not merged where one looks up what a formula makes, nor
    /// where a condition on what one gives says which rows the other is
    /// looked up for. Beside a formula whose outcome nothing asks for they are.
    #[dialog_common::test]
    fn it_folds_a_read_that_needs_what_is_computed_before_it() -> anyhow::Result<()> {
        let v = variable;
        let made = computed_of(
            "math/sum",
            serde_json::json!({ "of": v("a"), "with": 1, "is": v("r") }),
        );
        let asked = computed_of(
            "math/sum",
            serde_json::json!({ "of": v("a"), "with": 1, "is": 5 }),
        );
        // What nothing asks for leaves no row out.
        let unasked = computed_of(
            "math/sum",
            serde_json::json!({ "of": v("a"), "with": 1, "is": { "?": {} } }),
        );
        for (computed, merged) in [(made, None), (asked, None), (unasked, Some("this"))] {
            let rule = concluding_r(
                vec![
                    read_of("cell/one", "a"),
                    computed.clone(),
                    read_of("cell/two", "r"),
                ],
                vec![],
            )?;
            let mut plan = rule.plan(&Environment::new());
            let at = plan
                .steps
                .iter()
                .position(super::is_computed)
                .expect("a computed step");
            let step = plan.steps.remove(at);
            plan.steps.insert(1, step);
            assert_eq!(plan.merge_variable().as_deref(), merged, "{computed}");
        }
        Ok(())
    }

    /// Plan `premises`, check `optionals` optional steps survive planning
    /// and that `rows` take the left merge (merge eligible on `?e`,
    /// balanced, and the `free` check holds since `rows` bind none of the
    /// optional fields' terms), then evaluate `rows` through the chosen path
    /// and through the fold.
    async fn merge_and_fold<'a, Env>(
        premises: Vec<Premise>,
        optionals: usize,
        rows: Vec<Match>,
        env: &'a Env,
    ) -> anyhow::Result<Outcomes>
    where
        Env: crate::Scope<'a>,
    {
        let plan = Planner::from(premises).plan(&Environment::new())?;
        let optional: Vec<OptionalAttributeQuery> = plan
            .steps
            .iter()
            .filter_map(|step| match step {
                Plan::OptionalScan(_, query) => Some((**query).clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            optional.len(),
            optionals,
            "expected {optionals} optional steps to survive planning, got {}",
            optional.len()
        );
        assert_eq!(
            plan.merge_variable().as_deref(),
            Some("e"),
            "expected the conjunction to be left-merge eligible on ?e"
        );
        for row in &rows {
            assert!(
                plan.scans_balanced_for(row, env).await?,
                "expected the scans to be balanced so the left merge is taken"
            );
        }
        let merge = plan
            .clone()
            .evaluate(stream::iter(rows.clone().into_iter().map(Ok)), env)
            .try_collect::<Vec<_>>()
            .await;
        let fold = plan
            .into_fold(stream::iter(rows.into_iter().map(Ok)), env)
            .try_collect::<Vec<_>>()
            .await;
        Ok(Outcomes {
            optional,
            merge,
            fold,
        })
    }

    /// Each row's `names`, `Absent` and unbound told apart, in row order.
    fn shown(rows: &[Match], names: &[&str]) -> Vec<Vec<String>> {
        rows.iter()
            .map(|row| {
                names
                    .iter()
                    .map(|name| match row.get(name) {
                        Some(Binding::Present(value)) => format!("{value:?}"),
                        Some(Binding::Absent) => "Absent".to_string(),
                        None => "unbound".to_string(),
                    })
                    .collect()
            })
            .collect()
    }

    /// [`shown`], then each name's standing and each optional field's
    /// claim, so a difference in citations shows too.
    fn detailed(
        rows: &[Match],
        names: &[&str],
        optional: &[OptionalAttributeQuery],
    ) -> Vec<Vec<String>> {
        shown(rows, names)
            .into_iter()
            .zip(rows)
            .map(|(mut shown, row)| {
                for name in names {
                    shown.push(format!("{:?}", row.standing_of(name)));
                }
                for query in optional {
                    shown.push(format!("{:?}", Application::realize(query, row.clone())));
                }
                shown
            })
            .collect()
    }

    /// The rows of `shown` whose first column is not a filler entity.
    fn named(rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
        rows.into_iter()
            .filter(|row| !row[0].contains("filler"))
            .collect()
    }

    /// Assert the merge path gave exactly the fold's rows, in the fold's
    /// order, with the same standings and claims.
    fn assert_same(outcomes: &Outcomes, names: &[&str]) {
        let fold = match &outcomes.fold {
            Ok(rows) => detailed(rows, names, &outcomes.optional),
            Err(error) => panic!("the fold failed: {error:?}"),
        };
        match &outcomes.merge {
            Ok(rows) => assert_eq!(
                detailed(rows, names, &outcomes.optional),
                fold,
                "expected the left merge to yield the fold's rows"
            ),
            Err(error) => panic!(
                "expected the left merge to yield the fold's {} rows, \
                 got an error instead: {error:?}",
                fold.len()
            ),
        }
    }

    /// Two optional fields share one value variable, `maybe (person/nick
    /// ?e ?x)` and `maybe (person/alias ?e ?x)`, beside a required
    /// `(person/name ?e ?n)`. Alice has a nick and no alias, Bob neither.
    ///
    /// The fold (what `main` evaluates) drops Alice, whose alias probe has
    /// `?x` pinned to her nick and finds no such alias (a mismatch, not
    /// absence), and yields Bob with `?x` Absent. The left merge binds
    /// Alice's `?x` Absent where her nick already bound it Present, and the
    /// whole query fails with `EvaluationError::Assignment`.
    #[dialog_common::test]
    async fn it_left_merges_optional_fields_sharing_a_value_as_the_fold_does() -> anyhow::Result<()>
    {
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let (operator, branch) = fixture(|tx| {
            tx.assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/nick").of(alice.clone()).is("Al".to_string()))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
        })
        .await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let outcomes = merge_and_fold(
            vec![
                required(Term::from(the!("person/name")), "n", "c1"),
                optional(
                    Term::from(the!("person/nick")),
                    "x",
                    "c2",
                    Cardinality::Many,
                )
                .into(),
                optional(
                    Term::from(the!("person/alias")),
                    "x",
                    "c3",
                    Cardinality::Many,
                )
                .into(),
            ],
            2,
            vec![Match::new()],
            &env,
        )
        .await?;

        let names = ["e", "n", "x"];
        let fold = match &outcomes.fold {
            Ok(rows) => named(shown(rows, &names)),
            Err(error) => panic!("the fold failed: {error:?}"),
        };
        assert_eq!(
            fold,
            vec![vec![
                format!("{:?}", Value::Entity(bob.clone())),
                format!("{:?}", Value::String("Bob".into())),
                "Absent".to_string(),
            ]],
            "the fold drops Alice (alias mismatch) and yields Bob with ?x Absent"
        );
        if let Err(error) = &outcomes.merge {
            assert!(
                !matches!(error, EvaluationError::Assignment { .. }),
                "expected the left merge to yield the fold's rows {fold:?}, \
                 got EvaluationError::Assignment instead: {error:?}"
            );
        }
        assert_same(&outcomes, &names);
        Ok(())
    }

    /// Two optional fields that name one variable, for the value, the cause,
    /// the layer or whether the fact was deduced: whichever is read first, the
    /// left merge yields what the fold does, for a person who has neither,
    /// one, the other or both. So it does for a row that holds already whether
    /// the fact was deduced, or that there is none.
    #[dialog_common::test]
    async fn it_left_merges_optional_fields_sharing_a_variable_as_the_fold_does()
    -> anyhow::Result<()> {
        let (operator, branch) = fixture(|mut tx| {
            for (id, nick, alias) in [
                ("id:neither", None, None),
                ("id:nick", Some("Al"), None),
                ("id:alias", None, Some("Al")),
                ("id:both", Some("Al"), Some("Al")),
                ("id:differ", Some("Al"), Some("Ali")),
            ] {
                let of: Entity = id.parse().expect("an entity");
                tx = tx.assert(the!("person/name").of(of.clone()).is(id.to_string()));
                if let Some(nick) = nick {
                    tx = tx.assert(the!("person/nick").of(of.clone()).is(nick.to_string()));
                }
                if let Some(alias) = alias {
                    tx = tx.assert(the!("person/alias").of(of.clone()).is(alias.to_string()));
                }
                if matches!(id, "id:neither" | "id:both") {
                    tx = tx.assert(the!("person/handle").of(of).is("Alf".to_string()));
                }
            }
            tx
        })
        .await?;
        // A handle is a nickname too, by a rule.
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "is": { "the": "person/nick" } } },
            "when": [{
                "assert": { "with": { "is": { "the": "person/handle" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "is": { "?": { "name": "is" } }
                }
            }]
        }))?;
        let mut rules = RuleRegistry::new();
        rules.register(rule.compile()?)?;
        let env = TestEnv::new(&branch, &operator, rules);

        // Which of the four a field shares, by its bit; the others it leaves.
        let field = |the: Relation, own: &str, shares: u8| {
            let shared = |bit: u8, name: &str| (shares & bit != 0).then(|| name.to_string());
            let mut read = OptionalAttributeQuery::new(
                Term::from(the),
                Term::<Entity>::var("e"),
                Term::<Any>::var(shared(1, "x").unwrap_or(own.to_string())),
                shared(2, "cause").map_or(Term::blank(), Term::var),
                Some(Cardinality::Many),
            );
            if let Some(name) = shared(4, "layer") {
                read = read.with_layer(Term::var(name));
            }
            if let Some(name) = shared(8, "deduced") {
                read = read.with_deduced(Term::var(name));
            }
            read
        };
        let names = ["e", "x", "one", "two", "cause", "layer", "deduced"];
        let mut starts = vec![Match::new(); 4];
        starts[1].bind(&Term::var("deduced"), Value::Boolean(false))?;
        starts[2].bind(&Term::var("deduced"), Value::Boolean(true))?;
        starts[3].bind_absent(&Term::var("deduced"))?;
        let mut kept = BTreeSet::new();
        for one in 0..16 {
            for two in 0..16 {
                let nick = || field(the!("person/nick"), "one", one);
                let alias = || field(the!("person/alias"), "two", two);
                // What a row holds of a variable no field names changes nothing.
                let starts = &starts[..if (one | two) & 8 == 0 { 1 } else { 4 }];
                for (sides, start) in [[nick(), alias()], [alias(), nick()]]
                    .into_iter()
                    .flat_map(|sides| starts.iter().map(move |start| (sides.clone(), start)))
                {
                    let mut premises = vec![required(Term::from(the!("person/name")), "n", "c")];
                    premises.extend(sides.map(Premise::from));
                    let outcomes = merge_and_fold(premises, 2, vec![start.clone()], &env).await?;
                    let told = |rows: &Result<Vec<Match>, EvaluationError>| match rows {
                        Ok(rows) => shown(rows, &names),
                        Err(error) => panic!("{one} {two}: {error:?}"),
                    };
                    let (merge, fold) = (told(&outcomes.merge), told(&outcomes.fold));
                    assert_eq!(merge, fold, "{one} {two} from {start:?}");
                    kept.insert(named(fold).len());
                }
            }
        }
        // The five people, one of them with a written nick and a deduced one,
        // also where the read binds the layer; and fewer where a shared
        // variable leaves some out.
        assert!(kept.len() > 2 && kept.last() == Some(&6), "{kept:?}");
        Ok(())
    }

    /// An optional field whose layer is a named variable, `maybe
    /// (person/nick ?e ?k in: ?where)`, beside a required `(person/name ?e
    /// ?n)`. Bob has no nick.
    ///
    /// The fold (what `main` evaluates) binds Bob's `?k`, its cause and
    /// `?where` Absent. The left merge binds only `?k` and the cause
    /// Absent and leaves `?where` unbound.
    /// A row that holds whether the fact of an optional field was deduced has
    /// the field merged, in a read of each relation: read row by row, it
    /// took one of each person, and on a cold replica 20 round trips for 5.
    /// One that holds it missing is read so, as nothing is merged for it.
    #[dialog_common::test]
    async fn it_merges_an_optional_field_for_a_row_that_holds_whether_it_was_deduced()
    -> anyhow::Result<()> {
        let (operator, branch) = fixture(|tx| tx).await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());
        for (held, merges) in [(Some(false), true), (Some(true), true), (None, false)] {
            let mut row = Match::new();
            match held {
                Some(held) => row.bind(&Term::var("deduced"), Value::Boolean(held))?,
                None => row.bind_absent(&Term::var("deduced"))?,
            }
            let nick = OptionalAttributeQuery::new(
                Term::from(the!("person/nick")),
                Term::<Entity>::var("e"),
                Term::<Any>::var("nick"),
                Term::blank(),
                Some(Cardinality::Many),
            )
            .with_deduced(Term::var("deduced"));
            let premises = vec![
                required(Term::from(the!("person/name")), "n", "c"),
                nick.into(),
            ];
            let plan = Planner::from(premises).plan(&Environment::new())?;
            env.reset();
            plan.evaluate(row.seed(), &env)
                .try_collect::<Vec<_>>()
                .await?;
            let selects = env.selects();
            assert_eq!(selects < 10, merges, "{held:?}: {selects} selects");
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_binds_an_absent_fields_layer_absent_under_the_left_merge() -> anyhow::Result<()> {
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let (operator, branch) = fixture(|tx| {
            tx.assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/nick").of(alice.clone()).is("Al".to_string()))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
        })
        .await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let outcomes = merge_and_fold(
            vec![
                required(Term::from(the!("person/name")), "n", "c1"),
                optional(
                    Term::from(the!("person/nick")),
                    "k",
                    "c2",
                    Cardinality::Many,
                )
                .with_layer(Term::var("where"))
                .into(),
            ],
            1,
            vec![Match::new()],
            &env,
        )
        .await?;

        let names = ["e", "n", "k", "where"];
        let bob_row = |rows: &[Match]| -> Vec<String> {
            named(shown(rows, &names))
                .into_iter()
                .find(|row| row[0].contains("id:bob"))
                .expect("a row for Bob")
        };
        let fold = bob_row(outcomes.fold.as_ref().expect("the fold succeeds"));
        assert_eq!(
            fold[3], "Absent",
            "the fold binds Bob's ?where Absent: {fold:?}"
        );
        let merge = bob_row(outcomes.merge.as_ref().expect("the merge succeeds"));
        assert_eq!(
            merge, fold,
            "expected Bob's left-merged row to bind ?where as the fold does (Absent)"
        );
        assert_same(&outcomes, &names);
        Ok(())
    }

    /// A cardinality-many required field gives several left rows per
    /// entity (Alice has two names), and a cardinality-many optional field
    /// several side rows (Alice two nicks, Bob one, Carol none). The left
    /// merge yields the fold's rows, in its order, with its standings and
    /// claims.
    #[dialog_common::test]
    async fn it_left_merges_a_many_valued_required_field_as_the_fold_does() -> anyhow::Result<()> {
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let carol: Entity = "id:carol".parse()?;
        let (operator, branch) = fixture(|tx| {
            tx.assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alicia".to_string()),
            )
            .assert(the!("person/nick").of(alice.clone()).is("Al".to_string()))
            .assert(the!("person/nick").of(alice.clone()).is("Ally".to_string()))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/nick").of(bob.clone()).is("Bobby".to_string()))
            .assert(
                the!("person/name")
                    .of(carol.clone())
                    .is("Carol".to_string()),
            )
        })
        .await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let outcomes = merge_and_fold(
            vec![
                required(Term::from(the!("person/name")), "n", "c1"),
                optional(
                    Term::from(the!("person/nick")),
                    "k",
                    "c2",
                    Cardinality::Many,
                )
                .into(),
            ],
            1,
            vec![Match::new()],
            &env,
        )
        .await?;
        let names = ["e", "n", "k"];
        assert_eq!(
            named(shown(
                outcomes.fold.as_ref().expect("the fold succeeds"),
                &names
            ))
            .len(),
            2 * 2 + 1 + 1,
            "Alice's two names by two nicks, Bob's one, Carol's Absent"
        );
        assert_same(&outcomes, &names);
        Ok(())
    }

    /// A cardinality-one optional field elects one value per entity: Alice
    /// has two nicks, Bob one, Carol none. The left merge elects as the
    /// per-entity probe does.
    #[dialog_common::test]
    async fn it_left_merges_a_cardinality_one_optional_field_as_the_fold_does() -> anyhow::Result<()>
    {
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let carol: Entity = "id:carol".parse()?;
        let (operator, branch) = fixture(|tx| {
            tx.assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/nick").of(alice.clone()).is("Al".to_string()))
            .assert(the!("person/nick").of(alice.clone()).is("Ally".to_string()))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("person/nick").of(bob.clone()).is("Bobby".to_string()))
            .assert(
                the!("person/name")
                    .of(carol.clone())
                    .is("Carol".to_string()),
            )
        })
        .await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let outcomes = merge_and_fold(
            vec![
                required(Term::from(the!("person/name")), "n", "c1"),
                optional(Term::from(the!("person/nick")), "k", "c2", Cardinality::One).into(),
            ],
            1,
            vec![Match::new()],
            &env,
        )
        .await?;
        let names = ["e", "n", "k"];
        assert_eq!(
            named(shown(
                outcomes.fold.as_ref().expect("the fold succeeds"),
                &names
            ))
            .len(),
            3,
            "one row per entity"
        );
        assert_same(&outcomes, &names);
        Ok(())
    }

    /// An incoming selection of several rows, binding a variable no premise
    /// reads, runs the left merge once per row; every row yields what the
    /// fold yields for it, in order.
    #[dialog_common::test]
    async fn it_left_merges_each_incoming_row_as_the_fold_does() -> anyhow::Result<()> {
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let (operator, branch) = fixture(|tx| {
            tx.assert(
                the!("person/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(the!("person/nick").of(alice.clone()).is("Al".to_string()))
            .assert(the!("person/name").of(bob.clone()).is("Bob".to_string()))
        })
        .await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let tagged = |tag: i64| -> anyhow::Result<Match> {
            let mut row = Match::new();
            row.bind(&Term::<Any>::var("tag"), Value::SignedInt(tag.into()))?;
            Ok(row)
        };
        let outcomes = merge_and_fold(
            vec![
                required(Term::from(the!("person/name")), "n", "c1"),
                optional(
                    Term::from(the!("person/nick")),
                    "k",
                    "c2",
                    Cardinality::Many,
                )
                .into(),
            ],
            1,
            vec![tagged(1)?, tagged(2)?, tagged(1)?],
            &env,
        )
        .await?;
        let names = ["e", "tag", "n", "k"];
        assert_eq!(
            outcomes.fold.as_ref().expect("the fold succeeds").len(),
            3 * (FILLER + 2),
            "every entity once per incoming row"
        );
        assert_same(&outcomes, &names);
        Ok(())
    }

    /// A step that puts a list together of what the reads find, or binds a
    /// constant, keeps none of them waiting: the conjunction merges, and gives
    /// the rows the fold does. That is so where the incoming row already binds
    /// the list, which is then taken apart, and where it binds another constant,
    /// which nothing matches.
    #[dialog_common::test]
    async fn it_merges_beside_a_value_put_together_as_the_fold_does() -> anyhow::Result<()> {
        let alice: Entity = "id:alice".parse()?;
        let (operator, branch) = fixture(|tx| {
            let mut tx = tx
                .assert(the!("person/name").of(alice.clone()).is("Al".to_string()))
                .assert(
                    the!("person/name")
                        .of(alice.clone())
                        .is("Alice".to_string()),
                )
                .assert(the!("person/role").of(alice.clone()).is("lead".to_string()));
            for i in 0..FILLER {
                let entity: Entity = format!("id:other-{i:04}").parse().expect("an entity");
                tx = tx.assert(the!("person/role").of(entity).is(format!("role-{i}")));
            }
            tx
        })
        .await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let var = Term::<Any>::var;
        let equal = |this: &str, is: Pattern| {
            Premise::from(Constraint::Equality(Equality {
                this: Pattern::Term(Term::var(this)),
                is,
            }))
        };
        let text = |text: &str| Value::String(text.to_string());
        let premises = || {
            vec![
                equal("kind", Pattern::Term(Term::Constant(text("person")))),
                required(Term::from(the!("person/name")), "n", "c1"),
                equal("row", Pattern::list([var("n"), var("r")])),
                required(Term::from(the!("person/role")), "r", "c2"),
            ]
        };
        let names = ["e", "n", "r", "row", "kind"];
        let whole = merge_and_fold(premises(), 0, vec![Match::new()], &env).await?;
        let found = whole.fold.as_ref().expect("the fold succeeds").clone();
        assert_eq!(found.len(), 2, "Alice alone has both, and two names");
        assert_same(&whole, &names);

        let row = found[1].value_of("row").expect("a list").clone();
        for (name, value, rows) in [
            ("row", row, 1),
            ("row", text("no list"), 0),
            ("kind", text("person"), 2),
            ("kind", text("place"), 0),
        ] {
            let mut given = Match::new();
            given.bind(&var(name), value)?;
            let outcomes = merge_and_fold(premises(), 0, vec![given], &env).await?;
            let fold = outcomes.fold.as_ref().expect("the fold succeeds");
            assert_eq!(fold.len(), rows, "where ?{name} is given");
            assert_same(&outcomes, &names);
        }
        Ok(())
    }

    /// A condition that is known of the incoming row before anything is read
    /// does not keep the reads apart, as it says nothing of how many rows they
    /// leave. A row that does not meet it is no match. Behind a read it says
    /// which rows are left, and the loop looks those up.
    #[dialog_common::test]
    async fn it_merges_behind_a_condition_on_the_incoming_row() -> anyhow::Result<()> {
        let alice: Entity = "id:alice".parse()?;
        let (operator, branch) = fixture(|tx| {
            tx.assert(the!("person/name").of(alice.clone()).is("Al".to_string()))
                .assert(the!("person/role").of(alice.clone()).is("lead".to_string()))
        })
        .await?;
        let env = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let var = Term::<Any>::var;
        let text = |text: &str| Value::String(text.to_string());
        let mut scope = Environment::new();
        scope.add("kind");
        let plan = Planner::from(vec![
            required(Term::from(the!("person/name")), "n", "c1"),
            required(Term::from(the!("person/role")), "r", "c2"),
            Premise::from(Constraint::Equality(Equality {
                this: Pattern::Term(var("kind")),
                is: Pattern::Term(Term::Constant(text("person"))),
            })),
        ])
        .plan(&scope)?;
        assert_eq!(plan.screens(), 1, "asked before anything is read");
        assert_eq!(plan.merge_variable().as_deref(), Some("e"));
        for (kind, rows) in [("person", 1), ("place", 0)] {
            let mut given = Match::new();
            given.bind(&var("kind"), text(kind))?;
            assert!(plan.scans_balanced_for(&given, &env).await?);
            let merged = plan.clone().evaluate(given.clone().seed(), &env);
            let merged: Vec<Match> = merged.try_collect().await?;
            let fold: Vec<Match> = plan
                .clone()
                .into_fold(given.seed(), &env)
                .try_collect()
                .await?;
            assert_eq!(merged.len(), rows, "where ?kind is a {kind}");
            let names = ["e", "n", "r", "kind"];
            assert_eq!(shown(&merged, &names), shown(&fold, &names));
        }

        let mut behind = plan;
        let condition = behind.steps.remove(0);
        behind.steps.insert(1, condition);
        assert_eq!(behind.merge_variable(), None);
        Ok(())
    }

    /// A read that names the variable a step binds waits for it, and is no
    /// input of a merge.
    #[dialog_common::test]
    fn it_folds_where_a_read_names_the_value_put_together() -> anyhow::Result<()> {
        let plan = |made: &str| {
            Planner::from(vec![
                required(Term::from(the!("person/name")), "n", "c1"),
                required(Term::from(the!("person/role")), "r", "c2"),
                Premise::from(Constraint::Equality(Equality {
                    this: Pattern::Term(Term::var(made)),
                    is: Pattern::Term(Term::Constant(Value::String("lead".into()))),
                })),
            ])
            .plan(&Environment::new())
        };
        assert_eq!(plan("kind")?.merge_variable().as_deref(), Some("e"));
        assert_eq!(plan("r")?.merge_variable(), None);
        Ok(())
    }
}
