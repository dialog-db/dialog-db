use super::fit::Check;
use crate::attribute::Cardinality;
use crate::attribute::query::{AttributeQuery, DynamicAttributeQuery};
use crate::concept::descriptor::ConceptFieldDescriptor;
use crate::concept::query::nesting::Descent;
use crate::concept::query::{ConceptNarrowing, ConceptQuery};
use crate::constraint::{Constraint, Equality};
use crate::corpus::{Type as ValueType, Value};
use crate::error::EvaluationError;
use crate::formula::cell::Cell;
use crate::formula::number::Numeric;
use crate::formula::query::FormulaQuery;
use crate::matching::reads_several;
use crate::negation::Negation;
use crate::optional::OptionalAttributeQuery;
use crate::pattern::{self, Made, Pattern};
use crate::planner::Planner;
use crate::proposition::Proposition;
use crate::recall::Recall;
use crate::resolver::ResolverQuery;
use crate::rule::statement::{Reach, direct_reach};
use crate::rule::types::TypeEnv;
use crate::schema::Requirement;
use crate::selection::Match;
use crate::selection::Selection;
use crate::source::DerivesRelation;
use crate::try_stream;
use crate::type_system::Type as Kind;
use crate::type_system::{Among, Primitive};
use crate::types::Any;
use crate::unmade::{Maker, ValueLimit};
use crate::{ConceptDescriptor, Environment, Parameters, Premise, Term};
use auto_enums::auto_enum;
use core::future::poll_fn;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::Poll;
use dialog_capability::Provider;
use dialog_common::ConditionalSend;
use dialog_corpus::{AtHand, EachAtHand, Selector};
use futures::channel::oneshot;
#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;
use futures_util::future::{Either, select};
use futures_util::stream::{self, FuturesUnordered};
use futures_util::{StreamExt, TryFutureExt, TryStreamExt};
use std::collections::BTreeSet;
use std::collections::{HashMap, HashSet};
use std::mem;
use std::sync::Arc;

/// Planning metadata shared by every [`Plan`] variant.
///
/// Carries what the planner needs to schedule and re-plan a step, kept
/// alongside the lowered execution payload in each variant. The
/// syntactic premise is *not* stored: it is reconstructed on demand
/// from the variant payload via [`Plan::as_premise`], since the
/// payload is the lowered (and already type-narrowed) form of the same
/// query.
#[derive(Debug, Clone, PartialEq)]
pub struct Header {
    /// Estimated execution cost.
    pub cost: usize,
    /// Variables that this step will bind upon execution.
    pub binds: Environment,
    /// Variables already bound in the environment when this step runs.
    pub env: Environment,
    /// The ranges the comparisons among the premises of the same rule give
    /// its reads ([`Ranges`]), shared by every step of the rule. `None` when
    /// the rule compares nothing that gives a range, which is most rules.
    pub ranges: Option<Arc<Ranges>>,
    /// Of a concept read, any caller-narrowed undeclared fields and whether a
    /// declared field's caller variable carries a different kind. Computed
    /// once when the plan step is built; `None` in the common case so
    /// evaluation pays only a pointer check.
    pub narrowing: Option<Arc<ConceptNarrowing>>,
    /// Of a step that makes a value ([`Plan::makes`]), whose premise it is,
    /// to say so where the value is past a limit. `None` until the plan is
    /// said to be somebody's ([`Conjunction::made_by`]).
    ///
    /// [`Conjunction::made_by`]: super::Conjunction::made_by
    pub maker: Option<Maker>,
}

/// The ranges a rule's comparisons give the reads among its premises. One
/// value behind one pointer in each step's [`Header`], so a step of a rule
/// that compares nothing carries a single empty pointer.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Ranges {
    /// Variables that a comparison with a constant filters. A concept can
    /// narrow its scans by the interval of such a variable, since the
    /// comparison keeps the answer exact. `None` when no comparison of the
    /// rule proved one.
    pub proved: Option<Environment>,
    /// The comparisons of two variables, each read from the side of either
    /// variable ([`RelativeBound`]). A read of a keyed collection whose key
    /// one of them compares with a variable bound by an earlier step takes
    /// its key range from each incoming row: a concept read by its key
    /// operand, an attribute read of a collection's entries by its
    /// attribute variable, over which the bound is restated. `None` when
    /// the rule compares no two variables.
    pub relative: Option<Arc<[RelativeBound]>>,
}

impl Ranges {
    /// The ranges of `proved` and `relative`, or `None` when neither holds
    /// any.
    pub fn of(
        proved: Option<Environment>,
        relative: Option<Arc<[RelativeBound]>>,
    ) -> Option<Arc<Self>> {
        (proved.is_some() || relative.is_some()).then(|| Arc::new(Ranges { proved, relative }))
    }

    /// The comparisons of two variables, if any.
    pub fn relative(ranges: Option<&Self>) -> Option<&Arc<[RelativeBound]>> {
        ranges.and_then(|ranges| ranges.relative.as_ref())
    }
}

/// A comparison of two variables, read as a bound of one of them: `key`
/// is at least (`lower`) or at most the value of `other`, inclusive or
/// not. A rule's comparison `(< ?k ?hi)` gives two: `?k` is below `?hi`,
/// and `?hi` is above `?k`.
///
/// A constant comparison proves a range at plan time (`Header::proved`).
/// This one gives a range only at evaluation, from the value an earlier
/// step bound `other` to, which is how a window whose bounds are facts
/// narrows the scan of its list.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RelativeBound {
    /// The variable the comparison bounds.
    pub key: String,
    /// The variable whose value bounds it.
    pub other: String,
    /// Whether `other` is a lower bound of `key`, else an upper one.
    pub lower: bool,
    /// Whether `key` may equal `other`.
    pub inclusive: bool,
}

/// A finalized, ready-to-execute query step produced by the planner.
///
/// A `Plan` is one ordered step the planner emits for a feasible
/// premise. It is both the compiled operator (the variant selects the
/// kind of work and owns the lowered query) and the carrier of planning
/// metadata (via [`Header`]). Lowering from the syntactic AST happens
/// once, in [`Planner::plan`](crate::Planner); `evaluate` then
/// dispatches on the variant rather than walking the AST.
///
/// Leaf variants wrap the concrete query types that own the actual
/// stream logic; [`Negate`](Plan::Negate) wraps a nested `Plan` so
/// negation filters against the lowered inner step.
#[derive(Debug, Clone, PartialEq)]
// The `Formula` variant inherits `FormulaQuery`'s width (see its allow
// note); plans are transient per-query values, not bulk storage.
#[allow(clippy::large_enum_variant)]
pub enum Plan {
    /// Positive attribute lookup: an EAV/AEV/VAE scan with
    /// cardinality-aware winner selection folded into the wrapped
    /// query.
    Scan(Header, Box<DynamicAttributeQuery>),
    /// Left-join over a scalar attribute lookup: per input row (entity
    /// bound by construction), Present facts extend the row and a miss
    /// yields one row with the value slot bound Absent. The
    /// semantic-layer realization of an optional concept field.
    OptionalScan(Header, Box<OptionalAttributeQuery>),
    /// Pure computation that derives bindings without touching the
    /// fact store.
    Formula(Header, FormulaQuery),
    /// Variable constraint (equality, coalesce) that filters or infers
    /// bindings.
    Constraint(Header, Constraint),
    /// Concept realization. Lowering stops at the concept boundary:
    /// the wrapped [`ConceptQuery`] owns its own planning and
    /// evaluation of the underlying rule bodies.
    Concept(Header, ConceptQuery),
    /// Resolver application: per input row, perform the resolver's
    /// idempotent effect through the environment and project rows.
    /// Boxed, as in [`Proposition::Resolver`].
    Resolver(Header, Box<ResolverQuery>),
    /// Negation as a filter: a match passes only if evaluating the
    /// inner plan against it produces no rows.
    Negate(Header, Box<Plan>),
    /// A rule head evaluated by recalling its source rule's body: the
    /// body runs once per query and binding of `this`, and every head
    /// of the rule projects its attribute out of the remembered rows.
    Recall(Header, Recall),
}

impl Plan {
    /// Returns the planning metadata header for this step.
    pub fn header(&self) -> &Header {
        match self {
            Plan::Scan(header, _) => header,
            Plan::OptionalScan(header, _) => header,
            Plan::Formula(header, _) => header,
            Plan::Constraint(header, _) => header,
            Plan::Concept(header, _) => header,
            Plan::Resolver(header, _) => header,
            Plan::Negate(header, _) => header,
            Plan::Recall(header, _) => header,
        }
    }

    /// Reconstruct the syntactic premise this step was lowered from.
    ///
    /// A [`Recall`](Plan::Recall) step was never lowered from a premise;
    /// it reconstructs as a read of the attribute concept it derives,
    /// which is what the step contributes rows to.
    ///
    /// The payload is the lowered, already type-narrowed form of the
    /// query, so this is a faithful inverse of [`lower`](Plan::lower).
    /// Consumers that analyze a step (rule analyzer, type inference,
    /// descriptor construction) go through this rather than a stored
    /// AST copy.
    pub fn as_premise(&self) -> Premise {
        match self {
            Plan::Scan(_, query) => Premise::Assert(Proposition::Attribute(query.clone())),
            Plan::OptionalScan(_, query) => {
                Premise::Assert(Proposition::OptionalAttribute(query.clone()))
            }
            Plan::Concept(_, query) => Premise::Assert(Proposition::Concept(query.clone())),
            Plan::Formula(_, query) => Premise::Assert(Proposition::Formula(query.clone())),
            Plan::Constraint(_, constraint) => {
                Premise::Assert(Proposition::Constraint(constraint.clone()))
            }
            Plan::Resolver(_, query) => Premise::Assert(Proposition::Resolver(query.clone())),
            Plan::Negate(_, inner) => match inner.as_premise() {
                Premise::Assert(proposition) => Premise::Unless(Negation(proposition)),
                // The inner plan is always lowered from a positive
                // proposition, so its reconstruction is never itself a
                // negation.
                Premise::Unless(negation) => Premise::Unless(negation),
            },
            Plan::Recall(_, recall) => Premise::Assert(Proposition::Concept(recall.premise())),
        }
    }

    /// Returns the estimated execution cost.
    pub fn cost(&self) -> usize {
        self.header().cost
    }

    /// Returns the set of variables this step will bind.
    pub fn binds(&self) -> &Environment {
        &self.header().binds
    }

    /// Returns the environment of already-bound variables for this step.
    pub fn env(&self) -> &Environment {
        &self.header().env
    }

    /// Lower a syntactic premise into the matching compiled `Plan`
    /// variant, attaching the planning metadata `header`.
    pub(crate) fn lower(premise: Premise, header: Header) -> Self {
        match premise {
            Premise::Assert(proposition) => Self::lower_proposition(proposition, header),
            Premise::Unless(Negation(proposition)) => {
                // Lower the inner proposition under the same metadata so
                // the negation filters against a compiled inner plan.
                let inner = Self::lower_proposition(proposition, header.clone());
                Plan::Negate(header, Box::new(inner))
            }
        }
    }

    fn lower_proposition(proposition: Proposition, header: Header) -> Self {
        match proposition {
            Proposition::Attribute(query) => Plan::Scan(header, query),
            Proposition::OptionalAttribute(query) => Plan::OptionalScan(header, query),
            Proposition::Concept(query) => Plan::Concept(header, query),
            Proposition::Formula(query) => Plan::Formula(header, query),
            Proposition::Constraint(constraint) => Plan::Constraint(header, constraint),
            Proposition::Resolver(query) => Plan::Resolver(header, query),
            // A planner lowers a positive shaped premise before it plans
            // (`Planner::new`), and a rule or a query holding a negated
            // one is refused where it is made (`compile_rule_as`,
            // `PremiseQuery::new`): no plan is made of one.
            Proposition::Shaped(shaped) => {
                unreachable!("a shaped premise is lowered before it is planned: {shaped}")
            }
        }
    }

    /// Evaluate this plan with the given selection and environment.
    ///
    /// Each variant delegates to its own evaluator, which yields a
    /// stream of matches. They are different concrete stream types,
    /// so `#[auto_enum]` generates an enum that unifies them into one
    /// statically-dispatched `Stream` (no boxing); the blanket impl
    /// makes it `Selection`.
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate_within(selection, env, Descent::default())
    }

    /// [`evaluate`](Self::evaluate), the reads this step makes polled on
    /// `descent`: that of the read whose body the step is a premise of
    /// (see [`nesting`](crate::concept::query::nesting)).
    #[auto_enum(futures03::Stream)]
    pub(crate) fn evaluate_within<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let made = self.made();
        match self {
            Plan::Scan(header, query) => scan(*query, header, selection, env, descent),
            Plan::OptionalScan(_, query) => query.evaluate_within(env, selection, descent),
            Plan::Concept(header, query) => {
                query.evaluate_proved(selection, env, header.ranges, header.narrowing, descent)
            }
            Plan::Formula(header, query) => {
                let told = telling(header.maker, made, env);
                query.evaluate_telling(selection, env, told)
            }
            Plan::Constraint(header, constraint) => {
                constraint.evaluate_telling(selection, telling(header.maker, made, env))
            }
            Plan::Resolver(_, query) => query.evaluate(env, selection),
            Plan::Negate(_, inner) => negate(*inner, selection, env, descent),
            Plan::Recall(_, recall) => recall.evaluate_within(selection, env, descent),
        }
    }

    /// The checks of every variable of this step that stands in a slot
    /// taking values of one type (see [`slots`](crate::proposition::slots)).
    fn slot_checks(&self) -> Vec<Check> {
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) =
            self.as_premise();
        proposition.slots().iter().filter_map(Check::of).collect()
    }

    /// Whether this step makes a text or a composite of what it reads. A
    /// negated one does not: a row it leaves out for want of the value is one
    /// the negation keeps.
    pub(super) fn makes(&self) -> bool {
        match self {
            Plan::Formula(_, query) => query.makes_text(),
            Plan::Constraint(_, Constraint::Equality(equality)) => {
                let shaped = |side: &Pattern| !matches!(side, Pattern::Term(_));
                shaped(&equality.this) || shaped(&equality.is)
            }
            _ => false,
        }
    }

    /// Hold this step as one `maker` makes.
    pub(super) fn hold(&mut self, maker: Maker) {
        if let Plan::Formula(header, _) | Plan::Constraint(header, _) = self {
            header.maker = Some(maker);
        }
    }

    /// The premise of a step that makes a value and says so. The inner step
    /// of a negation has no maker, and says nothing.
    fn made(&self) -> Option<Premise> {
        (self.makes() && self.header().maker.is_some()).then(|| self.as_premise())
    }

    /// Whether this step can answer one binding with several rows: once for
    /// each value, entity or key a blank of its meets, or for each layer where
    /// `unread` names the variable of it. Each such step multiplies the rows
    /// of the others.
    pub(crate) fn repeats(&self, unread: &[String]) -> bool {
        let layered =
            |layer: Option<&str>| layer.is_some_and(|name| unread.iter().any(|it| it == name));
        // Several entities and several keys can hold one value, however many
        // values each of them holds.
        let blank = |query: &DynamicAttributeQuery| {
            query.of().is_blank()
                || query.the().is_blank()
                || (query.cardinality() == Cardinality::Many && query.is().is_blank())
                || layered(query.layer().name())
        };
        match self {
            Plan::Scan(_, query) => blank(query),
            Plan::OptionalScan(_, query) => blank(query.query()),
            // A rule can conclude several rows of one entity, whatever
            // the concept's fields say of themselves.
            Plan::Concept(_, query) => {
                let blank = |name: &str| query.terms.get(name).is_none_or(Term::is_blank);
                // A layer that a field names is one of the concept's slots,
                // and one left blank is read in each layer, as by a variable
                // nothing reads.
                let layered = |field: &ConceptFieldDescriptor| {
                    let slot = field.descriptor().layer().and_then(Term::name);
                    slot.is_some_and(|slot| {
                        blank(slot) || layered(query.terms.get(slot).and_then(Term::name))
                    })
                };
                blank("this")
                    || (query.predicate.with().iter())
                        .any(|(name, field)| blank(name) || layered(field))
            }
            _ => false,
        }
    }

    /// Whether this step reads facts that may reach a rule: a formula, a
    /// constraint, a resolver, and a written-only scan read none.
    pub(crate) fn reads(&self) -> bool {
        match self {
            Plan::Formula(..) | Plan::Constraint(..) | Plan::Resolver(..) => false,
            Plan::Scan(_, query) => !query.written_only(),
            Plan::OptionalScan(_, query) => !query.query().written_only(),
            _ => true,
        }
    }
}

impl Plan {
    /// Evaluate this plan into a boxed stream sized to its own variant.
    ///
    /// [`evaluate`](Self::evaluate) returns one enum spanning every
    /// variant, as large as the largest of them. A nested-loop fold
    /// boxes every step, so boxing that enum allocated and copied the
    /// largest variant's state for each step, a single attribute scan
    /// included. Boxing per arm sizes each allocation to what the step
    /// actually runs.
    pub fn evaluate_boxed<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate_boxed_within(selection, env, Descent::default())
    }

    /// [`evaluate_boxed`](Self::evaluate_boxed), the reads this step
    /// makes polled on `descent`: that of the read whose body the step
    /// is a premise of.
    pub(crate) fn evaluate_boxed_within<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> Pin<Box<dyn Selection + 'a>>
    where
        Env: crate::Scope<'a>,
    {
        let made = self.made();
        match self {
            // A scan boxes its own stream; boxing it again would only add
            // an allocation.
            Plan::Scan(header, query) => scan(*query, header, selection, env, descent),
            Plan::OptionalScan(_, query) => {
                Box::pin(query.evaluate_within(env, selection, descent))
            }
            Plan::Concept(header, query) => Box::pin(query.evaluate_proved(
                selection,
                env,
                header.ranges,
                header.narrowing,
                descent,
            )),
            Plan::Formula(header, query) => {
                let told = telling(header.maker, made, env);
                Box::pin(query.evaluate_telling(selection, env, told))
            }
            Plan::Constraint(header, constraint) => {
                let told = telling(header.maker, made, env);
                Box::pin(constraint.evaluate_telling(selection, told))
            }
            Plan::Resolver(_, query) => Box::pin(query.evaluate(env, selection)),
            Plan::Negate(_, inner) => Box::pin(negate(*inner, selection, env, descent)),
            Plan::Recall(_, recall) => Box::pin(recall.evaluate_within(selection, env, descent)),
        }
    }
}

/// What tells `env` of each row `premise`, one `maker` holds, leaves out:
/// nothing where there is none.
fn telling<'a, Env: crate::Scope<'a>>(
    maker: Option<Maker>,
    premise: Option<Premise>,
    env: &'a Env,
) -> impl Fn(ValueLimit, &Match) + dialog_common::ConditionalSend + 'a {
    move |limit, row| {
        if let (Some(maker), Some(premise)) = (&maker, &premise) {
            env.leave_out_row(maker, premise.clone(), limit, row);
        }
    }
}

/// The rows of an attribute scan, the step `header` heads. A scan of the
/// entries of a keyed collection whose key a comparison of the rule bounds
/// by a variable an earlier step binds ([`Header::relative`]) reads each
/// row by the key range that row binds
/// ([`DynamicAttributeQuery::evaluate_each_row`]); every other scan reads
/// as it is.
fn scan<'a, Env, M: Selection + 'a>(
    query: DynamicAttributeQuery,
    header: Header,
    selection: M,
    env: &'a Env,
    descent: Descent<'a>,
) -> Pin<Box<dyn Selection + 'a>>
where
    Env: crate::Scope<'a>,
{
    match Ranges::relative(header.ranges.as_deref()) {
        Some(relative) if query.takes_relative_bound(&header.env, relative) => {
            query.evaluate_each_row(env, selection, relative.clone(), descent)
        }
        _ => query.evaluate_within(env, selection, descent),
    }
}

/// Filter a selection by a negated plan: keep each incoming match only
/// when evaluating `inner` against it yields no rows.
/// Candidates from which on a negation reads the negated relation once
/// and joins, instead of probing it per candidate.
const BULK_NEGATION: usize = 16;

/// Rows of the negated relation a bulk read may take per candidate
/// before it is abandoned for probing: past this the relation is large
/// beside the candidates and probing them is the cheaper join.
const BULK_NEGATION_READ_FACTOR: usize = 16;

/// Rows a bulk read of one relation of a negated concept may take per
/// candidate while the candidates are already probed: what it reads for
/// nothing at most, where the probes finish first.
const BULK_NEGATION_READ_BESIDE: usize = 128;

fn negate<'a, Env, M: Selection + 'a>(
    inner: Plan,
    selection: M,
    env: &'a Env,
    descent: Descent<'a>,
) -> impl Selection + 'a
where
    Env: crate::Scope<'a>,
{
    // An anti-join. The candidates are buffered, then either the
    // negated relation is read once, given the candidates' layers alone,
    // and the candidates are hashed against it on the variables they bind
    // (many candidates, a relation not much larger), or every candidate is
    // evaluated through the inner plan at once, each on its own behalf,
    // and those no result came back for pass. Evaluating the inner plan
    // once per candidate instead set the pipeline up, rules and all,
    // for every row. Buffering holds every candidate in memory at once,
    // the price of asking the negated relation about all of them in one
    // pass.
    try_stream! {
        let mut candidates: Vec<Match> = Vec::new();
        let mut selection = Box::pin(selection);
        while let Some(candidate) = selection.try_next().await? {
            descent.hold(&candidate).await;
            candidates.push(candidate);
        }
        if candidates.is_empty() {
            return;
        }
        // A concept of several relations holds of a candidate where each of
        // them does, and none waits for another: each is negated by itself,
        // all of them at once, and a candidate passes that passes any.
        // Reading the concept instead reads its rules first and then one
        // relation after another, a round trip more for each.
        //
        // That is for the `unless` of a query itself. One in a rule is read
        // as any concept, which stops where a relation leaves nothing: asked
        // in full at once, each premise of a rule would always ask for the
        // next rule of a chain, and the work multiply with each. A join of
        // such rules took more round trips so, too.
        let split = match descent.splits() {
            true => relations(&inner, &candidates),
            false => None,
        };
        if let Some(relations) = split {
            // Apart and boxed: a negation nests as deep as rules do, and
            // each level's frame holds what is written here.
            let passing = Box::pin(negate_apart(&inner, relations, candidates, env, descent)).await?;
            for candidate in passing {
                yield candidate;
            }
            return;
        }
        // On the heap: a chain of rules nests this stream once a rule, and
        // the state of the question would be on the stack of each.
        let bulk = if candidates.len() >= BULK_NEGATION
            && !Box::pin(only_probes_at_hand(&inner, &candidates, env)).await?
        {
            Box::pin(negate_in_bulk(&inner, &candidates, env, &descent, None)).await?
        } else {
            None
        };
        if let Some(passing) = bulk {
            for candidate in passing {
                yield candidate;
            }
            return;
        }

        for candidate in Box::pin(negate_each(inner, candidates, env, descent)).await? {
            yield candidate;
        }
    }
}

/// A relation of a negated concept being asked, or after them all the concept
/// itself: which it is, and the candidates that pass its negation, or `None`
/// for a concept too large to read whole.
#[cfg(not(target_arch = "wasm32"))]
type Asked<'a> = BoxFuture<'a, Result<(usize, Option<Vec<Match>>), EvaluationError>>;
#[cfg(target_arch = "wasm32")]
type Asked<'a> = LocalBoxFuture<'a, Result<(usize, Option<Vec<Match>>), EvaluationError>>;

/// The relation `at` being asked, noting in `at_work` each time it is
/// polled.
fn asking<'a>(
    at: usize,
    passing: impl Future<Output = Result<Option<Vec<Match>>, EvaluationError>> + ConditionalSend + 'a,
    at_work: &'a AtomicBool,
) -> Asked<'a> {
    let mut passing = Box::pin(passing);
    Box::pin(poll_fn(move |cx| {
        at_work.store(true, Ordering::Relaxed);
        passing.as_mut().poll(cx).map_ok(|passing| (at, passing))
    }))
}

/// The candidates that pass the negation of `inner`, which are those that
/// pass the negation of any of `relations`: all of them are asked at once.
///
/// Once all of them wait for the storage, `inner` is read whole beside them,
/// as a negation of one relation is, and whichever ends first answers. Its
/// relations are joined there, and the rows of one ask ahead for those of the
/// next, which on a stack may take a round trip less than reading each.
async fn negate_apart<'a, Env>(
    inner: &Plan,
    relations: Vec<Plan>,
    candidates: Vec<Match>,
    env: &'a Env,
    descent: Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let candidates: Vec<Arc<Match>> = candidates
        .into_iter()
        .map(|mut candidate| {
            candidate.share();
            Arc::new(candidate)
        })
        .collect();
    let mut passed: HashSet<usize> = HashSet::new();
    let address = |candidate: &Arc<Match>| Arc::as_ptr(candidate) as usize;
    let seeds = |of: &[Arc<Match>]| -> Vec<Match> {
        of.iter()
            .map(|candidate| (**candidate).clone().within(candidate.clone()))
            .collect()
    };
    // The candidates every relation that has answered holds of. Each
    // relation is asked about all of them at once, and those still
    // out once more about the few that are left, whichever ends
    // first: a relation that holds of few saves the others the rest.
    // Asked again only where all still out wait for the storage: one that
    // has what it needs at hand answers as it is, and reads nothing twice.
    let descent = descent.unsplit();
    let at_work = AtomicBool::new(false);
    let mut open: Vec<Arc<Match>> = candidates.clone();
    let mut waiting: Vec<bool> = vec![true; relations.len()];
    let mut asked: FuturesUnordered<Asked<'_>> = FuturesUnordered::new();
    for (at, relation) in relations.iter().enumerate() {
        let passing = negate_beside(relation.clone(), seeds(&open), env, descent.clone());
        asked.push(asking(at, passing.map_ok(Some), &at_work));
    }
    // Whether fewer are left than those still out were asked about, and
    // whether the concept is not read beside them yet.
    let mut fewer = false;
    let mut alone = candidates.len() >= BULK_NEGATION;
    loop {
        let answer = poll_fn(|cx| {
            match asked.poll_next_unpin(cx) {
                Poll::Ready(answer) => Poll::Ready(Some(answer)),
                // One was polled since the last turn given up, so it may go on
                // in the next one, as a read handed to the driver of its
                // descent does. Where none was, all wait for the storage.
                Poll::Pending if (fewer || alone) && at_work.swap(false, Ordering::Relaxed) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                Poll::Pending if fewer || alone => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        })
        .await;
        let Some(answer) = answer else {
            if mem::take(&mut alone) {
                let (all, descent) = (seeds(&candidates), descent.clone());
                let whole = async move { negate_in_bulk(inner, &all, env, &descent, None).await };
                asked.push(asking(relations.len(), whole, &at_work));
            }
            if !mem::take(&mut fewer) {
                continue;
            }
            for (at, relation) in relations.iter().enumerate().filter(|(at, _)| waiting[*at]) {
                let passing = negate_each(relation.clone(), seeds(&open), env, descent.clone());
                asked.push(asking(at, passing.map_ok(Some), &at_work));
            }
            continue;
        };
        let Some((at, passing)) = answer.transpose()? else {
            break;
        };
        let Some(passing) = passing else {
            continue;
        };
        let whole = at == relations.len();
        if !whole && !mem::take(&mut waiting[at]) {
            continue;
        }
        for mut candidate in passing {
            if let Some(caller) = candidate.take_caller() {
                passed.insert(address(&caller));
            }
        }
        let before = open.len();
        open.retain(|candidate| !passed.contains(&address(candidate)));
        if whole || open.is_empty() || !waiting.contains(&true) {
            break;
        }
        fewer |= open.len() < before;
    }
    drop(asked);
    Ok(candidates
        .into_iter()
        .filter(|candidate| passed.contains(&address(candidate)))
        .map(|candidate| Arc::try_unwrap(candidate).unwrap_or_else(|shared| (*shared).clone()))
        .collect())
}

/// The candidates that pass `inner`'s negation, each asked on its own
/// behalf, all of them at once.
async fn negate_each<'a, Env>(
    inner: Plan,
    candidates: Vec<Match>,
    env: &'a Env,
    descent: Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    // A negated premise gives its variables no type, so a candidate
    // may hold a number where the premise reads by an entity. Reading
    // by it would fail. It names nothing, so nothing matches it: the
    // candidate passes without being read. (The bulk read binds layers
    // alone, so it reads by no other value of a candidate.)
    let checks = inner.slot_checks();
    let mut callers = Vec::with_capacity(candidates.len());
    let mut seeds = Vec::with_capacity(candidates.len());
    for mut candidate in candidates {
        candidate.share();
        let readable = checks.iter().all(|check| check.admits(&candidate));
        let seed = readable.then(|| candidate.clone());
        let caller = Arc::new(candidate);
        seeds.extend(seed.map(|seed| Ok(seed.within(caller.clone()))));
        callers.push(caller);
    }
    let asked = seeds.len();
    // Box both streams: `Plan::Negate` calls back into
    // `Plan::evaluate`, so the inner stream's type would otherwise
    // be infinitely self-referential. Erasing them to trait objects
    // breaks the recursion.
    let seeds: Pin<Box<dyn Selection + 'a>> = Box::pin(stream::iter(seeds));
    let output: Pin<Box<dyn Selection + 'a>> = Box::pin(inner.evaluate_within(seeds, env, descent));
    tokio::pin!(output);
    let mut matched: HashSet<usize> = HashSet::new();
    while let Some(result) = output.try_next().await? {
        let mut result = result;
        if let Some(caller) = result.take_caller() {
            matched.insert(Arc::as_ptr(&caller) as usize);
        }
        // One match settles a candidate. Once each that is read has its
        // own, no other is waited for.
        if matched.len() == asked {
            break;
        }
    }
    Ok(callers
        .into_iter()
        .filter(|caller| !matched.contains(&(Arc::as_ptr(caller) as usize)))
        .map(|caller| Arc::try_unwrap(caller).unwrap_or_else(|shared| (*shared).clone()))
        .collect())
}

/// The candidates that pass `inner`'s negation, one relation of several
/// asked at once. Where a relation alone would be given up as large and the
/// candidates probed, they are, and the read goes on beside them for
/// [`BULK_NEGATION_READ_BESIDE`]: whichever ends first answers. So it takes
/// no longer than the negation of the relation alone, and a relation that
/// is not much larger costs a few reads in place of one for each candidate.
async fn negate_beside<'a, Env>(
    inner: Plan,
    candidates: Vec<Match>,
    env: &'a Env,
    descent: Descent<'a>,
) -> Result<Vec<Match>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    if candidates.len() < BULK_NEGATION
        || Box::pin(only_probes_at_hand(&inner, &candidates, env)).await?
    {
        return negate_each(inner, candidates, env, descent).await;
    }
    let (large, probe) = oneshot::channel();
    let each = async {
        // Dropped where the relation cannot be read at once.
        let _ = probe.await;
        negate_each(inner.clone(), candidates.clone(), env, descent.clone()).await
    };
    let whole = negate_in_bulk(&inner, &candidates, env, &descent, Some(large));
    match select(Box::pin(whole), Box::pin(each)).await {
        Either::Left((passing, each)) => match passing? {
            Some(passing) => Ok(passing),
            None => each.await,
        },
        Either::Right((passing, _)) => passing,
    }
}

/// The steps that negate each relation of `inner` alone, where it reads
/// several and holds of a candidate exactly where each of them does
/// ([`ConceptQuery::apart`]).
fn relations(inner: &Plan, candidates: &[Match]) -> Option<Vec<Plan>> {
    let Plan::Concept(header, query) = inner else {
        return None;
    };
    let relations = query.apart(|name| {
        candidates
            .iter()
            .all(|candidate| candidate.value_of(name).is_some())
    })?;
    let step = |relation: ConceptQuery| {
        let header = Header {
            // Of the relation's own field, where the concept has one.
            narrowing: header.narrowing.as_ref().and_then(|_| relation.narrowing()),
            ranges: None,
            ..header.clone()
        };
        Plan::Concept(header, relation)
    };
    Some(relations.into_iter().map(step).collect())
}

/// Whether asking `inner` for each of `candidates` fetches nothing while
/// reading its relation once would. A replica that read a fact of an entity
/// often holds the entity's others beside it, and none of the relation's own
/// leaves. A relation some rule derives is not looked at, since the rule
/// reads others.
///
/// Where a replica never reads the relation this is asked every time, so one
/// walk answers it for all the candidates: it costs what the leaves they lie
/// in cost, however many the candidates are.
async fn only_probes_at_hand<'a, Env>(
    inner: &Plan,
    candidates: &[Match],
    env: &'a Env,
) -> Result<bool, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let Premise::Assert(proposition) = inner.as_premise() else {
        return Ok(false);
    };
    let (reach, entity) = match &proposition {
        Proposition::Attribute(query) => (
            direct_reach(&proposition),
            Some(Term::<Any>::from(query.of().clone())),
        ),
        Proposition::Concept(query) => (
            query
                .predicate
                .attribute_field()
                .map(|(_, field)| Reach::of(field.the())),
            query.terms.get("this").cloned(),
        ),
        _ => return Ok(false),
    };
    let (Some(Reach::Relation(the)), Some(entity)) = (reach, entity) else {
        return Ok(false);
    };
    let relation = Selector::new().the(the.clone());
    if Provider::<AtHand>::execute(env, relation.clone()).await
        || Provider::<DerivesRelation>::execute(env, Reach::Relation(the)).await?
    {
        return Ok(false);
    }
    let mut entities = BTreeSet::new();
    for candidate in candidates {
        let of = match entity.as_constant() {
            Some(of) => Some(of),
            None => entity.name().and_then(|name| candidate.value_of(name)),
        };
        let Some(Value::Entity(of)) = of else {
            return Ok(false);
        };
        entities.insert(of);
    }
    let lookups = entities
        .into_iter()
        .map(|of| relation.clone().of(of.clone()))
        .collect();
    Ok(Provider::<EachAtHand>::execute(env, lookups).await)
}

/// `premise` with a variable in the place of each set it only builds, and the
/// set each stands for. Such a set says nothing of its variables, so a read of
/// the whole relation gives the set, and a candidate is met by the one it makes.
fn naming_built_sets(mut premise: Premise) -> (Premise, Vec<(String, Pattern)>) {
    let mut built = Vec::new();
    if let Premise::Assert(Proposition::Concept(query)) = &mut premise {
        for (slot, shape) in query.terms.clone().shapes() {
            if shape.builds_only() {
                let named = shape.naming_built_sets(&mut |set| {
                    let name = format!("{slot}#{}", built.len());
                    built.push((name.clone(), set));
                    Term::var(name)
                });
                query.terms.set(slot.clone(), named);
            }
        }
    }
    (premise, built)
}

/// The candidates that pass `inner`'s negation, by reading the negated
/// relation once, with nothing bound but the layers the candidates read it
/// in, and hashing the candidates against it on the variables both bind.
/// `None` when the premise cannot be read so (a formula needing its
/// inputs) or when a candidate leaves one of those variables without a
/// value, in which case the per-candidate evaluation decides.
async fn negate_in_bulk<'a, Env>(
    inner: &Plan,
    candidates: &[Match],
    env: &'a Env,
    descent: &Descent<'a>,
    mut large: Option<oneshot::Sender<()>>,
) -> Result<Option<Vec<Match>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let (premise, built) = naming_built_sets(inner.as_premise());
    let shared: Vec<String> = premise
        .parameters()
        // The variables inside a map or a list of terms too:
        // a candidate binds those, never the whole.
        .leaves()
        .filter_map(|term| term.name().map(String::from))
        // A variable any candidate binds is part of the key, also one that
        // every candidate has absent (from an optional premise before the
        // negation): left out, it would match anything. A candidate that
        // leaves one without a value has no key, and the candidates then go
        // through the per-candidate evaluation, which reads an absent value
        // as matching nothing.
        .filter(|name| {
            candidates
                .iter()
                .any(|candidate| candidate.get(name).is_some())
        })
        .collect::<BTreeSet<String>>()
        .into_iter()
        .collect();
    // A number written out is met by what is stored, which the relation's
    // rows, read through its type, no longer say.
    // So is one that stands in a set the relation is asked for.
    let within: Vec<&str> = (built.iter())
        .flat_map(|(_, set)| set.variables())
        .collect();
    let asked = || shared.iter().map(String::as_str).chain(within.clone());
    if candidates
        .iter()
        .any(|candidate| asked().any(|name| candidate.written(name)))
    {
        return Ok(None);
    }
    // The layers the candidates read in are given to the read, one seed for
    // each choice of them the candidates make.
    let mut layers = premise.layers();
    layers.retain(|name| shared.contains(name));
    let mut bound = Environment::new();
    for name in &layers {
        bound.add(name.clone());
    }
    // The types the rule gives the variables of the premise stand in its
    // terms, and that of the whole of a list or a record it takes apart, with
    // the types of what it holds. Planned alone it would be typed by itself,
    // and a relation that declares no type would choose among all of its
    // values. Lowered it says no type of a whole, and may name it anew, so
    // each is taken by the slot it stands in.
    let declared = premise.parameters();
    let premises = pattern::lower(vec![premise]);
    let Ok(mut types) = TypeEnv::infer(&premises) else {
        return Ok(None);
    };
    let read = premises.first().map(Premise::parameters);
    for (slot, term) in read.iter().flat_map(Parameters::iter) {
        let kind = declared.get(slot).and_then(Term::kind);
        if let Some((name, kind)) = term.name().zip(kind) {
            types.insert(name, kind);
        }
    }
    for term in declared.leaves() {
        if let Some((name, kind)) = term.name().zip(term.kind()) {
            types.insert(name, kind);
        }
    }
    let planner = Planner::with_types(premises, Arc::new(types));
    let Ok(plan) = planner.plan(&bound) else {
        return Ok(None);
    };
    let key = |row: &Match, sets: &[&Value]| -> Option<Vec<u8>> {
        let mut bytes = Vec::new();
        let named = shared.iter().map(|name| row.value_of(name));
        for value in named.chain(sets.iter().copied().map(Some)) {
            // The value's identity: two reads of one number under two types
            // meet here as they do where a row is matched
            // ([`Asked::met_by`](crate::matching::Asked::met_by)).
            let encoded = value?.identity_key();
            bytes.extend_from_slice(&(encoded.len() as u64).to_be_bytes());
            bytes.extend_from_slice(&encoded);
        }
        Some(bytes)
    };
    // `None` for a candidate that makes no value of a set the relation is asked
    // for, so that nothing stored is it.
    let mut keys: Vec<Option<Vec<u8>>> = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        if within.iter().any(|name| candidate.value_of(name).is_none()) {
            return Ok(None);
        }
        let mut sets = Vec::with_capacity(built.len());
        for (_, set) in &built {
            match set.make(candidate)? {
                Made::Value(value) => sets.push(value),
                Made::Nothing => break,
                Made::Outgrown(_) => return Ok(None),
            }
        }
        let Some(found) = key(candidate, &sets.iter().collect::<Vec<_>>()) else {
            return Ok(None);
        };
        keys.push((sets.len() == built.len()).then_some(found));
    }
    let mut chosen: HashSet<Vec<&Value>> = HashSet::new();
    let mut seeds: Vec<Result<Match, EvaluationError>> = Vec::new();
    for candidate in candidates {
        // Every candidate has a key, so a value for each of these.
        let layered: Vec<&Value> = layers
            .iter()
            .filter_map(|name| candidate.value_of(name))
            .collect();
        if chosen.insert(layered.clone()) {
            let mut seed = Match::new();
            for (name, layer) in layers.iter().zip(layered) {
                seed.bind(&Term::<Any>::var(name.clone()), layer.clone())?;
            }
            seeds.push(Ok(seed));
        }
    }
    let output: Pin<Box<dyn Selection + 'a>> =
        plan.evaluate_within(stream::iter(seeds), env, descent.clone());
    tokio::pin!(output);
    // Counted for each choice of layers on its own: a relation several
    // layers hold is read once in each, and is no larger for it.
    let limit = candidates.len().saturating_mul(BULK_NEGATION_READ_FACTOR);
    let beside = match large {
        Some(_) => candidates.len().saturating_mul(BULK_NEGATION_READ_BESIDE),
        None => limit,
    };
    let mut read: HashMap<Vec<Vec<u8>>, usize> = HashMap::new();
    let mut present: HashSet<Vec<u8>> = HashSet::new();
    while let Some(row) = output.try_next().await? {
        let layered = layers
            .iter()
            .filter_map(|name| Some(row.value_of(name)?.identity_key()))
            .collect();
        let read = read.entry(layered).or_default();
        *read += 1;
        if *read > beside {
            return Ok(None);
        }
        if *read > limit
            && let Some(large) = large.take()
        {
            let _ = large.send(());
        }
        let sets: Option<Vec<&Value>> = built.iter().map(|(name, _)| row.value_of(name)).collect();
        if let Some(found) = sets.and_then(|sets| key(&row, &sets)) {
            present.insert(found);
        }
    }
    Ok(Some(
        candidates
            .iter()
            .zip(keys)
            .filter(|(_, key)| key.as_ref().is_none_or(|key| !present.contains(key)))
            .map(|(candidate, _)| candidate.clone())
            .collect(),
    ))
}

/// Rewrite a premise to reflect rule-level inferred types.
///
/// The inferred env is an occurrence-typing fact about rows that survive the
/// positive premises ("?x is Present in every surviving row"), so
/// it narrows positive premises: an attribute scan's `is` kind is
/// stamped, and a [`OptionalAttributeQuery`] whose value variable was narrowed
/// to non-optional is demoted to its wrapped scalar scan.
///
/// Within a negated premise a read takes the type its variable has from the
/// premises outside, so that it elects among the values the same read outside
/// `unless` elects among, and fails of exactly the rows that one keeps
/// ([`read_under_unless`]). What stands under `unless` types nothing outside.
///
/// Called once when a [`Plan`] is built. The user-supplied premise
/// stays untouched; the plan stores the rewritten working copy.
///
/// One rewrite reaches a negated premise too: a number written out that
/// a comparison or an equality sets against a variable read through a
/// float takes that float's nearest value ([`read_literals`]), under
/// `unless` as outside it, so `(?v = 0.1)` and `unless (?v = 0.1)` ask
/// one question.
///
/// A variable an equality ties to a constant is of that constant's type under
/// `unless` ([`TypeEnv::tied`]), as with `:a` written in the place of `?v`
/// beside `(?v = :a)`.
pub(crate) fn apply_types(premise: Premise, types: &TypeEnv) -> Premise {
    if types.is_empty() {
        return premise;
    }
    match premise {
        Premise::Assert(proposition) => {
            Premise::Assert(apply_types_to_proposition(proposition, types))
        }
        // An equality under `unless` compares its variables as they are
        // typed where it holds ([`Equality::typed`]), so it fails of
        // exactly the rows the same equality outside `unless` keeps.
        Premise::Unless(Negation(Proposition::Constraint(Constraint::Equality(equality)))) => {
            Premise::Unless(Negation(Proposition::Constraint(read_literals(
                Constraint::Equality(equality.typed(types)),
                types,
            ))))
        }
        Premise::Unless(Negation(Proposition::Constraint(constraint))) => Premise::Unless(
            Negation(Proposition::Constraint(read_literals(constraint, types))),
        ),
        Premise::Unless(Negation(Proposition::Attribute(query))) => {
            let kind = read_under_unless(query.is(), None, types);
            Premise::Unless(Negation(Proposition::Attribute(match kind {
                Some(kind) => Box::new((*query).with_type(kind)),
                None => query,
            })))
        }
        Premise::Unless(Negation(Proposition::Concept(query))) => {
            let mut terms = query.terms.clone();
            for (field, term) in query.terms.iter() {
                let declared = field_kind(&query.predicate, field);
                if let Some((name, kind)) =
                    term.name().zip(read_under_unless(term, declared, types))
                {
                    terms.insert(field.clone(), Term::typed_var(name.to_string(), kind));
                }
            }
            // A map or a list written in a field is of the shape it has with
            // the types the rule gives its variables.
            let terms = terms.of_shapes(|shape| Equality::typed_side(shape.clone(), types));
            Premise::Unless(Negation(Proposition::Concept(ConceptQuery {
                terms,
                predicate: query.predicate,
            })))
        }
        unless @ Premise::Unless(_) => unless,
    }
}

/// The type a read under `unless` takes its variable `term` as, where that is
/// another than its own: that of the constant the variable is tied to, or the
/// values of its own type that are of the type the premises outside give it.
/// A number is met by its value where the two read it in ways of their own, so
/// the read keeps its own way, as it does outside `unless`
/// ([`TypeEnv::reads_apart`]). `declared` is the type of the field a concept
/// read has `term` in.
fn read_under_unless(term: &Term<Any>, declared: Option<Kind>, types: &TypeEnv) -> Option<Kind> {
    let name = term.name()?;
    if let Some(tied) = types.tied(name) {
        return tied_kind(term, tied);
    }
    // A row whose variable is absent is met by no read.
    let outer = types.get(name)?.clone().required();
    let own = term.kind().or(declared);
    if let Some(stored) = as_stored(own.as_ref(), &outer) {
        return Some(stored);
    }
    let Some(own) = own else {
        return Some(outer);
    };
    let way = own.number_reading();
    if way.is_some() && way != outer.number_reading() {
        return None;
    }
    own.intersect(&outer).filter(|kind| *kind != own)
}

/// What `term`, a variable tied to a constant whose value is of `tied`, reads
/// under `unless`: the values of its own type that are of `tied`. `None`
/// where it has none of them, or no fewer than it had, so it is left as it
/// is written.
fn tied_kind(term: &Term<Any>, tied: &Kind) -> Option<Kind> {
    let Some(own) = term.kind() else {
        return Some(tied.clone());
    };
    let membership = own.primitive_part();
    let kept = membership.intersect(tied.primitive_part())?;
    match tied.refinement().and_then(|refined| refined.among.as_ref()) {
        Some(among) if matches!(among.as_ref(), Among::Shapes(_)) => own.with_shapes(among),
        _ => (kept != membership).then(|| Kind::from(kept)),
    }
}

/// `constraint` with each number written out on one side of a comparison
/// or an equality whose other side is a variable `types` reads as a float
/// ([`Kind::reads_floats`]) taken as the float nearest it: a `float:` read
/// is compared with `9007199254740993` as with `9007199254740992.0`, as
/// the read would read the number were it stored. A value the variable
/// reads is a float, so `=`, `!=`, `<`, `<=`, `>` and `>=` each ask of that
/// value what they ask of the literal's nearest. A literal with no finite
/// float is left as written. Every other constraint, and a side of any
/// other kind, is left as it is: this is planning's work alone, and a
/// constraint over a variable of no float reading costs one lookup of its
/// kind.
fn read_literals(constraint: Constraint, types: &TypeEnv) -> Constraint {
    let reading = |term: &Term<Any>| {
        term.name()
            .and_then(|name| types.get(name))
            .is_some_and(Kind::reads_floats)
    };
    let near = |literal: &mut Term<Any>, floats: bool| {
        if floats
            && let Term::Constant(value) = &*literal
            && let Some(read) = nearest_float(value)
        {
            *literal = Term::Constant(read);
        }
    };
    let sides = |of: &mut Term<Any>, with: &mut Term<Any>| {
        let (of_reading, with_reading) = (reading(of), reading(with));
        near(with, of_reading);
        near(of, with_reading);
    };
    match constraint {
        Constraint::Equality(mut equality) => {
            if let (Pattern::Term(this), Pattern::Term(is)) = (&mut equality.this, &mut equality.is)
            {
                sides(this, is);
            }
            Constraint::Equality(equality)
        }
        Constraint::LessThan(mut compared) => {
            sides(&mut compared.of, &mut compared.with);
            Constraint::LessThan(compared)
        }
        Constraint::AtMost(mut compared) => {
            sides(&mut compared.of, &mut compared.with);
            Constraint::AtMost(compared)
        }
        Constraint::GreaterThan(mut compared) => {
            sides(&mut compared.of, &mut compared.with);
            Constraint::GreaterThan(compared)
        }
        Constraint::AtLeast(mut compared) => {
            sides(&mut compared.of, &mut compared.with);
            Constraint::AtLeast(compared)
        }
        other => other,
    }
}

/// A variable that a positive equality ties to a number written out.
pub(crate) struct Tied {
    name: String,
    /// The number, as it is written.
    number: Value,
    /// The number, as a formula computes with it: a literal, which the row
    /// gives its type, or the float nearest it where the variable is declared
    /// of no whole number, as an operand of a quotient is.
    operand: Value,
    /// Whether a premise under `unless` other than arithmetic has to be told
    /// the number: no float holds it exactly (`9007199254740993`, one more than
    /// 2^53), and no float reads it. Any other such variable holds what is
    /// compared there already.
    apart: bool,
}

/// Each variable a positive equality ties to a number written out, directly
/// or through others, with that number.
///
/// Such a number is read as the float nearest it where a float stands, and
/// what a float reads is what the positive premises type ([`read_literals`]).
/// A premise under `unless` types nothing, so there the variable holds the
/// number as it is written, which no float equals: `unless_tied` writes the
/// number in the variable's place.
///
/// Arithmetic computes in the type of what it is given, and a number written
/// out takes the type of the row, while a variable's is one of the row's. So
/// what it is computed of is written in the variable's place wherever it
/// stands ([`operands_tied`]).
///
/// Left out is a variable another premise than an equality or a comparison
/// binds: that is a number read, and it is met exactly.
pub(crate) fn tied_numbers(premises: &[Premise], types: &TypeEnv) -> Vec<Tied> {
    let mut tied: Vec<(&str, Value)> = Vec::new();
    let mut equal: Vec<(&str, &str)> = Vec::new();
    let mut fractional: HashSet<&str> = HashSet::new();
    for premise in premises {
        let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) = premise
        else {
            continue;
        };
        let (Pattern::Term(this), Pattern::Term(is)) = (&equality.this, &equality.is) else {
            continue;
        };
        for side in [this, is] {
            if let Some(name) = side.name()
                && side.kind().is_some_and(|kind| {
                    let types = kind.primitive_part();
                    types.contains(ValueType::Float)
                        && !types.contains(ValueType::UnsignedInt)
                        && !types.contains(ValueType::SignedInt)
                })
            {
                fractional.insert(name);
            }
        }
        match (this, is) {
            (Term::Variable { .. }, Term::Variable { .. }) => {
                equal.extend(this.name().zip(is.name()));
            }
            (variable, Term::Constant(number)) | (Term::Constant(number), variable) => {
                if let Some(name) = variable.name()
                    && number.data_type().is_number()
                {
                    tied.push((name, number.clone()));
                }
            }
        }
    }
    if tied.is_empty() {
        return Vec::new();
    }
    // What a premise binds one of a run of equal variables to, it binds
    // them all to, so a run is taken or left whole.
    let mut runs: Vec<(HashSet<&str>, Value)> = Vec::new();
    for (name, number) in tied {
        let mut run = HashSet::from([name]);
        while let Some(&(this, is)) = equal
            .iter()
            .find(|(this, is)| run.contains(this) != run.contains(is))
        {
            run.extend([this, is]);
        }
        runs.push((run, number));
    }
    runs.into_iter()
        .filter(|(run, _)| !premises.iter().any(|premise| binds(premise, run)))
        .flat_map(|(run, number)| {
            let near = nearest_float(&number);
            let apart = near.as_ref().is_some_and(|near| !near.same_number(&number))
                && !run
                    .iter()
                    .any(|name| types.get(name).is_some_and(Kind::reads_floats));
            let fractional = &fractional;
            run.into_iter()
                .map(move |name| Tied {
                    name: name.to_string(),
                    number: number.clone(),
                    operand: match (&near, fractional.contains(name)) {
                        (Some(near), true) => near.clone(),
                        _ => computed(number.clone()),
                    },
                    apart,
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Whether `premise` binds one of `names` to a value of its own: a read of
/// it, or a formula that makes it. A constraint and a premise under `unless`
/// bind none, and neither does a formula one is given to.
fn binds(premise: &Premise, names: &HashSet<&str>) -> bool {
    let named = |term: &Term<Any>| term.name().is_some_and(|name| names.contains(name));
    match premise {
        Premise::Unless(_) | Premise::Assert(Proposition::Constraint(_)) => false,
        Premise::Assert(Proposition::Formula(formula)) => {
            let cells = formula.cells();
            formula.parameters().iter().any(|(cell, term)| {
                named(term)
                    && cells
                        .get(cell)
                        .is_some_and(|cell| matches!(cell.requirement(), Requirement::Optional))
            })
        }
        premise => premise.parameters().leaves().any(named),
    }
}

/// The float nearest `number`, where it is a number with a finite one.
fn nearest_float(number: &Value) -> Option<Value> {
    if !number.data_type().is_number() {
        return None;
    }
    let read = number.clone().viewed_as(ValueType::Float)?;
    matches!(read, Value::Float(float) if float.is_finite()).then_some(read)
}

/// `number`, a decimal, as a number arithmetic computes with: the whole number
/// it is, or the float nearest it ([`Numeric::literal`]).
fn computed(number: Value) -> Value {
    match (&number, Numeric::literal(&number)) {
        (Value::Decimal(_), Some(literal)) => Value::from(literal),
        _ => number,
    }
}

/// `number` as a constant term, the float nearest it where `floats`.
fn as_read(number: Value, floats: bool) -> Term<Any> {
    Term::Constant(match floats {
        true => nearest_float(&number).unwrap_or(number),
        false => number,
    })
}

/// `premise`, where it stands under `unless`, with the number each variable
/// of `tied` ([`tied_numbers`]) is tied to written in its place, so it asks
/// what the same premise asks with the number written there, and is kept of
/// exactly the rows the same premise outside `unless` leaves out. A
/// comparison is left as it is: it types nothing outside `unless` either, and
/// compares the number as it is written there too.
pub(crate) fn unless_tied(premise: Premise, tied: &[Tied]) -> Premise {
    let Premise::Unless(Negation(proposition)) = premise else {
        return premise;
    };
    let number = |term: &Term<Any>| {
        let name = term.name()?;
        let known = tied
            .iter()
            .find(|known| known.apart && known.name == name)?;
        Some(known.number.clone())
    };
    // A term typed as a float reads the float, as the number written there
    // does.
    let written = |term: &Term<Any>| {
        let floats = term.kind().is_some_and(|kind| kind.reads_floats());
        number(term).map_or_else(|| term.clone(), |number| as_read(number, floats))
    };
    Premise::Unless(Negation(match proposition {
        Proposition::Constraint(Constraint::Equality(mut equality)) => {
            equality.this = equality.this.map_terms(&written);
            equality.is = equality.is.map_terms(&written);
            Proposition::Constraint(Constraint::Equality(equality))
        }
        Proposition::Attribute(query) => {
            let is = written(query.is());
            Proposition::Attribute(Box::new(query.with_value(is)))
        }
        Proposition::Concept(query) => {
            // The concept types its fields, and a term of its own may hold
            // no type.
            let fields = query.predicate.schema();
            let mut terms = query.terms.map_terms(written);
            for (field, term) in query.terms.iter() {
                let floats = fields
                    .get(field)
                    .and_then(|field| field.content_type.as_ref())
                    .is_some_and(Kind::reads_floats);
                if floats && let Some(number) = number(term) {
                    terms.insert(field.clone(), as_read(number, floats));
                }
            }
            Proposition::Concept(ConceptQuery {
                terms,
                predicate: query.predicate,
            })
        }
        Proposition::Formula(formula) => {
            // What it is computed of is written in by [`operands_tied`].
            let formula = with_operands(formula, tied);
            let cells = formula.cells();
            let mut terms = Parameters::new();
            for (cell, term) in formula.parameters().iter() {
                // A cell of floats takes the float: a formula checks the
                // constants it is given by their type.
                let cell_of = cells.get(cell);
                let floats = cell_of
                    .and_then(|cell| cell.content_type().as_ref())
                    .is_some_and(Kind::reads_floats);
                let term = match number(term) {
                    // Arithmetic takes no decimal, so a number tied as one is
                    // given to it as a number it computes with.
                    Some(number) if cell_of.is_some_and(Cell::computes) => {
                        as_read(computed(number), floats)
                    }
                    Some(number) => as_read(number, floats),
                    None => term.clone(),
                };
                terms.insert(cell.clone(), term);
            }
            // One that takes no such number is asked as it is written.
            Proposition::Formula(formula.with_parameters(terms).unwrap_or(formula))
        }
        other => other,
    }))
}

/// `premise`, where it is a formula, with the number each variable of `tied`
/// ([`tied_numbers`]) is tied to written in its place among what the formula
/// is computed of: `(?k = 18446744073709551616)` beside
/// `([?k 1] math-quotient ?v)` asks what the number written there
/// asks. What the formula makes keeps its variable, which is compared by value.
pub(crate) fn operands_tied(premise: Premise, tied: &[Tied]) -> Premise {
    match premise {
        Premise::Assert(Proposition::Formula(formula)) => {
            Premise::Assert(Proposition::Formula(with_operands(formula, tied)))
        }
        premise => premise,
    }
}

/// `formula` with the number each of its operands is tied to in its place.
fn with_operands(formula: FormulaQuery, tied: &[Tied]) -> FormulaQuery {
    let cells = formula.cells();
    let mut terms = formula.parameters();
    let written: Vec<(String, Term<Any>)> = terms
        .iter()
        .filter(|(slot, _)| {
            cells.get(slot).is_some_and(|cell| {
                cell.computes() && matches!(cell.requirement(), Requirement::Required(_))
            })
        })
        .filter_map(|(slot, term)| {
            let name = term.name()?;
            let known = tied.iter().find(|known| known.name == name)?;
            Some((slot.clone(), Term::Constant(known.operand.clone())))
        })
        .collect();
    if written.is_empty() {
        return formula;
    }
    for (slot, number) in written {
        terms.insert(slot, number);
    }
    formula.with_parameters(terms).unwrap_or(formula)
}

fn apply_types_to_proposition(proposition: Proposition, types: &TypeEnv) -> Proposition {
    match proposition {
        Proposition::Attribute(boxed) => {
            let query = *boxed;
            Proposition::Attribute(Box::new(narrow_attribute(query, types)))
        }
        Proposition::OptionalAttribute(boxed) => {
            // When rule inference narrowed the value variable to a
            // non-optional kind (a sibling premise guarantees it is
            // Present), the left-join's fallback can never fire:
            // demote to the wrapped scalar scan so evaluation skips
            // the per-row miss handling entirely.
            let maybe = *boxed;
            match maybe.is().name().and_then(|name| types.get(name)) {
                Some(kind) if !kind.is_optional() => {
                    let query = maybe.into_query();
                    let query = match query.is().kind() {
                        Some(own) if own.is_optional() => query.with_type(own.required()),
                        _ => query,
                    };
                    Proposition::Attribute(Box::new(narrow_attribute(query, types)))
                }
                _ => Proposition::OptionalAttribute(Box::new(maybe)),
            }
        }
        Proposition::Concept(query) => Proposition::Concept(narrow_concept(query, types)),
        Proposition::Constraint(Constraint::Equality(equality)) => Proposition::Constraint(
            read_literals(Constraint::Equality(equality.typed(types)), types),
        ),
        Proposition::Constraint(constraint) => {
            Proposition::Constraint(read_literals(constraint, types))
        }
        other => other,
    }
}

/// The suffix of the variable a formula reads a number from that two reads
/// give in types of their own ([`viewed_inputs`]).
const OPERAND: &str = "~operand";

/// `formula`, each number it is given that two reads bind, each in a way of
/// its own ([`TypeEnv::reads_apart`]), taken in the type the rule infers. The two reads meet by value, and the variable holds the
/// value of whichever ran first, `9007199254740992` or `9007199254740992.0`,
/// while a formula computes in the type of what it is given: one adds up to
/// a number the other cannot hold. So such an input is a variable of its own,
/// which an equality pushed into `into` binds to the same number of the
/// inferred type. A formula given none is as it was.
pub(crate) fn viewed_inputs(
    formula: FormulaQuery,
    types: &TypeEnv,
    into: &mut Vec<Premise>,
) -> FormulaQuery {
    let cells = formula.cells();
    let parameters = formula.parameters();
    let mut viewed: Vec<(String, Kind)> = Vec::new();
    for (cell, term) in parameters.iter() {
        let output = cells
            .get(cell)
            .is_some_and(|cell| matches!(cell.requirement(), Requirement::Optional));
        if let Some(name) = term
            .name()
            .filter(|name| !output && types.reads_apart(name))
            && let Some(kind) = types.get(name).filter(|kind| numbers(kind).is_some())
            && !viewed.iter().any(|(known, _)| known == name)
        {
            viewed.push((name.to_string(), kind.clone()));
        }
    }
    if viewed.is_empty() {
        return formula;
    }
    // An output that is an input too keeps its name: it is compared by value.
    let mut renamed = Parameters::new();
    for (cell, term) in parameters.iter() {
        let output = cells
            .get(cell)
            .is_some_and(|cell| matches!(cell.requirement(), Requirement::Optional));
        let read = term
            .name()
            .filter(|name| !output && viewed.iter().any(|(known, _)| known == name));
        renamed.insert(
            cell.clone(),
            match read {
                Some(name) => Term::var(format!("{name}{OPERAND}")),
                None => term.clone(),
            },
        );
    }
    let Ok(renamed) = formula.with_parameters(renamed) else {
        return formula;
    };
    for (name, kind) in viewed {
        into.push(Premise::Assert(Proposition::Constraint(
            Constraint::Equality(Equality::new(
                Term::typed_var(format!("{name}{OPERAND}"), kind.clone()),
                Term::typed_var(name, kind),
            )),
        )));
    }
    renamed
}

fn narrow_attribute(query: AttributeQuery, types: &TypeEnv) -> AttributeQuery {
    // Stamp the attribute/entity variables with their rule-level
    // kinds. This is how a prefix refinement proved by a sibling
    // premise reaches the scan boundary, where the selector
    // conversion turns it into index-range bounds.
    let kind_of = |term_name: Option<&str>| term_name.and_then(|name| types.get(name)).cloned();
    let the_kind = kind_of(query.the().name());
    let of_kind = kind_of(query.of().name());
    let query = match (&the_kind, &of_kind) {
        (None, None) => query,
        _ => query.with_subject_kinds(the_kind, of_kind),
    };

    let Some(name) = query.is().name() else {
        return query;
    };
    let Some(kind) = types.get(name) else {
        return query;
    };
    // A read of one number type keeps it where the rule meets it with
    // another ([`meet_values`](Primitive::meet_values)): the read takes its own type's
    // values, through its own lens, and the join keeps those that are a
    // number of the other read, by value. Typed through the meet, a
    // `float:` read joined with an `integer:` read would read a stored
    // 3.5 as the integer 3.
    if query.is().kind().is_some_and(|own| {
        crosses_number_types(&own, kind)
            || (types.reads_apart(name) && as_stored(Some(&own), kind).is_none())
    }) {
        return query;
    }
    if types.reads_apart(name)
        && let Some(stored) = as_stored(query.is().kind().as_ref(), kind)
    {
        return query.with_type(stored);
    }
    query.with_type(kind.clone())
}

/// `query` with the rule-level kinds on its parameter terms. This records
/// what the surrounding rule proved about each variable at the boundary: the
/// projection consumed by diagnostics today and by checked execution later.
/// (Row-level enforcement at the boundary is the consuming premise's job: a
/// narrowed variable arriving Absent is filtered by whichever scalar slot
/// demanded it.)
///
/// A field of a number type keeps it where the rule meets it with another, as
/// an attribute read does ([`narrow_attribute`]).
pub(super) fn narrow_concept(query: ConceptQuery, types: &TypeEnv) -> ConceptQuery {
    let mut terms = Parameters::new();
    for (param, term) in query.terms.iter() {
        let stamped = term.name().and_then(|name| {
            let kind = types.get(name)?;
            let own = numbers(kind).and_then(|_| field_kind(&query.predicate, param));
            let kind = match own {
                own if types.reads_apart(name)
                    && let Some(stored) = as_stored(own.as_ref(), kind) =>
                {
                    stored
                }
                Some(own) if types.reads_apart(name) || crosses_number_types(&own, kind) => {
                    match kind.is_optional() {
                        true => own.optional(),
                        false => own,
                    }
                }
                _ => kind.clone(),
            };
            // The head reads what the body concludes through its own type,
            // once every premise holds, so the body is read within the range
            // of that type.
            let kind = match types.concluded_as(name) {
                Some(sized) => kind.within_range_of(sized),
                None => kind,
            };
            Some(Term::typed_var(name.to_string(), kind))
        });
        terms.insert(param.clone(), stamped.unwrap_or_else(|| term.clone()));
    }
    ConceptQuery {
        terms,
        predicate: query.predicate,
    }
}

/// `inferred`, the type a rule infers for a variable, as a read of type `own`
/// takes it beside a read that rounds: with every number, each as it is
/// stored. Read through the other read's type, a stored `4.3` would be the
/// natural `4`, which it is not. `None` where `own` does not hold every
/// number as it is, or the variable holds none.
fn as_stored(own: Option<&Kind>, inferred: &Kind) -> Option<Kind> {
    (holds_every_number(own) && numbers(inferred).is_some())
        .then(|| inferred.reading_every_number())
}

/// Whether a read of type `own` gives every number, each as it is stored.
fn holds_every_number(own: Option<&Kind>) -> bool {
    own.is_none_or(|own| !reads_several(own) && own.primitive_part().includes(Primitive::NUMBERS))
}

/// The type the field `name` of `concept` declares, when it declares one.
pub(crate) fn field_kind(concept: &ConceptDescriptor, name: &str) -> Option<Kind> {
    let (_, field) = concept.with().iter().find(|(field, _)| *field == name)?;
    field.content_type().map(Kind::from)
}

/// Whether `inferred` holds numbers of none of the number types `own`
/// holds, so it is the meet of `own` with another number type
/// ([`Primitive::meet_values`]) and not a narrowing of it.
fn crosses_number_types(own: &Kind, inferred: &Kind) -> bool {
    match (numbers(own), numbers(inferred)) {
        (Some(own), Some(inferred)) => own.intersect(inferred).is_none(),
        _ => false,
    }
}

/// The number types `kind` holds, if any.
fn numbers(kind: &Kind) -> Option<Primitive> {
    kind.primitive_part().intersect(Primitive::NUMBERS)
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::corpus::Entity;
    use crate::corpus::Type as ValueType;
    use crate::error::TypeError;
    use crate::optional::OptionalAttributeQuery;
    use crate::the;
    use crate::types::Any;
    use crate::{AttributeDescriptor, Cardinality, ConceptDescriptor, Parameters, Term};

    fn optional_nickname_premise(var: &str) -> Premise {
        OptionalAttributeQuery::new(
            Term::from(the!("person/nickname")),
            Term::<Entity>::var("this"),
            Term::<String>::var(var).into(),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into()
    }

    fn name_scan(var: &str) -> Premise {
        AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("this"),
            Term::<String>::var(var).into(),
            Term::var("cause2"),
            Some(Cardinality::One),
        )
        .into()
    }

    /// A rule where an optional lookup binds `?name` (set-widened:
    /// `String | Nothing` in its schema) and a sibling scan binds it
    /// required (kind `String`). Rule-level inference narrows
    /// `?name` to `String`, and the planner demotes the optional lookup to
    /// its wrapped scalar scan: the fallback can never fire, so the
    /// plan contains no `OptionalScan` step at all.
    #[dialog_common::test]
    fn it_demotes_optional_to_scan_via_rule_inference() {
        let premises = vec![optional_nickname_premise("name"), name_scan("name")];
        let plan = Planner::from(premises).plan(&Environment::new()).unwrap();

        assert_eq!(plan.steps.len(), 2);
        for step in plan.steps {
            match step.as_premise() {
                Premise::Assert(Proposition::Attribute(boxed)) => {
                    assert!(
                        !boxed.is().is_optional(),
                        "demoted scan carries the narrowed scalar kind"
                    );
                }
                other => panic!("expected only scalar scans after demotion, got {other}"),
            }
        }
    }

    /// A prefix refinement proved by a sibling `starts-with`
    /// premise is stamped onto the scan's entity term, where the
    /// selector conversion turns it into an index-range bound.
    #[dialog_common::test]
    fn it_stamps_prefix_refinements_onto_scan_subjects() {
        let scan: Premise = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::<String>::var("name").into(),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let predicate = Term::<Any>::var("e").starts_with("did:key:");

        let plan = Planner::from(vec![scan, predicate])
            .plan(&crate::Environment::new())
            .unwrap();

        let stamped = plan.steps.iter().find_map(|step| match step.as_premise() {
            Premise::Assert(Proposition::Attribute(boxed)) => boxed.of().kind(),
            _ => None,
        });
        let kind = stamped.expect("the scan's entity term carries a kind");
        assert_eq!(
            kind.refinement().expect("refined").prefix.as_deref(),
            Some("did:key:"),
            "the proved prefix reaches the scan boundary"
        );
    }

    /// The same prefix pipeline pushes a `starts-with` on the scan's *value*
    /// variable down to the scan's value term, so the VAE value-range bound
    /// (`Selector::is_starting_with`) is driven by the constraint.
    #[dialog_common::test]
    fn it_stamps_prefix_refinements_onto_scan_values() {
        let scan: Premise = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("e"),
            Term::<String>::var("name").into(),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let predicate = Term::<Any>::var("name").starts_with("ali");

        let plan = Planner::from(vec![scan, predicate])
            .plan(&crate::Environment::new())
            .unwrap();

        let stamped = plan.steps.iter().find_map(|step| match step.as_premise() {
            Premise::Assert(Proposition::Attribute(boxed)) => boxed.is().kind(),
            _ => None,
        });
        let kind = stamped.expect("the scan's value term carries a kind");
        assert_eq!(
            kind.refinement().expect("refined").prefix.as_deref(),
            Some("ali"),
            "the proved value prefix reaches the scan boundary"
        );
    }

    /// The same pipeline pushes a comparison's interval down to the
    /// scan's value term: the typed variable narrows the NUMERIC bound
    /// to one type and the constant side's interval rides along, so
    /// the VAE range bound (`Selector::is_at_least`) is driven
    /// by the predicate.
    #[dialog_common::test]
    fn it_stamps_interval_refinements_onto_scan_values() {
        let scan: Premise = AttributeQuery::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("e"),
            Term::<u64>::var("age").into(),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let predicate = Term::<Any>::var("age").at_least(Term::constant(30u64));

        let plan = Planner::from(vec![scan, predicate])
            .plan(&crate::Environment::new())
            .unwrap();

        let stamped = plan.steps.iter().find_map(|step| match step.as_premise() {
            Premise::Assert(Proposition::Attribute(boxed)) => boxed.is().kind(),
            _ => None,
        });
        let kind = stamped.expect("the scan's value term carries a kind");
        assert_eq!(
            kind.primitive_part().required().as_singleton(),
            Some(ValueType::UnsignedInt),
            "the typed variable narrows the comparison's NUMERIC bound"
        );
        let interval = kind
            .refinement()
            .expect("refined")
            .interval
            .clone()
            .expect("the proved interval reaches the scan boundary");
        let lower = interval.lower.expect("lower bound");
        assert!(lower.inclusive, ">= stays inclusive at the boundary");
        assert!(interval.upper.is_none());
    }

    /// A standalone `Maybe` premise cannot be planned at empty
    /// scope: set-widening needs a known entity ("absent for
    /// whom?"), so its schema hard-requires `?this` and the planner
    /// rejects the conjunction naming it. Once the entity is bound
    /// the premise plans, and stays a `Maybe` step: nothing
    /// narrowed it, so the left-join (and its Absent fallback) is
    /// preserved.
    #[dialog_common::test]
    fn it_requires_entity_for_standalone_optional() {
        let premises = vec![optional_nickname_premise("name")];

        match Planner::from(premises.clone()).plan(&Environment::new()) {
            Err(TypeError::RequiredBindings { required }) => {
                assert!(
                    required.contains("this"),
                    "the rejection names the entity the left-join requires"
                );
            }
            other => panic!("expected RequiredBindings, got {other:?}"),
        }

        let mut scope = Environment::new();
        scope.add("this");
        let plan = Planner::from(premises).plan(&scope).unwrap();
        assert!(
            matches!(plan.steps[0], Plan::OptionalScan(..)),
            "an un-narrowed optional premise stays a Maybe step"
        );
    }

    /// Replanning a `Conjunction` preserves the rule-level
    /// narrowing: the demotion of a `Maybe` whose variable a
    /// sibling requires is idempotent across replans at different
    /// scopes.
    #[dialog_common::test]
    fn it_preserves_narrowing_across_replans() {
        let premises = vec![optional_nickname_premise("nick"), name_scan("nick")];
        let plan = Planner::from(premises.clone())
            .plan(&Environment::new())
            .unwrap();
        assert!(
            !plan
                .steps
                .iter()
                .any(|s| matches!(s, Plan::OptionalScan(..))),
            "demotion applies at empty scope"
        );

        // Replan against a new scope where `this` is bound: plan the
        // same premises fresh, the production replan path.
        let mut scope = Environment::new();
        scope.add("this");
        let replanned = Planner::from(premises).plan(&scope).unwrap();
        assert!(
            !replanned
                .steps
                .iter()
                .any(|s| matches!(s, Plan::OptionalScan(..))),
            "demotion must survive replanning"
        );
        for step in &replanned.steps {
            if let Premise::Assert(Proposition::Attribute(boxed)) = step.as_premise()
                && boxed.is().name() == Some("nick")
            {
                assert!(
                    !boxed.is().is_optional(),
                    "narrowing must survive replanning"
                );
            }
        }
    }

    /// `apply_types` projects the rule-level kinds onto a concept
    /// premise's parameter terms, recording at the boundary what the
    /// surrounding rule proved about each variable.
    #[dialog_common::test]
    fn it_projects_narrowing_onto_concept_parameters() {
        let env = {
            let premises = vec![name_scan("name")];
            TypeEnv::infer(&premises).unwrap()
        };

        let concept = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(the!("person/name"), "", Cardinality::One, None),
        )])
        .unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("person"));
        terms.insert("name".to_string(), Term::var("name"));
        let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: concept,
        }));

        let projected = apply_types(premise, &env);
        let Premise::Assert(Proposition::Concept(query)) = projected else {
            panic!("expected concept premise");
        };
        assert_eq!(
            query
                .terms
                .get("name")
                .and_then(|term| term.kind())
                .and_then(|kind| kind.as_value_type()),
            Some(ValueType::String),
            "the rule-level kind is stamped onto the boundary term"
        );
    }

    /// A read under `unless` takes the type its variable has from the
    /// premises outside, and a type of its own stays where it is narrower.
    #[dialog_common::test]
    fn it_types_negated_reads_as_the_premises_outside_do() {
        let env = {
            // Build an env via the public path: a one-premise rule
            // with a typed Term<String>. The single binding
            // dictates the inferred kind.
            let premises = vec![name_scan("name")];
            TypeEnv::infer(&premises).unwrap()
        };

        let read = |is: Term<Any>| {
            let query = AttributeQuery::new(
                Term::from(the!("person/nickname")),
                Term::<Entity>::var("this"),
                is,
                Term::var("cause"),
                Some(Cardinality::One),
            );
            let premise = Premise::Unless(Negation(Proposition::Attribute(Box::new(query))));
            let Premise::Unless(Negation(Proposition::Attribute(query))) =
                apply_types(premise, &env)
            else {
                panic!("expected a negated read");
            };
            query.is().kind().and_then(|kind| kind.as_value_type())
        };
        assert_eq!(read(Term::var("name")), Some(ValueType::String));
        assert_eq!(
            read(Term::<String>::var("name").into()),
            Some(ValueType::String)
        );
        assert_eq!(read(Term::var("other")), None);
    }
}
