use std::sync::Arc;

use async_stream::try_stream;
use dialog_common::ConditionalSend;
use dialog_corpus::Entity;

use dialog_capability::{Provider, Resume};
use futures_util::StreamExt;

use crate::concept::descriptor::ConceptDescriptor;
use crate::error::EvaluationError;
use crate::negation::Negation;
use crate::parameters::Parameters;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::deductive::DeductiveRule;
use crate::rule::types::TypeEnv;
use crate::selection;
use crate::selection::Match;
use crate::source::{AsideEpoch, MissedCycle, SetAside};
use crate::term::Term;

use super::Output;

/// The outcome of restricting an [`Application`] to a single subject
/// entity — the goal-directed unit incremental maintenance
/// re-derives with (DRed's delete/re-derive step, scoped to one
/// entity).
#[derive(Clone, Debug)]
pub enum Restriction<Q> {
    /// The query restricted to the entity: evaluating it yields
    /// exactly the original query's rows whose subject is the
    /// entity.
    Scoped(Q),
    /// The original query can never produce rows for this entity
    /// (its subject is pinned to a different one); nothing to
    /// re-derive.
    Unaffected,
    /// The query cannot be scoped to one subject; the maintainer
    /// falls back to full re-evaluation.
    Unsupported,
}

/// One premise asked by itself ([`Application::alone`]).
#[derive(Clone, Debug)]
pub struct Alone {
    premise: [Premise; 1],
    types: Arc<TypeEnv>,
    head: String,
    of: Option<Entity>,
}

impl Alone {
    /// `premise`, which reads of every entity and binds each to the variable
    /// `head`, asked for the rows of `of` alone where that is given.
    pub fn new(premise: Premise, head: String, of: Option<Entity>) -> Self {
        Self {
            premise: [premise],
            types: Arc::default(),
            head,
            of,
        }
    }

    /// The premise as a body, its rows those of every entity.
    pub fn body(&self) -> Body<'_> {
        Body::new(&self.premise, &self.types, &self.head)
    }

    /// The one entity it is asked of, if it is asked of one.
    pub fn of(&self) -> Option<&Entity> {
        self.of.as_ref()
    }
}

/// The premises a query evaluates, read as the body of a rule: what an
/// incremental maintainer needs to find the entities a change reaches
/// without a stored rule to resolve ([`Application::body`]).
///
/// A rule's rows are about the entity its head binds `?this` to; a body's
/// are about the entity its [`head`](Self::head) variable binds.
#[derive(Clone, Copy, Debug)]
pub struct Body<'a> {
    premises: &'a [Premise],
    types: &'a Arc<TypeEnv>,
    head: &'a str,
}

impl<'a> Body<'a> {
    /// The body of `premises`, their types inferred as `types`, each row
    /// about the entity `head` binds.
    pub fn new(premises: &'a [Premise], types: &'a Arc<TypeEnv>, head: &'a str) -> Self {
        Self {
            premises,
            types,
            head,
        }
    }

    /// The body of `rule`, its rows about the entity `?this` binds.
    pub fn of(rule: &'a DeductiveRule) -> Self {
        let analysis = rule.analysis();
        Self::new(&analysis.premises, &analysis.types, "this")
    }

    /// The premises, in the order they were given.
    pub fn premises(&self) -> &'a [Premise] {
        self.premises
    }

    /// The types the premises' variables were inferred as.
    pub fn types(&self) -> &'a Arc<TypeEnv> {
        self.types
    }

    /// The variable that binds the entity each row is about.
    pub fn head(&self) -> &'a str {
        self.head
    }

    /// Whether every premise is about the head entity: an attribute of
    /// it, read, read if present or negated, or a constraint or formula
    /// over what those bind. A change to one entity's facts then moves
    /// that entity's rows alone, as for an entity-local rule
    /// ([`AnalyzedRule::is_entity_local`](crate::rule::analyzer::AnalyzedRule::is_entity_local)).
    pub fn is_entity_local(&self) -> bool {
        self.premises
            .iter()
            .all(|premise| about_head(premise, self.head))
    }
}

/// Whether `premise` is about the entity the variable `head` binds: an
/// attribute of it, read, read if present or negated, or a constraint or
/// formula over what such premises bind. The one test of "about the
/// head" a body's and a rule's locality are read by
/// ([`Body::is_entity_local`],
/// [`AnalyzedRule::is_entity_local`](crate::rule::analyzer::AnalyzedRule::is_entity_local),
/// and the discovery's widening, which also admits a concept applied to
/// the head).
pub(crate) fn about_head(premise: &Premise, head: &str) -> bool {
    let of_head = |term: &Term<Entity>| matches!(term, Term::Variable { name: Some(name), .. } if &**name == head);
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => of_head(query.of()),
        Premise::Assert(Proposition::OptionalAttribute(query)) => of_head(query.of()),
        Premise::Assert(Proposition::Constraint(_)) => true,
        Premise::Assert(Proposition::Formula(_)) => true,
        Premise::Unless(Negation(Proposition::Attribute(query))) => of_head(query.of()),
        Premise::Unless(Negation(Proposition::Constraint(_))) => true,
        _ => false,
    }
}

/// Each of `names` there is, once: what a query [`binds`](Application::binds)
/// whose terms these are the names of.
pub(crate) fn distinct<'a>(names: impl IntoIterator<Item = Option<&'a str>>) -> Vec<&'a str> {
    let mut held = Vec::new();
    for name in names.into_iter().flatten() {
        if !held.contains(&name) {
            held.push(name);
        }
    }
    held
}

/// A query pattern that can be evaluated against a provider to produce
/// typed results.
///
/// Every `#[derive(Concept)]` and `#[derive(Formula)]` query struct
/// implements `Application`. The trait has two core methods:
/// - [`evaluate`](Application::evaluate) — takes a selection stream and an
///   environment, and returns a new selection stream with additional bindings.
/// - [`realize`](Application::realize) — converts a fully-bound
///   [`Match`](crate::selection::Match) into the concrete `Conclusion` type.
///
/// The convenience method [`perform`](Application::perform) chains them
/// together into a single `Output<Conclusion>` stream ready for consumption.
pub trait Application: Clone + ConditionalSend + 'static {
    /// The concrete result type produced by this query.
    type Conclusion: ConditionalSend + 'static;

    /// Evaluate this query, producing a selection stream.
    fn evaluate<'a, Env, M: selection::Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> impl selection::Selection + 'a
    where
        Env: crate::Scope<'a>;

    /// Convert a match into a concrete result value.
    fn realize(&self, input: selection::Match) -> Result<Self::Conclusion, EvaluationError>;

    /// Restrict this query to a single subject entity, when the
    /// query type supports it. The default is
    /// [`Restriction::Unsupported`]: incremental maintainers fall
    /// back to full re-evaluation.
    fn restrict(&self, _entity: &Entity) -> Restriction<Self>
    where
        Self: Sized,
    {
        Restriction::Unsupported
    }

    /// Re-express a conclusion derived by one of this query's
    /// [restrictions](Self::restrict) in this query's own shape. A
    /// restriction pins the subject to a constant, so what it
    /// realizes can differ in form from what this query realizes for
    /// the same facts (a concept conclusion's match lacks the subject
    /// variable's binding). Incremental maintainers pass every
    /// re-derived row through here so maintained and recomputed rows
    /// are indistinguishable. The default returns the conclusion
    /// unchanged, which is right for any conclusion that carries only
    /// resolved values.
    fn adopt(&self, conclusion: Self::Conclusion) -> Result<Self::Conclusion, EvaluationError> {
        Ok(conclusion)
    }

    /// The bindings `conclusion` was realized from: the row of this
    /// query's [`evaluate`](Self::evaluate) that [`realize`](Self::realize)
    /// turned into it, as far as its variables go. What a maintainer
    /// that holds conclusions needs to join them again, as a
    /// subscription of a [`Fold`](crate::Fold) folds the rows its inner
    /// subscriptions report. Only the bindings are given, not the
    /// claims a row cites. The default is `None`: the conclusion does
    /// not carry them, and such a maintainer cannot use this query.
    fn bindings(&self, _conclusion: &Self::Conclusion) -> Option<Match> {
        None
    }

    /// The variables every row of this query binds, present or absent,
    /// when the query can say: what a [`Fold`](crate::Fold) needs to
    /// know, when it is built, of the query whose rows are its groups.
    /// The default is `None`: the query does not say, and a fold over it
    /// assumes it binds nothing it needs.
    fn binds(&self) -> Option<Vec<&str>> {
        None
    }

    /// The concept this query applies, when it is a concept query.
    /// Incremental maintainers use it to resolve the rule set and
    /// decide whether per-entity restriction is sound (every rule
    /// entity-local, no recursion).
    fn concept(&self) -> Option<&ConceptDescriptor> {
        None
    }

    /// The terms this query applies [`concept`](Self::concept) with, which
    /// say the layer it is read in where a field takes it from one. The
    /// default, for a query whose concept names every layer it reads, is
    /// `None`.
    fn terms(&self) -> Option<&Parameters> {
        None
    }

    /// The premises this query evaluates, as the body of a rule, when it
    /// is a body asked with no rule and an incremental maintainer may find
    /// the entities a change reaches over them, as it does over a rule's
    /// ([`affected_by_body`](crate::concept::query::affected::affected_by_body)).
    /// Each row's [`Conclusion::this`](crate::Conclusion::this) is then the
    /// entity the body's head binds, and [`restrict`](Self::restrict) pins
    /// it. The default is `None`.
    fn body(&self) -> Option<Body<'_>> {
        None
    }

    /// The premise this query is, for a query of one premise with neither a
    /// [`concept`](Self::concept) nor a [`body`](Self::body). Where a rule
    /// derives what it reads, a changed fact can move the rows of other
    /// entities than its own, and an incremental maintainer finds them over
    /// it. A query that can be [restricted](Self::restrict) to one entity
    /// gives one of the three. The default is `None`.
    fn alone(&self) -> Option<Alone> {
        None
    }

    /// Execute this query against an environment, returning a stream of typed results.
    fn perform<'a, Env>(self, env: &'a Env) -> impl Output<Self::Conclusion> + 'a
    where
        Env: crate::Scope<'a>,
        Self: Sized,
    {
        realized(self, env, |query, env| {
            Box::pin(query.evaluate(Match::new().seed(), env))
        })
    }
}

/// Cold path for [`realized`]: notify the environment of a missed cycle
/// through a boxed future so `SetAside`'s future state does not enlarge
/// every query's stream.
#[cold]
fn set_aside<'a, Env>(
    env: &'a Env,
    cycle: Vec<Entity>,
    under: u64,
) -> Resume<'a, Result<bool, EvaluationError>>
where
    Env: crate::Scope<'a>,
{
    Resume::later(
        async move { Provider::<SetAside>::execute(env, MissedCycle { cycle, under }).await },
    )
}

/// The rows `run` gives of `query`, each realized by it.
///
/// A read that went round a cycle of rules the environment's analysis
/// did not see fails with [`EvaluationError::ReadsItself`]. The
/// environment is told ([`SetAside`]), with the epoch of the rules it
/// had set aside when the run began ([`AsideEpoch`]). Where no other
/// reader set a rule aside meanwhile, it sets a rule of the cycle aside
/// and reports it; where one did, it sets nothing aside, as the run may
/// have gone round a cycle that reader broke. Either way, where the read
/// had yielded no row yet, it runs again, through `run`, and answers as
/// a read without the rules set aside does. A read that had yielded rows
/// ends with the error, whose rule the next read already leaves out: a
/// row yielded cannot be taken back.
///
/// The runs end: each run again follows a change of what the environment
/// has set aside since the run before it began, a rule is set aside
/// once, and there are no more of them than the rules the environment
/// holds.
pub(crate) fn realized<'a, Q, Env, S>(
    query: Q,
    env: &'a Env,
    run: impl Fn(Q, &'a Env) -> S + ConditionalSend + 'a,
) -> impl Output<Q::Conclusion> + 'a
where
    Q: Application,
    Env: crate::Scope<'a>,
    S: selection::Selection + Unpin + 'a,
{
    try_stream! {
        let mut yielded = false;
        loop {
            // Asked before the run reads a rule, so the epoch names
            // rules the whole run is without.
            let under = Provider::<AsideEpoch>::execute(env, ()).await;
            let mut results = run(query.clone(), env);
            // The error a read that went round a cycle ended with, boxed
            // so the common path pays only a pointer in the stream state.
            let met: Option<Box<EvaluationError>> = loop {
                match results.next().await {
                    None => break None,
                    Some(Err(error @ EvaluationError::ReadsItself { .. })) => {
                        break Some(Box::new(error));
                    }
                    Some(each) => {
                        yielded = true;
                        yield query.realize(each?)?;
                    }
                }
            };
            let Some(error) = met else {
                break;
            };
            let cycle = match error.as_ref() {
                EvaluationError::ReadsItself { cycle, .. } => cycle.clone(),
                _ => Vec::new(),
            };
            let again = set_aside(env, cycle, under).await?;
            if yielded || !again {
                Err::<(), _>(*error)?;
            }
        }
    }
}
