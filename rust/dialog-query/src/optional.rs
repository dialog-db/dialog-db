use crate::attribute::Relation;
use crate::attribute::query::{DynamicAttributeQuery, Pipelined};
use crate::concept::query::nesting::Descent;
use crate::environment::Environment;
use crate::query::Application;
use crate::selection::{Match, Selection};
use crate::selective::Ranking;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::{Any, Typed};
use crate::{
    Cardinality, Claim, Entity, EvaluationError, Parameters, Premise, Proposition, Requirement,
    Schema, Term, try_stream,
};
use core::pin::pin;
use dialog_corpus::Selector;
use dialog_corpus::selector::Constrained;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesOrdered;
use std::fmt::Display;
use std::fmt::{Formatter, Result as FmtResult};

/// Left-join projection over a scalar attribute lookup: the
/// semantic-layer realization of an optional (`maybe`) concept field.
///
/// For each input row, whose entity is guaranteed bound, the wrapped
/// scalar lookup runs and:
///
/// - every matching fact extends the row as usual (`is` bound
///   Present);
/// - when *no* fact exists for the entity, one fallback row is
///   yielded with the `is` (and named `cause`) slot bound to
///   [`Binding::Absent`]: set-widening;
/// - when the row already pins `is` to a Present value and no fact
///   matches it, nothing is yielded: that is a value *mismatch*, not
///   absence;
/// - when the row already binds `is` to `Absent`, the row is kept only
///   if this read finds no value either, and then learns what a row that
///   says nothing of the value learns; one it finds would contradict
///   the claimed absence. A fact of a type the read
///   does not take is none it finds, there as in a row that binds
///   nothing (#1777).
///
/// The associative layer stays scalar: the wrapped query's `is` term
/// carries a plain value kind, and the widening (`T ∪ Nothing`) is
/// declared here, in [`OptionalAttributeQuery::schema`]. The schema also marks
/// the entity slot hard-required; "absent" is only meaningful for a
/// known entity ("absent for *whom*?"), so the planner must bind the
/// entity through some other premise before scheduling this step.
/// That requirement is the structural fix for the bug family where
/// an optional lookup leading an unbound scan silently dropped
/// entities (#348).
#[derive(Debug, Clone, PartialEq)]
pub struct OptionalAttributeQuery {
    /// The scalar attribute lookup to left-join against.
    query: DynamicAttributeQuery,
}

impl OptionalAttributeQuery {
    /// Create a left-join over the given attribute lookup terms. The
    /// `is` term is scalar; set-widening is declared by this wrapper,
    /// not by the term's kind.
    pub fn new(
        the: Term<Relation>,
        of: Term<Entity>,
        is: Term<Any>,
        cause: Term<Vec<u8>>,
        cardinality: Option<Cardinality>,
    ) -> Self {
        Self {
            query: DynamicAttributeQuery::new(the, of, is, cause, cardinality),
        }
    }

    /// This left-join electing one claim of each cell by `ranking` (see
    /// [`DynamicAttributeQuery::ranked`]).
    pub(crate) fn ranked(self, ranking: Ranking) -> Self {
        Self {
            query: self.query.ranked(ranking),
        }
    }

    /// The wrapped scalar lookup.
    pub fn query(&self) -> &DynamicAttributeQuery {
        &self.query
    }

    /// This left-join over `layer` (`in:`).
    pub fn with_layer(self, layer: Term<Entity>) -> Self {
        Self {
            query: self.query.with_layer(layer),
        }
    }

    /// This left-join asking whether its rows were deduced (`deduced:`).
    pub fn with_deduced(self, deduced: Term<bool>) -> Self {
        Self {
            query: self.query.with_deduced(deduced),
        }
    }

    /// This left-join of the entity `of` and the value `is` (see
    /// [`DynamicAttributeQuery::reading`]).
    pub fn reading(&self, of: Term<Entity>, is: Term<Any>) -> Self {
        Self {
            query: self.query.reading(of, is),
        }
    }

    /// This left-join of the entity `of`, all else as it is.
    pub(crate) fn of_entity(self, of: Term<Entity>) -> Self {
        Self {
            query: self.query.of_entity(of),
        }
    }

    /// Unwrap into the scalar lookup, dropping the left-join. The
    /// planner uses this to demote an optional lookup whose value variable was
    /// narrowed to non-optional by rule inference: when a sibling
    /// premise guarantees the value is Present, the fallback can
    /// never fire and the premise is an ordinary scan.
    pub fn into_query(self) -> DynamicAttributeQuery {
        self.query
    }

    /// Get the 'is' (value) term of the wrapped lookup.
    pub fn is(&self) -> &Term<Any> {
        self.query.is()
    }

    /// Get the 'of' (entity) term of the wrapped lookup.
    pub fn of(&self) -> &Term<Entity> {
        self.query.of()
    }

    /// Schema of the wrapped lookup, adjusted for the left-join
    /// contract: the entity slot is hard-required (outside the choice
    /// group; absence is read relative to a known entity), and the
    /// `is`/`cause` slots are set-widened with `Nothing` since the
    /// fallback row binds them to Absent.
    pub fn schema(&self) -> Schema {
        let mut schema = self.query.schema();

        if let Some(field) = schema.get_mut("of") {
            field.requirement = Requirement::required();
        }
        if let Some(field) = schema.get_mut("is") {
            field.content_type = Some(match field.content_type.take() {
                Some(kind) => kind.optional(),
                None => Kind::from(Primitive::ALL).optional(),
            });
        }
        if let Some(field) = schema.get_mut("cause") {
            field.content_type = field.content_type.take().map(|kind| kind.optional());
        }

        schema
    }

    /// Parameters of the wrapped lookup.
    pub fn parameters(&self) -> Parameters {
        self.query.parameters()
    }

    /// Cost estimate: the wrapped lookup's estimate. The fallback row
    /// adds no meaningful cost.
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        self.query.estimate(env)
    }

    /// Evaluate the left-join row by row.
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate_within(env, selection, Descent::default())
    }

    /// [`evaluate`](Self::evaluate), the reads of a relation some rule
    /// derives polled on `descent`: that of the read this is a premise
    /// of (see [`nesting`](crate::concept::query::nesting)).
    pub(crate) fn evaluate_within<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let selector = self;
        // The lookups of the rows to come are asked for while one is awaited,
        // as a plain read of the attribute asks for them.
        let hinted = selector.clone();
        let mut selection = Pipelined::new(selection, env, move |base: &Match| hinted.probe(base));
        try_stream! {
            // What a rule derives for a row may be read of another entity,
            // which nobody knows before the row is answered. So where one does,
            // the rows at hand are answered beside one another. Asked once the
            // first is answered, which reads the rules.
            let mut derived: Option<bool> = None;
            let mut under_way = FuturesOrdered::new();
            loop {
                if under_way.is_empty() {
                    let Some(base) = selection.next().await? else {
                        break;
                    };
                    if derived != Some(true) {
                        let rows = selector.clone().answered(env, base, descent.clone());
                        let mut rows = pin!(rows);
                        while let Some(row) = selection.during(rows.next()).await {
                            yield row?;
                        }
                        if derived.is_none() {
                            derived = Some(selector.query.may_be_derived(env).await?);
                        }
                        continue;
                    }
                    let rows = selector.clone().answered(env, base, descent.clone());
                    under_way.push_back(rows.collect::<Vec<_>>());
                }
                let count = under_way.len();
                match selection.during_or_more(under_way.next(), count).await {
                    Some(rows) => {
                        for row in rows.into_iter().flatten() {
                            yield row?;
                        }
                    }
                    None => {
                        if let Some(base) = selection.next().await? {
                            let rows = selector.clone().answered(env, base, descent.clone());
                            under_way.push_back(rows.collect::<Vec<_>>());
                        }
                    }
                }
            }
        }
    }

    /// The rows `base` extends into: one for each fact this read finds for it,
    /// or one that says there is none.
    fn answered<'a, Env>(
        self,
        env: &'a Env,
        mut base: Match,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let selector = self;
        try_stream! {
            // Every row this one extends into shares its bindings.
            base.share();

            // Structural invariant: the schema hard-requires the
            // entity, so the planner only schedules this step once
            // the entity is determined. A violation is a planner
            // bug, surfaced as an error instead of a phantom row.
            let entity_known = selector.query.of().resolve(&base).is_constant();
            if !entity_known {
                Err(EvaluationError::UnboundVariable {
                    variable_name: selector.query.of().name().unwrap_or("of").to_string(),
                })?;
            }

            let is_term = selector.query.is().clone();
            let cause_term: Term<Any> = Term::<Any>::from(selector.query.cause());
            let deduced_term: Term<Any> = Term::<Any>::from(selector.query.deduced());
            let layer_term: Term<Any> = Term::<Any>::from(selector.query.layer());
            let Held { compared, claimed_absent } = selector.held(&base);

            let mut produced = false;
            if claimed_absent {
                // A value this read finds for the entity in the layer read
                // contradicts that claim. Where the row binds what is
                // compared, one found contradicts it and none found is a
                // mismatch, so nothing is asked.
                if compared {
                    return;
                }
                let probe = selector.contradiction(&is_term, &base);
                let mut inner = probe.evaluate_within(env, base.clone().seed(), descent);
                if let Some(extension) = inner.next().await {
                    extension?;
                    produced = true;
                }
            } else {
                let mut inner = selector.query.evaluate_within(env, base.clone().seed(), descent);
                while let Some(extension) = inner.next().await {
                    let extension = extension?;
                    produced = true;
                    yield extension;
                }
            }

            // Set-widening: the entity has no such fact, and nothing
            // the row binds was compared with one (a bound value with
            // no matching fact is a mismatch, not absence).
            if !produced && !compared {
                let mut fallback = base;
                fallback.bind_absent(&is_term)?;
                fallback.bind_absent(&cause_term)?;
                // A layer an earlier premise bound is the layer read,
                // which found nothing there: it stays as it was bound.
                if !fallback.contains(&layer_term) {
                    fallback.bind_absent(&layer_term)?;
                }
                fallback.bind_absent(&deduced_term)?;
                yield fallback;
            }
        }
    }
}

/// What a row says of the fact an optional read looks for, before it looks.
struct Held {
    /// The row binds a value, a cause or a `deduced:` that a fact found is
    /// compared with.
    compared: bool,
    /// The row claims there is no fact: it holds missing what this read binds
    /// of one (its value, its layer, its cause or whether it was deduced), as
    /// another read that found nothing leaves them.
    claimed_absent: bool,
}

impl OptionalAttributeQuery {
    /// What `row` says of the fact this read looks for.
    fn held(&self, row: &Match) -> Held {
        let is = self.query.is();
        let cause: Term<Any> = Term::<Any>::from(self.query.cause());
        let deduced: Term<Any> = Term::<Any>::from(self.query.deduced());
        let layer: Term<Any> = Term::<Any>::from(self.query.layer());
        Held {
            compared: row.is_present(is)
                || [&cause, &deduced]
                    .into_iter()
                    .any(|term| term.name().is_some() && row.is_present(term)),
            claimed_absent: [is, &layer, &cause, &deduced]
                .into_iter()
                .filter_map(Term::name)
                .any(|name| row.absent(name)),
        }
    }

    /// The scan of stored facts this read makes for `row`, to be asked for
    /// ahead of its turn. `None` where it makes none.
    fn probe(&self, row: &Match) -> Option<Selector<Constrained>> {
        match self.held(row) {
            Held {
                claimed_absent: false,
                ..
            } => self.query.probe(row),
            Held { compared: true, .. } => None,
            _ => self.contradiction(self.query.is(), row).probe(row),
        }
    }

    /// The read that finds a value where one `is` stands for is there to be
    /// found: of the type `is` is read as, and of the cause and the `deduced`
    /// this read says, so that a row is held against what this read finds and
    /// not against every fact of the relation. A variable of either stays
    /// blank: `row` binds it to no value, and may hold it absent. A layer `row`
    /// holds absent, as another read that found nothing leaves it, is a variable
    /// `row` does not hold: this read finds the values stored or deduced in any
    /// layer. Of no type, any such fact is one, and none has to be elected: a
    /// read elects among the facts it asks for.
    fn contradiction(&self, is: &Term<Any>, row: &Match) -> DynamicAttributeQuery {
        let query = &self.query;
        let layer = match query.layer() {
            Term::Variable {
                name: Some(name), ..
            } if row.absent(name) => Term::var(LAYER),
            layer => layer.clone(),
        };
        let (value, cardinality) = match is.kind() {
            Some(kind) => (
                Term::<Any>::blank().with_kind(kind.required()),
                query.cardinality(),
            ),
            None => (Term::blank(), Cardinality::Many),
        };
        let probe = DynamicAttributeQuery::new(
            query.the().clone(),
            query.of().clone(),
            value,
            said(query.cause()),
            Some(cardinality),
        )
        .with_layer(layer)
        .with_deduced(said(query.deduced()));
        match query.ranking() {
            Some(pick) if is.kind().is_some() => probe.ranked(pick.clone()),
            _ => probe,
        }
    }
}

/// The variable for the layer of a read made to see whether a claimed absence
/// holds. No variable an author writes has a `~` in its name.
const LAYER: &str = "~in";

/// `term` where it is a constant, else a blank.
fn said<T: Typed + Clone>(term: &Term<T>) -> Term<T> {
    match term {
        Term::Constant(_) => term.clone(),
        Term::Variable { .. } => Term::blank(),
    }
}

impl Application for OptionalAttributeQuery {
    type Conclusion = Claim;

    fn evaluate<'a, Env, M: Selection + 'a>(self, selection: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate(env, selection)
    }

    fn realize(&self, input: Match) -> Result<Claim, EvaluationError> {
        self.query.realize(input)
    }

    fn binds(&self) -> Option<Vec<&str>> {
        self.query.binds()
    }
}

impl Display for OptionalAttributeQuery {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "maybe {}", self.query)
    }
}

impl From<OptionalAttributeQuery> for Proposition {
    fn from(query: OptionalAttributeQuery) -> Self {
        Proposition::OptionalAttribute(Box::new(query))
    }
}

impl From<OptionalAttributeQuery> for Premise {
    fn from(query: OptionalAttributeQuery) -> Self {
        Premise::Assert(Proposition::OptionalAttribute(Box::new(query)))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::Binding;
    use crate::attribute::query::all::CAUSE;
    use crate::rule::DeductiveRuleDescriptor;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use crate::{Type, Value};
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use std::collections::BTreeSet;

    fn optional_nickname() -> OptionalAttributeQuery {
        OptionalAttributeQuery::new(
            Term::from(the!("person/nickname")),
            Term::<Entity>::var("person"),
            Term::<String>::var("nickname").into(),
            Term::blank(),
            Some(Cardinality::One),
        )
    }

    /// Rules by which the nickname of a person is their handle too.
    fn handles_are_nicknames() -> anyhow::Result<RuleRegistry> {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "value": { "the": "person/nickname" } } },
            "when": [{
                "assert": { "with": { "value": { "the": "person/handle" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            }]
        }))?;
        let mut rules = RuleRegistry::new();
        rules.register(rule.compile()?)?;
        Ok(rules)
    }

    /// The schema declares the left-join contract: hard-required
    /// entity, set-widened value and cause slots, while the wrapped
    /// lookup stays scalar.
    #[dialog_common::test]
    fn it_widens_schema_but_keeps_inner_scalar() {
        let maybe = optional_nickname();

        let schema = maybe.schema();
        let of = schema.get("of").expect("of field");
        assert_eq!(of.requirement, Requirement::required());
        let is = schema.get("is").expect("is field");
        assert!(is.content_type.as_ref().expect("is kind").is_optional());
        assert!(
            is.content_type
                .as_ref()
                .expect("is kind")
                .primitive_part()
                .contains(Type::String),
            "widening preserves the inner value type"
        );

        // The wrapped lookup is scalar: its own schema does not widen.
        let inner = maybe.query().schema();
        let inner_is = inner.get("is").expect("inner is field");
        assert!(
            !inner_is.content_type.as_ref().expect("kind").is_optional(),
            "the associative layer stays scalar"
        );
    }

    /// Present fact: the row extends with the Present value, no
    /// fallback.
    #[dialog_common::test]
    async fn it_passes_present_fact_through() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let mut input = Match::new();
        input.bind(&Term::var("person"), Value::Entity(alice))?;

        let results: Vec<Match> =
            Selection::try_vec(optional_nickname().evaluate(&source, input.seed())).await?;
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].lookup(&Term::var("nickname"))?,
            Binding::Present(Value::String("Ali".into()))
        );
        Ok(())
    }

    /// Missing fact: one fallback row with the value bound Absent.
    #[dialog_common::test]
    async fn it_yields_absent_fallback_on_miss() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let bob = Entity::new()?;
        let mut input = Match::new();
        input.bind(&Term::var("person"), Value::Entity(bob))?;

        let results: Vec<Match> =
            Selection::try_vec(optional_nickname().evaluate(&source, input.seed())).await?;
        assert_eq!(results.len(), 1, "set-widening yields one fallback row");
        assert_eq!(results[0].lookup(&Term::var("nickname"))?, Binding::Absent);
        Ok(())
    }

    /// An optional read in a layer an earlier premise bound, `maybe
    /// (person/nickname ?person ?nickname in: ?where)` with `?where`
    /// bound to `memory:`, where the entity holds nothing in that layer:
    /// one fallback row, the value Absent and `?where` still the layer it
    /// was bound to. Before, binding `?where` Absent over the bound layer
    /// failed with `EvaluationError::Assignment`.
    #[dialog_common::test]
    async fn it_keeps_a_bound_layer_on_a_miss() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let bob = Entity::new()?;
        let memory: Entity = "memory:".parse()?;
        let mut input = Match::new();
        input.bind(&Term::var("person"), Value::Entity(bob))?;
        input.bind(&Term::var("where"), Value::Entity(memory.clone()))?;

        let read = optional_nickname().with_layer(Term::var("where"));
        let results: Vec<Match> = Selection::try_vec(read.evaluate(&source, input.seed())).await?;
        assert_eq!(results.len(), 1, "set-widening yields one fallback row");
        assert_eq!(results[0].lookup(&Term::var("nickname"))?, Binding::Absent);
        assert_eq!(
            results[0].lookup(&Term::var("where"))?,
            Binding::Present(Value::Entity(memory))
        );
        Ok(())
    }

    /// A pinned Present value with no matching fact is a mismatch,
    /// not absence: zero rows, no fallback.
    #[dialog_common::test]
    async fn it_treats_pinned_value_mismatch_as_filter() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let mut input = Match::new();
        input.bind(&Term::var("person"), Value::Entity(alice))?;
        input.bind(&Term::var("nickname"), Value::String("Al".into()))?;

        let results: Vec<Match> =
            Selection::try_vec(optional_nickname().evaluate(&source, input.seed())).await?;
        assert_eq!(
            results.len(),
            0,
            "value mismatch filters; no phantom Absent"
        );
        Ok(())
    }

    /// A row claiming Absent passes only when the entity truly has
    /// no fact; an existing fact contradicts the claim.
    #[dialog_common::test]
    async fn it_checks_claimed_absence_against_facts() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("person/nickname")
                    .of(alice.clone())
                    .is("Ali".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let mut claims_absent_alice = Match::new();
        claims_absent_alice.bind(&Term::var("person"), Value::Entity(alice))?;
        claims_absent_alice.bind_absent(&Term::var("nickname"))?;
        let results: Vec<Match> =
            Selection::try_vec(optional_nickname().evaluate(&source, claims_absent_alice.seed()))
                .await?;
        assert_eq!(results.len(), 0, "a fact contradicts the claimed absence");

        let mut claims_absent_bob = Match::new();
        claims_absent_bob.bind(&Term::var("person"), Value::Entity(bob))?;
        claims_absent_bob.bind_absent(&Term::var("nickname"))?;
        let results: Vec<Match> =
            Selection::try_vec(optional_nickname().evaluate(&source, claims_absent_bob.seed()))
                .await?;
        assert_eq!(results.len(), 1, "no fact confirms the claimed absence");
        Ok(())
    }

    /// A fact the read does not take, of another type, is none it finds, so it
    /// contradicts no claimed absence. A read of any type finds it. A row that
    /// claims nothing learns the same of the read, whatever facts there are.
    #[dialog_common::test]
    async fn it_checks_claimed_absence_against_what_it_reads() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let (named, numbered, both) = (Entity::new()?, Entity::new()?, Entity::new()?);
        let nickname = |of: &Entity| the!("person/nickname").of(of.clone());
        branch
            .transaction()
            .assert(nickname(&named).is("Ali".to_string()))
            .assert(nickname(&numbered).is(5u32))
            .assert(nickname(&both).is("Ali".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch
            .transaction()
            .assert(nickname(&both).is(5u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        for (of, is, missing) in [
            (&named, Term::<String>::var("nickname").into(), Some(false)),
            (&named, Term::<u32>::var("nickname").into(), Some(true)),
            (
                &numbered,
                Term::<String>::var("nickname").into(),
                Some(true),
            ),
            (&numbered, Term::<u32>::var("nickname").into(), Some(false)),
            (&numbered, Term::<Any>::var("nickname"), Some(false)),
            (&both, Term::<String>::var("nickname").into(), None),
            (&both, Term::<u32>::var("nickname").into(), None),
            (&both, Term::<Any>::var("nickname"), Some(false)),
        ] {
            for cardinality in [Cardinality::One, Cardinality::Many] {
                let read = OptionalAttributeQuery::new(
                    Term::from(the!("person/nickname")),
                    Term::<Entity>::var("person"),
                    is.clone(),
                    Term::blank(),
                    Some(cardinality),
                );
                let mut row = Match::new();
                row.bind(&Term::var("person"), Value::Entity(of.clone()))?;
                let mut claims = row.clone();
                claims.bind_absent(&Term::var("nickname"))?;
                let found: Vec<Match> =
                    Selection::try_vec(read.clone().evaluate(&source, row.seed())).await?;
                let absent = found[0].absent("nickname");
                assert!(missing.is_none_or(|missing| missing == absent), "{read}");
                let kept: Vec<Match> =
                    Selection::try_vec(read.clone().evaluate(&source, claims.seed())).await?;
                assert_eq!(kept.len(), usize::from(absent), "{read}");
            }
        }
        Ok(())
    }

    /// A read that says whether a fact is deduced, or its cause, finds no
    /// other fact, so no other contradicts a claimed absence.
    #[dialog_common::test]
    async fn it_checks_claimed_absence_against_the_facts_it_asks_for() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let (written, deduced, both) = (Entity::new()?, Entity::new()?, Entity::new()?);
        let nickname = |of: &Entity| the!("person/nickname").of(of.clone());
        let handle = |of: &Entity| the!("person/handle").of(of.clone());
        branch
            .transaction()
            .assert(nickname(&written).is(5u32))
            .assert(handle(&deduced).is("Ali".to_string()))
            .assert(handle(&both).is("Ali".to_string()))
            .assert(nickname(&both).is(5u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let rules = handles_are_nicknames()?;
        let source = TestEnv::new(&branch, &operator, rules);

        // Every fact has the one cause.
        let causes = [Some(CAUSE.to_vec()), Some(vec![1; 32]), None];
        let mut seen = BTreeSet::new();
        for of in [&written, &deduced, &both] {
            let mut row = Match::new();
            row.bind(&Term::var("person"), Value::Entity(of.clone()))?;
            let mut claims = row.clone();
            claims.bind_absent(&Term::var("nickname"))?;
            let asks = causes.iter().flat_map(|cause| {
                [None, Some(true), Some(false)]
                    .into_iter()
                    .flat_map(move |whether| {
                        [Cardinality::One, Cardinality::Many]
                            .map(|cardinality| (cause, whether, cardinality))
                    })
            });
            for (cause, whether, cardinality) in asks {
                for is in [
                    Term::<Any>::var("nickname"),
                    Term::<String>::var("nickname").into(),
                    Term::<u32>::var("nickname").into(),
                ] {
                    let read = OptionalAttributeQuery::new(
                        Term::from(the!("person/nickname")),
                        Term::<Entity>::var("person"),
                        is,
                        cause
                            .clone()
                            .map_or_else(Term::blank, |cause| Term::Constant(cause.into())),
                        Some(cardinality),
                    )
                    .with_deduced(
                        whether.map_or_else(Term::blank, |whether| Term::Constant(whether.into())),
                    );
                    let found: Vec<Match> =
                        Selection::try_vec(read.clone().evaluate(&source, row.clone().seed()))
                            .await?;
                    let absent = found[0].absent("nickname");
                    let kept: Vec<Match> =
                        Selection::try_vec(read.clone().evaluate(&source, claims.clone().seed()))
                            .await?;
                    assert_eq!(kept.len(), usize::from(absent), "{read}");
                    seen.insert((whether, absent));
                }
            }
        }
        assert_eq!(seen.len(), 6, "each is found and not found: {seen:?}");
        Ok(())
    }

    /// Two reads of one value answer the same whichever runs first, where one
    /// finds nothing too: a row that claims the value absent learns of the
    /// other what a row that says nothing learns. Each says a cause, a
    /// `deduced` and a layer by a constant, a blank or a variable, which an
    /// earlier premise bound to what a fact has, to what none has, or not.
    #[dialog_common::test]
    async fn it_answers_two_reads_the_same_in_either_order() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let [neither, written, deduced, both] = [(); 4].map(|()| Entity::new().expect("an entity"));
        let nickname = |of: &Entity| the!("person/nickname").of(of.clone()).is("Al".to_string());
        let handle = |of: &Entity| the!("person/handle").of(of.clone()).is("Ali".to_string());
        branch
            .transaction()
            .assert(nickname(&written))
            .assert(handle(&deduced))
            .assert(handle(&both))
            .assert(nickname(&both))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, handles_are_nicknames()?);

        let known = Value::Bytes(CAUSE.to_vec());
        let other = Value::Bytes(vec![1; 32]);
        let memory: Entity = "memory:".parse()?;
        let channel: Entity = "channel:".parse()?;
        let mut reads = Vec::new();
        for cause in [
            Term::blank(),
            Term::var("cause"),
            Term::Constant(CAUSE.to_vec().into()),
            Term::Constant(vec![1; 32].into()),
        ] {
            for whether in [
                Term::blank(),
                Term::var("deduced"),
                Term::Constant(true.into()),
                Term::Constant(false.into()),
            ] {
                for layer in [
                    Term::blank(),
                    Term::var("layer"),
                    Term::Constant(channel.clone().into()),
                    Term::Constant(memory.clone().into()),
                ] {
                    reads.push(
                        OptionalAttributeQuery::new(
                            Term::from(the!("person/nickname")),
                            Term::<Entity>::var("person"),
                            Term::<String>::var("nickname").into(),
                            cause.clone(),
                            Some(Cardinality::One),
                        )
                        .with_deduced(whether.clone())
                        .with_layer(layer),
                    );
                }
            }
        }
        // What the row holds first: nothing, one value, or one of them missing,
        // as a third read that found nothing leaves it.
        let starts = [
            None,
            Some(("cause", Some(known))),
            Some(("cause", Some(other))),
            Some(("deduced", Some(Value::Boolean(true)))),
            Some(("deduced", Some(Value::Boolean(false)))),
            Some(("layer", Some(Value::Entity(channel)))),
            Some(("layer", Some(Value::Entity(memory)))),
            Some(("nickname", None)),
            Some(("cause", None)),
            Some(("deduced", None)),
            Some(("layer", None)),
        ];
        let mut seen = BTreeSet::new();
        for of in [&neither, &written, &deduced, &both] {
            for start in &starts {
                let mut row = Match::new();
                row.bind(&Term::var("person"), Value::Entity(of.clone()))?;
                match start {
                    Some((name, Some(value))) => row.bind(&Term::var(*name), value.clone())?,
                    Some((name, None)) => row.bind_absent(&Term::var(*name))?,
                    None => {}
                }
                for (at, one) in reads.iter().enumerate() {
                    for two in &reads[at + 1..] {
                        let mut answers = Vec::new();
                        for (first, second) in [(one, two), (two, one)] {
                            let rows = first.clone().evaluate(&source, row.clone().seed());
                            let rows = second.clone().evaluate(&source, rows);
                            let mut told: Vec<String> = Selection::try_vec(rows)
                                .await?
                                .iter()
                                .map(|row| {
                                    ["nickname", "cause", "deduced", "layer"]
                                        .map(|name| {
                                            format!("{:?}", row.lookup(&Term::var(name)).ok())
                                        })
                                        .join(" ")
                                })
                                .collect();
                            told.sort();
                            answers.push(told);
                        }
                        assert_eq!(answers[0], answers[1], "{start:?} {one} {two}");
                        seen.insert(answers[0].len());
                    }
                }
            }
        }
        // The person with both a written nickname and a deduced one has a row
        // of each where `deduced` is a variable.
        assert_eq!(seen, BTreeSet::from([0, 1, 2]));
        Ok(())
    }

    /// A `Cardinality::Many` left-join: every fact extends the row
    /// (one output row per fact), and a miss still yields exactly
    /// one `Absent` row; set-widening is about the *entity*, not
    /// the fact count.
    #[dialog_common::test]
    async fn it_left_joins_cardinality_many_fields() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(the!("person/alias").of(alice.clone()).is("Ali".to_string()))
            .assert(
                the!("person/alias")
                    .of(alice.clone())
                    .is("Allie".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let aliases = OptionalAttributeQuery::new(
            Term::from(the!("person/alias")),
            Term::<Entity>::var("person"),
            Term::<String>::var("alias").into(),
            Term::blank(),
            Some(Cardinality::Many),
        );

        let mut alice_row = Match::new();
        alice_row.bind(&Term::var("person"), Value::Entity(alice))?;
        let results: Vec<Match> =
            Selection::try_vec(aliases.clone().evaluate(&source, alice_row.seed())).await?;
        assert_eq!(results.len(), 2, "every alias extends the row");

        let mut bob_row = Match::new();
        bob_row.bind(&Term::var("person"), Value::Entity(bob))?;
        let results: Vec<Match> =
            Selection::try_vec(aliases.evaluate(&source, bob_row.seed())).await?;
        assert_eq!(results.len(), 1, "a miss yields exactly one fallback row");
        assert_eq!(results[0].lookup(&Term::var("alias"))?, Binding::Absent);
        Ok(())
    }

    /// Positive-polarity counterpart of Absent-matches-nothing: a
    /// scalar scan whose value variable arrives bound `Absent` (from
    /// an upstream left-join) filters the row instead of scanning
    /// unconstrained or aborting the stream.
    #[dialog_common::test]
    async fn it_filters_scalar_scan_over_absent_binding() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let club = Entity::new()?;
        branch
            .transaction()
            .assert(the!("club/banned").of(club.clone()).is("Ali".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let scan = DynamicAttributeQuery::new(
            Term::from(the!("club/banned")),
            Term::blank(),
            Term::<String>::var("nickname").into(),
            Term::blank(),
            Some(Cardinality::One),
        );

        let mut row = Match::new();
        row.bind(&Term::var("person"), Value::Entity(alice))?;
        row.bind_absent(&Term::var("nickname"))?;

        let results: Vec<Match> =
            Selection::try_vec(Application::evaluate(scan, row.seed(), &source)).await?;
        assert_eq!(
            results.len(),
            0,
            "an Absent binding matches nothing in a scalar slot"
        );
        Ok(())
    }

    /// An unbound entity is a planner-contract violation surfaced as
    /// an error, never a phantom row.
    #[dialog_common::test]
    async fn it_errors_on_unbound_entity() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let results =
            Selection::try_vec(optional_nickname().evaluate(&source, Match::new().seed())).await;
        assert!(results.is_err(), "unbound entity must error");
        Ok(())
    }
}
