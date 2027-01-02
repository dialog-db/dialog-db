use std::fmt::{self, Display};

use super::proposition::Proposition;
use crate::{Environment, Parameters, Requirement, Schema};
use serde::{Deserialize, Serialize};

/// Cost overhead added for negation operations (checking non-existence)
pub const NEGATION_OVERHEAD: usize = 100;

/// A negated proposition used inside [`Premise::Unless`](crate::Premise::Unless).
///
/// During query evaluation a `Negation` acts as a filter: for each incoming
/// [`Match`](crate::selection::Match), the wrapped [`Proposition`] is
/// evaluated. If it produces *any* results the match is discarded; if it
/// produces *no* results the match passes through unchanged.
///
/// Negations never bind new variables; they only constrain existing ones.
/// The planner accounts for this by never adding a negation's parameters to
/// the `binds` set of an [`Candidate`](crate::planner::Candidate).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Negation(pub Proposition);

impl Negation {
    /// Create a negation wrapping the given application
    pub fn not(application: Proposition) -> Self {
        Negation(application)
    }

    /// Estimate the cost of this negation given the current environment.
    /// Negation adds overhead to the underlying application's cost.
    /// Returns None if the underlying application cannot be executed.
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        let Negation(application) = self;
        application
            .estimate(env)
            .map(|cost| cost + NEGATION_OVERHEAD)
    }

    /// Returns the parameters of the underlying application
    pub fn parameters(&self) -> Parameters {
        let Negation(application) = self;
        application.parameters()
    }

    /// Returns schema for negation - all parameters become required
    /// because negation can't run until all terms are bound.
    /// Exception: blank terms don't need to be bound.
    pub fn schema(&self) -> Schema {
        let Negation(application) = self;
        let mut schema = application.schema();
        let params = application.parameters();

        // Convert all parameters: non-blank become required, blank become optional
        for (name, constraint) in schema.iter_mut() {
            if let Some(term) = params.get(name) {
                constraint.requirement = if term.is_blank() {
                    // Blank terms are wildcards - mark as optional so they don't block planning
                    Requirement::Optional
                } else {
                    // Non-blank terms must be bound before negation can run
                    Requirement::Required(None)
                };
            }
        }

        schema
    }
}

impl Display for Negation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Negation(application) = self;
        write!(f, "! {}", application)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::Negation;
    use crate::error::EvaluationError;
    use crate::planner::{Conjunction, Planner};
    use crate::rule::DeduceDescriptor;
    use crate::selection::Match;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::types::Any;
    use crate::{Environment, Premise, Proposition, Term, Value, the};
    use dialog_corpus::Entity;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use futures_util::{TryStreamExt, stream};

    /// Lower a single negated premise to its compiled `Plan` and
    /// evaluate it. Negation requires its variables bound, so the
    /// planning scope declares them; the filter behavior under test
    /// lives on `Plan::Negate`.
    fn plan_negation(premise: Premise, vars: &[&str]) -> Conjunction {
        let mut scope = Environment::new();
        for var in vars {
            scope.add(*var);
        }
        Planner::from(vec![premise])
            .plan(&scope)
            .expect("negation over bound vars should plan")
    }

    #[dialog_common::test]
    async fn it_passes_match_when_negated_equality_not_satisfied() -> Result<(), EvaluationError> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await.unwrap();
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        // a=1, b=2 → equality finds no match → negation keeps the match
        let a = Term::<String>::var("a");
        let b = Term::<String>::var("b");
        let plan = plan_negation(!a.clone().is(b.clone()), &["a", "b"]);

        let mut input = Match::new();
        input.bind(&Term::<Any>::from(&a), Value::from("1".to_string()))?;
        input.bind(&Term::<Any>::from(&b), Value::from("2".to_string()))?;

        let results: Vec<Match> = plan.evaluate(input.seed(), &source).try_collect().await?;

        assert_eq!(
            results.len(),
            1,
            "Match where a != b should pass through negated equality"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_filters_match_when_negated_equality_satisfied() -> Result<(), EvaluationError> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await.unwrap();
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let a = Term::<String>::var("a");
        let b = Term::<String>::var("b");
        let plan = plan_negation(!a.clone().is(b.clone()), &["a", "b"]);

        let mut input = Match::new();
        input.bind(&Term::<Any>::from(&a), Value::from("1".to_string()))?;
        input.bind(&Term::<Any>::from(&b), Value::from("1".to_string()))?;

        let results: Vec<Match> = plan.evaluate(input.seed(), &source).try_collect().await?;

        assert_eq!(
            results.len(),
            0,
            "Match where a == b should be filtered out by negated equality"
        );

        Ok(())
    }

    /// The look-ups of a negated concept do not wait for the reads of its
    /// relations that go on beside them: where a relation is large and the
    /// rest of it never comes, the look-ups answer.
    #[dialog_common::test]
    async fn it_answers_from_the_look_ups_where_a_read_beside_them_stalls() -> anyhow::Result<()> {
        const ASKED: usize = 40;
        // More than the 16 rows for each asked from which on they are
        // looked up.
        const STALLED: usize = ASKED * 16 + 1;
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        for at in 0..STALLED * 2 {
            let of: Entity = format!("id:{at:05}").parse()?;
            transaction = transaction.assert(the!("card/a").of(of.clone()).is(5u32));
            if !at.is_multiple_of(4) {
                transaction = transaction.assert(the!("card/c").of(of).is(3u32));
            }
        }
        transaction.commit().publish().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        source.stall_after(STALLED);

        let both: Proposition = serde_json::from_value(serde_json::json!({
            "assert": { "with": {
                "a": { "the": "card/a", "cardinality": "many" },
                "c": { "the": "card/c", "cardinality": "many" }
            } },
            "where": { "this": { "?": { "name": "this" } }, "a": 5, "c": 3 }
        }))?;
        let plan = plan_negation(Premise::Unless(Negation(both)), &["this"]);
        // The last ones by entity, which no stalled read reaches.
        let seeds = (STALLED * 2 - ASKED..STALLED * 2)
            .map(|at| {
                let mut seed = Match::new();
                let this: Entity = format!("id:{at:05}").parse()?;
                seed.bind(&Term::<Any>::var("this"), Value::Entity(this))?;
                Ok(Ok(seed))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let kept: Vec<Match> = plan
            .evaluate(stream::iter(seeds), &source)
            .try_collect()
            .await?;
        assert_eq!(kept.len(), ASKED / 4);
        Ok(())
    }

    /// How the rules of a chain are written, each deriving a relation from
    /// `p/a` where facts of the relations after it do not hold.
    #[derive(Clone, Copy, Debug)]
    enum Chain {
        /// Not the next relation with `p/yes`.
        Plain,
        /// The same, and a second rule beside each, which reads what
        /// nothing holds.
        Alternatives,
        /// The same, and the last rule reads the first relation again.
        Closed,
        /// Not the next with `p/yes`, nor the next with `p/some`.
        Twice,
        /// Not the next with `p/yes`, nor the one after it with `p/yes`.
        Skipping,
        /// Not the next with the one after it.
        Diamond,
        /// Not the next with `p/yes` and `p/some`.
        Three,
        /// Every other rule negates the next relation alone.
        SingleBetween,
        /// Every other rule reads the next relation, and negates nothing.
        PositiveBetween,
    }

    /// The facts read to answer the first of a `chain` of `length`
    /// relations, all of it.
    async fn facts_read(chain: Chain, length: usize) -> anyhow::Result<usize> {
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let read = |the: &str| {
            serde_json::json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                "where": { "of": var("x"), "is": var("a") }
            })
        };
        // A concept of each of `relations`, all of the one value.
        let fact = |relations: &[&str]| {
            let mut with = serde_json::Map::new();
            let mut terms = serde_json::Map::from_iter([("this".to_string(), var("x"))]);
            for (at, the) in relations.iter().enumerate() {
                let field = serde_json::json!({ "the": the, "cardinality": "many" });
                with.insert(format!("f{at}"), field);
                terms.insert(format!("f{at}"), var("a"));
            }
            serde_json::json!({ "assert": { "with": with }, "where": terms })
        };
        let mut rules = RuleRegistry::new();
        for at in 0..length {
            let after = |step: usize| match (at + step < length, chain) {
                (true, _) => format!("nots/r{}", at + step),
                (false, Chain::Closed) => "nots/r0".to_string(),
                (false, _) => "p/none".to_string(),
            };
            let (next, second) = (after(1), after(2));
            let between = !at.is_multiple_of(2);
            let mut from = "p/a";
            let unless = match chain {
                Chain::Twice => vec![fact(&[&next, "p/yes"]), fact(&[&next, "p/some"])],
                Chain::Skipping => vec![fact(&[&next, "p/yes"]), fact(&[&second, "p/yes"])],
                Chain::Diamond => vec![fact(&[&next, &second])],
                Chain::Three => vec![fact(&[&next, "p/yes", "p/some"])],
                Chain::SingleBetween if between => vec![fact(&[&next])],
                Chain::PositiveBetween if between => {
                    if at + 1 < length {
                        from = &next;
                    }
                    Vec::new()
                }
                _ => vec![fact(&[&next, "p/yes"])],
            };
            let head = serde_json::json!([{
                "attribute": { "the": format!("nots/r{at}"), "cardinality": "many" },
                "of": var("x"),
                "is": var("a")
            }]);
            let mut rule = serde_json::json!({ "deduce": head, "when": [read(from)] });
            if !unless.is_empty() {
                rule["unless"] = serde_json::json!(unless);
            }
            rules.register(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)?;
            if matches!(chain, Chain::Alternatives) {
                let beside = serde_json::json!({ "deduce": head, "when": [read("p/none")] });
                rules.register(serde_json::from_value::<DeduceDescriptor>(beside)?.compile()?)?;
            }
        }
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        // Enough that each relation is read whole.
        for at in 0..24 {
            let of: Entity = format!("id:{at:05}").parse()?;
            transaction = transaction.assert(the!("p/a").of(of.clone()).is(5u32));
            if at < 12 {
                transaction = transaction.assert(the!("p/some").of(of.clone()).is(5u32));
            }
            if at < 20 {
                transaction = transaction.assert(the!("p/yes").of(of).is(5u32));
            }
        }
        transaction.commit().publish().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, rules);
        let first: Proposition = serde_json::from_value(serde_json::json!({
            "assert": { "with": { "a": { "the": "nots/r0", "cardinality": "many" } } },
            "where": { "this": var("x"), "a": var("a") }
        }))?;
        let plan = Planner::from(vec![Premise::Assert(first)]).plan(&Environment::new())?;
        plan.evaluate(Match::new().seed(), &source)
            .try_collect::<Vec<Match>>()
            .await?;
        Ok(source.streamed())
    }

    /// The outermost negation of several relations asks for each by itself,
    /// and for some of them twice. None below it does, whatever lies between
    /// the two, so a chain of rules reads a fixed number of facts more than
    /// where none does, however long it is and however its rules branch.
    ///
    /// Counted here and not in `dialog-repository`, whose tests count what
    /// reaches the storage: a relation read again is answered there from
    /// what is held, so any number of reads counts as one.
    #[dialog_common::test]
    async fn it_reads_a_chain_of_negated_facts_in_step_with_its_length() -> anyhow::Result<()> {
        /// How many facts more than undivided any chain may read.
        const MOST_MORE: usize = 20;
        for (chain, undivided) in [
            (Chain::Plain, [144, 304, 464, 624]),
            (Chain::Alternatives, [144, 304, 464, 624]),
            (Chain::Closed, [124, 284, 444, 604]),
            (Chain::Twice, [192, 832, 3200, 12480]),
            (Chain::Skipping, [264, 1024, 6384, 29064]),
            (Chain::Diamond, [120, 984, 6888, 47352]),
            (Chain::Three, [140, 284, 428, 572]),
            (Chain::SingleBetween, [128, 256, 384, 512]),
            (Chain::PositiveBetween, [104, 184, 264, 344]),
        ] {
            for (length, undivided) in [4, 8, 12, 16].into_iter().zip(undivided) {
                let read = facts_read(chain, length).await?;
                assert!(
                    read <= undivided + MOST_MORE,
                    "{chain:?} of {length} rules reads {read} facts, {undivided} undivided"
                );
            }
        }
        Ok(())
    }
}
