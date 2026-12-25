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

    /// How the rules of a chain of negated facts are written.
    #[derive(Clone, Copy, Debug)]
    enum Chain {
        /// One rule for each relation, the last read of what nothing holds.
        Plain,
        /// A second rule beside each, which reads what nothing holds.
        Alternatives,
        /// The last rule reads the first relation again.
        Closed,
    }

    /// The facts read to answer the first of a chain of `length` relations,
    /// each holding where a fact of two relations, one of them the next of
    /// the chain, does not.
    async fn facts_read(chain: Chain, length: usize) -> anyhow::Result<(usize, usize)> {
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let read = |the: &str| {
            serde_json::json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                "where": { "of": var("x"), "is": var("a") }
            })
        };
        let mut rules = RuleRegistry::new();
        for at in 0..length {
            let next = match (at + 1 == length, chain) {
                (false, _) => format!("nots/r{}", at + 1),
                (true, Chain::Closed) => "nots/r0".to_string(),
                (true, _) => "p/none".to_string(),
            };
            let head = serde_json::json!([{
                "attribute": { "the": format!("nots/r{at}"), "cardinality": "many" },
                "of": var("x"),
                "is": var("a")
            }]);
            let negated = serde_json::json!({
                "deduce": head,
                "when": [read("p/a")],
                "unless": [{
                    "assert": { "with": {
                        "next": { "the": next, "cardinality": "many" },
                        "held": { "the": "p/yes", "cardinality": "many" }
                    } },
                    "where": { "this": var("x"), "next": var("a"), "held": var("a") }
                }]
            });
            rules.register(serde_json::from_value::<DeduceDescriptor>(negated)?.compile()?)?;
            if matches!(chain, Chain::Alternatives) {
                let beside = serde_json::json!({ "deduce": head, "when": [read("p/none")] });
                rules.register(serde_json::from_value::<DeduceDescriptor>(beside)?.compile()?)?;
            }
        }
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        // Enough that each relation is read whole, and some that lack one.
        for at in 0..24 {
            let of: Entity = format!("id:{at:05}").parse()?;
            transaction = transaction.assert(the!("p/a").of(of.clone()).is(5u32));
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
        let rows: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        Ok((rows.len(), source.streamed()))
    }

    /// Each relation of a chain is read twice at most, however long the chain
    /// is: the outermost negation asks for its relations once more about the
    /// fewer candidates one of them leaves, and none below it does.
    ///
    /// Counted here and not in `dialog-repository`, whose tests count what
    /// reaches the storage: a relation read again is answered there from
    /// what is held, so any number of reads counts as one.
    #[dialog_common::test]
    async fn it_reads_a_chain_of_negated_facts_in_step_with_its_length() -> anyhow::Result<()> {
        // What `p/a` and `p/yes` hold.
        const EACH: usize = 24 + 20;
        for chain in [Chain::Plain, Chain::Alternatives, Chain::Closed] {
            for length in [5, 10, 20, 40] {
                let (rows, read) = facts_read(chain, length).await?;
                // Every other relation holds of each thing, from the last,
                // and the ones between only of what lacks `p/yes`. A closed
                // chain is broken at one rule, which says which are which.
                match chain {
                    Chain::Closed => assert!(matches!(rows, 0 | 4 | 24), "{length}: {rows}"),
                    _ => assert_eq!(rows, if length % 2 == 0 { 4 } else { 24 }, "{chain:?}"),
                }
                assert!(
                    read <= 2 * EACH * length,
                    "{chain:?} of {length}: {read} facts read"
                );
            }
        }
        Ok(())
    }
}
