//! A concept read cites the standing of what it reads under the caller's
//! variables, and only under them.
//!
//! A read of an attribute concept is evaluated as the attribute's own
//! relation, `{ this, is }`, and its inner row cites the fact it read
//! under the inner name `is`. The caller names the value something else,
//! `?other` here. When the caller's row already binds a variable of its
//! own named `is`, as a rule whose head is an attribute concept does
//! once its head operands are bound, the read must not cite its fact
//! under that variable: the read never bound it.
//!
//! The re-derivation of a retracted recursive row (`fixpoint::derivable`)
//! binds the head operands first and hit this: the head's `is` took the
//! standing of a link the body read, where a fresh evaluation has it
//! stand by the row it was joined from.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::planner::Planner;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::selection::Match;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{ConceptDescriptor, ConceptQuery, Entity, Environment, Parameters, Term, Value, the};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use futures_util::TryStreamExt as _;

#[dialog_common::test]
async fn it_cites_a_read_value_under_the_callers_variable_only() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let node = Entity::new()?;
    let before = Entity::new()?;
    branch
        .transaction()
        .assert(the!("outline/prev").of(node.clone()).is(before.clone()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let concept: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": { "before": { "the": "outline/prev", "as": "entity:" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("before".to_string(), Term::<Any>::var("other"));
    let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
        terms,
        predicate: concept,
    }));

    // The caller's row binds `this` and a variable of its own named
    // `is`, from no fact.
    let mut seed = Match::new();
    seed.bind(&Term::<Any>::var("this"), Value::Entity(node))?;
    seed.bind(
        &Term::<Any>::var("is"),
        Value::String("the caller's own".to_string()),
    )?;
    let mut scope = Environment::new();
    scope.add("this");
    scope.add("is");
    let plan = Planner::from(vec![premise]).plan(&scope)?;
    let env = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let rows: Vec<Match> = plan.evaluate(seed.seed(), &env).try_collect().await?;

    assert_eq!(rows.len(), 1, "the read finds the one link");
    assert!(
        rows[0].standing_of("other").is_some(),
        "the value read stands by its fact, under the caller's variable"
    );
    assert_eq!(
        rows[0].standing_of("is"),
        None,
        "the read never bound the caller's `is`, so it cites nothing under it"
    );
    Ok(())
}
