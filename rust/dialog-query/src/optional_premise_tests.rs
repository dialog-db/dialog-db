//! What a rule concludes from a premise that binds one of its concept's
//! optional fields, as compiled and as read back from its stored body.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::rule::deductive::DeductiveRule;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::types::Any;
use crate::{ConceptDescriptor, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;

/// A rule concluding `probe.view/name` from a premise that binds the
/// concept's optional `retired-at` to `?retired`; `reads` says whether
/// another premise reads `?retired` again.
fn rule(reads: bool) -> DeductiveRule {
    let mut when = vec![json!({
        "assert": { "with": {
            "name": { "the": "probe/name", "as": "text:" },
            "retired-at": { "the": "probe/retired-at", "as": "text:", "optional": true }
        } },
        "where": {
            "this": { "?": { "name": "this" } },
            "name": { "?": { "name": "name" } },
            "retired-at": { "?": { "name": "retired" } }
        }
    })];
    if reads {
        when.push(json!({
            "assert": { "with": {
                "name": { "the": "probe/name", "as": "text:" },
                "noted-at": { "the": "probe/noted-at", "as": "text:", "optional": true }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "noted-at": { "?": { "name": "retired" } }
            }
        }));
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "name": { "the": "probe.view/name", "as": "text:" } } },
        "when": when
    }))
    .expect("a rule descriptor");
    descriptor.compile().expect("the rule compiles")
}

/// The names `rule` concludes `probe.view/name` for, over a branch where
/// alice has a `retired-at` and bob has none.
async fn concluded(rule: DeductiveRule) -> anyhow::Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice = Entity::new()?;
    let bob = Entity::new()?;
    branch
        .transaction()
        .assert(the!("probe/name").of(alice.clone()).is("alice".to_string()))
        .assert(the!("probe/retired-at").of(alice).is("2026".to_string()))
        .assert(the!("probe/name").of(bob).is("bob".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut registry = RuleRegistry::new();
    registry.register(rule)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let head: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "name": { "the": "probe.view/name", "as": "text:" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let rows = ConceptQuery {
        terms,
        predicate: head,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let mut names = Vec::new();
    for row in rows {
        let Value::String(name) = row.lookup(&Term::<Any>::var("name"))?.content()? else {
            anyhow::bail!("a name is text");
        };
        names.push(name);
    }
    names.sort();
    Ok(names)
}

/// Binding an optional field to a variable reads the field set-widened:
/// an entity without it is concluded for, its variable `Absent`. So the
/// rule concludes for alice and bob, as 0.5.0 did. Read back from its
/// body, a rule concludes what it did as compiled, whether or not
/// anything reads the variable again.
///
/// This is the language's meaning, decided by the maintainer on
/// 2026-12-01: binding an optional field to a variable means present or
/// absent. A rule says presence explicitly, with a required field or an
/// attribute premise.
#[dialog_common::test]
async fn a_premise_binding_an_optional_field_concludes_with_or_without_it() -> anyhow::Result<()> {
    for reads in [false, true] {
        let compiled = rule(reads);
        let decoded = DeductiveRule::decode(&compiled.encode()).map_err(anyhow::Error::msg)?;
        let as_compiled = concluded(compiled).await?;
        let as_read_back = concluded(decoded).await?;
        if !reads {
            assert_eq!(as_compiled, vec!["alice", "bob"], "as compiled");
        }
        assert_eq!(
            as_read_back, as_compiled,
            "reads again: {reads}; as read back"
        );
    }
    Ok(())
}
