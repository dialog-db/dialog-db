//! [`Branch::rule_of`](dialog_repository::Branch::rule_of): the rule that a
//! stored definition is, for a caller that read the definition itself.

use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::DeductiveRule;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_repository::RuleError;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A rule: whoever has a fact of `attribute` is an employee of that name.
fn employee_from(attribute: &str) -> anyhow::Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": attribute, "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

#[dialog_common::test]
async fn it_gives_the_rule_a_definition_is() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let (rule, other) = (
        employee_from("org/person-name")?,
        employee_from("org/staff-name")?,
    );
    let body = rule.stored();
    for _ in 0..2 {
        // Its variables are spelled as they are stored, so it is told by its
        // entity and its body.
        let given = branch.rule_of(&rule.this(), &body)?;
        assert_eq!(given.this(), rule.this());
        assert_eq!(given.stored(), body);
        // What another entity holds is no rule of it, kept or not.
        let refused = branch.rule_of(&other.this(), &body);
        assert!(matches!(refused, Err(RuleError::Forged)), "{refused:?}");
    }
    let text = Value::String("no rule".into());
    let refused = branch.rule_of(&"id:text".parse::<Entity>()?, &text);
    assert!(
        matches!(refused, Err(RuleError::Undecodable { .. })),
        "{refused:?}"
    );
    Ok(())
}
