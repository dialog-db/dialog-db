//! Which queries of premises are asked for some entities alone, and which
//! only as a whole.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Entity;
use serde_json::json;

use super::PremiseQuery;
use crate::query::{Application as _, Restriction};
use crate::{Premise, Proposition};

/// `?task` and its owner.
fn owners() -> Result<PremiseQuery> {
    let read: Proposition = serde_json::from_value(json!({
        "assert": { "the": { "symbol:": "task/owner" }, "cardinality": "many" },
        "where": { "of": { "?": { "name": "task" } }, "is": { "?": { "name": "who" } } }
    }))?;
    Ok(PremiseQuery::new(vec![Premise::Assert(read)], ["who"])?)
}

/// A query that names its entity is restricted to one, and to many at once. One
/// restricted already keeps to its own: another entity has none of its rows.
#[dialog_common::test]
fn it_restricts_a_query_to_the_entities_it_is_asked_for() -> Result<()> {
    let tasks: [Entity; 3] = ["task:1".parse()?, "task:2".parse()?, "task:3".parse()?];
    let [first, second, third] = &tasks;
    let query = owners()?.this("task")?;
    for restricted in [
        query.restrict_to_each(&tasks[..2]).expect("the two"),
        match query.restrict(first) {
            Restriction::Scoped(restricted) => restricted,
            _ => panic!("the first alone"),
        },
    ] {
        assert!(matches!(restricted.restrict(first), Restriction::Scoped(_)));
        assert!(matches!(
            restricted.restrict(third),
            Restriction::Unaffected
        ));
        assert!(restricted.restrict_to_each(&tasks[1..]).is_none());
    }
    let both = query.restrict_to_each(&tasks[..2]).expect("the two");
    assert!(matches!(both.restrict(second), Restriction::Scoped(_)));
    Ok(())
}

/// A query that names no entity has no rows to tell apart by it.
#[dialog_common::test]
fn it_restricts_no_query_that_names_no_entity() -> Result<()> {
    let task: Entity = "task:1".parse()?;
    let query = owners()?;
    assert!(matches!(query.restrict(&task), Restriction::Unsupported));
    assert!(query.restrict_to_each(&[task]).is_none());
    Ok(())
}
