//! What an effect leaves of a cell where the number it writes is out of the
//! range of the type it writes it in (#1983). A number a type does not have
//! is no result for it, so nothing is written, and what the cell held stays.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::helpers::test_repo;
use crate::rules::Transient;
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::{ConceptDescriptor, ConceptQuery, InductiveRule, Parameters, Term, types::Any};
use serde_json::{Value as Json, json};

/// The types a number is read as; `None` reads a value of any type.
const READ: [Option<&str>; 9] = [
    None,
    Some("integer:"),
    Some("natural:"),
    Some("natural:8"),
    Some("natural:16"),
    Some("float:"),
    Some("decimal:"),
    Some("decimal:2"),
    Some("number:"),
];

/// The types a number is written as.
const WRITTEN: [&str; 7] = [
    "natural:8",
    "natural:",
    "integer:8",
    "integer:",
    "float:",
    "decimal:2",
    "number:",
];

/// Whether the type `kind` has the whole number `number`.
fn has(kind: Option<&str>, number: i128) -> bool {
    match kind {
        Some("natural:8") => (0..256).contains(&number),
        Some("natural:16") => (0..65536).contains(&number),
        Some("natural:") => number >= 0,
        Some("integer:8") => (-128..128).contains(&number),
        _ => true,
    }
}

fn entity(name: &str) -> Entity {
    name.parse().expect("a test entity parses")
}

fn relation(the: &str) -> Relation {
    the.parse().expect("a test attribute parses")
}

/// The field `the`, of `kind`.
fn typed(the: &str, kind: Option<&str>) -> Json {
    match kind {
        Some(kind) => json!({ "the": the, "as": kind }),
        None => json!({ "the": the }),
    }
}

/// Writes each `cmd.number/n` read as `read` as an `issue/n` of `head`.
fn copying(read: Option<&str>, head: &str) -> Result<InductiveRule, serde_json::Error> {
    let var = |name: &str| json!({ "?": { "name": name } });
    serde_json::from_value(json!({
        "assert!": { "with": { "n": typed("issue/n", Some(head)) } },
        "when": [{
            "assert": { "with": { "n": typed("cmd.number/n", read) } },
            "where": { "this": var("this"), "n": var("n") }
        }]
    }))
}

/// `the` of `cmd:0`, which is `is`.
fn cell(the: &str, is: Value) -> Changes {
    let mut changes = Changes::new();
    changes.associate(relation(the), entity("cmd:0"), is, Cardinality::One);
    changes
}

/// What reads of `issue/n` as `head` and as any type answer once `rule` met
/// `number`, over a 7. The number is a command where `transient` says so.
async fn left(
    rule: &InductiveRule,
    head: &str,
    number: &Value,
    transient: bool,
) -> Result<[Vec<Value>; 2]> {
    let (operator, profile) = test_session_with_peer().await;
    let repository = test_repo(&operator, &profile).await;
    let branch = repository.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    if transient {
        let read: ConceptDescriptor =
            serde_json::from_value(json!({ "with": { "n": typed("cmd.number/n", None) } }))?;
        transaction = transaction.assert(Transient(read.this()));
    }
    transaction
        .assert(cell("issue/n", Value::UnsignedInt(7)))
        .assert(rule.clone())
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    branch
        .transaction()
        .assert(cell("cmd.number/n", number.clone()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;

    let mut found = [Vec::new(), Vec::new()];
    for (found, kind) in found.iter_mut().zip([Some(head), None]) {
        let predicate: ConceptDescriptor =
            serde_json::from_value(json!({ "with": { "is": typed("issue/n", kind) } }))?;
        let mut terms = Parameters::new();
        for name in ["this", "is"] {
            terms.insert(name.to_string(), Term::<Any>::var(name));
        }
        let query = branch.query();
        let select = query.select(ConceptQuery { predicate, terms });
        let rows = select.perform(&operator).try_vec().await?;
        let values = rows.iter();
        found.extend(values.filter_map(|row| row.source().value_of("is").cloned()));
    }
    Ok(found)
}

/// Whatever type a number is read as: in the range of the type written it is
/// written, and out of it the 7 stays, for a read of that type and for one of
/// any.
#[dialog_common::test]
async fn it_keeps_what_the_field_holds_where_its_type_has_no_such_number() -> Result<()> {
    let mut wrong = Vec::new();
    let mut refused = Vec::new();
    for read in READ {
        for head in WRITTEN {
            let Ok(rule) = copying(read, head) else {
                refused.push((read, head));
                continue;
            };
            for number in [5, 300, -7] {
                for transient in [false, true] {
                    let stored = Value::SignedInt(number);
                    let found = left(&rule, head, &stored, transient).await?;
                    let is = match has(read, number) && has(Some(head), number) {
                        true => stored,
                        false => Value::UnsignedInt(7),
                    };
                    let right = |found: &Vec<Value>| match &found[..] {
                        [only] => only.same_number(&is),
                        _ => false,
                    };
                    if !found.iter().all(right) {
                        wrong.push(format!(
                            "{number} read as {read:?}, written as {head}, sent {transient}: \
                             {found:?}, not {is:?}"
                        ));
                    }
                }
            }
        }
    }
    println!("refused: {refused:?}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
