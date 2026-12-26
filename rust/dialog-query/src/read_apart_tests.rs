//! Two reads of one variable that read a number in different ways each read it
//! in their own, and meet by value (#1759): a stored `1.5` is the `1` a
//! `natural:8` reads of it and the `1.5` a `float:` does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::CorpusRelation;
use crate::query::Application as _;
use crate::rule::DeductiveRule;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{Cardinality, ConceptQuery, Match, Parameters, Term, Value};
use anyhow::{Context as _, Result};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

/// The number types read, as a concept's field names them. The sized floats
/// are left out: one gives its reading to every read of the variable.
const TYPES: [&str; 10] = [
    "natural:",
    "integer:",
    "float:",
    "decimal:",
    "natural:8",
    "natural:16",
    "integer:8",
    "decimal:1",
    "decimal:0",
    "any",
];

/// The variable `name`, read as `read`.
fn variable(name: &str, read: &str) -> Json {
    let every = json!({"decimal": {}, "float": {}, "int": {}, "uint": {}});
    let kind = match read {
        "any" => return json!({"?": {"name": name}}),
        "entity" => json!({"type": {"entity": {}}}),
        "natural:" => json!({"type": {"uint": {}}}),
        "integer:" => json!({"type": {"int": {}}}),
        "float:" => json!({"type": {"float": {}}}),
        "decimal:" => json!({"type": {"decimal": {}}}),
        sized => json!({"type": every, "views": [sized]}),
    };
    json!({"?": {"name": name, "type": kind}})
}

/// A read of the relation `the` as `read`, into the variable `name`.
fn direct(the: &str, name: &str, read: &str) -> Json {
    json!({
        "assert": {"the": {"symbol:": the}, "cardinality": "one"},
        "where": {"of": variable("this", "entity"), "is": variable(name, read)}
    })
}

/// The same read, as the one field of a concept.
fn field(the: &str, name: &str, read: &str) -> Json {
    let mut attribute = json!({"the": the, "cardinality": "one"});
    if read != "any" {
        attribute["as"] = json!(read);
    }
    json!({
        "assert": {"with": {"v": attribute}},
        "where": {"this": variable("this", "entity"), "v": variable(name, "any")}
    })
}

/// `this` and `is` tied by `=`.
fn equal(this: &str, is: &str) -> Json {
    json!({"assert": "==", "where": {"this": variable(this, "any"), "is": variable(is, "any")}})
}

/// Every pair of number types, over every stored number, joined directly,
/// through a field of a concept and by an `=` written before, between and
/// after the reads: a row is there exactly where the two reads, each asked by
/// itself, give one number.
#[dialog_common::test]
async fn it_meets_two_reads_where_each_by_itself_reads_one_number() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let stored = [
        Value::UnsignedInt(1),
        Value::UnsignedInt(300),
        Value::SignedInt(-1),
        Value::SignedInt(-200),
        Value::Float(1.0),
        Value::Float(1.5),
        Value::Float(-1.5),
        Value::Float(0.1),
        Value::Float(2.25),
        Value::Float(300.5),
        Value::Decimal("1.5".parse()?),
        Value::Decimal("2.25".parse()?),
    ];
    let mut transaction = branch.transaction();
    for (at, is) in stored.iter().enumerate() {
        for the in ["m/c", "m/d"] {
            transaction = transaction.assert(AttributeStatement {
                the: Relation::from(the.parse::<CorpusRelation>()?),
                of: format!("id:{at:02}").parse()?,
                is: is.clone(),
                cardinality: Some(Cardinality::One),
            });
        }
    }
    transaction.commit().publish().perform(&operator).await?;

    // The number each subject has as `o`, or why the rule is refused.
    let ask = async |when: Vec<Json>| -> Result<Result<BTreeMap<String, Value>, String>> {
        let head = json!({"with": {"o": {"the": "m/out"}}});
        let rule = serde_json::from_value::<DeductiveRule>(json!({"deduce": head, "when": when}));
        let rule = match rule {
            Ok(rule) => rule,
            Err(refused) => return Ok(Err(refused.to_string())),
        };
        let mut rules = RuleRegistry::new();
        rules.register(rule)?;
        let source = TestEnv::new(&branch, &operator, rules);
        let mut terms = Parameters::new();
        for name in ["this", "o"] {
            terms.insert(name.into(), Term::var(name));
        }
        let query = ConceptQuery {
            terms,
            predicate: serde_json::from_value(head)?,
        };
        let rows: Vec<Match> = query
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        rows.iter()
            .map(|row| {
                let this = row.value_of("this").context("no subject")?;
                let is = row.value_of("o").context("no number")?;
                Ok((format!("{this:?}"), is.clone()))
            })
            .collect::<Result<_>>()
            .map(Ok)
    };

    let mut alone = BTreeMap::new();
    for read in TYPES {
        let found = ask(vec![direct("m/c", "o", read)]).await?;
        alone.insert(read, found.map_err(anyhow::Error::msg)?);
    }
    let mut wrong = Vec::new();
    for one in TYPES {
        for other in TYPES {
            let expected: BTreeMap<&String, &Value> = alone[one]
                .iter()
                .filter(|(of, is)| alone[other].get(*of).is_some_and(|met| is.same_number(met)))
                .collect();
            for when in [
                vec![direct("m/c", "o", one), direct("m/d", "o", other)],
                vec![direct("m/c", "o", one), field("m/d", "o", other)],
                vec![field("m/c", "o", one), direct("m/d", "o", other)],
                vec![field("m/c", "o", one), field("m/d", "o", other)],
                vec![
                    equal("o", "y"),
                    direct("m/c", "o", one),
                    direct("m/d", "y", other),
                ],
                vec![
                    direct("m/c", "o", one),
                    equal("o", "y"),
                    direct("m/d", "y", other),
                ],
                vec![
                    direct("m/d", "y", other),
                    direct("m/c", "o", one),
                    equal("y", "o"),
                ],
                vec![
                    direct("m/c", "o", one),
                    equal("o", "y"),
                    field("m/d", "y", other),
                ],
            ] {
                let spelled = json!(when);
                match ask(when).await? {
                    Ok(found) => {
                        let same = found.len() == expected.len()
                            && found.iter().all(|(of, is)| {
                                expected.get(of).is_some_and(|met| is.same_number(met))
                            });
                        if !same {
                            wrong.push(format!("{one} and {other}, {spelled}: {found:?}"));
                        }
                    }
                    // A `decimal:` is not mixed with another plain number type.
                    Err(_)
                        if [one, other].contains(&"decimal:")
                            && [one, other]
                                .iter()
                                .any(|read| ["natural:", "integer:", "float:"].contains(read)) => {}
                    Err(refused) => wrong.push(format!("{one} and {other}, {spelled}: {refused}")),
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
