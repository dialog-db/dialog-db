//! A concept a rule derives, asked for a number, answers what the same read
//! gives that number when it asks for none (#1956).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value};
use dialog_peer::helpers::Seed;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{Env, REPLICA, replica_of};
use crate::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The types a rule's body and its head may give a number.
const TYPES: [Option<&str>; 8] = [
    None,
    Some("natural:"),
    Some("integer:"),
    Some("float:"),
    Some("decimal:"),
    Some("number:"),
    Some("natural:8"),
    Some("integer:8"),
];

fn numbers() -> [Value; 10] {
    [
        Value::UnsignedInt(4),
        Value::UnsignedInt(300),
        Value::UnsignedInt(0),
        Value::SignedInt(5),
        Value::SignedInt(-4),
        Value::Float(4.0),
        Value::Float(4.3),
        Value::Float(-4.0),
        Value::Float(-0.5),
        Value::Float(0.1),
    ]
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn typed(the: &str, kind: Option<&str>) -> Json {
    match kind {
        Some(kind) => json!({ "the": the, "as": kind }),
        None => json!({ "the": the }),
    }
}

/// Derives `derived/size` of the type `head`, and `derived/name`, from an
/// item whose size is read as `body`; none where the check refuses it.
fn derive(relation: &str, body: Option<&str>, head: Option<&str>) -> Option<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": both(relation, head) },
        "when": [{
            "assert": { "with": {
                "size": typed("item/size", body),
                "name": { "the": "item/name", "as": "text:" }
            } },
            "where": { "this": var("this"), "size": var("size"), "name": var("name") }
        }]
    }))
    .ok()?;
    descriptor.compile().ok()
}

fn both(relation: &str, size: Option<&str>) -> Json {
    json!({
        "size": typed(&format!("{relation}/size"), size),
        "name": { "the": format!("{relation}/name"), "as": "text:" }
    })
}

/// The rows `relation` gives, its size read as `size`, for the size `asked`.
async fn rows(
    branch: &Branch,
    env: &Env,
    (relation, size): (&str, Option<&str>),
    asked: Option<&Value>,
) -> Result<Vec<(String, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let term = asked.map_or_else(|| Term::var("size"), |value| Term::Constant(value.clone()));
    terms.insert("size".into(), term);
    let predicate = serde_json::from_value(json!({ "with": both(relation, size) }))?;
    let query = branch.select(ConceptQuery { predicate, terms });
    let mut found = Vec::new();
    for row in query.perform(env).try_vec().await? {
        let size = row.view("size").flatten().expect("a size").to_value()?;
        found.push((row.entity().to_string(), size));
    }
    found.sort_by_key(|(this, _)| this.clone());
    Ok(found)
}

/// Whatever type the body and the head give a number, asking for one the
/// rule concludes finds every row it concludes it for, and no other.
#[dialog_common::test]
async fn it_finds_a_concept_by_a_number_its_rule_reads_down() -> Result<()> {
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut facts = Vec::new();
        for (at, size) in numbers().into_iter().enumerate() {
            for (the, is) in [
                ("item/size", size),
                ("item/name", Value::String(format!("{at}"))),
            ] {
                let of = format!("item:{at}").parse()?;
                let fact = Fact {
                    the: the.parse()?,
                    of,
                    is,
                };
                facts.push(Instruction::Assert(fact, Cardinality::One));
            }
        }
        let mut held = upstream.transaction();
        for (at, body) in TYPES.into_iter().enumerate() {
            for (to, head) in TYPES.into_iter().enumerate() {
                if let Some(rule) = derive(&format!("derived{at}x{to}"), body, head) {
                    held = held.assert(&rule);
                }
            }
        }
        held.integrate(facts.into_iter().collect::<Changes>())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await?;
    let (mut asked, mut wrong) = (0, Vec::new());
    for (at, body) in TYPES.into_iter().enumerate() {
        for (to, head) in TYPES.into_iter().enumerate() {
            let relation = format!("derived{at}x{to}");
            if derive(&relation, body, head).is_none() {
                continue;
            }
            let every = rows(&branch, &env, (&relation, head), None).await?;
            for (_, size) in &every {
                asked += 1;
                let found = rows(&branch, &env, (&relation, head), Some(size)).await?;
                let expected: Vec<_> = every
                    .iter()
                    .filter(|(_, other)| other.same_number(size))
                    .map(|(this, _)| this)
                    .collect();
                let found: Vec<_> = found.iter().map(|(this, _)| this).collect();
                if found != expected {
                    wrong.push(format!(
                        "{body:?} into {head:?}, {size:?}: {found:?} for {expected:?}"
                    ));
                }
            }
        }
    }
    println!("ASKED {asked}, wrong {}", wrong.len());
    assert!(asked > 0 && wrong.is_empty(), "{wrong:#?}");
    Ok(())
}
