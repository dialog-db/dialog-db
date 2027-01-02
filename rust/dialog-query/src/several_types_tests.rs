//! A deduction that writes one number into fields of several number types:
//! each field reads it as it does without the others, pinned as tests.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::CorpusRelation;
use crate::query::{Application as _, Output as _};
use crate::rule::{DeduceDescriptor, DeductiveRule};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{Cardinality, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

const BODIES: [Option<&str>; 9] = [
    None,
    Some("number:"),
    Some("natural:"),
    Some("integer:"),
    Some("float:"),
    Some("float:32"),
    Some("decimal:"),
    Some("decimal:2"),
    Some("natural:16"),
];

const HEADS: [Option<&str>; 10] = [
    None,
    Some("number:"),
    Some("natural:"),
    Some("integer:"),
    Some("float:"),
    Some("decimal:"),
    Some("natural:8"),
    Some("natural:64"),
    Some("integer:8"),
    Some("decimal:2"),
];

/// How the second write names the number the first does.
const TIES: [&str; 3] = ["one", "tied", "tied back"];

type Peers = Peer<VolatileSpace, Session>;

/// Each entity by its place, and the numbers a read of a relation gives it.
type Rows = Vec<(usize, String)>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn typed(the: &str, kind: Option<&str>) -> Json {
    let mut field = json!({ "the": the, "cardinality": "many" });
    if let Some(kind) = kind {
        field["as"] = kind.into();
    }
    field
}

/// The rule that writes the number of `s/n`, read as `body`, into each of
/// `writes`: a relation, its type and the variable written.
fn rule(
    body: Option<&str>,
    writes: &[(&str, Option<&str>, &str)],
    tie: &str,
) -> Option<DeductiveRule> {
    let mut when = vec![json!({
        "assert": { "with": { "v": typed("s/n", body) } },
        "where": { "this": var("p"), "v": var("n") }
    })];
    match tie {
        "tied" => {
            when.push(json!({ "assert": "==", "where": { "this": var("m"), "is": var("n") } }))
        }
        "tied back" => when.insert(
            0,
            json!({ "assert": "==", "where": { "this": var("n"), "is": var("m") } }),
        ),
        _ => {}
    }
    write(&when, writes)
}

/// The rule of the premises `when` that writes each of `writes`.
fn write(when: &[Json], writes: &[(&str, Option<&str>, &str)]) -> Option<DeductiveRule> {
    let deduce: Vec<Json> = writes
        .iter()
        .map(|(the, kind, name)| {
            json!({ "attribute": typed(the, *kind), "of": var("p"), "is": var(name) })
        })
        .collect();
    let descriptor: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": deduce, "when": when })).expect("a rule");
    descriptor.compile().ok()
}

/// The entities a read of `the` for the number 4 gives under `rule`.
async fn asked(
    (branch, operator, items): (&Branch, &Peers, &[Entity]),
    rule: &DeductiveRule,
    the: &str,
) -> anyhow::Result<Vec<usize>> {
    let mut registry = RuleRegistry::new();
    registry.register(rule.clone())?;
    let source = TestEnv::new(branch, operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::Constant(Value::UnsignedInt(4)));
    let query = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": { "value": typed(the, None) } }))?,
    };
    let found = query
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    let mut rows = Vec::new();
    for row in found {
        let this = row.lookup(&Term::var("this"))?.content()?;
        rows.extend((0..items.len()).filter(|at| Value::Entity(items[*at].clone()) == this));
    }
    rows.sort();
    Ok(rows)
}

/// The entities whose number in `rows` is 4, of whatever type.
fn fours(rows: &Rows) -> Vec<usize> {
    let four = [
        Value::UnsignedInt(4),
        Value::SignedInt(4),
        Value::Float(4.0),
    ]
    .map(|value| format!("{value:?}"));
    rows.iter()
        .filter(|(_, value)| four.contains(value) || value.contains("Number(0.04e2)"))
        .map(|(at, _)| *at)
        .collect()
}

/// What a read of `relations`, with no type, gives under `rule`.
async fn rows(
    (branch, operator, items): (&Branch, &Peers, &[Entity]),
    rule: &DeductiveRule,
    relations: &[&str],
) -> anyhow::Result<Rows> {
    let mut registry = RuleRegistry::new();
    registry.register(rule.clone())?;
    let source = TestEnv::new(branch, operator, registry);
    let mut fields = serde_json::Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (at, the) in relations.iter().enumerate() {
        fields.insert(format!("f{at}"), typed(the, None));
        terms.insert(format!("f{at}"), Term::var(format!("f{at}")));
    }
    let query = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": fields }))?,
    };
    let found = query
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    let mut rows = Vec::new();
    for row in found {
        let this = row.lookup(&Term::var("this"))?.content()?;
        let at = items
            .iter()
            .position(|item| Value::Entity(item.clone()) == this)
            .expect("an entity of these");
        let mut values = Vec::new();
        for field in 0..relations.len() {
            let value = row.lookup(&Term::var(format!("f{field}")))?.content()?;
            values.push(format!("{value:?}"));
        }
        rows.push((at, values.join(" and ")));
    }
    rows.sort();
    Ok(rows)
}

async fn hold(branch: &Branch, operator: &Peers) -> anyhow::Result<Vec<Entity>> {
    let decimal = |text: &str| Value::Decimal(text.parse().expect("a decimal"));
    let mut transaction = branch.transaction();
    let mut items = Vec::new();
    for is in [
        Value::UnsignedInt(4),
        Value::UnsignedInt(300),
        Value::SignedInt(-4),
        Value::Float(4.5),
        Value::Float(-0.5),
        Value::Float(7.0),
        decimal("4.3"),
        decimal("0.4"),
        decimal("4.369"),
    ] {
        let of = Entity::new()?;
        items.push(of.clone());
        for the in ["s/n", "s/m"] {
            transaction = transaction.assert(AttributeStatement {
                the: Relation::from(the.parse::<CorpusRelation>()?),
                of: of.clone(),
                is: is.clone(),
                cardinality: Some(Cardinality::Many),
            });
        }
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(items)
}

/// Whatever types the two fields give the number, and whether one variable
/// is written into both or a second one tied to it, each relation has the rows
/// of the rule that writes it alone, those of them that hold 4 where a read
/// asks for that, the two read together are those joined,
/// and the rule is taken where both of those are.
#[dialog_common::test]
async fn it_reads_each_field_of_a_number_as_without_the_others() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let items = hold(&branch, &operator).await?;
    let store = (&branch, &operator, items.as_slice());
    let mut wrong = Vec::new();
    let mut taken = 0;
    for body in BODIES {
        let mut alone: BTreeMap<(&str, Option<&str>), Option<Rows>> = BTreeMap::new();
        for the in ["w/a", "w/b"] {
            for head in HEADS {
                let found = match rule(body, &[(the, head, "n")], "one") {
                    Some(rule) => Some(rows(store, &rule, &[the]).await?),
                    None => None,
                };
                alone.insert((the, head), found);
            }
        }
        for first in HEADS {
            for second in HEADS {
                for tie in TIES {
                    let named = if tie == "one" { "n" } else { "m" };
                    let writes = [("w/a", first, "n"), ("w/b", second, named)];
                    let both = rule(body, &writes, tie);
                    let case = format!("{body:?} into {first:?} and {second:?}, {tie}");
                    let expected = (&alone[&("w/a", first)], &alone[&("w/b", second)]);
                    let (Some(one), Some(other)) = expected else {
                        if both.is_some() {
                            wrong.push(format!("{case}: taken, and one alone is not"));
                        }
                        continue;
                    };
                    let Some(both) = both else {
                        wrong.push(format!("{case}: refused, and each alone is not"));
                        continue;
                    };
                    taken += 1;
                    for (the, expected) in [("w/a", one), ("w/b", other)] {
                        let found = rows(store, &both, &[the]).await?;
                        if found != *expected {
                            wrong.push(format!("{case}: {the} is {found:?}, not {expected:?}"));
                        }
                        let found = asked(store, &both, the).await?;
                        if found != fours(expected) {
                            wrong.push(format!("{case}: {the} is 4 of {found:?}, in {expected:?}"));
                        }
                    }
                    let mut joined = Rows::new();
                    for (at, value) in one {
                        for (_, beside) in other.iter().filter(|(of, _)| of == at) {
                            joined.push((*at, format!("{value} and {beside}")));
                        }
                    }
                    let found = rows(store, &both, &["w/a", "w/b"]).await?;
                    if found != joined {
                        wrong.push(format!("{case}: both are {found:?}, not {joined:?}"));
                    }
                }
            }
        }
    }
    assert!(taken > 1_000, "only {taken} rules were taken");
    let first: Vec<&String> = wrong.iter().take(40).collect();
    assert!(wrong.is_empty(), "{} wrong: {first:#?}", wrong.len());
    Ok(())
}

/// So it is where the body reads the number twice, computes it or says it, in
/// every order of its premises (#1975).
#[dialog_common::test]
async fn it_writes_a_computed_number_as_without_the_others() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let items = hold(&branch, &operator).await?;
    let store = (&branch, &operator, items.as_slice());
    let read = |the: &str, name: &str, kind: Option<&str>| {
        json!({
            "assert": { "with": { "v": typed(the, kind) } },
            "where": { "this": var("p"), "v": var(name) }
        })
    };
    let equal =
        |name: &str, is: Json| json!({ "assert": "==", "where": { "this": var(name), "is": is } });
    let mut bodies = Vec::new();
    for is in [json!(2.0), json!(3), json!(2.5), json!(-1), json!(300)] {
        let subject = read("s/n", "s", Some("natural:"));
        bodies.push(vec![subject.clone(), equal("n", is.clone())]);
        bodies.push(vec![subject, equal("n", var("z")), equal("z", is)]);
    }
    for one in [
        None,
        Some("natural:"),
        Some("integer:"),
        Some("float:"),
        Some("natural:8"),
    ] {
        for other in [None, Some("integer:"), Some("float:"), Some("decimal:2")] {
            bodies.push(vec![read("s/n", "n", one), read("s/m", "n", other)]);
        }
        for (formula, operand) in [("math/sum", "with"), ("math/quotient", "by")] {
            let computed = json!({
                "assert": formula,
                "where": { "of": var("z"), operand: 2, "is": var("n") }
            });
            bodies.push(vec![read("s/n", "z", one), computed]);
        }
    }
    let heads = [
        None,
        Some("natural:"),
        Some("integer:"),
        Some("float:"),
        Some("decimal:"),
        Some("natural:8"),
        Some("integer:8"),
        Some("decimal:2"),
    ];
    let mut wrong = Vec::new();
    let (mut taken, mut refused) = (0, 0);
    for when in &bodies {
        let mut alone = Vec::new();
        for head in heads {
            alone.push(match write(when, &[("w/a", head, "n")]) {
                Some(rule) => Some(rows(store, &rule, &["w/a"]).await?),
                None => None,
            });
        }
        let mut orders = vec![when.clone(), when.iter().rev().cloned().collect()];
        if when.len() == 3 {
            orders.push(vec![when[1].clone(), when[2].clone(), when[0].clone()]);
            orders.push(vec![when[1].clone(), when[0].clone(), when[2].clone()]);
        }
        for (first, one) in heads.iter().zip(&alone) {
            for (second, other) in heads.iter().zip(&alone) {
                for order in &orders {
                    let both = write(order, &[("w/a", *first, "n"), ("w/b", *second, "n")]);
                    let case = format!("{first:?} and {second:?} of {}", json!(order));
                    let (Some(one), Some(other), Some(both)) = (one, other, &both) else {
                        refused += 1;
                        if both.is_some() || one.is_some() && other.is_some() {
                            let taken = (one.is_some(), other.is_some(), both.is_some());
                            wrong.push(format!("{case}: taken alone and together: {taken:?}"));
                        }
                        continue;
                    };
                    taken += 1;
                    for (the, expected) in [("w/a", one), ("w/b", other)] {
                        let found = rows(store, both, &[the]).await?;
                        if found != *expected {
                            wrong.push(format!("{case}: {the} is {found:?}, not {expected:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(
        taken > 1_000 && refused > 100,
        "{taken} taken, {refused} refused"
    );
    let first: Vec<&String> = wrong.iter().take(40).collect();
    assert!(wrong.is_empty(), "{} wrong: {first:#?}", wrong.len());
    Ok(())
}
