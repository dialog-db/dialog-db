//! A number written out in a rule's body, through the engine's own API,
//! held against the definition of how it matches (#1174): the stored
//! numbers that are that number, exactly, whatever type the read declares.
//!
//! Two bodies that spell one number two ways are one rule by identity, so
//! they must answer alike in every premise order, over what is stored and
//! over what another rule concludes.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::Type;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::types::Any;
use crate::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, Entity, Match, Parameters, Premise,
    Proposition, Term, Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

const EXACT: u128 = 1 << 53;

fn decimal(text: &str) -> Value {
    Value::Decimal(text.parse().expect("a decimal"))
}

/// The spellings of each number a body is written with.
fn spellings() -> Vec<Vec<Value>> {
    vec![
        vec![
            Value::UnsignedInt(1),
            Value::SignedInt(1),
            Value::Float(1.0),
        ],
        vec![Value::SignedInt(-1), Value::Float(-1.0)],
        vec![Value::Float(1.5), decimal("1.5")],
        vec![
            Value::UnsignedInt(EXACT + 1),
            Value::SignedInt((EXACT + 1) as i128),
        ],
        vec![Value::UnsignedInt(EXACT), Value::Float(EXACT as f64)],
    ]
}

fn numbers() -> Vec<Value> {
    vec![
        Value::UnsignedInt(0),
        Value::UnsignedInt(1),
        Value::Float(1.5),
        Value::SignedInt(-1),
        Value::Float(-0.5),
        decimal("1.00000000000000000001"),
        Value::UnsignedInt(EXACT),
        Value::UnsignedInt(EXACT + 1),
        Value::String("1".into()),
    ]
}

/// The types a field declares, by word, and what each reads a number as.
const DECLARED: [(Option<&str>, Option<Type>); 4] = [
    (None, None),
    (Some("natural:"), Some(Type::UnsignedInt)),
    (Some("integer:"), Some(Type::SignedInt)),
    (Some("float:"), Some(Type::Float)),
];

fn concept(the: &str, declared: Option<&str>, cardinality: &str) -> ConceptDescriptor {
    let mut field = serde_json::json!({ "the": the, "cardinality": cardinality });
    if let Some(declared) = declared {
        field["as"] = declared.into();
    }
    serde_json::from_value(serde_json::json!({ "with": { "value": field } }))
        .expect("a one-field concept is well formed")
}

fn read(predicate: ConceptDescriptor, value: Term<Any>) -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), value);
    ConceptQuery { predicate, terms }
}

/// `head(this) := m :- mark(this) = m, cell(this) = constant`, with the
/// read of the cell first where `cell_first`.
fn marked(
    declared: Option<&str>,
    cardinality: &str,
    constant: &Value,
    cell_first: bool,
) -> anyhow::Result<DeductiveRule> {
    let premise = |query| Premise::Assert(Proposition::Concept(query));
    let mut premises = vec![
        premise(read(concept("mark/value", None, "one"), Term::var("value"))),
        premise(read(
            concept("cell/value", declared, cardinality),
            Term::Constant(constant.clone()),
        )),
    ];
    if cell_first {
        premises.reverse();
    }
    Ok(DeductiveRule::new(
        concept("head/value", None, "many"),
        premises,
    )?)
}

/// `cell(this) := v :- copied(this) = v`: the cells are a rule's
/// conclusions.
fn copying(declared: Option<&str>, cardinality: &str) -> anyhow::Result<DeductiveRule> {
    Ok(DeductiveRule::new(
        concept("cell/value", declared, cardinality),
        vec![Premise::Assert(Proposition::Concept(read(
            concept("copied/value", None, "many"),
            Term::var("value"),
        )))],
    )?)
}

/// The entities `query` answers.
async fn answered(source: &TestEnv<'_>, query: ConceptQuery) -> anyhow::Result<BTreeSet<Entity>> {
    let rows = query
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    rows.iter()
        .map(|row| {
            let this = row.lookup(&Term::var("this"))?.content()?;
            Ok(Entity::try_from(this)?)
        })
        .collect()
}

/// Every spelling of a number is one rule by identity, and answers the
/// entities that hold that number, in either premise order, whatever the
/// read declares, stored and concluded alike.
#[dialog_common::test]
async fn two_bodies_of_one_identity_answer_alike_in_every_premise_order() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let numbers = numbers();
    let mut held: Vec<(Relation, Entity, Value)> = Vec::new();
    let mut transaction = branch.transaction();
    for value in &numbers {
        for the in [the!("cell/value"), the!("copied/value")] {
            let of = Entity::new()?;
            for (the, is) in [
                (the.clone(), value.clone()),
                (the!("mark/value"), Value::Boolean(true)),
            ] {
                transaction = transaction.assert(AttributeStatement {
                    the,
                    of: of.clone(),
                    is,
                    cardinality: None,
                });
            }
            held.push((the, of, value.clone()));
        }
    }
    transaction.commit().publish().perform(&operator).await?;

    let mut wrong = Vec::new();
    for (declared, by) in DECLARED {
        for cardinality in ["one", "many"] {
            for spelled in spellings() {
                let mut identities = BTreeSet::new();
                for constant in &spelled {
                    for concluded in [false, true] {
                        let expected: BTreeSet<Entity> = held
                            .iter()
                            .filter(|(the, _, _)| concluded || *the == the!("cell/value"))
                            .filter(|(the, _, value)| {
                                let read = match by {
                                    Some(by) => value.clone().viewed_as(by),
                                    None => Some(value.clone()),
                                };
                                // A head of a type gives it to the body's
                                // variable: the rule concludes what that
                                // type reads.
                                let fact = match *the == the!("cell/value") {
                                    true => read.as_ref().map(|_| value),
                                    false => read.as_ref(),
                                };
                                value.data_type().is_number()
                                    && fact.is_some_and(|fact| fact.number() == constant.number())
                            })
                            .map(|(_, of, _)| of.clone())
                            .collect();
                        for cell_first in [false, true] {
                            let rule = marked(declared, cardinality, constant, cell_first)?;
                            identities.insert(rule.this());
                            let mut registry = RuleRegistry::new();
                            if concluded {
                                registry.register(copying(declared, cardinality)?)?;
                            }
                            registry.register(rule)?;
                            let source = TestEnv::new(&branch, &operator, registry);
                            let found = answered(
                                &source,
                                read(concept("head/value", None, "many"), Term::var("value")),
                            )
                            .await?;
                            if found != expected {
                                wrong.push(format!(
                                    "{declared:?} {cardinality} {constant:?}, concluded: \
                                     {concluded}, cell first: {cell_first}: {} of {}",
                                    found.len(),
                                    expected.len()
                                ));
                            }
                        }
                    }
                }
                if identities.len() != 1 {
                    wrong.push(format!("{spelled:?} are {} rules", identities.len()));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    Ok(())
}
