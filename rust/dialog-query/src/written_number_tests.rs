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

/// How the number field of the concept on a cycle is held.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Field {
    /// Stored.
    Stored,
    /// Concluded by a rule, beside what is stored.
    Derived,
    /// Stored, and one the concept may lack.
    Optional,
}

/// `pair(this) := (value, mark)`, a concept of two fields.
fn pair(declared: Option<&str>, field: Field) -> ConceptDescriptor {
    let mut value = serde_json::json!({ "the": "cell/value", "cardinality": "many" });
    if let Some(declared) = declared {
        value["as"] = declared.into();
    }
    let mark = serde_json::json!({ "the": "mark/value", "as": "boolean:" });
    if field == Field::Optional {
        value["optional"] = true.into();
    }
    serde_json::from_value(serde_json::json!({ "with": { "mark": mark, "value": value } }))
        .expect("a two-field concept is well formed")
}

/// Where the concept of two fields stands to the rules' cycles.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cycle {
    /// On none.
    None,
    /// A rule concludes the concept from itself, and so each field.
    Whole,
    /// A rule concludes its mark alone from it: its number is read from
    /// outside the cycle.
    Mark,
}

/// The rule that puts `pair` on `cycle`. No `none/value` is stored, so it
/// concludes nothing and changes no answer.
fn cycling(pair: &ConceptDescriptor, cycle: Cycle) -> anyhow::Result<Option<DeductiveRule>> {
    let next = read(
        concept("none/value", Some("entity:"), "many"),
        Term::var("next"),
    );
    let mut again = read_pair(pair.clone(), "next", Term::var("value"));
    let head = match cycle {
        Cycle::None => return Ok(None),
        Cycle::Whole => pair.clone(),
        Cycle::Mark => {
            again.terms.insert("mark".into(), Term::var("value"));
            again.terms.insert("value".into(), Term::var("number"));
            concept("mark/value", Some("boolean:"), "many")
        }
    };
    let premises = [next, again].map(|query| Premise::Assert(Proposition::Concept(query)));
    Ok(Some(DeductiveRule::new(head, premises.into())?))
}

fn read_pair(predicate: ConceptDescriptor, this: &str, value: Term<Any>) -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var(this));
    terms.insert("mark".into(), Term::var("mark"));
    terms.insert("value".into(), value);
    ConceptQuery { predicate, terms }
}

/// A concept of several fields on a cycle of rules answers a number written
/// out as one off a cycle does: by the number stored or concluded, and not
/// by what the field's type reads it as.
#[dialog_common::test]
async fn a_concept_of_several_fields_on_a_cycle_meets_the_number_held() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut held: Vec<(Relation, Entity, Value)> = Vec::new();
    let mut transaction = branch.transaction();
    for value in numbers() {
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
        for field in [Field::Stored, Field::Derived, Field::Optional] {
            for cycle in [Cycle::None, Cycle::Whole, Cycle::Mark] {
                for constant in spellings().into_iter().flatten() {
                    let expected: BTreeSet<Entity> = held
                        .iter()
                        .filter(|(the, _, _)| field == Field::Derived || *the == the!("cell/value"))
                        .filter(|(the, _, value)| {
                            let read = match by {
                                Some(by) => value.clone().viewed_as(by),
                                None => Some(value.clone()),
                            };
                            let fact = match *the == the!("cell/value") {
                                true => read.as_ref().map(|_| value),
                                false => read.as_ref(),
                            };
                            value.data_type().is_number()
                                && fact.is_some_and(|fact| fact.number() == constant.number())
                        })
                        .map(|(_, of, _)| of.clone())
                        .collect();
                    let mut registry = RuleRegistry::new();
                    if field == Field::Derived {
                        registry.register(copying(declared, "many")?)?;
                    }
                    if let Some(rule) = cycling(&pair(declared, field), cycle)? {
                        registry.register(rule)?;
                    }
                    let source = TestEnv::new(&branch, &operator, registry);
                    let found = answered(
                        &source,
                        read_pair(
                            pair(declared, field),
                            "this",
                            Term::Constant(constant.clone()),
                        ),
                    )
                    .await;
                    let found = match found {
                        Ok(found) => found,
                        Err(error) => {
                            wrong.push(format!(
                                "{declared:?} {field:?} cycle: {cycle:?} {constant:?}: {error}"
                            ));
                            continue;
                        }
                    };
                    if found != expected {
                        let of = |found: &BTreeSet<Entity>| -> Vec<Value> {
                            held.iter()
                                .filter(|(_, of, _)| found.contains(of))
                                .map(|(_, _, value)| value.clone())
                                .collect()
                        };
                        wrong.push(format!(
                            "{declared:?} {field:?} cycle: {cycle:?} {constant:?}: {:?}, not {:?}",
                            of(&found),
                            of(&expected)
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    Ok(())
}

/// A one-valued field of a concept on a cycle that runs through another
/// field elects among the claims its type reads, as it does off a cycle: a
/// claim of another type takes no part, whichever is newer.
#[dialog_common::test]
async fn a_field_of_a_concept_on_a_cycle_elects_among_what_its_type_reads() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let passed_over = [Value::String("x".into()), Value::SignedInt(-3)];
    let mut held = Vec::new();
    for other in &passed_over {
        for number_first in [false, true] {
            let of = Entity::new()?;
            held.push((of.clone(), other.clone(), number_first));
            let mut claims = vec![Value::UnsignedInt(1), other.clone()];
            if !number_first {
                claims.reverse();
            }
            for (the, is) in claims
                .into_iter()
                .map(|is| (the!("cell/value"), is))
                .chain([(the!("mark/value"), Value::Boolean(true))])
            {
                branch
                    .transaction()
                    .assert(AttributeStatement {
                        the,
                        of: of.clone(),
                        is,
                        cardinality: None,
                    })
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
            }
        }
    }
    let mut wrong = Vec::new();
    let pair: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "mark": { "the": "mark/value", "as": "boolean:", "cardinality": "many" },
        "value": { "the": "cell/value", "as": "natural:", "cardinality": "one" }
    } }))?;
    // A rule that concludes the relation from nothing: its reads gather
    // what rules conclude beside what is stored.
    let empty = |declared| -> anyhow::Result<DeductiveRule> {
        Ok(DeductiveRule::new(
            concept("cell/value", declared, "one"),
            vec![Premise::Assert(Proposition::Concept(read(
                concept("none/number", None, "many"),
                Term::var("value"),
            )))],
        )?)
    };
    for derived in [false, true] {
        for value in [
            Term::var("value"),
            Term::Constant(Value::UnsignedInt(1)),
            Term::Constant(Value::Float(1.0)),
        ] {
            let mut asked = vec![(
                "the relation",
                Cycle::None,
                read(
                    concept("cell/value", Some("natural:"), "one"),
                    value.clone(),
                ),
            )];
            for cycle in [Cycle::None, Cycle::Whole, Cycle::Mark] {
                asked.push((
                    "the pair",
                    cycle,
                    read_pair(pair.clone(), "this", value.clone()),
                ));
            }
            for (what, cycle, query) in asked {
                let mut registry = RuleRegistry::new();
                if derived {
                    registry.register(empty(Some("natural:"))?)?;
                }
                if let Some(rule) = cycling(&pair, cycle)? {
                    registry.register(rule)?;
                }
                let source = TestEnv::new(&branch, &operator, registry);
                let found = answered(&source, query).await?;
                for (of, other, number_first) in &held {
                    if !found.contains(of) {
                        wrong.push(format!(
                            "ELECT {what} cycle: {cycle:?} derived: {derived} {value:?} beside \
                             {other:?}, number first: {number_first}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    Ok(())
}

/// The rows `query` answers, each its entity and what it binds `value` to.
async fn rows(
    source: &TestEnv<'_>,
    query: ConceptQuery,
) -> anyhow::Result<Vec<(Entity, Option<Value>)>> {
    let rows = query
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    let mut rows = rows
        .iter()
        .map(|row| {
            let this = row.lookup(&Term::var("this"))?.content()?;
            Ok((Entity::try_from(this)?, row.value_of("value").cloned()))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    rows.sort_by_key(|row| format!("{row:?}"));
    Ok(rows)
}

/// `pair(this) := (value, mark)`, its number of `cardinality`.
fn paired(declared: Option<&str>, cardinality: &str) -> anyhow::Result<ConceptDescriptor> {
    let mut value = serde_json::json!({ "the": "cell/value", "cardinality": cardinality });
    if let Some(declared) = declared {
        value["as"] = declared.into();
    }
    Ok(serde_json::from_value(serde_json::json!({ "with": {
        "mark": { "the": "mark/value", "as": "boolean:", "cardinality": "many" },
        "value": value
    } }))?)
}

/// `{cell, spare}(this) := (v, v) :- copied(this) = v`: a rule of a concept
/// of two fields, which a read of the cell alone is answered by while
/// nothing is stored there.
fn covering(declared: Option<&str>, cardinality: &str) -> anyhow::Result<DeductiveRule> {
    let field = |the: &str| {
        let mut field = serde_json::json!({ "the": the, "cardinality": cardinality });
        if let Some(declared) = declared {
            field["as"] = declared.into();
        }
        field
    };
    let head = serde_json::from_value(serde_json::json!({ "with": {
        "value": field("cell/value"),
        "spare": field("spare/value")
    } }))?;
    let copied = |value| {
        Premise::Assert(Proposition::Concept(read(
            concept("copied/value", None, "many"),
            Term::var(value),
        )))
    };
    Ok(DeductiveRule::new(
        head,
        vec![copied("value"), copied("spare")],
    )?)
}

/// Two numbers of one cell, of one revision and so of one standing, are
/// elected between by what the field's type reads: a concept on a cycle of
/// rules answers the number that it answers off the cycle, and that the
/// relation answers alone, and meets the same numbers written out. Under
/// many it keeps both, each once. The first is held under `first`, the
/// second is one the rule `concluding` makes concludes.
async fn elects_alike(
    first: Relation,
    concluding: fn(Option<&str>, &str) -> anyhow::Result<DeductiveRule>,
) -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut numbers = numbers();
    numbers.retain(|number| number.data_type().is_number());
    numbers.extend([
        Value::Float(0.5),
        Value::Float(1.0),
        decimal("1.5"),
        Value::Float(EXACT as f64),
    ]);
    let constants = [
        Value::UnsignedInt(0),
        Value::UnsignedInt(1),
        Value::Float(1.5),
        Value::Float(-0.5),
        Value::UnsignedInt(EXACT + 1),
    ];
    let mut held: Vec<(Entity, Value, Value)> = Vec::new();
    let mut transaction = branch.transaction();
    for stored in &numbers {
        for derived in &numbers {
            let of = Entity::new()?;
            for (the, is) in [
                (first.clone(), stored.clone()),
                (the!("copied/value"), derived.clone()),
                (the!("mark/value"), Value::Boolean(true)),
            ] {
                transaction = transaction.assert(AttributeStatement {
                    the,
                    of: of.clone(),
                    is,
                    cardinality: None,
                });
            }
            held.push((of, stored.clone(), derived.clone()));
        }
    }
    transaction.commit().publish().perform(&operator).await?;

    let mut wrong = Vec::new();
    let places = (Some("decimal:0"), None);
    for (declared, _) in DECLARED.into_iter().chain([places]) {
        for cardinality in ["one", "many"] {
            let pair = paired(declared, cardinality)?;
            let asked = [Term::var("value")]
                .into_iter()
                .chain(constants.iter().cloned().map(Term::Constant));
            // A head of no type concludes the number copied, and one of the
            // field's type what that type reads.
            let heads = BTreeSet::from([None, declared]);
            let asked =
                asked.flat_map(|value| heads.iter().map(move |head| (value.clone(), *head)));
            for (value, head) in asked {
                let mut answers = Vec::new();
                for (what, cycle) in [
                    ("the relation", Cycle::None),
                    ("the pair", Cycle::None),
                    ("the pair", Cycle::Whole),
                    ("the pair", Cycle::Mark),
                ] {
                    // A component elects nothing for a field that a rule
                    // concluding the whole concept gives: under one it
                    // answers both numbers, whatever type declares them.
                    if cycle == Cycle::Whole && cardinality == "one" {
                        continue;
                    }
                    let query = match what {
                        "the relation" => {
                            read(concept("cell/value", declared, cardinality), value.clone())
                        }
                        _ => read_pair(pair.clone(), "this", value.clone()),
                    };
                    let mut registry = RuleRegistry::new();
                    registry.register(concluding(head, cardinality)?)?;
                    if let Some(rule) = cycling(&pair, cycle)? {
                        registry.register(rule)?;
                    }
                    let source = TestEnv::new(&branch, &operator, registry);
                    answers.push((what, cycle, rows(&source, query).await?));
                }
                let (_, _, off) = &answers[0];
                for (what, cycle, found) in &answers[1..] {
                    for (of, stored, derived) in &held {
                        let of = |rows: &[(Entity, Option<Value>)]| -> Vec<Option<Value>> {
                            rows.iter()
                                .filter(|(this, _)| this == of)
                                .map(|(_, value)| value.clone())
                                .collect()
                        };
                        if of(found) != of(off) {
                            wrong.push(format!(
                                "{declared:?} {cardinality} head: {head:?} {what} cycle: {cycle:?} {value:?}, \
                                 of {stored:?} and {derived:?}: {:?}, not {:?}",
                                of(found),
                                of(off)
                            ));
                        }
                    }
                }
            }
        }
    }
    let shown: Vec<_> = wrong.iter().take(40).collect();
    assert!(wrong.is_empty(), "{} wrong: {shown:#?}", wrong.len());
    Ok(())
}

/// [`elects_alike`], a stored number beside a concluded one.
#[dialog_common::test]
async fn a_field_elects_the_same_number_on_a_cycle_of_rules_and_off_it() -> anyhow::Result<()> {
    elects_alike(the!("cell/value"), copying).await
}

/// [`elects_alike`], both concluded by one rule and nothing stored in the
/// cell: a rule of the relation, and one of a concept that covers it.
#[dialog_common::test]
async fn a_concluded_field_elects_the_same_number_on_a_cycle_and_off_it() -> anyhow::Result<()> {
    elects_alike(the!("copied/value"), copying).await?;
    elects_alike(the!("copied/value"), covering).await
}
