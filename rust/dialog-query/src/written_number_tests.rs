//! A number written out in a rule's body, through the engine's own API,
//! held against the definition of how it matches (#1592): the stored
//! numbers that the type the read declares reads as that number, exactly.
//!
//! Two bodies that spell one number two ways are one rule by identity, so
//! they must answer alike in every premise order, over what is stored and
//! over what another rule concludes.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::Type;
use crate::formula::math::Sum;
use crate::formula::query::FormulaQuery;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{
    AttributeQuery, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, Entity,
    Environment, Match, Negation, Parameters, Planner, Premise, Proposition, Query, Term, Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use futures_util::stream;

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

/// Whether a read of the type `by` that names `constant` finds `stored`: a
/// number the type reads as the one named. A `float` that does not hold the
/// one named reads it as it reads a stored one, as the float nearest it.
fn finds(by: Option<Type>, constant: &Value, stored: &Value) -> bool {
    let read = |value: &Value, by: Option<Type>| match by {
        Some(by) => value.clone().viewed_as(by),
        None => Some(value.clone()),
    };
    let named = read(constant, by.filter(|by| *by == Type::Float));
    stored.data_type().is_number()
        && read(stored, by)
            .is_some_and(|read| named.is_some_and(|named| read.number() == named.number()))
}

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
    Ok(DeductiveRule::unstored(
        concept("head/value", None, "many"),
        premises,
    )?)
}

/// `cell(this) := v :- copied(this) = v`: the cells are a rule's
/// conclusions.
fn copying(declared: Option<&str>, cardinality: &str) -> anyhow::Result<DeductiveRule> {
    Ok(DeductiveRule::unstored(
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
/// entities whose number the read's type reads as it, in either premise
/// order, stored and concluded alike.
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
                            .filter(|(_, _, value)| finds(by, constant, value))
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

/// A whole number that no `float` holds finds itself, and the float nearest
/// it, where a field of `float` is given it: in a query by itself, in a rule,
/// and under `unless`, as the number tied to a variable does (#1592).
#[dialog_common::test]
async fn a_float_field_given_a_number_no_float_holds_finds_the_one_stored() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let large = [EXACT + 1, i64::MAX as u128, u64::MAX as u128, u128::MAX].map(Value::UnsignedInt);
    let mut transaction = branch.transaction();
    let mut held = Vec::new();
    for value in large.iter().chain([&Value::UnsignedInt(4)]) {
        let of = Entity::new()?;
        for (the, is) in [
            (the!("cell/value"), value.clone()),
            (the!("mark/value"), Value::Boolean(true)),
        ] {
            transaction = transaction.assert(AttributeStatement {
                the,
                of: of.clone(),
                is,
                cardinality: None,
            });
        }
        held.push(of);
    }
    transaction.commit().publish().perform(&operator).await?;
    let all: BTreeSet<Entity> = held.iter().cloned().collect();

    for declared in ["float:", "float:64", "float:32"] {
        for cardinality in ["one", "many"] {
            for (number, of) in large.iter().zip(&held) {
                let case = format!("{number:?} of {declared}, {cardinality}");
                let one = BTreeSet::from([of.clone()]);
                let cell = concept("cell/value", Some(declared), cardinality);
                let named = read(cell, Term::Constant(number.clone()));
                let bare = TestEnv::new(&branch, &operator, RuleRegistry::new());
                assert_eq!(answered(&bare, named.clone()).await?, one, "{case}");
                // A rule is stored with no whole number past 64 bits.
                if *number == Value::UnsignedInt(u128::MAX) {
                    continue;
                }

                for (unless, expected) in [(false, one.clone()), (true, &all - &one)] {
                    let named = Proposition::Concept(named.clone());
                    let rule = DeductiveRule::new(
                        concept("head/value", None, "many"),
                        vec![
                            Premise::Assert(Proposition::Concept(read(
                                concept("mark/value", None, "one"),
                                Term::var("value"),
                            ))),
                            match unless {
                                true => Premise::Unless(Negation::not(named)),
                                false => Premise::Assert(named),
                            },
                        ],
                    )?;
                    let mut registry = RuleRegistry::new();
                    registry.register(rule)?;
                    let source = TestEnv::new(&branch, &operator, registry);
                    let head = read(concept("head/value", None, "many"), Term::var("value"));
                    assert_eq!(
                        answered(&source, head).await?,
                        expected,
                        "{case}, unless: {unless}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A read of `the` about `this`, of the type `declared`, as an attribute
/// read or as a concept of one field.
fn premise(
    the: &str,
    declared: (Option<&str>, Option<Type>),
    cardinality: Cardinality,
    this: &str,
    value: &str,
    scans: bool,
) -> anyhow::Result<Premise> {
    let (word, by) = declared;
    if !scans {
        let many = cardinality == Cardinality::Many;
        let mut query = read(
            concept(the, word, if many { "many" } else { "one" }),
            Term::var(value),
        );
        query.terms.insert("this".into(), Term::var(this));
        return Ok(Premise::Assert(Proposition::Concept(query)));
    }
    let value = match by {
        Some(by) => Term::typed_var(value.to_string(), Kind::from(by)),
        None => Term::var(value),
    };
    Ok(AttributeQuery::new(
        Term::Constant(the.parse::<Relation>()?.into()),
        Term::<Entity>::var(this),
        value,
        Term::blank(),
        Some(cardinality),
    )
    .into())
}

/// `first(from) = n, on(from) = to, second(to) = n` holds where the two reads
/// give one number, each through its own type, whichever of the three runs
/// first. The order is forced here, one premise planned at a time, since the
/// planner's own choice shows one order alone: a float read run first binds
/// 2^53, and a `natural` read then met by a stored 2^53 + 1 is no 2^53.
#[dialog_common::test]
async fn a_join_meets_one_number_in_every_order_its_premises_run_in() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut numbers = numbers();
    numbers.extend([Value::Float(1.0), Value::Float(EXACT as f64)]);
    let mut held: Vec<(Entity, Value, Value)> = Vec::new();
    let mut transaction = branch.transaction();
    for first in &numbers {
        for second in &numbers {
            let (from, to) = (Entity::new()?, Entity::new()?);
            for (the, of, is) in [
                (the!("first/value"), &from, first.clone()),
                (the!("on/value"), &from, Value::Entity(to.clone())),
                (the!("second/value"), &to, second.clone()),
            ] {
                transaction = transaction.assert(AttributeStatement {
                    the,
                    of: of.clone(),
                    is,
                    cardinality: None,
                });
            }
            held.push((from, first.clone(), second.clone()));
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let entity = (Some("entity:"), Some(Type::Entity));
    let mut wrong = Vec::new();
    for one in DECLARED {
        for other in DECLARED {
            // Each read gives the number through its own type, and one of no
            // type the number as it is stored (#1081).
            let read = |value: &Value, by: Option<Type>| match by {
                Some(by) => value.clone().viewed_as(by),
                None => Some(value.clone()),
            };
            let expected: BTreeSet<Entity> = held
                .iter()
                .filter(|(_, first, second)| match one.1.or(other.1) {
                    Some(_) => {
                        let numbers = [first, second].map(|it| it.data_type().is_number());
                        let met = read(second, other.1);
                        numbers == [true, true]
                            && read(first, one.1).is_some_and(|first| {
                                met.is_some_and(|met| first.number() == met.number())
                            })
                    }
                    None => match first.data_type().is_number() {
                        true => first.number() == second.number(),
                        false => first == second,
                    },
                })
                .map(|(from, _, _)| from.clone())
                .collect();
            for (cardinality, scans) in [
                (Cardinality::One, true),
                (Cardinality::One, false),
                (Cardinality::Many, true),
                (Cardinality::Many, false),
            ] {
                let rule = DeductiveRule::new(
                    concept("head/value", None, "many"),
                    vec![
                        premise("first/value", one, cardinality, "this", "value", scans)?,
                        premise("on/value", entity, cardinality, "this", "to", scans)?,
                        premise("second/value", other, cardinality, "to", "value", scans)?,
                    ],
                )?;
                let analysis = rule.analysis();
                for order in [
                    [0, 1, 2],
                    [0, 2, 1],
                    [1, 0, 2],
                    [1, 2, 0],
                    [2, 0, 1],
                    [2, 1, 0],
                ] {
                    let mut bound = Environment::new();
                    let mut rows = vec![Match::new()];
                    for at in order {
                        let step = Planner::with_types(
                            vec![analysis.premises[at].clone()],
                            analysis.types.clone(),
                        )
                        .plan(&bound)?;
                        bound.extend(&step.binds);
                        rows = step
                            .evaluate(stream::iter(rows.into_iter().map(Ok)), &source)
                            .try_vec()
                            .await?;
                    }
                    let mut found = BTreeSet::new();
                    for row in &rows {
                        let this = row.lookup(&Term::var("this"))?.content()?;
                        found.insert(Entity::try_from(this)?);
                    }
                    for (from, first, second) in &held {
                        if found.contains(from) != expected.contains(from) {
                            wrong.push(format!(
                                "{:?} {first:?} with {:?} {second:?}, {cardinality:?}, scans: \
                                 {scans}, run {order:?}: {}",
                                one.0,
                                other.0,
                                found.contains(from)
                            ));
                        }
                    }
                }
            }
        }
    }
    let shown: Vec<_> = wrong.iter().step_by(wrong.len() / 40 + 1).collect();
    assert!(wrong.is_empty(), "{} wrong: {shown:#?}", wrong.len());
    Ok(())
}

/// A formula given a number that a read of any type and one of a number type
/// both bind computes what it does of the typed read alone, whichever of the
/// three runs first: a natural 2^53 read first would add up to 2^53 + 1, which no `float` is (#1081).
#[dialog_common::test]
async fn it_computes_of_two_reads_what_it_does_of_the_typed_one() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    // Of each subject, one number held two ways.
    for (first, second) in [
        (Value::UnsignedInt(EXACT), Value::Float(EXACT as f64)),
        (Value::Float(EXACT as f64), Value::UnsignedInt(EXACT)),
        (Value::UnsignedInt(1), Value::Float(1.0)),
        (Value::Float(1.0), Value::SignedInt(1)),
    ] {
        let of = Entity::new()?;
        for (the, is) in [(the!("first/value"), first), (the!("second/value"), second)] {
            transaction = transaction.assert(AttributeStatement {
                the,
                of: of.clone(),
                is,
                cardinality: None,
            });
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let sum = Premise::Assert(Proposition::Formula(FormulaQuery::Sum(Query::<Sum> {
        of: Term::var("value"),
        with: Term::Constant(Value::UnsignedInt(1)),
        is: Term::var("sum"),
    })));
    let mut wrong = Vec::new();
    for declared in DECLARED.into_iter().filter(|(_, by)| by.is_some()) {
        for scans in [true, false] {
            let first = premise(
                "first/value",
                (None, None),
                Cardinality::One,
                "this",
                "value",
                scans,
            )?;
            let second = premise(
                "second/value",
                declared,
                Cardinality::One,
                "this",
                "value",
                scans,
            )?;
            let mut said = Vec::new();
            for premises in [
                vec![second.clone(), sum.clone()],
                vec![first, second, sum.clone()],
            ] {
                let head = serde_json::from_value(serde_json::json!({
                    "with": { "sum": { "the": "head/sum", "cardinality": "many" } }
                }))?;
                let rule = DeductiveRule::new(head, premises)?;
                let analysis = rule.analysis();
                let orders: &[&[usize]] = match analysis.premises.len() {
                    2 => &[&[0, 1]],
                    _ => &[&[0, 1, 2], &[1, 0, 2], &[0, 2, 1], &[1, 2, 0]],
                };
                for order in orders {
                    let mut bound = Environment::new();
                    let mut rows = vec![Match::new()];
                    for at in *order {
                        let step = Planner::with_types(
                            vec![analysis.premises[*at].clone()],
                            analysis.types.clone(),
                        )
                        .plan(&bound)?;
                        bound.extend(&step.binds);
                        rows = step
                            .evaluate(stream::iter(rows.into_iter().map(Ok)), &source)
                            .try_vec()
                            .await?;
                    }
                    let mut found = Vec::new();
                    for row in &rows {
                        found.push(format!("{:?}", row.lookup(&Term::var("sum"))?.content()?));
                    }
                    found.sort();
                    said.push((order.to_vec(), found));
                }
            }
            assert_eq!(said[0].1.len(), 4, "{declared:?}: {said:?}");
            for (order, found) in &said[1..] {
                if *found != said[0].1 {
                    wrong.push(format!(
                        "{declared:?}, scans: {scans}, run {order:?}: {found:?}, not {:?}",
                        said[0].1
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    Ok(())
}

/// A type asked of a variable that two reads bind answers of the number,
/// whichever of the three runs first (#1757): the same subjects in each order,
/// over one relation of numbers held in every type.
#[dialog_common::test]
async fn it_asks_a_type_of_two_reads_alike_in_every_order() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for is in [
        Value::UnsignedInt(1),
        Value::UnsignedInt(3),
        Value::UnsignedInt(300),
        Value::SignedInt(1),
        Value::SignedInt(-1),
        Value::Float(1.0),
        Value::Float(1.5),
    ] {
        transaction = transaction.assert(AttributeStatement {
            the: the!("first/value"),
            of: Entity::new()?,
            is,
            cardinality: None,
        });
    }
    transaction.commit().publish().perform(&operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let read = |by: Option<Type>| {
        premise(
            "first/value",
            (None, by),
            Cardinality::One,
            "this",
            "value",
            true,
        )
    };
    let mut wrong = Vec::new();
    for (one, other, asked, rows) in [
        (Some(Type::SignedInt), None, Type::UnsignedInt, 5),
        (Some(Type::UnsignedInt), None, Type::SignedInt, 5),
        (
            Some(Type::UnsignedInt),
            Some(Type::Float),
            Type::UnsignedInt,
            5,
        ),
        (Some(Type::Float), None, Type::UnsignedInt, 5),
        (Some(Type::U8), None, Type::UnsignedInt, 4),
        (Some(Type::UnsignedInt), None, Type::U8, 4),
    ] {
        let asked = Term::<Any>::var("value").typed_as(Kind::from(asked));
        let rule = DeductiveRule::new(
            concept("head/value", None, "many"),
            vec![read(one)?, read(other)?, asked],
        )?;
        let analysis = rule.analysis();
        for order in [[0, 1, 2], [1, 0, 2], [0, 2, 1], [1, 2, 0]] {
            let mut bound = Environment::new();
            let mut found = vec![Match::new()];
            for at in order {
                let step = Planner::with_types(
                    vec![analysis.premises[at].clone()],
                    analysis.types.clone(),
                )
                .plan(&bound)?;
                bound.extend(&step.binds);
                found = step
                    .evaluate(stream::iter(found.into_iter().map(Ok)), &source)
                    .try_vec()
                    .await?;
            }
            if found.len() != rows {
                wrong.push(format!(
                    "{one:?} and {other:?}, run {order:?}: {} rows, not {rows}",
                    found.len()
                ));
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
    /// A rule concludes the relation of its number alone from itself.
    Own,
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
        Cycle::Own => {
            let pair = serde_json::to_value(pair)?;
            let value = pair["with"]["value"].clone();
            let own: ConceptDescriptor =
                serde_json::from_value(serde_json::json!({ "with": { "value": value } }))?;
            again = read(own.clone(), Term::var("value"));
            again.terms.insert("this".into(), Term::var("next"));
            own
        }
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
/// out as one off a cycle does: by what the field's type reads.
#[dialog_common::test]
async fn a_concept_of_several_fields_on_a_cycle_meets_the_number_read() -> anyhow::Result<()> {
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
                        .filter(|(_, _, value)| finds(by, &constant, value))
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
fn paired(
    declared: Option<&str>,
    cardinality: &str,
    pick: Option<&str>,
) -> anyhow::Result<ConceptDescriptor> {
    let mut value = serde_json::json!({ "the": "cell/value", "cardinality": cardinality });
    if let Some(declared) = declared {
        value["as"] = declared.into();
    }
    if let Some(pick) = pick {
        value["pick"] = pick.into();
    }
    Ok(serde_json::from_value(serde_json::json!({ "with": {
        "mark": { "the": "mark/value", "as": "boolean:", "cardinality": "many" },
        "value": value
    } }))?)
}

/// `cell(this) := v :- from(this) = v`, the cell of type `head`.
fn concluding(from: &str, head: Option<&str>, cardinality: &str) -> anyhow::Result<DeductiveRule> {
    Ok(DeductiveRule::new(
        concept("cell/value", head, cardinality),
        vec![Premise::Assert(Proposition::Concept(read(
            concept(from, None, "many"),
            Term::var("value"),
        )))],
    )?)
}

/// Where the two numbers of a cell come from.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Sources {
    /// Both are stored.
    Stored,
    /// The first is stored, and a rule concludes the second.
    StoredAndConcluded,
    /// Each is concluded by a rule of its own.
    TwoRules,
    /// One rule concludes both, each from an entity of its own.
    OneRule,
    /// One rule concludes both, of a concept that covers the cell: while
    /// nothing is stored in the cell, the rule alone answers a read of it.
    Covered,
}

impl Sources {
    /// What is stored for the cell of `of` to hold `first` and `second`.
    fn facts(self, of: &Entity, first: &Value, second: &Value) -> Vec<(Relation, Entity, Value)> {
        let [a, b] = match self {
            Sources::Stored => [the!("cell/value"), the!("cell/value")],
            Sources::StoredAndConcluded => [the!("cell/value"), the!("copied/value")],
            Sources::TwoRules => [the!("copied/value"), the!("other/value")],
            Sources::Covered => [the!("copied/value"), the!("copied/value")],
            Sources::OneRule => {
                return [first, second]
                    .into_iter()
                    .flat_map(|value| {
                        let through = Entity::new().expect("an entity");
                        [
                            (
                                the!("via/value"),
                                of.clone(),
                                Value::Entity(through.clone()),
                            ),
                            (the!("copied/value"), through, value.clone()),
                        ]
                    })
                    .collect();
            }
        };
        vec![
            (a, of.clone(), first.clone()),
            (b, of.clone(), second.clone()),
        ]
    }

    /// The rules that conclude the cell, of type `head`.
    fn rules(self, head: Option<&str>, cardinality: &str) -> anyhow::Result<Vec<DeductiveRule>> {
        let copied = |this: &str, value: &str| {
            let mut query = read(concept("copied/value", None, "many"), Term::var(value));
            query.terms.insert("this".into(), Term::var(this));
            Premise::Assert(Proposition::Concept(query))
        };
        Ok(match self {
            Sources::Stored => vec![],
            Sources::StoredAndConcluded => vec![concluding("copied/value", head, cardinality)?],
            Sources::TwoRules => vec![
                concluding("copied/value", head, cardinality)?,
                concluding("other/value", head, cardinality)?,
            ],
            Sources::OneRule => {
                let via = read(
                    concept("via/value", Some("entity:"), "many"),
                    Term::var("through"),
                );
                vec![DeductiveRule::new(
                    concept("cell/value", head, cardinality),
                    vec![
                        Premise::Assert(Proposition::Concept(via)),
                        copied("through", "value"),
                    ],
                )?]
            }
            Sources::Covered => {
                let field = |the: &str| {
                    let mut field = serde_json::json!({ "the": the, "cardinality": cardinality });
                    if let Some(head) = head {
                        field["as"] = head.into();
                    }
                    field
                };
                let covering = serde_json::from_value(serde_json::json!({ "with": {
                    "value": field("cell/value"),
                    "spare": field("spare/value")
                } }))?;
                vec![DeductiveRule::new(
                    covering,
                    vec![copied("this", "value"), copied("this", "spare")],
                )?]
            }
        })
    }
}

/// `cell/value` read with `pick`, as a concept of one field.
fn picked(declared: Option<&str>, pick: &str) -> anyhow::Result<ConceptDescriptor> {
    let mut value = serde_json::json!({ "the": "cell/value", "cardinality": "many", "pick": pick });
    if let Some(declared) = declared {
        value["as"] = declared.into();
    }
    Ok(serde_json::from_value(
        serde_json::json!({ "with": { "value": value } }),
    )?)
}

/// Two numbers of one cell, of one revision and so of one standing, are
/// elected between by the numbers held, and a pick ranks first what the
/// field's type reads. So a concept on a cycle of rules answers the number
/// that it answers off the cycle and that the relation answers alone, meets
/// the same numbers written out, and swapping which source holds which
/// number changes no answer, whether the read elects or picks, except where
/// the read elects between two sources: there the source decides. Under many
/// both stand.
async fn elects_alike(sources: Sources) -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let numbers = [
        Value::UnsignedInt(0),
        Value::Float(0.5),
        Value::Float(-0.5),
        Value::SignedInt(-1),
        Value::UnsignedInt(1),
        Value::Float(1.0),
        Value::Float(1.5),
        decimal("1.00000000000000000001"),
        Value::Float(EXACT as f64),
        Value::UnsignedInt(EXACT + 1),
    ];
    let mut held: Vec<(Entity, usize, usize)> = Vec::new();
    let mut transaction = branch.transaction();
    for (at, first) in numbers.iter().enumerate() {
        for (beside, second) in numbers.iter().enumerate() {
            let of = Entity::new()?;
            let mut facts = sources.facts(&of, first, second);
            facts.push((the!("mark/value"), of.clone(), Value::Boolean(true)));
            for (the, of, is) in facts {
                transaction = transaction.assert(AttributeStatement {
                    the,
                    of,
                    is,
                    cardinality: None,
                });
            }
            held.push((of, at, beside));
        }
    }
    transaction.commit().publish().perform(&operator).await?;

    let mut wrong = Vec::new();
    for declared in DECLARED
        .into_iter()
        .map(|(declared, _)| declared)
        .chain([Some("decimal:0")])
    {
        // A head of no type concludes the number copied, and one of the
        // field's type what that type reads.
        for head in BTreeSet::from([None, declared]) {
            for policy in ["one", "many", "min", "max", "last"] {
                let cardinality = match policy {
                    "one" => "one",
                    _ => "many",
                };
                let picks = !matches!(policy, "one" | "many");
                let pair = paired(declared, cardinality, picks.then_some(policy))?;
                let mut reads = Vec::new();
                for cycle in [Cycle::None, Cycle::Whole, Cycle::Mark, Cycle::Own] {
                    // A component does not fold, so a concept with a pick
                    // answers nothing where the cycle runs through
                    // another of its fields, numbers or not.
                    if picks && matches!(cycle, Cycle::Whole | Cycle::Mark) {
                        continue;
                    }
                    let mut registry = RuleRegistry::new();
                    for rule in sources.rules(head, cardinality)? {
                        registry.register(rule)?;
                    }
                    if let Some(rule) = cycling(&pair, cycle)? {
                        registry.register(rule)?;
                    }
                    reads.push((cycle, TestEnv::new(&branch, &operator, registry)));
                }
                let asked = [Term::var("value")]
                    .into_iter()
                    .chain(numbers.iter().cloned().map(Term::Constant));
                for value in asked {
                    let mut answers = Vec::new();
                    // A fold refuses to order a float beside a whole number,
                    // which only a field of no type gives it. A pick of
                    // several fields is one, and any pick on a cycle.
                    let refuses = picks && policy != "last" && declared.is_none();
                    for (cycle, source) in &reads {
                        if refuses && *cycle != Cycle::None {
                            continue;
                        }
                        let relation = match picks {
                            true => picked(declared, policy)?,
                            false => concept("cell/value", declared, cardinality),
                        };
                        let query = read(relation, value.clone()).conformed();
                        answers.push(("the relation", cycle, rows(source, query).await?));
                        if refuses {
                            continue;
                        }
                        let query = read_pair(pair.clone(), "this", value.clone()).conformed();
                        answers.push(("the pair", cycle, rows(source, query).await?));
                    }
                    let answers: Vec<_> = answers
                        .into_iter()
                        .map(|(what, cycle, rows)| {
                            let mut of: BTreeMap<Entity, Vec<Option<Value>>> = BTreeMap::new();
                            for (this, value) in rows {
                                of.entry(this).or_default().push(value);
                            }
                            // Off a cycle each stored fact under many is a
                            // row, on one each number is.
                            if policy == "many" && sources == Sources::Stored {
                                of.values_mut().for_each(Vec::dedup);
                            }
                            (what, cycle, of)
                        })
                        .collect();
                    let (_, _, off) = &answers[0];
                    for (of, at, beside) in &held {
                        let case = format!(
                            "{sources:?} {declared:?} {policy} head: {head:?} {value:?}, {:?} \
                             and {:?}",
                            numbers[*at], numbers[*beside]
                        );
                        for (what, cycle, found) in &answers[1..] {
                            if found.get(of) != off.get(of) {
                                wrong.push(format!(
                                    "{case}, {what} cycle: {cycle:?}: {:?}, not {:?}",
                                    found.get(of),
                                    off.get(of)
                                ));
                            }
                        }
                        // A stored number is held as it is, and one a head
                        // of a type concludes as that type reads it: they
                        // are no longer the two numbers swapped.
                        if head.is_some() && sources == Sources::StoredAndConcluded {
                            continue;
                        }
                        // Where the two stand equal and come from two sources,
                        // the source decides before the numbers do: what is
                        // stored over what a rule concludes, and the later
                        // rule over the earlier (`tie_tests`). Swapped, the
                        // other number is that source's. A pick, `last`, asks
                        // no source (#2426), so swapping changes nothing there.
                        let by_source =
                            matches!(sources, Sources::StoredAndConcluded | Sources::TwoRules);
                        if by_source && policy == "one" {
                            continue;
                        }
                        let (swapped, _, _) = &held[beside * numbers.len() + at];
                        for (what, cycle, found) in &answers {
                            if found.get(of) != found.get(swapped) {
                                wrong.push(format!(
                                    "{case}, {what} cycle: {cycle:?} SWAPPED: {:?} and {:?}",
                                    found.get(of),
                                    found.get(swapped)
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    let shown: Vec<_> = wrong.iter().step_by(wrong.len() / 40 + 1).collect();
    assert!(wrong.is_empty(), "{} wrong: {shown:#?}", wrong.len());
    Ok(())
}

/// [`elects_alike`], both numbers stored.
#[dialog_common::test]
async fn a_field_elects_alike_between_two_stored_numbers() -> anyhow::Result<()> {
    elects_alike(Sources::Stored).await
}

/// [`elects_alike`], a stored number beside a concluded one.
#[dialog_common::test]
async fn a_field_elects_alike_between_a_stored_number_and_a_concluded_one() -> anyhow::Result<()> {
    elects_alike(Sources::StoredAndConcluded).await
}

/// [`elects_alike`], each number concluded by its own rule.
#[dialog_common::test]
async fn a_field_elects_alike_between_the_numbers_of_two_rules() -> anyhow::Result<()> {
    elects_alike(Sources::TwoRules).await
}

/// [`elects_alike`], both numbers concluded by one rule.
#[dialog_common::test]
async fn a_field_elects_alike_between_two_numbers_of_one_rule() -> anyhow::Result<()> {
    elects_alike(Sources::OneRule).await
}

/// [`elects_alike`], both numbers concluded by a rule that covers the cell.
#[dialog_common::test]
async fn a_field_elects_alike_between_two_numbers_of_a_covering_rule() -> anyhow::Result<()> {
    elects_alike(Sources::Covered).await
}

/// A pick beside another number field of the concept: each is met by what
/// its type reads where it is written out, one field, the other or both,
/// and is given so where it is not. Two numbers of the other field that
/// read as one are one answer.
#[dialog_common::test]
async fn a_pick_beside_another_number_meets_the_numbers_read() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let of = Entity::new()?;
    let mut transaction = branch.transaction();
    for (the, is) in [
        (the!("copied/value"), Value::Float(1.5)),
        (the!("cell/value"), Value::UnsignedInt(3)),
        (the!("size/value"), Value::Float(2.5)),
        (the!("size/value"), Value::UnsignedInt(2)),
        (the!("size/value"), Value::Float(7.5)),
    ] {
        transaction = transaction.assert(AttributeStatement {
            the,
            of: of.clone(),
            is,
            cardinality: None,
        });
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut registry = RuleRegistry::new();
    registry.register(concluding("copied/value", None, "many")?)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let sized: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "size": { "the": "size/value", "as": "natural:", "cardinality": "many" },
        "value": { "the": "cell/value", "as": "natural:", "cardinality": "many", "pick": "min" }
    } }))?;
    let natural = Value::UnsignedInt;
    let written = |number: Value| Term::Constant(number);
    for (size, value, expected) in [
        (None, None, vec![(2, 1), (7, 1)]),
        // The least is the 1.5, which a natural reads as 1.
        (None, Some(natural(1)), vec![(2, 1), (7, 1)]),
        (None, Some(Value::Float(1.0)), vec![(2, 1), (7, 1)]),
        (None, Some(Value::Float(1.5)), vec![]),
        (Some(natural(2)), None, vec![(2, 1)]),
        (Some(Value::Float(2.5)), None, vec![]),
        (Some(natural(7)), None, vec![(7, 1)]),
        (Some(natural(2)), Some(Value::Float(1.5)), vec![]),
        (Some(natural(7)), Some(natural(1)), vec![(7, 1)]),
        (Some(natural(2)), Some(natural(1)), vec![(2, 1)]),
    ] {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert(
            "size".into(),
            size.clone().map_or(Term::var("size"), written),
        );
        terms.insert(
            "value".into(),
            value.clone().map_or(Term::var("value"), written),
        );
        let query = ConceptQuery {
            predicate: sized.clone(),
            terms,
        };
        let rows = query
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        // A field written out binds nothing: the row stands for what it asks.
        let mut found: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row.value_of("size").cloned(),
                    row.value_of("value").cloned(),
                )
            })
            .collect();
        found.sort_by_key(|row| format!("{row:?}"));
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(at, picked)| {
                (
                    size.is_none().then_some(natural(at)),
                    value.is_none().then_some(natural(picked)),
                )
            })
            .collect();
        assert_eq!(found, expected, "size {size:?}, value {value:?}");
    }
    Ok(())
}
