//! Numbers through the query engine, pinned as tests.
//!
//! The store keys every number in one band by value: the natural `3`,
//! the integer `+3` and the float `3.0` are one value, and a raw read
//! gives the narrowest type holding the number. The number types are
//! lenses over that one domain: `natural:` floors a fraction and does
//! not see a negative, a sized type sees only its range, a float type
//! sees every number. Writes are strict:
//! a field takes only what its type holds exactly. Each test here
//! states one of those claims and checks it end to end, from a stored
//! fact through a scan, a concept field, a rule or an encoding.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::query::all::AttributeQueryAll;
use crate::attribute::query::only::AttributeQueryOnly;
use crate::attribute::{AttributeStatement, Relation};
use crate::concept::descriptor::ConceptStatement;
use crate::constraint::AtLeast;
use crate::corpus::{CorpusRelation, Type};
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{
    AttributeQuery, Cardinality, Claim, ConceptDescriptor, ConceptQuery, DeductiveRule,
    DynamicAttributeQuery, Entity, Match, Parameters, Premise, PremiseQuery, Proposition, Term,
    TypeError, Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use std::collections::BTreeSet;

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

fn natural(number: u128) -> Value {
    Value::UnsignedInt(number)
}

fn integer(number: i128) -> Value {
    Value::SignedInt(number)
}

fn float(number: f64) -> Value {
    Value::Float(number)
}

/// `values` in one order on every target: by their debug rendering,
/// since [`Value`] has no total order.
fn sorted(mut values: Vec<Value>) -> Vec<Value> {
    values.sort_by_key(|value| format!("{value:?}"));
    values
}

/// The relation `name` names, composed at runtime.
fn relation(name: &str) -> anyhow::Result<Relation> {
    Ok(Relation::from(CorpusRelation::try_from(name.to_string())?))
}

/// Store each of `values` under `the` of its own fresh entity, in one
/// commit, and return the entities in the order of the values.
async fn store(
    branch: &Branch,
    operator: &Operator,
    the: &Relation,
    values: &[Value],
) -> anyhow::Result<Vec<Entity>> {
    let mut entities = Vec::new();
    let mut transaction = branch.transaction();
    for value in values {
        let of = Entity::new()?;
        entities.push(of.clone());
        transaction = transaction.assert(AttributeStatement {
            the: the.clone(),
            of,
            is: value.clone(),
            cardinality: None,
        });
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(entities)
}

/// Every value an `AttributeQueryAll` over `the` yields into the `is`
/// term, sorted.
async fn scan(source: &TestEnv<'_>, the: &Relation, is: Term<Any>) -> anyhow::Result<Vec<Value>> {
    let query = AttributeQueryAll::new(
        Term::from(the.clone()),
        Term::<Entity>::var("e"),
        is,
        Term::var("cause"),
    );
    let results = query.perform(source).try_vec().await?;
    Ok(sorted(
        results.iter().map(|claim| claim.is().clone()).collect(),
    ))
}

/// A one-field concept over `the`, declared `as` (none for an untyped
/// field) and read under `cardinality` (none for the default).
fn field_concept(
    the: &str,
    declared: Option<&str>,
    cardinality: Option<&str>,
) -> ConceptDescriptor {
    let mut field = serde_json::Map::new();
    field.insert("the".into(), serde_json::Value::String(the.into()));
    if let Some(declared) = declared {
        field.insert("as".into(), serde_json::Value::String(declared.into()));
    }
    if let Some(cardinality) = cardinality {
        field.insert(
            "cardinality".into(),
            serde_json::Value::String(cardinality.into()),
        );
    }
    serde_json::from_value(serde_json::json!({ "with": { "value": field } }))
        .expect("a one-field concept is well formed")
}

/// The values the field of `concept` binds for every entity, sorted.
async fn field_values(
    source: &TestEnv<'_>,
    concept: &ConceptDescriptor,
) -> anyhow::Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("who"));
    terms.insert("value".into(), Term::var("value"));
    let rows = ConceptQuery {
        terms,
        predicate: concept.clone(),
    }
    .evaluate(Match::new().seed(), source)
    .try_vec()
    .await?;
    let values = rows
        .iter()
        .map(|row| row.lookup(&Term::<Any>::var("value"))?.content())
        .collect::<Result<Vec<Value>, crate::EvaluationError>>()?;
    Ok(sorted(values))
}

/// How many entities the field of `concept` has equal to `constant`.
async fn field_matches(
    source: &TestEnv<'_>,
    concept: &ConceptDescriptor,
    constant: Value,
) -> anyhow::Result<usize> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("who"));
    terms.insert("value".into(), Term::Constant(constant));
    let rows = ConceptQuery {
        terms,
        predicate: concept.clone(),
    }
    .evaluate(Match::new().seed(), source)
    .try_vec()
    .await?;
    Ok(rows.len())
}

/// The statement writing `value` into the one field of `concept` for a
/// fresh entity, type-checked as the concept's builder checks it (the
/// builder takes typed Rust values; this takes a [`Value`]).
fn typed_write(concept: &ConceptDescriptor, value: Value) -> Result<ConceptStatement, TypeError> {
    let (name, field) = concept.with().iter().next().expect("a concept has a field");
    let attribution = field
        .descriptor()
        .resolve(value)
        .map_err(|error| error.at(name.to_string()))?;
    Ok(ConceptStatement {
        this: Entity::new().expect("a fresh entity"),
        with: vec![attribution],
    })
}

/// The live claims of `the` of `of`: the one a cardinality-one read
/// elects.
async fn live_claims(
    source: &TestEnv<'_>,
    the: &Relation,
    of: &Entity,
) -> anyhow::Result<Vec<Claim>> {
    Ok(DynamicAttributeQuery::new(
        Term::from(the.clone()),
        Term::from(of.clone()),
        Term::var("v"),
        Term::var("cause"),
        Some(Cardinality::One),
    )
    .perform(source)
    .try_vec()
    .await?)
}

fn compile(json: serde_json::Value) -> anyhow::Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json)?;
    Ok(descriptor.compile()?)
}

/// `head(this) := v :- body(this) = v`, with the head declared `head_as`
/// and the body field read `body_as`.
fn copy_rule(
    head: &str,
    head_as: &str,
    body: &str,
    body_as: &str,
) -> anyhow::Result<DeductiveRule> {
    compile(serde_json::json!({
        "deduce": { "with": { "v": { "the": head, "as": head_as, "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "v": { "the": body, "as": body_as, "cardinality": "many" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))
}

/// A constant names a number, not a spelling, through a cardinality-one
/// scan as through a cardinality-many one: `+41` and `41.0` find the
/// stored natural `41`, `-41` and `41.5` find nothing, and the claim
/// found carries the number as it is stored, which is the constant's
/// number: a constant reads no row through its own type (#1145).
#[dialog_common::test]
async fn a_constant_of_any_number_type_finds_the_number_through_a_cardinality_one_scan()
-> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store(&branch, &operator, &the!("person/age"), &[natural(41)]).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    for (constant, found) in [
        (natural(41), 1),
        (integer(41), 1),
        (float(41.0), 1),
        (integer(-41), 0),
        (float(41.5), 0),
        (natural(42), 0),
    ] {
        for cardinality in [Cardinality::One, Cardinality::Many] {
            let query = DynamicAttributeQuery::new(
                Term::from(the!("person/age")),
                Term::<Entity>::var("e"),
                Term::Constant(constant.clone()),
                Term::var("cause"),
                Some(cardinality),
            );
            let results = query.perform(&source).try_vec().await?;
            assert_eq!(results.len(), found, "{constant:?} under {cardinality:?}");
            for claim in results {
                assert_eq!(
                    claim.is(),
                    &natural(41),
                    "the claim holds the stored number"
                );
                assert!(claim.is().same_number(&constant));
            }
        }
    }
    Ok(())
}

/// A numeric constant finds the stored numbers that are it, whatever
/// type holds them (#1145): over stored `4`, `4.0`, `4.3`, `-3` and
/// `-2.5`, the natural `4`, the integer `4` and the float `4.0` find
/// `4` and `4.0`, the float `4.3` finds `4.3`, the natural `2` finds
/// nothing, and the integer `-3` and the float `-3.0` find `-3`. The
/// same counts come through a cardinality-many scan and a
/// cardinality-one scan.
fn lens_cases() -> Vec<(Value, usize)> {
    vec![
        (natural(4), 2),
        (integer(4), 2),
        (float(4.0), 2),
        (float(4.3), 1),
        (natural(2), 0),
        (integer(-3), 1),
        (float(-3.0), 1),
    ]
}

/// The rows [`lens_cases`] match against.
async fn store_lens_rows(branch: &Branch, operator: &Operator) -> anyhow::Result<()> {
    store(
        branch,
        operator,
        &the!("score/value"),
        &[natural(4), float(4.0), float(4.3), integer(-3), float(-2.5)],
    )
    .await?;
    Ok(())
}

/// A numeric constant matches by its value through a cardinality-many
/// scan and a cardinality-one scan alike (see [`lens_cases`]).
#[dialog_common::test]
async fn a_constant_matches_by_its_value_in_both_scans() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store_lens_rows(&branch, &operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    for (constant, found) in lens_cases() {
        for cardinality in [Cardinality::Many, Cardinality::One] {
            let query = DynamicAttributeQuery::new(
                Term::from(the!("score/value")),
                Term::<Entity>::var("e"),
                Term::Constant(constant.clone()),
                Term::var("cause"),
                Some(cardinality),
            );
            let results = query.perform(&source).try_vec().await?;
            assert_eq!(results.len(), found, "{constant:?} under {cardinality:?}");
        }
    }
    Ok(())
}

/// A numeric constant matches by its value through a concept field too
/// (see [`lens_cases`]), whether the field is declared `natural:`,
/// `number:` or left untyped: a constant is the number it is, never read
/// through the field's type (#1145), so under `natural:` the natural `4`
/// finds `4` and `4.0` and not the `4.3` the type reads as `4`, which the
/// float `4.3` finds. The field reads no negative number under
/// `natural:`, so there the integer `-3` and the float `-3.0` find
/// nothing.
#[dialog_common::test]
async fn a_constant_matches_by_its_value_in_a_concept_field() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store_lens_rows(&branch, &operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    for declared in [Some("natural:"), Some("number:"), None] {
        let concept = field_concept("score/value", declared, Some("many"));
        for (constant, found) in lens_cases() {
            let found = if declared == Some("natural:")
                && constant.clone().viewed_as(Type::UnsignedInt).is_none()
            {
                0
            } else {
                found
            };
            assert_eq!(
                field_matches(&source, &concept, constant.clone()).await?,
                found,
                "{constant:?} under {declared:?}"
            );
        }
    }
    Ok(())
}

/// A constant finds a stored number through a concept field whatever
/// the field declares: under `natural:`, under `number:` and under no
/// type at all, `+41` and `41.0` find the natural `41`, and `41.5` and
/// `-41` find nothing.
#[dialog_common::test]
async fn a_constant_of_any_number_type_finds_the_number_through_a_concept_field()
-> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store(&branch, &operator, &the!("person/age"), &[natural(41)]).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    for declared in [Some("natural:"), Some("number:"), None] {
        let concept = field_concept("person/age", declared, None);
        for (constant, found) in [
            (natural(41), 1),
            (integer(41), 1),
            (float(41.0), 1),
            (float(41.5), 0),
            (integer(-41), 0),
        ] {
            assert_eq!(
                field_matches(&source, &concept, constant.clone()).await?,
                found,
                "{constant:?} under {declared:?}"
            );
        }
    }
    Ok(())
}

/// A typed variable over mixed rows admits what its lens sees and binds
/// the viewed value: `natural:` floors `2.5` to `2` and drops `-3` and
/// infinity, `natural:8` drops `300`, `float:` reads each as a float, `integer:` sees `-3` and `number:` reads every row raw. `-0.0`
/// is the number zero, so it reads as the natural `0`; `1e30` is a whole
/// number, so it reads as the natural `10^30`.
#[dialog_common::test]
async fn typed_variables_read_mixed_rows_through_their_lens() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store(
        &branch,
        &operator,
        &the!("score/value"),
        &[
            natural(5),
            float(2.5),
            integer(-3),
            natural(300),
            float(1e30),
            float(-0.0),
            float(f64::INFINITY),
        ],
    )
    .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let big: u128 = 10u128.pow(30);

    let cases: Vec<(Kind, Vec<Value>)> = vec![
        (
            Kind::from(Type::UnsignedInt),
            vec![
                natural(5),
                natural(2),
                natural(300),
                natural(big),
                natural(0),
            ],
        ),
        (
            Kind::from(Type::SignedInt),
            vec![
                integer(5),
                integer(2),
                integer(-3),
                integer(300),
                integer(big as i128),
                integer(0),
            ],
        ),
        (
            Kind::from(Type::Float),
            vec![
                float(5.0),
                float(2.5),
                float(-3.0),
                float(300.0),
                float(1e30),
                float(0.0),
                float(f64::INFINITY),
            ],
        ),
        (
            Kind::from(Type::U8),
            vec![natural(5), natural(2), natural(0)],
        ),
        (
            Kind::from(Type::I8),
            vec![integer(5), integer(2), integer(-3), integer(0)],
        ),
        (
            Kind::from(Type::I32),
            vec![
                integer(5),
                integer(2),
                integer(-3),
                integer(300),
                integer(0),
            ],
        ),
        (
            Kind::from(Type::Float),
            vec![
                float(5.0),
                float(2.5),
                float(-3.0),
                float(300.0),
                float(1e30),
                float(0.0),
                float(f64::INFINITY),
            ],
        ),
        (
            Kind::from(Primitive::NUMERIC),
            vec![
                natural(5),
                float(2.5),
                integer(-3),
                natural(300),
                natural(big),
                natural(0),
                float(f64::INFINITY),
            ],
        ),
    ];
    for (kind, expected) in cases {
        let actual = scan(
            &source,
            &the!("score/value"),
            Term::var("v").with_kind(kind.clone()),
        )
        .await?;
        assert_eq!(actual, sorted(expected), "{kind}");
    }
    Ok(())
}

/// A bound on a kind applies to what the kind's lens reads: natural
/// `>= 2` sees `2.5` (as `2`), `3` and `5` and not `1.5` or `-3`; natural
/// `<= 2` sees `2.5` (as `2`) and `1.5` (as `1`) and not `3`; integer
/// `>= -3` sees `-2.5` (as `-3`); float `>= 2` sees `2.5`, `3.0` and
/// `5.0` as they are; a strict bound drops the bound itself; a sized kind
/// restricts the rows to its range too; and a `number:` kind compares
/// every number as it is.
#[dialog_common::test]
async fn kind_bounds_apply_through_the_lens() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store(
        &branch,
        &operator,
        &the!("score/value"),
        &[
            float(1.5),
            float(2.5),
            natural(3),
            natural(5),
            integer(-3),
            float(-2.5),
            natural(300),
        ],
    )
    .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let cases: Vec<(Kind, Vec<Value>)> = vec![
        (
            Kind::from(Type::UnsignedInt)
                .with_interval(&natural(2), true, true)
                .expect("numeric admits an interval"),
            vec![natural(2), natural(3), natural(5), natural(300)],
        ),
        (
            Kind::from(Type::UnsignedInt)
                .with_interval(&natural(3), false, true)
                .expect("numeric admits an interval"),
            vec![natural(5), natural(300)],
        ),
        (
            Kind::from(Type::UnsignedInt)
                .with_interval(&natural(2), true, false)
                .expect("numeric admits an interval"),
            vec![natural(1), natural(2)],
        ),
        (
            Kind::from(Type::UnsignedInt)
                .with_interval(&natural(2), false, false)
                .expect("numeric admits an interval"),
            vec![natural(1)],
        ),
        (
            Kind::from(Type::Float)
                .with_interval(&natural(2), true, false)
                .expect("numeric admits an interval"),
            vec![float(1.5), float(-3.0), float(-2.5)],
        ),
        (
            Kind::from(Primitive::NUMERIC)
                .with_interval(&natural(2), true, false)
                .expect("numeric admits an interval"),
            vec![float(1.5), integer(-3), float(-2.5)],
        ),
        (
            Kind::from(Type::SignedInt)
                .with_interval(&integer(-3), true, true)
                .expect("numeric admits an interval"),
            vec![
                integer(-3),
                integer(-3),
                integer(1),
                integer(2),
                integer(3),
                integer(5),
                integer(300),
            ],
        ),
        (
            Kind::from(Type::Float)
                .with_interval(&natural(2), true, true)
                .expect("numeric admits an interval"),
            vec![float(2.5), float(3.0), float(5.0), float(300.0)],
        ),
        (
            Kind::from(Type::U8)
                .with_interval(&natural(2), true, true)
                .expect("numeric admits an interval"),
            vec![natural(2), natural(3), natural(5)],
        ),
        (
            Kind::from(Primitive::NUMERIC)
                .with_interval(&natural(2), true, true)
                .expect("numeric admits an interval"),
            vec![float(2.5), natural(3), natural(5), natural(300)],
        ),
    ];
    for (kind, expected) in cases {
        let actual = scan(
            &source,
            &the!("score/value"),
            Term::var("v").with_kind(kind.clone()),
        )
        .await?;
        assert_eq!(actual, sorted(expected), "{kind}");
    }
    Ok(())
}

/// Both sides of an interval apply through the lens together: natural in
/// `[2, 5)` sees `2.5` (as `2`) and `3`, not `5`; integer in `(-3, 2]`
/// sees `1.5` (as `1`) and `2.5` (as `2`), and not `-2.5`, which the
/// integer lens reads as `-3`, the excluded bound.
#[dialog_common::test]
async fn two_sided_kind_intervals_bracket_the_number_band() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store(
        &branch,
        &operator,
        &the!("score/value"),
        &[
            float(1.5),
            float(2.5),
            natural(3),
            natural(5),
            integer(-3),
            float(-2.5),
        ],
    )
    .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let natural_band = Kind::from(Type::UnsignedInt)
        .with_interval(&natural(2), true, true)
        .expect("numeric admits an interval")
        .with_interval(&natural(5), false, false)
        .expect("the meet keeps both bounds");
    assert_eq!(
        scan(
            &source,
            &the!("score/value"),
            Term::var("v").with_kind(natural_band)
        )
        .await?,
        sorted(vec![natural(2), natural(3)])
    );

    let integer_band = Kind::from(Type::SignedInt)
        .with_interval(&integer(-3), false, true)
        .expect("numeric admits an interval")
        .with_interval(&integer(2), true, false)
        .expect("the meet keeps both bounds");
    assert_eq!(
        scan(
            &source,
            &the!("score/value"),
            Term::var("v").with_kind(integer_band)
        )
        .await?,
        sorted(vec![integer(1), integer(2)])
    );
    Ok(())
}

/// A concept field reads mixed stored values through the type it
/// declares: `natural:` reads `2.5` as `2` and skips `-3`, `natural:8`
/// skips `300`, `float:` reads `3` as `3.0`, `integer:32` skips `2^40`,
/// and `number:` yields each number as its narrowest type.
#[dialog_common::test]
async fn concept_fields_read_mixed_stored_values_through_their_declared_type() -> anyhow::Result<()>
{
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store(
        &branch,
        &operator,
        &the!("score/value"),
        &[
            float(2.5),
            integer(-3),
            natural(300),
            natural(3),
            natural(1 << 40),
        ],
    )
    .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let cases: Vec<(&str, Vec<Value>)> = vec![
        (
            "natural:",
            vec![natural(2), natural(300), natural(3), natural(1 << 40)],
        ),
        ("natural:8", vec![natural(2), natural(3)]),
        (
            "float:",
            vec![
                float(2.5),
                float(-3.0),
                float(300.0),
                float(3.0),
                float((1u64 << 40) as f64),
            ],
        ),
        (
            "integer:32",
            vec![integer(2), integer(-3), integer(300), integer(3)],
        ),
        (
            "number:",
            vec![
                float(2.5),
                integer(-3),
                natural(300),
                natural(3),
                natural(1 << 40),
            ],
        ),
    ];
    for (declared, expected) in cases {
        let concept = field_concept("score/value", Some(declared), Some("many"));
        assert_eq!(
            field_values(&source, &concept).await?,
            sorted(expected),
            "{declared}"
        );
    }
    Ok(())
}

/// Through a typed concept field a stored number outside the type's
/// range is not observable at all, and one inside it is observed at the
/// type's precision: each width's maximum and minimum are seen, one past
/// either is not, a half past the maximum floors onto it for an integer
/// type, a fraction floors, and the float types see every number their
/// precision reaches.
#[dialog_common::test]
async fn sized_concept_fields_observe_only_their_range_at_their_precision() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let big: u128 = 10u128.pow(30);
    let cases: Vec<(&str, &str, Vec<Value>, Vec<Value>)> = vec![
        (
            "n8",
            "natural:8",
            vec![
                natural(0),
                integer(-1),
                float(2.5),
                natural(255),
                float(255.5),
                natural(256),
            ],
            vec![natural(0), natural(2), natural(255), natural(255)],
        ),
        (
            "n16",
            "natural:16",
            vec![
                natural(65_535),
                float(65_535.5),
                natural(65_536),
                integer(-1),
                float(0.5),
            ],
            vec![natural(65_535), natural(65_535), natural(0)],
        ),
        (
            "n32",
            "natural:32",
            vec![
                natural(4_294_967_295),
                float(4_294_967_295.5),
                natural(4_294_967_296),
                float(-0.5),
            ],
            vec![natural(4_294_967_295), natural(4_294_967_295)],
        ),
        (
            "n64",
            "natural:64",
            vec![
                natural(u64::MAX as u128),
                natural(1 << 64),
                integer(-1),
                natural(0),
                float(1.9),
            ],
            vec![natural(u64::MAX as u128), natural(0), natural(1)],
        ),
        (
            "n128",
            "natural:128",
            vec![
                natural(u128::MAX),
                integer(-1),
                float(2.5),
                float(1e30),
                float(f64::MAX),
            ],
            vec![natural(u128::MAX), natural(2), natural(big)],
        ),
        (
            "i8",
            "integer:8",
            vec![
                natural(127),
                float(127.5),
                natural(128),
                integer(-128),
                float(-128.5),
                integer(-129),
                float(2.5),
                float(-2.5),
            ],
            vec![
                integer(127),
                integer(127),
                integer(-128),
                integer(2),
                integer(-3),
            ],
        ),
        (
            "i16",
            "integer:16",
            vec![
                natural(32_767),
                natural(32_768),
                integer(-32_768),
                integer(-32_769),
                float(0.5),
            ],
            vec![integer(32_767), integer(-32_768), integer(0)],
        ),
        (
            "i32",
            "integer:32",
            vec![
                natural(2_147_483_647),
                natural(2_147_483_648),
                integer(-2_147_483_648),
                integer(-2_147_483_649),
                natural(1 << 40),
            ],
            vec![integer(2_147_483_647), integer(-2_147_483_648)],
        ),
        (
            "i64",
            "integer:64",
            vec![
                natural(i64::MAX as u128),
                natural(1 << 63),
                integer(i64::MIN as i128),
                integer(i64::MIN as i128 - 1),
                float(2.5),
            ],
            vec![
                integer(i64::MAX as i128),
                integer(i64::MIN as i128),
                integer(2),
            ],
        ),
        (
            "i128",
            "integer:128",
            vec![
                integer(i128::MIN),
                natural(i128::MAX as u128),
                natural(u128::MAX),
                float(-2.5),
                float(1e30),
                float(f64::MAX),
            ],
            vec![
                integer(i128::MIN),
                integer(i128::MAX),
                integer(-3),
                integer(big as i128),
            ],
        ),
        (
            "natural",
            "natural:",
            vec![
                natural(0),
                integer(-1),
                float(2.5),
                float(-0.5),
                natural(u128::MAX),
                float(f64::MAX),
                float(f64::INFINITY),
            ],
            vec![natural(0), natural(2), natural(u128::MAX)],
        ),
        (
            "integer",
            "integer:",
            vec![
                integer(-1),
                float(2.5),
                float(-2.5),
                natural(u128::MAX),
                integer(i128::MIN),
                float(f64::INFINITY),
                float(f64::NEG_INFINITY),
            ],
            vec![integer(-1), integer(2), integer(-3), integer(i128::MIN)],
        ),
        (
            "float",
            "float:",
            vec![
                integer(-1),
                float(2.5),
                natural(u128::MAX),
                integer(i128::MIN),
                float(f64::INFINITY),
                float(f64::NEG_INFINITY),
                natural(0),
            ],
            vec![
                float(-1.0),
                float(2.5),
                float(u128::MAX as f64),
                float(i128::MIN as f64),
                float(f64::INFINITY),
                float(f64::NEG_INFINITY),
                float(0.0),
            ],
        ),
    ];
    for (name, _, values, _) in &cases {
        store(
            &branch,
            &operator,
            &relation(&format!("bound/{name}"))?,
            values,
        )
        .await?;
    }
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    for (name, declared, _, expected) in cases {
        let concept = field_concept(&format!("bound/{name}"), Some(declared), Some("many"));
        assert_eq!(
            field_values(&source, &concept).await?,
            sorted(expected),
            "{declared}"
        );
    }
    Ok(())
}

/// A conclusion realized from a `natural:` field over a stored `2.5`
/// gives `2` to a typed getter: `ConceptConclusion::get::<u64>` reads the
/// viewed value, and a float getter of the same conclusion is refused,
/// because the row holds a natural.
#[dialog_common::test]
async fn a_conclusion_reads_a_natural_field_as_the_floored_natural() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let entities = store(&branch, &operator, &the!("score/value"), &[float(2.5)]).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let mut terms = Parameters::new();
    terms.insert(
        "this".into(),
        Term::Constant(Value::Entity(entities[0].clone())),
    );
    terms.insert("value".into(), Term::var("value"));
    let query = ConceptQuery {
        terms,
        predicate: field_concept("score/value", Some("natural:"), None),
    };
    let rows = query
        .clone()
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    assert_eq!(rows.len(), 1);
    let conclusion = query.realize(rows[0].clone())?;
    assert_eq!(conclusion.get::<u64>("value")?, 2);
    assert_eq!(conclusion.get::<u8>("value")?, 2);
    assert!(
        matches!(
            conclusion.get::<f64>("value"),
            Err(crate::EvaluationError::UnboundVariable { .. })
        ),
        "the row holds the natural 2, which is no float"
    );
    Ok(())
}

/// A rule body reading a typed field derives the viewed values: a head
/// over `natural:` fed by a `natural:` read of mixed rows derives `2`
/// from `2.5`, skips `-3`, and keeps `300` and `3`; a head over `float:`
/// fed by a `float:` read derives every row as a float.
#[dialog_common::test]
async fn a_rule_body_reads_a_typed_field_through_its_lens() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    store(
        &branch,
        &operator,
        &the!("score/value"),
        &[float(2.5), integer(-3), natural(300), natural(3)],
    )
    .await?;
    let mut registry = RuleRegistry::new();
    registry.register(copy_rule(
        "score/whole",
        "natural:",
        "score/value",
        "natural:",
    )?)?;
    registry.register(copy_rule("score/real", "float:", "score/value", "float:")?)?;
    registry.register(copy_rule(
        "score/small",
        "natural:8",
        "score/value",
        "natural:8",
    )?)?;
    let source = TestEnv::new(&branch, &operator, registry);

    assert_eq!(
        field_values(
            &source,
            &field_concept("score/whole", Some("natural:"), Some("many"))
        )
        .await?,
        sorted(vec![natural(2), natural(300), natural(3)])
    );
    assert_eq!(
        field_values(
            &source,
            &field_concept("score/real", Some("float:"), Some("many"))
        )
        .await?,
        sorted(vec![float(2.5), float(-3.0), float(300.0), float(3.0)])
    );
    assert_eq!(
        field_values(
            &source,
            &field_concept("score/small", Some("natural:8"), Some("many"))
        )
        .await?,
        sorted(vec![natural(2), natural(3)])
    );
    Ok(())
}

/// A typed field takes only what its type holds exactly, whatever type
/// spells the number: `natural:` takes `41`, `+41` and `41.0` and refuses
/// `2.5` and `-1`; `natural:8` refuses `256` and `2.5` and takes `255`
/// and `255.0`; `float:` takes `3.0`, `3` and `2.5`; `integer:` takes `-1`
/// and `1`; `number:` takes any number and refuses text. Each refusal is
/// a `TypeError::TypeMismatch` naming the field, raised before anything
/// is written, and an accepted value is written as it was spelled.
#[dialog_common::test]
async fn typed_concept_writes_take_only_what_the_type_holds() -> anyhow::Result<()> {
    let concept = |declared: &str| field_concept("write/value", Some(declared), None);
    let accepted: Vec<(&str, Value)> = vec![
        ("natural:", natural(41)),
        ("natural:", integer(41)),
        ("natural:", float(41.0)),
        ("natural:", natural(u128::MAX)),
        ("natural:8", natural(255)),
        ("natural:8", float(255.0)),
        ("natural:8", integer(7)),
        ("natural:64", integer(41)),
        ("integer:", integer(-1)),
        ("integer:", natural(1)),
        ("integer:", integer(i128::MIN)),
        ("integer:8", integer(-128)),
        ("integer:8", natural(127)),
        ("float:", float(3.0)),
        ("float:", natural(3)),
        ("float:", float(2.5)),
        ("float:", float(f64::INFINITY)),
        ("float:", float(0.1)),
        ("number:", float(2.5)),
        ("number:", integer(-1)),
        ("number:", natural(u128::MAX)),
    ];
    for (declared, value) in accepted {
        let statement = typed_write(&concept(declared), value.clone());
        assert!(statement.is_ok(), "{declared} holds {value:?}");
        let statement = statement.expect("checked");
        assert_eq!(statement.with.len(), 1);
        assert_eq!(
            statement.with[0].is, value,
            "the value is written as given, the band makes it one number"
        );
    }

    let refused: Vec<(&str, Value)> = vec![
        ("natural:", float(2.5)),
        ("natural:", integer(-1)),
        ("natural:8", natural(256)),
        ("natural:8", float(2.5)),
        ("natural:8", integer(-1)),
        ("integer:8", integer(-129)),
        ("integer:8", natural(128)),
        ("integer:", float(2.5)),
        ("integer:", natural(u128::MAX)),
        ("number:", Value::String("3".into())),
    ];
    for (declared, value) in refused {
        let statement = typed_write(&concept(declared), value.clone());
        assert!(
            matches!(
                &statement,
                Err(TypeError::TypeMismatch { binding, .. }) if binding == "value"
            ),
            "{declared} refuses {value:?}: {statement:?}"
        );
    }
    Ok(())
}

/// A refused write writes nothing, and an accepted write of a float
/// into `natural:8` lands in the number band as the natural it names:
/// `255.0` reads back raw as the natural `255`.
#[dialog_common::test]
async fn a_refused_typed_write_leaves_the_store_untouched() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let concept = field_concept("write/value", Some("natural:8"), None);
    let who = Entity::new()?;

    let refused = concept.edit(who.clone()).with("value", 256u16).build();
    assert!(matches!(refused, Err(TypeError::TypeMismatch { .. })));
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    assert_eq!(
        scan(&source, &the!("write/value"), Term::var("v")).await?,
        Vec::<Value>::new(),
        "nothing was written"
    );

    let accepted = concept.edit(who.clone()).with("value", 255.0f64).build()?;
    branch
        .transaction()
        .assert(accepted)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    assert_eq!(
        scan(&source, &the!("write/value"), Term::var("v")).await?,
        vec![natural(255)],
        "the float 255.0 is the number 255"
    );
    Ok(())
}

/// A cardinality-one write through a field's type is a no-op where the
/// field reads the number already, and a supersession where it does not
/// (#1510): an `integer:` field over a stored `4.3` observes `4`, so
/// asserting `4` through it changes nothing and a float reader still sees
/// `4.3`; asserting `5` supersedes it with `5`, which the integer reader
/// observes as `5` and the float reader as `5.0`.
#[dialog_common::test]
async fn a_typed_cardinality_one_write_is_a_no_op_where_its_type_reads_the_number()
-> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let who = Entity::new()?;
    branch
        .transaction()
        .assert(
            the!("cell/value")
                .of(who.clone())
                .is(4.3f64)
                .cardinality(Cardinality::One),
        )
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let whole = field_concept("cell/value", Some("integer:"), None);
    let real = field_concept("cell/value", Some("float:"), None);
    {
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        assert_eq!(field_values(&source, &whole).await?, vec![integer(4)]);
        assert_eq!(field_values(&source, &real).await?, vec![float(4.3)]);
    }

    let same = whole.edit(who.clone()).with("value", 4i64).build()?;
    branch
        .transaction()
        .assert(same)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    {
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        assert_eq!(field_values(&source, &whole).await?, vec![integer(4)]);
        assert_eq!(
            field_values(&source, &real).await?,
            vec![float(4.3)],
            "asserting 4 left 4.3"
        );
        let claims = live_claims(&source, &the!("cell/value"), &who).await?;
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].is(), &float(4.3), "4 left 4.3");
    }

    let other = whole.edit(who.clone()).with("value", 5i64).build()?;
    branch
        .transaction()
        .assert(other)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    assert_eq!(field_values(&source, &whole).await?, vec![integer(5)]);
    assert_eq!(field_values(&source, &real).await?, vec![float(5.0)]);
    let claims = live_claims(&source, &the!("cell/value"), &who).await?;
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].is(), &natural(5), "5 superseded 4.3");
    Ok(())
}

/// Two rules deriving one `number:` relation, one from a `natural:` read
/// of a stored `3` and one from a `float:` read of a stored `3.0`, derive
/// one number, so the reader sees one row, through the plain union and
/// through a fixpoint alike: derived rows are keyed by the number they
/// hold, not the type that holds it, as two such facts are one fact in
/// storage.
#[dialog_common::test]
async fn derived_rows_of_one_number_under_two_types_are_one_row() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let who = Entity::new()?;
    branch
        .transaction()
        .assert(the!("x/n").of(who.clone()).is(3u64))
        .assert(the!("x/f").of(who.clone()).is(3.0f64))
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let mut registry = RuleRegistry::new();
    registry.register(copy_rule("x/v", "number:", "x/n", "natural:")?)?;
    registry.register(copy_rule("x/v", "number:", "x/f", "float:")?)?;
    {
        let source = TestEnv::new(&branch, &operator, registry.clone());
        let values = field_values(
            &source,
            &field_concept("x/v", Some("number:"), Some("many")),
        )
        .await?;
        assert_eq!(values.len(), 1, "the union of the two rules: {values:?}");
        assert!(values[0].same_number(&natural(3)), "{values:?}");
    }

    registry.register(copy_rule("x/v", "number:", "x/v", "number:")?)?;
    assert!(
        registry.analysis()?.quarantined().is_empty(),
        "the self-reading rule makes the relation recursive"
    );
    let source = TestEnv::new(&branch, &operator, registry);
    let values = field_values(
        &source,
        &field_concept("x/v", Some("number:"), Some("many")),
    )
    .await?;
    assert_eq!(values.len(), 1, "the fixpoint keeps one: {values:?}");
    assert!(values[0].same_number(&natural(3)), "{values:?}");
    Ok(())
}

/// Raw reads of a stored `3` and a stored `3.0` are both the natural
/// `3`, so a sum over them is the natural `6`, and two `float:` reads
/// sum to the float `6.0`; a `natural:` read and a `float:` read cannot
/// feed one sum: a formula's scheme variable takes one type, so the rule
/// is refused when it compiles (`TypeError::TypeInference`), never
/// evaluated with a promotion.
#[dialog_common::test]
async fn a_sum_adds_numbers_of_one_type_only() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let who = Entity::new()?;
    branch
        .transaction()
        .assert(the!("x/n").of(who.clone()).is(3u64))
        .assert(the!("x/f").of(who.clone()).is(3.0f64))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let ordered = |n_as: Option<&str>, f_as: Option<&str>, first: usize| {
        let mut n = serde_json::json!({ "the": "x/n" });
        let mut f = serde_json::json!({ "the": "x/f" });
        if let Some(declared) = n_as {
            n["as"] = serde_json::Value::String(declared.into());
        }
        if let Some(declared) = f_as {
            f["as"] = serde_json::Value::String(declared.into());
        }
        let mut rule = serde_json::json!({
            "deduce": { "with": { "sum": { "the": "x/sum", "as": "number:" } } },
            "when": [
                {
                    "assert": { "with": { "n": n, "f": f } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "n": { "?": { "name": "n" } },
                        "f": { "?": { "name": "f" } }
                    }
                },
                {
                    "assert": "math/sum",
                    "where": {
                        "of": { "?": { "name": "n" } },
                        "with": { "?": { "name": "f" } },
                        "is": { "?": { "name": "sum" } }
                    }
                }
            ]
        });
        rule["when"]
            .as_array_mut()
            .expect("a list of premises")
            .rotate_left(first);
        let descriptor: DeductiveRuleDescriptor =
            serde_json::from_value(rule).expect("a well-formed rule");
        descriptor.compile()
    };
    let sum_rule = |n_as, f_as| ordered(n_as, f_as, 0);
    let sums = field_concept("x/sum", Some("number:"), Some("many"));

    let mut raw = RuleRegistry::new();
    raw.register(sum_rule(None, None)?)?;
    let source = TestEnv::new(&branch, &operator, raw);
    assert_eq!(field_values(&source, &sums).await?, vec![natural(6)]);

    let mut floats = RuleRegistry::new();
    floats.register(sum_rule(Some("float:"), Some("float:"))?)?;
    let source = TestEnv::new(&branch, &operator, floats);
    assert_eq!(field_values(&source, &sums).await?, vec![float(6.0)]);

    // Whichever of the reads and the sum is written first (#1718).
    for first in 0..2 {
        let mixed = ordered(Some("natural:"), Some("float:"), first);
        assert!(
            matches!(&mixed, Err(TypeError::TypeInference { .. })),
            "a natural and a float share no scheme type: {mixed:?}"
        );
    }
    Ok(())
}

/// The edge values every encoding has to carry.
fn edge_values() -> Vec<Value> {
    vec![
        natural(0),
        float(-0.0),
        natural(1),
        integer(-1),
        natural(2),
        float(2.5),
        float(-2.5),
        float(0.1),
        natural(255),
        natural(256),
        integer(-128),
        integer(-129),
        natural(u64::MAX as u128),
        natural(1 << 64),
        natural(u128::MAX),
        integer(i128::MIN),
        float(1e30),
        float(f64::MAX),
        float(f64::INFINITY),
        float(f64::NEG_INFINITY),
        integer(3),
        float(3.0),
    ]
}

/// The edge values past 64 bits: JSON (without arbitrary precision)
/// reads an integer past `u64`/`i64` as a float, so these are pinned
/// apart (see the report).
fn past_sixty_four_bits(value: &Value) -> bool {
    matches!(value, Value::UnsignedInt(n) if *n > u64::MAX as u128)
        || matches!(value, Value::SignedInt(i) if *i < i64::MIN as i128)
}

/// Tagged JSON keeps every finite edge value within 64 bits with its
/// type: the natural `3`, the integer `+3` and the float `3.0` come back
/// as three values, `-0.0` keeps its sign and `u64::MAX` comes back
/// whole. An infinity has no JSON spelling: it writes as `null`, which
/// reads as no value.
#[dialog_common::test]
fn tagged_json_keeps_the_value_and_the_type() {
    for value in edge_values() {
        if past_sixty_four_bits(&value) {
            continue;
        }
        let Value::Float(f) = &value else {
            let json = serde_json::to_string(&value).expect("encodes");
            let back: Value = serde_json::from_str(&json).expect("decodes");
            assert_eq!(back, value, "{json}");
            continue;
        };
        let json = serde_json::to_string(&value).expect("encodes");
        if f.is_finite() {
            let back: Value = serde_json::from_str(&json).expect("decodes");
            assert_eq!(back, value, "{json}");
        } else {
            assert_eq!(json, "null", "an infinity has no JSON spelling");
            let error = serde_json::from_str::<Value>(&json).expect_err("null is no value");
            assert!(
                error
                    .to_string()
                    .contains("a value, tagged by its type entity or bare"),
                "{error}"
            );
        }
    }
}

/// Written bare, a value keeps its number and the first type the
/// payload fits: a non-negative integer reads back as a natural, so the
/// integer `+3` comes back as the natural `3` (one number in the band),
/// and every other finite edge value comes back as itself.
#[dialog_common::test]
fn untagged_json_keeps_the_number() {
    for value in edge_values() {
        if matches!(&value, Value::Float(f) if !f.is_finite()) || past_sixty_four_bits(&value) {
            continue;
        }
        let json = serde_json::to_string(&value.untagged()).expect("encodes");
        let back: Value = serde_json::from_str(&json).expect("decodes");
        let expected = match &value {
            Value::SignedInt(i) if *i >= 0 => natural(*i as u128),
            other => other.clone(),
        };
        assert_eq!(back, expected, "{json}");
        assert!(
            back.same_number(&value),
            "{json} is still the number {value:?}"
        );
    }
}

/// A tagged number is checked against its tag: `natural:` refuses a
/// negative, `natural:8` refuses `256` and `2.5` and reads `3.0` as the
/// natural `3`, `number:` reads
/// a number as its own type, a float tag refuses text, and NaN has no
/// spelling (a bare `NaN` is not JSON; a tagged one is refused).
#[dialog_common::test]
fn tagged_json_checks_a_number_against_its_tag() {
    let read = |json: serde_json::Value| serde_json::from_value::<Value>(json);
    assert_eq!(
        read(serde_json::json!({ "natural:8": 3.0 })).expect("3.0 is 3"),
        natural(3)
    );
    assert_eq!(
        read(serde_json::json!({ "number:": -1 })).expect("a number"),
        integer(-1)
    );
    assert_eq!(
        read(serde_json::json!({ "number:": 2.5 })).expect("a number"),
        float(2.5)
    );
    assert_eq!(
        read(serde_json::json!({ "integer:": 3 })).expect("an integer"),
        integer(3)
    );
    assert_eq!(
        read(serde_json::json!({ "natural:": 3 })).expect("a natural"),
        natural(3)
    );
    for (json, reason) in [
        (
            serde_json::json!({ "natural:": -1 }),
            "-1 is not a natural number",
        ),
        (
            serde_json::json!({ "natural:8": 256 }),
            "is not a natural:8",
        ),
        (
            serde_json::json!({ "natural:8": 2.5 }),
            "is not a natural:8",
        ),
        (
            serde_json::json!({ "integer:8": -129 }),
            "is not a integer:8",
        ),
        (serde_json::json!({ "float:": "NaN" }), "invalid type"),
        (serde_json::json!({ "number:": "3" }), "is not a number:"),
    ] {
        let error = read(json.clone()).expect_err("refused");
        assert!(error.to_string().contains(reason), "{json}: {error}");
    }
    assert!(
        serde_json::from_str::<Value>("NaN").is_err(),
        "a bare NaN is not JSON"
    );
}

/// dag-cbor keeps every finite edge value with its type that a CBOR
/// integer reaches: the natural `3`, the integer `+3` and the float `3.0`
/// are three values, `-0.0` keeps its sign, `f64::MAX` and `u64::MAX`
/// are whole. A natural past `u64::MAX`, an integer below `i64::MIN`
/// and an infinity have no dag-cbor spelling and are refused on encode
/// (`EncodeError::Msg`) rather than narrowed through a float (see the
/// report: the spec wants infinities to survive).
#[dialog_common::test]
fn dag_cbor_keeps_the_value_and_the_type_cbor_integers_reach() {
    for value in edge_values() {
        let encoded = serde_ipld_dagcbor::to_vec(&value);
        if past_sixty_four_bits(&value) || matches!(&value, Value::Float(f) if !f.is_finite()) {
            assert!(
                matches!(encoded, Err(serde_ipld_dagcbor::EncodeError::Msg(_))),
                "{value:?} has no dag-cbor spelling: {encoded:?}"
            );
            continue;
        }
        let bytes = encoded.expect("encodes");
        let back: Value = serde_ipld_dagcbor::from_slice(&bytes).expect("decodes");
        assert_eq!(back, value);
    }
}

/// NaN is not a value: a bare CBOR float NaN is refused on decode with
/// "NaN is not a value", and a NaN is refused on encode.
#[dialog_common::test]
fn dag_cbor_refuses_nan() {
    // The 64-bit float `0x7ff8000000000000`.
    let bare = vec![0xfb, 0x7f, 0xf8, 0, 0, 0, 0, 0, 0];
    let decoded = serde_ipld_dagcbor::from_slice::<Value>(&bare);
    assert!(
        matches!(&decoded, Err(serde_ipld_dagcbor::DecodeError::Msg(reason)) if reason == "NaN is not a value"),
        "{decoded:?}"
    );
    assert!(
        matches!(
            serde_ipld_dagcbor::to_vec(&float(f64::NAN)),
            Err(serde_ipld_dagcbor::EncodeError::Msg(_))
        ),
        "a NaN is not written either"
    );
}

/// The human notation names a value by its type and spelling: `uint:41`,
/// `sint:41`, `float:41` round trip, a `+` sign is accepted and not kept
/// (`sint:+41` is `sint:41`), `float:inf` is the infinity, and
/// `float:NaN` is refused: NaN is not a value.
#[dialog_common::test]
fn human_notation_round_trips_numbers() -> anyhow::Result<()> {
    for (value, text) in [
        (natural(41), "uint:41"),
        (integer(41), "sint:41"),
        (integer(-41), "sint:-41"),
        (float(41.0), "float:41"),
        (float(2.5), "float:2.5"),
        (
            natural(u128::MAX),
            "uint:340282366920938463463374607431768211455",
        ),
        (
            integer(i128::MIN),
            "sint:-170141183460469231731687303715884105728",
        ),
        (float(f64::INFINITY), "float:inf"),
        (float(f64::NEG_INFINITY), "float:-inf"),
    ] {
        assert_eq!(value.to_utf8(), text);
        assert_eq!(text.parse::<Value>()?, value);
    }
    assert_eq!("sint:+41".parse::<Value>()?, integer(41));
    assert_eq!("uint:+41".parse::<Value>()?, natural(41));
    assert_eq!("float:+41".parse::<Value>()?, float(41.0));
    assert_eq!("float:-0".parse::<Value>()?, float(-0.0));
    assert!(
        matches!(
            "float:NaN".parse::<Value>(),
            Err(crate::DialogCorpusError::InvalidValue(reason)) if reason == "NaN is not a value"
        ),
        "NaN is not a value"
    );
    Ok(())
}

/// One `natural:` scan step whose entity and value each candidate of the
/// step before it binds: a candidate binding a number `natural:` reads
/// (`3`, `5`) finds the stored numbers reading as it, and one binding a
/// number no natural holds or text finds nothing. Whatever order the two
/// kinds of candidate come in (unread first, read first, interleaved, all
/// read, all unread), each
/// candidate answers what it answers alone, by the plain scan and by the
/// elected read: an entity holding another number answers nothing.
#[dialog_common::test]
async fn a_typed_scan_reads_each_candidate_by_its_own_value() -> anyhow::Result<()> {
    use futures_util::{TryStreamExt as _, stream};

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let the = the!("pin/r");
    let stored = store(
        &branch,
        &operator,
        &the,
        &[natural(3), float(3.5), natural(5), natural(7), float(1e300)],
    )
    .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let is = Term::<Any>::var("v").with_kind(Kind::from(Type::UnsignedInt));
    let candidate = |(of, value): &(usize, Value)| -> anyhow::Result<Match> {
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("e"), Value::Entity(stored[*of].clone()))?;
        row.bind(&Term::<Any>::var("v"), value.clone())?;
        Ok(row)
    };
    // What the candidates `rows` answer, each as its value and entity.
    async fn answered(
        source: &TestEnv<'_>,
        the: &Relation,
        is: &Term<Any>,
        only: bool,
        rows: Vec<Match>,
    ) -> anyhow::Result<Vec<String>> {
        use crate::query::Application;
        let input = stream::iter(rows.into_iter().map(Ok));
        let (the, of, cause) = (
            Term::from(the.clone()),
            Term::<Entity>::var("e"),
            Term::var("cause"),
        );
        let found: Vec<Match> = if only {
            let query = AttributeQueryOnly::new(the, of, is.clone(), cause);
            Application::evaluate(query, input, source)
                .try_collect()
                .await?
        } else {
            let query = AttributeQueryAll::new(the, of, is.clone(), cause);
            Application::evaluate(query, input, source)
                .try_collect()
                .await?
        };
        let mut found: Vec<String> = found
            .iter()
            .map(|row| format!("{:?} {:?}", row.value_of("v"), row.value_of("e")))
            .collect();
        found.sort();
        Ok(found)
    }

    // Read: 3 at 3 and at 3.5 (each reads as the natural 3), 3 at 7, 5 at
    // 5, 5 at 7. Unread: past the range at 1e300 and at 3, text at 3.
    let three = (0, natural(3));
    let three_floored = (1, natural(3));
    let three_elsewhere = (3, natural(3));
    let five = (2, natural(5));
    let five_elsewhere = (3, natural(5));
    let past = (4, float(1e300));
    let past_elsewhere = (0, float(1e300));
    let text = (0, Value::String("a".into()));
    let orders: [(&str, Vec<&(usize, Value)>); 5] = [
        (
            "unread first",
            vec![&past, &three_elsewhere, &three, &five_elsewhere, &five],
        ),
        (
            "read first",
            vec![&three, &past_elsewhere, &text, &three_elsewhere, &past],
        ),
        (
            "interleaved",
            vec![
                &three,
                &text,
                &five_elsewhere,
                &past,
                &three_floored,
                &past_elsewhere,
                &three_elsewhere,
            ],
        ),
        (
            "all read",
            vec![
                &three_elsewhere,
                &five,
                &three,
                &five_elsewhere,
                &three_floored,
            ],
        ),
        ("all unread", vec![&past, &text, &past_elsewhere]),
    ];
    for only in [false, true] {
        // Each candidate alone, and what it answers there.
        let every = [
            &three,
            &three_floored,
            &three_elsewhere,
            &five,
            &five_elsewhere,
            &past,
            &past_elsewhere,
            &text,
        ];
        let mut alone = Vec::new();
        for held in every {
            let found = answered(&source, &the, &is, only, vec![candidate(held)?]).await?;
            alone.push((held, found));
        }
        let count = |held: &(usize, Value)| {
            alone
                .iter()
                .find(|(other, _)| *other == held)
                .map_or(0, |(_, found)| found.len())
        };
        assert_eq!(
            [&three, &three_floored, &five].map(count),
            [1, 1, 1],
            "a value read finds its entity's number: {alone:?}"
        );
        assert_eq!(
            [
                &three_elsewhere,
                &five_elsewhere,
                &past,
                &past_elsewhere,
                &text
            ]
            .map(count),
            [0, 0, 0, 0, 0],
            "{alone:?}"
        );
        for (name, order) in &orders {
            let rows = order
                .iter()
                .map(|held| candidate(held))
                .collect::<anyhow::Result<Vec<_>>>()?;
            let mut expected: Vec<String> = order
                .iter()
                .flat_map(|held| {
                    alone
                        .iter()
                        .find(|(other, _)| other == held)
                        .map(|(_, found)| found.clone())
                        .unwrap_or_default()
                })
                .collect();
            expected.sort();
            let found = answered(&source, &the, &is, only, rows).await?;
            assert_eq!(found, expected, "{name}, elected read: {only}");
        }
    }
    Ok(())
}

/// Joining an untyped attribute concept with a `float:` attribute concept
/// answers every row whose stored number reads as the float value (`0.1`
/// and `0.5` alike), whatever order the planner executes the steps in and
/// whether the two reads share a variable or are linked by `=`.
#[dialog_common::test]
async fn a_concept_join_narrows_an_untyped_scan_under_a_float_in_every_order() -> anyhow::Result<()>
{
    use crate::constraint::{Constraint, Equality};
    use crate::planner::Planner;
    use crate::{Environment, Premise, Proposition};
    use futures_util::TryStreamExt as _;
    use std::collections::BTreeSet;

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let a_any = the!("join.a/any");
    let r_float = the!("join.r/float");
    let one_float = the!("join.one/float");
    let mut tx = branch.transaction();
    for (the, of, is) in [
        (&a_any, "x:1", Value::String("a".into())),
        (&a_any, "x:2", Value::Float(0.1)),
        (&a_any, "x:3", Value::String("b".into())),
        (&a_any, "x:4", Value::Float(0.5)),
        (&r_float, "y:1", Value::Float(0.1)),
        (&r_float, "y:2", Value::Float(0.5)),
        (&one_float, "x:1", Value::Float(9.0)),
        (&one_float, "x:2", Value::Float(0.1)),
        (&one_float, "x:3", Value::Float(9.0)),
        (&one_float, "x:4", Value::Float(0.5)),
    ] {
        tx = tx.assert(AttributeStatement {
            the: the.clone(),
            of: of.parse()?,
            is,
            cardinality: Some(Cardinality::One),
        });
    }
    tx.commit().publish().perform(&operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let c_any = field_concept("join.a/any", None, Some("one"));
    let c_float = field_concept("join.r/float", Some("float:"), Some("one"));
    let c_one = field_concept("join.one/float", Some("float:"), Some("one"));

    let concept_premise = |predicate: &ConceptDescriptor, entity: Term<Any>, value: &str| {
        let mut terms = Parameters::new();
        terms.insert("this".into(), entity);
        terms.insert("value".into(), Term::var(value));
        Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: predicate.clone(),
            terms,
        }))
    };

    let p_any_v = concept_premise(&c_any, Term::var("p"), "v");
    let q_float_v = concept_premise(&c_float, Term::var("q"), "v");
    let p_one_v = concept_premise(&c_one, Term::var("p"), "v");
    let q_float_w = concept_premise(&c_float, Term::var("q"), "w");
    let eq_vw = Premise::Assert(Proposition::Constraint(Constraint::Equality(
        Equality::new(Term::<Any>::var("v"), Term::<Any>::var("w")),
    )));
    let eq_wv = Premise::Assert(Proposition::Constraint(Constraint::Equality(
        Equality::new(Term::<Any>::var("w"), Term::<Any>::var("v")),
    )));

    let expected: BTreeSet<String> = ["x:2", "x:4"].into_iter().map(String::from).collect();
    let cases: Vec<(&str, Vec<Premise>)> = vec![
        ("any first", vec![p_any_v.clone(), q_float_v.clone()]),
        ("float first", vec![q_float_v, p_any_v.clone()]),
        (
            "same subject, any first",
            vec![p_any_v.clone(), p_one_v.clone()],
        ),
        ("same subject, float first", vec![p_one_v, p_any_v.clone()]),
        (
            "v = w: any, float, eq",
            vec![p_any_v.clone(), q_float_w.clone(), eq_vw.clone()],
        ),
        (
            "v = w: any, eq, float",
            vec![p_any_v.clone(), eq_vw.clone(), q_float_w.clone()],
        ),
        (
            "v = w: float, any, eq",
            vec![q_float_w.clone(), p_any_v.clone(), eq_vw.clone()],
        ),
        (
            "v = w: float, eq, any",
            vec![q_float_w.clone(), eq_vw.clone(), p_any_v.clone()],
        ),
        (
            "v = w: eq, any, float",
            vec![eq_vw.clone(), p_any_v.clone(), q_float_w.clone()],
        ),
        (
            "v = w: eq, float, any",
            vec![eq_vw, q_float_w.clone(), p_any_v.clone()],
        ),
        (
            "w = v: float, any, eq",
            vec![q_float_w.clone(), p_any_v.clone(), eq_wv.clone()],
        ),
        ("w = v: eq, float, any", vec![eq_wv, q_float_w, p_any_v]),
    ];

    for (label, premises) in cases {
        let plan = Planner::from(premises).plan(&Environment::new())?;
        let rows: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        let found: BTreeSet<String> = rows
            .iter()
            .filter_map(|row| match row.value_of("p") {
                Some(Value::Entity(entity)) => Some(entity.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(found, expected, "{label}");
    }

    // Generic across non-numeric types too: an untyped cardinality-one cell
    // holding an older string `"hi"` and a newer integer `42`, joined with a
    // `text:` relation holding `"hi"`, elects `"hi"` in both premise orders
    // because the caller's `String` kind narrows the untyped scan.
    let mixed_any = the!("join.mixed/any");
    let text_rel = the!("join.t/text");
    branch
        .transaction()
        .assert(AttributeStatement {
            the: mixed_any.clone(),
            of: "x:10".parse()?,
            is: Value::String("hi".into()),
            cardinality: Some(Cardinality::One),
        })
        .assert(AttributeStatement {
            the: text_rel.clone(),
            of: "y:10".parse()?,
            is: Value::String("hi".into()),
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch
        .transaction()
        .assert(AttributeStatement {
            the: mixed_any.clone(),
            of: "x:10".parse()?,
            is: Value::UnsignedInt(42),
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let c_mixed = field_concept("join.mixed/any", None, Some("one"));
    let c_text = field_concept("join.t/text", Some("text:"), Some("one"));
    let p_mixed = concept_premise(&c_mixed, Term::var("p"), "v");
    let q_text = concept_premise(&c_text, Term::var("q"), "v");
    let expected_text: BTreeSet<String> = ["x:10"].into_iter().map(String::from).collect();
    for (label, premises) in [
        ("text: any first", vec![p_mixed.clone(), q_text.clone()]),
        ("text: text first", vec![q_text, p_mixed]),
    ] {
        let plan = Planner::from(premises).plan(&Environment::new())?;
        let rows: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        let found: BTreeSet<String> = rows
            .iter()
            .filter_map(|row| match row.value_of("p") {
                Some(Value::Entity(entity)) => Some(entity.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(found, expected_text, "{label}");
    }

    // A declared natural field keeps its own lens in both premise orders:
    // a stored `0.5` read through `natural:` is `0`, which does not equal
    // `0.1` or `0.5` in `float:`, while `3` joins `3`.
    let nat_rel = the!("join.a/n");
    branch
        .transaction()
        .assert(AttributeStatement {
            the: nat_rel.clone(),
            of: "n:1".parse()?,
            is: Value::UnsignedInt(3),
            cardinality: Some(Cardinality::One),
        })
        .assert(AttributeStatement {
            the: nat_rel.clone(),
            of: "n:2".parse()?,
            is: Value::Float(0.5),
            cardinality: Some(Cardinality::One),
        })
        .assert(AttributeStatement {
            the: r_float.clone(),
            of: "y:3".parse()?,
            is: Value::UnsignedInt(3),
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let c_nat = field_concept("join.a/n", Some("natural:"), Some("one"));
    let p_nat = concept_premise(&c_nat, Term::var("p"), "v");
    let q_float_nat = concept_premise(&c_float, Term::var("q"), "v");
    let expected_nat: BTreeSet<String> = ["n:1"].into_iter().map(String::from).collect();
    for (label, premises) in [
        ("natural, float", vec![p_nat.clone(), q_float_nat.clone()]),
        ("float, natural", vec![q_float_nat, p_nat]),
    ] {
        let plan = Planner::from(premises).plan(&Environment::new())?;
        let rows: Vec<Match> = plan
            .evaluate(Match::new().seed(), &source)
            .try_collect()
            .await?;
        let found: BTreeSet<String> = rows
            .iter()
            .filter_map(|row| match row.value_of("p") {
                Some(Value::Entity(entity)) => Some(entity.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(found, expected_nat, "{label}");
    }

    // A non-whole peer value stored under a declared `integer:` field is
    // already floored by the `integer:` scan (`0.5 -> 0`, `-0.5 -> -1`).
    // Reading it through a `natural:` caller variable keeps `0` and rejects
    // `-1` in both premise orders without needing an exact-rounding check.
    let int_rel = the!("join.a/i");
    branch
        .transaction()
        .assert(AttributeStatement {
            the: int_rel.clone(),
            of: "i:1".parse()?,
            is: Value::Float(0.5),
            cardinality: Some(Cardinality::One),
        })
        .assert(AttributeStatement {
            the: int_rel.clone(),
            of: "i:2".parse()?,
            is: Value::Float(-0.5),
            cardinality: Some(Cardinality::One),
        })
        .assert(AttributeStatement {
            the: int_rel.clone(),
            of: "i:3".parse()?,
            is: Value::SignedInt(3),
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let c_int = field_concept("join.a/i", Some("integer:"), Some("one"));
    let p_int = concept_premise(&c_int, Term::var("p"), "v");
    let ge_zero = Premise::Assert(Proposition::Constraint(Constraint::AtLeast(AtLeast::new(
        Term::<Any>::var("v"),
        Term::Constant(Value::UnsignedInt(0)),
    ))));
    // `i:1 = 0.5` (integer lens reads `0.5` as `0`, >= 0) and `i:3 = 3`;
    // `i:2 = -0.5` (integer lens reads `-0.5` as `-1`, rejected by `>= 0`).
    let expected_int: BTreeSet<String> = ["i:1", "i:3"].into_iter().map(String::from).collect();
    let plan = Planner::from(vec![p_int, ge_zero]).plan(&Environment::new())?;
    let rows: Vec<Match> = plan
        .evaluate(Match::new().seed(), &source)
        .try_collect()
        .await?;
    let found: BTreeSet<String> = rows
        .iter()
        .filter_map(|row| match row.value_of("p") {
            Some(Value::Entity(entity)) => Some(entity.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(found, expected_int, "integer field with >= 0 bound");
    Ok(())
}

/// A rule reads a declared whole-number field through a variable its own
/// bounds narrow to the other whole-number type, as a window over
/// positions narrows an integer position to natural by its non-negative
/// bounds. The read answers each stored number as the field's own type
/// reads it, a peer's `0.5`, `2.0`, `4.5` or `-2` included, and the bounds
/// keep what falls inside them.
///
/// Such a field takes no exactness check when its row is merged back
/// (`can_round_declared`): reading a whole number as the other whole type
/// keeps it or refuses it. These answers are the ones the check gave when
/// it ran on every row.
#[dialog_common::test]
async fn a_whole_number_field_read_under_bounds_of_the_other_whole_type_keeps_its_numbers()
-> anyhow::Result<()> {
    use std::collections::BTreeSet;

    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let integers = the!("win.i/at");
    let naturals = the!("win.n/at");
    let bodies = the!("win/body");
    let mut tx = branch.transaction();
    for (the, of, is) in [
        (&integers, "i:1", Value::SignedInt(3)),
        (&integers, "i:2", Value::Float(0.5)),
        (&integers, "i:3", Value::SignedInt(-2)),
        (&integers, "i:4", Value::UnsignedInt(7)),
        (&integers, "i:5", Value::SignedInt(1)),
        (&integers, "i:6", Value::Float(2.0)),
        (&integers, "i:7", Value::Float(4.5)),
        (&naturals, "n:1", Value::UnsignedInt(3)),
        (&naturals, "n:2", Value::Float(0.5)),
        (&naturals, "n:3", Value::SignedInt(-2)),
        (&naturals, "n:4", Value::Float(2.0)),
        (&naturals, "n:5", Value::UnsignedInt(9)),
    ] {
        tx = tx
            .assert(AttributeStatement {
                the: the.clone(),
                of: of.parse()?,
                is,
                cardinality: Some(Cardinality::One),
            })
            .assert(AttributeStatement {
                the: bodies.clone(),
                of: of.parse()?,
                is: Value::String(format!("body of {of}")),
                cardinality: Some(Cardinality::One),
            });
    }
    tx.commit().publish().perform(&operator).await?;

    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let mut registry = RuleRegistry::new();
    // The integer field, bounded by naturals: `?at` is natural.
    // The natural field, bounded below by a negative integer: `?at` is integer.
    for (head, read, declared, lower, upper) in [
        (
            "win.ihit/at",
            "win.i/at",
            "integer:",
            serde_json::json!(1),
            5,
        ),
        (
            "win.nhit/at",
            "win.n/at",
            "natural:",
            serde_json::json!(-3),
            5,
        ),
    ] {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "at": { "the": head, "as": declared },
                "body": { "the": "win.hit/body", "as": "text:" }
            } },
            "when": [
                {
                    "assert": { "with": {
                        "at": { "the": read, "as": declared },
                        "body": { "the": "win/body", "as": "text:" }
                    } },
                    "where": { "this": var("this"), "at": var("at"), "body": var("body") }
                },
                { "assert": ">=", "where": { "of": var("at"), "with": lower } },
                { "assert": "<", "where": { "of": var("at"), "with": upper } }
            ]
        }))?;
        registry.register(rule.compile()?)?;
    }
    let source = TestEnv::new(&branch, &operator, registry);

    for (head, declared, expected) in [
        (
            "win.ihit/at",
            "integer:",
            vec![
                "i:1 SignedInt(3)",
                "i:5 SignedInt(1)",
                "i:6 SignedInt(2)",
                "i:7 SignedInt(4)",
            ],
        ),
        (
            "win.nhit/at",
            "natural:",
            vec![
                "n:1 UnsignedInt(3)",
                "n:2 UnsignedInt(0)",
                "n:4 UnsignedInt(2)",
            ],
        ),
    ] {
        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": {
                "at": { "the": head, "as": declared },
                "body": { "the": "win.hit/body", "as": "text:" }
            }
        }))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("who"));
        terms.insert("at".into(), Term::var("at"));
        terms.insert("body".into(), Term::var("body"));
        let rows = ConceptQuery { predicate, terms }
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let mut found = BTreeSet::new();
        for row in &rows {
            let who = row.lookup(&Term::<Any>::var("who"))?.content()?;
            let at = row.lookup(&Term::<Any>::var("at"))?.content()?;
            let who = match who {
                Value::Entity(entity) => entity.to_string(),
                other => format!("{other:?}"),
            };
            found.insert(format!("{who} {at:?}"));
        }
        let expected: BTreeSet<String> = expected.into_iter().map(String::from).collect();
        assert_eq!(found, expected, "{head}");
    }
    Ok(())
}

#[dialog_common::test]
async fn decimal_write_back_preserves_digits_only_the_wider_reader_sees() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let who = Entity::new()?;
    let full = field_concept("cell/value", Some("decimal:"), None);
    let cents = field_concept("cell/value", Some("decimal:2"), None);
    let decimal = |text: &str| Value::Decimal(text.parse().unwrap());
    let original = "4.369000000000000000000000000001";
    assert!(typed_write(&cents, decimal(original)).is_err());
    for (view, amount, observed, stored) in [
        (&full, original, "4.36", original),
        (&cents, "4.36", "4.36", original),
        (&cents, "4.37", "4.37", "4.37"),
    ] {
        let mut statement = typed_write(view, decimal(amount))?;
        statement.this = who.clone();
        branch
            .transaction()
            .assert(statement)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        assert_eq!(field_values(&source, &full).await?, vec![decimal(stored)]);
        assert_eq!(
            field_values(&source, &cents).await?,
            vec![decimal(observed)]
        );
        assert_eq!(field_matches(&source, &cents, decimal(observed)).await?, 1);
        assert_eq!(field_matches(&source, &cents, decimal("4.38")).await?, 0);
        assert_eq!(
            live_claims(&source, &the!("cell/value"), &who).await?.len(),
            1
        );
    }
    Ok(())
}

/// A constant in a `decimal:2` field is read in that field's places, as a
/// variable there is (R69): over a stored `4.369`, which the field reads
/// as `4.36`, the constant `4.36` finds the entity, and so does a variable
/// another premise binds to `4.36`, in either premise order. Writing the
/// number into the read and binding it elsewhere answer alike.
#[dialog_common::test]
async fn a_decimal_field_reads_a_constant_as_a_variable_bound_to_it() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let decimal = |text: &str| Value::Decimal(text.parse().expect("a decimal"));
    let held = store(&branch, &operator, &the!("cell/value"), &[decimal("4.369")]).await?;
    store(&branch, &operator, &the!("probe/value"), &[decimal("4.36")]).await?;
    let cents = field_concept("cell/value", Some("decimal:2"), None);
    let cell = serde_json::json!({
        "assert": { "with": { "v": { "the": "cell/value", "as": "decimal:2" } } },
        "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
    });
    let probe = serde_json::json!({
        "assert": { "with": { "v": { "the": "probe/value", "as": "decimal:", "cardinality": "many" } } },
        "where": { "this": { "?": { "name": "probe" } }, "v": { "?": { "name": "v" } } }
    });
    let joined = |head: &str, when: Vec<serde_json::Value>| {
        compile(serde_json::json!({
            "deduce": { "with": { "v": { "the": head, "cardinality": "many" } } },
            "when": when
        }))
    };
    let mut registry = RuleRegistry::new();
    registry.register(joined(
        "joined/cell-first",
        vec![cell.clone(), probe.clone()],
    )?)?;
    registry.register(joined("joined/probe-first", vec![probe, cell])?)?;
    let source = TestEnv::new(&branch, &operator, registry);

    assert_eq!(field_matches(&source, &cents, decimal("4.36")).await?, 1);
    for head in ["joined/cell-first", "joined/probe-first"] {
        let concept = field_concept(head, None, Some("many"));
        let values = field_values(&source, &concept).await?;
        assert_eq!(values.len(), 1, "{head}: {values:?}");
        assert!(
            values[0].same_number(&decimal("4.36")),
            "{head}: {values:?}"
        );
        assert_eq!(
            field_matches(&source, &concept, decimal("4.36")).await?,
            1,
            "{head} of {:?}",
            held[0]
        );
    }
    Ok(())
}

/// A comparison hints its range to the scan of the read beside it. Over the
/// two whole number types a stored 5.5 is read as 5, so what `<= 5` keeps
/// lies past a scan that ends at 5: asked by a query of premises, and by a
/// rule of a read of one value and of every one.
#[dialog_common::test]
async fn it_compares_what_whole_number_types_read_down_to() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut tx = branch.transaction();
    for (of, is) in [
        ("w:1", Value::Float(5.5)),
        ("w:2", Value::Float(4.9)),
        ("w:3", Value::UnsignedInt(5)),
        ("w:4", Value::Float(6.2)),
        ("w:5", Value::Float(-5.5)),
        ("w:6", Value::String("five".into())),
    ] {
        tx = tx.assert(AttributeStatement {
            the: the!("win.w/at"),
            of: of.parse()?,
            is,
            cardinality: Some(Cardinality::One),
        });
    }
    tx.commit().publish().perform(&operator).await?;

    let whole = Primitive::from(Type::UnsignedInt).union(Primitive::from(Type::SignedInt));
    let within = vec!["w:1", "w:2", "w:3", "w:5"];
    let mut wrong = Vec::new();
    for kind in [Kind::from(Type::SignedInt), Kind::from(whole)] {
        for cardinality in [Cardinality::One, Cardinality::Many] {
            for (sign, bound, kept) in [
                ("<=", Value::UnsignedInt(5), within.clone()),
                ("<=", Value::Float(5.5), within.clone()),
                ("<", Value::Float(5.5), within.clone()),
                ("<", Value::UnsignedInt(5), vec!["w:2", "w:5"]),
                ("<=", Value::SignedInt(-6), vec!["w:5"]),
            ] {
                let value = || Term::<Any>::var("value");
                let read = Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                    Term::from(the!("win.w/at")),
                    Term::var("this"),
                    value().with_kind(kind.clone()),
                    Term::blank(),
                    Some(cardinality),
                ))));
                let compared = match sign {
                    "<" => value().less_than(Term::<Any>::Constant(bound.clone())),
                    _ => value().at_most(Term::<Any>::Constant(bound.clone())),
                };
                let head: ConceptDescriptor = serde_json::from_value(serde_json::json!({
                    "with": { "value": { "the": "win.whit/at", "cardinality": "many" } }
                }))?;
                let premises = vec![read, compared];
                let mut registry = RuleRegistry::new();
                registry.register(DeductiveRule::new(head.clone(), premises.clone())?)?;
                let source = TestEnv::new(&branch, &operator, registry);

                let asked = PremiseQuery::new(premises, ["this"])?;
                let asked = asked.perform(&source).try_vec().await?;
                let mut terms = Parameters::new();
                terms.insert("this".into(), Term::var("this"));
                terms.insert("value".into(), Term::var("value"));
                let ruled = ConceptQuery {
                    predicate: head,
                    terms,
                };
                let ruled = ruled.perform(&source).try_vec().await?;
                let asked: BTreeSet<String> = asked
                    .iter()
                    .filter_map(|row| match row.get("this") {
                        Some(Value::Entity(entity)) => Some(entity.to_string()),
                        _ => None,
                    })
                    .collect();
                let ruled = ruled.iter().map(|row| row.entity().to_string()).collect();
                let expected: BTreeSet<String> = kept.into_iter().map(String::from).collect();
                for (how, found) in [("query", asked), ("rule", ruled)] {
                    if found != expected {
                        wrong.push(format!(
                            "{how} {kind} {cardinality:?} {sign} {bound:?}: {found:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
