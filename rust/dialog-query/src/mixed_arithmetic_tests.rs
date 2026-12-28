//! Arithmetic over numbers of different types, pinned as tests. A read of
//! the band yields each number as its narrowest type, so the types a
//! formula's operands arrive in depend on the data.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::CorpusRelation;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Cardinality, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;
use std::iter::once;

fn var(name: &str) -> serde_json::Value {
    json!({ "?": { "name": name } })
}

fn statement(the: &str, of: &Entity, is: Value) -> anyhow::Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// What a rule concludes that applies `formula` to `a` and `b` of one
/// entity, both read through `declared` (`None` for no type).
async fn computed(
    a: Value,
    b: Value,
    declared: Option<&str>,
    formula: &str,
) -> anyhow::Result<Vec<Value>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let who = Entity::new()?;
    branch
        .transaction()
        .assert(statement("mixed/a", &who, a)?)
        .assert(statement("mixed/b", &who, b)?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let field = |the: &str| {
        let mut field = json!({ "the": the });
        if let Some(declared) = declared {
            field["as"] = declared.into();
        }
        field
    };
    let operand = if formula == "math/product" {
        "times"
    } else {
        "with"
    };
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "out": { "the": "mixed/out", "as": "number:", "cardinality": "many" } } },
        "when": [
            { "assert": { "with": { "a": field("mixed/a"), "b": field("mixed/b") } },
              "where": { "this": var("this"), "a": var("a"), "b": var("b") } },
            { "assert": formula, "where": { "of": var("a"), operand: var("b"), "is": var("out") } }
        ]
    }))?;
    let mut registry = RuleRegistry::new();
    registry.register(rule.compile()?)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::Constant(Value::Entity(who)));
    terms.insert("out".into(), Term::var("out"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": {
            "out": { "the": "mixed/out", "as": "number:", "cardinality": "many" }
        }}))?,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    rows.iter()
        .map(|row| Ok(row.lookup(&Term::<Any>::var("out"))?.content()?))
        .collect()
}

/// A rule that sums a whole number and a float read untyped or as
/// `number:` derives the float sum; it derived nothing. A natural and an
/// integer sum as the integer they make, as before.
#[dialog_common::test]
async fn a_formula_over_a_whole_number_and_a_float_computes_as_floats() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for declared in [None, Some("number:")] {
        for (case, a, b, formula, expected) in [
            (
                "3 + 2.5",
                Value::UnsignedInt(3),
                Value::Float(2.5),
                "math/sum",
                Value::Float(5.5),
            ),
            (
                "-5 + 2.5",
                Value::SignedInt(-5),
                Value::Float(2.5),
                "math/sum",
                Value::Float(-2.5),
            ),
            (
                "3 * 2.5",
                Value::UnsignedInt(3),
                Value::Float(2.5),
                "math/product",
                Value::Float(7.5),
            ),
            (
                "3 + -5",
                Value::UnsignedInt(3),
                Value::SignedInt(-5),
                "math/sum",
                Value::SignedInt(-2),
            ),
        ] {
            let got = computed(a, b, declared, formula).await?;
            if got != vec![expected.clone()] {
                wrong.push(format!(
                    "{case} as {declared:?}: expected {expected:?}, got {got:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// One rule and what it is asked over: the formula and its three cells, each
/// a number stored and the type it is read as, and whether the body holds.
type Case = (&'static str, [(f64, Option<&'static str>); 3], bool);

const NATURAL: Option<&str> = Some("natural:");
const EIGHT: Option<&str> = Some("natural:8");

/// Of each formula, its two operands and its result.
const CASES: &[Case] = &[
    // The result is read as a whole number: no operand is made one.
    (
        "math/sum",
        [(1.5, None), (0.5, None), (1.0, NATURAL)],
        false,
    ),
    ("math/sum", [(2.5, None), (0.5, None), (2.0, EIGHT)], false),
    (
        "math/sum",
        [(1.5, None), (0.5, None), (1.0, Some("integer:"))],
        false,
    ),
    (
        "math/difference",
        [(2.5, None), (1.0, None), (1.0, NATURAL)],
        false,
    ),
    (
        "math/product",
        [(1.5, None), (2.0, None), (2.0, NATURAL)],
        false,
    ),
    (
        "math/quotient",
        [(4.5, None), (2.0, None), (2.0, NATURAL)],
        false,
    ),
    // Two that are none make a whole number all the same.
    ("math/sum", [(1.5, None), (0.5, None), (2.0, NATURAL)], true),
    ("math/sum", [(1.5, None), (0.5, None), (2.0, EIGHT)], true),
    (
        "math/product",
        [(1.5, None), (2.0, None), (3.0, NATURAL)],
        true,
    ),
    // One operand is read as a whole number: the other is not made one.
    (
        "math/sum",
        [(1.0, NATURAL), (0.5, None), (1.0, None)],
        false,
    ),
    (
        "math/sum",
        [(0.5, None), (1.0, NATURAL), (1.0, None)],
        false,
    ),
    (
        "math/difference",
        [(2.5, None), (1.0, NATURAL), (1.0, None)],
        false,
    ),
    (
        "math/product",
        [(2.0, NATURAL), (1.5, None), (2.0, None)],
        false,
    ),
    (
        "math/quotient",
        [(4.0, NATURAL), (1.5, None), (4.0, None)],
        false,
    ),
    // Nor is the result, where the formula makes an operand.
    (
        "math/sum",
        [(1.0, NATURAL), (2.0, NATURAL), (3.5, None)],
        false,
    ),
    (
        "math/product",
        [(2.0, NATURAL), (3.0, NATURAL), (6.5, None)],
        false,
    ),
    // One read through its own type is what that type reads.
    (
        "math/sum",
        [(1.5, NATURAL), (0.5, NATURAL), (1.0, None)],
        true,
    ),
    ("math/sum", [(1.5, NATURAL), (2.0, None), (3.0, None)], true),
    ("math/sum", [(1.0, None), (1.0, None), (2.5, NATURAL)], true),
    // Numbers the type holds are taken, a stored `2.0` among them.
    ("math/sum", [(1.0, None), (1.0, None), (2.0, NATURAL)], true),
    ("math/sum", [(1.0, NATURAL), (1.0, None), (2.0, None)], true),
    (
        "math/difference",
        [(3.0, None), (1.0, None), (2.0, NATURAL)],
        true,
    ),
    (
        "math/difference",
        [(300.0, None), (299.0, None), (1.0, EIGHT)],
        true,
    ),
    (
        "math/product",
        [(2.0, None), (3.0, None), (6.0, NATURAL)],
        true,
    ),
    (
        "math/quotient",
        [(6.0, None), (3.0, None), (2.0, NATURAL)],
        true,
    ),
    // Nothing says a type: the numbers stored.
    ("math/sum", [(1.5, None), (0.5, None), (2.0, None)], true),
    ("math/sum", [(1.5, None), (0.5, None), (1.0, None)], false),
    (
        "math/product",
        [(1.5, None), (2.0, None), (3.0, None)],
        true,
    ),
];

/// A type an operand gets from what stands beside it keeps the numbers out
/// that the type does not hold, and converts none (#1992): whichever cell the
/// formula makes and in every order of the premises.
#[dialog_common::test]
async fn it_converts_no_operand_to_the_type_beside_it() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut wrong = Vec::new();
    for (formula, cells, holds) in CASES {
        let second = match *formula {
            "math/sum" => "with",
            "math/difference" => "subtract",
            "math/product" => "times",
            _ => "by",
        };
        let who = Entity::new()?;
        let mut held = branch.transaction();
        let mut premises = Vec::new();
        for (name, (number, kind)) in ["a", "b", "r"].into_iter().zip(cells) {
            let the = format!("cell/{name}");
            held = held.assert(statement(&the, &who, Value::Float(*number))?);
            let mut field = json!({ "the": the, "cardinality": "many" });
            if let Some(kind) = kind {
                field["as"] = (*kind).into();
            }
            premises.push(json!({
                "assert": { "with": { "v": field } },
                "where": { "this": var("this"), "v": var(name) }
            }));
        }
        held.commit().publish().perform(&operator).await?;
        premises.push(json!({
            "assert": formula,
            "where": { "of": var("a"), second: var("b"), "is": var("r") }
        }));
        for order in orders(&premises) {
            let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": { "with": { "holds": { "the": "cell/holds" } } },
                "when": order.iter().cloned().chain(once(json!({
                    "assert": "==", "where": { "this": var("holds"), "is": var("r") }
                }))).collect::<Vec<_>>()
            }))?;
            let mut registry = RuleRegistry::new();
            registry.register(rule.compile()?)?;
            let source = TestEnv::new(&branch, &operator, registry);
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::Constant(Value::Entity(who.clone())));
            terms.insert("holds".into(), Term::var("holds"));
            let rows = ConceptQuery {
                terms,
                predicate: serde_json::from_value(
                    json!({ "with": { "holds": { "the": "cell/holds" } } }),
                )?,
            }
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
            if rows.is_empty() == *holds {
                let order: Vec<_> = order.iter().map(|it| it["assert"].to_string()).collect();
                wrong.push(format!("{formula} of {cells:?}, in the order {order:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    Ok(())
}

/// What a head reads of a computed number is what its type reads of it, sized
/// or not, and no operand is of that type for it (#2297): 1.5 and 0.5 make
/// the natural 2, and 1.5 and 2 make 3.5, which a natural reads as 3.
#[dialog_common::test]
async fn it_reads_a_computed_number_as_the_head_does() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let natural = |number| Some(Value::UnsignedInt(number));
    let integer = |number| Some(Value::SignedInt(number));
    for (formula, second, a, b, naturals, integers) in [
        ("math/sum", "with", 1.5, 0.5, natural(2), integer(2)),
        ("math/sum", "with", 1.5, 2.0, natural(3), integer(3)),
        ("math/sum", "with", 1.0, 2.0, natural(3), integer(3)),
        ("math/sum", "with", -1.5, 0.25, None, integer(-2)),
        ("math/product", "times", 1.5, 2.0, natural(3), integer(3)),
        ("math/product", "times", 1.5, 1.5, natural(2), integer(2)),
        ("math/quotient", "by", 4.5, 1.5, natural(3), integer(3)),
        ("math/quotient", "by", 7.0, 2.0, natural(3), integer(3)),
    ] {
        let who = Entity::new()?;
        branch
            .transaction()
            .assert(statement("cell/a", &who, Value::Float(a))?)
            .assert(statement("cell/b", &who, Value::Float(b))?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        for kind in [None, Some("number:")] {
            let read = |the: &str, name: &str| {
                let mut field = json!({ "the": the, "cardinality": "many" });
                if let Some(kind) = kind {
                    field["as"] = kind.into();
                }
                json!({
                    "assert": { "with": { "v": field } },
                    "where": { "this": var("this"), "v": var(name) }
                })
            };
            let premises = [
                read("cell/a", "a"),
                read("cell/b", "b"),
                json!({
                    "assert": formula,
                    "where": { "of": var("a"), second: var("b"), "is": var("r") }
                }),
            ];
            for (head, expected) in [
                ("natural:", &naturals),
                ("natural:8", &naturals),
                ("integer:", &integers),
                ("integer:16", &integers),
            ] {
                let field = json!({ "the": "cell/made", "as": head });
                for order in orders(&premises) {
                    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
                        "deduce": { "with": { "r": field } },
                        "when": order
                    }))?;
                    let mut registry = RuleRegistry::new();
                    registry.register(rule.compile()?)?;
                    let source = TestEnv::new(&branch, &operator, registry);
                    // Asked for the number too, which finds the row it reads.
                    for asked in [None, expected.clone()] {
                        let mut terms = Parameters::new();
                        terms.insert("this".into(), Term::Constant(Value::Entity(who.clone())));
                        terms.insert(
                            "r".into(),
                            asked.clone().map_or_else(|| Term::var("r"), Term::Constant),
                        );
                        let rows = ConceptQuery {
                            terms,
                            predicate: serde_json::from_value(json!({ "with": { "r": field } }))?,
                        }
                        .evaluate(Match::new().seed(), &source)
                        .try_vec()
                        .await?;
                        let place = format!("{formula} of {a}, {b} as {kind:?} into {head}");
                        assert_eq!(rows.len(), usize::from(expected.is_some()), "{place}");
                        if let (None, Some(row)) = (&asked, rows.first()) {
                            let made = row.lookup(&Term::<Any>::var("r"))?.content()?;
                            assert_eq!(Some(&made), expected.as_ref(), "{place}");
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Every order of `premises`.
fn orders(premises: &[serde_json::Value]) -> Vec<Vec<serde_json::Value>> {
    if premises.len() < 2 {
        return vec![premises.to_vec()];
    }
    let mut every = Vec::new();
    for at in 0..premises.len() {
        let mut rest = premises.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            every.push(order);
        }
    }
    every
}
