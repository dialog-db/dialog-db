//! A rule has one verdict and one set of answers in every order of its
//! premises (#1718).
//!
//! What types a formula's operands is the reads of them, wherever they
//! are written: a natural times `1.5` is refused before and after the read
//! that says it is a natural, and the length of a text joined with a read
//! of an integer is accepted before and after it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::CorpusRelation;
use crate::query::{Application as _, Output as _};
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{
    Cardinality, ConceptQuery, DeductiveRule, Entity, Match, Parameters, Term, TypeError, Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};

/// What a relation holds of a thing, a number or a text.
#[derive(Clone, Debug, PartialEq)]
enum Held {
    Number(f64),
    Text(String),
}

impl Held {
    fn number(&self) -> Option<f64> {
        match self {
            Held::Number(number) => Some(*number),
            Held::Text(_) => None,
        }
    }
}

/// `value` as a number or a text, whatever number type holds it.
fn held(value: &Value) -> Held {
    match value {
        Value::UnsignedInt(number) => Held::Number(*number as f64),
        Value::SignedInt(number) => Held::Number(*number as f64),
        Value::Float(number) => Held::Number(*number),
        Value::String(text) => Held::Text(text.clone()),
        other => panic!("no such value is stored: {other:?}"),
    }
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `m/<relation>` into `name` as `kind`: `uint`, `int`,
/// `float`, `text`, `natural8` or `any`.
fn read_as(relation: &str, name: &str, kind: &str) -> Json {
    let is = match kind {
        "any" => var(name),
        "natural8" => json!({ "?": { "name": name, "type": {
            "type": { "decimal": {}, "float": {}, "int": {}, "uint": {} },
            "views": ["natural:8"]
        } } }),
        kind => json!({ "?": { "name": name, "type": { "type": { kind: {} } } } }),
    };
    json!({
        "assert": { "the": { "symbol:": format!("m/{relation}") }, "cardinality": "one" },
        "where": { "of": { "?": { "name": "this", "type": { "type": { "entity": {} } } } }, "is": is }
    })
}

/// A read of `m/<name>` into the variable of its name.
fn read(name: &str, kind: &str) -> Json {
    read_as(name, name, kind)
}

fn formula(name: &str, cells: Json) -> Json {
    json!({ "assert": name, "where": cells })
}

fn product(of: Json, times: Json, is: Json) -> Json {
    formula(
        "math/product",
        json!({ "of": of, "times": times, "is": is }),
    )
}

fn sum(of: Json, with: Json, is: Json) -> Json {
    formula("math/sum", json!({ "of": of, "with": with, "is": is }))
}

fn difference(of: Json, subtract: Json, is: Json) -> Json {
    formula(
        "math/difference",
        json!({ "of": of, "subtract": subtract, "is": is }),
    )
}

fn equal(this: &str, is: &str) -> Json {
    json!({ "assert": "==", "where": { "this": var(this), "is": var(is) } })
}

fn length(is: Json) -> Json {
    formula("text/length", json!({ "of": var("t"), "is": is }))
}

/// Every order of `premises`.
fn orders(premises: &[Json]) -> Vec<Vec<Json>> {
    let Some((last, rest)) = premises.split_last() else {
        return vec![vec![]];
    };
    let mut every = Vec::new();
    for order in orders(rest) {
        for at in 0..premises.len() {
            let mut order = order.clone();
            order.insert(at, last.clone());
            every.push(order);
        }
    }
    every
}

/// The rule concluding `m/out` of what `head` holds, and `m/at` of which
/// thing holds it, where `when` holds.
fn rule(head: &str, when: &[Json]) -> Result<DeductiveRule, TypeError> {
    let mut when = when.to_vec();
    when.push(read("i", "uint"));
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "i": { "the": "m/at" }, head: { "the": "m/out" } } },
        "when": when
    }))
    .expect("a well-formed rule");
    descriptor.compile()
}

/// What a thing holds of each relation.
type Holds = BTreeMap<&'static str, Held>;

/// Things, each holding some of `relations` one of `values`, how each is
/// numbered under `m/i`, and what it holds.
fn things(
    values: &[Vec<(&'static str, Value)>],
) -> anyhow::Result<(Vec<AttributeStatement>, Vec<Holds>)> {
    let mut statements = Vec::new();
    let mut things = Vec::new();
    for (i, thing) in values.iter().enumerate() {
        let of = Entity::new()?;
        let numbered = [("i", Value::UnsignedInt(i as u128))];
        for (name, is) in numbered.iter().chain(thing) {
            statements.push(AttributeStatement {
                the: Relation::from(format!("m/{name}").parse::<CorpusRelation>()?),
                of: of.clone(),
                is: is.clone(),
                cardinality: Some(Cardinality::One),
            });
        }
        things.push(
            thing
                .iter()
                .map(|(name, is)| (*name, held(is)))
                .collect::<BTreeMap<_, _>>(),
        );
    }
    Ok((statements, things))
}

/// A row: the number of a thing and what is concluded of it, spelled by
/// value and not by the number type that holds it.
type Rows = BTreeSet<(usize, String)>;

fn row(thing: usize, value: &Held) -> (usize, String) {
    match value {
        // `-0.0` is spelled as the zero it is equal to.
        Held::Number(number) => (thing, format!("{:?}", number + 0.0)),
        Held::Text(text) => (thing, format!("text {text}")),
    }
}

/// Runs `$body` with `$answer`, what a rule concludes over `$statements`.
macro_rules! over {
    ($statements:expr, $answer:ident, $body:block) => {{
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        for statement in $statements {
            transaction = transaction.assert(statement);
        }
        transaction.commit().publish().perform(&operator).await?;
        let $answer = async |rule: DeductiveRule| -> anyhow::Result<Rows> {
            let mut registry = RuleRegistry::new();
            registry.register(rule)?;
            let source = TestEnv::new(&branch, &operator, registry);
            let mut terms = Parameters::new();
            for name in ["this", "i", "o"] {
                terms.insert(name.into(), Term::var(name));
            }
            let query = ConceptQuery {
                terms,
                predicate: serde_json::from_value(json!({
                    "with": { "i": { "the": "m/at" }, "o": { "the": "m/out" } }
                }))?,
            };
            let found = query
                .evaluate(Match::new().seed(), &source)
                .try_vec()
                .await?;
            found
                .iter()
                .map(|found| {
                    let at = |name: &str| -> anyhow::Result<Value> {
                        Ok(found.lookup(&Term::<Any>::var(name))?.content()?.clone())
                    };
                    let Value::UnsignedInt(thing) = at("i")? else {
                        anyhow::bail!("a thing is numbered by a natural");
                    };
                    Ok(row(thing as usize, &held(&at("o")?)))
                })
                .collect()
        };
        $body
    }};
}

mod chains;
mod results;

/// Each case is accepted in every order, and answers what `m/out` lists,
/// or is refused in every order as a conflict of types, in one message.
#[dialog_common::test]
async fn it_gives_a_formula_one_verdict_in_every_order() -> anyhow::Result<()> {
    let n = || var("n");
    let r = || var("r");
    type Case = (
        &'static str,
        Vec<Json>,
        &'static str,
        Result<&'static [f64], &'static [&'static str]>,
    );
    // One thing holds each of 0, 2, -2 and 1.5 under `m/n`; a text as long
    // as the number is large, a `3` under `m/three` and a `2.0` under
    // `m/two`.
    let cases: Vec<Case> = vec![
        (
            "a natural times -1",
            vec![read("n", "uint"), product(n(), json!(-1), r())],
            "r",
            Ok(&[0.0, -2.0, -1.0]),
        ),
        (
            "-1 times a natural",
            vec![read("n", "uint"), product(json!(-1), n(), r())],
            "r",
            Ok(&[0.0, -2.0, -1.0]),
        ),
        (
            "a natural times -1, read as an integer",
            vec![
                read("n", "uint"),
                product(n(), json!(-1), r()),
                read_as("three", "r", "int"),
            ],
            "r",
            Ok(&[]),
        ),
        (
            "a natural and 1.5",
            vec![read("n", "uint"), sum(n(), json!(1.5), r())],
            "r",
            Err(&["`1.5` is Float", "is read as UnsignedInt"]),
        ),
        (
            "a sum of 1.5 less a natural",
            vec![
                read("n", "uint"),
                sum(json!(1), n(), r()),
                sum(r(), json!(1.5), var("s")),
            ],
            "s",
            Err(&["`1.5` is Float", "is read as UnsignedInt"]),
        ),
        (
            "-1 less 2, times 1.5",
            vec![
                difference(json!(-1), json!(2), r()),
                product(json!(1.5), r(), var("s")),
            ],
            "s",
            Err(&["`1.5` is Float", "is made of numbers written as SignedInt"]),
        ),
        (
            "1 and 2, and 0, times 1.5",
            vec![
                sum(json!(1), json!(2), r()),
                sum(r(), json!(0), var("s")),
                product(var("s"), json!(1.5), var("u")),
            ],
            "u",
            Err(&[
                "`1.5` is Float",
                "is made of numbers written as UnsignedInt",
            ]),
        ),
        (
            // Numbers written out alone are of any type that holds them.
            "a float less 1 and 2",
            vec![
                sum(json!(1), json!(2), r()),
                read_as("half", "m", "float"),
                difference(var("m"), r(), var("s")),
            ],
            "s",
            Ok(&[-0.5]),
        ),
        (
            "a natural and what 1 and -3 make",
            vec![
                read("n", "uint"),
                sum(json!(1), json!(-3), var("s")),
                sum(n(), var("s"), r()),
            ],
            "r",
            Ok(&[-2.0, 0.0, -1.0]),
        ),
        (
            "a natural and 1 less 3",
            vec![
                read("n", "uint"),
                difference(json!(1), json!(3), var("s")),
                sum(n(), var("s"), r()),
            ],
            "r",
            Ok(&[-2.0, 0.0, -1.0]),
        ),
        (
            "a natural and 1, times -1, and the natural",
            vec![
                read("n", "uint"),
                sum(n(), json!(1), var("s")),
                product(var("s"), json!(-1), var("t")),
                sum(var("t"), n(), r()),
            ],
            "r",
            Ok(&[-1.0]),
        ),
        (
            "what a natural times -1 makes, read as a natural",
            vec![
                read("n", "uint"),
                product(n(), json!(-1), r()),
                read("r", "uint"),
            ],
            "r",
            Ok(&[]),
        ),
        (
            "an integer times -1",
            vec![read("n", "int"), product(n(), json!(-1), r())],
            "r",
            Ok(&[0.0, -2.0, 2.0, -1.0]),
        ),
        (
            // `-1` is no `natural8`, so the two are computed as integers.
            "a sized natural times -1",
            vec![read("n", "natural8"), product(n(), json!(-1), r())],
            "r",
            Ok(&[0.0, -2.0, -1.0]),
        ),
        (
            "a float times -1",
            vec![read("n", "float"), product(n(), json!(-1), r())],
            "r",
            Ok(&[0.0, -2.0, 2.0, -1.5]),
        ),
        (
            "a natural less 5",
            vec![read("n", "uint"), difference(n(), json!(5), r())],
            "r",
            Ok(&[-5.0, -3.0, -4.0]),
        ),
        (
            "a natural and 1, read as an integer",
            vec![
                read("n", "uint"),
                sum(n(), json!(1), r()),
                read_as("three", "r", "int"),
            ],
            "r",
            Ok(&[3.0]),
        ),
        (
            "a natural and 1, read as a float",
            vec![
                read("n", "uint"),
                sum(n(), json!(1), r()),
                read_as("three", "r", "float"),
            ],
            "r",
            Ok(&[3.0]),
        ),
        (
            "an integer less 1, read as a natural",
            vec![
                read("n", "int"),
                sum(n(), json!(1), r()),
                read_as("three", "r", "uint"),
            ],
            "r",
            Ok(&[3.0]),
        ),
        (
            "a natural and an integer",
            vec![
                read("n", "uint"),
                read_as("three", "m", "int"),
                sum(n(), var("m"), r()),
            ],
            "r",
            Ok(&[3.0, 5.0, 4.0]),
        ),
        (
            "1.5 made of an integer and a float",
            vec![
                read_as("minus", "n", "int"),
                read_as("half", "m", "float"),
                sum(n(), var("m"), json!(1.5)),
            ],
            "m",
            Err(&["read as SignedInt", "as Float", "math/floor"]),
        ),
        (
            "a natural and a float",
            vec![
                read("n", "uint"),
                read_as("half", "m", "float"),
                product(n(), var("m"), r()),
            ],
            "r",
            Err(&["read as UnsignedInt", "as Float", "math/floor"]),
        ),
        (
            // Both sides are read as floats, so nothing is mixed.
            "two floats, made a natural",
            vec![
                read("n", "float"),
                read_as("half", "m", "float"),
                sum(n(), var("m"), r()),
                read_as("three", "r", "uint"),
            ],
            "r",
            Ok(&[]),
        ),
        (
            "the length of a text, an integer",
            vec![read("t", "text"), length(n()), read("n", "int")],
            "n",
            Ok(&[0.0, 1.0, 2.0]),
        ),
        (
            "the length of a text, a float",
            vec![read("t", "text"), length(n()), read("n", "float")],
            "n",
            Ok(&[0.0, 2.0]),
        ),
        (
            "the length of a text times -1",
            vec![
                read("t", "text"),
                length(n()),
                read("n", "int"),
                product(n(), json!(-1), r()),
            ],
            "r",
            Ok(&[0.0, -2.0, -1.0]),
        ),
        (
            "a natural and what is equal to an integer",
            vec![
                read("n", "uint"),
                read_as("minus", "k", "int"),
                equal("d", "k"),
                sum(n(), var("d"), r()),
            ],
            "r",
            Ok(&[-1.0, 1.0, 0.0]),
        ),
        (
            "a natural times what two equalities make an integer",
            vec![
                read("n", "uint"),
                read_as("minus", "k", "int"),
                equal("k", "d"),
                equal("e", "d"),
                product(var("e"), n(), r()),
            ],
            "r",
            Ok(&[0.0, -2.0, -1.0]),
        ),
        (
            // The number is each of them, so it is the integer.
            "a natural and what is equal to an integer and a float",
            vec![
                read("n", "uint"),
                read_as("minus", "k", "int"),
                read_as("minus", "f", "float"),
                equal("d", "k"),
                equal("f", "d"),
                sum(n(), var("d"), r()),
            ],
            "r",
            Ok(&[-1.0, 1.0, 0.0]),
        ),
        (
            "a natural and what is equal to a float",
            vec![
                read("n", "uint"),
                read_as("half", "f", "float"),
                equal("d", "f"),
                sum(n(), var("d"), r()),
            ],
            "r",
            Err(&[
                "is read as UnsignedInt",
                "as Float",
                "not computed together",
            ]),
        ),
    ];
    let numbers = [
        (Value::UnsignedInt(0), ""),
        (Value::UnsignedInt(2), "ab"),
        (Value::SignedInt(-2), "ab"),
        (Value::Float(1.5), "a"),
    ];
    let values: Vec<Vec<(&str, Value)>> = numbers
        .into_iter()
        .map(|(n, t)| {
            vec![
                ("n", n),
                ("t", Value::String(t.into())),
                ("three", Value::UnsignedInt(3)),
                ("minus", Value::SignedInt(-1)),
                ("half", Value::Float(2.5)),
            ]
        })
        .collect();
    let (statements, _) = things(&values)?;
    over!(statements, answer, {
        for (name, premises, head, expected) in cases {
            let mut reasons = BTreeSet::new();
            for when in orders(&premises) {
                match (rule(head, &when), expected) {
                    (Err(TypeError::TypeInference { reason, .. }), Err(named)) => {
                        assert!(
                            named.iter().all(|word| reason.contains(word)),
                            "{name}: {reason}"
                        );
                        reasons.insert(reason);
                    }
                    (Ok(rule), Ok(numbers)) => {
                        let found: BTreeSet<String> =
                            answer(rule).await?.into_iter().map(|(_, is)| is).collect();
                        let numbers = numbers.iter().map(|is| row(0, &Held::Number(*is)).1);
                        assert_eq!(found, numbers.collect(), "{name}: {when:?}");
                    }
                    (found, _) => panic!("{name}: {:?}, {when:?}", found.map(|_| "accepted")),
                }
            }
            if expected.is_err() {
                assert_eq!(
                    reasons.len(),
                    1,
                    "{name} is refused in one message: {reasons:?}"
                );
            }
        }
    });
    Ok(())
}

/// A natural and an integer compute as integers (#1079), whether each is
/// read or written out, and in every order of the premises. The remainder
/// takes the sign of the number divided, and what no integer of 128 bits
/// holds has no row.
#[dialog_common::test]
async fn it_computes_a_natural_with_an_integer_as_integers() -> anyhow::Result<()> {
    const SUM: (&str, &str) = ("math/sum", "with");
    const LESS: (&str, &str) = ("math/difference", "subtract");
    const TIMES: (&str, &str) = ("math/product", "times");
    const MODULO: (&str, &str) = ("math/modulo", "by");
    const TOP: i128 = i128::MAX;
    const PAST: u128 = i128::MAX as u128 + 1;
    let natural = Value::UnsignedInt;
    let integer = Value::SignedInt;
    /// The operation, its two operands, and what it makes.
    type Case = ((&'static str, &'static str), Value, Value, Option<i128>);
    let cases: Vec<Case> = vec![
        (SUM, natural(7), integer(-9), Some(-2)),
        (SUM, integer(-9), natural(7), Some(-2)),
        (LESS, natural(7), integer(-3), Some(10)),
        (LESS, integer(-3), natural(7), Some(-10)),
        (TIMES, natural(7), integer(-3), Some(-21)),
        (TIMES, integer(-3), natural(7), Some(-21)),
        (MODULO, natural(7), integer(3), Some(1)),
        (MODULO, natural(7), integer(-3), Some(1)),
        (MODULO, integer(-7), natural(3), Some(-1)),
        (MODULO, integer(-7), integer(-3), Some(-1)),
        (MODULO, integer(-7), natural(0), None),
        // The upper end of the integers.
        (SUM, natural(TOP as u128), integer(-1), Some(TOP - 1)),
        (LESS, natural(TOP as u128), integer(-1), None),
        (TIMES, natural(TOP as u128), integer(-1), Some(-TOP)),
        // A natural past it is no integer.
        (SUM, natural(PAST), integer(-1), None),
        (TIMES, integer(-1), natural(PAST), None),
        (MODULO, natural(PAST), integer(-3), None),
        // The lower end.
        (SUM, natural(0), integer(i128::MIN), Some(i128::MIN)),
        (LESS, integer(i128::MIN), natural(1), None),
        (TIMES, natural(2), integer(i128::MIN), None),
        (TIMES, natural(1), integer(i128::MIN), Some(i128::MIN)),
    ];
    let values: Vec<Vec<(&str, Value)>> = cases
        .iter()
        .map(|(_, a, b, _)| vec![("a", a.clone()), ("b", b.clone())])
        .collect();
    let (statements, _) = things(&values)?;
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for statement in statements {
        transaction = transaction.assert(statement);
    }
    transaction.commit().publish().perform(&operator).await?;
    for (thing, ((name, beside), a, b, made)) in cases.iter().enumerate() {
        let expected: Vec<Value> = made.iter().copied().map(Value::SignedInt).collect();
        // Each operand is read, or written into the formula.
        for (a_is_read, b_is_read) in [(true, true), (true, false), (false, true)] {
            // JSON holds no number past 64 bits.
            let written =
                |value: &Value| serde_json::to_value(Term::<Any>::Constant(value.clone()));
            if !a_is_read && written(a).is_err() || !b_is_read && written(b).is_err() {
                continue;
            }
            let mut premises = vec![];
            let mut operand = |is_read: bool, name: &str, value: &Value| {
                let kind = match value {
                    Value::UnsignedInt(_) => "uint",
                    _ => "int",
                };
                if is_read {
                    premises.push(read(name, kind));
                    return Ok(var(name));
                }
                written(value)
            };
            let mut cells = json!({ "is": var("r") });
            cells["of"] = operand(a_is_read, "a", a)?;
            cells[*beside] = operand(b_is_read, "b", b)?;
            premises.push(formula(name, cells));
            for when in orders(&premises) {
                let mut registry = RuleRegistry::new();
                registry.register(rule("r", &when)?)?;
                let source = TestEnv::new(&branch, &operator, registry);
                let mut terms = Parameters::new();
                terms.insert("i".into(), Term::constant(thing as u128));
                terms.insert("o".into(), Term::var("o"));
                let query = ConceptQuery {
                    terms,
                    predicate: serde_json::from_value(json!({
                        "with": { "i": { "the": "m/at" }, "o": { "the": "m/out" } }
                    }))?,
                };
                let found: Vec<Value> = query
                    .evaluate(Match::new().seed(), &source)
                    .try_vec()
                    .await?
                    .iter()
                    .map(|found| Ok(found.lookup(&Term::<Any>::var("o"))?.content()?.clone()))
                    .collect::<anyhow::Result<_>>()?;
                // A `3` written beside a natural is a natural, so what the
                // two make is compared by value.
                assert!(
                    found.len() == expected.len()
                        && found.iter().zip(&expected).all(|(a, b)| a.same_number(b)),
                    "{name} of {a:?} and {b:?} is {found:?}, not {expected:?}: {when:?}"
                );
            }
        }
    }
    Ok(())
}

/// What `premises` hold of one thing, worked out by hand: each read
/// through its own type, each variable one value.
fn worked_out(premises: &[Json], thing: &BTreeMap<&str, Held>) -> Option<BTreeMap<String, Held>> {
    let mut bound: BTreeMap<String, Held> = BTreeMap::new();
    let mut left: Vec<&Json> = premises.iter().collect();
    let name = |term: &Json| term["?"]["name"].as_str().map(str::to_string);
    while !left.is_empty() {
        let mut later = Vec::new();
        for premise in &left {
            let cells = &premise["where"];
            let known = |cell: &str| match name(&cells[cell]) {
                Some(name) => bound.get(&name).cloned(),
                None => cells[cell].as_f64().map(Held::Number),
            };
            let (into, value) = match premise["assert"].as_str() {
                None => {
                    let the = premise["assert"]["the"]["symbol:"].as_str()?;
                    let kinds = cells["is"]["?"]["type"]["type"].as_object()?;
                    let stored = thing.get(the.strip_prefix("m/")?)?.clone();
                    let read = match (kinds.keys().next()?.as_str(), stored) {
                        ("text", Held::Text(text)) => Held::Text(text),
                        ("uint", Held::Number(number)) if number < 0.0 => return None,
                        ("uint" | "int", Held::Number(number)) => Held::Number(number.trunc()),
                        ("float", Held::Number(number)) => Held::Number(number),
                        _ => return None,
                    };
                    ("is", read)
                }
                Some("==") => match (known("this"), known("is")) {
                    (Some(value), _) => ("is", value),
                    (None, Some(value)) => ("this", value),
                    _ => {
                        later.push(*premise);
                        continue;
                    }
                },
                Some("text/length") => match known("of") {
                    Some(Held::Text(text)) => ("is", Held::Number(text.len() as f64)),
                    Some(_) => return None,
                    None => {
                        later.push(*premise);
                        continue;
                    }
                },
                Some(formula) => {
                    let beside = match formula {
                        "math/difference" => "subtract",
                        "math/product" => "times",
                        _ => "with",
                    };
                    let (Some(a), Some(b)) = (known("of"), known(beside)) else {
                        later.push(*premise);
                        continue;
                    };
                    let (a, b) = (a.number()?, b.number()?);
                    let made = match formula {
                        "math/sum" => a + b,
                        "math/difference" => a - b,
                        "math/product" => a * b,
                        "<" if a < b => continue,
                        _ => return None,
                    };
                    ("is", Held::Number(made))
                }
            };
            let agrees = match name(&cells[into]) {
                Some(name) => *bound.entry(name).or_insert_with(|| value.clone()) == value,
                None => cells[into].as_f64().map(Held::Number) == Some(value),
            };
            if !agrees {
                return None;
            }
        }
        if later.len() == left.len() {
            return None;
        }
        left = later;
    }
    Some(bound)
}

/// Rules drawn at random, of typed reads, arithmetic, equalities and
/// comparisons, are each accepted in every order of their premises, and
/// then answer what is worked out by hand, or in none.
#[dialog_common::test]
async fn it_gives_random_rules_one_verdict_in_every_order() -> anyhow::Result<()> {
    const RULES: usize = 300;
    // A generator of its own, so that every run and target draws the same.
    let mut state: u64 = 1718;
    let mut draw = move |below: usize| -> usize {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize % below
    };
    let values = [
        Value::UnsignedInt(0),
        Value::UnsignedInt(1),
        Value::UnsignedInt(2),
        Value::SignedInt(-1),
        Value::SignedInt(-2),
        Value::Float(1.5),
        Value::Float(2.0),
        Value::String("ab".into()),
    ];
    let mut stored = Vec::new();
    for _ in 0..80 {
        let mut thing = vec![("t", Value::String("x".repeat(draw(4))))];
        for name in ["a", "b", "c"] {
            if draw(8) > 0 {
                thing.push((name, values[draw(values.len())].clone()));
            }
        }
        stored.push(thing);
    }
    let (statements, things) = things(&stored)?;

    let stands = ["a", "b", "c"];
    let names = ["a", "b", "c", "x", "y"];
    let kinds = ["uint", "int", "float"];
    let literals = [json!(0), json!(1), json!(2), json!(-1), json!(1.5)];
    let (mut accepted, mut refused, mut answering) = (0, 0, 0);
    over!(statements, answer, {
        while accepted + refused < RULES {
            let mut premises = Vec::new();
            for _ in 0..1 + draw(3) {
                let mut operand = || match draw(3) {
                    0 => literals[draw(literals.len())].clone(),
                    _ => var(names[draw(names.len())]),
                };
                let (a, b) = (operand(), operand());
                let made = var(names[draw(names.len())]);
                premises.push(match draw(7) {
                    0 | 1 => sum(a, b, made),
                    2 => difference(a, b, made),
                    3 => product(a, b, made),
                    4 => length(made),
                    5 => formula(
                        "==",
                        json!({ "this": made, "is": var(names[draw(names.len())]) }),
                    ),
                    _ => formula("<", json!({ "of": made, "with": a })),
                });
            }
            let written = Json::from(premises.clone()).to_string();
            let mentions = |name: &str| written.contains(&format!("\"name\":\"{name}\""));
            if mentions("t") {
                premises.push(read("t", "text"));
            }
            for name in stands.into_iter().filter(|name| mentions(name)) {
                premises.push(read(name, kinds[draw(kinds.len())]));
            }
            let used: Vec<&str> = names.into_iter().filter(|name| mentions(name)).collect();
            if premises.len() > 5 || used.is_empty() {
                continue;
            }
            let head = used[draw(used.len())];
            let mut every = orders(&premises);
            while every.len() > 12 {
                every.swap_remove(draw(every.len()));
            }
            let expected: Rows = things
                .iter()
                .enumerate()
                .filter_map(|(i, thing)| Some(row(i, worked_out(&premises, thing)?.get(head)?)))
                .collect();
            let mut verdicts = BTreeSet::new();
            for when in every {
                let rule = rule(head, &when);
                verdicts.insert(rule.is_ok());
                assert_eq!(
                    verdicts.len(),
                    1,
                    "one verdict in every order: {:?}, {when:?}",
                    rule.map(|_| "accepted")
                );
                if let Ok(rule) = rule {
                    assert_eq!(answer(rule).await?, expected, "of {head}: {when:?}");
                }
            }
            match verdicts.contains(&true) {
                true => accepted += 1,
                false => refused += 1,
            }
            answering += usize::from(verdicts.contains(&true) && !expected.is_empty());
        }
    });
    assert!(
        accepted > RULES / 5 && refused > RULES / 5 && answering > RULES / 10,
        "the rules drawn say something: {accepted} accepted, {answering} of them answer, {refused} refused"
    );
    Ok(())
}
