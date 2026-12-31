//! What a formula makes is compared by value, and is of no type for the
//! ones it is computed of (#1785, #1845).

use super::*;
use crate::Environment;
use crate::planner::Plan;

/// The number a read of `kind` gives of a stored `number`.
pub(super) fn seen(kind: &str, number: f64) -> Option<f64> {
    let whole = number.floor();
    match kind {
        "uint" => (whole >= 0.0).then_some(whole),
        "int" => Some(whole),
        "natural8" => (0.0..256.0).contains(&whole).then_some(whole),
        "integer8" => (-128.0..128.0).contains(&whole).then_some(whole),
        _ => Some(number),
    }
}

/// A number as the narrowest type that holds it.
pub(super) fn stored(number: f64) -> Value {
    match number.fract() == 0.0 {
        true if number >= 0.0 => Value::UnsignedInt(number as u128),
        true => Value::SignedInt(number as i128),
        false => Value::Float(number),
    }
}

/// What becomes of a formula's result.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Goes {
    /// Joined with a read of `m/o` as a kind, and concluded into a field of
    /// another.
    Joined(&'static str, &'static str),
    /// The same under `unless`: what is read is concluded.
    Unless(&'static str, &'static str),
    /// Concluded into a field of a kind.
    Into(&'static str),
    /// Joined with a read of `m/o` as a kind, and the first operand, a read
    /// variable, concluded into a field of another.
    Operand(&'static str, &'static str),
}

/// [`rule`], its field `head` of the type `kind`.
pub(super) fn rule_into(head: &str, kind: &str, when: &[Json]) -> Result<DeductiveRule, TypeError> {
    let mut field = json!({ "the": "m/out" });
    match kind {
        "natural8" => field["as"] = json!("natural:8"),
        "integer8" => field["as"] = json!("integer:8"),
        "uint" => field["as"] = json!("natural:"),
        "int" => field["as"] = json!("integer:"),
        "float" => field["as"] = json!("float:"),
        _ => {}
    }
    let (holds, fails): (Vec<Json>, Vec<Json>) = when
        .iter()
        .cloned()
        .partition(|premise| premise.get("unless").is_none());
    let mut holds = holds;
    holds.push(read("i", "uint"));
    let fails: Vec<Json> = fails.iter().map(|fails| fails["unless"].clone()).collect();
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "i": { "the": "m/at" }, head: field } },
        "when": holds,
        "unless": fails,
    }))
    .expect("a well-formed rule");
    descriptor.compile()
}

/// A formula of two operands: its name, its second operand's, and what it makes.
type Operation = (&'static str, &'static str, fn(f64, f64) -> f64);

const SUM: Operation = ("math/sum", "with", |a, b| a + b);
const DIFFERENCE: Operation = ("math/difference", "subtract", |a, b| a - b);
const PRODUCT: Operation = ("math/product", "times", |a, b| a * b);

/// What is made of two operands, joined with a read. The type of the claim says
/// nothing of what meets.
const JOINED: &[Goes] = &[
    Goes::Joined("uint", "any"),
    Goes::Joined("int", "any"),
    Goes::Joined("float", "any"),
    Goes::Joined("natural8", "any"),
    Goes::Joined("any", "any"),
    Goes::Joined("float", "integer8"),
    Goes::Joined("any", "integer8"),
    Goes::Joined("natural8", "natural8"),
    Goes::Joined("any", "uint"),
    Goes::Joined("any", "int"),
    Goes::Joined("any", "float"),
    Goes::Joined("float", "uint"),
    Goes::Joined("natural8", "integer8"),
    Goes::Operand("any", "uint"),
    Goes::Operand("any", "natural8"),
    Goes::Operand("float", "integer8"),
];

/// What is made of two operands, left out by a read, and concluded alone.
const APART: &[Goes] = &[
    Goes::Unless("uint", "any"),
    Goes::Unless("int", "any"),
    Goes::Unless("float", "any"),
    Goes::Unless("natural8", "any"),
    Goes::Unless("any", "any"),
    Goes::Unless("float", "integer8"),
    Goes::Unless("any", "integer8"),
    Goes::Unless("natural8", "natural8"),
    Goes::Into("any"),
    Goes::Into("natural8"),
    Goes::Unless("any", "uint"),
    Goes::Unless("any", "int"),
    Goes::Unless("any", "float"),
    Goes::Unless("float", "uint"),
    Goes::Unless("natural8", "integer8"),
    Goes::Into("uint"),
    Goes::Into("int"),
    Goes::Into("float"),
];

/// Two operands, each read in a type or written out, and what `operation` makes
/// of them, which goes as each of `ways` says. Its parts are tests of their own:
/// together they take minutes in a browser.
async fn compares((name, beside, compute): Operation, ways: &[Goes]) -> anyhow::Result<()> {
    let mut values = Vec::new();
    for a in [0.0, 1.0, 2.0, 2.5, -3.0, 300.0] {
        for b in [1.0, -2.0, 1.5] {
            for o in [0.0, 1.0, 2.0, 3.0, 4.0, 4.5, 0.5, -2.0, 301.0] {
                values.push([a, b, o]);
            }
        }
    }
    let things_held: Vec<Vec<(&'static str, Value)>> = values
        .iter()
        .map(|[a, b, o]| vec![("a", stored(*a)), ("b", stored(*b)), ("o", stored(*o))])
        .collect();
    let (statements, _) = things(&things_held)?;
    let mut wrong = Vec::new();
    let (mut accepted, mut refused) = (0, 0);
    over!(statements, answer, {
        for a in ["uint", "int", "float", "natural8", "2", "-4", "1.5"] {
            for b in ["uint", "int", "float", "natural8", "2", "-2", "1.5"] {
                for &goes in ways {
                    if matches!(goes, Goes::Operand(..)) && a.parse::<f64>().is_ok() {
                        continue;
                    }
                    let mut when = Vec::new();
                    let mut operand = |name: &str, kind: &str| match kind.parse::<f64>() {
                        Ok(number) if number.fract() == 0.0 => json!(number as i64),
                        Ok(number) => json!(number),
                        Err(_) => {
                            when.push(read(name, kind));
                            var(name)
                        }
                    };
                    let (of, with) = (operand("a", a), operand("b", b));
                    let mut cells = json!({ "of": of, "is": var("r") });
                    cells[beside] = with;
                    let made = formula(name, cells);
                    let (head, kind) = match goes {
                        Goes::Joined(o, into) => {
                            when.extend([read_as("o", "r", o), made]);
                            ("r", into)
                        }
                        Goes::Unless(o, into) => {
                            when.extend([read_as("o", "r", o), json!({ "unless": made })]);
                            ("r", into)
                        }
                        Goes::Operand(o, into) => {
                            when.extend([read_as("o", "r", o), made]);
                            ("a", into)
                        }
                        Goes::Into(kind) => {
                            when.push(made);
                            ("r", kind)
                        }
                    };
                    let mut expected = Rows::new();
                    for (i, [x, y, o]) in values.iter().enumerate() {
                        let given = |kind: &str, number: f64| match kind.parse::<f64>() {
                            Ok(number) => Some(number),
                            Err(_) => seen(kind, number),
                        };
                        let Some((x, y)) = given(a, *x).zip(given(b, *y)) else {
                            continue;
                        };
                        let made = compute(x, y);
                        let out = match goes {
                            Goes::Joined(kind, into) => seen(kind, *o)
                                .filter(|o| *o == made)
                                .and_then(|o| seen(into, o)),
                            Goes::Unless(kind, into) => seen(kind, *o)
                                .filter(|o| *o != made)
                                .and_then(|o| seen(into, o)),
                            Goes::Operand(kind, into) => seen(kind, *o)
                                .filter(|o| *o == made)
                                .and_then(|_| seen(into, x)),
                            Goes::Into(kind) => seen(kind, made),
                        };
                        expected.extend(out.map(|out| row(i, &Held::Number(out))));
                    }
                    let mut backwards = when.clone();
                    backwards.reverse();
                    for when in [when, backwards] {
                        let Ok(rule) = rule_into(head, kind, &when) else {
                            refused += 1;
                            continue;
                        };
                        accepted += 1;
                        let found = answer(rule).await?;
                        if found != expected {
                            let missing = expected.difference(&found).next();
                            let extra = found.difference(&expected).next();
                            let of = |row: Option<&(usize, String)>| {
                                row.map(|(i, out)| (values[*i], out.clone()))
                            };
                            wrong.push(format!(
                                "{name} {a} {b} {goes:?}: missing {:?}, extra {:?}",
                                of(missing),
                                of(extra)
                            ));
                        }
                    }
                }
            }
        }
    });
    println!("accepted {accepted}, refused {refused}");
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[dialog_common::test]
async fn it_joins_a_sum_by_value() -> anyhow::Result<()> {
    compares(SUM, JOINED).await
}

#[dialog_common::test]
async fn it_leaves_out_and_concludes_a_sum_by_value() -> anyhow::Result<()> {
    compares(SUM, APART).await
}

#[dialog_common::test]
async fn it_joins_a_difference_by_value() -> anyhow::Result<()> {
    compares(DIFFERENCE, JOINED).await
}

#[dialog_common::test]
async fn it_leaves_out_and_concludes_a_difference_by_value() -> anyhow::Result<()> {
    compares(DIFFERENCE, APART).await
}

#[dialog_common::test]
async fn it_joins_a_product_by_value() -> anyhow::Result<()> {
    compares(PRODUCT, JOINED).await
}

#[dialog_common::test]
async fn it_leaves_out_and_concludes_a_product_by_value() -> anyhow::Result<()> {
    compares(PRODUCT, APART).await
}

/// The examples of #1785 and #1845, in every order of their premises.
#[dialog_common::test]
async fn it_answers_the_reported_programs_in_every_order() -> anyhow::Result<()> {
    let (statements, _) = things(&[vec![
        ("one", Value::Float(1.0)),
        ("zero", Value::UnsignedInt(0)),
        ("four", Value::UnsignedInt(4)),
        ("half", Value::Float(0.5)),
        ("two", Value::UnsignedInt(2)),
        ("big", Value::UnsignedInt(300)),
    ]])?;
    let r = || var("r");
    let unless = |made: Json| json!({ "unless": made });
    let mut cases: Vec<(String, &str, Vec<Json>, Option<f64>)> = vec![
        (
            "1.5 less 1.0 is not 0".into(),
            "any",
            vec![
                read_as("one", "c", "float"),
                difference(json!(1.5), var("c"), r()),
                read_as("zero", "r", "natural8"),
            ],
            None,
        ),
        (
            "1 times 1.5 is not 1".into(),
            "any",
            vec![
                read_as("one", "r", "natural8"),
                product(r(), json!(1.5), r()),
            ],
            None,
        ),
        (
            "0.5 concluded into a natural:8 is 0".into(),
            "natural8",
            vec![
                read_as("half", "h", "float"),
                product(var("h"), json!(1), r()),
            ],
            Some(0.0),
        ),
        (
            "2.25 times a natural:8 is a fraction".into(),
            "any",
            vec![
                read_as("two", "t", "natural8"),
                product(json!(2.25), var("t"), r()),
            ],
            Some(4.5),
        ),
        (
            "300 and a natural:8 are past 255".into(),
            "any",
            vec![
                read_as("two", "t", "natural8"),
                read_as("big", "b", "uint"),
                sum(var("b"), var("t"), r()),
            ],
            Some(302.0),
        ),
        (
            "-4 times a natural:8 is below zero".into(),
            "any",
            vec![
                read_as("two", "t", "natural8"),
                product(json!(-4), var("t"), r()),
            ],
            Some(-8.0),
        ),
    ];
    let floor = |of: Json| formula("math/floor", json!({ "of": of, "is": r() }));
    // What the head reads through its type is compared by its value first,
    // whoever else reads it.
    cases.extend([
        (
            "300 is no integer:8, though a float read is 300 too".into(),
            "integer8",
            vec![
                read_as("big", "x", "uint"),
                floor(var("x")),
                read_as("big", "r", "float"),
            ],
            None,
        ),
        (
            "half, less 0, is half, and concluded as 0".into(),
            "integer8",
            vec![
                read_as("half", "x", "float"),
                difference(var("x"), json!(0), r()),
                read_as("half", "r", "float"),
            ],
            Some(0.0),
        ),
        (
            "0.5 is not the floor of 0, which leaves it".into(),
            "integer8",
            vec![
                read_as("zero", "x", "uint"),
                read_as("half", "r", "float"),
                unless(floor(var("x"))),
            ],
            Some(0.0),
        ),
        (
            "0 is the floor of 0, which leaves it out".into(),
            "integer8",
            vec![
                read_as("zero", "x", "uint"),
                read_as("zero", "r", "float"),
                unless(floor(var("x"))),
            ],
            None,
        ),
        (
            "half, less 0, is not the 0 the field's own type reads of it".into(),
            "natural8",
            vec![
                read_as("half", "x", "float"),
                difference(var("x"), json!(0), r()),
                read_as("half", "r", "natural8"),
                read_as("half", "r", "any"),
            ],
            None,
        ),
        (
            "what is tied to a number concluded is the number".into(),
            "integer8",
            vec![
                read_as("half", "q", "float"),
                difference(var("q"), json!(0), var("s")),
                json!({ "assert": "==", "where": { "this": r(), "is": var("s") } }),
                read_as("half", "r", "any"),
            ],
            Some(0.0),
        ),
    ]);
    for kind in ["uint", "int", "natural8", "any"] {
        for (made, of) in [
            (sum(json!(-4), json!(8), r()), "four"),
            (product(json!(0), json!(-4), r()), "zero"),
            (sum(json!(0.5), json!(3.5), r()), "four"),
        ] {
            cases.push((
                format!("{made} leaves out {of} read as {kind}"),
                "any",
                vec![read_as(of, "r", kind), unless(made)],
                None,
            ));
        }
    }
    over!(statements, answer, {
        for (name, head, premises, expected) in cases {
            let expected: Rows = expected
                .into_iter()
                .map(|number| row(0, &Held::Number(number)))
                .collect();
            for order in orders(&premises) {
                let rule = rule_into("r", head, &order)
                    .map_err(|error| anyhow::anyhow!("{name}: {error}"))?;
                assert_eq!(answer(rule).await?, expected, "{name}: {order:?}");
            }
        }
    });
    Ok(())
}

/// A number is concluded apart from the body only where no premise reads it
/// through the head's own type. Where one does, a value the rule is asked
/// for is looked up there, and does not wait for every row of the body.
#[dialog_common::test]
fn it_looks_up_a_number_its_own_type_reads() -> anyhow::Result<()> {
    for (kind, apart) in [("natural8", false), ("uint", true), ("any", true)] {
        for when in orders(&[
            read_as("a", "x", kind),
            difference(var("x"), json!(0), var("made")),
        ]) {
            let rule = rule_into("x", "natural8", &when)?;
            let concluded = rule.analysis().types.concluded_as("x");
            assert_eq!(concluded.is_some(), apart, "{when:?}");
        }
    }
    Ok(())
}

/// A read of the concept of `m/{the}` alone, through the type `kind`.
fn read_concept(the: &str, into: &str, kind: &str, cardinality: &str) -> Json {
    json!({
        "assert": { "with": { "v": {
            "the": format!("m/{the}"), "as": kind, "cardinality": cardinality,
        } } },
        "where": { "this": var("this"), "v": var(into) },
    })
}

/// A sized field is concluded from every stored number that reads as one it
/// holds, up to either end of its type: a fraction reads as the whole number
/// below it, so `255.9` is a `natural:8` and `-0.5` is none. A concept read of
/// the body is within the range of the type, which leaves none of them out,
/// beside a comparison that is read by as well.
#[dialog_common::test]
async fn it_concludes_every_number_a_sized_type_reads() -> anyhow::Result<()> {
    let values = [
        Value::UnsignedInt(0),
        Value::Float(0.0),
        Value::Float(-0.0),
        Value::Float(-0.5),
        Value::Float(-1e-300),
        Value::SignedInt(-1),
        Value::Float(0.5),
        Value::UnsignedInt(3),
        Value::Float(3.0),
        Value::Float(3.5),
        Value::Float(127.9),
        Value::UnsignedInt(128),
        Value::Float(128.0),
        Value::UnsignedInt(255),
        Value::Float(255.9),
        Value::UnsignedInt(256),
        Value::Float(256.0),
        Value::Float(-127.5),
        Value::SignedInt(-128),
        Value::Float(-128.0),
        Value::Float(-128.1),
        Value::SignedInt(-129),
        Value::UnsignedInt(u128::MAX),
        Value::Float(1e30),
        Value::Float(-1e30),
    ];
    let number = |value: &Value| match value {
        Value::UnsignedInt(natural) => *natural as f64,
        Value::SignedInt(integer) => *integer as f64,
        Value::Float(float) => *float,
        other => panic!("{other:?} is no number"),
    };
    let held: Vec<Vec<(&'static str, Value)>> = values
        .iter()
        .map(|value| vec![("a", value.clone()), ("b", value.clone())])
        .collect();
    let (statements, _) = things(&held)?;
    // Every number read as 3 or less, 3.5 read as a whole number among them.
    let at_most = || json!({ "assert": "<=", "where": { "of": var("r"), "with": 3 } });
    let mut wrong = Vec::new();
    over!(statements, answer, {
        for head in ["natural8", "integer8"] {
            for (kind, declared) in [
                ("uint", "natural:"),
                ("int", "integer:"),
                ("float", "float:"),
            ] {
                let concept =
                    |the: &str, cardinality| read_concept(the, "r", declared, cardinality);
                for when in [
                    vec![read_as("a", "r", kind)],
                    vec![read_as("a", "r", kind), read_as("b", "r", kind)],
                    vec![read_as("a", "r", kind), read_as("b", "r", "any")],
                    vec![concept("a", "one")],
                    vec![concept("a", "many")],
                    vec![concept("a", "one"), concept("b", "one")],
                    vec![concept("a", "many"), concept("b", "many")],
                    vec![concept("a", "one"), read_as("b", "r", kind)],
                    vec![concept("a", "many"), concept("b", "many"), at_most()],
                ] {
                    // What `any` reads is the stored number itself.
                    let any = when.len() == 2 && when[1] == read_as("b", "r", "any");
                    let low = when.contains(&at_most());
                    let expected: Rows = values
                        .iter()
                        .map(number)
                        .enumerate()
                        .filter_map(|(at, stored)| {
                            let read = seen(kind, stored)
                                .filter(|read| !any || *read == stored)
                                .filter(|read| !low || *read <= 3.0)?;
                            Some(row(at, &Held::Number(seen(head, read)?)))
                        })
                        .collect();
                    let found = answer(rule_into("r", head, &when)?).await?;
                    if found != expected {
                        wrong.push(format!(
                            "{head} of {when:?}: missing {:?}, extra {:?}",
                            expected.difference(&found).collect::<Vec<_>>(),
                            found.difference(&expected).collect::<Vec<_>>(),
                        ));
                    }
                }
            }
        }
    });
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A body that no number of the head's type satisfies is accepted, and
/// concludes nothing.
#[dialog_common::test]
async fn it_accepts_a_comparison_past_a_sized_heads_range() -> anyhow::Result<()> {
    let (statements, _) = things(&[vec![
        ("a", Value::UnsignedInt(400)),
        ("b", Value::UnsignedInt(400)),
    ]])?;
    over!(statements, answer, {
        for when in orders(&[
            read_as("a", "r", "uint"),
            read_as("b", "r", "uint"),
            json!({ "assert": ">", "where": { "of": var("r"), "with": 300 } }),
        ]) {
            let rule = rule_into("r", "natural8", &when)
                .map_err(|error| anyhow::anyhow!("{when:?}: {error}"))?;
            assert_eq!(answer(rule).await?, Rows::new(), "{when:?}");
        }
    });
    Ok(())
}

/// A concept read of what a sized field concludes is planned within the range
/// of the field's type, though the body reads the number as it is. A join of
/// such reads takes a round trip less over a replica that holds nothing than
/// one whose reads have no range.
#[dialog_common::test]
fn it_reads_a_concept_within_the_range_of_a_sized_head() -> anyhow::Result<()> {
    for declared in ["natural:", "integer:", "float:"] {
        for (head, ranged) in [("natural8", true), ("integer8", true), ("any", false)] {
            let reads = ["a", "b"].map(|the| read_concept(the, "r", declared, "one"));
            let plan = rule_into("r", head, &reads)?.plan(&Environment::new());
            let ranges: Vec<bool> = plan
                .steps
                .iter()
                .filter_map(|step| match step {
                    Plan::Concept(_, query) => query.terms.get("v")?.kind(),
                    _ => None,
                })
                .map(|kind| kind.without_interval() != kind)
                .collect();
            assert_eq!(ranges, [ranged; 2], "{declared} into {head}: {plan:?}");
        }
    }
    Ok(())
}
