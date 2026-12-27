//! Two reads of one variable that read a number in different ways each read it
//! in their own, and meet by value (#1759): a stored `1.5` is the `1` a
//! `natural:8` reads of it and the `1.5` a `float:` does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::constraint::Equality;
use crate::corpus::{CorpusRelation, Type};
use crate::query::Application as _;
use crate::rule::{DeductiveRule, DeductiveRuleDescriptor};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Cardinality, ConceptQuery, Match, Parameters, Term, TypeError, Value};
use anyhow::{Context as _, Result};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

/// The number types read, as a concept's field names them.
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
        "natural | float" => json!({"type": {"uint": {}, "float": {}}}),
        "integer | float" => json!({"type": {"int": {}, "float": {}}}),
        "text | natural" => json!({"type": {"text": {}, "uint": {}}}),
        "natural | decimal" => json!({"type": {"uint": {}, "decimal": {}}}),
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

/// `?o` tied to `written` by an `=`, on either side of it.
fn written(written: &Json, first: bool) -> Json {
    let (one, other) = match first {
        true => (written.clone(), variable("o", "any")),
        false => (variable("o", "any"), written.clone()),
    };
    json!({"assert": "==", "where": {"this": one, "is": other}})
}

/// A rule that ties a variable to a number that a read of the variable does
/// not hold is refused as it is read or built, in every order of its premises
/// and through a second variable, and the reason names the number (#1758).
/// One that ties it to a number the read holds is taken.
#[dialog_common::test]
fn it_refuses_a_written_number_that_a_read_does_not_hold() {
    let every = |read: &str, number: &Json| -> Vec<Vec<Json>> {
        let mut bodies = Vec::new();
        for reading in [direct("m/c", "o", read), field("m/c", "o", read)] {
            for first in [true, false] {
                bodies.push(vec![reading.clone(), written(number, first)]);
                bodies.push(vec![written(number, first), reading.clone()]);
            }
        }
        for reading in [direct("m/c", "y", read), field("m/c", "y", read)] {
            bodies.push(vec![
                equal("o", "y"),
                reading.clone(),
                written(number, true),
            ]);
            bodies.push(vec![written(number, true), reading, equal("y", "o")]);
        }
        bodies
    };
    let rule = |when: &[Json]| {
        serde_json::from_value::<DeductiveRuleDescriptor>(
            json!({"deduce": {"with": {"o": {"the": "m/out"}}}, "when": when}),
        )
        .expect("a rule that is well formed")
        .compile()
    };
    for (read, number) in [
        ("natural:", json!(1.5)),
        ("natural:", json!(-1)),
        ("integer:", json!(1.5)),
        ("natural:8", json!(1.5)),
        ("natural:8", json!(300)),
        ("integer:8", json!(-200)),
        ("decimal:1", json!(2.25)),
    ] {
        for when in every(read, &number) {
            let refused = rule(&when);
            assert!(
                matches!(
                    &refused,
                    Err(TypeError::TypeInference { reason })
                        if reason.contains(&format!("which holds no {number}"))
                ),
                "{read} and {number}, {}: {refused:?}",
                json!(when)
            );
        }
    }
    for (read, number) in [
        ("natural:", json!(1.0)),
        ("integer:", json!(-1)),
        ("natural:8", json!(255)),
        ("decimal:1", json!(1.5)),
        ("decimal:", json!(0.1)),
        ("float:", json!(1.5)),
        ("float:", json!(9_007_199_254_740_993u64)),
        ("any", json!(1.5)),
    ] {
        for when in every(read, &number) {
            let taken = rule(&when);
            assert!(
                taken.is_ok(),
                "{read} and {number}, {}: {taken:?}",
                json!(when)
            );
        }
    }
}

/// A read of several number types holds a number that one of them does,
/// whichever it is spelled as, and answers what holds it.
#[dialog_common::test]
async fn it_meets_a_written_number_that_one_type_of_a_read_holds() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for (at, is) in [1.0, 1.5, 0.1, -1.0].into_iter().enumerate() {
        transaction = transaction.assert(AttributeStatement {
            the: Relation::from("m/c".parse::<CorpusRelation>()?),
            of: format!("id:{at}").parse()?,
            is: Value::Float(is),
            cardinality: Some(Cardinality::One),
        });
    }
    transaction.commit().publish().perform(&operator).await?;
    let head = json!({"with": {"o": {"the": "m/out"}}});
    for (read, number, answers) in [
        ("integer | float", "1.5", Some(1)),
        ("integer | float", "0.1", Some(1)),
        ("integer | float", "-1", Some(1)),
        ("natural | float", "1.5", Some(1)),
        ("natural | float", "0.1", Some(1)),
        ("natural | float", "-1", Some(1)),
        ("natural | decimal", "-1", Some(1)),
        // It lists no float, and reads a stored one as a natural: `1.5` too.
        ("natural | decimal", "1", Some(2)),
        ("natural:", "1.5", None),
    ] {
        for spelled in [
            Value::Decimal(number.parse()?),
            Value::Float(number.parse()?),
        ] {
            let number = serde_json::to_value(Term::<Any>::Constant(spelled))?;
            for when in [
                vec![direct("m/c", "o", read), written(&number, true)],
                vec![written(&number, false), direct("m/c", "o", read)],
                vec![
                    written(&number, true),
                    equal("o", "y"),
                    direct("m/c", "y", read),
                ],
                vec![
                    direct("m/c", "y", read),
                    equal("y", "o"),
                    written(&number, false),
                ],
            ] {
                let spelling = json!(when);
                let rule = json!({"deduce": head, "when": when});
                let rule = serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile();
                let Some(answers) = answers else {
                    assert!(
                        matches!(
                            &rule,
                            Err(TypeError::TypeInference { reason })
                                if reason.contains("which holds no 1.5,")
                        ),
                        "{spelling}: {rule:?}"
                    );
                    continue;
                };
                let mut rules = RuleRegistry::new();
                rules.register(rule.with_context(|| spelling.to_string())?)?;
                let source = TestEnv::new(&branch, &operator, rules);
                let mut terms = Parameters::new();
                for name in ["this", "o"] {
                    terms.insert(name.into(), Term::var(name));
                }
                let query = ConceptQuery {
                    terms,
                    predicate: serde_json::from_value(head.clone())?,
                };
                let rows: Vec<Match> = query
                    .evaluate(Match::new().seed(), &source)
                    .try_collect()
                    .await?;
                assert_eq!(rows.len(), answers, "{spelling}: {rows:?}");
            }
        }
    }
    Ok(())
}

/// The type of the field a variable is concluded into is a read of it too: a
/// rule whose head holds no number that its body ties the variable to is
/// refused, whether a premise reads the variable or none does.
#[dialog_common::test]
fn it_refuses_a_written_number_that_the_head_does_not_hold() {
    for (field, number, holds) in [
        ("natural:", json!(1.5), false),
        ("natural:", json!(-1), false),
        ("integer:", json!(1.5), false),
        ("natural:8", json!(300), false),
        ("natural:", json!(1.0), true),
        ("integer:", json!(-1), true),
        ("natural:8", json!(255), true),
        ("float:", json!(1), true),
    ] {
        let subject = || direct("m/c", "x", "any");
        for when in [
            vec![subject(), written(&number, true)],
            vec![written(&number, false), subject()],
            vec![subject(), equal("o", "x"), written(&number, true)],
            vec![direct("m/c", "o", "any"), written(&number, true)],
            vec![
                subject(),
                equal("y", "o"),
                json!({"assert": "==", "where": {"this": variable("y", "any"), "is": number}}),
            ],
        ] {
            let spelling = json!(when);
            let with = json!({"o": {"the": "m/out", "as": field}});
            let rule = serde_json::from_value::<DeductiveRuleDescriptor>(
                json!({"deduce": {"with": with}, "when": when}),
            )
            .expect("a rule that is well formed")
            .compile();
            match holds {
                true => assert!(rule.is_ok(), "{field}, {spelling}: {rule:?}"),
                false => assert!(
                    matches!(
                        &rule,
                        Err(TypeError::TypeInference { reason })
                            if reason.contains(&format!("which holds no {number}"))
                    ),
                    "{field}, {spelling}: {rule:?}"
                ),
            }
        }
    }
}

/// An `=` gives a variable a number written out as that number or not at all,
/// so where nothing refuses the body before it runs, no row holds the number
/// rounded.
#[dialog_common::test]
async fn it_gives_a_variable_no_written_number_its_type_does_not_hold() -> Result<()> {
    let whole = Term::<Any>::typed_var("n".to_string(), Kind::from(Type::UnsignedInt));
    for (number, expected) in [
        (Value::Float(1.5), None),
        (Value::SignedInt(-1), None),
        (Value::Float(2.0), Some(Value::UnsignedInt(2))),
    ] {
        for (this, is) in [
            (whole.clone(), Term::Constant(number.clone())),
            (Term::Constant(number.clone()), whole.clone()),
        ] {
            let rows: Vec<Match> = Equality::new(this, is)
                .evaluate(Match::new().seed())
                .try_collect()
                .await?;
            let given: Vec<Value> = rows
                .iter()
                .map(|row| row.value_of("n").cloned().context("no number"))
                .collect::<Result<_>>()?;
            assert_eq!(given, Vec::from_iter(expected.clone()), "{number:?}");
        }
    }
    Ok(())
}

/// The type a variable is concluded into sees what the premises met in, and
/// has no say in whether they do (#1807): two reads meet where they do in a
/// rule whose head has no type, and the head then holds what it holds of one
/// of them read alone.
#[dialog_common::test]
async fn it_sees_what_two_reads_meet_in_through_the_type_concluded() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let numbers = [
        Value::UnsignedInt(3),
        Value::Float(3.0),
        Value::Float(3.5),
        Value::Float(3.75),
        Value::UnsignedInt(300),
        Value::Float(300.5),
        Value::SignedInt(-3),
        Value::Float(-3.5),
        Value::String("3".into()),
        Value::Boolean(true),
    ];
    let mut transaction = branch.transaction();
    for (at, one) in numbers.iter().enumerate() {
        for (to, other) in numbers.iter().enumerate() {
            for (the, is) in [("m/c", one), ("m/d", other)] {
                transaction = transaction.assert(AttributeStatement {
                    the: Relation::from(the.parse::<CorpusRelation>()?),
                    of: format!("id:{at}{to}").parse()?,
                    is: is.clone(),
                    cardinality: Some(Cardinality::One),
                });
            }
        }
    }
    transaction.commit().publish().perform(&operator).await?;

    let ask =
        async |head: &str, when: Vec<Json>| -> Result<Result<BTreeMap<String, Value>, String>> {
            let mut field = json!({"the": "m/out"});
            if head != "any" {
                field["as"] = json!(head);
            }
            let head = json!({"with": {"o": field}});
            // A read under `unless` is written among the others here.
            let (unless, when): (Vec<Json>, Vec<Json>) = when
                .into_iter()
                .partition(|premise| premise.get("not").is_some());
            let unless: Vec<_> = unless.iter().map(|premise| &premise["not"]).collect();
            let rule = serde_json::from_value::<DeductiveRule>(
                json!({"deduce": head, "when": when, "unless": unless}),
            );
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

    let reads = [
        "any",
        "natural:",
        "integer:",
        "float:",
        "natural:8",
        "text | natural",
    ];
    let heads = &reads[..5];
    let mut wrong = Vec::new();
    let (mut asked, mut refused) = (0, 0);
    for one in reads {
        let first = ask("any", vec![direct("m/c", "o", one)]).await?;
        let first = first.map_err(anyhow::Error::msg)?;
        for other in reads {
            let second = ask("any", vec![direct("m/d", "o", other)]).await?;
            let second = second.map_err(anyhow::Error::msg)?;
            for head in heads {
                let alone = ask(head, vec![direct("m/c", "o", one)]).await?;
                let without = |read: Json| json!({"not": read});
                for (excludes, when) in [
                    (
                        true,
                        vec![direct("m/c", "o", one), without(direct("m/d", "o", other))],
                    ),
                    (
                        true,
                        vec![field("m/c", "o", one), without(field("m/d", "o", other))],
                    ),
                    (
                        false,
                        vec![direct("m/c", "o", one), direct("m/d", "o", other)],
                    ),
                    (
                        false,
                        vec![direct("m/d", "o", other), direct("m/c", "o", one)],
                    ),
                    (
                        false,
                        vec![field("m/c", "o", one), direct("m/d", "o", other)],
                    ),
                    (
                        false,
                        vec![field("m/c", "o", one), field("m/d", "o", other)],
                    ),
                    (
                        false,
                        vec![
                            direct("m/c", "o", one),
                            equal("o", "y"),
                            direct("m/d", "y", other),
                        ],
                    ),
                    (
                        false,
                        vec![
                            direct("m/d", "y", other),
                            direct("m/c", "o", one),
                            equal("y", "o"),
                        ],
                    ),
                ] {
                    let spelled = json!(when);
                    // A field is declared as one type.
                    if [one, other].iter().any(|read| read.contains('|'))
                        && when.iter().any(|read| {
                            let read = read.get("not").unwrap_or(read);
                            read["assert"].get("with").is_some()
                        })
                    {
                        continue;
                    }
                    let found = ask(head, when).await?;
                    let (alone, found) = match (&alone, found) {
                        (Ok(alone), Ok(found)) => (alone, found),
                        // Reads of types no one value is of, or a head no
                        // number of theirs is: with nothing to compare.
                        _ => {
                            refused += 1;
                            continue;
                        }
                    };
                    asked += 1;
                    let expected: BTreeMap<_, _> = alone
                        .iter()
                        .filter(|(of, _)| {
                            let met = first.get(*of).zip(second.get(*of));
                            met.is_some_and(|(one, other)| one == other || one.same_number(other))
                                != excludes
                        })
                        .collect();
                    let same = found.len() == expected.len()
                        && found.iter().all(|(of, is)| {
                            expected
                                .get(of)
                                .is_some_and(|met| is == *met || is.same_number(met))
                        });
                    if !same {
                        wrong.push(format!(
                            "{head} of {one} and {other}, {spelled}: {} for {}",
                            found.len(),
                            expected.len()
                        ));
                    }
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
    assert_eq!((asked, refused), (1140, 135));
    Ok(())
}

/// One variable concluded into two relations, each of a number type of its
/// own, is what each of the two would hold of it by itself, whichever is
/// written first and in whatever order the premises are (#1975): the rule is
/// taken where both rules of one conclusion are, and answers as they do.
#[dialog_common::test]
async fn it_concludes_into_two_types_as_into_each_by_itself() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let numbers = [
        Value::UnsignedInt(3),
        Value::Float(3.0),
        Value::Float(3.5),
        Value::UnsignedInt(300),
        Value::SignedInt(-3),
        Value::Float(-3.5),
        Value::Decimal("2.5".parse()?),
        Value::String("3".into()),
    ];
    let mut transaction = branch.transaction();
    for (at, is) in numbers.iter().enumerate() {
        for the in ["m/c", "m/d"] {
            transaction = transaction.assert(AttributeStatement {
                the: Relation::from(the.parse::<CorpusRelation>()?),
                of: format!("id:{at}").parse()?,
                is: is.clone(),
                cardinality: Some(Cardinality::One),
            });
        }
    }
    transaction.commit().publish().perform(&operator).await?;

    let attribute = |the: &str, read: &str| {
        let mut attribute = json!({"the": the, "cardinality": "many"});
        if read != "any" {
            attribute["as"] = json!(read);
        }
        attribute
    };
    // What the rule of `heads` answers for each of them, or why it is refused.
    type Answers = Result<Vec<Vec<String>>, String>;
    let ask = async |heads: &[(&str, &str)], when: &[Json]| -> Result<Answers> {
        let deduce: Vec<Json> = heads
            .iter()
            .map(|(the, read)| {
                json!({
                    "attribute": attribute(the, read),
                    "of": variable("this", "entity"),
                    "is": variable("o", "any"),
                })
            })
            .collect();
        let rule = json!({"deduce": deduce, "when": when});
        let rule = match serde_json::from_value::<DeductiveRule>(rule) {
            Ok(rule) => rule,
            Err(refused) => return Ok(Err(refused.to_string())),
        };
        let mut answers = Vec::new();
        for (the, read) in heads {
            let mut rules = RuleRegistry::new();
            if let Err(error) = rules.register(rule.clone()) {
                answers.push(vec![format!("not registered: {error}")]);
                continue;
            }
            let source = TestEnv::new(&branch, &operator, rules);
            let mut terms = Parameters::new();
            for name in ["this", "o"] {
                terms.insert(name.into(), Term::var(name));
            }
            let query = ConceptQuery {
                terms,
                predicate: serde_json::from_value(json!({"with": {"o": attribute(the, read)}}))?,
            };
            let rows = query.evaluate(Match::new().seed(), &source);
            let rows: Vec<Match> = match rows.try_collect().await {
                Ok(rows) => rows,
                Err(error) => {
                    answers.push(vec![format!("fails: {error}")]);
                    continue;
                }
            };
            let mut rows = rows
                .iter()
                .map(|row| {
                    Ok(format!(
                        "{:?} {:?}",
                        row.value_of("this").context("no subject")?,
                        row.value_of("o").context("no number")?
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            rows.sort();
            answers.push(rows);
        }
        Ok(Ok(answers))
    };

    let constant = |name: &str, is: Json| json!({"assert": "==", "where": {"this": variable(name, "any"), "is": is}});
    let subject = || direct("m/c", "t", "text | natural");
    let mut bodies = Vec::new();
    for is in [json!(2.0), json!(3), json!(2.5), json!(-1), json!(300)] {
        bodies.push(vec![subject(), constant("o", is.clone())]);
        bodies.push(vec![subject(), equal("o", "z"), constant("z", is)]);
    }
    for one in ["any", "natural:", "integer:", "float:", "natural:8"] {
        bodies.push(vec![direct("m/c", "o", one)]);
        bodies.push(vec![field("m/c", "o", one)]);
        bodies.push(vec![direct("m/c", "z", one), equal("o", "z")]);
        for other in ["any", "integer:", "float:"] {
            bodies.push(vec![direct("m/c", "o", one), direct("m/d", "o", other)]);
        }
        for (formula, operand) in [("math/sum", "with"), ("math/quotient", "by")] {
            bodies.push(vec![
                direct("m/c", "z", one),
                json!({"assert": formula, "where": {
                    "of": variable("z", "any"),
                    operand: 2,
                    "is": variable("o", "any"),
                }}),
            ]);
        }
    }
    let heads = [
        "any",
        "natural:",
        "integer:",
        "float:",
        "decimal:",
        "natural:8",
        "integer:8",
    ];
    let mut wrong = Vec::new();
    let mut tally: BTreeMap<&str, usize> = BTreeMap::new();
    let (mut taken, mut refused) = (0, 0);
    for when in &bodies {
        let mut alone = BTreeMap::new();
        for head in heads {
            alone.insert(head, ask(&[("m/out", head)], when).await?);
        }
        let mut orders = vec![when.clone(), when.iter().rev().cloned().collect()];
        if when.len() == 3 {
            orders.push(vec![when[1].clone(), when[2].clone(), when[0].clone()]);
            orders.push(vec![when[1].clone(), when[0].clone(), when[2].clone()]);
        }
        for one in heads {
            for other in heads {
                if one == other {
                    continue;
                }
                let expected = match (&alone[one], &alone[other]) {
                    (Ok(one), Ok(other)) => Some(vec![one[0].clone(), other[0].clone()]),
                    _ => None,
                };
                for order in &orders {
                    let answered = ask(&[("m/out", one), ("m/two", other)], order).await?;
                    match &answered {
                        Ok(_) => taken += 1,
                        Err(_) => refused += 1,
                    }
                    let kind = match (&answered, &expected) {
                        (Err(_), Some(_)) => "refused, taken by themselves",
                        (Ok(_), None) => "taken, one refused by itself",
                        (Ok(given), Some(_)) if format!("{given:?}").contains("not registered") => {
                            "taken, then not registered"
                        }
                        (Ok(given), Some(expected)) if given != expected => "answers differ",
                        _ => "as by themselves",
                    };
                    *tally.entry(kind).or_insert(0) += 1;
                    if answered.as_ref().ok() != expected.as_ref() {
                        wrong.push(format!(
                            "{one} and {other} of {}: {answered:?}, by themselves {:?} {:?}",
                            json!(order),
                            alone[one],
                            alone[other]
                        ));
                    }
                }
            }
        }
    }
    eprintln!("TALLY {taken} taken, {refused} refused: {tally:?}");
    assert!(
        taken > 1000 && refused > 100,
        "{taken} taken, {refused} refused"
    );
    assert!(
        wrong.is_empty(),
        "{} wrong: {:#?}",
        wrong.len(),
        &wrong[..wrong.len().min(400)]
    );
    Ok(())
}
