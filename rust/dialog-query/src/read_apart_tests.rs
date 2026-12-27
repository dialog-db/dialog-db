//! Two reads of one variable that read a number in different ways each read it
//! in their own, and meet by value (#1759): a stored `1.5` is the `1` a
//! `natural:8` reads of it and the `1.5` a `float:` does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::constraint::Equality;
use crate::corpus::{CorpusRelation, Type};
use crate::query::Application as _;
use crate::rule::write::DeduceDescriptor;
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

/// A rule that ties a variable to a constant of another kind than a read of
/// it, or the relation it is concluded into, is refused as the number its
/// type does not hold is, in every order of its premises, through a second
/// variable and on either side of the `=` (#1934). It was taken, and held of
/// nothing. One tied to a constant of the kind is taken.
#[dialog_common::test]
fn it_refuses_a_constant_of_another_kind_than_a_read_or_the_head() {
    let tied = |name: &str, is: &Json, first: bool| {
        let (this, is) = match first {
            true => (is.clone(), variable(name, "any")),
            false => (variable(name, "any"), is.clone()),
        };
        json!({"assert": "==", "where": {"this": this, "is": is}})
    };
    let subject = || field("m/t", "t", "text:");
    let mut wrong = Vec::new();
    for (kind, constant, shown, holds) in [
        ("natural:", json!("four"), "\"four\"", false),
        ("natural:", json!(true), "true", false),
        ("natural:8", json!("four"), "\"four\"", false),
        ("float:", json!("a: b"), "\"a: b\"", false),
        ("text:", json!(4), "4", false),
        ("text:", json!(true), "true", false),
        ("text:", json!({"entity:": "id:x"}), "id:x", false),
        ("entity:", json!("four"), "\"four\"", false),
        ("entity:", json!(4), "4", false),
        ("boolean:", json!("true"), "\"true\"", false),
        ("symbol:", json!("a/b"), "\"a/b\"", false),
        ("bytes:", json!("a"), "\"a\"", false),
        ("text:", json!("four"), "", true),
        ("natural:", json!(2.0), "", true),
        ("float:", json!(2), "", true),
        ("boolean:", json!(true), "", true),
        ("entity:", json!({"entity:": "id:x"}), "", true),
        ("symbol:", json!({"symbol:": "a/b"}), "", true),
    ] {
        let into = json!({"o": {"the": "m/out", "as": kind}});
        let open = json!({"o": {"the": "m/out"}});
        let mut rules = Vec::new();
        for first in [true, false] {
            for (with, reads) in [
                (&into, vec![subject()]),
                (&open, vec![field("m/c", "o", kind)]),
            ] {
                let equals = tied("o", &constant, first);
                rules.push((with, [reads.clone(), vec![equals.clone()]].concat()));
                rules.push((with, [vec![equals], reads.clone()].concat()));
                let through = [tied("y", &constant, first), equal("o", "y")];
                rules.push((with, [through.to_vec(), reads.clone()].concat()));
                rules.push((with, [reads, through.to_vec()].concat()));
            }
        }
        for (with, when) in rules {
            let spelling = json!({"deduce": {"with": with}, "when": when});
            let rule = serde_json::from_value::<DeductiveRuleDescriptor>(spelling.clone())
                .expect("a rule that is well formed")
                .compile();
            let right = match &rule {
                Ok(_) => holds,
                Err(TypeError::TypeInference { reason }) => {
                    !holds && reason.contains(&format!("which holds no {shown},"))
                }
                Err(_) => false,
            };
            if !right {
                wrong.push(format!("{spelling}: {rule:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// What says no type of the variable refuses no constant: a read under
/// `unless`, which then excludes nothing, a read of any value, and a second
/// constant, whichever of the two is written first.
#[dialog_common::test]
fn it_takes_a_constant_that_no_read_is_of_another_kind_than() {
    let tie = |is: Json| written(&is, false);
    let any = || direct("m/c", "o", "any");
    for (when, unless) in [
        (vec![any(), tie(json!("four"))], vec![]),
        (
            vec![any(), tie(json!("four"))],
            vec![field("m/n", "o", "natural:")],
        ),
        (vec![any(), tie(json!("four")), tie(json!(4))], vec![]),
        (vec![any(), tie(json!(4)), tie(json!("four"))], vec![]),
    ] {
        let spelling = json!({
            "deduce": {"with": {"o": {"the": "m/out"}}}, "when": when, "unless": unless
        });
        let rule = serde_json::from_value::<DeductiveRuleDescriptor>(spelling.clone())
            .expect("a rule that is well formed")
            .compile();
        assert!(rule.is_ok(), "{spelling}: {rule:?}");
    }
}

/// Every order of `items`.
fn orders(items: &[Json]) -> Vec<Vec<Json>> {
    if items.is_empty() {
        return vec![Vec::new()];
    }
    let mut every = Vec::new();
    for (at, first) in items.iter().enumerate() {
        let rest = [&items[..at], &items[at + 1..]].concat();
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            every.push(order);
        }
    }
    every
}

/// A rule with two such mistakes is refused for the same one in every order
/// of its premises and of its conclusions, the one that reads first.
#[dialog_common::test]
fn it_names_one_of_two_constants_that_do_not_fit_in_every_order() {
    let writes = |the: &str, kind: &str, is: Json| {
        let attribute = json!({"the": the, "as": kind});
        json!({"attribute": attribute, "of": variable("this", "entity"), "is": is})
    };
    let holds = |name: &str| variable(name, "any");
    let tie =
        |name: &str, is: Json| json!({"assert": "==", "where": {"this": holds(name), "is": is}});
    let id = || json!({"entity:": "id:x"});
    for (what, writes, when, says) in [
        (
            "two written in the conclusions",
            vec![
                writes("m/a", "symbol:", id()),
                writes("m/b", "float:", json!({"symbol:": "a/b"})),
            ],
            vec![],
            "it concludes a/b into m/b,",
        ),
        (
            "two tied",
            vec![
                writes("m/a", "natural:", holds("a")),
                writes("m/b", "text:", holds("b")),
            ],
            vec![tie("a", json!("four")), tie("b", json!(true))],
            "?a",
        ),
        (
            "two numbers tied",
            vec![
                writes("m/a", "natural:", holds("a")),
                writes("m/b", "natural:8", holds("b")),
            ],
            vec![tie("a", json!(-4)), tie("b", json!(300))],
            "?a",
        ),
        (
            "a number and a text",
            vec![
                writes("m/a", "natural:", holds("a")),
                writes("m/b", "natural:", holds("b")),
            ],
            vec![tie("a", json!(-4)), tie("b", json!("four"))],
            "?b",
        ),
        (
            "one tied and one written",
            vec![
                writes("m/a", "natural:", json!("four")),
                writes("m/b", "text:", holds("b")),
            ],
            vec![tie("b", json!(4))],
            "it equals 4",
        ),
        (
            "one variable concluded as two types",
            vec![
                writes("m/a", "entity:", holds("a")),
                writes("m/b", "text:", holds("a")),
            ],
            vec![tie("a", json!(4))],
            "read as Entity",
        ),
        (
            "one variable of which one type holds it",
            vec![
                writes("m/a", "entity:", holds("a")),
                writes("m/b", "natural:", holds("a")),
            ],
            vec![tie("a", json!(4))],
            "read as Entity",
        ),
        (
            "one variable tied to two that are read as two types",
            vec![writes("m/a", "any", holds("a"))],
            vec![
                tie("a", json!(true)),
                equal("a", "b"),
                equal("a", "c"),
                field("m/b", "b", "text:"),
                field("m/c", "c", "entity:"),
            ],
            "read as Entity",
        ),
    ] {
        let when = [vec![field("m/t", "t", "text:")], when].concat();
        let mut said = BTreeMap::<String, usize>::new();
        for when in orders(&when) {
            for deduce in orders(&writes) {
                let spelling = json!({"deduce": deduce, "when": when});
                let rule = serde_json::from_value::<DeduceDescriptor>(spelling)
                    .expect("a rule that is well formed")
                    .compile();
                let reason = match rule {
                    Err(TypeError::TypeInference { reason }) => reason,
                    other => format!("{other:?}"),
                };
                *said.entry(reason).or_default() += 1;
            }
        }
        assert_eq!(said.len(), 1, "{what}: {said:#?}");
        assert!(
            said.keys()
                .all(|reason| reason.contains(says) && reason.contains("holds no")),
            "{what}: {said:#?}"
        );
    }
}
