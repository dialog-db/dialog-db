//! What a rule writes of a number a commit stored in another type than
//! the one its premise reads it as (#1374). A row that seeds the rule
//! brings the number as it is stored, and one read for another row's seed
//! is read through the field's type: the rule is to write one fact, and
//! send one command, either way.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::helpers::test_repo;
use crate::rules::Transient;
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Instruction, Relation, Selector, Update, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::InductiveRule;
use futures_util::StreamExt as _;
use serde_json::json;

fn entity(name: &str) -> Entity {
    name.parse().expect("a test entity parses")
}

fn relation(the: &str) -> Relation {
    the.parse().expect("a test attribute parses")
}

/// The number types a field is read as.
const KINDS: [&str; 7] = [
    "integer:",
    "natural:",
    "float:",
    "float:32",
    "decimal:2",
    "decimal:",
    "number:",
];

/// Records each `n` of a command, read as `kind`, as an `n` of the issue
/// it names. With `also`, the command's `m`, read as that, is the same
/// number. `n` is one of many where `many` says, so that its row seeds the
/// rule alone and not beside the command's others.
fn record(kind: &str, also: Option<&str>, many: bool) -> Result<InductiveRule> {
    into(Some(kind), Some(kind), also, many)
}

/// [`record`] of an `n` read as `kind` and written as `head`; `None` is a
/// field of any type.
fn into(
    head: Option<&str>,
    kind: Option<&str>,
    also: Option<&str>,
    many: bool,
) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let cardinality = if many { "many" } else { "one" };
    let mut with = json!({
        "issue": { "the": "cmd.number/issue", "as": "entity:" },
        "n": { "the": "cmd.number/n", "cardinality": cardinality }
    });
    let mut written = json!({ "the": "issue/n", "cardinality": "many" });
    if let Some(kind) = kind {
        with["n"]["as"] = json!(kind);
    }
    if let Some(head) = head {
        written["as"] = json!(head);
    }
    let mut bound = json!({ "issue": var("this"), "n": var("n") });
    if let Some(also) = also {
        with["m"] = json!({ "the": "cmd.number/m", "as": also });
        bound["m"] = var("n");
    }
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "n": written } },
        "when": [{ "assert": { "with": with }, "where": bound }]
    }))?)
}

/// What `rule` makes of one commit of `count` commands, each naming an
/// issue of its own and holding `stored`: the values it sends as commands
/// where `transient` says its head is one, and else those the issues hold.
async fn written(
    rule: InductiveRule,
    stored: &Value,
    count: usize,
    transient: bool,
) -> Result<Vec<Value>> {
    let (operator, profile) = test_session_with_peer().await;
    let repository = test_repo(&operator, &profile).await;
    let branch = repository.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    if transient {
        transaction = transaction.assert(Transient(rule.conclusion().this()));
    }
    transaction
        .assert(rule)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;

    let mut changes = Changes::new();
    for at in 0..count {
        let command = entity(&format!("cmd:{at}"));
        changes.associate(
            relation("cmd.number/issue"),
            command.clone(),
            Value::Entity(entity(&format!("issue:{at}"))),
            Cardinality::One,
        );
        for the in ["cmd.number/n", "cmd.number/m"] {
            changes.associate(
                relation(the),
                command.clone(),
                stored.clone(),
                Cardinality::One,
            );
        }
    }
    let batch = branch
        .transaction()
        .assert(changes)
        .commit()
        .perform(&operator)
        .await?;
    let sent = batch.induced().clone().into_instructions();
    batch.publish().perform(&operator).await?;
    branch.refresh(&operator).await?;
    if transient {
        return Ok(sent
            .into_iter()
            .filter_map(|instruction| match instruction {
                Instruction::Assert(fact, _) => Some(fact.is),
                Instruction::Retract(_) => None,
            })
            .collect());
    }
    let facts: Vec<_> = branch
        .claims()
        .select(Selector::new().the(relation("issue/n")))
        .perform(&operator)
        .await?
        .collect()
        .await;
    Ok(facts
        .into_iter()
        .map(|item| item.and_then(|view| view.to_owned()).map(|fact| fact.is))
        .collect::<Result<Vec<_>, _>>()?)
}

/// A commit's command is recorded once, whatever type its number is stored
/// in, the field reads it as, and another field of the command reads it as:
/// one fact, or one command sent, for each command committed. Under every
/// one of these commits the check in `induce.rs` compares what the rows
/// write bound together with what each writes alone.
#[dialog_common::test]
async fn it_writes_a_number_once_however_its_row_is_seeded() -> Result<()> {
    let mut refused = Vec::new();
    for kind in KINDS {
        for also in [None].into_iter().chain(KINDS.map(Some)) {
            if record(kind, also, false).is_err() {
                refused.push((kind, also));
                continue;
            }
            for stored in [Value::UnsignedInt(7), Value::Float(2.5)] {
                for (many, transient) in
                    [(false, false), (false, true), (true, false), (true, true)]
                {
                    let said = format!(
                        "{stored:?} read as {kind} and {also:?}, many {many}, sent {transient}"
                    );
                    let one = written(record(kind, also, many)?, &stored, 1, transient).await?;
                    // Two readings of 2.5 can be two numbers, which match
                    // nothing.
                    let apart = also.is_some() && stored == Value::Float(2.5);
                    assert!(one.len() == 1 || apart && one.is_empty(), "{one:?}: {said}");
                    let three = written(record(kind, also, many)?, &stored, 3, transient).await?;
                    assert_eq!(three, vec![one.clone(); 3].concat(), "{said}");
                }
            }
        }
    }
    // A rule that meets a decimal with a number of one other type is
    // refused where it is written.
    let decimal = Some("decimal:");
    assert_eq!(
        refused,
        [
            ("integer:", decimal),
            ("natural:", decimal),
            ("float:", decimal),
            ("decimal:", Some("integer:")),
            ("decimal:", Some("natural:")),
            ("decimal:", Some("float:")),
        ]
    );
    Ok(())
}

/// A command is sent in the type its field declares, whichever type the
/// number was stored in.
#[dialog_common::test]
async fn it_sends_a_number_in_the_type_the_field_declares() -> Result<()> {
    for (kind, sent) in [
        ("natural:", Value::UnsignedInt(7)),
        ("integer:", Value::SignedInt(7)),
        ("float:", Value::Float(7.0)),
        ("number:", Value::UnsignedInt(7)),
    ] {
        for stored in [
            Value::UnsignedInt(7),
            Value::SignedInt(7),
            Value::Float(7.0),
        ] {
            for also in [None, Some("number:"), Some("float:")] {
                assert_eq!(
                    written(record(kind, also, true)?, &stored, 1, true).await?,
                    vec![sent.clone()],
                    "{stored:?} read as {kind} and {also:?}"
                );
            }
        }
    }
    Ok(())
}

/// A command into a field of any type is sent in the type the body reads
/// it as, and in the narrowest where that is no one type of number either.
#[dialog_common::test]
async fn it_sends_a_number_into_an_untyped_field_in_the_type_it_is_read_as() -> Result<()> {
    for stored in [
        Value::UnsignedInt(7),
        Value::SignedInt(7),
        Value::Float(7.0),
    ] {
        for many in [false, true] {
            for (kind, sent) in [
                (None, Value::UnsignedInt(7)),
                (Some("integer:"), Value::SignedInt(7)),
                (Some("float:"), Value::Float(7.0)),
                (Some("number:"), Value::UnsignedInt(7)),
            ] {
                assert_eq!(
                    written(into(None, kind, None, many)?, &stored, 1, true).await?,
                    vec![sent],
                    "{stored:?} read as {kind:?}, many {many}"
                );
            }
        }
    }
    Ok(())
}

/// A number read from a field of any type into another is sent in one type
/// whether its row is in the commit that fires the rule or was there
/// before, however it was written, and once where two commands of one issue
/// hold it written in two ways.
#[dialog_common::test]
async fn it_sends_an_untyped_number_alike_whichever_commit_it_came_in() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |field: &str, the: &str, by: &str, typed: Option<&str>| {
        let mut with = json!({ field: { "the": the } });
        if let Some(typed) = typed {
            with[field]["as"] = json!(typed);
        }
        json!({
            "assert": { "with": with },
            "where": { "this": var("command"), field: var(by) }
        })
    };
    let premises = [
        read("n", "cmd.number/n", "n", None),
        read("w", "cmd.number/w", "w", Some("text:")),
        read("issue", "cmd.number/issue", "this", Some("entity:")),
    ];
    // The commits a command comes in, by which of its three rows each holds.
    let commits: [&[&[usize]]; 5] = [
        &[&[0, 1, 2]],
        &[&[1, 2], &[0]],
        &[&[0, 2], &[1]],
        &[&[0, 1], &[2]],
        &[&[0], &[1], &[2]],
    ];
    // A bound on the number says no type of it.
    let bound = json!({ "assert": ">", "where": { "of": var("n"), "with": 3 } });
    let bodies = [premises.to_vec(), [premises.to_vec(), vec![bound]].concat()];
    let turns = bodies.into_iter().flat_map(|body| {
        (0..body.len()).map(move |turn| {
            let mut body = body.clone();
            body.rotate_left(turn);
            body
        })
    });
    for body in turns {
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "n": { "the": "issue/n", "cardinality": "many" } } },
            "when": body
        }))?;
        for commits in commits {
            for commands in [
                vec![Value::Float(7.0)],
                vec![Value::SignedInt(7)],
                vec![Value::Float(7.0), Value::UnsignedInt(7)],
            ] {
                let (operator, profile) = test_session_with_peer().await;
                let repository = test_repo(&operator, &profile).await;
                let branch = repository.branch("main").open().perform(&operator).await?;
                branch
                    .transaction()
                    .assert(Transient(rule.conclusion().this()))
                    .assert(rule.clone())
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
                branch.refresh(&operator).await?;

                let mut sent = Vec::new();
                for rows in commits {
                    let mut changes = Changes::new();
                    for (at, number) in commands.iter().enumerate() {
                        let held = [
                            ("cmd.number/n", number.clone()),
                            ("cmd.number/w", Value::String("w".into())),
                            ("cmd.number/issue", Value::Entity(entity("issue:0"))),
                        ];
                        for row in *rows {
                            let (the, is) = held[*row].clone();
                            changes.associate(
                                relation(the),
                                entity(&format!("cmd:{at}")),
                                is,
                                Cardinality::One,
                            );
                        }
                    }
                    let batch = branch
                        .transaction()
                        .assert(changes)
                        .commit()
                        .perform(&operator)
                        .await?;
                    for instruction in batch.induced().clone().into_instructions() {
                        if let Instruction::Assert(fact, _) = instruction {
                            sent.push(fact.is);
                        }
                    }
                    batch.publish().perform(&operator).await?;
                    branch.refresh(&operator).await?;
                }
                assert_eq!(
                    sent,
                    [Value::UnsignedInt(7)],
                    "{commands:?} in the commits {commits:?}: {rule:?}"
                );
            }
        }
    }
    Ok(())
}

/// A natural `7` sent as a command fires a rule that reads a decimal field
/// once: one command goes on, in the decimal.
#[dialog_common::test]
async fn it_fires_once_for_a_natural_sent_to_a_decimal_field() -> Result<()> {
    for kind in ["decimal:", "decimal:2"] {
        for many in [false, true] {
            let sent = written(record(kind, None, many)?, &Value::UnsignedInt(7), 1, true).await?;
            assert!(
                matches!(sent.as_slice(), [Value::Decimal(_)])
                    && sent[0].same_number(&Value::UnsignedInt(7)),
                "{kind}, many {many}: {sent:?}"
            );
        }
    }
    Ok(())
}

/// Two fields of any type that meet in a variable, one holding `7` and the
/// other `7.0`: the rule fires once, and sends the narrowest type that
/// holds the number, whichever field holds which, whichever premise comes
/// first and whichever is written first, together or in an earlier commit.
#[dialog_common::test]
async fn it_sends_one_command_where_untyped_fields_meet() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, by: &str| {
        json!({
            "assert": { "with": {
                "issue": { "the": "cmd.number/issue", "as": "entity:" },
                "n": { "the": the }
            } },
            "where": { "this": var("command"), "issue": var("this"), "n": var(by) }
        })
    };
    let head = json!({ "with": { "n": { "the": "issue/n", "cardinality": "many" } } });
    let (n, m) = ("cmd.number/n", "cmd.number/m");
    let equal = json!({
        "assert": "==", "where": { "this": var("n"), "is": var("m") }
    });
    let bodies = [
        vec![read(n, "n"), read(m, "n")],
        vec![read(m, "n"), read(n, "n")],
        vec![read(n, "n"), read(m, "m"), equal.clone()],
        vec![equal, read(m, "m"), read(n, "n")],
    ];
    for body in bodies {
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": head, "when": body
        }))?;
        for (first, second) in [(n, m), (m, n)] {
            for (one, other) in [
                (Value::UnsignedInt(7), Value::Float(7.0)),
                (Value::Float(7.0), Value::UnsignedInt(7)),
                (Value::Float(7.0), Value::SignedInt(7)),
            ] {
                for apart in [false, true] {
                    let (operator, profile) = test_session_with_peer().await;
                    let repository = test_repo(&operator, &profile).await;
                    let branch = repository.branch("main").open().perform(&operator).await?;
                    branch
                        .transaction()
                        .assert(Transient(rule.conclusion().this()))
                        .assert(rule.clone())
                        .commit()
                        .publish()
                        .perform(&operator)
                        .await?;
                    branch.refresh(&operator).await?;

                    let mut commits = vec![Changes::new()];
                    commits[0].associate(
                        relation("cmd.number/issue"),
                        entity("cmd:0"),
                        Value::Entity(entity("issue:0")),
                        Cardinality::One,
                    );
                    for (the, is) in [(first, &one), (second, &other)] {
                        if apart {
                            commits.push(Changes::new());
                        }
                        commits.last_mut().expect("one was begun").associate(
                            relation(the),
                            entity("cmd:0"),
                            is.clone(),
                            Cardinality::One,
                        );
                    }
                    let mut sent = Vec::new();
                    for changes in commits {
                        let batch = branch
                            .transaction()
                            .assert(changes)
                            .commit()
                            .perform(&operator)
                            .await?;
                        for instruction in batch.induced().clone().into_instructions() {
                            if let Instruction::Assert(fact, _) = instruction {
                                sent.push(fact.is);
                            }
                        }
                        batch.publish().perform(&operator).await?;
                        branch.refresh(&operator).await?;
                    }
                    assert_eq!(
                        sent,
                        [Value::UnsignedInt(7)],
                        "{first} {one:?}, {second} {other:?}, apart {apart}: {rule:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A number read from a field of one type and written into one of another:
/// what is sent, by the commits its rows come in.
#[dialog_common::test]
async fn zz_sized() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let typed = |the: &str, kind: Option<&str>| match kind {
        Some(kind) => json!({ "the": the, "as": kind }),
        None => json!({ "the": the }),
    };
    let decimal = |text: &str| -> Value { Value::Decimal(text.parse().expect("a decimal")) };
    let values = [
        ("7f", Value::Float(7.0)),
        ("7i", Value::SignedInt(7)),
        ("300f", Value::Float(300.0)),
        ("-7f", Value::Float(-7.0)),
        ("7.5f", Value::Float(7.5)),
        ("7.5d", decimal("7.5")),
        ("7.125f", Value::Float(7.125)),
        ("7.125d", decimal("7.125")),
        ("0.1f", Value::Float(0.1)),
        ("0.1d", decimal("0.1")),
        ("2^24+1f", Value::Float(16777217.0)),
        ("2^24+1i", Value::SignedInt(16777217)),
        ("2^53+1", Value::UnsignedInt((1 << 53) + 1)),
    ];
    let kinds = [
        None,
        Some("decimal:2"),
        Some("decimal:"),
        Some("float:32"),
        Some("float:64"),
        Some("float:"),
        Some("natural:8"),
        Some("integer:16"),
        Some("integer:"),
        Some("number:"),
    ];
    let commits: [&[&[usize]]; 4] = [&[&[0, 1]], &[&[0], &[1]], &[&[1], &[0]], &[&[1, 0]]];
    for read in kinds {
        for head in kinds {
            let mut written = typed("issue/n", head);
            written["cardinality"] = json!("many");
            let rule: Result<InductiveRule, _> = serde_json::from_value(json!({
                "assert!": { "with": { "n": written } },
                "when": [{
                    "assert": { "with": { "n": typed("cmd.number/n", read) } },
                    "where": { "this": var("command"), "n": var("n") }
                }, {
                    "assert": { "with": { "issue": { "the": "cmd.number/issue", "as": "entity:" } } },
                    "where": { "this": var("command"), "issue": var("this") }
                }]
            }));
            let rule = match rule {
                Ok(rule) => rule,
                Err(error) => {
                    println!("ZZ {read:?} -> {head:?}: refused {error}");
                    continue;
                }
            };
            for (name, value) in &values {
                let mut found = Vec::new();
                for rows in commits {
                    let (operator, profile) = test_session_with_peer().await;
                    let repository = test_repo(&operator, &profile).await;
                    let branch = repository.branch("main").open().perform(&operator).await?;
                    let installed = branch
                        .transaction()
                        .assert(Transient(rule.conclusion().this()))
                        .assert(rule.clone())
                        .commit()
                        .publish()
                        .perform(&operator)
                        .await;
                    if let Err(error) = installed {
                        found.push(format!("install {error}"));
                        continue;
                    }
                    branch.refresh(&operator).await?;
                    let mut sent = Vec::new();
                    for held in rows {
                        let mut changes = Changes::new();
                        for row in *held {
                            let (the, is) = match row {
                                0 => ("cmd.number/n", value.clone()),
                                _ => ("cmd.number/issue", Value::Entity(entity("issue:0"))),
                            };
                            changes.associate(relation(the), entity("cmd:0"), is, Cardinality::One);
                        }
                        let batch = branch
                            .transaction()
                            .assert(changes)
                            .commit()
                            .perform(&operator)
                            .await?;
                        for instruction in batch.induced().clone().into_instructions() {
                            if let Instruction::Assert(fact, _) = instruction {
                                sent.push(format!("{:?}", fact.is));
                            }
                        }
                        batch.publish().perform(&operator).await?;
                        branch.refresh(&operator).await?;
                    }
                    found.push(sent.join("+"));
                }
                let alike = found.iter().all(|sent| *sent == found[0]);
                println!(
                    "ZZ {} {read:?} -> {head:?}: {name}: {}",
                    if alike { "same" } else { "DIFFER" },
                    if alike {
                        found[0].clone()
                    } else {
                        format!("{found:?}")
                    }
                );
            }
        }
    }
    Ok(())
}
