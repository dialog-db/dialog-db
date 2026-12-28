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
use serde_json::{Value as Json, json};
use std::slice::from_ref;

fn entity(name: &str) -> Entity {
    name.parse().expect("a test entity parses")
}

fn relation(the: &str) -> Relation {
    the.parse().expect("a test attribute parses")
}

/// The number types a field is read as.
const KINDS: [&str; 6] = [
    "integer:",
    "natural:",
    "float:",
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
            .iter()
            .filter_map(Instruction::asserted)
            .map(|fact| fact.is.clone())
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

/// The commits a command comes in, by which of its three rows each holds: the
/// number, a text beside it and the issue.
const COMMITS: [&[&[usize]]; 5] = [
    &[&[0, 1, 2]],
    &[&[1, 2], &[0]],
    &[&[0, 2], &[1]],
    &[&[0, 1], &[2]],
    &[&[0], &[1], &[2]],
];

/// The premises that read each of the three rows of a command, the number as
/// `kind`.
fn rows(kind: Option<&str>) -> Vec<Json> {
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
    vec![
        read("n", "cmd.number/n", "n", kind),
        read("w", "cmd.number/w", "w", Some("text:")),
        read("issue", "cmd.number/issue", "this", Some("entity:")),
    ]
}

/// The rule of `when` that writes the number as `head`.
fn sending(head: Option<&str>, when: Vec<Json>) -> Result<InductiveRule> {
    let mut written = json!({ "the": "issue/n", "cardinality": "many" });
    if let Some(head) = head {
        written["as"] = json!(head);
    }
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "n": written } },
        "when": when
    }))?)
}

/// What `rule` sends of a command of one issue for each of `numbers`, their
/// rows in the commits `commits` says.
async fn sent(rule: &InductiveRule, commits: &[&[usize]], numbers: &[Value]) -> Result<Vec<Value>> {
    sent_beside(rule, commits, numbers, Value::String("w".into())).await
}

/// [`sent`], where each command holds `beside` in the second of its rows.
async fn sent_beside(
    rule: &InductiveRule,
    commits: &[&[usize]],
    numbers: &[Value],
    beside: Value,
) -> Result<Vec<Value>> {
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
        for (at, number) in numbers.iter().enumerate() {
            let held = [
                ("cmd.number/n", number.clone()),
                ("cmd.number/w", beside.clone()),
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
            if let Some(fact) = instruction.asserted() {
                sent.push(fact.is.clone());
            }
        }
        batch.publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
    }
    Ok(sent)
}

/// A number read from a field of any type into another is sent in one type
/// whether its row is in the commit that fires the rule or was there
/// before, however it was written, and once where two commands of one issue
/// hold it written in two ways.
#[dialog_common::test]
async fn it_sends_an_untyped_number_alike_whichever_commit_it_came_in() -> Result<()> {
    // A bound on the number says no type of it.
    let of = json!({ "?": { "name": "n" } });
    let bound = json!({ "assert": ">", "where": { "of": of, "with": 3 } });
    let bodies = [rows(None), [rows(None), vec![bound]].concat()];
    let turns = bodies.into_iter().flat_map(|body| {
        (0..body.len()).map(move |turn| {
            let mut body = body.clone();
            body.rotate_left(turn);
            body
        })
    });
    for body in turns {
        let rule = sending(None, body)?;
        for commits in COMMITS {
            for numbers in [
                vec![Value::Float(7.0)],
                vec![Value::SignedInt(7)],
                vec![Value::Float(7.0), Value::UnsignedInt(7)],
            ] {
                assert_eq!(
                    sent(&rule, commits, &numbers).await?,
                    [Value::UnsignedInt(7)],
                    "{numbers:?} in the commits {commits:?}: {rule:?}"
                );
            }
        }
    }
    Ok(())
}

/// A number the written field's type does not have is sent in the narrowest
/// type that has it, whichever commit its row came in, and one it has in the
/// field's own. A deduction of that head concludes what the type reads it as,
/// or nothing (`concept_number_tests`): a conclusion left out is only not
/// seen, a command left out is lost.
#[dialog_common::test]
async fn it_sends_a_number_a_sized_field_does_not_have_alike() -> Result<()> {
    for (head, number, expected) in [
        ("natural:8", 300.0, Value::UnsignedInt(300)),
        ("natural:8", 7.0, Value::UnsignedInt(7)),
        ("integer:16", 40_000.0, Value::UnsignedInt(40_000)),
        ("integer:16", -40_000.0, Value::SignedInt(-40_000)),
        ("integer:16", 7.0, Value::SignedInt(7)),
        ("decimal:2", 7.125, Value::Float(7.125)),
    ] {
        let rule = sending(Some(head), rows(Some("number:")))?;
        for commits in COMMITS {
            for number in [Value::Float(number), expected.clone()] {
                assert_eq!(
                    sent(&rule, commits, from_ref(&number)).await?,
                    from_ref(&expected),
                    "{number:?} into {head} in the commits {commits:?}"
                );
            }
        }
    }
    Ok(())
}

/// An effect that reads a `number:` and writes a whole one sends no fraction,
/// whichever commit its row came in. A deduction of that head concludes what
/// the type reads it as.
#[dialog_common::test]
async fn it_sends_no_fraction_read_as_a_number_into_a_whole_one() -> Result<()> {
    for (head, whole) in [
        ("natural:", Value::UnsignedInt(7)),
        ("integer:", Value::SignedInt(7)),
    ] {
        let rule = sending(Some(head), rows(Some("number:")))?;
        for commits in COMMITS {
            for (number, expected) in [(7.5, None), (7.0, Some(&whole))] {
                let sent = sent(&rule, commits, &[Value::Float(number)]).await?;
                assert_eq!(
                    sent.iter().collect::<Vec<_>>(),
                    expected.into_iter().collect::<Vec<_>>(),
                    "{number} into {head} in the commits {commits:?}"
                );
            }
        }
    }
    Ok(())
}

/// A number read from a field of any type into one whose type reads it as
/// another number is written as that number, once, whichever commit its row
/// came in: the store holds the number as it was written, and a row that wakes
/// the rule is read as one the store holds.
#[dialog_common::test]
async fn it_writes_a_number_as_the_written_type_reads_it_whichever_commit_it_came_in() -> Result<()>
{
    for (head, number, expected) in [
        ("integer:", Value::Float(7.5), Value::SignedInt(7)),
        ("integer:", Value::Float(-7.5), Value::SignedInt(-8)),
        ("natural:", Value::Float(0.1), Value::UnsignedInt(0)),
        ("natural:8", Value::Float(7.125), Value::UnsignedInt(7)),
        ("integer:16", Value::Float(7.125), Value::SignedInt(7)),
        (
            "float:",
            Value::UnsignedInt((1 << 53) + 1),
            Value::Float((1u64 << 53) as f64),
        ),
    ] {
        for turn in 0..3 {
            let mut body = rows(None);
            body.rotate_left(turn);
            let rule = sending(Some(head), body)?;
            for commits in COMMITS {
                assert_eq!(
                    sent(&rule, commits, from_ref(&number)).await?,
                    from_ref(&expected),
                    "{number:?} into {head} in the commits {commits:?}, turned {turn}"
                );
                // Two commands of one issue, whose numbers are one to the
                // written type, send it once.
                if number == Value::Float(7.5) {
                    let both = [number.clone(), Value::Float(7.25)];
                    assert_eq!(
                        sent(&rule, commits, &both).await?,
                        from_ref(&expected),
                        "{both:?} into {head} in the commits {commits:?}, turned {turn}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// `-0.0` and `0.0` are one number: two commands of one issue that hold them
/// send it once, whichever commit their rows came in.
#[dialog_common::test]
async fn it_sends_the_two_zeros_of_a_float_as_one() -> Result<()> {
    let zeros = [Value::Float(-0.0), Value::Float(0.0), Value::UnsignedInt(0)];
    for kind in [None, Some("float:"), Some("number:")] {
        let rule = sending(Some("float:"), rows(kind))?;
        for commits in COMMITS {
            for one in &zeros {
                for other in &zeros {
                    let both = [one.clone(), other.clone()];
                    let sent = sent(&rule, commits, &both).await?;
                    let said = format!("{both:?} read as {kind:?} in the commits {commits:?}");
                    assert_eq!(sent, [Value::Float(0.0)], "{said}");
                    let Value::Float(zero) = sent[0] else {
                        unreachable!("it is the float zero");
                    };
                    assert!(zero.is_sign_positive(), "{said}");
                }
            }
        }
    }
    Ok(())
}

/// Two numbers one command holds in two fields of any type, which the written
/// type reads as one, meet in it, whichever commit each came in. Numbers it
/// reads as two do not.
#[dialog_common::test]
async fn it_meets_two_numbers_the_written_type_reads_as_one_whichever_commit_they_came_in()
-> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut body = rows(None);
    body[1] = json!({
        "assert": { "with": { "m": { "the": "cmd.number/w" } } },
        "where": { "this": var("command"), "m": var("n") }
    });
    for turn in 0..3 {
        body.rotate_left(turn.min(1));
        let rule = sending(Some("integer:"), body.clone())?;
        for (one, other, expected) in [
            (7.5, 7.25, vec![Value::SignedInt(7)]),
            (7.5, 7.0, vec![Value::SignedInt(7)]),
            (7.5, 8.0, vec![]),
        ] {
            for (n, w) in [(one, other), (other, one)] {
                for commits in COMMITS {
                    assert_eq!(
                        sent_beside(&rule, commits, &[Value::Float(n)], Value::Float(w)).await?,
                        expected,
                        "{n} and {w} in the commits {commits:?}, turned {turn}"
                    );
                }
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
                            if let Some(fact) = instruction.asserted() {
                                sent.push(fact.is.clone());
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

/// Two reads of one number that is written into a sized field are read
/// within the range of its type and compared by value: the rule writes the
/// number as that type reads it, or nothing past its range, whichever commit
/// each row came in.
#[dialog_common::test]
async fn it_writes_a_number_two_reads_agree_on_into_a_sized_field_whichever_commit_it_came_in()
-> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let some = |number: u128| Some(Value::UnsignedInt(number));
    for kind in [None, Some("number:"), Some("float:")] {
        let mut body = rows(kind);
        let mut with = json!({ "m": { "the": "cmd.number/w" } });
        if let Some(kind) = kind {
            with["m"]["as"] = json!(kind);
        }
        body[1] = json!({
            "assert": { "with": with },
            "where": { "this": var("command"), "m": var("n") }
        });
        for turn in 0..3 {
            let mut body = body.clone();
            body.rotate_left(turn);
            let rule = sending(Some("natural:8"), body)?;
            for (one, other, expected) in [
                (3.5, 3.5, some(3)),
                (3.5, 3.25, None),
                (255.9, 255.9, some(255)),
                (256.0, 256.0, None),
                (-0.5, -0.5, None),
                (-0.0, 0.0, some(0)),
            ] {
                for commits in COMMITS {
                    let number = [Value::Float(one)];
                    assert_eq!(
                        sent_beside(&rule, commits, &number, Value::Float(other)).await?,
                        expected.clone().into_iter().collect::<Vec<_>>(),
                        "{one} and {other} read as {kind:?} in the commits {commits:?}, turned {turn}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// An effect whose head is a whole number and that computes it of two numbers
/// of any type sends what the head reads their sum as, sized or not, and cuts
/// no fraction off before (#1992, #2297). The same whichever commit the rows
/// came in and wherever the premises begin.
#[dialog_common::test]
async fn it_sends_no_sum_of_numbers_cut_to_the_type_it_writes() -> Result<()> {
    let typed = |name: &str| json!({ "?": { "name": name } });
    for (head, first, second, expected) in [
        ("natural:", 1.5, 0.5, Some(Value::UnsignedInt(2))),
        ("natural:8", 1.5, 0.5, Some(Value::UnsignedInt(2))),
        ("integer:", 1.5, 0.5, Some(Value::SignedInt(2))),
        ("natural:", 1.5, 2.0, Some(Value::UnsignedInt(3))),
        ("natural:8", 1.5, 2.0, Some(Value::UnsignedInt(3))),
        ("natural:", -1.5, 0.5, None),
        ("natural:", 1.0, 1.0, Some(Value::UnsignedInt(2))),
        ("integer:", 1.0, 1.0, Some(Value::SignedInt(2))),
        ("natural:8", 1.0, 1.0, Some(Value::UnsignedInt(2))),
        // More than the head holds is not sent, as before.
        ("natural:8", 299.0, 1.0, None),
    ] {
        for turn in 0..4 {
            let mut body = vec![
                json!({
                    "assert": { "with": { "n": { "the": "cmd.number/n" } } },
                    "where": { "this": typed("command"), "n": typed("a") }
                }),
                json!({
                    "assert": { "with": { "w": { "the": "cmd.number/w" } } },
                    "where": { "this": typed("command"), "w": typed("b") }
                }),
                rows(None).remove(2),
                json!({
                    "assert": "math/sum",
                    "where": { "of": typed("a"), "with": typed("b"), "is": typed("n") }
                }),
            ];
            body.rotate_left(turn);
            let rule = sending(Some(head), body)?;
            for commits in COMMITS {
                let sent =
                    sent_beside(&rule, commits, &[Value::Float(first)], Value::Float(second))
                        .await?;
                assert_eq!(
                    sent.iter().collect::<Vec<_>>(),
                    expected.iter().collect::<Vec<_>>(),
                    "{first} + {second} into {head} in the commits {commits:?}, turned {turn}"
                );
            }
        }
    }
    Ok(())
}
