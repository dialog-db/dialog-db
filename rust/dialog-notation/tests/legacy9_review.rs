//! Review probes of round 9 of the legacy number slice: the perf
//! commits on a value-pinned scan's placement and on `Equality::holds`
//! decide what they decided before, and the three negative checks
//! restored by 9cd4a5c6 fail on a row holding what they forbid.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/any :the xyz.a/any :as any)
(concept :r/f2 :the xyz.r/f2 :as float)
(concept :one/f2 :the xyz.one/f2 :as float)
(concept :k/t :the xyz.k/t :as text)"#;

/// The subject of each row, `(x:1 :a/any 0.1)`'s `x:1`.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
                .split([' ', ']'])
                .next()
                .map(str::to_string)
        })
        .collect()
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// A notebook holding [`CLAIMS`] and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive, with `many` for
/// the relations of cardinality many.
async fn notebook(facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is: is.clone(),
            cardinality: Some(dialog_query::Cardinality::One),
        });
    }
    notebook
        .branch
        .transact(|mut transaction| {
            let statements = statements.clone();
            async move {
                for statement in statements {
                    transaction = transaction.assert(statement);
                }
                Ok::<_, dialog_repository::CommitError>(transaction)
            }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(notebook)
}

/// The subjects `read` answers, or what refused it.
async fn answer(notebook: &mut Notebook, read: &str) -> Result<BTreeSet<String>, String> {
    match notebook.submit(read).await {
        Ok((rows, said)) => match said.iter().find_map(|said| said.refusal.clone()) {
            Some(refused) => Err(format!("{refused:?}")),
            None => Ok(subjects(&rows)),
        },
        Err(error) => Err(format!("{error:#}")),
    }
}

/// d342eaa7c and 253e225f4. A `float` scan whose value the step before
/// binds, from a read of `any`, is pinned for a row binding a number and
/// not for a row binding text, and the two kinds of row come in either
/// order. Each row is read with its own pin: a number row joins the
/// `float` facts reading as it, whatever rows came before it, a text
/// row joins none. By another subject (the plain scan) and by the same
/// subject (the elected read of a cardinality-one relation).
#[dialog_common::test]
async fn it_reads_each_row_of_a_float_scan_with_its_own_pin() -> Result<()> {
    let mut wrong = Vec::new();
    // Rows of `:a/any`, text and numbers interleaved, in both orders of
    // the subjects; `y:` subjects hold the `float` facts.
    for (anys, expected) in [
        (
            vec![
                ("x:1", Value::String("a".into())),
                ("x:2", Value::Float(0.1)),
                ("x:3", Value::String("b".into())),
                ("x:4", Value::Float(0.5)),
            ],
            ["x:2", "x:4"],
        ),
        (
            vec![
                ("x:1", Value::Float(0.1)),
                ("x:2", Value::String("a".into())),
                ("x:3", Value::Float(0.5)),
                ("x:4", Value::String("b".into())),
            ],
            ["x:1", "x:3"],
        ),
    ] {
        let mut facts: Vec<(&str, &str, Value)> = anys
            .iter()
            .map(|(of, is)| ("xyz.a/any", *of, is.clone()))
            .collect();
        facts.push(("xyz.r/f2", "y:1", Value::Float(0.1)));
        facts.push(("xyz.r/f2", "y:2", Value::Float(0.5)));
        // By the same subject: each `x:` subject's own `float` fact.
        for (of, is) in &anys {
            let held = match is {
                Value::Float(number) => Value::Float(*number),
                _ => Value::Float(9.0),
            };
            facts.push(("xyz.one/f2", of, held));
        }
        let mut notebook = notebook(&facts).await?;
        for read in [
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?q :r/f2 ?v))",
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?p :one/f2 ?v))",
        ] {
            match answer(&mut notebook, read).await {
                Ok(found) if found == set(&expected) => {}
                other => wrong.push(format!(
                    "{anys:?}: {read}: expected {expected:?}, {other:?}"
                )),
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// d342eaa7c. `Equality::holds` of values that are not both numbers asks
/// `==` alone: text, an entity, a boolean and a list compare as before,
/// and a number never equals text that spells it.
#[dialog_common::test]
async fn it_compares_non_numbers_as_before() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/any", "x:1", Value::String("1".into())),
        ("xyz.a/any", "x:2", Value::UnsignedInt(1)),
        ("xyz.a/any", "x:3", Value::Boolean(true)),
        ("xyz.a/any", "x:4", Value::Entity("x:1".parse()?)),
        ("xyz.a/any", "x:5", Value::Float(1.0)),
    ])
    .await?;
    let mut wrong = Vec::new();
    for (read, expected) in [
        (
            r#"(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?v = "1"))"#,
            set(&["x:1"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?v = 1))",
            set(&["x:2", "x:5"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?v = true))",
            set(&["x:3"]),
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?v = x:1))",
            set(&["x:4"]),
        ),
        (
            r#"(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (unless (?v = "1")))"#,
            set(&["x:2", "x:3", "x:4", "x:5"]),
        ),
    ] {
        match answer(&mut notebook, read).await {
            Ok(found) if found == expected => {}
            other => wrong.push(format!("{read}: expected {expected:?}, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The field label of the earlier spelling, copied from
/// `answer_shapes.rs` (9cd4a5c6) to show it fails on what it forbids.
fn labelled(printed: &str) -> Option<String> {
    let mut word = String::new();
    let mut quoted = false;
    let mut escaped = false;
    for c in printed.chars().chain([' ']) {
        if quoted {
            match (escaped, c) {
                (true, _) => escaped = false,
                (false, '\\') => escaped = true,
                (false, '"') => quoted = false,
                _ => {}
            }
            continue;
        }
        match c {
            '"' => quoted = true,
            ' ' | '(' | ')' | '[' | ']' | '{' | '}' => {
                if word.len() > 1 && word.ends_with(':') && !word.starts_with(':') {
                    return Some(word);
                }
                word.clear();
            }
            c => word.push(c),
        }
    }
    None
}

/// 9cd4a5c6. Each of the three restored checks, as written there, fails
/// on a row holding what it forbids and passes on the agreed spelling:
/// the spelling check of `answer_shapes.rs`, the E1 cell check of
/// `notation.rs`, and the last-chip step of `view.rs`.
#[dialog_common::test]
fn it_shows_each_restored_check_failing_on_what_it_forbids() {
    // answer_shapes.rs: `!printed.contains("dialog.n.") && labelled(&printed).is_none()`.
    let agreed = |printed: &str| !printed.contains("dialog.n.") && labelled(printed).is_none();
    assert!(!agreed(r#"(xyz.t x:1 name: "A")"#));
    assert!(!agreed(r#"(xyz.t x:1 num: 7)"#));
    assert!(!agreed(r#"(x:1 :t/name "A" num: 7)"#));
    assert!(!agreed(r#"(dialog.n.report x:1 :t/name "A")"#));
    assert!(agreed(r#"(x:1 :t/name "A" :t/num 7)"#));
    assert!(agreed(r#"(x:1 :t/name "say name: A")"#));

    // notation.rs: some row is the E1 cell, a `:table/cell` row whose
    // subject is no table entity.
    let e1 = |after: &[&str]| {
        after.iter().any(|row| {
            row.contains(r#"{:at "E1" :content "Note""#)
                && row.contains(" :table/cell {")
                && !row.starts_with("(id:table/book/")
        })
    };
    assert!(!e1(&[
        r#"(id:table/book/s1!E1 :table/cell {:at "E1" :content "Note" :sheet id:table/book/sheet1})"#
    ]));
    assert!(!e1(&[
        r#"(concept.table {:of c:1 :cell {:at "E1" :content "Note" :sheet id:table/book/sheet1}})"#
    ]));
    assert!(e1(&[
        r#"(c:1 :table/cell {:at "E1" :content "Note" :sheet id:table/book/sheet1})"#
    ]));

    // view.rs: the step removing the last chip is found by the agreed
    // spelling of the change written, and a run where no step is found
    // fails on `emptied`.
    let found =
        |change: &str| change.contains(r#":task/tag* "home""#) && change.starts_with("(retract");
    assert!(found(r#"(retract (t:2 :task/tag* "home"))"#));
    assert!(!found(r#"(retract (task {:of t:2 :tag "home"}))"#));
}

/// H1 (d342eaa7c and 253e225f4). A `float` sum and its `unless` split
/// the rows exactly, whatever the order of rows of ordinary numbers and of
/// ones that are not: a great one or an infinity first, or between them.
#[dialog_common::test]
async fn it_splits_a_float_sum_exactly_whatever_rows_come_first() -> Result<()> {
    let tell = |a: f64, b: f64| a + b;
    let rows =
        |order: &[(&'static str, f64, f64, f64)]| -> Vec<(&'static str, &'static str, Value)> {
            let mut facts = Vec::new();
            for (of, a, b, r) in order {
                facts.push(("xyz.a/f2", *of, Value::Float(*a)));
                facts.push(("xyz.b/f2", *of, Value::Float(*b)));
                facts.push(("xyz.r/f2", *of, Value::Float(*r)));
            }
            facts
        };
    let mut wrong = Vec::new();
    for order in [
        vec![
            ("e:0", 1e300, 1.0, 1e300),
            ("e:1", 0.1, 0.2, tell(0.1, 0.2)),
            ("e:2", 0.1, 0.7, 0.1 + 0.7 + 0.25),
            ("e:3", 0.3, 0.6, tell(0.3, 0.6)),
        ],
        vec![
            ("e:0", 0.1, 0.2, tell(0.1, 0.2)),
            ("e:1", f64::INFINITY, 1.0, f64::INFINITY),
            ("e:2", 0.1, 0.7, 0.1 + 0.7 + 0.25),
            ("e:3", 0.3, 0.6, tell(0.3, 0.6)),
        ],
    ] {
        let facts = rows(&order);
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                "(concept :a/f2 :the xyz.a/f2 :as float) (concept :b/f2 :the xyz.b/f2 :as float)
                 (concept :r/f2 :the xyz.r/f2 :as float)",
            )
            .await?;
        let mut statements = Vec::new();
        for (the, of, is) in &facts {
            statements.push(dialog_query::AttributeStatement {
                the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                    the.to_string(),
                )?),
                of: of.parse::<dialog_query::Entity>()?,
                is: is.clone(),
                cardinality: Some(dialog_query::Cardinality::One),
            });
        }
        notebook
            .branch
            .transact(|mut transaction| {
                let statements = statements.clone();
                async move {
                    for statement in statements {
                        transaction = transaction.assert(statement);
                    }
                    Ok::<_, dialog_repository::CommitError>(transaction)
                }
            })
            .perform(&notebook.operator)
            .await?;
        notebook.branch.refresh(&notebook.operator).await?;
        let premises = "(?p :a/f2 ?x) (?p :b/f2 ?y) (?p :r/f2 ?r)";
        let all = answer(&mut notebook, &asking(premises)).await;
        for (holds, fails) in [(
            "({:of ?x :with ?y} math-sum ?r)",
            "(unless ({:of ?x :with ?y} math-sum ?r))",
        )] {
            let held = answer(&mut notebook, &asking(&format!("{premises} {holds}"))).await;
            let failed = answer(&mut notebook, &asking(&format!("{premises} {fails}"))).await;
            match (&all, &held, &failed) {
                (Ok(all), Ok(held), Ok(failed)) => {
                    let both: Vec<_> = held.intersection(failed).collect();
                    let neither: Vec<_> = all
                        .iter()
                        .filter(|s| !held.contains(*s) && !failed.contains(*s))
                        .collect();
                    let missing: Vec<_> = order
                        .iter()
                        .filter(|(_, a, b, r)| a.is_finite() && *r == tell(*a, *b))
                        .filter(|(of, ..)| !held.contains(*of))
                        .collect();
                    if !both.is_empty() || !neither.is_empty() || !missing.is_empty() {
                        wrong.push(format!(
                            "{order:?} {holds}: both {both:?}, neither {neither:?}, missing {missing:?}"
                        ));
                    }
                }
                other => wrong.push(format!("{order:?} {holds}: {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Every spelling of joining an undeclared relation holding `0.1` and `0.5`
/// with a `float` relation holding `0.1` and `0.5` — any first, float first,
/// same subject, and `?v = ?w` — answers both `0.1` and `0.5` in every
/// premise order, through `select` and through a concept.
#[dialog_common::test]
async fn it_answers_every_float_join_spelling_in_every_premise_order() -> Result<()> {
    let mut wrong = Vec::new();
    let facts = vec![
        ("xyz.a/any", "x:1", Value::String("a".into())),
        ("xyz.a/any", "x:2", Value::Float(0.1)),
        ("xyz.a/any", "x:3", Value::String("b".into())),
        ("xyz.a/any", "x:4", Value::Float(0.5)),
        ("xyz.r/f2", "y:1", Value::Float(0.1)),
        ("xyz.r/f2", "y:2", Value::Float(0.5)),
        ("xyz.one/f2", "x:1", Value::Float(9.0)),
        ("xyz.one/f2", "x:2", Value::Float(0.1)),
        ("xyz.one/f2", "x:3", Value::Float(9.0)),
        ("xyz.one/f2", "x:4", Value::Float(0.5)),
    ];

    // Through `select`: every premise order whose first premise is a fact.
    let mut nb = notebook(&facts).await?;
    for (read, expected) in [
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?q :r/f2 ?v))",
            ["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?v])) (?q :r/f2 ?v) (?p :a/any ?v))",
            ["y:1", "y:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?p :one/f2 ?v))",
            ["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :one/f2 ?v) (?p :a/any ?v))",
            ["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?q :r/f2 ?w) (?v = ?w))",
            ["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?v = ?w) (?q :r/f2 ?w))",
            ["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/any ?v) (?q :r/f2 ?w) (?w = ?v))",
            ["x:2", "x:4"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?w])) (?q :r/f2 ?w) (?p :a/any ?v) (?v = ?w))",
            ["y:1", "y:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?w])) (?q :r/f2 ?w) (?v = ?w) (?p :a/any ?v))",
            ["y:1", "y:2"],
        ),
        (
            "(query (deduce (my:row :my/row* [?q ?w])) (?q :r/f2 ?w) (?p :a/any ?v) (?w = ?v))",
            ["y:1", "y:2"],
        ),
    ] {
        match answer(&mut nb, read).await {
            Ok(found) if found == set(&expected) => {}
            other => wrong.push(format!("select {read}: expected {expected:?}, {other:?}")),
        }
    }

    // Through a concept: every premise order, including `(?v = ?w)` first.
    let bodies = [
        "(?p :a/any ?v) (?q :r/f2 ?v)",
        "(?q :r/f2 ?v) (?p :a/any ?v)",
        "(?p :a/any ?v) (?p :one/f2 ?v)",
        "(?p :one/f2 ?v) (?p :a/any ?v)",
        "(?p :a/any ?v) (?q :r/f2 ?w) (?v = ?w)",
        "(?p :a/any ?v) (?v = ?w) (?q :r/f2 ?w)",
        "(?q :r/f2 ?w) (?p :a/any ?v) (?v = ?w)",
        "(?q :r/f2 ?w) (?v = ?w) (?p :a/any ?v)",
        "(?v = ?w) (?p :a/any ?v) (?q :r/f2 ?w)",
        "(?v = ?w) (?q :r/f2 ?w) (?p :a/any ?v)",
        "(?p :a/any ?v) (?q :r/f2 ?w) (?w = ?v)",
        "(?q :r/f2 ?w) (?p :a/any ?v) (?w = ?v)",
        "(?w = ?v) (?q :r/f2 ?w) (?p :a/any ?v)",
    ];
    for (index, body) in bodies.iter().enumerate() {
        let mut nb = notebook(&facts).await?;
        let def = format!(
            "(concept :hit{index}/v :the xyz.hit{index}/v :as any)
             (rule (deduce (?p :hit{index}/v ?v)) {body})
             (concept :c/hit{index} :the demo.c/hit{index} :as {{:v float}})
             (rule (deduce (?p :c/hit{index} {{:v ?v}})) {body})"
        );
        let (_, said) = nb.submit(&def).await?;
        if let Some(refused) = said.iter().find_map(|said| said.refusal.clone()) {
            wrong.push(format!("concept {body}: refused {refused:?}"));
            continue;
        }
        for (kind, read) in [
            ("deduce", format!("(?p :hit{index}/v ?v)")),
            ("concept", format!("(?p :c/hit{index} {{:v ?v}})")),
        ] {
            match answer(&mut nb, &read).await {
                Ok(found) if found == set(&["x:2", "x:4"]) => {}
                other => wrong.push(format!(
                    "{kind} {body}: expected [\"x:2\", \"x:4\"], {other:?}"
                )),
            }
        }
    }

    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
