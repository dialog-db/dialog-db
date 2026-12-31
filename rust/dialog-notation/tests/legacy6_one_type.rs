//! Arithmetic of one number type (the maintainer, 2026-12-16, "Approve
//! narrowing"): a formula by name or infix is accepted only where every
//! operand and its result are read as one of natural, integer, float or a
//! sized natural or integer, or are numbers written out that fit it, and
//! then answers
//! exactly, where it must hold and under `unless` alike, row by row.
//! Every other mix, `any` included, is refused at the check as
//! `Error::Unsupported`, nothing written. A select's `_` (#1049), a
//! concept's field read as two number types tied to a number, and the
//! refusal of a quotient through `!=`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::Value;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/f :the xyz.a/f :as float)
(concept :a/f2 :the xyz.a/f2 :as float)
(concept :a/any :the xyz.a/any :as any)
(concept :a/n8 :the xyz.a/n8 :as natural8)
(concept :b/f2 :the xyz.b/f2 :as float)
(concept :r/n :the xyz.r/n :as natural)
(concept :r/i :the xyz.r/i :as integer)
(concept :r/f :the xyz.r/f :as float)
(concept :r/f2 :the xyz.r/f2 :as float)
(concept :r/any :the xyz.r/any :as any)
(concept :dst/any :the xyz.dst/any :as any)"#;

/// The refusals of `document` checked after [`CLAIMS`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    let landed = check(&analyzer, CLAIMS);
    assert!(landed.refusals().next().is_none());
    analyzer.applied(&landed);
    check(&analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// The subjects of `rows`, each once.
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

/// A notebook holding [`CLAIMS`] and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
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

/// The subjects `read` answers, none refused.
async fn answered(notebook: &mut Notebook, read: &str) -> Result<BTreeSet<String>> {
    let (rows, said) = notebook.submit(read).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{read}: {said:?}"
    );
    Ok(subjects(&rows))
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// A `float` sum compared with a `float` read answers each row by its
/// own operands, where it must hold and under `unless`: `3 + 2` is the
/// stored `5`, `-3 + 2` is not, though another row's sum is `5`, and
/// `0.5 + 2` is the stored `2.5`. A scan of a value a formula bound
/// through a sized float was checked against the first row's value.
#[dialog_common::test]
async fn it_compares_a_float_sum_with_each_rows_own_read() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f2", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/f2", "x:1", Value::UnsignedInt(5)),
        ("xyz.a/f2", "x:2", Value::SignedInt(-3)),
        ("xyz.r/f2", "x:2", Value::UnsignedInt(5)),
        ("xyz.a/f2", "x:3", Value::UnsignedInt(10)),
        ("xyz.r/f2", "x:3", Value::UnsignedInt(7)),
        ("xyz.a/f2", "x:4", Value::Float(0.5)),
        ("xyz.r/f2", "x:4", Value::Float(2.5)),
    ])
    .await?;
    let premises = "(?p :a/f2 ?x) (?p :r/f2 ?r)";
    for formula in [
        "({:of ?x :with 2} math-sum ?r)",
        "({:of ?x :with 2} math-sum ?r)",
        "({:of ?x :with 2.0} math-sum ?r)",
    ] {
        let held = answered(&mut notebook, &asking(&format!("{premises} {formula}"))).await?;
        assert_eq!(held, set(&["x:1", "x:4"]), "{formula}");
        let negated = answered(
            &mut notebook,
            &asking(&format!("{premises} (unless {formula})")),
        )
        .await?;
        assert_eq!(negated, set(&["x:2", "x:3"]), "unless {formula}");
    }
    Ok(())
}

/// A `float` sum is compared with a `float` read alike whether it must
/// hold or must not: `0.1 + 0.5` is the `float` `0.6`, so the sum holds and
/// its `unless` does not.
#[dialog_common::test]
async fn it_compares_a_float_sum_alike_under_unless() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f2", "x:1", Value::Float(0.1)),
        ("xyz.b/f2", "x:1", Value::Float(0.5)),
        ("xyz.r/f2", "x:1", Value::Float(0.6)),
        ("xyz.a/f2", "x:2", Value::Float(0.1)),
        ("xyz.b/f2", "x:2", Value::Float(0.5)),
        ("xyz.r/f2", "x:2", Value::Float(0.7)),
    ])
    .await?;
    let premises = "(?p :a/f2 ?x) (?p :b/f2 ?y) (?p :r/f2 ?r)";
    for (held, negated) in [
        (
            "({:of ?x :with ?y} math-sum ?r)",
            "(unless ({:of ?x :with ?y} math-sum ?r))",
        ),
        (
            "({:of ?x :with ?y} math-sum ?r)",
            "(unless ({:of ?x :with ?y} math-sum ?r))",
        ),
        (
            "({:of ?x :with ?y} math-sum ?r)",
            "(unless ({:of ?x :with ?y} math-sum ?r))",
        ),
    ] {
        let found = answered(&mut notebook, &asking(&format!("{premises} {held}"))).await?;
        assert_eq!(found, set(&["x:1"]), "{held}");
        let found = answered(&mut notebook, &asking(&format!("{premises} {negated}"))).await?;
        assert_eq!(found, set(&["x:2"]), "{negated}");
    }
    Ok(())
}

/// Every mix of number types in arithmetic, written by name, infix,
/// nested, under `unless` and in `!=`, is refused at the check as
/// `Error::Unsupported`: two number types, two sizes of one, `any`
/// (`type_hole.rs` has it beside a read of a type), a quotient (a float)
/// into a natural, a difference of naturals (an integer) into a natural,
/// a floor (an integer) into a float, and a number written out that the
/// type does not hold, `300` past `natural8`'s range.
#[dialog_common::test]
async fn it_refuses_every_mix_of_number_types_at_the_check() -> Result<()> {
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/n ?x) (?p :r/f2 ?r) ({:of ?x :with 2} math-sum ?r)",
        "(?p :a/n ?x) (?p :r/f2 ?r) ({:of ?x :with 2} math-sum ?r)",
        "(?p :a/n ?x) (?p :r/f2 ?r) ({:of ?x :with 0} math-sum ?_n) ({:of ?_n :with 2} math-sum ?r)",
        "(?p :a/n ?x) (?p :r/f2 ?r) (unless ({:of ?x :with 2} math-sum ?r))",
        "(?p :a/n ?x) (?p :r/f2 ?r) (unless ({:of ?x :with 2} math-sum ?r))",
        "(?p :a/n ?x) (?p :a/f2 ?y) ({:of ?x :by ?y} math-quotient ?r)",
        "(?p :a/n ?x) (?p :a/n8 ?y) ({:of ?x :with ?y} math-sum ?r)",
        "(?p :a/any ?x) (?p :r/any ?r) ({:of ?x :times 2} math-product ?r)",
        "(?p :a/n ?x) (?p :r/n ?r) ({:of ?x :by 2} math-quotient ?r)",
        "(?p :a/n ?x) (?p :r/n ?r) ({:of ?x :subtract 1} math-difference ?r)",
        "(?p :a/f ?x) (?p :r/f ?r) ({:of ?x} math-floor ?r)",
        "(?p :a/n8 ?x) ({:of ?x :with 300} math-sum ?r)",
        "(?p :a/n8 ?x) (?p :r/n ?r) ({:of ?x :with ?x} math-sum ?s) ({:of ?s :with 1} math-sum ?r)",
    ] {
        let document = format!("(rule (deduce (?p :dst/any ?p)) {body})");
        let refused = refusals(&document);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{document}: {refused:?}"));
        }
        let select = asking(&body);
        let refused = refusals(&select);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{select}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    // Nothing is installed by a rule so refused.
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(3)),
        ("xyz.r/f2", "x:1", Value::UnsignedInt(5)),
    ])
    .await?;
    let submitted = notebook
        .submit(
            "(rule (deduce (?p :dst/any ?r)) (?p :a/n ?x) (?p :r/f2 ?r) ({:of ?x :with 2} math-sum ?r))",
        )
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .err()
                .and_then(|error| error.downcast_ref::<Error>()),
            Some(Error::Unsupported(_))
        ),
        "{:?}",
        submitted.map(|(rows, _)| rows)
    );
    assert!(
        answered(&mut notebook, "(select (?p :dst/any ?v))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// What one number type, or numbers written out that fit it, makes is
/// accepted and runs: a natural sum, an integer difference of naturals
/// compared with a number written out, below zero or not,
/// a quotient of naturals into a float, a floor of a float into an
/// integer, a `float` product, and arithmetic of what arithmetic made.
#[dialog_common::test]
async fn it_runs_arithmetic_of_one_number_type() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", Value::UnsignedInt(7)),
        ("xyz.a/f", "x:1", Value::Float(7.5)),
        ("xyz.a/f2", "x:1", Value::Float(1.5)),
        ("xyz.r/n", "x:1", Value::UnsignedInt(9)),
        ("xyz.r/i", "x:1", Value::SignedInt(7)),
        ("xyz.r/f", "x:1", Value::Float(3.5)),
        ("xyz.r/f2", "x:1", Value::Float(3.0)),
    ])
    .await?;
    for body in [
        "(?p :a/n ?x) (?p :r/n ?r) ({:of ?x :with 2} math-sum ?r)",
        "(?p :a/n ?x) (?p :r/n ?r) ({:of ?x :with 1} math-sum ?_n) ({:of ?_n :with 1} math-sum ?r)",
        "(?p :a/n ?x) ({:of 5 :subtract ?x} math-difference -2)",
        "(?p :a/n ?x) ({:of ?x :subtract 5} math-difference 2)",
        "(?p :a/n ?x) ({:of 5 :subtract ?x} math-difference ?d) (?d = -2)",
        "(?p :a/n ?x) (?p :r/f ?r) ({:of ?x :by 2} math-quotient ?r)",
        "(?p :a/f ?x) (?p :r/i ?r) ({:of ?x} math-floor ?r)",
        "(?p :a/f2 ?x) (?p :r/f2 ?r) ({:of ?x :times 2} math-product ?r)",
        "(?p :a/n ?x) ({:of ?x :with 1} math-sum ?s) ({:of ?s :with 1} math-sum 9)",
    ] {
        let read = asking(&body);
        assert!(refusals(&read).is_empty(), "{read}: {:?}", refusals(&read));
        assert_eq!(
            answered(&mut notebook, &read).await?,
            set(&["x:1"]),
            "{read}"
        );
    }
    Ok(())
}

/// A select of a fact with `_` as its value, `(select (?p :a/f2 _))`,
/// answers every subject that has one, and names no relation of the
/// notation's own (#1049).
#[dialog_common::test]
async fn it_selects_a_fact_with_a_blank_value() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/f2", "x:1", Value::Float(-0.0)),
        ("xyz.a/f2", "x:2", Value::Float(0.5)),
    ])
    .await?;
    assert_eq!(
        answered(&mut notebook, "(select (?p :a/f2 _))").await?,
        set(&["x:1", "x:2"])
    );
    assert_eq!(
        answered(
            &mut notebook,
            "(select [?p] (?p :a/f2 _) (unless (?p :a/f2 0)))"
        )
        .await?,
        set(&["x:2"])
    );
    Ok(())
}

/// A number tied to a concept's field, written in the field or tied to it
/// by `=`, is compared as it is written, whatever number types the concept's
/// body reads the field as and in whatever order: what a definition reads
/// types no reader. `0.1` meets the `0.1` kept and not the one a single
/// float holds, whether the reader or the concept's claim says `float` or
/// neither does.
#[dialog_common::test]
async fn it_compares_a_number_tied_to_a_field_as_written() -> Result<()> {
    let facts = [
        ("xyz.a/f", "x:1", Value::Float(0.5)),
        ("xyz.a/f2", "x:1", Value::Float(0.5)),
        ("xyz.a/any", "x:1", Value::Float(0.5)),
        ("xyz.a/f", "x:2", Value::Float(0.1)),
        ("xyz.a/f2", "x:2", Value::Float(0.1)),
        ("xyz.a/any", "x:2", Value::Float(0.1)),
        ("xyz.a/f", "x:3", Value::Float(f64::from(0.1_f32))),
        ("xyz.a/f2", "x:3", Value::Float(f64::from(0.1_f32))),
        ("xyz.a/any", "x:3", Value::Float(f64::from(0.1_f32))),
    ];
    for body in [
        "(?p :a/f ?x) (?p :a/f2 ?x)",
        "(?p :a/f2 ?x) (?p :a/f ?x)",
        "(?p :a/any ?x) (?p :a/f2 ?x)",
        "(?p :a/f2 ?x) (?p :a/any ?x)",
        "(?p :a/f2 ?x)",
    ] {
        for claim in ["", "(concept :c/k :the xyz.c/k :as {:x float})"] {
            // Without a claim the concept is named in full.
            let named = |text: &str| match claim.is_empty() {
                true => text.to_string(),
                false => text.replace(":app.c/k", ":c/k"),
            };
            let mut notebook = notebook(&facts).await?;
            let concept = named(&format!(
                "{claim} (rule (deduce (?p :app.c/k {{:x ?x}})) {body})"
            ));
            answered(&mut notebook, &concept).await?;
            for (read, subjects) in [
                ("(select (?p :app.c/k {:x 0.5}))", &["x:1"][..]),
                (
                    "(select [?p ?x] (?p :app.c/k {:x ?x}) (?x = 0.5))",
                    &["x:1"],
                ),
                ("(select (?p :app.c/k {:x 0.1}))", &["x:2"]),
                (
                    "(select [?p ?x] (?p :app.c/k {:x ?x}) (?x = 0.1))",
                    &["x:2"],
                ),
                (
                    "(select [?p ?x] (?p :app.c/k {:x (float ?x)}) (?x = 0.1))",
                    &["x:2"],
                ),
            ] {
                assert_eq!(
                    answered(&mut notebook, &named(read)).await?,
                    set(subjects),
                    "{concept} {read}"
                );
            }
        }
    }
    Ok(())
}

/// What a rule concludes or writes into a field of a sized integer type
/// is read through that type: of each type, `natural8` to `natural64` and
/// `integer8` to `integer64`, the largest value plus one concludes
/// nothing and writes nothing, and of the integers the least minus one
/// neither, while a value in range is concluded and written as it is. A
/// read of the relation as `any` sees no value past the range, neither
/// the number past it nor one it would wrap or saturate to.
#[dialog_common::test]
async fn it_concludes_and_writes_nothing_past_each_sized_integer_range() -> Result<()> {
    let mut wrong = Vec::new();
    for (word, least, most) in [
        ("natural8", 0i128, i128::from(u8::MAX)),
        ("natural16", 0, i128::from(u16::MAX)),
        ("natural32", 0, i128::from(u32::MAX)),
        ("natural64", 0, i128::from(u64::MAX)),
        ("integer8", i128::from(i8::MIN), i128::from(i8::MAX)),
        ("integer16", i128::from(i16::MIN), i128::from(i16::MAX)),
        ("integer32", i128::from(i32::MIN), i128::from(i32::MAX)),
        ("integer64", i128::from(i64::MIN), i128::from(i64::MAX)),
    ] {
        let value = |number: i128| match word.starts_with("natural") {
            true => Value::UnsignedInt(u128::try_from(number).unwrap_or_default()),
            false => Value::SignedInt(number),
        };
        let mut notebook = Notebook::open().await?;
        let claims = format!(
            "(concept :s/v :the xyz.s/v :as {word})
             (concept :up/v :the xyz.up/v :as {word})
             (concept :up/any :the xyz.up/v :as any)
             (concept :down/v :the xyz.down/v :as {word})
             (concept :down/any :the xyz.down/v :as any)
             (concept :wrote/v :the xyz.wrote/v :as {word})
             (concept :wrote/any :the xyz.wrote/v :as any)"
        );
        let (_, said) = notebook.submit(&claims).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let facts = [
            ("x:1", value(most)),
            ("x:2", value(1)),
            ("x:3", value(least)),
        ];
        let mut statements = Vec::new();
        for (of, is) in &facts {
            statements.push(dialog_query::AttributeStatement {
                the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                    "xyz.s/v".to_string(),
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
        let integer = word.starts_with("integer");
        let mut rules = vec![
            (
                "(rule (deduce (?p :up/v ?r)) (?p :s/v ?x) ({:of ?x :with 1} math-sum ?r))"
                    .to_string(),
                "(select (?p :up/any ?v))",
                // `most + 1` is past the range; `1 + 1` and `least + 1`
                // are in it.
                vec![("x:2", 2), ("x:3", least + 1)],
            ),
            (
                "(induce {:when   #{(?p :s/v ?x)
                                    ({:of ?x :with 1} math-sum ?r)
                                    (unless (?p :wrote/v _))}
                          :assert #{(?p :wrote/v ?r)}})"
                    .to_string(),
                "(select (?p :wrote/any ?v))",
                vec![("x:2", 2), ("x:3", least + 1)],
            ),
        ];
        if integer {
            rules.push((
                "(rule (deduce (?p :down/v ?r)) (?p :s/v ?x) ({:of ?x :subtract 1} math-difference ?r))"
                    .to_string(),
                "(select (?p :down/any ?v))",
                // `least - 1` is past the range.
                vec![("x:1", most - 1), ("x:2", 0)],
            ));
        }
        for (rule, read, expected) in rules {
            let refused = notebook.submit(&rule).await;
            if let Err(error) = &refused {
                wrong.push(format!("{word}: {rule}: {error:#}"));
                continue;
            }
            let (rows, _) = notebook.submit(read).await?;
            let claim = read
                .split_whitespace()
                .nth(2)
                .unwrap_or_default()
                .trim_start_matches(':');
            let mut expected: Vec<String> = expected
                .iter()
                .map(|(of, is)| format!("({of} :{claim} {is})"))
                .collect();
            expected.sort();
            if rows != expected {
                wrong.push(format!(
                    "{word}: {rule}: {read}: {rows:?}, expected {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Arithmetic of a variable a positive `=` ties to a read of another
/// number type is refused at the check, as arithmetic of a variable read
/// as both is: directly, `(?a = ?b)`, and along a chain, `(?a = ?b) (?b =
/// ?c)`, each read through a different lens. Before, a tied form was
/// accepted, and its answer depended on which read the planner ran
/// first.
#[dialog_common::test]
fn it_refuses_arithmetic_of_a_variable_tied_to_another_number_type() {
    for read in [
        "(select [?p ?x] (?p :a/f ?x) (?p :r/f ?a) (?p :r/i ?a) ({:of ?x :with 1} math-sum ?a))",
        "(select [?p ?x] (?p :a/f ?x) (?p :r/f ?a) (?p :r/i ?b) (?a = ?b) ({:of ?x :with 1} math-sum ?a))",
        "(select [?p ?x] (?p :a/f ?x) (?p :r/f ?a) (?p :r/i ?b) (?a = ?b) ({:of ?x :with 1} math-sum ?a))",
        "(select [?p ?x] (?p :a/f ?x) (?p :r/f ?a) (?p :r/n ?b) (?p :r/any ?c) (?a = ?b) (?b = ?c) ({:of ?x :with 1} math-sum ?c))",
        "(select [?p ?x] (?p :a/f ?x) (?p :r/f ?a) (?p :r/i ?c) (?a = ?b) (?c = ?b) ({:of ?x :with 1} math-sum ?a))",
    ] {
        let refused = refusals(read);
        assert!(
            matches!(refused.as_slice(), [Error::Unsupported(why)] if why.contains("no one number type")),
            "{read}: {refused:?}"
        );
    }
    // Ties of one number type stay accepted.
    let read = "(select [?p ?x] (?p :a/f ?x) (?p :r/f ?a) (?a = ?b) (?b = ?c) ({:of ?x :with 1} math-sum ?c))";
    assert!(refusals(read).is_empty(), "{read}: {:?}", refusals(read));
}

/// A rule an earlier build stored with a head of a sized integer type,
/// which declared no type then (`as`), as a peer's data arrives: it is
/// found and runs, and its `-128 - 1` is `-129`, which a read as `any`
/// sees and a read as `integer8` does not.
#[dialog_common::test]
async fn it_runs_a_sized_integer_head_an_earlier_build_stored() -> Result<()> {
    use dialog_notation::Step;
    use dialog_notation::phase;
    const SIZED: &str = r#"
(concept :s/i8 :the xyz.s/i8 :as integer8)
(concept :t/i8 :the xyz.t/i8 :as integer8)
(concept :t/any :the xyz.t/i8 :as any)"#;
    let document =
        "(rule (deduce (?p :t/i8 ?r)) (?p :s/i8 ?x) ({:of ?x :subtract 1} math-difference ?r))";
    let mut relations = phase::Relations::new();
    let refused = phase::declare(&phase::read(SIZED)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let mut compiled = None;
    for form in phase::read(document)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else {
            continue;
        };
        let primitive = phase::resolve(&core, &relations)
            .map_err(|(_, error)| error)?
            .primitive;
        for step in phase::compile(&primitive)?.steps {
            if let Step::Deduce(rule) = step {
                compiled = Some(*rule);
            }
        }
    }
    let compiled = compiled.ok_or_else(|| anyhow::anyhow!("no rule compiled"))?;
    // What an earlier build stored: the same rule, its head declaring no
    // type.
    let mut json = serde_json::to_value(&compiled)?;
    fn untyped(value: &mut serde_json::Value) -> bool {
        match value {
            serde_json::Value::Object(map) => {
                let mut removed = map.remove("as").is_some();
                for (_, inner) in map.iter_mut() {
                    removed |= untyped(inner);
                }
                removed
            }
            serde_json::Value::Array(items) => {
                let mut removed = false;
                for item in items.iter_mut() {
                    removed |= untyped(item);
                }
                removed
            }
            _ => false,
        }
    }
    let shown = json.to_string();
    let head = json
        .get_mut("deduce")
        .ok_or_else(|| anyhow::anyhow!("no head in {shown}"))?;
    anyhow::ensure!(untyped(head), "the head declares no type: {shown}");
    let earlier: dialog_query::DeductiveRule = serde_json::from_value(json)?;
    anyhow::ensure!(earlier.this() != compiled.this(), "the identity moves");

    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(SIZED).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut statements = Vec::new();
    for (of, is) in [("x:1", -128i128), ("x:2", 5)] {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                "xyz.s/i8".to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is: Value::SignedInt(is),
            cardinality: Some(dialog_query::Cardinality::One),
        });
    }
    let rule = earlier.clone();
    notebook
        .branch
        .transact(|mut transaction| {
            let statements = statements.clone();
            let rule = rule.clone();
            async move {
                for statement in statements {
                    transaction = transaction.assert(statement);
                }
                Ok::<_, dialog_repository::CommitError>(transaction.assert(rule))
            }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;

    let (through_type, _) = notebook.submit("(select (?p :t/i8 ?v))").await?;
    let (through_any, _) = notebook.submit("(select (?p :t/any ?v))").await?;
    assert_eq!(through_type, ["(x:2 :t/i8 4)"], "{through_type:?}");
    assert_eq!(
        through_any,
        ["(x:1 :t/any -129)", "(x:2 :t/any 4)"],
        "the earlier rule concludes as it did: {through_any:?}"
    );

    // This build's rule, stored beside it, concludes nothing past the
    // range; the earlier one still does.
    notebook.submit(document).await?;
    let (through_any, _) = notebook.submit("(select (?p :t/any ?v))").await?;
    assert_eq!(
        through_any,
        ["(x:1 :t/any -129)", "(x:2 :t/any 4)"],
        "{through_any:?}"
    );
    Ok(())
}
