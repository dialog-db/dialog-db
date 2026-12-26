//! A read of a claim of `any` gives each number as it is stored, whatever
//! type another read gives its variable (#1081): a row is in a join or in the
//! `unless` of the same two reads, never in both.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::Composite;
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect()
}

/// A notebook holding `claims` and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
async fn notebook(claims: &str, facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(claims).await?;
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

/// One number under two relations, read through each pair of number types: a
/// subject the join finds is hidden by the `unless` of the same reads, and one
/// it does not find is kept, over a stored relation and a derived one.
#[dialog_common::test]
async fn it_leaves_no_row_in_a_join_and_in_its_unless() -> Result<()> {
    let numbers = [
        ("x:1", Value::Float(4.3)),
        ("x:2", Value::Float(3.0)),
        ("x:3", Value::UnsignedInt(3)),
        ("x:4", Value::UnsignedInt(9_007_199_254_740_993)),
    ];
    let mut wrong = Vec::new();
    let types = ["float", "natural", "integer", "natural8", "integer8", "any"];
    for read in types {
        for hidden in types {
            let claims = format!(
                "(claim (:a/v {read}) :xyz.a/v) (claim (:u/v {hidden}) :xyz.u/v) \
                 (claim (:d/v any) :xyz.d/v) (deduce (?p :d/v ?v) (?p :u/v ?v))"
            );
            let facts: Vec<_> = numbers
                .iter()
                .flat_map(|(of, is)| ["xyz.a/v", "xyz.u/v"].map(|the| (the, *of, is.clone())))
                .collect();
            let mut notebook = notebook(&claims, &facts).await?;
            for over in [":u/v", ":d/v"] {
                let mut said = Vec::new();
                for body in [
                    "(?p :a/v ?v)",
                    "(?p :a/v ?v) (?p OVER ?v)",
                    "(?p :a/v ?v) (unless (?p OVER ?v))",
                ] {
                    let body = body.replace("OVER", over);
                    let (found, _) = notebook.submit(&format!("(select {body})")).await?;
                    said.push(subjects(&found));
                }
                let kept: BTreeSet<String> = said[0].difference(&said[1]).cloned().collect();
                if said[0].is_empty() || said[2] != kept {
                    wrong.push(format!("{read} and {over} {hidden}: {said:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A stored number that a claim's type rounds meets an `any` read of it as the
/// number stored: `4.3` is not the natural `4`, nor `2^53 + 1` the float below
/// it. A join finds a row or its `unless` keeps it, never both, in each order
/// of the premises, through a variable of each read tied by `=`, and in a
/// select, a `deduce` and a `concept` (#1081).
#[dialog_common::test]
async fn it_meets_an_any_read_by_the_number_stored() -> Result<()> {
    let claims = "(claim (:a/n natural) :xyz.a/n) (claim (:a/f float) :xyz.a/f) \
                  (claim (:a/u any) :xyz.a/u) (claim (:a/t text) :xyz.a/t) \
                  (claim (:a/b natural8) :xyz.a/b) (claim (:a/m any) :xyz.a/m) \
                  (concept (?p :c/u {:v ?v}) (?p :a/u ?v))";
    let past = Value::UnsignedInt(9_007_199_254_740_993);
    let mut facts = Vec::new();
    for (of, is) in [
        ("x:1", Value::Float(4.3)),
        ("x:2", Value::Float(4.0)),
        ("x:3", Value::UnsignedInt(4)),
        ("x:4", past),
    ] {
        for the in ["xyz.a/n", "xyz.a/f", "xyz.a/u", "xyz.a/b"] {
            facts.push((the, of, is.clone()));
        }
        let record = Composite::map([(Value::String("m".into()), is)])?;
        facts.push(("xyz.a/m", of, Value::Composite(record)));
        facts.push(("xyz.a/t", of, Value::String("t".into())));
    }
    let mut notebook = notebook(claims, &facts).await?;
    let mut wrong = Vec::new();
    let mut at = 0;
    for (typed, held, met) in [
        (":a/n", 4, vec!["x:2", "x:3", "x:4"]),
        (":a/f", 4, vec!["x:1", "x:2", "x:3"]),
        // Past `natural8`, `2^53 + 1` is no value of the claim.
        (":a/b", 3, vec!["x:2", "x:3"]),
    ] {
        let met: BTreeSet<String> = met.into_iter().map(String::from).collect();
        let all: BTreeSet<String> = (1..=held).map(|at| format!("x:{at}")).collect();
        let left: BTreeSet<String> = all.difference(&met).cloned().collect();
        let mut rest = left.clone();
        rest.extend((held + 1..=4).map(|at| format!("x:{at}")));
        for (body, expected) in [
            (format!("(?p {typed} ?x) (?p :a/u ?x)"), &met),
            (format!("(?p :a/u ?x) (?p {typed} ?x)"), &met),
            (format!("(?p {typed} ?x) (?p :a/u ?y) (?x = ?y)"), &met),
            (format!("(?p :a/u ?y) (?p {typed} ?x) (?y = ?x)"), &met),
            (
                format!("(?p :a/t ?t) (?p :a/u (option ?x)) (?p {typed} ?x)"),
                &met,
            ),
            (
                format!("(?p :a/t ?t) (?p {typed} (option ?x)) (?p :a/u ?x)"),
                &met,
            ),
            (format!("(?p {typed} ?x) (unless (?p :a/u ?x))"), &left),
            (format!("(?p {typed} ?x) (?p :c/u {{:v ?x}})"), &met),
            (format!("(?p :c/u {{:v ?x}}) (?p {typed} ?x)"), &met),
            (
                format!("(?p {typed} ?x) (unless (?p :c/u {{:v ?x}}))"),
                &left,
            ),
            (format!("(?p :a/u ?x) (unless (?p {typed} ?x))"), &rest),
            (format!("(?p {typed} ?x) (?p :a/m {{:m ?x}})"), &met),
            (format!("(?p :a/m {{:m ?x}}) (?p {typed} ?x)"), &met),
            (
                format!("(?p {typed} ?x) (unless (?p :a/m {{:m ?x}}))"),
                &left,
            ),
            (
                format!("(?p {typed} ?x) (?p :a/u ?y) (unless (?x = ?y))"),
                &left,
            ),
        ] {
            at += 1;
            let mut reads = vec![format!("(select {body})")];
            // A rule takes no `unless` of a member yet, only a select does.
            if !body.contains("(unless (?p :c/u") && !body.contains("(unless (?p :a/m") {
                let (_, said) = notebook
                    .submit(&format!(
                        "(claim (:r{at}/x any) :xyz.r{at}/x) (deduce (?p :r{at}/x ?x) {body}) \
                         (claim (:c{at}/x any) :xyz.c{at}/x) \
                         (concept (?p :c{at}/k {{:x ?x}}) {body})"
                    ))
                    .await?;
                if let Some(refused) = said.iter().find_map(|said| said.refusal.as_ref()) {
                    wrong.push(format!("{body}: {refused:?}"));
                    continue;
                }
                reads.push(format!("(select (?p :r{at}/x ?x))"));
                reads.push(format!("(select (?p :c{at}/k {{:x ?x}}))"));
            }
            for read in reads {
                let (found, said) = notebook.submit(&read).await?;
                if said.iter().any(|said| said.refusal.is_some()) || subjects(&found) != *expected {
                    wrong.push(format!("{read}  <- {body}: {found:?} {said:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A type said of a variable that a read of `any` and a typed one bind is
/// asked of the number, not of how the read that ran first holds it: `4.0` is
/// a natural, an integer, a `natural8` and a float. So a `deduce`, a select
/// and an `induce`, which begins at whichever fact arrives, agree, and the
/// `unless` of the type keeps nothing.
#[dialog_common::test]
async fn it_asks_a_type_of_the_number_whichever_read_binds_it() -> Result<()> {
    let mut wrong = Vec::new();
    for claimed in ["natural", "integer", "natural8", "float"] {
        for said in ["natural", "integer", "natural8", "float"] {
            for (stored, typed) in [("4.0", "4"), ("4", "4.0")] {
                for (last, holds) in [
                    (format!("({said} ?v)"), true),
                    (format!("(unless ({said} ?v))"), false),
                    (format!("(?v = ?w) ({said} ?w)"), true),
                ] {
                    for typed_first in [false, true] {
                        let body = format!("(t:1 :a/any ?v) (?p :b/n ?v) {last}");
                        let mut notebook = Notebook::open().await?;
                        let mut facts = vec![
                            format!("(assert (t:1 :a/any {stored}))"),
                            format!("(assert (u:1 :b/n {typed}))"),
                        ];
                        if typed_first {
                            facts.reverse();
                        }
                        let mut documents = vec![format!(
                            "(claim (:a/any any) :z.a/any) (claim (:b/n {claimed}) :z.b/n) \
                             (claim (:o/r* any) :z.o/r) (claim (:o/d* any) :z.o/d) \
                             (induce {{:when #{{{body}}} :assert #{{(?p :o/r* ?v)}}}}) \
                             (deduce {{:when #{{{body}}} :assert #{{(?p :o/d* ?v)}}}})"
                        )];
                        documents.extend(facts);
                        for document in &documents {
                            let (_, said) = notebook.submit(document).await?;
                            if let Some(refused) = said.iter().find_map(|it| it.refusal.as_ref()) {
                                wrong.push(format!("{document}: {refused:?}"));
                            }
                        }
                        for read in [
                            format!("(select {body})"),
                            "(select (?p :o/r* ?v))".to_string(),
                            "(select (?p :o/d* ?v))".to_string(),
                        ] {
                            let (found, _) = notebook.submit(&read).await?;
                            if found.is_empty() == holds {
                                wrong.push(format!(
                                    "{claimed}, {stored} and {typed}, typed first {typed_first}: \
                                     {read} <- {body}: {found:?}"
                                ));
                            }
                        }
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
    Ok(())
}

/// Two reads that round a number in different ways each round it in their own,
/// and meet by value: a stored `1.5` is the `1` a `natural8` reads of it and
/// the `1.5` a `float` does, so the two do not meet, however the body is
/// written: read directly, as a field of a concept, as a member of a record,
/// through a variable of each read tied by `=`, in each order, and in a select
/// as in a rule (#1759).
#[dialog_common::test]
async fn it_meets_two_reads_that_round_by_the_number_each_reads() -> Result<()> {
    let claims = "(claim (:a/n8 natural8) :xyz.a/n8) (claim (:a/i8 integer8) :xyz.a/i8) \
                  (claim (:a/f float) :xyz.a/f) (claim (:a/u any) :xyz.a/u) \
                  (claim (:a/n natural) :xyz.a/n) \
                  (concept (?p :k/n8 {:v ?v}) (?p :a/n8 ?v)) \
                  (concept (?p :k/i8 {:v ?v}) (?p :a/i8 ?v)) \
                  (concept (?p :k/f {:v ?v}) (?p :a/f ?v)) \
                  (concept (?p :k/u {:v ?v}) (?p :a/u ?v)) \
                  (concept (?p :k/n {:v ?v}) (?p :a/n ?v))";
    let mut facts = Vec::new();
    for (of, is) in [
        ("x:1", Value::Float(1.5)),
        ("x:2", Value::Float(4.0)),
        ("x:3", Value::UnsignedInt(4)),
        ("x:4", Value::UnsignedInt(300)),
    ] {
        for the in ["xyz.a/n8", "xyz.a/i8", "xyz.a/f", "xyz.a/u", "xyz.a/n"] {
            facts.push((the, of, is.clone()));
        }
    }
    let mut notebook = notebook(claims, &facts).await?;
    let mut wrong = Vec::new();
    let mut at = 0;
    for (one, other, met) in [
        ("n8", "f", vec!["x:2", "x:3"]),
        ("i8", "f", vec!["x:2", "x:3"]),
        ("n8", "u", vec!["x:2", "x:3"]),
        ("i8", "u", vec!["x:2", "x:3"]),
        ("n", "f", vec!["x:2", "x:3", "x:4"]),
        // Both round `1.5` to `1`.
        ("n8", "n", vec!["x:1", "x:2", "x:3"]),
        ("n8", "i8", vec!["x:1", "x:2", "x:3"]),
    ] {
        let expected: BTreeSet<String> = met.into_iter().map(String::from).collect();
        for (one, other) in [(one, other), (other, one)] {
            for body in [
                format!("(?p :a/{one} ?x) (?p :a/{other} ?x)"),
                format!("(?p :k/{one} {{:v ?x}}) (?p :a/{other} ?x)"),
                format!("(?p :a/{one} ?x) (?p :k/{other} {{:v ?x}})"),
                format!("(?p :k/{one} {{:v ?x}}) (?p :k/{other} {{:v ?x}})"),
                format!("(?p :a/{one} ?x) (?p :a/{other} ?y) (?x = ?y)"),
                format!("(?p :a/{one} ?x) (?y = ?x) (?p :a/{other} ?y)"),
            ] {
                at += 1;
                let (_, said) = notebook
                    .submit(&format!(
                        "(claim (:r{at}/x any) :xyz.r{at}/x) (deduce (?p :r{at}/x ?x) {body})"
                    ))
                    .await?;
                if let Some(refused) = said.iter().find_map(|said| said.refusal.as_ref()) {
                    wrong.push(format!("{body}: {refused:?}"));
                    continue;
                }
                for read in [
                    format!("(select {body})"),
                    format!("(select (?p :r{at}/x ?x))"),
                ] {
                    let (found, said) = notebook.submit(&read).await?;
                    if said.iter().any(|said| said.refusal.is_some())
                        || subjects(&found) != expected
                    {
                        wrong.push(format!("{read}  <- {body}: {found:?} {said:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
