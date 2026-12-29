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
                "(concept :a/v :the xyz.a/v :as {read}) (concept :u/v :the xyz.u/v :as {hidden}) \
                 (concept :d/v :the xyz.d/v :as any) (rule (deduce (?p :d/v ?v)) (?p :u/v ?v))"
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
    let claims = "(concept :a/n :the xyz.a/n :as natural) (concept :a/f :the xyz.a/f :as float) \
                  (concept :a/u :the xyz.a/u :as any) (concept :a/t :the xyz.a/t :as text) \
                  (concept :a/b :the xyz.a/b :as natural8) (concept :a/m :the xyz.a/m :as any) \
                  (concept :c/u :the demo.c/u :as {:v any})
                  (rule (deduce (?p :c/u {:v ?v})) (?p :a/u ?v))";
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
                format!("(?p :a/t ?t) (?p :a/u (option ?x)) (?p {typed} (some ?x))"),
                &met,
            ),
            (
                format!("(?p :a/t ?t) (?p {typed} (option ?x)) (?p :a/u (some ?x))"),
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
                        "(concept :r{at}/x :the xyz.r{at}/x :as any) (rule (deduce (?p :r{at}/x ?x)) {body}) \
                         (concept :c{at}/x :the xyz.c{at}/x :as any) \
                         (concept :c{at}/k :the xyz.c{at}/k :as {{:x any}})
                         (rule (deduce (?p :c{at}/k {{:x ?x}})) {body})"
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
                            "(concept :a/any :the z.a/any :as any) (concept :b/n :the z.b/n :as {claimed}) \
                             (concept :o/r :the z.o/r :as any) (concept :o/d :the z.o/d :as any) \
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

/// Every order of `premises`.
fn orders(premises: &[&str]) -> Vec<String> {
    if premises.is_empty() {
        return vec![String::new()];
    }
    let mut all = Vec::new();
    for at in 0..premises.len() {
        let mut rest = premises.to_vec();
        let first = rest.remove(at);
        all.extend(
            orders(&rest)
                .into_iter()
                .map(|rest| format!("{first} {rest}")),
        );
    }
    all
}

/// The subject and the number of each of `rows`, `(x:1 :o/r 1.5)` or
/// `(x:1 :c/z {:r 1.5})`.
fn numbers(rows: &[String]) -> Result<Vec<(String, f64)>> {
    let mut read = Vec::new();
    for row in rows {
        let words: Vec<&str> = row
            .split(|c: char| c.is_whitespace() || "(){}".contains(c))
            .collect();
        let words: Vec<&str> = words.into_iter().filter(|word| !word.is_empty()).collect();
        let (of, is) = (words[0].to_string(), words[words.len() - 1].parse()?);
        read.push((of, is));
    }
    read.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(read)
}

/// A number written out tied to a variable that a read of `any` and one of
/// `float` read, and arithmetic of it, are taken in every order of the
/// premises, as a select, a `deduce` and a `concept` (#1211). Each finds the
/// rows whose two numbers are one, and computes of them what it does of the
/// `float` alone: `2^53 + 1` is `2^53` of a float, whichever read ran first.
#[dialog_common::test]
async fn it_takes_a_written_number_and_arithmetic_beside_a_float() -> Result<()> {
    const GREAT: u128 = 1 << 53;
    let held = [
        ("x:half", Value::Float(0.5), Value::Float(0.5)),
        ("x:one", Value::UnsignedInt(1), Value::Float(1.0)),
        ("x:whole", Value::Float(1.0), Value::UnsignedInt(1)),
        ("x:less", Value::SignedInt(-3), Value::Float(-3.0)),
        (
            "x:great",
            Value::UnsignedInt(GREAT),
            Value::UnsignedInt(GREAT),
        ),
        ("x:apart", Value::Float(1.5), Value::Float(1.0)),
        (
            "x:rounds",
            Value::UnsignedInt(GREAT + 1),
            Value::UnsignedInt(GREAT + 1),
        ),
        ("x:text", Value::String("1".into()), Value::Float(1.0)),
    ];
    let meets = |of: &str| !["x:apart", "x:rounds", "x:text"].contains(&of);
    let facts: Vec<_> = held
        .iter()
        .flat_map(|(of, any, float)| {
            [
                ("xyz.a/u", *of, any.clone()),
                ("xyz.x/s", *of, float.clone()),
            ]
        })
        .collect();
    let claims = "(concept :a/u :the xyz.a/u :as any) (concept :x/s :the xyz.x/s :as float) \
                  (concept :o/r :the xyz.o/r :as any) (concept :c/z :the xyz.c/z :as {:r any})";
    let (any, float) = ("(?p :a/u ?v)", "(?p :x/s ?v)");
    let mut wrong = Vec::new();
    for (last, made) in [
        ("(?v = 0.5)", "?v"),
        ("(?v = 1)", "?v"),
        ("({:of ?v :with 1} math-sum ?r)", "?r"),
        ("({:of ?v :with 0.5} math-sum ?r)", "?r"),
        ("({:of ?v :by 3} math-quotient ?r)", "?r"),
        ("({:of ?v :with ?v} math-sum ?r)", "?r"),
        (
            "({:of ?v :with 1} math-sum ?r) (unless ({:of ?v :with 0.5} math-sum 1))",
            "?r",
        ),
    ] {
        let rule = |body: &str| {
            [
                format!("(rule (deduce (?p :o/r {made})) {body})"),
                "(select (?p :o/r ?r))".to_string(),
            ]
        };
        let mut alone = notebook(claims, &facts).await?;
        let mut expected = Vec::new();
        for document in rule(&format!("{float} {last}")) {
            expected = alone.submit(&document).await?.0;
        }
        let mut expected = numbers(&expected)?;
        expected.retain(|(of, _)| meets(of));
        assert!(!expected.is_empty(), "{last}");
        for body in [
            orders(&[any, float, last]),
            orders(&[any, "(?p :x/s ?w)", "(?v = ?w)", last]),
        ]
        .concat()
        {
            for form in ["select", "deduce", "concept"] {
                // A select begins with a read, and its rows hold what that
                // read does.
                if form == "select" && !body.starts_with("(?p") {
                    continue;
                }
                let documents = match form {
                    "select" => vec![format!("(select {body})")],
                    "deduce" => rule(&body).to_vec(),
                    _ => vec![
                        format!("(rule (deduce (?p :c/z {{:r {made}}})) {body})"),
                        "(select (?p :c/z ?r))".to_string(),
                    ],
                };
                let mut notebook = notebook(claims, &facts).await?;
                let mut rows = Vec::new();
                for document in &documents {
                    let (found, said) = notebook.submit(document).await?;
                    if let Some(said) = said.iter().find(|said| said.refusal.is_some()) {
                        wrong.push(format!("{document}: {said:?}"));
                    }
                    rows = found;
                }
                let found = numbers(&rows)?;
                let same = match form {
                    "select" => found
                        .iter()
                        .map(|(of, _)| of)
                        .eq(expected.iter().map(|(of, _)| of)),
                    _ => found == expected,
                };
                if !same {
                    wrong.push(format!("{form} {body}: {found:?}, not {expected:?}"));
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
    let claims =
        "(concept :a/n8 :the xyz.a/n8 :as natural8) (concept :a/i8 :the xyz.a/i8 :as integer8) \
                  (concept :a/f :the xyz.a/f :as float) (concept :a/u :the xyz.a/u :as any) \
                  (concept :a/n :the xyz.a/n :as natural) \
                  (concept :k/n8 :the demo.k/n8 :as {:v natural8})
                  (rule (deduce (?p :k/n8 {:v ?v})) (?p :a/n8 ?v)) \
                  (concept :k/i8 :the demo.k/i8 :as {:v integer8})
                  (rule (deduce (?p :k/i8 {:v ?v})) (?p :a/i8 ?v)) \
                  (concept :k/f :the demo.k/f :as {:v float})
                  (rule (deduce (?p :k/f {:v ?v})) (?p :a/f ?v)) \
                  (concept :k/u :the demo.k/u :as {:v any})
                  (rule (deduce (?p :k/u {:v ?v})) (?p :a/u ?v)) \
                  (concept :k/n :the demo.k/n :as {:v natural})
                  (rule (deduce (?p :k/n {:v ?v})) (?p :a/n ?v))";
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
                        "(concept :r{at}/x :the xyz.r{at}/x :as any) (rule (deduce (?p :r{at}/x ?x)) {body})"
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
