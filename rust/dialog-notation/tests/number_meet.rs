//! A value read as two number types holds what both hold, and matches by
//! exact value (the maintainer, 2026-12-18; #1078): a natural and an
//! integer meet at the naturals, a float and a whole number at the whole
//! floats. Each pair answers alike joined by one variable or tied by `=`,
//! in either premise order, as a select, a `deduce` and a
//! concept, over a peer's facts holding negatives, `0`, fractions and a
//! natural past `integer`'s range.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_query::Value;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/f :the xyz.a/f :as float)
(concept :a/t :the xyz.a/t :as text)"#;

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

/// A notebook holding [`CLAIMS`], a relation `:dN/any` and a concept
/// `:cN/k` for each rule a test installs, and each `(the, of, is)`
/// written through the engine's own spelling, as a peer's facts arrive.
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

/// The facts every test reads: each entity's number as some of the three
/// number types hold it.
fn facts() -> Vec<(&'static str, &'static str, Value)> {
    use Value::{Float, SignedInt, UnsignedInt};
    vec![
        ("xyz.a/n", "x:1", UnsignedInt(3)),
        ("xyz.a/i", "x:1", SignedInt(3)),
        ("xyz.a/f", "x:1", Float(3.0)),
        ("xyz.a/n", "x:2", UnsignedInt(0)),
        ("xyz.a/i", "x:2", SignedInt(0)),
        ("xyz.a/f", "x:2", Float(-0.0)),
        ("xyz.a/i", "x:3", SignedInt(-3)),
        ("xyz.a/f", "x:3", Float(-3.0)),
        ("xyz.a/i", "x:4", SignedInt(3)),
        ("xyz.a/f", "x:4", Float(3.5)),
        ("xyz.a/n", "x:5", UnsignedInt(2)),
        ("xyz.a/f", "x:5", Float(2.5)),
        ("xyz.a/n", "x:6", UnsignedInt(5)),
        ("xyz.a/i", "x:6", SignedInt(-5)),
        ("xyz.a/n", "x:7", UnsignedInt(1 << 127)),
        ("xyz.a/i", "x:7", SignedInt(i128::MAX)),
        ("xyz.a/i", "x:8", SignedInt(-2)),
        ("xyz.a/f", "x:8", Float(-2.5)),
    ]
}

/// Each pair of number types read of one entity matches by exact value,
/// in every spelling: the natural 3, the integer 3 and the float 3.0 are
/// one number, `0` and `-0.0` are one, a negative is no natural, a
/// fraction no whole number, and a natural past `integer`'s range no
/// integer.
#[dialog_common::test]
async fn it_matches_two_number_types_by_exact_value_in_every_spelling() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let mut wrong = Vec::new();
    let mut rule = 0;
    for (a, b, expected) in [
        (":a/n", ":a/i", set(&["x:1", "x:2"])),
        (":a/i", ":a/f", set(&["x:1", "x:2", "x:3"])),
        (":a/n", ":a/f", set(&["x:1", "x:2"])),
    ] {
        for (a, b) in [(a, b), (b, a)] {
            for body in [
                format!("(?p {a} ?x) (?p {b} ?x)"),
                format!("(?p {a} ?x) (?p {b} ?y) (?x = ?y)"),
                format!("(?p {a} ?x) (?p {b} ?y) (?y = ?x)"),
            ] {
                let found = answered(&mut notebook, &format!("(select {body})")).await?;
                if found != expected {
                    wrong.push(format!("select {body}: {found:?}"));
                }
                for (install, read) in [
                    (
                        format!(
                            "(concept :d{rule}/any :the xyz.d{rule}/any :as any)\n(rule (deduce (?p :d{rule}/any ?p)) {body})"
                        ),
                        format!("(select (?p :d{rule}/any ?q))"),
                    ),
                    (
                        format!(
                            "(concept :r{rule}/any :the xyz.r{rule}/any :as any)\n(rule (deduce (?p :r{rule}/any ?x)) {body})"
                        ),
                        format!("(select (?p :r{rule}/any ?q))"),
                    ),
                    (
                        format!(
                            "(concept :c{rule}/k :the demo.c{rule}/k :as {{:x any}})
                                 (rule (deduce (?p :c{rule}/k {{:x ?x}})) {body})"
                        ),
                        format!("(select (?p :c{rule}/k {{:x ?v}}))"),
                    ),
                ] {
                    let (_, said) = notebook.submit(&install).await?;
                    if let Some(refused) = said.iter().find_map(|said| said.refusal.as_ref()) {
                        wrong.push(format!("{install}: refused {refused:?}"));
                        continue;
                    }
                    let found = answered(&mut notebook, &read).await?;
                    if found != expected {
                        wrong.push(format!("{install}: {found:?}"));
                    }
                }
                rule += 1;
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A value of two number types is the narrower: one a natural and an
/// integer read is a natural, concluded as the stored natural; a whole
/// float joined with an integer is that integer.
#[dialog_common::test]
async fn it_concludes_the_number_both_reads_hold() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let (_, said) = notebook
        .submit(
            "(concept :dst/n :the xyz.dst/n :as natural)\n(concept :dst/i :the xyz.dst/i :as integer)\n\
             (rule (deduce (?p :dst/n ?x)) (?p :a/n ?x) (?p :a/i ?x))\n\
             (rule (deduce (?p :dst/i ?x)) (?p :a/i ?x) (?p :a/f ?x))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (rows, _) = notebook.submit("(select (?p :dst/n ?x))").await?;
    assert_eq!(subjects(&rows), set(&["x:1", "x:2"]), "{rows:?}");
    assert!(
        rows.iter()
            .any(|row| row.starts_with("(x:1") && row.ends_with(" 3)")),
        "{rows:?}"
    );
    let (rows, _) = notebook.submit("(select (?p :dst/i ?x))").await?;
    assert_eq!(subjects(&rows), set(&["x:1", "x:2", "x:3"]), "{rows:?}");
    assert!(
        rows.iter()
            .any(|row| row.starts_with("(x:3") && row.ends_with(" -3)")),
        "{rows:?}"
    );
    Ok(())
}

/// Installing a rule never changes what an earlier one answers: each
/// `deduce` and concept over a natural and an integer read of one
/// number answers the same after every later one is installed. A later
/// rule's stored descriptor reshapes the tree, which turns a join of the
/// two reads from a probe per row into a merge of two scans, and the merge
/// joins one number held as two types as the probe does.
#[dialog_common::test]
async fn it_answers_each_rule_alike_after_later_rules_are_installed() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let expected = set(&["x:1", "x:2"]);
    let mut installed: Vec<String> = Vec::new();
    let mut wrong = Vec::new();
    for (rule, body) in [
        "(?p :a/n ?x) (?p :a/i ?x)",
        "(?p :a/n ?x) (?p :a/i ?y) (?x = ?y)",
        "(?p :a/n ?x) (?p :a/i ?y) (?y = ?x)",
    ]
    .iter()
    .enumerate()
    {
        for (install, read) in [
            (
                format!(
                    "(concept :d{rule}/any :the xyz.d{rule}/any :as any)\n(rule (deduce (?p :d{rule}/any ?p)) {body})"
                ),
                format!("(select (?p :d{rule}/any ?q))"),
            ),
            (
                format!(
                    "(concept :r{rule}/any :the xyz.r{rule}/any :as any)\n(rule (deduce (?p :r{rule}/any ?x)) {body})"
                ),
                format!("(select (?p :r{rule}/any ?q))"),
            ),
            (
                format!(
                    "(concept :c{rule}/k :the demo.c{rule}/k :as {{:x any}})
                         (rule (deduce (?p :c{rule}/k {{:x ?x}})) {body})"
                ),
                format!("(select (?p :c{rule}/k {{:x ?v}}))"),
            ),
        ] {
            let (_, said) = notebook.submit(&install).await?;
            assert!(
                said.iter().all(|said| said.refusal.is_none()),
                "{install}: {said:?}"
            );
            installed.push(read);
            for read in &installed {
                let found = answered(&mut notebook, read).await?;
                if found != expected {
                    wrong.push(format!("after {install}: {read} answers {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The facts of the reads of a relation a rule concludes into: each base
/// relation's numbers (the review of #1114), and an entity `z:9` holding
/// 7 as a natural and an integer and 7.5 as a float, both under the base
/// relations and asserted under the relations the rules conclude into.
fn concluded_facts() -> Vec<(&'static str, &'static str, Value)> {
    use Value::{Float, SignedInt, UnsignedInt};
    vec![
        ("xyz.a/f", "f:1", Float(3.0)),
        ("xyz.a/f", "f:2", Float(4.3)),
        ("xyz.a/f", "f:3", Float(-0.0)),
        ("xyz.a/f", "f:4", Float(-4.3)),
        ("xyz.a/n", "n:1", UnsignedInt(3)),
        ("xyz.a/n", "n:2", UnsignedInt(4)),
        ("xyz.a/n", "n:3", UnsignedInt(0)),
        ("xyz.a/i", "i:1", SignedInt(3)),
        ("xyz.a/i", "i:2", SignedInt(-4)),
        ("xyz.a/i", "i:3", SignedInt(4)),
        ("xyz.a/n", "z:9", UnsignedInt(7)),
        ("xyz.a/i", "z:9", SignedInt(7)),
        ("xyz.a/f", "z:9", Float(7.5)),
        ("xyz.dn/v", "z:9", UnsignedInt(7)),
        ("xyz.di/v", "z:9", SignedInt(7)),
        ("xyz.df/v", "z:9", Float(7.5)),
    ]
}

/// The relation a rule concludes into for each base relation, and the
/// entities the base relation holds.
const CONCLUDED: [(&str, &str, &[&str]); 3] = [
    (":dn/v", ":a/n", &["n:1", "n:2", "n:3", "z:9"]),
    (":di/v", ":a/i", &["i:1", "i:2", "i:3", "z:9"]),
    (":df/v", ":a/f", &["f:1", "f:2", "f:3", "f:4", "z:9"]),
];

/// `rows` sorted, each concluded relation spelled as its base relation and
/// `head` as `K`, so a read of a concluded relation compares with the same
/// read of its base.
fn normalized(rows: &[String], head: &str) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| {
            let mut row = row.clone();
            if !head.is_empty() {
                row = row.replace(head, "K");
            }
            for (concluded, base, _) in CONCLUDED {
                row = row.replace(&format!("{concluded} "), &format!("{base} "));
            }
            row
        })
        .collect();
    rows.sort();
    rows
}

/// Each select joining a read of `relation` with a read of `other`: by
/// one variable in either order, with either side pinned to each of its
/// entities, and tied by `=`.
fn joins(relation: &str, other: &str, entities: &[&str], others: &[&str]) -> Vec<String> {
    let mut bodies = vec![
        format!("(?q {other} ?y) (?p {relation} ?y)"),
        format!("(?p {relation} ?y) (?q {other} ?y)"),
        format!("(?q {other} ?y) (?p {relation} ?z) (?y = ?z)"),
        format!("(?p {relation} ?z) (?q {other} ?y) (?z = ?y)"),
    ];
    for entity in others {
        bodies.push(format!("({entity} {other} ?y) (?p {relation} ?y)"));
    }
    for entity in entities {
        bodies.push(format!("({entity} {relation} ?y) (?q {other} ?y)"));
    }
    bodies
}

/// The read of the head of the `k`th rule a test installs.
type Read = fn(usize) -> String;

/// The rows `read` answers, none refused.
async fn rows(notebook: &mut Notebook, read: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(read).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{read}: {said:?}"
    );
    Ok(rows)
}

/// A relation a rule concludes into is read as its own number type and
/// joins a read of another by exact value, as a stored relation is and
/// does: installing a rule into it, one that derives nothing among them,
/// changes no answer, and once the rule concludes the base relation's
/// numbers into it every join answers as the join of the base relation
/// does, reporting the stored number (a stored 4.3 joins no natural 4 and
/// is never reported as 4), in a select, a `deduce` and a
/// concept.
#[dialog_common::test]
async fn it_joins_a_concluded_relation_by_exact_value() -> Result<()> {
    let mut notebook = notebook(&concluded_facts()).await?;
    let (_, said) = notebook
        .submit(
            "(concept :dn/v :the xyz.dn/v :as natural)\n(concept :di/v :the xyz.di/v :as integer)\n\
             (concept :df/v :the xyz.df/v :as float)",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut wrong = Vec::new();

    // Only the asserted facts: the relations are read as stored ones.
    let mut asserted = Vec::new();
    for (relation, _, entities) in CONCLUDED {
        for (_, other, others) in CONCLUDED {
            for body in joins(relation, other, &[], others).into_iter().chain(joins(
                relation,
                other,
                entities,
                &[],
            )) {
                let read = format!("(select {body})");
                let found = normalized(&rows(&mut notebook, &read).await?, "");
                asserted.push((read, found));
            }
        }
    }
    // A rule into each relation that derives nothing changes nothing.
    let (_, said) = notebook
        .submit(
            "(concept :e/n :the xyz.e/n :as natural)\n(concept :e/i :the xyz.e/i :as integer)\n\
             (concept :e/f :the xyz.e/f :as float)\n\
             (rule (deduce (?p :dn/v ?x)) (?p :e/n ?x))\n(rule (deduce (?p :di/v ?x)) (?p :e/i ?x))\n\
             (rule (deduce (?p :df/v ?x)) (?p :e/f ?x))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    for (read, before) in &asserted {
        let found = normalized(&rows(&mut notebook, read).await?, "");
        if &found != before {
            wrong.push(format!("{read}: {before:?} before a rule, {found:?} after"));
        }
    }

    // Each relation concludes its base relation's numbers.
    let (_, said) = notebook
        .submit(
            "(rule (deduce (?p :dn/v ?x)) (?p :a/n ?x))\n(rule (deduce (?p :di/v ?x)) (?p :a/i ?x))\n\
             (rule (deduce (?p :df/v ?x)) (?p :a/f ?x))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut rule = 0;
    for (relation, base, entities) in CONCLUDED {
        for (_, other, others) in CONCLUDED {
            let concluded = joins(relation, other, entities, others);
            let stored = joins(base, other, entities, others);
            for (index, (body, against)) in concluded.iter().zip(&stored).enumerate() {
                let read = format!("(select {body})");
                let found = normalized(&rows(&mut notebook, &read).await?, "");
                let expected = normalized(
                    &rows(&mut notebook, &format!("(select {against})")).await?,
                    "",
                );
                if found != expected {
                    wrong.push(format!(
                        "{read}: {found:?}, where {against} gives {expected:?}"
                    ));
                }
                // The joins by one variable and by `=`, read by a rule.
                if relation == other || index > 2 {
                    continue;
                }
                for body in [body, against] {
                    let k = format!(":k{rule}/v");
                    for install in [
                        format!(
                            "(concept {k} :the xyz.k{rule}/v :as any)\n(rule (deduce (?q {k}* ?p)) {body})"
                        ),
                        format!(
                            "(concept {k}r :the xyz.k{rule}/vr :as any)\n(rule (deduce (?q {k}r ?y)) {body})"
                        ),
                        format!(
                            "(concept :c{rule}/k :the demo.c{rule}/k :as {{:y any}})
                                 (rule (deduce (?q :c{rule}/k {{:y ?y}})) {body})"
                        ),
                    ] {
                        let (_, said) = notebook.submit(&install).await?;
                        if let Some(refused) = said.iter().find_map(|said| said.refusal.as_ref()) {
                            wrong.push(format!("{install}: refused {refused:?}"));
                        }
                    }
                    rule += 1;
                }
                let reads: [(&str, Read); 3] = [
                    ("deduce", |k| format!("(select (?q :k{k}/v* ?p))")),
                    ("rule", |k| format!("(select (?q :k{k}/vr ?y))")),
                    ("concept", |k| format!("(select (?q :c{k}/k {{:y ?y}}))")),
                ];
                for (shape, read) in reads {
                    let found = normalized(
                        &rows(&mut notebook, &read(rule - 2)).await?,
                        &format!("k{}", rule - 2),
                    );
                    let expected = normalized(
                        &rows(&mut notebook, &read(rule - 1)).await?,
                        &format!("k{}", rule - 1),
                    );
                    let (found, expected) = (
                        found.join(" ").replace(&format!("c{}", rule - 2), "C"),
                        expected.join(" ").replace(&format!("c{}", rule - 1), "C"),
                    );
                    if found != expected {
                        wrong.push(format!(
                            "{shape} {body}: {found}, where {against} gives {expected}"
                        ));
                    }
                }
            }
        }
    }

    // A relation of many values a subject reads its candidates alike.
    let (_, said) = notebook
        .submit(
            "(concept :dm/v :the xyz.dm/v :as float)\n(rule (deduce (?p :dm/v* ?x)) (?p :a/f ?x))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    for (_, other, others) in CONCLUDED {
        let concluded = joins(":dm/v*", other, &["f:1", "f:2"], others);
        let stored = joins(":a/f", other, &["f:1", "f:2"], others);
        for (body, against) in concluded.iter().zip(&stored) {
            let read = format!("(select {body})");
            let found: Vec<String> = normalized(&rows(&mut notebook, &read).await?, "")
                .into_iter()
                .map(|row| row.replace(":dm/v* ", ":a/f "))
                .collect();
            let expected = normalized(
                &rows(&mut notebook, &format!("(select {against})")).await?,
                "",
            );
            if found != expected {
                wrong.push(format!(
                    "{read}: {found:?}, where {against} gives {expected:?}"
                ));
            }
        }
    }

    // The joins the review found answering a floored float.
    for (read, expected) in [
        ("(select (?q :a/n ?y) (?p :df/v ?y))", set(&["n:1", "n:3"])),
        ("(select (?p :df/v ?y) (?q :a/n ?y))", set(&["f:1", "f:3"])),
        ("(select (n:2 :a/n ?y) (?p :df/v ?y))", set(&[])),
        ("(select (?q :a/i ?y) (?p :df/v ?y))", set(&["i:1"])),
        ("(select (?p :df/v ?y) (?q :a/i ?y))", set(&["f:1"])),
        ("(select (z:9 :a/n ?y) (?p :df/v ?y))", set(&[])),
        ("(select (?p :df/v ?y) (z:9 :dn/v ?y))", set(&[])),
        ("(select (z:9 :a/n ?y) (?p :di/v ?y))", set(&["z:9"])),
        ("(select (?q :a/n ?y) (?p :dm/v* ?y))", set(&["n:1", "n:3"])),
    ] {
        let found = answered(&mut notebook, read).await?;
        if found != expected {
            wrong.push(format!("{read}: {found:?}, not {expected:?}"));
        }
    }
    let reported = rows(&mut notebook, "(select (?p :df/v ?y))").await?;
    if !reported.iter().any(|row| row == "(f:2 :df/v 4.3)") {
        wrong.push(format!("(select (?p :df/v ?y)) reports {reported:?}"));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A fact whose value may be missing, `(option ?y)`, read as one number
/// type where another read of the value is of another, is refused at the
/// check as `Unsupported`, in every spelling: one variable, a type written
/// inside the option, tied by `=` in either order, and as a select, a
/// `deduce`, a `rule` and a concept. Dialog-DB would read the fact through
/// the other read's type, a stored `4.3` as the natural `4`. A `(some ?z)`
/// that `=` compares is there, and is compared as any value.
#[dialog_common::test]
async fn it_refuses_an_option_read_across_number_types_in_every_spelling() -> Result<()> {
    use Value::{Float, UnsignedInt};
    let mut notebook = notebook(&[
        ("xyz.a/n", "x:1", UnsignedInt(4)),
        ("xyz.a/n", "x:2", UnsignedInt(4)),
        ("xyz.a/f", "x:1", Float(4.3)),
        ("xyz.a/f", "x:2", Float(4.0)),
        ("xyz.a/i", "x:1", Value::SignedInt(4)),
        ("xyz.a/i", "x:2", Value::SignedInt(4)),
    ])
    .await?;
    notebook
        .submit("(concept :a/k :the out.a/k :as entity)")
        .await?;
    let mut wrong = Vec::new();
    for (at, body) in [
        "(?q :a/n (some ?y)) (?q :a/f (option ?y))",
        "(?q :a/i (some ?y)) (?q :a/f (option ?y))",
        "(?q :a/f (some ?y)) (?q :a/n (option ?y))",
        "(?q :a/f (option ?y)) (?q :a/n (some ?y))",
        "(?q :a/n (some ?y)) (?q :a/f (option (float ?y)))",
        "(?q :a/f (option (float ?y))) (?q :a/n (some ?y))",
        "(?q :a/t ?t) (?q :a/n (option ?y)) (?q :a/f (option ?y))",
        "(?q :a/t ?t) (?q :a/f (option ?y)) (?q :a/i (option ?y))",
        "(?q :a/i (some ?y)) (?q :a/f (option (option ?y)))",
        "(?q :a/f (some ?y)) (?q :a/n (option (option ?y)))",
        "(?q :a/n ?y) (?q :a/f (option (option ?z))) (?y = (some ?z))",
        "(?q :a/t ?t) (?q :a/n (option (option ?y))) (?q :a/f (option ?y))",
    ]
    .into_iter()
    .enumerate()
    {
        notebook
            .submit(&format!("(concept :o{at}/k :the out.o{at}/k :as entity)"))
            .await?;
        for document in [
            format!("(select {body})"),
            format!("(rule (deduce (?q :a/k* ?q)) {body})"),
            format!("(rule (deduce (?q :o{at}/k* ?q)) {body})"),
            format!(
                "(concept :oc{at}/k :the demo.oc{at}/k :as {{:q entity}})
                     (rule (deduce (?q :oc{at}/k {{:q ?q}})) {body})"
            ),
        ] {
            let refused = notebook.submit(&document).await;
            let fits = matches!(
                refused.as_ref().map_err(|error| error.downcast_ref::<dialog_notation::Error>()),
                Err(Some(dialog_notation::Error::Unsupported(why))) if why.contains("may be missing")
            );
            if !fits {
                wrong.push(format!("{document}: {:?}", refused.map(|(rows, _)| rows)));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    // `(some ?z)` is a value, met as one that is always there is.
    for (at, body) in [
        "(?q :a/n ?y) (?q :a/f (option ?z)) (?y = (some ?z))",
        "(?q :a/f (option ?z)) (?q :a/n ?y) ((some ?z) = ?y)",
        "(?q :a/i ?y) (?q :a/f (option ?z)) ((some ?z) = ?y)",
    ]
    .into_iter()
    .enumerate()
    {
        let there = body.replace("(option ?z)", "?z").replace("(some ?z)", "?z");
        let met = notebook.submit(&format!("(select {body})")).await?.0;
        assert_eq!(met.len(), 1, "{body}: {met:?}");
        assert!(met[0].starts_with("(x:2 "), "{body}: {met:?}");
        let same = notebook.submit(&format!("(select {there})")).await?.0;
        assert_eq!(met, same, "{body}");
        notebook
            .submit(&format!(
                "(concept :m{at}/k :the out.m{at}/k :as entity)
                 (rule (deduce (?q :m{at}/k ?q)) {body})"
            ))
            .await?;
        let concluded = notebook
            .submit(&format!("(select (?q :m{at}/k ?k))"))
            .await?
            .0;
        assert_eq!(concluded, [format!("(x:2 :m{at}/k x:2)")], "{body}");
    }
    Ok(())
}

/// A value read as `float` and as `integer` holds the whole numbers both
/// hold, and is concluded into a claim of either type, joined or tied by
/// `=`: into a `float` claim as the float it is.
#[dialog_common::test]
async fn it_concludes_a_met_number_into_either_of_its_types() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    notebook
        .submit("(concept :h/i :the xyz.h/i :as integer)")
        .await?;
    for (at, (claim, body, subjects)) in [
        (
            "float",
            "(?p :a/i ?x) (?p :a/f ?x)",
            &["x:1", "x:2", "x:3"][..],
        ),
        ("float", "(?p :a/f ?x) (?p :a/i ?x)", &["x:1", "x:2", "x:3"]),
        (
            "float",
            "(?p :a/i ?y) (?p :a/f ?x) (?x = ?y)",
            &["x:1", "x:2", "x:3"],
        ),
        (
            "float",
            "(?p :a/n ?y) (?p :a/f ?x) (?y = ?x)",
            &["x:1", "x:2"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        notebook
            .submit(&format!(
                "(concept :w{at}/v :the xyz.w{at}/v :as {claim}) (rule (deduce (?p :w{at}/v* ?x)) {body})"
            ))
            .await?;
        assert_eq!(
            answered(&mut notebook, &format!("(select (?p :w{at}/v* ?v))")).await?,
            set(subjects),
            "{body}"
        );
    }
    notebook
        .submit("(rule (deduce (?p :h/i ?y)) (?p :a/i ?x) (?p :a/f ?y) (?x = ?y))")
        .await?;
    assert_eq!(
        answered(&mut notebook, "(select (?p :h/i ?v))").await?,
        set(&["x:1", "x:2", "x:3"])
    );
    Ok(())
}

/// A variable `=` ties to a read of another number type is the value both
/// reads hold, in a `deduce` (closed over its equalities): writing the
/// variable read as the wider type concludes the narrower one, `3` and not
/// `3.0`, into an `any` claim, and is accepted into a claim of the narrower
/// type. On `feat/m1.1` this compared a `rule` with a `deduce`; the `rule`
/// form is gone (#1097), so the deduce is checked on its own.
#[dialog_common::test]
async fn it_concludes_a_tied_number_in_a_deduce_as_the_narrower_type() -> Result<()> {
    let mut wrong = Vec::new();
    for (at, (claim, body, read)) in [
        (
            "any",
            "(?p :a/i ?x) (?p :a/f ?y) (?x = ?y)",
            "(select (?p :h{at}/v ?v))",
        ),
        (
            "integer",
            "(?p :a/i ?x) (?p :a/f ?y) (?x = ?y)",
            "(select (?p :h{at}/v ?v))",
        ),
        (
            "integer",
            "(?p :a/n ?x) (?p :a/f ?y) (?y = ?x)",
            "(select (?p :h{at}/v ?v))",
        ),
        (
            "natural",
            "(?p :a/n ?x) (?p :a/i ?y) (?x = ?y)",
            "(select (?p :h{at}/v ?v))",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut notebook = notebook(&facts()).await?;
        let read = read.replace("{at}", &at.to_string());
        let claims = format!("(concept :h{at}/v :the xyz.h{at}/v :as {claim})");
        let (_, said) = notebook.submit(&claims).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let document = format!("(rule (deduce (?p :h{at}/v ?y)) {body})");
        match notebook.submit(&document).await {
            Ok((_, said)) if said.iter().all(|said| said.refusal.is_none()) => {}
            other => {
                wrong.push(format!("{document}: {:?}", other.map(|(_, said)| said)));
                continue;
            }
        }
        let expected = match body.contains(":a/i ?x) (?p :a/f") {
            true => set(&["x:1", "x:2", "x:3"]),
            false => set(&["x:1", "x:2"]),
        };
        let subjects = answered(&mut notebook, &read).await?;
        if subjects != expected {
            wrong.push(format!("{body} into {claim}: concluded {subjects:?}"));
        }
        let deduced = rows(&mut notebook, &read).await?;
        if deduced.iter().any(|row| row.contains(".0")) {
            wrong.push(format!(
                "{body} into {claim}: a float concluded, {deduced:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A `deduce` tying a variable read as `float` to a whole number keeps the
/// tie, so it compares the stored float with the number by its value and
/// concludes the one stored float that is it, `3.0` and not `3.5`, as the
/// select answers: a number written into the read would match through
/// its own lens (#1145). Through a chain of ties and into an `any` claim
/// alike.
#[dialog_common::test]
async fn it_keeps_a_deduce_tie_to_a_number_exact() -> Result<()> {
    let mut wrong = Vec::new();
    for (at, (claim, body)) in [
        ("float", "(?p :a/f ?x) (?x = 3)"),
        ("any", "(?p :a/f ?x) (?x = 3)"),
        ("float", "(?p :a/f ?x) (?y = 3) (?x = ?y)"),
        ("float", "(?p :a/f ?x) (3 = ?x)"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut notebook = notebook(&facts()).await?;
        let (_, said) = notebook
            .submit(&format!("(concept :k{at}/v :the xyz.k{at}/v :as {claim})"))
            .await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let selected = answered(&mut notebook, &format!("(select {body})")).await?;
        let document = format!("(rule (deduce (?p :k{at}/v ?x)) {body})");
        match notebook.submit(&document).await {
            Ok((_, said)) if said.iter().all(|said| said.refusal.is_none()) => {}
            other => {
                wrong.push(format!("{document}: {:?}", other.map(|(_, said)| said)));
                continue;
            }
        }
        let concluded = answered(&mut notebook, &format!("(select (?p :k{at}/v ?v))")).await?;
        if selected != set(&["x:1"]) || concluded != selected {
            wrong.push(format!(
                "{document}: select {selected:?}, deduce {concluded:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A number tied to a variable read where the body must hold and under
/// `unless` by a type that cannot hold it is refused, as one written into the
/// read under `unless` is: the `unless` would leave nothing out (the
/// maintainer, 2026-12-22, on #1171: refused "in every spelling").
#[dialog_common::test]
async fn it_refuses_a_tie_its_negated_read_cannot_hold() -> Result<()> {
    for body in [
        "(?p :a/i ?x) (unless (?p :a/n ?x)) (?x = -3)",
        "(?p :a/f ?x) (unless (?p :a/i ?x)) (?x = 3.5)",
    ] {
        let mut notebook = notebook(&facts()).await?;
        let (_, said) = notebook
            .submit("(concept :u/v :the xyz.u/v :as any)")
            .await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        for document in [
            format!("(select {body})"),
            format!("(rule (deduce (?p :u/v ?x)) {body})"),
            format!("(deduce {{:when #{{{body}}} :assert #{{(?p :u/v ?x)}}}})"),
        ] {
            let refused = notebook.submit(&document).await;
            assert!(
                matches!(
                    refused.as_ref().map_err(|error| error.downcast_ref()),
                    Err(Some(dialog_notation::Error::Refused(why))) if why.contains("is no ")
                ),
                "{document}: {refused:?}"
            );
        }
    }
    Ok(())
}

/// A number tied to a read whose number type does not hold it, a
/// fraction tied to an integer or a natural or a negative tied to a
/// natural, is refused as `Refused` in every form, however the tie is
/// spelled, and so is a number past a sized type's range: each form
/// keeps the tie as written, so it is refused at the check, not answered
/// through the read's type (3.5 matching the integer 3).
#[dialog_common::test]
async fn it_refuses_a_number_tied_to_a_read_that_cannot_hold_it_in_every_form() -> Result<()> {
    let mut notebook = notebook(&facts()).await?;
    let (_, said) = notebook
        .submit("(concept :s/n8 :the xyz.s/n8 :as natural8)")
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut wrong = Vec::new();
    for (at, body) in [
        "(?p :a/i ?x) (?x = 3.5)",
        "(?p :a/i ?x) (3.5 = ?x)",
        "(?p :a/i ?x) (?x = ?y) (?y = 3.5)",
        "(?p :a/i ?x) (?y = 3.5) (?x = ?y)",
        "(?p :a/i ?x) (?x = 3.5) ({:of ?x :with 1} math-sum ?r)",
        "(?p :a/n ?x) (?x = 2.5)",
        "(?p :a/n ?x) (?x = -3)",
        "(?p :s/n8 ?x) (?x = 300)",
    ]
    .into_iter()
    .enumerate()
    {
        let (_, said) = notebook
            .submit(&format!(
                "(concept :d{at}/v :the xyz.d{at}/v :as any) (concept :oc{at}/k :the xyz.oc{at}/k :as {{:x any}})"
            ))
            .await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        for document in [
            format!("(select {body})"),
            format!("(rule (deduce (?p :d{at}/v ?x)) {body})"),
            format!("(rule (deduce (?p :oc{at}/k {{:x ?x}})) {body})"),
        ] {
            let refused = notebook.submit(&document).await;
            let fits = matches!(
                refused.as_ref().map_err(|error| error.downcast_ref::<dialog_notation::Error>()),
                Err(Some(dialog_notation::Error::Refused(why)))
                    if why.contains("is no") || why.contains("is not")
            );
            if !fits {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
