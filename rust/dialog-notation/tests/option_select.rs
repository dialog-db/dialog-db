//! A select whose first read is required and whose other premises read
//! the same subject where it may be missing answers each subject, with
//! the fact or without it. Before, the check accepted it and the select
//! failed on every row as "the row of a/t says no value of it".

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Relation, Statement as _, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use dialog_query::{AttributeStatement, Cardinality};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/t :the xyz.a/t :as text)
(concept :a/n :the xyz.a/n :as natural)
(concept :a/b :the xyz.a/b :as boolean)
(concept :a/s :the xyz.a/s :as text)
(concept :a/m :the xyz.a/m :as text)
(concept :b/t :the xyz.b/t :as text)
(concept :c/t :the xyz.c/n :as text)
(concept :c/n :the xyz.c/t :as natural)
(concept :c/title :the xyz.c/ttl :as text)
(concept :d/t :the xyz.s/t :as text)
(concept :e/t :the xyz.s/u :as natural)"#;

/// z:1 has a text and a natural; z:2 a text only.
const FACTS: &str = r#"
(assert (z:1 :a/t "one"))
(assert (z:1 :a/n 3))
(assert (z:2 :a/t "two"))
(assert (z:2 :a/s "two"))
(assert (z:1 :a/m* "m1"))
(assert (x:1 :a/s "one"))
(assert (z:2 :b/t "two"))
(assert (y:1 :c/t "one"))
(assert (y:1 :c/n 3))
(assert (y:2 :c/t "two"))
(assert (y:1 :c/title "first"))
(assert (y:2 :c/title "second"))
(assert (w:1 :d/t "dt"))
(assert (w:1 :e/t 4))
(assert (w:2 :e/t 5))"#;

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    Ok(notebook)
}

/// The select reports its first read for each subject, the one with the
/// optional fact and the one without, whatever its variables are called:
/// as the attributes, unrelated to them, swapped, or named after another
/// attribute of the same read. Before, the report looked for the first
/// read's field by position, and the merged read names its fields by the
/// claims' attributes; it now finds the field bound to the first read's
/// variable.
#[dialog_common::test]
async fn it_reports_a_required_read_beside_an_optional_one() -> Result<()> {
    let mut notebook = notebook().await?;
    let mut wrong = Vec::new();
    for select in [
        "(query (deduce (my:row :my/row* [?p ?t])) (?p :a/t ?t) (?p :a/n (option ?n)))",
        "(query (deduce (my:row :my/row* [?p ?x])) (?p :a/t ?x) (?p :a/n (option ?y)))",
        "(query (deduce (my:row :my/row* [?p ?title])) (?p :a/t ?title) (?p :a/n (option ?count)))",
        "(query (deduce (my:row :my/row* [?p ?n])) (?p :a/t ?n) (?p :a/n (option ?t)))",
        "(query (deduce (my:row :my/row* [?p ?n])) (?p :a/t ?n) (?p :a/n (option ?m)))",
        "(query (deduce (my:row :my/row* [?p ?r1])) (?p :a/t ?r1) (?p :a/n (option ?r0)))",
        "(query (deduce (my:row :my/row* [?p ?t])) (?p :a/t ?t) (?p :a/b (option ?b)))",
        "(query (deduce (my:row :my/row* [?p ?b])) (?p :a/t ?b) (?p :a/n (option ?n)) (?p :a/b (option ?t)))",
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        rows.sort();
        if said.iter().any(|said| said.refusal.is_some())
            || rows != [r#"[z:1 "one"]"#, r#"[z:2 "two"]"#]
        {
            wrong.push(format!("{select}: {rows:?} {said:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    // A required read of the same relation keeps only the subject that
    // has it, as before; and a first read of a natural beside a boolean
    // that may be missing reports the natural, not the boolean.
    let (rows, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :a/t ?t) (?p :a/n ?n))")
        .await?;
    assert_eq!(rows, [r#"{:p z:1 :t "one"}"#]);
    let (rows, _) = notebook
        .submit(
            "(query (deduce (my:row :my/row* {:p ?p :b ?b})) (?p :a/n ?b) (?p :a/b (option ?n)))",
        )
        .await?;
    assert_eq!(rows, ["{:p z:1 :b 3}"]);
    Ok(())
}

/// The field is found whatever the claims call the engine's attributes:
/// two claims that swap them, a claim whose engine attribute has another
/// name, and two claims of different domains landing in one engine
/// domain. Each select reports the first read's own value.
#[dialog_common::test]
async fn it_reports_the_first_read_whatever_the_claims_call_their_attributes() -> Result<()> {
    let mut notebook = notebook().await?;
    for (select, expected) in [
        (
            "(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :c/t ?t) (?p :c/n (option ?n)))",
            vec![r#"{:p y:1 :t "one"}"#, r#"{:p y:2 :t "two"}"#],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :n ?n})) (?p :c/n ?n) (?p :c/t (option ?t)))",
            vec!["{:p y:1 :n 3}"],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :c/title ?t) (?p :c/n (option ?x)))",
            vec![r#"{:p y:1 :t "first"}"#, r#"{:p y:2 :t "second"}"#],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :e/t ?x) (?p :d/t (option ?y)))",
            vec!["{:p w:1 :x 4}", "{:p w:2 :x 5}"],
        ),
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        rows.sort();
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// Beside a filter, an `unless` or a read of another subject, which make
/// the report read the first read's value through the row's record, the
/// select answers too, with the optional fact and without; and a
/// collection first read written with a variable answers.
#[dialog_common::test]
async fn it_reports_the_first_read_beside_a_filter_unless_or_another_subject() -> Result<()> {
    let mut notebook = notebook().await?;
    for (select, expected) in [
        (
            r#"(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :a/t ?t) (?p :a/n (option ?n)) (?t > "one"))"#,
            vec![r#"{:p z:2 :t "two"}"#],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :a/t ?t) (?p :a/n (option ?n)) (unless (?p :a/n 3)))",
            vec![r#"{:p z:2 :t "two"}"#],
        ),
        (
            r#"(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :a/t ?t) (?p :a/n (option ?n)) (unless (?p :a/s "two")))"#,
            vec![r#"{:p z:1 :t "one"}"#],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :a/t ?t) (?p :a/n (option ?n)) (?q :a/s ?t))",
            vec![r#"{:p z:1 :t "one"}"#, r#"{:p z:2 :t "two"}"#],
        ),
        (
            // `?t` is bound by the required read, so the optional read
            // of it holds only where its fact is there and equal: z:2.
            "(query (deduce (my:row :my/row* {:p ?p :t ?t})) (?p :a/t ?t) (?p :a/n (option ?n)) (?p :b/t (option ?t)))",
            vec![r#"{:p z:2 :t "two"}"#],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :m ?m})) (?p :a/m* ?m) (?p :a/n (option ?n)))",
            vec![r#"{:p z:1 :m "m1"}"#],
        ),
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{select}: {said:?}"
        );
        rows.sort();
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// A select whose first part may be missing answers as the same select
/// with that part written later does: a row for each subject, with the
/// fact or without it (#1124).
#[dialog_common::test]
async fn it_reports_a_first_read_that_may_be_missing() -> Result<()> {
    let mut notebook = notebook().await?;
    for (select, expected) in [
        (
            "(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :a/n (option ?n)) (?p :a/t ?t))",
            vec!["{:p z:1 :n 3}", "{:p z:2}"],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :n (option ?n) :b (option ?b)})) (?p :a/n (option ?n) :a/b (option ?b)) (?p :a/t ?t))",
            vec!["{:p z:1 :n 3}", "{:p z:2}"],
        ),
        (
            r#"(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :a/n (option ?n)) (?p :a/t "two"))"#,
            vec!["{:p z:2}"],
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :a/n (option ?n)) (?p :a/t ?t) (unless (?p :a/n 3)))",
            vec!["{:p z:2}"],
        ),
        ("(z:2 :a/n (option ?n))", vec!["(z:2)"]),
    ] {
        let (mut rows, said) = notebook.submit(select).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{select}: {said:?}"
        );
        rows.sort();
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// A select in which every fact read of a subject may be missing says
/// nothing of which subjects to list, whatever stands beside them, and is
/// refused in words that name the subject.
#[dialog_common::test]
fn it_refuses_a_select_that_says_not_which_subjects_to_list() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    for (select, subject) in [
        ("(?p :a/n (option ?n))", "?p"),
        ("(?p :a/n (option ?n) :a/b (option ?b))", "?p"),
        (
            "(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :a/n (option ?n)) (?p :a/b (option ?b)))",
            "?p",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :a/n (option ?n)) (?q :a/t ?t))",
            "?p",
        ),
        (
            "(query (deduce (my:row :my/row* {:q ?q :t ?t})) (?q :a/t ?t) (?p :a/n (option ?n)))",
            "?p",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :a/n (option ?n)) ({:source ?n :fallback 9} coalesce ?w))",
            "?p",
        ),
    ] {
        let checked = check(&analyzer, select);
        let refused = checked.refusals().next().map(|said| said.refusal.clone());
        assert!(
            matches!(&refused, Some(Some(Error::OnlyOptional(_, named))) if named == subject),
            "{select}: {refused:?}"
        );
    }
    Ok(())
}

/// A variable read of a sized type where it may be missing, and of the
/// open number beside it, answers the same subjects whichever read is
/// written first, with a number of a peer's that the sized type does not
/// hold among the facts (#1124).
#[dialog_common::test]
async fn it_answers_a_tie_whose_first_read_may_be_missing_beside_a_peers_number() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :a/n8 :the xyz.a/n8 :as natural8) (concept :a/n :the xyz.a/n :as natural)",
        )
        .await?;
    notebook
        .submit(
            "(assert (x:1 :a/n8 1 :a/n 1)) (assert (x:2 :a/n8 2 :a/n 2)) \
             (assert (x:3 :a/n8 3 :a/n 4)) (assert (x:5 :a/n 0))",
        )
        .await?;
    let mut changes = Changes::new();
    AttributeStatement {
        the: "xyz.a/n8".parse::<Relation>()?.into(),
        of: "x:5".parse()?,
        is: Value::UnsignedInt(300),
        cardinality: Some(Cardinality::One),
    }
    .assert(&mut changes);
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;

    for select in [
        "(query (deduce (my:row :my/row* [?q ?y])) (?q :a/n8 (option ?y)) (?q :a/n ?y))",
        "(query (deduce (my:row :my/row* [?q ?y])) (?q :a/n ?y) (?q :a/n8 (option ?y)))",
        "(query (deduce (my:row :my/row* [?q ?y])) (?q :a/n (option ?y)) (?q :a/n8 ?y))",
        "(query (deduce (my:row :my/row* [?q ?y])) (?q :a/n8 ?y) (?q :a/n (option ?y)))",
    ] {
        let (rows, said) = notebook.submit(select).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{select}: {said:?}"
        );
        let subjects: BTreeSet<&str> = rows
            .iter()
            .filter_map(|row| row.trim_matches(['(', ')', '[', ']']).split(' ').next())
            .collect();
        assert_eq!(
            subjects,
            BTreeSet::from(["x:1", "x:2"]),
            "{select}: {rows:?}"
        );
    }
    Ok(())
}
