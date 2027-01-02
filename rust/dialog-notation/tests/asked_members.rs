//! A question that names some members of a record is answered with those alone,
//! so that an answer holds what was asked for and no more.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const PEOPLE: &str = r#"(concept :g/person :the app.g/person :as {:name text :age integer})
    (concept :g/addr :the app.g/addr :as {:who text :at any :note (option text)})
    (concept :g/log :the app.g/log :as {:what text :n integer})
    (concept :g/any :the app.g/any :as any)
    (concept :g/book :the app.g.book :as {text any})
    (assert (g:1 :g/person {:name "Irakli" :age 41}))
    (assert (g:1 :g/addr {:who "I" :at {:city "SF" :zip "94"} :note "n"}))
    (assert (g:2 :g/addr {:who "J" :at {:city "LA" :zip "90"}}))
    (assert (g:1 :g/log* {:what "a" :n 1}))
    (assert (g:1 :g/log* {:what "a" :n 2}))
    (assert (g:1 :g/log* {:what "b" :n 3}))"#;

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, refused) = notebook.submit(PEOPLE).await?;
    assert!(refused.is_empty(), "{refused:?}");
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, question: &str, expected: &[&str]) -> Result<()> {
    let (rows, refused) = notebook
        .submitted(question)
        .await
        .with_context(|| question.to_string())?;
    assert!(refused.is_empty(), "{question}: {refused:?}");
    let mut rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
    rows.sort();
    assert_eq!(rows, expected, "{question}");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_with_the_members_a_question_names() -> Result<()> {
    let mut notebook = notebook().await?;
    let whole = r#"(g:1 :g/person {:age 41 :name "Irakli"})"#;
    let named = r#"(g:1 :g/person {:name "Irakli"})"#;
    for (question, expected) in [
        ("(?p :g/person {:name ?name})", named),
        ("(g:1 :g/person {:name ?name})", named),
        (
            "(?p :g/person* {:name ?name})",
            r#"(g:1 :g/person* {:name "Irakli"})"#,
        ),
        // A constant, a blank and a type name a member as a variable does.
        (r#"(?p :g/person {:name "Irakli"})"#, named),
        ("(?p :g/person {:name _})", named),
        ("(?p :g/person {:name (text ?name)})", named),
        ("(?p :g/person {:name ?name :age _})", whole),
        // `... _` asks nothing of the others.
        ("(?p :g/person {:name ?name ... _})", named),
        // What asks for all of it is answered with all of it.
        ("(?p :g/person ?person)", whole),
        ("(?p :g/person _)", whole),
        ("(?p :g/person {:name ?name ... ?rest})", whole),
    ] {
        answers(&mut notebook, question, &[expected]).await?;
    }
    Ok(())
}

/// The same of a record in a record, in a tuple and in a fact of several
/// relations, and of a member that may be missing.
#[dialog_common::test]
async fn it_answers_with_the_members_named_at_any_depth() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submitted("(assert (g:1 :g/any [{:a 1 :b 2} {:c 3 :d 4} 5]))")
        .await?;
    for (question, expected) in [
        (
            "(?p :g/addr {:at {:city ?city}})",
            &[
                r#"(g:1 :g/addr {:at {:city "SF"}})"#,
                r#"(g:2 :g/addr {:at {:city "LA"}})"#,
            ][..],
        ),
        (
            "(?p :g/addr {:who ?who :note (option ?note)})",
            &[
                r#"(g:1 :g/addr {:note "n" :who "I"})"#,
                r#"(g:2 :g/addr {:who "J"})"#,
            ],
        ),
        (
            "(g:1 :g/addr {:at ?at})",
            &[r#"(g:1 :g/addr {:at {:city "SF" :zip "94"}})"#],
        ),
        (
            "(?p :g/person {:name ?name} :g/addr {:at {:zip ?zip}})",
            &[r#"(g:1 :g/person {:name "Irakli"} :g/addr {:at {:zip "94"}})"#],
        ),
        (
            "(?p :g/any [{:a ?a} ?x _])",
            &["(g:1 :g/any [{:a 1} {:c 3 :d 4} 5])"],
        ),
        (
            "(?p :g/any [{:b ?b} ... ?x])",
            &["(g:1 :g/any [{:b 2} {:c 3 :d 4} 5])"],
        ),
    ] {
        answers(&mut notebook, question, expected).await?;
    }
    Ok(())
}

/// A key of a collection is a part of the answer, and a record under it is
/// shown by the members the question names.
#[dialog_common::test]
async fn it_answers_with_the_members_named_of_an_entry() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submitted(r#"(assert (g:1 :g/book* {"k" {:a 1 :b 2}}))"#)
        .await?;
    for (question, expected) in [
        (
            "(?p :g/book* {?at ?x})",
            r#"(g:1 :g/book* {"k" {:a 1 :b 2}})"#,
        ),
        (
            "(?p :g/book* {?at {:a ?a}})",
            r#"(g:1 :g/book* {"k" {:a 1}})"#,
        ),
        (
            r#"(?p :g/book* {"k" {:b ?b}})"#,
            r#"(g:1 :g/book* {"k" {:b 2}})"#,
        ),
    ] {
        answers(&mut notebook, question, &[expected]).await?;
    }
    Ok(())
}

/// Two records that differ in what the question does not name are one answer.
#[dialog_common::test]
async fn it_gives_equal_answers_once() -> Result<()> {
    let mut notebook = notebook().await?;
    answers(
        &mut notebook,
        "(?p :g/log* {:what ?what})",
        &[
            r#"(g:1 :g/log* {:what "a"})"#,
            r#"(g:1 :g/log* {:what "b"})"#,
        ],
    )
    .await?;
    answers(
        &mut notebook,
        "(?p :g/log* {:what ?what :n _})",
        &[
            r#"(g:1 :g/log* {:n 1 :what "a"})"#,
            r#"(g:1 :g/log* {:n 2 :what "a"})"#,
            r#"(g:1 :g/log* {:n 3 :what "b"})"#,
        ],
    )
    .await
}

/// An open question gives its answers again when one of them moves, and not
/// when a member it does not name does.
#[dialog_common::test]
async fn it_keeps_the_members_named_current() -> Result<()> {
    let mut notebook = notebook().await?;
    let live = Live::new(notebook.branch.clone());
    let question = "(g:1 :g/person {:name ?name})";
    let mut standing = live.standing(notebook.select(question)?)?;
    let said = |answers: Option<Vec<dialog_notation::Syntax>>| {
        answers.map(|rows| rows.iter().map(ToString::to_string).collect::<Vec<_>>())
    };
    let first = said(standing.poll(&notebook.operator).await?);
    let irakli = r#"(g:1 :g/person {:name "Irakli"})"#;
    assert_eq!(first, Some(vec![irakli.to_string()]));
    notebook
        .submitted(r#"(assert (g:1 :g/person {:name "Irakli" :age 42}))"#)
        .await?;
    assert_eq!(said(standing.poll(&notebook.operator).await?), None);
    notebook
        .submitted(r#"(assert (g:1 :g/person {:name "Ada" :age 42}))"#)
        .await?;
    let ada = r#"(g:1 :g/person {:name "Ada"})"#;
    assert_eq!(
        said(standing.poll(&notebook.operator).await?),
        Some(vec![ada.to_string()])
    );
    Ok(())
}

/// Several rows too, whichever of them moved: a row that is read again comes
/// in another place, which is no news.
#[dialog_common::test]
async fn it_tells_of_several_rows_only_what_it_shows() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submitted(
            r#"(assert (g:2 :g/person {:name "Ada" :age 36}))
               (assert (g:3 :g/person {:name "Bo" :age 50}))"#,
        )
        .await?;
    let live = Live::new(notebook.branch.clone());
    let mut standing = live.standing(notebook.select("(?p :g/person {:name ?name})")?)?;
    for (write, expected) in [
        ("", Some(vec!["Ada", "Bo", "Irakli"])),
        (r#"(assert (g:1 :g/person {:name "Irakli" :age 42}))"#, None),
        (r#"(assert (g:2 :g/person {:name "Ada" :age 37}))"#, None),
        (
            r#"(assert (g:1 :g/person {:name "Iri" :age 42}))"#,
            Some(vec!["Ada", "Bo", "Iri"]),
        ),
        (
            r#"(assert (g:4 :g/person {:name "Di" :age 1}))"#,
            Some(vec!["Ada", "Bo", "Di", "Iri"]),
        ),
        (
            r#"(retract (g:3 :g/person {:name "Bo" :age 50}))"#,
            Some(vec!["Ada", "Di", "Iri"]),
        ),
    ] {
        if !write.is_empty() {
            notebook.submitted(write).await?;
        }
        let told = standing.poll(&notebook.operator).await?.map(|rows| {
            let mut names: Vec<String> = rows
                .iter()
                .map(|row| row.to_string().split('"').nth(1).unwrap_or("").to_string())
                .collect();
            names.sort();
            names
        });
        let expected = expected.map(|names| names.into_iter().map(String::from).collect());
        assert_eq!(told, expected, "{write}");
    }
    Ok(())
}

/// A rule reads what it read: a record that it takes whole holds every member.
#[dialog_common::test]
async fn it_leaves_what_a_rule_reads_as_it_was() -> Result<()> {
    let mut notebook = notebook().await?;
    answers(
        &mut notebook,
        "(query (deduce (?p :my/copy ?person)) (?p :g/person ?person) (?p :g/person {:name _}))",
        &[r#"(g:1 :my/copy {:age 41 :name "Irakli"})"#],
    )
    .await
}
