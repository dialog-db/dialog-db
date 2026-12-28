//! An optional read in a layer another premise binds, `(?d :doc/note
//! (option ?n) :in ?l)` beside `(?d :doc/shared* ?l)`: an entity with no
//! value in that layer keeps its row, whatever else the body reads, in any
//! order of the premises (#1331). Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::Error;
use dialog_notation::apply::Writer;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// `doc:1` is shared with a layer that holds its note, `doc:2` with one
/// that holds none of its, `doc:3` with an entity no layer has the name of,
/// `doc:4` with a layer its note is not in, and `doc:5` with one of the two
/// that hold a note of it. `:doc/lent*` holds the same as `:doc/shared*`,
/// derived, and `:doc/memo` as the primary's `:doc/note`, concluded in the
/// primary, so `doc:5` alone has a memo in the layer it is shared with.
const DOCUMENTS: &str = r#"
(concept :doc/title :the app.doc/title :as text)
(concept :doc/shared :the app.doc/shared :as entity)
(concept :doc/pick :the app.doc/pick :as entity)
(concept :doc/lent :the app.doc/lent :as entity)
(concept :doc/note :the app.doc/note :as text)
(concept :doc/memo :the app.doc/memo :as text)
(rule (deduce (?d :doc/lent* ?l)) (?d :doc/shared* ?l))
(rule (deduce (?d :doc/memo ?n)) (?d :doc/note ?n))
(assert (doc:1 :doc/title "one")) (assert (doc:1 :doc/shared* :session))
(assert (doc:1 :doc/pick :session)) (assert (doc:1 :doc/note "hello" :in :session))
(assert (doc:2 :doc/title "two")) (assert (doc:2 :doc/shared* :session))
(assert (doc:2 :doc/pick :session))
(assert (doc:3 :doc/title "three")) (assert (doc:3 :doc/shared* memory:none))
(assert (doc:3 :doc/pick memory:none))
(assert (doc:4 :doc/title "four")) (assert (doc:4 :doc/shared* :memory))
(assert (doc:4 :doc/pick :memory)) (assert (doc:4 :doc/note "elsewhere" :in :session))
(assert (doc:5 :doc/title "five")) (assert (doc:5 :doc/shared* :memory))
(assert (doc:5 :doc/pick :memory)) (assert (doc:5 :doc/note "there" :in :memory))
(assert (doc:5 :doc/note "here" :in :session))
"#;

/// The six orders of three premises.
fn orders(premises: [&str; 3]) -> Vec<String> {
    [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ]
    .iter()
    .map(|order| order.map(|at| premises[at]).join(" "))
    .collect()
}

/// Every read of the layer beside every read of the note, in every order:
/// a concept of the premises and a rule of them both keep each document,
/// `doc:1` and `doc:5` alone with the note of their layer.
async fn keeps_every_document<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    notebook.submit(DOCUMENTS).await?;
    let mut wrong = Vec::new();
    let mut at = 0;
    for layer in [
        "(?d :doc/shared* ?l)",
        "(?d :doc/pick ?l)",
        "(?d :doc/lent* ?l)",
    ] {
        for note in ["note", "memo"] {
            let of_session = if note == "memo" { "" } else { " :n \"hello\"" };
            let note = format!("(?d :doc/{note} (option ?n) :in ?l)");
            for body in orders(["(?d :doc/title ?t)", layer, &note]) {
                at += 1;
                let rows = match notebook
                    .submit(&format!(
                        "(concept :row/r{at} :the demo.row/r{at} :as {{:l entity :n (option text) :t text}})
                         (rule (deduce (?d :row/r{at}* {{:l ?l :t ?t :n (option ?n)}})) {body})
                         (select (?d :row/r{at}* ?r))"
                    ))
                    .await
                {
                    Ok((rows, _)) => rows,
                    Err(error) => vec![format!("{error:#}")],
                };
                let expected: Vec<String> = [
                    ("doc:1", ":session", of_session, "one"),
                    ("doc:2", ":session", "", "two"),
                    ("doc:3", "memory:none", "", "three"),
                    ("doc:4", ":memory", "", "four"),
                    ("doc:5", ":memory", " :n \"there\"", "five"),
                ]
                .map(|(doc, layer, note, title)| {
                    format!("({doc} :row/r{at}* {{:l {layer}{note} :t \"{title}\"}})")
                })
                .into();
                if rows != expected {
                    wrong.push(format!("concept {body}: {rows:?}"));
                }
                let rows = match notebook
                    .submit(&format!(
                        "(concept :seen/s{at} :the app.seen/s{at} :as text)
                         (rule (deduce (?d :seen/s{at}* ?t)) {body})
                         (select (?d :seen/s{at}* ?t))"
                    ))
                    .await
                {
                    Ok((rows, _)) => rows,
                    Err(error) => vec![format!("{error:#}")],
                };
                if rows.len() != 5 {
                    wrong.push(format!("rule {body}: {rows:?}"));
                }
            }
        }
    }
    // A name no layer has, bound by an equality or written in place.
    for note in ["note", "memo"] {
        let bound = format!("(?d :doc/{note} (option ?n) :in ?l)");
        let mut bodies = orders(["(?d :doc/title ?t)", "(?l = memory:none)", &bound]);
        bodies.push(format!(
            "(?d :doc/title ?t) (?d :doc/{note} (option ?n) :in memory:none)"
        ));
        for body in bodies {
            at += 1;
            let rows = match notebook
                .submit(&format!(
                    "(concept :row/r{at} :the demo.row/r{at} :as {{:n (option text) :t text}})
                     (rule (deduce (?d :row/r{at}* {{:t ?t :n (option ?n)}})) {body})
                     (select (?d :row/r{at}* ?r))"
                ))
                .await
            {
                Ok((rows, _)) => rows,
                Err(error) => vec![format!("{error:#}")],
            };
            if rows.len() != 5
                || rows
                    .iter()
                    .any(|row| row.contains(" :n ") || row.contains("{:n "))
            {
                wrong.push(format!("concept {body}: {rows:?}"));
            }
        }
    }
    // Two reads of one optional value: what the second holds in another layer
    // does not say the value is there. One document or all of them, so the
    // engine probes the reads as well as merging them.
    notebook
        .submit(
            r#"(concept :doc/aside :the app.doc/aside :as text)
               (assert (doc:4 :doc/aside "elsewhere" :in :session))"#,
        )
        .await?;
    let read = "(?d :doc/note (option ?n) :in ?l) (?d :doc/aside (option ?n) :in ?l)";
    for (title, kept) in [("?t", 3), ("\"four\"", 1)] {
        at += 1;
        let body = format!("(?d :doc/title {title}) (?d :doc/shared* ?l) {read}");
        let rows = match notebook
            .submit(&format!(
                "(concept :row/r{at} :the demo.row/r{at} :as {{:l entity :n (option text)}})
                 (rule (deduce (?d :row/r{at}* {{:l ?l :n (option ?n)}})) {body})
                 (select (?d :row/r{at}* ?r))"
            ))
            .await
        {
            Ok((rows, _)) => rows,
            Err(error) => vec![format!("{error:#}")],
        };
        if rows.len() != kept || !rows.iter().any(|row| row.starts_with("(doc:4 ")) {
            wrong.push(format!("concept {body}: {rows:?}"));
        }
    }
    // Two reads of different optional values in one layer, in every order:
    // each document is kept, with what its own layer holds of either.
    notebook
        .submit(r#"(assert (doc:2 :doc/aside "margin" :in :session))"#)
        .await?;
    for body in orders([
        "(?d :doc/shared* ?l)",
        "(?d :doc/note (option ?n) :in ?l)",
        "(?d :doc/aside (option ?a) :in ?l)",
    ]) {
        at += 1;
        notebook
            .submit(&format!(
                "(concept :row/r{at} :the demo.row/r{at} :as {{:a (option text) :l entity :n (option text)}})
                 (rule (deduce (?d :row/r{at}* {{:l ?l :n (option ?n) :a (option ?a)}})) {body})"
            ))
            .await?;
        let expected: Vec<String> = [
            ("doc:1", "{:l :session :n \"hello\"}"),
            ("doc:2", "{:a \"margin\" :l :session}"),
            ("doc:3", "{:l memory:none}"),
            ("doc:4", "{:l :memory}"),
            ("doc:5", "{:l :memory :n \"there\"}"),
        ]
        .map(|(doc, row)| format!("({doc} :row/r{at}* {row})"))
        .into();
        // Of every document, and of each alone.
        let mut asked = vec![("?d".to_string(), expected.clone())];
        for (doc, row) in (1..).zip(expected) {
            asked.push((format!("doc:{doc}"), vec![row]));
        }
        for (subject, expected) in asked {
            let rows = match notebook
                .submit(&format!("(select ({subject} :row/r{at}* ?r))"))
                .await
            {
                Ok((rows, _)) => rows,
                Err(error) => vec![format!("{error:#}")],
            };
            if rows != expected {
                wrong.push(format!("concept {body} of {subject}: {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A layer that only two optional reads name is refused in the same words in
/// every order, by a deduction, an effect and a concept. A third premise that
/// binds it, or a variable for each, is not (#1929).
#[dialog_common::test]
async fn it_refuses_a_layer_only_optional_reads_name() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DOCUMENTS).await?;
    let title = "(?d :doc/title ?t)";
    for tied in [false, true] {
        let note = "(?d :doc/note (option ?n) :in ?l)";
        let memo = match tied {
            true => "(?d :doc/memo (option ?m) :in ?k)",
            false => "(?d :doc/memo (option ?m) :in ?l)",
        };
        let bodies = match tied {
            true => orders([title, &format!("{note} (?l = ?k)"), memo]),
            false => orders([title, note, memo]),
        };
        let mut said = BTreeSet::new();
        for body in bodies {
            for form in [
                format!(
                    "(concept :row/r :the demo.row/r :as {{:m (option text) :n (option text) :t text}})
                     (rule (deduce (?d :row/r* {{:t ?t :n (option ?n) :m (option ?m)}})) {body})"
                ),
                format!("(rule (deduce (?d :doc/memo ?t)) {body})"),
                format!("(induce {{:when #{{{body}}} :assert #{{(?d :doc/memo ?t)}}}})"),
            ] {
                let error = match notebook.submit(&form).await {
                    Ok(answered) => panic!("{form}: {answered:?}"),
                    Err(error) => error,
                };
                let Some(Error::SharedOptional(shared, first, second)) = error.downcast_ref()
                else {
                    panic!("{form}: {error:#}");
                };
                assert_eq!([first, second], ["app.doc/memo", "app.doc/note"], "{form}");
                said.insert(shared.clone());
            }
        }
        assert_eq!(said.len(), 1, "{said:?}");
        let shared = said.first().expect("a refusal");
        assert_eq!(shared, if tied { ":in ?k" } else { ":in ?l" });
    }
    for (at, body) in [
        "(?d :doc/note (option ?n) :in ?l) (?d :doc/memo (option ?m) :in ?l) (?d :doc/shared* ?l)",
        "(?d :doc/note (option ?n) :in ?l) (?d :doc/memo (option ?m) :in ?k)",
    ]
    .iter()
    .enumerate()
    {
        let (rows, _) = notebook
            .submit(&format!(
                "(concept :row/r{at} :the demo.row/r{at} :as {{:m (option text) :n (option text) :t text}})
                 (rule (deduce (?d :row/r{at}* {{:t ?t :n (option ?n) :m (option ?m)}})) {title} {body})
                 (select (?d :row/r{at}* ?r))"
            ))
            .await?;
        let documents: BTreeSet<_> = rows
            .iter()
            .filter_map(|row| row.split_once(' '))
            .map(|(doc, _)| doc)
            .collect();
        assert_eq!(documents.len(), 5, "{body}: {rows:?}");
    }
    Ok(())
}

/// The program of #1628: a document with a note in the session and an aside in
/// memory answered the one or the other by which read was written first. It is
/// refused in every order, and nothing is written.
#[dialog_common::test]
async fn it_refuses_a_note_and_an_aside_in_a_layer_neither_has_to_say() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :doc/title :the app.doc/title :as text)
               (concept :doc/note :the app.doc/note :as text)
               (concept :doc/aside :the app.doc/aside :as text)
               (concept :row/r :the app.row/r :as {:a (option text) :n (option text)})
               (assert (doc:1 :doc/title "one")) (assert (doc:1 :doc/note "s1" :in :session))
               (assert (doc:4 :doc/title "four")) (assert (doc:4 :doc/note "s4" :in :session))
               (assert (doc:4 :doc/aside "am4"))"#,
        )
        .await?;
    let before = notebook.branch.revision();
    for body in orders([
        "(?d :doc/title ?t)",
        "(?d :doc/note (option ?n) :in ?l)",
        "(?d :doc/aside (option ?a) :in ?l)",
    ]) {
        let rule = format!("(rule (deduce (?d :row/r* {{:n (option ?n) :a (option ?a)}})) {body})");
        let Err(error) = notebook.submit(&rule).await else {
            panic!("{rule} is taken");
        };
        let Some(Error::SharedOptional(layer, first, second)) = error.downcast_ref() else {
            panic!("{rule}: {error:#}");
        };
        assert_eq!(
            [layer, first, second],
            [":in ?l", "app.doc/aside", "app.doc/note"],
            "{rule}"
        );
    }
    assert_eq!(notebook.branch.revision(), before);
    Ok(())
}

/// One optional read whose layer nothing else names reads the fact of each
/// layer, says which layer that is, and answers the same in every order.
#[dialog_common::test]
async fn it_answers_one_optional_read_in_a_free_layer_the_same_in_every_order() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DOCUMENTS).await?;
    let mut said = BTreeSet::new();
    let premises = [
        "(?d :doc/title ?t)",
        "(?d :doc/note (option ?n) :in ?l)",
        "(?d :doc/pick ?p)",
    ];
    for (at, body) in orders(premises).into_iter().enumerate() {
        let (mut rows, _) = notebook
            .submit(&format!(
                "(concept :row/r{at} :the demo.row/r{at}
                   :as {{:l (option entity) :n (option text) :p entity :t text}})
                 (rule (deduce (?d :row/r{at}* {{:t ?t :n (option ?n) :l (option ?l) :p ?p}})) {body})
                 (select (?d :row/r{at}* ?r))"
            ))
            .await?;
        rows.sort();
        // The fifth document has a note in each of two layers.
        assert_eq!(rows.len(), 6, "{body}: {rows:?}");
        let relation = format!(":row/r{at}*");
        said.insert(
            rows.iter()
                .map(|row| row.replace(&relation, ":row/r*"))
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(said.len(), 1, "{said:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_document_with_no_note_in_its_layer_on_a_volatile_branch() -> Result<()> {
    keeps_every_document(Notebook::open().await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_keeps_a_document_with_no_note_in_its_layer_on_a_volatile_branch`
/// covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_document_with_no_note_in_its_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    keeps_every_document(Notebook::on(session, branch)?).await
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
