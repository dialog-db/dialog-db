//! Which layer a premise of a definition reads: the one it names, any
//! where it says `:in _`, the channel for a `!`, and the primary,
//! `:memory`, where it says nothing, whatever reads the definition (#1261).
//! What a definition concludes is in the primary where its head names no
//! layer, and a read `:in` one finds what is concluded there beside what is
//! stored. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;
use dialog_notation::apply::Writer;
use dialog_notation::view::shape::ShapeError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

/// What `text` answers, or what it is refused with.
async fn answers<E: Writer>(notebook: &mut Notebook<E>, text: &str) -> Result<Vec<String>> {
    let (rows, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{text}: {diagnostics:?}");
    Ok(rows)
}

/// A name in the primary and in the session, the session's the newer, and
/// a thing only the session names. `:c/wide*` reads its member written
/// `:in _`, and `:c/nested*` reads `:c/wide*`.
const WIDE: &str = r#"
(concept :n/name :the app.n/name :as text)
(concept :c/wide :the demo.c/wide :as {:v text})
(rule (deduce (?t :c/wide* {:v ?v})) (?t :n/name ?v :in _))
(concept :c/nested :the demo.c/nested :as {:v any})
(rule (deduce (?t :c/nested* {:v ?v})) (?t :c/wide* {:v ?v}))
(assert (t:1 :n/name "memory")) (assert (t:2 :n/name "alone"))"#;

async fn reads_every_layer_where_a_premise_says_so<E: Writer>(
    mut notebook: Notebook<E>,
) -> Result<()> {
    notebook.submit(WIDE).await?;
    notebook
        .submit(
            r#"(assert (t:1 :n/name "session" :in :session))
               (assert (t:3 :n/name "only" :in :session))"#,
        )
        .await?;
    for concept in ["wide", "nested"] {
        for read in ["", ":in :memory", ":in _"] {
            let select = format!("(select (?t :c/{concept}* {{:v ?v}} {read}))");
            assert_eq!(
                answers(&mut notebook, &select).await?,
                [
                    format!(r#"(t:1 :c/{concept}* {{:v "memory"}})"#),
                    format!(r#"(t:1 :c/{concept}* {{:v "session"}})"#),
                    format!(r#"(t:2 :c/{concept}* {{:v "alone"}})"#),
                    format!(r#"(t:3 :c/{concept}* {{:v "only"}})"#),
                ],
                "{select}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_every_layer_where_a_premise_says_so_on_a_volatile_branch() -> Result<()> {
    reads_every_layer_where_a_premise_says_so(Notebook::open().await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_reads_every_layer_where_a_premise_says_so_on_a_volatile_branch`
/// covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_every_layer_where_a_premise_says_so_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    reads_every_layer_where_a_premise_says_so(Notebook::on(session, branch)?).await
}

/// One thing named in the primary, the session and the channel, tagged once
/// in the primary and twice in the session, and one only the session names.
/// A `:probe/go!` writes down what each concept answers while the channel
/// holds the name sent beside it.
const PLACES: &str = r#"
(concept :n/kind :the app.n/kind :as text)
(concept :n/name :the app.n/name :as text)
(concept :n/tag :the app.n/tag :as text)
(concept :probe/go :the app.probe/go :as text)
(concept :seen/plain :the app.seen/plain :as text)
(concept :seen/sent :the app.seen/sent :as text)
(concept :seen/tags :the app.seen/tags :as natural)
(concept :seen/unnamed :the app.seen/unnamed :as text)
(concept :c/plain :the demo.c/plain :as {:v text})
(rule (deduce (?t :c/plain* {:v ?v})) (?t :n/name ?v))
(concept :c/sent :the demo.c/sent :as {:v text})
(rule (deduce (?t :c/sent* {:v ?v})) (?t :n/name! ?v))
(concept :c/tags :the demo.c/tags :as {:v natural})
(rule (deduce (?t :c/tags* {:v ?v})) (?t :n/kind _) (?t :n/tag* ?each) (?v = (count ?each)))
(concept :c/unnamed :the demo.c/unnamed :as {:v text})
(rule (deduce (?t :c/unnamed* {:v ?v})) (?t :n/kind ?v) (unless (?t :n/name _)))
(induce {:when #{(_ :probe/go! _) (?t :c/plain* {:v ?v})} :assert #{(?t :seen/plain* ?v)}})
(induce {:when #{(_ :probe/go! _) (?t :c/sent* {:v ?v})} :assert #{(?t :seen/sent* ?v)}})
(induce {:when #{(_ :probe/go! _) (?t :c/tags* {:v ?v})} :assert #{(?t :seen/tags* ?v)}})
(induce {:when #{(_ :probe/go! _) (?t :c/unnamed* {:v ?v})} :assert #{(?t :seen/unnamed* ?v)}})
(assert (t:1 :n/kind "one")) (assert (t:2 :n/kind "two"))
(assert (t:1 :n/name "memory")) (assert (t:1 :n/tag* "a"))"#;

/// The maintainer's rule: a premise that names no layer reads `:memory`,
/// and one written with `!` the channel, plain, folded and under `unless`,
/// whether a `select` or a rule reads the definition.
#[dialog_common::test]
async fn it_reads_the_primary_where_a_premise_names_no_layer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(PLACES).await?;
    notebook
        .submit(
            r#"(assert (t:1 :n/name "session" :in :session))
               (assert (t:2 :n/name "session" :in :session))
               (assert (t:1 :n/tag* "b" :in :session)) (assert (t:1 :n/tag* "c" :in :session))"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (t:1 :n/name! "channel")) (assert (p:1 :probe/go! "now"))"#)
        .await?;
    for (read, expected) in [
        ("plain", vec![r#"(t:1 :c/plain* {:v "memory"})"#]),
        ("sent", vec![]),
        (
            "tags",
            vec!["(t:1 :c/tags* {:v 1})", "(t:2 :c/tags* {:v 0})"],
        ),
        ("unnamed", vec![r#"(t:2 :c/unnamed* {:v "two"})"#]),
    ] {
        let select = format!("(select (?t :c/{read}* {{:v ?v}}))");
        assert_eq!(answers(&mut notebook, &select).await?, expected, "{select}");
    }
    for (seen, expected) in [
        ("plain", vec![r#"(t:1 :seen/plain* "memory")"#]),
        ("sent", vec![r#"(t:1 :seen/sent* "channel")"#]),
        ("tags", vec!["(t:1 :seen/tags* 1)", "(t:2 :seen/tags* 0)"]),
        ("unnamed", vec![r#"(t:2 :seen/unnamed* "two")"#]),
    ] {
        let select = format!("(select (?t :seen/{seen}* ?v))");
        assert_eq!(answers(&mut notebook, &select).await?, expected, "{select}");
    }
    Ok(())
}

/// A relation a claim stores and a rule concludes into, read `:in` the
/// session, answers what is stored there and nothing concluded in the
/// primary; read `:in :memory`, `:in _`, in each layer or in none, both.
#[dialog_common::test]
async fn it_finds_what_is_concluded_in_the_primary_there() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :n/name :the app.n/name :as text)
               (concept :n/alias :the app.n/alias :as text)
               (rule (deduce (?t :n/name* ?v)) (?t :n/alias* ?v))
               (rule (deduce (?t :n/name* ?v)) (?t :n/alias* ?v :in :session))
               (assert (t:1 :n/name* "stored")) (assert (t:1 :n/alias* "derived"))"#,
        )
        .await?;
    notebook
        .submit(
            r#"(assert (t:1 :n/name* "beside" :in :session))
               (assert (t:1 :n/alias* "from session" :in :session))"#,
        )
        .await?;
    let row = |value: &str| format!(r#"(t:1 :n/name* "{value}")"#);
    for (read, expected) in [
        ("", vec!["derived", "from session", "stored"]),
        (":in :memory", vec!["derived", "from session", "stored"]),
        (":in _", vec!["beside", "derived", "from session", "stored"]),
        (":in :session", vec!["beside"]),
    ] {
        let select = format!("(select (?t :n/name* ?v {read}))");
        let expected: Vec<String> = expected.into_iter().map(row).collect();
        assert_eq!(answers(&mut notebook, &select).await?, expected, "{select}");
    }
    assert_eq!(
        answers(&mut notebook, "(select (?t :n/name* ?v :in ?l))")
            .await?
            .len(),
        4,
        "each fact in its layer, stored or concluded"
    );
    Ok(())
}

/// A read in a layer another premise binds finds what that layer holds, what
/// is concluded in the primary where it is the one bound, in every order of
/// the premises and under `unless` as well. A variable equal to a constant is
/// that constant, so `(?l = :memory)` makes the read one `:in :memory`.
#[dialog_common::test]
async fn it_finds_what_is_concluded_in_a_bound_layer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :n/name :the app.n/name :as text)
               (concept :n/alias :the app.n/alias :as text)
               (concept :n/at :the app.n/at :as entity)
               (rule (deduce (?t :n/name* ?v)) (?t :n/alias* ?v))
               (assert (t:1 :n/name* "stored")) (assert (t:1 :n/alias* "derived"))
               (assert (t:1 :n/at* :memory)) (assert (t:1 :n/at* :session))"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (t:1 :n/name* "beside" :in :session))"#)
        .await?;
    let (at, read) = ("(?t :n/at* ?l)", "(?t :n/name* ?v :in ?l)");
    for (relation, body, expected) in [
        (
            "a",
            format!("{at} {read}"),
            vec!["beside", "derived", "stored"],
        ),
        (
            "b",
            format!("{read} {at}"),
            vec!["beside", "derived", "stored"],
        ),
        (
            "c",
            format!("(?l = :memory) {read}"),
            vec!["derived", "stored"],
        ),
        (
            "d",
            format!("{read} (?l = :memory)"),
            vec!["derived", "stored"],
        ),
        (
            "e",
            r#"(?t :n/alias* ?v) (?t :n/at* ?l) (unless (?t :n/name* ?v :in ?l))"#.into(),
            vec!["derived"],
        ),
    ] {
        notebook
            .submit(&format!(
                "(concept :s/{relation} :the app.s/{relation} :as text) (rule (deduce (?t :s/{relation}* ?v)) {body})"
            ))
            .await?;
        let rows = answers(&mut notebook, &format!("(select (?t :s/{relation}* ?v))")).await?;
        let expected: Vec<String> = expected
            .iter()
            .map(|value| format!(r#"(t:1 :s/{relation}* "{value}")"#))
            .collect();
        assert_eq!(rows, expected, "{body}");
    }
    Ok(())
}

/// A layer tied to `:memory` reads as `:in :memory` does, what is derived
/// with what is stored, in every order of the premises, through a second
/// variable and where the read's own layer is the one written first.
#[dialog_common::test]
async fn it_finds_what_is_derived_in_a_layer_tied_to_the_primary() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :n/name :the app.n/name :as text)
               (concept :n/alias :the app.n/alias :as text)
               (rule (deduce (?t :n/name* ?v)) (?t :n/alias* ?v))
               (assert (t:1 :n/name* "stored")) (assert (t:1 :n/alias* "derived"))"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (t:1 :n/name* "beside" :in :session))"#)
        .await?;
    let read = "(?t :n/name* ?v :in ?l)";
    let mut bodies = Vec::new();
    for (first, second) in [(0, 1), (1, 0)] {
        let premises = ["(?l = :memory)", read];
        bodies.push([premises[first], premises[second]].join(" "));
    }
    for tie in ["(?l = ?m)", "(?m = ?l)"] {
        let premises = ["(?m = :memory)", tie, read];
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            bodies.push(order.map(|at| premises[at]).join(" "));
        }
    }
    let mut differing = Vec::new();
    for (at, body) in bodies.iter().enumerate() {
        notebook
            .submit(&format!(
                "(concept :s/r{at} :the app.s/r{at} :as text) (rule (deduce (?t :s/r{at}* ?v)) {body})"
            ))
            .await?;
        let rows = answers(&mut notebook, &format!("(select (?t :s/r{at}* ?v))")).await?;
        let expected = ["derived", "stored"].map(|value| format!(r#"(t:1 :s/r{at}* "{value}")"#));
        if rows != expected {
            differing.push((body, rows));
        }
    }
    assert!(differing.is_empty(), "{differing:#?}");
    Ok(())
}

/// The second case of #1261: a rule beside a fold answers as the rule with
/// the fold written out does, in each way of placing the fact folded.
#[dialog_common::test]
async fn it_answers_a_rule_beside_a_fold_as_one_beside_its_value() -> Result<()> {
    for (placed, stored, expected) in [
        ("", "", 1),
        ("", ":in :session", 0),
        (":in :session", ":in :session", 1),
        (":in :session", "", 0),
    ] {
        for fold in [
            "(rule (deduce (?f :k/m* ?n)) (?f :k/k* _) (?f :k/k* ?each) (?n = (count ?each)))",
            "(rule (deduce (?f :k/m* 1)) (?f :k/k* 7))",
        ] {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(&format!(
                    r#"(concept :k/s :the app.k/s :as natural)
                       (concept :k/k :the app.k/k :as natural)
                       (concept :k/m :the app.k/m :as natural)
                       (concept :k/w :the app.k/w :as text)
                       (rule (deduce (?f :k/k* ?t)) (?f :k/s* ?t {placed}))
                       {fold}
                       (rule (deduce (?f :k/w* "W")) (?f :k/s* ?t {placed}) (?f :k/m* 1))
                       (assert (b:1 :k/s* 7 {stored}))"#
                ))
                .await?;
            let rows = answers(&mut notebook, "(select (?f :k/w* ?n))").await?;
            assert_eq!(rows.len(), expected, "{placed} {stored} {fold}: {rows:?}");
            let bound = answers(&mut notebook, "(select (?f :k/w* ?n :in ?l))").await?;
            assert_eq!(bound, rows, "{placed} {stored} {fold}, the layer bound");
        }
    }
    Ok(())
}

/// A relation only a view concludes, read `:in` a layer, is refused where it
/// is written, and nothing of its document is written. A concept's is read
/// in one as any relation is: in the primary, where its head names none.
#[dialog_common::test]
async fn it_refuses_a_read_of_a_view_in_a_layer() -> Result<()> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook.submit(WIDE).await?;
    notebook
        .submit(
            "(concept :v/card :the app.v/card :as {:html any})
             (view/html (?t :v/card ?h) (?t :n/name ?v) (?h = [:li ?v]))",
        )
        .await?;
    for (read, layer) in [
        ("(select (?t :v/card {:html ?h} :in :session))", ":session"),
        ("(select (?t :v/card {:html ?h} :in :channel))", ":channel"),
    ] {
        let refused = notebook
            .submit(&format!(r#"(assert (t:9 :n/name "beside")) {read}"#))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            match &refused {
                Err(Ok(Error::InNoLayer(_, at))) => at == layer,
                Err(Ok(Error::Shape(ShapeError::InNoLayer { layer: at, .. }))) => at == layer,
                _ => false,
            },
            "{read}: {refused:?}"
        );
        let held = answers(&mut notebook, "(select (t:9 :n/name ?v :in _))").await?;
        assert!(held.is_empty(), "{read}: nothing is written: {held:?}");
    }
    for (read, expected) in [
        ("(select (?t :c/wide* {:v ?v} :in :session))", 0),
        ("(select (?t :c/wide* {:v ?v} :in :memory))", 2),
        ("(select (?t :c/wide* {:v ?v} :in ?l))", 2),
        (
            "(select {:t ?t :v ?v} (?t :n/name ?v) (unless (?t :c/wide* {:v ?v} :in :session)))",
            2,
        ),
        (
            "(select {:t ?t :v ?v} (?t :n/name ?v) (unless (?t :c/wide* {:v ?v} :in :memory)))",
            0,
        ),
    ] {
        let rows = answers(&mut notebook, read).await?;
        assert_eq!(rows.len(), expected, "{read}: {rows:?}");
    }
    Ok(())
}
