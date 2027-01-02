//! R45 (the maintainer, 2026-12-19): a read `:in ?layer`, with `?layer`
//! bound by nothing else, reads one value a layer, so it is many values a
//! subject though its relation has no `*`; with the layer bound, or
//! `:in :session`, it is one. `:in _` reads as such a `?layer` does. Every form the check accepts answers on a real branch, and a
//! single-valued place fed by the many-valued read is refused at the
//! check with R11's `ShapeError::Undetermined`, naming the remedies.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::Error;
use dialog_notation::view::shape::ShapeError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A title, an unstarred claim, written into the primary and the session.
const TITLES: &str = r#"(concept :todo/title :the app.todo/title :as text)
(assert (todo:1 :todo/title "memory"))
(assert (todo:1 :todo/title "session" :in :session))"#;

/// A notebook holding [`TITLES`].
async fn titled() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(TITLES).await?;
    Ok(notebook)
}

/// What `text`, beside the claim, answers on a notebook holding
/// [`TITLES`], sorted.
async fn answered(text: &str) -> Result<Vec<String>> {
    let mut notebook = titled().await?;
    let mut rows = notebook
        .submit(&format!(
            "(concept :todo/title :the app.todo/title :as text) {text}"
        ))
        .await?
        .0;
    rows.sort();
    Ok(rows)
}

/// The layer free: a select answers one row a layer, beside another
/// premise too, and a starred concept one record a layer, with the layer
/// in its head or not.
#[dialog_common::test]
async fn it_reads_one_value_a_layer_where_the_layer_is_free() -> Result<()> {
    assert_eq!(
        answered("(?t :todo/title ?x :in ?layer)").await?,
        [
            r#"(todo:1 :todo/title "memory")"#,
            r#"(todo:1 :todo/title "session")"#
        ]
    );
    assert_eq!(
        answered(
            "(concept :todo/titles :the app.todo/titles :as {:title text})
             (rule (deduce (?t :todo/titles* {:title ?x})) (?t :todo/title ?x :in ?layer))
             (?t :todo/titles* {:title ?x})"
        )
        .await?,
        [
            r#"(todo:1 :todo/titles* {:title "memory"})"#,
            r#"(todo:1 :todo/titles* {:title "session"})"#
        ]
    );
    assert_eq!(
        answered(
            "(concept :todo/titled :the app.todo/titled :as {:layer any :title text})
             (rule (deduce (?t :todo/titled* {:title ?x :layer ?layer})) (?t :todo/title ?x :in ?layer))
             (?t :todo/titled* {:title ?x :layer ?l})"
        )
        .await?,
        [
            r#"(todo:1 :todo/titled* {:layer :memory :title "memory"})"#,
            r#"(todo:1 :todo/titled* {:layer :session :title "session"})"#
        ]
    );
    let joined = answered(
        "(query (deduce (my:row :my/row* {:t ?t :x ?x :layer ?layer})) (?t :todo/title ?x :in ?layer) (?t :todo/title _))",
    )
    .await?;
    assert_eq!(joined.len(), 2, "a row a layer beside a join: {joined:?}");
    let any =
        answered("(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x :in _) (?t :todo/title _))").await?;
    assert_eq!(any.len(), 2, "and so does `_`: {any:?}");
    Ok(())
}

/// The layer bound, by a constant or another premise, the read is one
/// value: an unstarred concept of it answers the one.
#[dialog_common::test]
async fn it_reads_one_value_where_the_layer_is_bound() -> Result<()> {
    assert_eq!(
        answered(
            "(concept :todo/session-title :the app.todo/session-title :as {:title text})
             (rule (deduce (?t :todo/session-title {:title ?x})) (?t :todo/title ?x :in :session))
             (?t :todo/session-title {:title ?x})"
        )
        .await?,
        [r#"(todo:1 :todo/session-title {:title "session"})"#]
    );
    Ok(())
}

/// One value of those of every layer is elected in a head, `(max ?x)`, over a
/// read `:in _`, whichever layer the concept is read in (#1139).
#[dialog_common::test]
async fn it_elects_one_value_across_every_layer_in_a_head() -> Result<()> {
    assert_eq!(
        answered("(?t :todo/title ?x :in _)").await?,
        [
            r#"(todo:1 :todo/title "memory")"#,
            r#"(todo:1 :todo/title "session")"#
        ]
    );
    let any = "(concept :todo/any-title :the app.todo/any-title :as {:title text})
               (rule (deduce (?t :todo/any-title {:title (max ?x)})) (?t :todo/title ?x :in _))";
    assert_eq!(
        answered(&format!("{any} (?t :todo/any-title {{:title ?x}} :in _)")).await?,
        [r#"(todo:1 :todo/any-title {:title "session"})"#]
    );
    assert_eq!(
        answered(&format!("{any} (?t :todo/any-title {{:title ?x}})")).await?,
        [r#"(todo:1 :todo/any-title {:title "session"})"#]
    );
    Ok(())
}

/// A write names one layer: `:in _` on an assert is refused,
/// `Error::Unplaced`, at the check and when submitted, and nothing of the
/// document is written.
#[dialog_common::test]
async fn it_refuses_a_write_into_every_layer() -> Result<()> {
    for write in [
        r#"(assert (todo:2 :todo/title "x" :in _))"#,
        r#"(rule (?t :todo/title ?x) (retract (?t :todo/title ?x :in _)))"#,
    ] {
        let document = format!(
            r#"(concept :todo/title :the app.todo/title :as text) {write} (assert (todo:3 :todo/title "beside"))"#
        );
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &document,
        );
        assert!(
            checked
                .refusals()
                .any(|refused| matches!(&refused.refusal, Some(Error::Unplaced(_)))),
            "{write}: {:?}",
            checked.diagnostics()
        );
        let mut notebook = titled().await?;
        let refused = notebook
            .submit(&document)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Unplaced(_)))),
            "{write}: {refused:?}"
        );
        let mut rows = notebook
            .submit(
                "(concept :todo/title :the app.todo/title :as text) (?t :todo/title ?x :in ?layer)",
            )
            .await?
            .0;
        rows.sort();
        assert_eq!(
            rows,
            [
                r#"(todo:1 :todo/title "memory")"#,
                r#"(todo:1 :todo/title "session")"#
            ],
            "{write}: nothing is written"
        );
    }
    Ok(())
}

/// A select whose first fact elects, `(max ?l)`, in a free layer answers a row
/// a layer. A premise that names the greatest names one for each value of what
/// the head names, so for the layer only where the head does.
#[dialog_common::test]
async fn it_elects_within_each_layer_where_the_layer_is_free() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let claims = "(concept :todo/label :the app.todo/label :as text)";
    notebook
        .submit(&format!(
            r#"{claims} (assert (todo:1 :todo/label* "a")) (assert (todo:1 :todo/label* "b"))
               (assert (todo:1 :todo/label* "c" :in :session))"#
        ))
        .await?;
    let mut rows = notebook
        .submit(&format!(
            "{claims} (concept :todo/top :the app.todo/top :as {{:label text}})
                      (rule (deduce (?t :todo/top* {{:label ?l}})) (?t :todo/label* ?l-each :in ?layer) (?l = (max ?l-each)))
             (?t :todo/top* {{:label ?l}})"
        ))
        .await?
        .0;
    rows.sort();
    assert_eq!(rows, [r#"(todo:1 :todo/top* {:label "c"})"#]);
    let mut rows = notebook
        .submit(&format!(
            "{claims} (query (deduce (my:row :my/row* {{:t ?t :l ?l :layer ?layer}})) (?t :todo/label* ?each :in ?layer) (?l = (max ?each)))"
        ))
        .await?
        .0;
    rows.sort();
    assert_eq!(
        rows,
        [
            r#"{:t todo:1 :l "b" :layer :memory}"#,
            r#"{:t todo:1 :l "c" :layer :session}"#
        ]
    );
    Ok(())
}

/// An optional read in a free layer answers a row for each value a layer holds,
/// and one where none does, by a query as by the rule it would be stored as. So
/// does a count of them, which counts every layer's.
#[dialog_common::test]
async fn it_answers_an_optional_read_in_a_free_layer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let claims = "(concept :todo/title :the app.todo/title :as text)
                  (concept :todo/done :the app.todo/done :as boolean)
                  (concept :todo/seen :the app.todo/seen :as any)";
    notebook
        .submit(&format!(
            r#"{claims} (assert (todo:1 :todo/done true)) (assert (todo:2 :todo/done true))
               (assert (todo:1 :todo/title "memory")) (assert (todo:1 :todo/title "session" :in :session))"#
        ))
        .await?;
    for (head, more, expected) in [
        (
            "{:x (option ?x)}",
            "(?t :todo/title* (option ?x) :in ?layer)",
            vec![
                r#"(todo:1 :todo/seen* {:x "memory"})"#,
                r#"(todo:1 :todo/seen* {:x "session"})"#,
                "(todo:2 :todo/seen* {})",
            ],
        ),
        (
            "{:n ?n}",
            "(?t :todo/title* ?x :in ?layer) (?n = (count ?x))",
            vec!["(todo:1 :todo/seen* {:n 2})", "(todo:2 :todo/seen* {:n 0})"],
        ),
    ] {
        let premises = format!("(deduce (?t :todo/seen* {head})) (?t :todo/done _) {more}");
        let (mut asked, _) = notebook.submit(&format!("(query {premises})")).await?;
        asked.sort();
        assert_eq!(asked, expected, "{premises}");
        let rule = format!("(rule {premises})");
        let mut kept = Notebook::open().await?;
        kept.submit(&format!(
            r#"{claims} (assert (todo:1 :todo/done true)) (assert (todo:2 :todo/done true))
               (assert (todo:1 :todo/title "memory")) (assert (todo:1 :todo/title "session" :in :session))
               {rule}"#
        ))
        .await?;
        let (mut read, _) = kept.submit("(?t :todo/seen* ?v)").await?;
        read.sort();
        assert_eq!(read, expected, "{rule}");
    }
    Ok(())
}

/// An optional read in a free layer is not built where the layer is shown:
/// refused at the check with `Error::Unsupported`, so no accepted document
/// reads one, and a rule and a select cannot answer it differently. In a
/// layer nothing else names it is read in any (`any_layer.rs`).
#[dialog_common::test]
fn it_refuses_an_optional_read_in_a_free_layer_that_is_shown() -> Result<()> {
    let text = "(query (deduce (my:row :my/row* {:t ?t :at ?layer})) (?t :todo/done _) \
                (?t :todo/title (option ?x) :in ?layer))";
    let checked = dialog_notation::compiler::check(
        &dialog_notation::Analyzer::new()?,
        &format!(
            "(concept :todo/title :the app.todo/title :as text) \
             (concept :todo/done :the app.todo/done :as boolean) {text}"
        ),
    );
    assert!(
        checked
            .refusals()
            .any(|refused| matches!(&refused.refusal, Some(Error::Unsupported(_)))),
        "{text}: {:?}",
        checked.diagnostics()
    );
    Ok(())
}

/// A view's set fed by a read in a free layer holds an element a layer.
#[dialog_common::test]
async fn it_holds_an_element_a_layer_in_a_views_set() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let claims = "(concept :board/name :the app.board/name :as text)
                  (concept :board/todo :the app.board/todo :as entity)
                  (concept :todo/title :the app.todo/title :as text)
                  (concept :board/view :the app.board/view :as any)";
    notebook
        .submit(&format!(
            r#"{claims} (assert (b:1 :board/name "Home" :board/todo* todo:1)) (assert (todo:1 :todo/title "memory"))
               (assert (todo:1 :todo/title "session" :in :session))"#
        ))
        .await?;
    let rows = notebook
        .submit(&format!(
            "{claims} (rule (deduce (?b :board/view {{:titles [... (distinct {{:title ?x}})]}}))
               (?b :board/name _) (?b :board/todo* ?t) (?t :todo/title ?x :in ?layer))
             (?b :board/view ?v)"
        ))
        .await?
        .0;
    assert!(
        matches!(rows.as_slice(), [row] if row.contains(r#""memory""#) && row.contains(r#""session""#)),
        "{rows:?}"
    );
    Ok(())
}

/// `:in ?layer` used nowhere else and `:in _` are one rule of one identity.
/// The read that elects one value across every layer, which a rule stored
/// before says and the primitive form alone writes, is another. One naming no
/// layer, which reads the primary, is a third (#1261).
#[dialog_common::test]
fn it_tells_a_read_of_any_layer_from_one_elected_across_them() -> Result<()> {
    let identity = |text: &str| -> Result<String> {
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?,
            &format!("(concept :todo/title :the app.todo/title :as text) {text}"),
        );
        checked
            .steps()
            .iter()
            .find_map(|step| match step {
                dialog_notation::Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("{text}: no rule: {:?}", checked.diagnostics()))
    };
    let any = identity(
        "(concept :todo/t :the app.todo/t :as {:title text})
                  (rule (deduce (?t :todo/t* {:title ?x})) (?t :todo/title ?x :in _))",
    )?;
    assert_eq!(
        identity(
            "(concept :todo/t :the app.todo/t :as {:title text})
                  (rule (deduce (?t :todo/t* {:title ?x})) (?t :todo/title ?x :in ?layer))"
        )?,
        any
    );
    assert_ne!(
        identity(
            "(concept :todo/t :the app.todo/t :as {:title text})
                  (rule (deduce (?t :todo/t* {:title ?x}))
                    (_ claim-one {:the :app.todo/title :of ?t :is ?x}))"
        )?,
        any
    );
    assert_ne!(
        identity(
            "(concept :todo/t :the app.todo/t :as {:title text})
                  (rule (deduce (?t :todo/t* {:title ?x})) (?t :todo/title ?x))"
        )?,
        identity(
            "(concept :todo/t :the app.todo/t :as {:title text})
                  (rule (deduce (?t :todo/t* {:title ?x})) (?t :todo/title ?x :in _))"
        )?
    );
    Ok(())
}

/// A single-valued place fed by the read with its layer free, an
/// unstarred concept's field or a markup slot, is refused at the check,
/// `ShapeError::Undetermined`, and nothing of the document is written,
/// the write beside it included.
#[dialog_common::test]
async fn it_refuses_one_place_fed_by_every_layers_value() -> Result<()> {
    for (text, hole) in [
        (
            "(concept :todo/seen :the app.todo/seen :as {:title text})
             (rule (deduce (?t :todo/seen {:title ?x})) (?t :todo/title ?x :in ?layer))",
            "x",
        ),
        (
            "(concept :todo/view :the app.todo/view :as {:html any})
             (rule (deduce (?t :todo/view {:html [:p ?x]})) (?t :todo/title ?x :in ?layer))",
            "x",
        ),
    ] {
        let document = format!(
            r#"(concept :todo/title :the app.todo/title :as text) {text} (assert (todo:3 :todo/title "beside"))"#
        );
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &document,
        );
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refusals.as_slice(), [refused]
                if matches!(&refused.refusal,
                    Some(Error::Shape(ShapeError::Undetermined(said))) if said == hole)),
            "{text}: {:?}",
            checked.diagnostics()
        );
        let mut notebook = titled().await?;
        let refused = notebook
            .submit(&document)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Shape(ShapeError::Undetermined(said)))) if said == hole),
            "{text}: {refused:?}"
        );
        let rows = notebook
            .submit(r#"(concept :todo/title :the app.todo/title :as text) (todo:3 :todo/title ?x)"#)
            .await?
            .0;
        assert!(rows.is_empty(), "{text}: nothing is written: {rows:?}");
    }
    Ok(())
}

/// The refusal of a single place fed by a read in a free layer names the
/// remedies a layer has, naming it or binding it; and each
/// is accepted and answers one record.
#[dialog_common::test]
async fn it_names_the_layer_or_binding_it_as_the_remedies() -> Result<()> {
    let refused = dialog_notation::compiler::check(
        &dialog_notation::Analyzer::new()?,
        "(concept :todo/label :the app.todo/label :as text)
         (concept :todo/top :the app.todo/top :as {:title text})
         (rule (deduce (?t :todo/top {:title ?x})) (?t :todo/label ?x :in ?layer))",
    );
    let said: Vec<String> = refused.refusals().map(|r| r.message.clone()).collect();
    assert!(
        matches!(said.as_slice(), [said]
            if said.contains("bind it by another premise") && said.contains("`:in :session`")),
        "{said:?}"
    );
    for body in [
        "(?t :todo/title ?x :in ?l) (?l = :session)",
        "(?t :todo/title ?x :in :session)",
    ] {
        let rows = answered(&format!(
            "(concept :todo/top :the app.todo/top :as {{:title text}})
             (rule (deduce (?t :todo/top {{:title ?x}})) {body}) (?t :todo/top {{:title ?x}})"
        ))
        .await?;
        assert_eq!(rows.len(), 1, "{body}: {rows:?}");
    }
    Ok(())
}

/// `:in _` names no one layer, so it is refused, by the layer's
/// declaration, where one layer is all a form can name: a deduction's
/// head, which concludes in one. (A command's `!` fact naming a layer is
/// `Error::Sent`, `channel_shorthand.rs`.)
#[dialog_common::test]
fn it_refuses_every_layer_where_one_layer_is_all_there_is() -> Result<()> {
    let text = "(concept :todo/title :the app.todo/title :as text)
         (concept :todo/seen :the app.todo/seen :as text)
         (rule (deduce (?t :todo/seen ?x :in _)) (?t :todo/title ?x))";
    let checked = dialog_notation::compiler::check(&dialog_notation::Analyzer::new()?, text);
    let errors: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(errors.as_slice(), [Error::Refused(why)]
            if why.ends_with(":in _) needs a layer compatible with its declaration")),
        "{text}: {errors:?}"
    );
    Ok(())
}
