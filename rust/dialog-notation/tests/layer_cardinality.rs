//! R45 (the maintainer, 2026-12-19): a read `:in ?layer`, with `?layer`
//! bound by nothing else, reads one value a layer, so it is many values a
//! subject though its relation has no `*`; with the layer bound, or
//! `:in :session`, it is one. `:in _` elects one value across every
//! layer. Every form the check accepts answers on a real branch, and a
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
const TITLES: &str = r#"(claim (:todo/title text) :app.todo/title)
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
            "(claim (:todo/title text) :app.todo/title) {text}"
        ))
        .await?
        .0;
    rows.sort();
    Ok(rows)
}

/// The layer free: a select answers one row a layer, and a starred
/// concept one record a layer, with the layer in its head or not.
#[dialog_common::test]
async fn it_reads_one_value_a_layer_where_the_layer_is_free() -> Result<()> {
    assert_eq!(
        answered("(select (?t :todo/title ?x :in ?layer))").await?,
        [
            r#"(todo:1 :todo/title "memory")"#,
            r#"(todo:1 :todo/title "session")"#
        ]
    );
    assert_eq!(
        answered(
            "(concept (?t :todo/titles* {:title ?x}) (?t :todo/title ?x :in ?layer))
             (select (?t :todo/titles* {:title ?x}))"
        )
        .await?,
        [
            r#"(todo:1 :todo/titles* {:title "memory"})"#,
            r#"(todo:1 :todo/titles* {:title "session"})"#
        ]
    );
    assert_eq!(
        answered(
            "(concept (?t :todo/titled* {:title ?x :layer ?layer}) (?t :todo/title ?x :in ?layer))
             (select (?t :todo/titled* {:title ?x :layer ?l}))"
        )
        .await?,
        [
            r#"(todo:1 :todo/titled* {:layer :memory :title "memory"})"#,
            r#"(todo:1 :todo/titled* {:layer :session :title "session"})"#
        ]
    );
    Ok(())
}

/// The layer bound, by a constant or another premise, the read is one
/// value: an unstarred concept of it answers the one.
#[dialog_common::test]
async fn it_reads_one_value_where_the_layer_is_bound() -> Result<()> {
    assert_eq!(
        answered(
            "(concept (?t :todo/session-title {:title ?x}) (?t :todo/title ?x :in :session))
             (select (?t :todo/session-title {:title ?x}))"
        )
        .await?,
        [r#"(todo:1 :todo/session-title {:title "session"})"#]
    );
    Ok(())
}

/// `:in _` elects one value across every layer: an unstarred concept of
/// it answers one record.
#[dialog_common::test]
async fn it_elects_one_value_across_every_layer() -> Result<()> {
    let rows = answered(
        "(concept (?t :todo/any-title {:title ?x}) (?t :todo/title ?x :in _))
         (select (?t :todo/any-title {:title ?x}))",
    )
    .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}

/// A single-valued place fed by the read with its layer free, an
/// unstarred concept's field or a markup slot, is refused at the check,
/// `ShapeError::Undetermined`, and nothing is written.
#[dialog_common::test]
async fn it_refuses_one_place_fed_by_every_layers_value() -> Result<()> {
    for (text, hole) in [
        (
            "(concept (?t :todo/seen {:title ?x}) (?t :todo/title ?x :in ?layer))",
            "x",
        ),
        (
            "(claim (:todo/view {:html any}) :app.todo/view)
             (deduce (?t :todo/view {:html [:p ?x]}) (?t :todo/title ?x :in ?layer))",
            "x",
        ),
    ] {
        let document = format!("(claim (:todo/title text) :app.todo/title) {text}");
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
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
    }
    Ok(())
}
