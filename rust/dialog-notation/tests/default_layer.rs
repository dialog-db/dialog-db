//! Where a read that names no layer reads (decision A', taken by agents
//! 2026-12-20, to confirm). A read evaluated directly, a `select`'s or a
//! premise of an `induce`, `assert`, `retract` or `effect` rule, reads
//! `:in :memory`, the primary, for a stored relation and a deduced one
//! alike. A member of a definition's body, a concept's, a view's or a
//! `deduce`'s, reads in the layer the definition is read in: a select of
//! the definition naming no layer evaluates it within the primary, and
//! one naming `:in :session` within the session. A member naming a layer
//! keeps it, at every depth. A view placed in another, a call, is read in
//! the layer the call names, and in the layer its caller is read in where
//! it names none. `:in _` still elects one value across every layer. A
//! claim says no layer: `(claim (:x/y text :in :session) …)` is refused at
//! the check, `Error::ClaimLayer`, and nothing of the document is written.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A title, an unstarred claim, and a concept and views of it.
const DECLARED: &str = r#"(claim (:todo/title text) :app.todo/title)
(claim (:todo/rank integer) :app.todo/rank)
(concept (?t :todo/one {:title ?x}) (?t :todo/title ?x))
(concept (?t :todo/outer {:title ?x}) (?t :todo/one {:title ?x}))
(concept (?t :todo/pinned {:title ?x}) (?t :todo/title ?x :in :memory))
(concept (?t :todo/pinned-outer {:title ?x}) (?t :todo/pinned {:title ?x}))
(claim (:todo/item {:html any}) :app.todo/item)
(view/html (?t :todo/item ?html)
  (?t :todo/title ?x)
  (?html = [:li ?x]))"#;

/// A notebook holding a title in the primary, `"memory"`, and one in the
/// session, `"session"`, of `todo:1`, and a title in the session alone of
/// `todo:2`.
async fn titled() -> Result<Notebook> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook
        .submit(&format!(
            r#"{DECLARED}
               (assert (todo:1 :todo/title "memory"))
               (assert (todo:1 :todo/title "session" :in :session))
               (assert (todo:2 :todo/title "only-session" :in :session))"#
        ))
        .await?;
    Ok(notebook)
}

/// What `text`, beside [`DECLARED`], answers on `notebook`, sorted.
async fn answered_on(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let mut rows = notebook.submit(&format!("{DECLARED} {text}")).await?.0;
    rows.sort();
    Ok(rows)
}

/// What `text` answers on a notebook made by [`titled`].
async fn answered(text: &str) -> Result<Vec<String>> {
    answered_on(&mut titled().await?, text).await
}

/// A select naming no layer reads the primary: the title the session
/// alone holds is not seen, and of two titles the primary's is.
#[dialog_common::test]
async fn it_reads_the_primary_where_a_select_names_no_layer() -> Result<()> {
    assert_eq!(
        answered("(select (?t :todo/title ?x))").await?,
        [r#"(todo:1 :todo/title "memory")"#]
    );
    assert_eq!(
        answered("(select (?t :todo/title ?x))").await?,
        answered("(select (?t :todo/title ?x :in :memory))").await?
    );
    Ok(())
}

/// `:in _` still elects one value across every layer, the newest write:
/// the session's title of `todo:1`, and the title the session alone
/// holds of `todo:2`.
#[dialog_common::test]
async fn it_elects_across_every_layer_where_a_select_says_so() -> Result<()> {
    assert_eq!(
        answered("(select (?t :todo/title ?x :in _))").await?,
        [
            r#"(todo:1 :todo/title "session")"#,
            r#"(todo:2 :todo/title "only-session")"#
        ]
    );
    Ok(())
}

/// A select of a concept naming no layer evaluates the concept within
/// the primary, a concept read in its body too; one naming `:in
/// :session` evaluates it within the session.
#[dialog_common::test]
async fn it_evaluates_a_concept_within_the_layer_its_read_names() -> Result<()> {
    for concept in [":todo/one", ":todo/outer"] {
        assert_eq!(
            answered(&format!("(select (?t {concept} {{:title ?x}}))")).await?,
            [format!(r#"(todo:1 {concept} {{:title "memory"}})"#)],
            "{concept} read naming no layer"
        );
        assert_eq!(
            answered(&format!(
                "(select (?t {concept} {{:title ?x}} :in :session))"
            ))
            .await?,
            [
                format!(r#"(todo:1 {concept} {{:title "session"}})"#),
                format!(r#"(todo:2 {concept} {{:title "only-session"}})"#)
            ],
            "{concept} read in the session"
        );
    }
    Ok(())
}

/// A member naming a layer keeps it, in the concept that names it and in
/// a concept reading that one: read in the session, both answer the
/// primary's title.
#[dialog_common::test]
async fn it_keeps_the_layer_a_member_names_at_every_depth() -> Result<()> {
    for concept in [":todo/pinned", ":todo/pinned-outer"] {
        assert_eq!(
            answered(&format!(
                "(select (?t {concept} {{:title ?x}} :in :session))"
            ))
            .await?,
            [format!(r#"(todo:1 {concept} {{:title "memory"}})"#)],
            "{concept}"
        );
    }
    Ok(())
}

/// A definition read in another's body inherits the layer the outer one
/// is read in, in a `deduce` as in a concept: the outer concept read in
/// the session reads the inner one there.
#[dialog_common::test]
async fn it_reads_a_nested_definition_in_the_outer_reads_layer() -> Result<()> {
    let deduced = r#"(claim (:todo/titled text) :app.todo/titled)
        (deduce (?t :todo/titled ?x) (?t :todo/one {:title ?x}))"#;
    assert_eq!(
        answered(&format!(
            "{deduced} (select (?t :todo/titled ?x :in :session))"
        ))
        .await?,
        [
            r#"(todo:1 :todo/titled "session")"#,
            r#"(todo:2 :todo/titled "only-session")"#
        ]
    );
    assert_eq!(
        answered(&format!("{deduced} (select (?t :todo/titled ?x))")).await?,
        [r#"(todo:1 :todo/titled "memory")"#]
    );
    Ok(())
}

/// A select of a view naming no layer reads the view's body in the
/// primary; one naming `:in :session` reads it in the session.
#[dialog_common::test]
async fn it_reads_a_view_in_the_layer_its_select_names() -> Result<()> {
    let primary = answered("(select (todo:1 :todo/item {:html ?h}))").await?;
    assert_eq!(primary.len(), 1, "{primary:?}");
    assert!(
        primary[0].contains("\"memory\"") && !primary[0].contains("\"session\""),
        "{primary:?}"
    );
    let session = answered("(select (todo:1 :todo/item {:html ?h} :in :session))").await?;
    assert_eq!(session.len(), 1, "{session:?}");
    assert!(
        session[0].contains("\"session\"") && !session[0].contains("\"memory\""),
        "{session:?}"
    );
    assert!(
        answered("(select (todo:2 :todo/item {:html ?h}))")
            .await?
            .is_empty(),
        "the title the session alone holds is not in the primary"
    );
    Ok(())
}

/// A view placed in another, a call, reads its body in the layer the
/// call names, `:in :session`, whatever layer its caller is read in; a
/// call naming no layer reads it where the caller is read.
#[dialog_common::test]
async fn it_reads_a_placed_view_in_the_layer_its_call_names() -> Result<()> {
    let called = r#"(claim (:todo/card {:html any}) :app.todo/card)
        (view/html (?t :todo/card ?html)
          (?t :todo/item {:html ?item} :in :session)
          (?html = [:div ?item]))
        (claim (:todo/plain {:html any}) :app.todo/plain)
        (view/html (?t :todo/plain ?html)
          (?t :todo/item {:html ?item})
          (?html = [:div ?item]))"#;
    for select in [
        "(select (todo:1 :todo/card {:html ?h}))",
        "(select (todo:1 :todo/card {:html ?h} :in :memory))",
        "(select (todo:1 :todo/plain {:html ?h} :in :session))",
    ] {
        let rows = answered(&format!("{called} {select}")).await?;
        assert_eq!(rows.len(), 1, "{select}: {rows:?}");
        assert!(
            rows[0].contains("\"session\"") && !rows[0].contains("\"memory\""),
            "{select}: {rows:?}"
        );
    }
    let rows = answered(&format!(
        "{called} (select (todo:1 :todo/plain {{:html ?h}}))"
    ))
    .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        rows[0].contains("\"memory\"") && !rows[0].contains("\"session\""),
        "{rows:?}"
    );
    Ok(())
}

/// A premise of an `assert` rule naming no layer reads the primary: the
/// rule fires on the primary's title alone, not on the title the session
/// alone holds.
#[dialog_common::test]
async fn it_reads_the_primary_where_a_rule_premise_names_no_layer() -> Result<()> {
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{DECLARED}
               (claim (:todo/poke {{:item entity}}) :app.todo/poke)
               (claim (:todo/copied text) :app.todo/copied)
               (assert (?t :todo/copied ?x)
                 (_ :todo/poke! {{:item ?t}})
                 (?t :todo/title ?x))"#
        ))
        .await?;
    notebook
        .submit(
            r#"(claim (:todo/poke {:item entity}) :app.todo/poke)
               (:todo/poke! {:item todo:1})
               (:todo/poke! {:item todo:2})"#,
        )
        .await?;
    let mut rows = notebook
        .submit("(claim (:todo/copied text) :app.todo/copied) (select (?t :todo/copied ?x))")
        .await?
        .0;
    rows.sort();
    assert_eq!(rows, [r#"(todo:1 :todo/copied "memory")"#]);
    Ok(())
}

/// A relation derived on a cycle of rules is read by its fixpoint, which
/// keeps no layer: a select of it, or a rule's premise, naming no layer,
/// which reads `:in :memory`, answers what it answered before, every
/// node reached through either layer, as a recursive concept read `:in`
/// a layer does, and what the check accepts runs.
#[dialog_common::test]
async fn it_reads_a_relation_on_a_cycle_naming_no_layer_as_before() -> Result<()> {
    let graph = r#"(claim (:g/edge* entity) :xyz.g/edge)
        (claim (:g/reach* entity) :xyz.g/reach)
        (deduce (?x :g/reach* ?y) (?x :g/edge* ?y))
        (deduce (?x :g/reach* ?z) (?x :g/reach* ?y) (?y :g/edge* ?z))
        (claim (:g/poke {:node entity}) :xyz.g/poke)
        (claim (:g/seen* entity) :xyz.g/seen)
        (assert (?x :g/seen* ?y) (_ :g/poke! {:node ?x}) (?x :g/reach* ?y))"#;
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{graph}
               (assert (node:a :g/edge* node:b))
               (assert (node:b :g/edge* node:c :in :session))"#
        ))
        .await?;
    let mut reached = notebook
        .submit(&format!("{graph} (select (node:a :g/reach* ?y))"))
        .await?
        .0;
    reached.sort();
    assert_eq!(
        reached,
        ["(node:a :g/reach* node:b)", "(node:a :g/reach* node:c)"]
    );
    notebook
        .submit(&format!("{graph} (:g/poke! {{:node node:a}})"))
        .await?;
    let mut seen = notebook
        .submit(&format!("{graph} (select (node:a :g/seen* ?y))"))
        .await?
        .0;
    seen.sort();
    assert_eq!(
        seen,
        ["(node:a :g/seen* node:b)", "(node:a :g/seen* node:c)"]
    );
    Ok(())
}

/// A claim says no layer: one saying `:in` in its head or in its map is
/// refused at the check with `Error::ClaimLayer`, and nothing of the
/// document is written when it is submitted.
#[dialog_common::test]
async fn it_refuses_a_claim_that_says_a_layer() -> Result<()> {
    for claim in [
        "(claim (:todo/hidden boolean :in :session) :app.todo/hidden)",
        "(claim (:todo/hidden boolean) {:the :app.todo/hidden :in :session})",
    ] {
        let document = format!(
            r#"{claim} (claim (:todo/note text) :app.todo/note)
               (assert (todo:9 :todo/note "beside"))"#
        );
        let checked = check(
            &mut Analyzer::new()?.with_policies(dialog_html::policies()),
            &document,
        );
        assert!(
            checked.refusals().any(|refused| matches!(
                &refused.refusal,
                Some(Error::ClaimLayer(_, layer, name)) if layer == ":session" && name == ":todo/hidden"
            )),
            "{claim}: {:?}",
            checked.diagnostics()
        );
        let mut notebook = Notebook::open().await?;
        let refused = notebook
            .submit(&document)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(refused, Err(Ok(Error::ClaimLayer(..)))),
            "{claim}: {refused:?}"
        );
        let held = notebook
            .submit("(claim (:todo/note text) :app.todo/note) (select (?t :todo/note ?x :in _))")
            .await?
            .0;
        assert!(held.is_empty(), "{claim}: nothing is written: {held:?}");
    }
    Ok(())
}

/// The `!` name of a claim still reads and writes the channel: a rule
/// reading the send by its `!` name hears it, and a select of the bare
/// name naming no layer, the primary, holds nothing of it.
#[dialog_common::test]
async fn it_keeps_the_channel_of_a_bang_name() -> Result<()> {
    let ping = r#"(claim (:todo/poke {:item entity}) :app.todo/poke)
        (claim (:todo/poked* entity) :app.todo/poked)
        (assert (cfg:main :todo/poked* ?t) (_ :todo/poke! {:item ?t}))"#;
    let mut notebook = titled().await?;
    notebook.submit(ping).await?;
    notebook
        .submit(&format!("{ping} (:todo/poke! {{:item todo:1}})"))
        .await?;
    let heard = notebook
        .submit(&format!("{ping} (select (cfg:main :todo/poked* ?t))"))
        .await?
        .0;
    assert_eq!(heard, ["(cfg:main :todo/poked* todo:1)"]);
    let bare = notebook
        .submit(&format!("{ping} (select (?i :todo/poke {{:item ?t}}))"))
        .await?
        .0;
    assert!(bare.is_empty(), "the primary holds no send: {bare:?}");
    Ok(())
}

/// A rule stored before this release, its premise naming no layer and so
/// stored with a blank layer, which elects across every layer, keeps the
/// identity it was stored under and answers as stored: written now, such
/// a premise says `:in _`, which compiles to the rule the previous release
/// stored, while a premise naming no layer now compiles to `:in :memory`,
/// another rule.
#[dialog_common::test]
async fn it_answers_a_rule_stored_with_a_blank_premise_as_stored() -> Result<()> {
    let rules = |text: &str| -> Result<Vec<String>> {
        let checked = check(&mut Analyzer::new()?, text);
        Ok(checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Induce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .collect())
    };
    let stored = r#"(claim (:todo/title text) :app.todo/title)
        (claim (:todo/copy text) :app.todo/copy)
        (claim (:todo/poke {:item entity}) :app.todo/poke)
        (assert (?t :todo/copy ?x) (_ :todo/poke! {:item ?t}) (?t :todo/title ?x :in _))"#;
    let unmarked = stored.replace(" :in _))", "))");
    let elected = rules(stored)?;
    assert_eq!(elected.len(), 1, "{elected:?}");
    assert_ne!(
        elected,
        rules(&unmarked)?,
        "naming no layer is another rule now"
    );
    let mut notebook = titled().await?;
    notebook.submit(stored).await?;
    notebook
        .submit(
            r#"(claim (:todo/poke {:item entity}) :app.todo/poke)
               (:todo/poke! {:item todo:2})"#,
        )
        .await?;
    let rows = notebook
        .submit("(claim (:todo/copy text) :app.todo/copy) (select (?t :todo/copy ?x))")
        .await?
        .0;
    assert_eq!(rows, [r#"(todo:2 :todo/copy "only-session")"#]);
    Ok(())
}
