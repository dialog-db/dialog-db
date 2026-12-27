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
const DECLARED: &str = r#"(claim :todo/title :the app.todo/title :as text)
(claim :todo/rank :the app.todo/rank :as integer)
(assert (?t :todo/one {:title ?x}) (?t :todo/title ?x))
(assert (?t :todo/outer {:title ?x}) (?t :todo/one {:title ?x}))
(assert (?t :todo/pinned {:title ?x}) (?t :todo/title ?x :in :memory))
(assert (?t :todo/pinned-outer {:title ?x}) (?t :todo/pinned {:title ?x}))
(claim :todo/item :the app.todo/item :as {:html any})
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
    let deduced = r#"(claim :todo/titled :the app.todo/titled :as text)
        (assert (?t :todo/titled ?x) (?t :todo/one {:title ?x}))"#;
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
    let called = r#"(claim :todo/card :the app.todo/card :as {:html any})
        (view/html (?t :todo/card ?html)
          (?t :todo/item {:html ?item} :in :session)
          (?html = [:div ?item]))
        (claim :todo/plain :the app.todo/plain :as {:html any})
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
               (claim :todo/poke :the app.todo/poke :as {{:item entity}})
               (claim :todo/copied :the app.todo/copied :as text)
               (effect (_ :todo/poke! {{:item ?t}}) @name :app.todo/copy
                 (?t :todo/title ?x)
                 (assert (?t :todo/copied ?x)))"#
        ))
        .await?;
    notebook
        .submit(
            r#"(claim :todo/poke :the app.todo/poke :as {:item entity})
               (:todo/poke! {:item todo:1})
               (:todo/poke! {:item todo:2})"#,
        )
        .await?;
    let mut rows = notebook
        .submit("(claim :todo/copied :the app.todo/copied :as text) (select (?t :todo/copied ?x))")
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
    let graph = r#"(claim :g/edge* :the xyz.g/edge :as entity)
        (claim :g/reach* :the xyz.g/reach :as entity)
        (assert (?x :g/reach* ?y) (?x :g/edge* ?y))
        (assert (?x :g/reach* ?z) (?x :g/reach* ?y) (?y :g/edge* ?z))
        (claim :g/poke :the xyz.g/poke :as {:node entity})
        (claim :g/seen* :the xyz.g/seen :as entity)
        (effect (_ :g/poke! {:node ?x}) @name :xyz.g/see
          (?x :g/reach* ?y)
          (assert (?x :g/seen* ?y)))"#;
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
            r#"{claim} (claim :todo/note :the app.todo/note :as text)
               (assert (todo:9 :todo/note "beside"))"#
        );
        let checked = check(
            &Analyzer::new()?.with_policies(dialog_html::policies()),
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
            .submit(
                "(claim :todo/note :the app.todo/note :as text) (select (?t :todo/note ?x :in _))",
            )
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
    let ping = r#"(claim :todo/poke :the app.todo/poke :as {:item entity})
        (claim :todo/poked* :the app.todo/poked :as entity)
        (effect (_ :todo/poke! {:item ?t}) @name :app.todo/poked
          (assert (cfg:main :todo/poked* ?t)))"#;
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

/// A rule stored by the release before decision A', grocery's toggle,
/// whose premise reading `:grocery/item` named no layer and so was stored
/// with a blank one, arrives through a pull as a peer's data does and is
/// held under the identity `rule_identities.rs` recorded for it on
/// `feat/m1.2`, `rule:Be38Z7rhqWNHacS5c9TxC1EmFpNwuVzwVmkkSGZ7ThLL`. It
/// answers exactly as before: its premise elects across every layer, so
/// an item whose `:grocery/done` the session alone holds is read, and the
/// toggle writes its flip into the primary. Written now, as the core
/// `induce` the retired premised `assert` expanded to (#1154), the
/// premise says `:in _` to compile to that rule; naming no layer it is
/// another rule, which reads the primary and would not fire here.
#[dialog_common::test]
async fn it_answers_a_rule_stored_with_a_blank_premise_as_stored() -> Result<()> {
    const STORED: &str = "rule:Be38Z7rhqWNHacS5c9TxC1EmFpNwuVzwVmkkSGZ7ThLL";
    const CLAIMS: &str = r#"(claim :grocery/name :the demo.grocery/name
                              :as text)
        (claim :grocery/done :the demo.grocery/done :as boolean)
        (claim :grocery/toggle :the demo.grocery/toggle :as {:item entity})
        (claim :grocery/item :the demo.grocery/item
          :as {:name text :done boolean})
        (assert (?item :grocery/item {:name ?name :done ?done})
          (?item :grocery/name ?name :grocery/done ?done))"#;
    let rule = |premise: &str| -> Result<Box<dialog_query::InductiveRule>> {
        let checked = check(
            &Analyzer::new()?,
            &format!(
                "{CLAIMS}
                 (induce {{:when   #{{(_ :grocery/toggle! {{:item ?item}})
                                     {premise}
                                     (?done boolean/not ?flipped)}}
                          :assert #{{(?item :grocery/done ?flipped)}}}})"
            ),
        );
        checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Induce(rule) => Some(rule.clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("{:?}", checked.diagnostics()))
    };
    let stored = rule("(?item :grocery/item {:done ?done} :in _)")?;
    assert_eq!(stored.this().to_string(), STORED);
    assert_ne!(
        rule("(?item :grocery/item {:done ?done})")?
            .this()
            .to_string(),
        STORED,
        "naming no layer is another rule now"
    );
    let (mut local, remote) = Notebook::open_two().await?;
    local
        .submit(&format!(
            r#"{CLAIMS}
               (assert (item:1 :grocery/name "milk"))
               (assert (item:1 :grocery/done true :in :session))"#
        ))
        .await?;
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        (&*stored).assert(&mut changes);
    }
    dialog_repository::arrive(&remote.branch, &remote.operator, changes).await?;
    local
        .branch
        .set_upstream(&remote.branch)
        .perform(&local.operator)
        .await?;
    local
        .branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&local.operator)
        .await?;
    local
        .submit(&format!("{CLAIMS} (:grocery/toggle! {{:item item:1}})"))
        .await?;
    let rows = local
        .submit(&format!(
            "{CLAIMS} (select (item:1 :grocery/done ?d :in :memory))"
        ))
        .await?
        .0;
    assert_eq!(
        rows,
        ["(item:1 :grocery/done false)"],
        "the stored rule elected the session's `true` and wrote its flip"
    );
    Ok(())
}

/// A fold a read evaluated directly folds, `(count …)` or `(distinct …)`
/// in a select or in a rule's premise, naming no layer, folds what the
/// primary holds, as the read does: the session's tag is not counted.
#[dialog_common::test]
async fn it_folds_what_the_primary_holds_where_a_direct_read_names_no_layer() -> Result<()> {
    let tags = r#"(claim :todo/tag* :the app.todo/tag :as text)
        (claim :todo/poke :the app.todo/poke :as {:item entity})
        (claim :todo/counted :the app.todo/counted :as natural)
        (claim :todo/tagged :the app.todo/tagged :as any)
        (induce {:when   #{(_ :todo/poke! {:item ?t}) (?t :todo/tag* (count ?n))}
                 :assert #{(?t :todo/counted ?n)}})
        (induce {:when   #{(_ :todo/poke! {:item ?t}) (?t :todo/tag* (distinct ?s))}
                 :assert #{(?t :todo/tagged ?s)}})"#;
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{tags}
               (assert (todo:1 :todo/tag* "mtag"))
               (assert (todo:1 :todo/tag* "stag" :in :session))"#
        ))
        .await?;
    for (select, expected) in [
        (
            "(select (?t :todo/tag* (distinct ?g)))",
            r#"(todo:1 :todo/tag* #{"mtag"})"#,
        ),
        (
            "(select (?t :todo/tag* (count ?n)))",
            "(todo:1 :todo/tag* 1)",
        ),
    ] {
        let rows = notebook.submit(&format!("{tags} {select}")).await?.0;
        assert_eq!(rows, [expected], "{select}");
    }
    notebook
        .submit(&format!("{tags} (:todo/poke! {{:item todo:1}})"))
        .await?;
    for (select, expected) in [
        (
            "(select (todo:1 :todo/counted ?n))",
            "(todo:1 :todo/counted 1)",
        ),
        (
            "(select (todo:1 :todo/tagged ?s))",
            r#"(todo:1 :todo/tagged #{"mtag"})"#,
        ),
    ] {
        let rows = notebook.submit(&format!("{tags} {select}")).await?.0;
        assert_eq!(rows, [expected], "{select}");
    }
    Ok(())
}

/// A fold in an `effect`'s premise is refused at the check, saying a fold
/// stands only in a head that derives or as the term of a read in a
/// premise, and nothing of the document is written: an effect's premises
/// are not lifted to a fold's relation (#1154). A fold in a map-form
/// `induce`'s premise is, and reads the primary where it names no layer
/// (`it_folds_what_the_primary_holds_where_a_direct_read_names_no_layer`).
#[dialog_common::test]
async fn it_refuses_a_fold_in_an_effects_premise() -> Result<()> {
    let document = r#"(claim :todo/tag* :the app.todo/tag :as text)
        (claim :todo/poke :the app.todo/poke :as {:item entity})
        (claim :todo/counted :the app.todo/counted :as natural)
        (claim :todo/note :the app.todo/note :as text)
        (assert (todo:9 :todo/note "beside"))
        (effect (_ :todo/poke! {:item ?t}) @name :app.todo/count
          (?t :todo/tag* (count ?n))
          (assert (?t :todo/counted ?n)))"#;
    let checked = check(
        &Analyzer::new()?.with_policies(dialog_html::policies()),
        document,
    );
    assert!(
        checked.refusals().any(|refused| matches!(
            &refused.refusal,
            Some(Error::Refused(why)) if why.starts_with("(count …) is a fold")
        )),
        "{:?}",
        checked.diagnostics()
    );
    let mut notebook = titled().await?;
    let refused = notebook
        .submit(document)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Refused(why))) if why.starts_with("(count …) is a fold")),
        "{refused:?}"
    );
    let held = notebook
        .submit("(claim :todo/note :the app.todo/note :as text) (select (?t :todo/note ?x :in _))")
        .await?
        .0;
    assert!(held.is_empty(), "nothing is written: {held:?}");
    Ok(())
}

/// A view read in a layer a variable names, by a select or by a call
/// from another view, is refused at the check,
/// `ShapeError::LayerVariable`, naming the remedies, a constant layer or
/// `:in _`, and nothing of the document is written: a shape's body is
/// read in one layer the read names, and a variable would read it in one
/// layer nothing says.
#[dialog_common::test]
async fn it_refuses_a_view_read_in_a_layer_a_variable_names() -> Result<()> {
    use dialog_notation::view::shape::ShapeError;
    for read in [
        "(select (todo:1 :todo/item {:html ?h} :in ?l))",
        "(claim :todo/card :the app.todo/card :as {:html any})
         (view/html (?t :todo/card ?html)
           (?t :todo/item {:html ?item} :in ?l)
           (?html = [:div ?item]))",
    ] {
        let document = format!(
            r#"{DECLARED} (claim :todo/note :the app.todo/note :as text)
               (assert (todo:9 :todo/note "beside"))
               {read}"#
        );
        let checked = check(
            &Analyzer::new()?.with_policies(session::renderers()),
            &document,
        );
        assert!(
            checked.refusals().any(|refused| matches!(
                &refused.refusal,
                Some(Error::Shape(ShapeError::LayerVariable { layer, .. })) if layer == "?l"
            )),
            "{read}: {:?}",
            checked.diagnostics()
        );
        let mut notebook = titled().await?;
        let refused = notebook
            .submit(&document)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(
                refused,
                Err(Ok(Error::Shape(ShapeError::LayerVariable { .. })))
            ),
            "{read}: {refused:?}"
        );
        let held = notebook
            .submit(
                "(claim :todo/note :the app.todo/note :as text) (select (?t :todo/note ?x :in _))",
            )
            .await?
            .0;
        assert!(held.is_empty(), "{read}: nothing is written: {held:?}");
    }
    Ok(())
}

/// A relation derived on a cycle of rules read in a layer a constant
/// names reads its fixpoint as a read naming none does, which keeps no
/// layer: `:in :memory` and `:in :session` both answer every node reached
/// through either layer, as a recursive concept read `:in` a layer does
/// (#1148, confirmed by the coordinator; evaluating a cycle within a
/// layer is open).
#[dialog_common::test]
async fn it_reads_a_relation_on_a_cycle_in_a_named_layer_as_a_bare_read() -> Result<()> {
    let graph = r#"(claim :g/edge* :the xyz.g/edge :as entity)
        (claim :g/reach* :the xyz.g/reach :as entity)
        (assert (?x :g/reach* ?y) (?x :g/edge* ?y))
        (assert (?x :g/reach* ?z) (?x :g/reach* ?y) (?y :g/edge* ?z))"#;
    let mut notebook = titled().await?;
    notebook
        .submit(&format!(
            r#"{graph}
               (assert (node:a :g/edge* node:b))
               (assert (node:b :g/edge* node:c :in :session))"#
        ))
        .await?;
    for layer in [" :in :memory", " :in :session", " :in _", ""] {
        let mut reached = notebook
            .submit(&format!("{graph} (select (node:a :g/reach* ?y{layer}))"))
            .await?
            .0;
        reached.sort();
        assert_eq!(
            reached,
            ["(node:a :g/reach* node:b)", "(node:a :g/reach* node:c)"],
            "{layer}"
        );
    }
    Ok(())
}

/// A concept whose one member names its layer, `:todo/pinned` reading
/// the title `:in :memory`, read in a named layer is evaluated within it,
/// each member in the layer it names: read `:in :session` it answers the
/// primary's title. Read `:in ?l`, the layer free, it is not evaluated
/// within a layer, and answers the primary's title once, in the primary
/// alone. The two disagree on whether the session holds the row; both
/// are pinned as they stand (the named-layer answer confirmed by the
/// coordinator).
#[dialog_common::test]
async fn it_reads_a_pinned_concept_in_a_named_layer_and_in_a_free_one() -> Result<()> {
    assert_eq!(
        answered("(select (?t :todo/pinned {:title ?x} :in :session))").await?,
        [r#"(todo:1 :todo/pinned {:title "memory"})"#]
    );
    let placed = r#"(assert (?t :todo/pinned-in* {:title ?x :layer ?l})
          (?t :todo/pinned {:title ?x} :in ?l))"#;
    assert_eq!(
        answered(&format!(
            "{placed} (select (?t :todo/pinned-in* {{:title ?x :layer ?l}} :in _))"
        ))
        .await?,
        [r#"(todo:1 :todo/pinned-in* {:layer :memory :title "memory"})"#]
    );
    Ok(())
}

/// A member written `:in _` in a definition reads every layer whatever
/// layer the definition is read in (#1139): read naming no layer, the
/// primary, it elects across every layer as read `:in _` it does.
#[dialog_common::test]
async fn it_reads_a_member_written_in_every_layer_whatever_the_definitions_layer() -> Result<()> {
    let any = "(assert (?t :todo/any {:title ?x}) (?t :todo/title ?x :in _))";
    for layer in ["", " :in _"] {
        let mut elected = answered(&format!(
            "{any} (select (?t :todo/any {{:title ?x}}{layer}))"
        ))
        .await?;
        elected.sort();
        assert_eq!(
            elected,
            [
                r#"(todo:1 :todo/any {:title "session"})"#,
                r#"(todo:2 :todo/any {:title "only-session"})"#
            ],
            "read{layer}"
        );
    }
    Ok(())
}

/// Open: a concept read in a named layer whose member reads a deduced
/// relation in a layer a variable names that nothing else binds. Read
/// naming no layer, the primary, the concept is evaluated within the
/// primary, and its member, naming `?l`, keeps it: it answers a row a
/// layer of `:todo/one`, `?l` bound to each, the session's included,
/// though the concept was read in the primary. Pinned as it answers
/// today; whether the outer layer should bound such a member is open.
#[dialog_common::test]
async fn it_reads_a_free_layer_member_of_a_definition_read_in_a_named_layer() -> Result<()> {
    let via = r#"(assert (?t :todo/via* {:title ?x :layer ?l})
          (?t :todo/one {:title ?x} :in ?l))"#;
    assert_eq!(
        answered(&format!(
            "{via} (select (?t :todo/via* {{:title ?x :layer ?l}}))"
        ))
        .await?,
        [
            r#"(todo:1 :todo/via* {:layer :memory :title "memory"})"#,
            r#"(todo:1 :todo/via* {:layer :session :title "session"})"#,
            r#"(todo:2 :todo/via* {:layer :session :title "only-session"})"#
        ]
    );
    Ok(())
}
