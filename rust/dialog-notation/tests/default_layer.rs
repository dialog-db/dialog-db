//! Where a read that names no layer reads: `:in :memory`, the primary (the
//! maintainer's rule), a `select`'s, a premise of an `induce` or a `rule`,
//! and a member of a definition, a concept's, a view's or a `deduce`'s,
//! alike, for a stored relation and a deduced one. `:in _` elects one value
//! across every layer, and a `!` name reads the channel. A claim says no
//! layer: `(concept :x/y … :in :session)` is refused at the check,
//! `Error::ClaimLayer`, and nothing of the document is written. What a
//! concept's members read is `concept_layer`'s.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A title, an unstarred claim, and a view of it.
const DECLARED: &str = r#"(concept :todo/title :the app.todo/title :as text)
(concept :todo/rank :the app.todo/rank :as integer)
(concept :todo/item :the app.todo/item :as {:html any})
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

/// A view reads its title in the primary where its premise names no layer,
/// and in the session where it says so, selected and placed in another view
/// alike.
#[dialog_common::test]
async fn it_reads_a_view_in_the_layer_its_premises_name() -> Result<()> {
    let views = r#"(concept :todo/there :the app.todo/there :as {:html any})
        (view/html (?t :todo/there ?html)
          (?t :todo/title ?x :in :session)
          (?html = [:li ?x]))
        (concept :todo/both :the app.todo/both :as {:html any})
        (view/html (?t :todo/both ?html)
          (?t :todo/item {:html ?here})
          (?t :todo/there {:html ?there})
          (?html = [:div ?here ?there]))"#;
    for (view, memory, session) in [
        ("item", true, false),
        ("there", false, true),
        ("both", true, true),
    ] {
        let rows = answered(&format!(
            "{views} (select (todo:1 :todo/{view} {{:html ?h}}))"
        ))
        .await?;
        assert_eq!(rows.len(), 1, "{view}: {rows:?}");
        assert_eq!(rows[0].contains("\"memory\""), memory, "{view}: {rows:?}");
        assert_eq!(rows[0].contains("\"session\""), session, "{view}: {rows:?}");
    }
    assert!(
        answered("(select (todo:2 :todo/item {:html ?h}))")
            .await?
            .is_empty(),
        "the title the session alone holds is not in the primary"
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
               (concept :todo/poke :the app.todo/poke :as {{:item entity}})
               (concept :todo/copied :the app.todo/copied :as text)
               (rule (_ :todo/poke! {{:item ?t}}) @name :app.todo/copy
                 (?t :todo/title ?x)
                 (assert (?t :todo/copied ?x)))"#
        ))
        .await?;
    notebook
        .submit(
            r#"(concept :todo/poke :the app.todo/poke :as {:item entity})
               (:todo/poke! {:item todo:1})
               (:todo/poke! {:item todo:2})"#,
        )
        .await?;
    let mut rows = notebook
        .submit(
            "(concept :todo/copied :the app.todo/copied :as text) (select (?t :todo/copied ?x))",
        )
        .await?
        .0;
    rows.sort();
    assert_eq!(rows, [r#"(todo:1 :todo/copied "memory")"#]);
    Ok(())
}

/// A cycle of rules whose premises name no layer reads the primary's edges
/// alone: a select of what it derives and a rule's premise reading it do not
/// follow the edge the session holds.
#[dialog_common::test]
async fn it_follows_the_primary_alone_on_a_cycle_naming_no_layer() -> Result<()> {
    let graph = r#"(concept :g/edge :the xyz.g/edge :as entity)
        (concept :g/reach :the xyz.g/reach :as entity)
        (rule (deduce (?x :g/reach* ?y)) (?x :g/edge* ?y))
        (rule (deduce (?x :g/reach* ?z)) (?x :g/reach* ?y) (?y :g/edge* ?z))
        (concept :g/poke :the xyz.g/poke :as {:node entity})
        (concept :g/seen :the xyz.g/seen :as entity)
        (rule (_ :g/poke! {:node ?x}) @name :xyz.g/see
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
    assert_eq!(reached, ["(node:a :g/reach* node:b)"]);
    notebook
        .submit(&format!("{graph} (:g/poke! {{:node node:a}})"))
        .await?;
    let mut seen = notebook
        .submit(&format!("{graph} (select (node:a :g/seen* ?y))"))
        .await?
        .0;
    seen.sort();
    assert_eq!(seen, ["(node:a :g/seen* node:b)"]);
    Ok(())
}

/// A claim says no layer: one saying `:in`, wherever it says it, is
/// refused at the check with `Error::ClaimLayer`, and nothing of the
/// document is written when it is submitted.
#[dialog_common::test]
async fn it_refuses_a_claim_that_says_a_layer() -> Result<()> {
    for claim in [
        "(concept :todo/hidden :in :session :the app.todo/hidden :as boolean)",
        "(concept :todo/hidden :the app.todo/hidden :as boolean :in :session)",
    ] {
        let document = format!(
            r#"{claim} (concept :todo/note :the app.todo/note :as text)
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
                "(concept :todo/note :the app.todo/note :as text) (select (?t :todo/note ?x :in _))",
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
    let ping = r#"(concept :todo/poke :the app.todo/poke :as {:item entity})
        (concept :todo/poked :the app.todo/poked :as entity)
        (rule (_ :todo/poke! {:item ?t}) @name :app.todo/poked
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
/// answers exactly as before: its premise reads the item, whose own read every layer, so
/// an item whose `:grocery/done` the session alone holds is read, and the
/// toggle writes its flip into the primary. Written now, as the core
/// `induce` the retired premised `assert` expanded to (#1154), the
/// premise says `:in _` to compile to that rule; naming no layer it is
/// another rule, which reads the primary and would not fire here.
#[dialog_common::test]
async fn it_answers_a_rule_stored_with_a_blank_premise_as_stored() -> Result<()> {
    const STORED: &str = "rule:Be38Z7rhqWNHacS5c9TxC1EmFpNwuVzwVmkkSGZ7ThLL";
    const CLAIMS: &str = r#"(concept :grocery/name :the demo.grocery/name
                              :as text)
        (concept :grocery/done :the demo.grocery/done :as boolean)
        (concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
        (concept :grocery/item :the demo.grocery/item
          :as {:name text :done boolean})
        (rule (deduce (?item :grocery/item {:name ?name :done ?done}))
          (?item :grocery/name ?name :in _) (?item :grocery/done ?done :in _))"#;
    let rule = |premise: &str| -> Result<Box<dialog_query::InductiveRule>> {
        let checked = check(
            &Analyzer::new()?,
            &format!(
                "{CLAIMS}
                 (induce {{:when   #{{(_ :grocery/toggle! {{:item ?item}})
                                     {premise}
                                     (?done boolean-not ?flipped)}}
                          :assert #{{(?item :grocery/done ?flipped)}}}})"
            ),
        );
        checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Induce(rule) => Some(Box::new(rule.rule.clone())),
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
    let tags = r#"(concept :todo/tag :the app.todo/tag :as text)
        (concept :todo/poke :the app.todo/poke :as {:item entity})
        (concept :todo/counted :the app.todo/counted :as natural)
        (concept :todo/tagged :the app.todo/tagged :as any)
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

/// A fold in a `rule`'s premise is refused at the check, saying a fold
/// stands only in a head that derives or as the term of a read in a
/// premise, and nothing of the document is written: an effect's premises
/// are not lifted to a fold's relation (#1154). A fold in a map-form
/// `induce`'s premise is, and reads the primary where it names no layer
/// (`it_folds_what_the_primary_holds_where_a_direct_read_names_no_layer`).
#[dialog_common::test]
async fn it_refuses_a_fold_in_an_effects_premise() -> Result<()> {
    let document = r#"(concept :todo/tag :the app.todo/tag :as text)
        (concept :todo/poke :the app.todo/poke :as {:item entity})
        (concept :todo/counted :the app.todo/counted :as natural)
        (concept :todo/note :the app.todo/note :as text)
        (assert (todo:9 :todo/note "beside"))
        (rule (_ :todo/poke! {:item ?t}) @name :app.todo/count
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
        .submit(
            "(concept :todo/note :the app.todo/note :as text) (select (?t :todo/note ?x :in _))",
        )
        .await?
        .0;
    assert!(held.is_empty(), "nothing is written: {held:?}");
    Ok(())
}

/// A view read in a layer a variable names, by a select or by a call
/// from another view, is refused at the check, `Error::InNoLayer`, naming
/// the remedy, the layer on the view's premises, and nothing of the
/// document is written: what a view concludes is in the primary.
#[dialog_common::test]
async fn it_refuses_a_view_read_in_a_layer_a_variable_names() -> Result<()> {
    for read in [
        "(select (todo:1 :todo/item {:html ?h} :in ?l))",
        "(concept :todo/card :the app.todo/card :as {:html any})
         (view/html (?t :todo/card ?html)
           (?t :todo/item {:html ?item} :in ?l)
           (?html = [:div ?item]))",
    ] {
        let document = format!(
            r#"{DECLARED} (concept :todo/note :the app.todo/note :as text)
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
                Some(Error::InNoLayer(_, layer)) if layer == "?l"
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
            matches!(refused, Err(Ok(Error::InNoLayer(..)))),
            "{read}: {refused:?}"
        );
        let held = notebook
            .submit(
                "(concept :todo/note :the app.todo/note :as text) (select (?t :todo/note ?x :in _))",
            )
            .await?
            .0;
        assert!(held.is_empty(), "{read}: nothing is written: {held:?}");
    }
    Ok(())
}
