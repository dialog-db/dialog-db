//! Documents in the notation, run on a real branch.
//!
//! Each test opens a repository, submits documents, and reads the
//! report back. Nothing here stands in for Dialog-DB: a concept
//! application is a concept query, a rule is a rule the branch stores
//! and fires, and a command asserted is a dispatched transient.
//!
//! Each test is the one writer of its branch, so it publishes with the
//! call that fails when a commit loses a race, which is deprecated for
//! `Branch::transact`.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::{Error, Signature, Syntax, read};
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::query::Output as _;
use dialog_query::{Any, AttributeDescriptor, ConceptConclusion, ConceptQuery, Term};
use serde_json::json;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The report of a document.
async fn report<E: dialog_notation::apply::Writer>(
    notebook: &mut Notebook<E>,
    text: &str,
) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

const TODO: &str = r#"
    (claim (:todo/list entity) :xyz.todo/list)
    (claim (:todo/text text) :xyz.todo/text)
    (claim (:todo/state [:open :done]) :xyz.todo/state)
    (concept (?t :todo/item {:list ?l :text ?x :state ?s})
      (?t :todo/list ?l) (?t :todo/text ?x) (?t :todo/state ?s))

    ; Adding a to-do, and completing one: commands, held on the channel
    ; for one round.
    (command (:todo/add! {:todo entity :list entity :text text}) :xyz.todo/add)
    (command (:todo/complete! {:todo entity}) :xyz.todo/complete)

    ; Adding a to-do opens it.
    (assert (?t :todo/list ?l :todo/text ?x :todo/state :open)
      (_ :todo/add! {:todo ?t :list ?l :text ?x}))

    ; Completing one writes its state alone.
    (assert (?t :todo/state :done)
      (_ :todo/complete! {:todo ?t}))
"#;

/// `TODO` in the older spelling, for the tests that go with the older
/// pipeline.
const LEGACY_TODO: &str = r#"
    (concept (todo ?t list: ?l text: ?x state: ?s)
      (xyz.todo/list of: ?t is: ?l as: :entity cardinality: :one) (xyz.todo/text of: ?t is: ?x as: :text cardinality: :one) (xyz.todo/state of: ?t is: ?s as: :entity cardinality: :one))

    ; Adding a to-do, and completing one: commands, a concept each
    ; whose head names no entity, its lines on the channel.
    (concept (todo/add todo: ?t list: ?l text: ?x)
      (xyz.todo.add/todo of: ?c is: ?t as: :entity in: :channel cardinality: :many)
      (xyz.todo.add/list of: ?c is: ?l as: :entity in: :channel cardinality: :many)
      (xyz.todo.add/text of: ?c is: ?x as: :text in: :channel cardinality: :many))
    (concept (todo/complete todo: ?t)
      (xyz.todo.complete/todo of: ?c is: ?t as: :entity in: :channel cardinality: :many))

    ; Adding a to-do opens it.
    (rule (assert (todo ?t list: ?l text: ?x state: :open))
      (todo/add todo: ?t list: ?l text: ?x))

    ; A write says every field, so one that changes the state alone
    ; writes the relation, not the concept.
    (rule (assert (xyz.todo/state of: ?t is: :done as: :entity cardinality: :one))
      (todo/complete todo: ?t))
"#;

/// A concept is defined, the facts it reads written by a rule a command
/// fires, and read back through the concept.
#[dialog_common::test]
async fn it_defines_a_concept_and_runs_a_command_through_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(TODO).await?;
    assert!(diagnostics.is_empty());

    notebook
        .submit(
            r#"(:todo/add! {:todo todo:1 :list list:home :text "Buy milk"})
               (:todo/add! {:todo todo:2 :list list:home :text "Call mum"})
               (:todo/add! {:todo todo:3 :list list:work :text "Ship it"})"#,
        )
        .await?;

    assert_eq!(
        report(
            &mut notebook,
            "(select (?t :todo/item {:text ?x :state ?s}))"
        )
        .await?,
        vec![
            r#"(todo:1 :todo/item {:list list:home :state :open :text "Buy milk"})"#,
            r#"(todo:2 :todo/item {:list list:home :state :open :text "Call mum"})"#,
            r#"(todo:3 :todo/item {:list list:work :state :open :text "Ship it"})"#,
        ]
    );

    notebook.submit("(:todo/complete! {:todo todo:2})").await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?t :todo/item {:text ?x :list list:home :state :open}))"
        )
        .await?,
        vec![r#"(todo:1 :todo/item {:list list:home :state :open :text "Buy milk"})"#],
        "a row lists its fields by label: a tree keeps no order of them"
    );

    // The command held for one round and is not on the branch: read
    // as any relation is, it has no rows.
    assert!(
        report(
            &mut notebook,
            "(select (?c :todo/add! {:todo ?t :text ?x}))"
        )
        .await?
        .is_empty()
    );
    Ok(())
}

/// The order of a document's forms does not matter: here the commands
/// are issued and the rules written above the concepts they use. A
/// second document relies on what the first installed.
#[dialog_common::test]
async fn it_runs_a_document_whose_uses_stand_above_its_declarations() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (rows, diagnostics) = notebook
        .submit(
            r#"(:todo/add! {:todo todo:1 :list list:home :text "Buy milk"})
               (assert (?t :todo/list ?l :todo/text ?x :todo/state :open)
                 (_ :todo/add! {:todo ?t :list ?l :text ?x}))
               (select (?t :todo/text ?x))
               (command (:todo/add! {:todo entity :list entity :text text}) :xyz.todo/add)
               (concept (?t :todo/item {:list ?l :text ?x :state ?s})
                 (?t :todo/list ?l) (?t :todo/text ?x) (?t :todo/state ?s))
               (claim (:todo/list entity) :xyz.todo/list)
               (claim (:todo/text text) :xyz.todo/text)
               (claim (:todo/state [:open :done]) :xyz.todo/state)"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(rows, vec![r#"(todo:1 :todo/text "Buy milk")"#]);

    // The next document uses the concept, the command and the rule the
    // first one installed.
    notebook
        .submit(r#"(:todo/add! {:todo todo:2 :list list:home :text "Call mum"})"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?t :todo/item {:text ?x :state :open}))"
        )
        .await?,
        vec![
            r#"(todo:1 :todo/item {:list list:home :state :open :text "Buy milk"})"#,
            r#"(todo:2 :todo/item {:list list:home :state :open :text "Call mum"})"#,
        ]
    );
    Ok(())
}

/// A command's rule makes the entity of what it creates with
/// `entity/from`: the same list and text make one to-do, on every
/// device, and it is the entity `entity/from` makes of the same list and
/// text written.
#[dialog_common::test]
async fn it_makes_an_entity_with_id_in_a_rule() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:todo/list entity) :xyz.todo/list)
               (claim (:todo/text text) :xyz.todo/text)
               (claim (:todo/state [:open :done]) :xyz.todo/state)
               (concept (?t :todo/item {:list ?l :text ?x :state ?s})
                 (?t :todo/list ?l) (?t :todo/text ?x) (?t :todo/state ?s))
               (command (:todo/add! {:list entity :text text}) :xyz.todo/add)
               (assert (?t :todo/list ?l :todo/text ?x :todo/state :open)
                 (_ :todo/add! {:list ?l :text ?x})
                 ({:list ?l :text ?x} entity/from ?t))"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    for _ in 0..2 {
        notebook
            .submit(r#"(:todo/add! {:list list:home :text "Buy milk"})"#)
            .await?;
    }
    let todos = report(&mut notebook, "(select (?t :todo/item {:text ?x}))").await?;
    assert_eq!(todos.len(), 1, "{todos:?}");
    assert!(todos[0].starts_with("(id:"), "{todos:?}");

    let named = report(
        &mut notebook,
        r#"(select (?t :todo/text ?x) ({:list list:home :text "Buy milk"} entity/from ?t))"#,
    )
    .await?;
    let entity = |row: &str| {
        row.trim_start_matches('(')
            .split_whitespace()
            .next()
            .map(str::to_string)
    };
    assert_eq!(named.len(), 1, "{named:?}");
    assert_eq!(entity(&named[0]), entity(&todos[0]), "{named:?}");
    Ok(())
}

const COLLECTIONS: &str = "
    (claim (:notebook/entry* {position entity}) :xyz.example.notebook)
    (claim (:element/method {text text}) :xyz.tonk.element.method)";

/// A collection's entries are a keyed claim's: a notebook's blocks by
/// their position, an element's methods by their name. Each entry is
/// asserted by its key, read a row a key, read and written by rules, and
/// a key of the wrong shape is refused. A retract that leaves out the key
/// or the value is refused.
#[dialog_common::test]
async fn it_reads_and_writes_the_entries_of_a_collection() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!(
            r#"{COLLECTIONS}
               (assert (notebook:1 :notebook/entry* {{"N1" block:a}}))
               (assert (notebook:1 :notebook/entry* {{"N2" block:b}}))
               (assert (element:x :element/method {{"render" "return 1"}}))
               (assert (element:x :element/method {{"update" "return 2"}}))"#
        ))
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        report(
            &mut notebook,
            "(select (notebook:1 :notebook/entry* {?p ?x}))"
        )
        .await?,
        vec![
            r#"(notebook:1 :notebook/entry* {"N1" block:a})"#,
            r#"(notebook:1 :notebook/entry* {"N2" block:b})"#,
        ]
    );
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?e :element/method {"update" ?s}))"#
        )
        .await?,
        vec![r#"(element:x :element/method {"update" "return 2"})"#]
    );
    // One entry written by its key, as tonk's element writes its
    // methods; and read the same way.
    notebook
        .submit(r#"(assert (element:x :element/method {"released" "return 3"}))"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?e :element/method {"released" ?s}))"#
        )
        .await?,
        vec![r#"(element:x :element/method {"released" "return 3"})"#]
    );
    // One entry, by its key.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (notebook:1 :notebook/entry* {"N2" ?x}))"#
        )
        .await?,
        vec![r#"(notebook:1 :notebook/entry* {"N2" block:b})"#]
    );

    // A concept reads every entry, its key bound, and a rule writes an
    // entry under a key its premises bind.
    notebook
        .submit(
            r#"(claim (:move/to entity) :xyz.move/to)
               (claim (:move/at text) :xyz.move/at)
               (concept (?x :block/placed* {:at ?p}) (?b :notebook/entry* {?p ?x}))
               (assert (?b :notebook/entry* {?p ?x})
                 (?x :move/to ?b)
                 (?x :move/at ?p))
               (assert (block:c :move/to notebook:1))
               (assert (block:c :move/at "N3"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?x :block/placed* {:at ?p}))").await?,
        vec![
            r#"(block:a :block/placed* {:at "N1"})"#,
            r#"(block:b :block/placed* {:at "N2"})"#,
            r#"(block:c :block/placed* {:at "N3"})"#,
        ]
    );

    // Two entries of one sequence, their keys compared: an entry is
    // stray when another of its notebook's entries sorts first.
    notebook
        .submit(
            "(concept (?x :block/stray* {:at ?p})
               (?b :notebook/entry* {?p ?x})
               (?b :notebook/entry* {?q ?y})
               (?q < ?p))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?x :block/stray* {:at ?p}))").await?,
        vec![
            r#"(block:b :block/stray* {:at "N2"})"#,
            r#"(block:c :block/stray* {:at "N3"})"#,
        ]
    );

    let why = |result: Result<(Vec<String>, Vec<dialog_notation::Diagnostic>)>| {
        result.map_err(|error| error.downcast::<Error>())
    };
    let shape = notebook
        .submit(r#"(assert (notebook:1 :notebook/entry* {"first" block:d}))"#)
        .await;
    assert!(matches!(why(shape), Err(Ok(Error::Unpositioned(_, key))) if key == "\"first\""));
    // A retract of one entry, its entity, key and value written,
    // retracts that entry, and its neighbours stay. One that leaves out
    // the key or the value is refused.
    for undecided in [
        "(retract (notebook:1 :notebook/entry* {_ block:b}))",
        r#"(retract (notebook:1 :notebook/entry* {"N1" _}))"#,
    ] {
        let refused = notebook.submit(undecided).await;
        assert!(
            matches!(why(refused), Err(Ok(Error::Refused(said))) if said.starts_with("a write with no premise needs")),
            "{undecided}"
        );
    }
    notebook
        .submit(r#"(retract (notebook:1 :notebook/entry* {"N1" block:a}))"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (notebook:1 :notebook/entry* {?p ?x}))"
        )
        .await?,
        vec![
            r#"(notebook:1 :notebook/entry* {"N2" block:b})"#,
            r#"(notebook:1 :notebook/entry* {"N3" block:c})"#,
        ]
    );
    // And in a rule: a placement takes every other entry of its block
    // out, as the notebook's rule does.
    notebook
        .submit(
            r#"(command (:block/place! {:subject entity :notebook entity :key text})
                 :xyz.block/place)
               (assert (?n :notebook/entry* {?k ?b})
                 (_ :block/place! {:subject ?b :notebook ?n :key ?k}))
               (retract (?n :notebook/entry* {?old ?b})
                 (_ :block/place! {:subject ?b :notebook ?n :key ?k})
                 (?n :notebook/entry* {?old ?b})
                 (?old != ?k))"#,
        )
        .await?;
    notebook
        .submit(r#"(:block/place! {:subject block:b :notebook notebook:1 :key "N4"})"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (notebook:1 :notebook/entry* {?p ?x}))"
        )
        .await?,
        vec![
            r#"(notebook:1 :notebook/entry* {"N3" block:c})"#,
            r#"(notebook:1 :notebook/entry* {"N4" block:b})"#,
        ]
    );
    Ok(())
}

/// A text that spans lines is kept and read back as written, newlines,
/// quotes and backslashes in it: a method's source, as tonk's elements
/// hold them.
#[dialog_common::test]
async fn it_keeps_a_text_that_spans_lines() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:el/source text) :xyz.el/source)
               (assert (el:1 :el/source "render() {
  return `<p class=\"a\">\\n</p>`;
}"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?e :el/source ?s))").await?,
        vec![
            r#"(el:1 :el/source "render() {
  return `<p class=\"a\">\\n</p>`;
}")"#
        ]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A write at the top level with premises runs once, over what the
/// premises match as the branch stood, and is never installed: a to-do
/// added after it is not touched. Under `:one` the write succeeds the
/// claim the cell holds, as any `last` write on main does.
#[dialog_common::test]
async fn it_writes_once_what_its_premises_match() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (todo ?t text: ?x state: ?s)
                 (xyz.todo/text of: ?t is: ?x as: :text cardinality: :one)
                 (xyz.todo/state of: ?t is: ?s as: [:open :done] cardinality: :one))
               (assert (todo todo:1 text: "Call mom" state: :open))
               (assert (todo todo:2 text: "Buy milk" state: :open))"#,
        )
        .await?;
    notebook
        .submit(
            r#"(assert (xyz.todo/state of: ?t is: :done as: :entity cardinality: :one)
                 (todo ?t text: "Call mom" ...))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo ?t text: ?x state: ?s))").await?,
        vec![
            r#"(xyz.todo todo:1 state: :done text: "Call mom")"#,
            r#"(xyz.todo todo:2 state: :open text: "Buy milk")"#,
        ]
    );
    // Every claim the cell holds: the write succeeded the one it read.
    let claims = report(&mut notebook, "(select (xyz.todo todo:1 state: ?s))").await?;
    assert_eq!(claims, vec!["(xyz.todo todo:1 state: :done)"]);

    // Never installed: a to-do the premises would match, added later, is
    // left as it is.
    notebook
        .submit(r#"(assert (todo todo:3 text: "Call mom" state: :open))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo todo:3 state: ?s ...))").await?,
        vec!["(xyz.todo todo:3 state: :open)"]
    );

    // A retract with premises, of what it matched.
    notebook
        .submit(
            r#"(retract (xyz.todo/text of: ?t is: ?x as: :text cardinality: :one)
                 (todo ?t text: ?x state: :done))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo ?t text: ?x ...))").await?,
        vec![
            r#"(xyz.todo todo:2 text: "Buy milk")"#,
            r#"(xyz.todo todo:3 text: "Call mom")"#,
        ]
    );

    let why = |result: Result<(Vec<String>, Vec<dialog_notation::Diagnostic>)>| {
        result.map_err(|error| error.downcast::<Error>())
    };
    let unbound = notebook
        .submit(r#"(assert (xyz.todo/tag ?t ?g) (todo ?t text: "Buy milk" ...))"#)
        .await;
    assert!(
        matches!(why(unbound), Err(Ok(Error::Refused(said))) if said.contains("is bound by it, and ?g is not"))
    );
    let command = notebook
        .submit(
            r#"(concept (todo/ping todo: ?t)
                 (xyz.todo.ping/todo of: ?c is: ?t as: :entity in: :channel cardinality: :many))
               (assert (todo/ping todo: ?t) (todo ?t text: "Buy milk" ...))"#,
        )
        .await;
    assert!(
        matches!(why(command), Err(Ok(Error::Unsupported(said))) if said.contains("whether a command at the top level takes premises"))
    );
    Ok(())
}

/// A read that leaves a field out, by naming only the members it reads
/// of a record, matches anything there, in a select and a concept's
/// premise: the field is still read, so an entity that holds no claim of
/// it is no instance. A concept reading the field it leaves out with `_`
/// answers the same.
#[dialog_common::test]
async fn it_reads_a_concept_with_a_parameter_left_out() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:todo/text text) :xyz.todo/text)
               (claim (:todo/state [:open :done]) :xyz.todo/state)
               (concept (?t :todo/item {:text ?x :state ?s})
                 (?t :todo/text ?x)
                 (?t :todo/state ?s))
               (assert (todo:1 :todo/text "Call mom" :todo/state :open))
               (assert (todo:2 :todo/text "Buy milk" :todo/state :done))
               (assert (todo:3 :todo/text "No state"))
               (concept (?t :todo/said {:text ?x}) (?t :todo/item {:text ?x}))
               (concept (?t :todo/shown ?x) (?t :todo/text ?x) (?t :todo/state _))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/item {:text ?x}))").await?,
        vec![
            r#"(todo:1 :todo/item {:state :open :text "Call mom"})"#,
            r#"(todo:2 :todo/item {:state :done :text "Buy milk"})"#,
        ]
    );
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/shown ?x))").await?,
        vec![
            r#"(todo:1 :todo/shown "Call mom")"#,
            r#"(todo:2 :todo/shown "Buy milk")"#,
        ]
    );
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/said {:text ?x}))").await?,
        vec![
            r#"(todo:1 :todo/said {:text "Call mom"})"#,
            r#"(todo:2 :todo/said {:text "Buy milk"})"#,
        ]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A write through an older concept says every field: one that leaves
/// a field out is refused.
#[dialog_common::test]
async fn it_refuses_a_write_through_a_concept_that_leaves_a_field_out() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (todo ?t text: ?x state: ?s)
                 (xyz.todo/text of: ?t is: ?x as: :text cardinality: :one)
                 (xyz.todo/state of: ?t is: ?s as: [:open :done] cardinality: :one))"#,
        )
        .await?;
    let partial = notebook
        .submit(r#"(assert (todo todo:4 text: "Half"))"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&partial, Err(Ok(Error::Refused(why))) if why.contains("a write says every field")),
        "{partial:?}"
    );
    Ok(())
}

/// Equality and inequality stand as premises, `(?a = ?b)` and
/// `(?a != ?b)`. `!=` is the absence of `=`.
#[dialog_common::test]
async fn it_compares_with_equality_and_inequality() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:pair/left text) :xyz.pair/left)
               (claim (:pair/right text) :xyz.pair/right)
               (assert (pair:1 :pair/left "a" :pair/right "a"))
               (assert (pair:2 :pair/left "a" :pair/right "b"))
               (concept (?p :pair/same {:left ?l})
                 (?p :pair/left ?l :pair/right ?r)
                 (?l = ?r))
               (concept (?p :pair/other {:left ?l})
                 (?p :pair/left ?l :pair/right ?r)
                 (?l != ?r))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?p :pair/same {:left ?l}))").await?,
        vec![r#"(pair:1 :pair/same {:left "a"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (?p :pair/other {:left ?l}))").await?,
        vec![r#"(pair:2 :pair/other {:left "a"})"#]
    );
    let twice = notebook
        .submit(
            "(select (?p :pair/left ?l)
               (?p :pair/right ?r)
               (unless (?l != ?r)))",
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&twice, Err(Ok(Error::Unsupported(why))) if why.contains("`!=` inside what must not hold")),
        "{twice:?}"
    );
    Ok(())
}

/// `dialog/position` makes the key of an entry between two others, so
/// an entry written between two sorts between them.
#[dialog_common::test]
async fn it_places_an_entry_between_two_with_dialog_position() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{COLLECTIONS}
               (command (:block/insert! {{:block entity :notebook entity :after text :before text}})
                 :xyz.block/insert)
               (assert (?b :notebook/entry* {{?at ?x}})
                 (_ :block/insert! {{:block ?x :notebook ?b :after ?lo :before ?hi}})
                 ({{:member ?x :after ?lo :before ?hi}} dialog/position ?at))
               (concept (?x :block/between* {{:at ?k}})
                 (?b :notebook/entry* {{?k ?x}})
                 (?b :notebook/entry* {{?lo block:a}})
                 (?b :notebook/entry* {{?hi block:c}})
                 (?lo < ?k)
                 (?k < ?hi))
               (:block/insert! {{:block block:a :notebook notebook:1 :after "" :before ""}})"#
        ))
        .await?;
    let first = report(
        &mut notebook,
        "(select (notebook:1 :notebook/entry* {?k block:a}))",
    )
    .await?;
    assert_eq!(first.len(), 1, "{first:?}");
    // `(notebook:1 :notebook/entry* {"N1" block:a})`: the key.
    let key = |row: &str| {
        row.split_once("{\"")
            .and_then(|(_, rest)| rest.split_once('"'))
            .map(|(key, _)| key.to_string())
            .unwrap_or_default()
    };
    let a = key(&first[0]);
    notebook
        .submit(&format!(
            r#"(:block/insert! {{:block block:c :notebook notebook:1 :after "{a}" :before ""}})"#
        ))
        .await?;
    let last = report(
        &mut notebook,
        "(select (notebook:1 :notebook/entry* {?k block:c}))",
    )
    .await?;
    let c = key(&last[0]);
    assert!(a < c, "{a} {c}");
    notebook
        .submit(&format!(
            r#"(:block/insert! {{:block block:b :notebook notebook:1 :after "{a}" :before "{c}"}})"#
        ))
        .await?;
    let between = report(&mut notebook, "(select (?x :block/between* {:at ?k}))").await?;
    assert_eq!(between.len(), 1, "{between:?}");
    assert!(
        between[0].starts_with("(block:b :block/between* "),
        "{between:?}"
    );
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

/// A subjectless send derives its subject from its relation and payload.
/// Writing the subject explicitly keeps that entity and supersedes its earlier payload.
#[dialog_common::test]
async fn it_reads_the_entity_of_the_command_that_fired() -> Result<()> {
    command_subject(Notebook::open().await?).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_entity_of_the_command_that_fired_on_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    command_subject(Notebook::on(operator, branch)?).await
}

async fn command_subject<E: dialog_notation::apply::Writer>(
    mut notebook: Notebook<E>,
) -> Result<()> {
    notebook
        .submit(
            r#"(claim (:todo/list entity) :xyz.todo/list)
               (claim (:todo/text text) :xyz.todo/text)
               (claim (:todo/tag text) :xyz.todo/tag)
               (command (:todo/add! {:list entity :text text}) :xyz.todo/add)
               (assert (?c :todo/list ?l :todo/text ?x)
                 (?c :todo/add! {:list ?l :text ?x}))"#,
        )
        .await?;
    notebook
        .submit(r#"(:todo/add! {:list list:home :text "Buy milk"})"#)
        .await?;
    let todos = report(&mut notebook, "(select (?t :todo/text ?x))").await?;
    assert_eq!(todos.len(), 1, "{todos:?}");
    // The command's entity is what its attribute and payload derive.
    notebook
        .submit(
            r#"(assert (?t :todo/tag "made")
                 ({:relation :xyz.todo/add :payload {:list list:home :text "Buy milk"}}
                  entity/from ?t))"#,
        )
        .await?;
    let tagged = report(&mut notebook, "(select (?t :todo/tag ?g))").await?;
    let entity = |row: &str| {
        row.trim_start_matches('(')
            .split_whitespace()
            .next()
            .map(str::to_string)
    };
    assert_eq!(
        entity(&tagged[0]),
        entity(&todos[0]),
        "{tagged:?} {todos:?}"
    );

    notebook
        .submit(
            r#"(todo:9 :todo/add! {:list list:home :text "first"})
                         (todo:9 :todo/add! {:list list:home :text "second"})"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo:9 :todo/text ?x))").await?,
        [r#"(todo:9 :todo/text "second")"#]
    );
    notebook
        .submit(r#"(assert (todo:9 :todo/add! {:list list:home :text "third"}))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo:9 :todo/text ?x))").await?,
        [r#"(todo:9 :todo/text "third")"#]
    );
    notebook
        .submit(
            r#"(claim (:todo/request entity) :xyz.todo/request)
                       (assert (?t :todo/add! {:list ?l :text "fourth"}) (?t :todo/request ?l))
                       (assert (todo:9 :todo/request list:home))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo:9 :todo/text ?x))").await?,
        [r#"(todo:9 :todo/text "fourth")"#]
    );
    Ok(())
}

/// A second claim may name an attribute a command uses. Deductions concluding
/// into a channel are refused for both ordinary claims and macro-written ones.
#[dialog_common::test]
async fn it_writes_a_command_through_another_claim_and_refuses_a_channel_conclusion() -> Result<()>
{
    channel_alias(Notebook::open().await?).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_a_command_through_another_claim_and_refuses_a_channel_conclusion_on_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    channel_alias(Notebook::on(operator, branch)?).await
}

async fn channel_alias<E: dialog_notation::apply::Writer>(mut notebook: Notebook<E>) -> Result<()> {
    notebook
        .submit(
            r#"(claim (:todo/list entity) :xyz.todo/list)
        (claim (:todo/text text) :xyz.todo/text)
        (command (:todo/add! {:list entity :text text}) :xyz.todo/add)
        (claim (:todo/request {:list entity :text text} :in :channel) :xyz.todo/add)
        (claim (:todo/stored {:list entity :text text}) :xyz.todo/add)
        (assert (?c :todo/text ?x) (?c :todo/add! {:list _ :text ?x}))
        (assert (todo:1 :todo/list list:home))"#,
        )
        .await?;
    for (written, expected) in [
        (
            r#"(assert (todo:9 :todo/request {:list list:home :text "direct"}))"#,
            "direct",
        ),
        (
            r#"(assert (?t :todo/request {:list ?l :text "rule"}) (?t :todo/list ?l))
             (assert (todo:9 :todo/list list:work))"#,
            "rule",
        ),
    ] {
        notebook.submit(written).await?;
        assert_eq!(
            report(&mut notebook, "(select (todo:9 :todo/text ?x))").await?,
            [format!("(todo:9 :todo/text \"{expected}\")")]
        );
    }
    notebook
        .submit(r#"(assert (todo:2 :todo/stored {:list list:work :text "kept"}))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo:2 :todo/stored ?v))").await?,
        [r#"(todo:2 :todo/stored {:list list:work :text "kept"})"#]
    );
    assert!(
        report(&mut notebook, "(select (todo:2 :todo/text ?v))")
            .await?
            .is_empty()
    );
    let before = notebook.branch.revision();
    let mismatch = notebook
        .submit("(claim (:todo/request* {:text text} :in :channel) :xyz.todo/add)")
        .await;
    assert!(
        matches!(
            mismatch.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Uncardinal(..)))
        ),
        "{mismatch:?}"
    );
    assert_eq!(notebook.branch.revision(), before);
    for written in [
        "(deduce (?t :todo/add! {:list ?l :text \"d\"}) (?t :todo/list ?l))",
        "(deduce (?t :todo/add! {:list ?l :text \"d\"}) (?t :todo/list ?l) ({:relation :xyz.todo/add :payload {:list ?l :text \"d\"}} entity/from ?t))",
        "(deduce (?t :todo/request {:list ?l :text \"d\"}) (?t :todo/list ?l))",
        "(concept (?t :todo/request {:list ?l :text \"d\"}) (?t :todo/list ?l))",
    ] {
        let result = notebook.submit(written).await;
        assert!(
            matches!(
                result.as_ref().map_err(|e| e.downcast_ref::<Error>()),
                Err(Some(Error::Concluded(_)))
            ),
            "{written}: {result:?}"
        );
        assert_eq!(notebook.branch.revision(), before);
    }
    for selector in ["claim/one", "claim/many"] {
        let written = format!(
            r#"(induce {{:assert #{{(:channel {selector} {{:the :xyz.todo/add :of todo:9 :is {{:list list:home :text "{selector}"}}}})}}}})"#
        );
        notebook.submit(&written).await?;
        assert_eq!(
            report(&mut notebook, "(select (todo:9 :todo/text ?x))").await?,
            [format!("(todo:9 :todo/text \"{selector}\")")]
        );
    }
    notebook
        .submit(r#"(:todo/add! {:list list:home :text "Buy milk"})"#)
        .await?;
    assert_eq!(
        report(&mut notebook, r#"(select (?t :todo/text "Buy milk"))"#)
            .await?
            .len(),
        1
    );
    Ok(())
}

/// A deduced fact is in no layer: a deduction, `deduce` or a concept, may
/// not say where its conclusion goes. One that concludes into a channel,
/// the default `:channel` or a named one, through `:in` or through the
/// claim it concludes, is refused at the check, `Error::Concluded`; into
/// any other layer, named, the session's, a memory or a variable the body
/// binds, `Error::Placed`. Nothing is installed. An inductive rule may
/// say where what it asserts goes: one asserting into `channel:outbox`
/// is accepted and runs.
#[dialog_common::test]
async fn it_refuses_a_deduction_concluding_into_a_channel_and_takes_an_induction() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:doc/title text) :xyz.doc/title)
        (claim (:mail/body text) :xyz.mail/body)
        (claim (:mail/queued text :in :channel) :xyz.mail/queued)
        (claim (:mail/note {:text text} :in :channel) :xyz.mail/note)
        (claim (:mail/card {:text text}) :xyz.mail/card)
        (claim (:mail/kept text :in :session) :xyz.mail/kept)
        (claim (:doc/layer entity) :xyz.doc/layer)
        (assert (doc:1 :doc/title "hello"))"#,
        )
        .await?;
    let before = notebook.branch.revision();
    for written in [
        "(deduce (?d :mail/body ?t :in :channel) (?d :doc/title ?t))",
        "(deduce (?d :mail/body ?t :in channel:outbox) (?d :doc/title ?t))",
        "(deduce (?d :mail/queued ?t) (?d :doc/title ?t))",
        "(concept (?d :mail/note {:text ?t}) (?d :doc/title ?t))",
        "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t :in channel:outbox)}})",
    ] {
        let result = notebook.submit(written).await;
        assert!(
            matches!(
                result.as_ref().map_err(|e| e.downcast_ref::<Error>()),
                Err(Some(Error::Concluded(_)))
            ),
            "{written}: {result:?}"
        );
        assert_eq!(
            notebook.branch.revision(),
            before,
            "{written}: nothing is installed"
        );
    }
    // Nor into any other layer: a deduced fact is in no layer, whether
    // the layer is named, the session's, a memory, or bound by the body.
    // Each is `Error::Placed`, nothing installed.
    for (written, layer) in [
        (
            "(deduce (?d :mail/body ?t :in session:draft) (?d :doc/title ?t))",
            "session:draft",
        ),
        (
            "(deduce (?d :mail/body ?t :in :session) (?d :doc/title ?t))",
            ":session",
        ),
        (
            "(deduce (?d :mail/body ?t :in :memory) (?d :doc/title ?t))",
            ":memory",
        ),
        (
            "(deduce (?d :mail/body ?t :in ?l) (?d :doc/title ?t) (?d :doc/layer ?l))",
            "?l",
        ),
        ("(deduce (?d :mail/kept ?t) (?d :doc/title ?t))", ":session"),
        (
            "(deduce {:when #{(?d :doc/title ?t)} :assert #{(?d :mail/body ?t :in session:draft)}})",
            "session:draft",
        ),
    ] {
        let result = notebook.submit(written).await;
        assert!(
            matches!(
                result.as_ref().map_err(|e| e.downcast_ref::<Error>()),
                Err(Some(Error::Placed(_, said))) if said == layer
            ),
            "{written}: {result:?}"
        );
        assert_eq!(
            notebook.branch.revision(),
            before,
            "{written}: nothing is installed"
        );
    }
    // A concept's head is one relation of one subject: it names no layer.
    let placed = notebook
        .submit("(concept (?d :mail/card {:text ?t} :in channel:outbox) (?d :doc/title ?t))")
        .await;
    assert!(
        matches!(
            placed.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Refused(why))) if why.contains("is no head of a concept")
        ),
        "{placed:?}"
    );
    assert_eq!(notebook.branch.revision(), before, "nothing is installed");
    // An induction says where it writes: into a named channel, it runs.
    let (_, diagnostics) = notebook
        .submit("(assert (?d :mail/body ?t :in channel:outbox) (?d :doc/title ?t))")
        .await?;
    assert!(
        diagnostics.iter().all(|d| d.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_ne!(
        notebook.branch.revision(),
        before,
        "the induction is installed"
    );
    Ok(())
}

/// A case a listing does not list is refused however the variable written
/// into the listing is bound, `Error::Unlisted`, and nothing is written:
/// through an equality with a variable read as a wider type, through a
/// formula's output, and by what a `deduce` concludes. A variable an
/// equality ties to a listed case, or to one read through the listing,
/// is taken. A type no value of which is the claim's says so in words an
/// author reads, "no text is an entity".
#[dialog_common::test]
async fn it_refuses_an_unlisted_case_through_an_equality_a_formula_or_a_deduction() -> Result<()> {
    let claims = r#"(claim (:k/lvl [:low :mid :high]) :xyz.k/lvl)
        (claim (:k/d [:low :mid :high]) :xyz.k/d)
        (claim (:k/raw keyword) :xyz.k/raw)
        (claim (:k/name text) :xyz.k/name)
        (claim (:k/ref entity) :xyz.k/ref)"#;
    let lvl = "(select (?t :k/lvl ?v))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(claims).await?;
    notebook
        .submit("(assert (x:1 :k/raw :huge)) (assert (x:1 :k/name \"n\"))")
        .await?;
    for (text, variable, bound) in [
        (
            "(assert (?t :k/lvl ?l) (?t :k/raw ?r) (?l = ?r))",
            "?l",
            "keyword",
        ),
        (
            "(assert (?t :k/lvl ?l) (?t :k/raw ?r) ({:relation :xyz.k/raw :payload ?r} entity/from ?l))",
            "?l",
            "entity",
        ),
        ("(deduce (?t :k/d ?l) (?t :k/raw ?l))", "?l", "keyword"),
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Unlisted(unlisted)))
                if unlisted.variable == variable && unlisted.bound == bound
                    && unlisted.listing == "[:low :mid :high]"),
            "{text}: {refused:?}"
        );
        assert_eq!(
            report(&mut notebook, lvl).await?,
            Vec::<String>::new(),
            "{text}: nothing is written"
        );
        assert_eq!(
            report(&mut notebook, "(select (?t :k/d ?v))").await?,
            Vec::<String>::new(),
            "{text}: nothing is concluded"
        );
    }
    // Tied to a listed case: taken.
    notebook
        .submit("(assert (?t :k/lvl ?l) (?t :k/raw ?r) (?l = :mid))")
        .await?;
    assert_eq!(report(&mut notebook, lvl).await?, vec!["(x:1 :k/lvl :mid)"]);
    // Tied to a variable read through the listing: taken.
    notebook
        .submit("(deduce (?t :k/d ?l) (?t :k/lvl ?m) (?l = ?m))")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :k/d ?v))").await?,
        vec!["(x:1 :k/d :mid)"]
    );
    // The type mismatch says its article.
    let mistyped = notebook
        .submit("(assert (?t :k/ref ?n) (?t :k/name ?n))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&mistyped, Err(Ok(error @ Error::Mistyped(_)))
            if error.to_string().contains("no text is an entity")
                && error.to_string().contains("from an entity")),
        "{mistyped:?}"
    );
    Ok(())
}

/// A view, selected, checks to its subscription, which nothing writes:
/// a document that defines and selects one is written, and the select
/// answered with the view's value, its rendering left to whoever draws it.
#[dialog_common::test]
async fn it_compiles_a_view_to_its_plan() -> Result<()> {
    let document = r#"(claim (:todo/title text) :xyz.todo/title)
                      (claim (:todo/row {:html any}) :app.todo/row)
                      (assert (todo:1 :todo/title "Buy milk"))
                      (view/html (?t :todo/row ?row) (?t :todo/title ?title) (?row = [:li ?title]))
                      (select (?t :todo/row {:html ?row}))"#;
    let mut notebook = Notebook::open().await?;
    let (rows, diagnostics) = notebook.submit(document).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(rows, vec![r#"(todo:1 :todo/row {:html [:li "Buy milk"]})"#]);
    let checked = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        document,
    );
    let subscriptions: Vec<&dialog_notation::view::shape::Subscription> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            dialog_notation::Step::Subscribed(subscription) => Some(&**subscription),
            _ => None,
        })
        .collect();
    let [subscription] = subscriptions.as_slice() else {
        panic!("one view: {:?}", checked.steps());
    };
    let shaped = &subscription.shaped;
    assert_eq!(
        (shaped.name.as_str(), shaped.entity.as_str()),
        ("app.todo/row", "t")
    );
    assert_eq!(shaped.parts.len(), 1);
    assert_eq!(shaped.value.to_string(), "{:html [:li ?title]}");
    Ok(())
}

/// The todo document's written declarations, each as one whole value:
/// a claim, a command (a claim in the channel) and a concept, each with
/// where it is written, the comment above it and the descriptor
/// Dialog-DB reads it by.
///
/// The older spelling declared the to-dos as one concept and each command
/// as a concept of lines on the channel; the agreed spelling declares
/// claims, commands (claims in the channel) and a concept. Each old
/// assertion and where it now stands:
///
/// | old | new |
/// |---|---|
/// | no refusal | no refusal |
/// | names and command flags `todo`, `todo/add`, `todo/complete`, `list/archive` | the seven declarations whole: claims `todo/list`, `todo/text`, `todo/state`, commands `todo/add!`, `todo/complete!`, `list/archive!` with `:in :channel`, concept `todo/pending` |
/// | `todo` described "Something to do, on a list." | the claim `todo/list` carries that comment whole |
/// | `todo` entity `t` | `todo/pending` entity `t` |
/// | `todo` lines `xyz.todo/{list,text,state}`, one, no layer | the three claims' attribute, cardinality one, no layer, descriptor; `todo/pending` lines `xyz.todo/{text,state}` |
/// | `todo` one descriptor | `todo/pending` one concept descriptor, `concept.todo/pending` |
/// | `todo/add` described "Adding a to-do, to a list." | the command `todo/add!` carries it |
/// | `todo/add` no entity | a command is a claim: its invocation's entity is derived, no head names one |
/// | `todo/add` lines `xyz.todo.add/{list,text}`, one, channel | `todo/add!` one attribute `xyz.todo/add`, payload `{:list entity :text text}`, cardinality one, layer channel |
/// | `todo/add` one descriptor | `todo/add!` its attribute descriptor |
/// | a line described by the comment above it | `it_gives_a_concepts_optional_keyed_and_described_lines_as_data` |
/// | a line with no cardinality written reads `many` | a line's cardinality is its claim's: a starred claim reads `many`, same test, the positional line |
#[dialog_common::test]
async fn it_gives_what_a_document_declares_as_data() -> Result<()> {
    use dialog_notation::{
        Concept, Declaration, DeclarationSource, DeclaredClaim, Line, Segment, phase::Claim,
    };
    let text = include_str!("fixtures/todo.clj");
    let checked = dialog_notation::check(&mut dialog_notation::Analyzer::new()?, text);
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    let (_, written) = dialog_notation::parse_written(text)?;
    let source = |at: usize| DeclarationSource {
        index: at,
        span: written.span(&[Segment::Item(at)]),
    };
    let mut expected = Vec::new();
    for (at, (name, kind, attr, layer, description, written_form, descriptor)) in [
        ("todo/list", "entity", "xyz.todo/list", "", Some("Something to do, on a list. A claim is one attribute: its relation and\ntype, and the attribute it is kept as; one claim a to-do."), "(claim (:todo/list entity) :xyz.todo/list)", json!({"the": "xyz.todo/list", "as": "entity:"})),
        ("todo/text", "text", "xyz.todo/text", "", None, "(claim (:todo/text text) :xyz.todo/text)", json!({"the": "xyz.todo/text", "as": "text:"})),
        ("todo/state", "[:open :done]", "xyz.todo/state", "", None, "(claim (:todo/state [:open :done]) :xyz.todo/state)", json!({"the": "xyz.todo/state", "as": "entity:"})),
        // A command's attribute is the channel's by its claim's layer,
        // which the claim says; its descriptor names no layer.
        ("todo/add!", "{:list entity :text text}", "xyz.todo/add", " :in :channel", Some("Adding a to-do, to a list."), "(command (:todo/add! {:list entity :text text}) :xyz.todo/add)", json!({"the": "xyz.todo/add"})),
        ("todo/complete!", "{:list entity :text text}", "xyz.todo/complete", " :in :channel", Some("Completing one, found by its list and its text."), "(command (:todo/complete! {:list entity :text text}) :xyz.todo/complete)", json!({"the": "xyz.todo/complete"})),
        ("list/archive!", "{:list entity}", "xyz.list/archive", " :in :channel", Some("Archiving a list."), "(command (:list/archive! {:list entity}) :xyz.list/archive)", json!({"the": "xyz.list/archive"})),
    ].into_iter().enumerate() {
        assert_eq!(source(at).span.and_then(|span| span.text(text)), Some(written_form));
        let canonical = format!("(claim (:{name} {kind}{layer}) :{attr})");
        let claim = Claim::read(&dialog_notation::parse(&canonical)?[0])
            .map_err(|(_, why)| why)?;
        expected.push(Declaration::Claim(DeclaredClaim {
            claim,
            description: description.map(str::to_string),
            source: source(at),
            descriptor: serde_json::from_value(descriptor)?,
        }));
    }
    expected.push(Declaration::Concept(Concept {
        source: source(9),
        name: "todo/pending".into(),
        description: Some("What is left to do, derived and never stored.".into()),
        entity: Some("t".into()),
        fields: vec![("text".into(), Syntax::Variable("x".into()))],
        lines: vec![
            Line {
                attribute: "xyz.todo/text".into(),
                of: Syntax::Variable("t".into()),
                is: Syntax::Variable("x".into()),
                kind: Some(dialog_notation::parse(":text")?.remove(0)),
                cardinality: Some("one".into()),
                optional: false,
                layer: None,
                key: None,
                description: None,
                parameter_name: Some("text".into()),
                descriptor: Some(serde_json::from_value(
                    json!({"the": "xyz.todo/text", "as": "text:"}),
                )?),
            },
            Line {
                attribute: "xyz.todo/state".into(),
                of: Syntax::Variable("t".into()),
                is: dialog_notation::parse(":open")?.remove(0),
                kind: Some(dialog_notation::parse(":entity")?.remove(0)),
                cardinality: Some("one".into()),
                optional: false,
                layer: None,
                key: None,
                description: None,
                parameter_name: None,
                descriptor: Some(serde_json::from_value(
                    json!({"the": "xyz.todo/state", "as": "entity:"}),
                )?),
            },
        ],
        descriptors: vec![serde_json::from_value(
            json!({"with": {"pending": {"the": "concept.todo/pending"}}}),
        )?],
    }));
    assert_eq!(checked.declarations(), expected.as_slice());
    Ok(())
}

/// A concept's declaration as data, for the shapes a concept takes: a
/// field a read may find missing, `(option ?d)`, in the head and in the
/// premise or in the premise alone; a positional collection read by its
/// key; and the comments above the concept and above each premise. Each
/// is declared whole: building its metadata refuses no concept the check
/// accepts.
#[dialog_common::test]
async fn it_gives_a_concepts_optional_keyed_and_described_lines_as_data() -> Result<()> {
    use dialog_notation::{Concept, Declaration, Key, Line};
    let concept = |text: &str| -> Result<Concept> {
        let checked = dialog_notation::check(&mut dialog_notation::Analyzer::new()?, text);
        assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
        match checked.declarations().last() {
            Some(Declaration::Concept(concept)) => Ok(concept.clone()),
            other => Err(anyhow::anyhow!("a concept last: {other:?}")),
        }
    };
    let var = |name: &str| Syntax::Variable(name.into());
    let line = |attribute: &str, is: Syntax, descriptor: serde_json::Value| -> Result<Line> {
        Ok(Line {
            attribute: attribute.into(),
            of: var("t"),
            is,
            kind: Some(dialog_notation::parse(":text")?.remove(0)),
            cardinality: Some("one".into()),
            optional: false,
            layer: None,
            key: None,
            description: None,
            parameter_name: None,
            descriptor: Some(serde_json::from_value(descriptor)?),
        })
    };
    let claims = "(claim (:t/title text) :xyz.t/title)
        (claim (:t/due text) :xyz.t/due)\n";
    let title = |described: Option<&str>| -> Result<Line> {
        Ok(Line {
            description: described.map(str::to_string),
            parameter_name: Some("title".into()),
            ..line(
                "xyz.t/title",
                var("x"),
                json!({"the": "xyz.t/title", "as": "text:"}),
            )?
        })
    };
    let due = |described: Option<&str>| -> Result<Line> {
        Ok(Line {
            optional: true,
            description: described.map(str::to_string),
            parameter_name: Some("due".into()),
            ..line(
                "xyz.t/due",
                var("d"),
                json!({"the": "xyz.t/due", "as": "text:", "optional": true}),
            )?
        })
    };
    let card = json!({"with": {"card": {"the": "concept.t/card"}}});

    // Optional in the head and the premise, each part described.
    let described = concept(&format!(
        "{claims}; A card, its due date where one is.
(concept (?t :t/card {{:title ?x :due (option ?d)}})
  ; Its title.
  (?t :t/title ?x)
  ; Its due date, where it has one.
  (?t :t/due (option ?d)))"
    ))?;
    assert_eq!(
        described,
        Concept {
            source: described.source,
            name: "t/card".into(),
            description: Some("A card, its due date where one is.".into()),
            entity: Some("t".into()),
            fields: vec![
                ("title".into(), var("x")),
                (
                    "due".into(),
                    dialog_notation::parse("(option ?d)")?.remove(0)
                ),
            ],
            lines: vec![
                title(Some("Its title."))?,
                due(Some("Its due date, where it has one."))?
            ],
            descriptors: vec![serde_json::from_value(card.clone())?],
        }
    );
    assert_eq!(described.source.index, 2);

    // Optional in one fact of several relations, nothing described.
    let inline = concept(&format!(
        "{claims}(concept (?t :t/card {{:title ?x :due ?d}})
  (?t :t/title ?x :t/due (option ?d)))"
    ))?;
    assert_eq!(
        inline,
        Concept {
            source: inline.source,
            name: "t/card".into(),
            description: None,
            entity: Some("t".into()),
            fields: vec![("title".into(), var("x")), ("due".into(), var("d"))],
            lines: vec![title(None)?, due(None)?],
            descriptors: vec![serde_json::from_value(card)?],
        }
    );

    // A positional collection, read by its key.
    let keyed = concept(
        "(claim (:n/at* {position entity}) :xyz.n.at)
(concept (?n :n/placed* {:at ?k :block ?b}) (?n :n/at* {?k ?b}))",
    )?;
    assert_eq!(
        keyed,
        Concept {
            source: keyed.source,
            name: "n/placed*".into(),
            description: None,
            entity: Some("n".into()),
            fields: vec![("at".into(), var("k")), ("block".into(), var("b"))],
            lines: vec![Line {
                attribute: "xyz.n.at".into(),
                of: var("n"),
                is: Syntax::Map(vec![(var("k"), var("b"))]),
                kind: Some(dialog_notation::parse(":entity")?.remove(0)),
                cardinality: Some("many".into()),
                optional: false,
                layer: None,
                key: Some(Key {
                    term: var("k"),
                    by: "position".into(),
                    parameter_name: Some("at".into()),
                }),
                description: None,
                parameter_name: None,
                descriptor: Some(serde_json::from_value(json!({
                    "the": {"domain": "xyz.n.at", "keyed": "sequence"},
                    "cardinality": "many",
                    "as": "entity:"
                }))?),
            }],
            descriptors: vec![serde_json::from_value(
                json!({"with": {"placed": {"the": "concept.n/placed", "cardinality": "many"}}}),
            )?],
        }
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A retract through a concept by its entity alone retracts every field
/// of the concept on that entity, at the top level and in a rule, and
/// another entity's fields stay. One that names some fields and not
/// others is refused as a write that leaves fields out.
#[dialog_common::test]
async fn it_retracts_every_field_of_a_concept_named_by_its_entity() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (notebook/block ?b notebook: ?n source: ?s)
                 (xyz.block/notebook of: ?b is: ?n as: :entity cardinality: :one)
                 (xyz.block/source of: ?b is: ?s as: :text cardinality: :one))
               (concept (block/remove subject: ?b)
                 (xyz.block.remove/subject of: ?c is: ?b as: :entity in: :channel cardinality: :many))
               (rule (retract (notebook/block ?b))
                 (block/remove subject: ?b))
               (assert (notebook/block block:1 notebook: notebook:1 source: "one"))
               (assert (notebook/block block:2 notebook: notebook:1 source: "two"))
               (assert (notebook/block block:3 notebook: notebook:1 source: "three"))"#,
        )
        .await?;
    notebook
        .submit("(retract (notebook/block block:1))")
        .await?;
    notebook
        .submit("(assert (block/remove subject: block:2))")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (xyz.block ?b notebook: ?n))").await?,
        vec!["(xyz.block block:3 notebook: notebook:1)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (xyz.block ?b source: ?s))").await?,
        vec![r#"(xyz.block block:3 source: "three")"#]
    );
    let partial = notebook
        .submit(r#"(retract (notebook/block block:3 source: "three"))"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&partial, Err(Ok(Error::Refused(why))) if why.contains("a write says every field")),
        "{partial:?}"
    );
    Ok(())
}

/// The to-dos the write tests below start from: two, each with all
/// three fields, and a command that names one to drop.
const DROPPABLE: &str = r#"(claim (:todo/title text) :xyz.todo/title)
    (claim (:todo/state [:open :done]) :xyz.todo/state)
    (claim (:todo/list entity) :xyz.todo/list)
    (concept (?t :todo/item {:title ?title :state ?s :list ?l})
      (?t :todo/title ?title)
      (?t :todo/state ?s)
      (?t :todo/list ?l))
    (command (:todo/drop! {:subject entity}) :xyz.todo/drop)
    (assert (todo:1 :todo/title "A" :todo/state :open :todo/list list:1))
    (assert (todo:2 :todo/title "B" :todo/state :done :todo/list list:1))"#;

/// What every field of the two to-dos holds, field by field.
async fn droppable(notebook: &mut Notebook) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for field in ["title", "state", "list"] {
        held.extend(report(notebook, &format!("(select (?t :todo/{field} ?x))")).await?);
    }
    Ok(held)
}

/// `DROPPABLE` in the older spelling, for the tests that go with the
/// older pipeline.
const LEGACY_DROPPABLE: &str = r#"(concept (todo ?t title: ?title state: ?s list: ?l)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one)
      (xyz.todo/state of: ?t is: ?s as: [:open :done] cardinality: :one)
      (xyz.todo/list of: ?t is: ?l as: :entity cardinality: :one))
    (concept (todo/drop subject: ?t)
      (xyz.todo.drop/subject of: ?c is: ?t as: :entity in: :channel cardinality: :many))
    (assert (todo todo:1 title: "A" state: :open list: list:1))
    (assert (todo todo:2 title: "B" state: :done list: list:1))"#;

/// `droppable` in the older spelling.
async fn legacy_droppable(notebook: &mut Notebook) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for field in ["title", "state", "list"] {
        held.extend(report(notebook, &format!("(select (xyz.todo ?t {field}: ?x))")).await?);
    }
    Ok(held)
}

/// A write at the top level with no premise needs its entity: one whose
/// entity is a variable nothing binds is refused, whether it names
/// every field or some, and nothing is retracted.
#[dialog_common::test]
async fn it_refuses_a_top_level_write_whose_entity_nothing_binds() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DROPPABLE).await?;
    let before = droppable(&mut notebook).await?;
    assert_eq!(before.len(), 6, "{before:?}");
    for text in [
        "(retract (?t :todo/state :open))",
        "(retract (?t :todo/title ?x :todo/state :open :todo/list ?l))",
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why)))
                if why == "a write with no premise needs its entity: xyz.todo"),
            "{text}: {refused:?}"
        );
        assert_eq!(droppable(&mut notebook).await?, before, "{text}");
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A write through an older concept by its entity alone, its entity a
/// variable nothing binds, is refused, and nothing is retracted; ground,
/// it retracts that entity's fields.
#[dialog_common::test]
async fn it_retracts_through_a_concept_by_its_entity_alone_once_it_is_ground() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(LEGACY_DROPPABLE).await?;
    let before = legacy_droppable(&mut notebook).await?;
    assert_eq!(before.len(), 6, "{before:?}");
    for text in [
        "(retract (todo ?t state: :open))",
        "(retract (todo ?t title: ?x state: :open list: ?l))",
        "(retract (todo ?t))",
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why)))
                if why == "a write with no premise needs its entity: xyz.todo"),
            "{text}: {refused:?}"
        );
        assert_eq!(legacy_droppable(&mut notebook).await?, before, "{text}");
    }
    notebook.submit("(retract (todo todo:1))").await?;
    assert_eq!(
        legacy_droppable(&mut notebook).await?,
        vec![
            r#"(xyz.todo todo:2 title: "B")"#,
            "(xyz.todo todo:2 state: :done)",
            "(xyz.todo todo:2 list: list:1)",
        ]
    );
    Ok(())
}

/// A to-do replaced in one round: a rule retracts the facts of its
/// record, every field named, and another asserts them changed. What
/// both write holds afterwards (#863): finishing leaves the title, the
/// list and the state `:done`, and a rename to the title it had leaves
/// the to-do as it was.
#[dialog_common::test]
async fn it_replaces_a_record_by_retracting_it_and_asserting_it_changed() -> Result<()> {
    let replace = r#"(command (:todo/finish! {:subject entity}) :xyz.todo/finish)
        (command (:todo/rename! {:subject entity :title text}) :xyz.todo/rename)
        (retract (?t :todo/title ?title :todo/state ?s :todo/list ?l)
          (_ :todo/finish! {:subject ?t})
          (?t :todo/item {:title ?title :state ?s :list ?l}))
        (assert (?t :todo/title ?title :todo/state :done :todo/list ?l)
          (_ :todo/finish! {:subject ?t})
          (?t :todo/item {:title ?title :state ?s :list ?l}))
        (retract (?t :todo/title ?title :todo/state ?s :todo/list ?l)
          (_ :todo/rename! {:subject ?t :title ?new})
          (?t :todo/item {:title ?title :state ?s :list ?l}))
        (assert (?t :todo/title ?new :todo/state ?s :todo/list ?l)
          (_ :todo/rename! {:subject ?t :title ?new})
          (?t :todo/item {:title ?title :state ?s :list ?l}))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(&format!("{DROPPABLE} {replace}")).await?;
    notebook.submit("(:todo/finish! {:subject todo:1})").await?;
    let finished = vec![
        r#"(todo:1 :todo/title "A")"#,
        r#"(todo:2 :todo/title "B")"#,
        "(todo:1 :todo/state :done)",
        "(todo:2 :todo/state :done)",
        "(todo:1 :todo/list list:1)",
        "(todo:2 :todo/list list:1)",
    ];
    assert_eq!(droppable(&mut notebook).await?, finished);
    notebook
        .submit(r#"(:todo/rename! {:subject todo:1 :title "A"})"#)
        .await?;
    assert_eq!(droppable(&mut notebook).await?, finished);
    notebook
        .submit(r#"(:todo/rename! {:subject todo:1 :title "C"})"#)
        .await?;
    assert_eq!(
        droppable(&mut notebook).await?,
        vec![
            r#"(todo:1 :todo/title "C")"#,
            r#"(todo:2 :todo/title "B")"#,
            "(todo:1 :todo/state :done)",
            "(todo:2 :todo/state :done)",
            "(todo:1 :todo/list list:1)",
            "(todo:2 :todo/list list:1)",
        ]
    );
    // A field of many claims tells whether the retract fired: retagging
    // `x` to `z` leaves `y` and `z`, where an assert alone would leave
    // `x` too; retagging `y` to `y` keeps `y`.
    let mut tagged = Notebook::open().await?;
    tagged
        .submit(
            r#"(claim (:item/title text) :xyz.item/title)
               (claim (:item/tag* text) :xyz.item/tag)
               (command (:item/retag! {:subject entity :from text :to text}) :xyz.item/retag)
               (retract (?t :item/title ?title :item/tag* ?from)
                 (_ :item/retag! {:subject ?t :from ?from :to ?to})
                 (?t :item/title ?title :item/tag* ?from))
               (assert (?t :item/title ?title :item/tag* ?to)
                 (_ :item/retag! {:subject ?t :from ?from :to ?to})
                 (?t :item/title ?title :item/tag* ?from))
               (assert (item:1 :item/title "One" :item/tag* "x"))
               (assert (item:1 :item/title "One" :item/tag* "y"))"#,
        )
        .await?;
    let tags = "(select (?t :item/tag* ?g))";
    tagged
        .submit(r#"(:item/retag! {:subject item:1 :from "x" :to "z"})"#)
        .await?;
    let after = vec![
        r#"(item:1 :item/tag* "y")"#.to_string(),
        r#"(item:1 :item/tag* "z")"#.to_string(),
    ];
    assert_eq!(report(&mut tagged, tags).await?, after);
    assert_eq!(
        report(&mut tagged, "(select (?t :item/title ?x))").await?,
        vec![r#"(item:1 :item/title "One")"#]
    );
    tagged
        .submit(r#"(:item/retag! {:subject item:1 :from "y" :to "y"})"#)
        .await?;
    assert_eq!(report(&mut tagged, tags).await?, after);
    Ok(())
}

/// One field is retracted through its relation, at the top level or in
/// a rule's head, and the record's other fields stay.
#[dialog_common::test]
async fn it_retracts_one_field_through_the_attributes_relation() -> Result<()> {
    let kept = vec![
        r#"(todo:1 :todo/title "A")"#,
        r#"(todo:2 :todo/title "B")"#,
        "(todo:2 :todo/state :done)",
        "(todo:1 :todo/list list:1)",
        "(todo:2 :todo/list list:1)",
    ];
    let mut top = Notebook::open().await?;
    top.submit(DROPPABLE).await?;
    top.submit("(retract (todo:1 :todo/state :open))").await?;
    assert_eq!(droppable(&mut top).await?, kept);

    let mut ruled = Notebook::open().await?;
    ruled
        .submit(&format!(
            "{DROPPABLE}
             (retract (?t :todo/state :open)
               (_ :todo/drop! {{:subject ?t}}))"
        ))
        .await?;
    ruled.submit("(:todo/drop! {:subject todo:1})").await?;
    assert_eq!(droppable(&mut ruled).await?, kept);
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A retract through an older concept that names some fields is
/// refused, saying to write the relation itself.
#[dialog_common::test]
async fn it_refuses_a_retract_through_a_concept_that_names_some_fields() -> Result<()> {
    let mut narrow = Notebook::open().await?;
    narrow.submit(LEGACY_DROPPABLE).await?;
    let refused = narrow
        .submit(
            "(rule (retract (todo ?t state: :open))
               (todo/drop subject: ?t))",
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Refused(why)))
            if why.contains("a write says every field") && why.contains("write the relation itself")),
        "{refused:?}"
    );
    Ok(())
}

/// A concept of several relations runs: the facts it reads written by a
/// rule a command fires, and read back. An unstarred relation reads the
/// newest claim and a starred one every claim.
#[dialog_common::test]
async fn it_runs_a_concept_written_as_lines() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:todo/title text) :xyz.todo/title)
               (claim (:todo/state [:open :done]) :xyz.todo/state)
               (claim (:todo/list entity) :xyz.todo/list)
               (claim (:todo/tag* text) :xyz.todo/tag)
               (concept (?i :todo/item {:list ?l :title ?t :state ?s})
                 (?i :todo/title ?t)
                 (?i :todo/state ?s)
                 (?i :todo/list ?l))

               (command (:todo/add! {:todo entity :list entity :title text}) :xyz.todo/add)
               (command (:todo/complete! {:todo entity}) :xyz.todo/complete)

               (assert (?i :todo/list ?l :todo/title ?t :todo/state :open)
                 (_ :todo/add! {:todo ?i :list ?l :title ?t}))

               (assert (?i :todo/state :done)
                 (_ :todo/complete! {:todo ?i}))"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    notebook
        .submit(
            r#"(:todo/add! {:todo todo:1 :list list:home :title "Buy milk"})
               (:todo/add! {:todo todo:2 :list list:home :title "Call mum"})"#,
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?i :todo/item {:title ?t :state ?s}))"
        )
        .await?,
        vec![
            r#"(todo:1 :todo/item {:list list:home :state :open :title "Buy milk"})"#,
            r#"(todo:2 :todo/item {:list list:home :state :open :title "Call mum"})"#,
        ]
    );

    // A second document, so a second transaction: unstarred, the state
    // it writes is the one read after it.
    notebook.submit("(:todo/complete! {:todo todo:2})").await?;
    assert_eq!(
        report(&mut notebook, "(select (?i :todo/state ?s))").await?,
        vec!["(todo:1 :todo/state :open)", "(todo:2 :todo/state :done)",]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?i :todo/item {:title ?t :state :open}))"
        )
        .await?,
        vec![r#"(todo:1 :todo/item {:list list:home :state :open :title "Buy milk"})"#]
    );

    // Starred, a write adds a claim, and a read gives every one.
    notebook
        .submit(r#"(assert (todo:1 :todo/tag* "home"))"#)
        .await?;
    notebook
        .submit(r#"(assert (todo:1 :todo/tag* "shop"))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo:1 :todo/tag* ?tag))").await?,
        vec![
            r#"(todo:1 :todo/tag* "home")"#,
            r#"(todo:1 :todo/tag* "shop")"#,
        ]
    );
    Ok(())
}

// waits for A2 (ranked order)
/// An elector in a concept's head chooses one of a field's claims. Over
/// a listed `as:`, `min` and `max` rank by the listing, written least
/// first: `min` is the one listed first, `max` the one listed last.
/// Under `:many` a write adds a claim and displaces none, so the read
/// gives the least or the greatest of what is held. The same elector
/// written on the line's value elects alike. A listed `as:` with no
/// elector chooses nothing: the read gives every claim.
#[dialog_common::test]
async fn it_elects_a_claim_by_the_elector_in_a_concepts_head() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(concept (account ?a status: (min ?s))
                 (xyz.account/status of: ?a is: ?s
                   as: [:suspended :active :registered :archived] cardinality: :many))
               (concept (standing ?a status: ?s)
                 (xyz.account/status of: ?a is: (min ?s)
                   as: [:suspended :active :registered :archived] cardinality: :many))
               (concept (latest ?a status: (max ?s))
                 (xyz.account/status of: ?a is: ?s
                   as: [:suspended :active :registered :archived] cardinality: :many))
               (concept (statuses ?a status: ?s)
                 (xyz.account/status of: ?a is: ?s
                   as: [:suspended :active :registered :archived] cardinality: :many))"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    // Written so that neither the first write nor the last is the least
    // or the greatest: the elector ranks by the listing, not by when.
    for status in [":active", ":suspended", ":archived", ":registered"] {
        notebook
            .submit(&format!("(assert (account acct:1 status: {status}))"))
            .await?;
    }
    for read in [
        "(select (account ?a status: ?s))",
        "(select (standing ?a status: ?s))",
    ] {
        assert_eq!(
            report(&mut notebook, read).await?,
            vec!["(xyz.account acct:1 status: :suspended)"],
            "{read}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (latest ?a status: ?s))").await?,
        vec!["(xyz.account acct:1 status: :archived)"]
    );
    assert_eq!(
        report(&mut notebook, "(select (statuses ?a status: ?s))").await?,
        vec![
            "(xyz.account acct:1 status: :active)",
            "(xyz.account acct:1 status: :archived)",
            "(xyz.account acct:1 status: :registered)",
            "(xyz.account acct:1 status: :suspended)",
        ]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// `top` is no elector: a document that writes it, in a concept's head,
/// on a line's value or as a pick, is refused with a message naming
/// what replaces it, `max` over the list reversed or `min` over the
/// same list, and nothing is declared
/// by it.
#[dialog_common::test]
async fn it_refuses_top_naming_min_over_the_same_list() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for text in [
        r#"(concept (account ?a status: (top ?s))
             (xyz.account/status of: ?a is: ?s as: [:suspended :active] cardinality: :many))"#,
        r#"(concept (account ?a status: ?s)
             (xyz.account/status of: ?a is: (top ?s) as: [:suspended :active] cardinality: :many))"#,
        r#"(concept (account ?a status: ?s)
             (xyz.account ?a status: (:top (:among (:entity ?s) cases: [:suspended :active]))))"#,
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains("`top`") && why.contains("`max`") && why.contains("reversed") && why.contains("`min`")),
            "{text}: {refused:?}"
        );
    }
    // Nothing was declared: `account` is no concept.
    let after = notebook
        .submit("(select (account ?a status: ?s))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&after, Err(Ok(Error::Unknown(form))) if form == "(account ?a status: ?s)"),
        "{after:?}"
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A concept's and a command's name is a name, `todo`, or a
/// name and a `/`, `notebook/blocks`, and has no `.` anywhere: a name
/// with a `.` is a domain, `xyz.memo`, or an attribute in one,
/// `xyz.memo/note`, read directly (the maintainer). One declared under
/// such a name is refused, written or made by a macro, saying so, and
/// nothing of the document is written: the domain and the attribute go
/// on answering for themselves, the attribute's two-term read too.
#[dialog_common::test]
async fn it_refuses_a_concept_or_command_whose_name_has_a_dot() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(assert (xyz.memo x:1 text: "the domain's own"))
               (assert (xyz.memo/note of: x:2 is: "the attribute's own"))"#,
        )
        .await?;
    let line = "(xyz.other/text of: ?t is: ?x as: :text cardinality: :one)";
    let mut texts: Vec<(String, &str)> = Vec::new();
    for name in ["xyz.memo", "xyz.memo/note", "a.b/c", "a/b.c"] {
        texts.push((format!("(concept ({name} ?t text: ?x) {line})"), name));
        texts.push((
            format!(
                "(rule (syntax (concept (?name ?t text: ?x) {line}))
                   (expand (memo-kind ?name)))
                 (memo-kind {name})"
            ),
            name,
        ));
        texts.push((
            format!(
                "(concept ({name} subject: ?x)
                   (xyz.go/subject of: ?c is: ?x as: :entity in: :channel cardinality: :many))"
            ),
            name,
        ));
    }
    for (text, name) in &texts {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why)))
                if why.contains(&format!("`{name}`")) && why.contains("has none")),
            "{text}: {refused:?}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (xyz.memo ?t text: ?x))").await?,
        vec![r#"(xyz.memo x:1 text: "the domain's own")"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (xyz.memo/note ?t ?x))").await?,
        vec![r#"(xyz.memo x:2 note: "the attribute's own")"#]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A name a macro's expansion declares as a concept is declared when
/// that form is expanded. A rule of the same document that reads it
/// above the use is expanded again once the use has declared it, as a
/// read above a `(concept …)` is, so the two orders answer the same: a
/// name of words joined by `/` with no `.` is never a stored attribute,
/// so the first try reads nothing else. A name no form ever declares is
/// refused once, saying what is missing, and the retries end.
#[dialog_common::test]
async fn it_reads_a_name_the_document_declares_after_it_once_declared() -> Result<()> {
    let kind = "(rule (syntax (concept (?name ?t is: ?x)
                  (xyz.memo/text of: ?t is: ?x as: :text cardinality: :one)))
                (expand (memo-kind ?name)))";
    let rule = "(rule (xyz.out ?t v: ?x) (memo/note ?t is: ?x))";
    let declare = "(memo-kind memo/note)";
    let open = || async {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(r#"(assert (xyz.memo/text x:1 is: "the concept's"))"#)
            .await?;
        anyhow::Ok(notebook)
    };
    for order in [[kind, rule, declare], [kind, declare, rule]] {
        let mut notebook = open().await?;
        notebook.submit(&order.join("\n")).await?;
        assert_eq!(
            report(&mut notebook, "(select (xyz.out ?t v: ?x))").await?,
            vec![r#"(xyz.out x:1 v: "the concept's")"#],
            "{order:?}"
        );
    }
    // Never declared: one refusal, in the author's terms, and nothing
    // written.
    let mut notebook = open().await?;
    let checked = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        &[kind, rule].join("\n"),
    );
    let refusals: Vec<_> = checked.refusals().collect();
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        refusals[0].message.contains(
            "`memo/note` names no attribute of a domain, which holds a `.`, `xyz.memo/note`, and \
             no concept `memo/note`, nor a concept `memo` it would be derived under, is declared \
             above what reads it"
        ),
        "{refusals:?}"
    );
    let refused = notebook
        .submit(&[kind, rule].join("\n"))
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains("no concept `memo/note`")),
        "{refused:?}"
    );
    assert!(
        report(&mut notebook, "(select (xyz.out ?t v: ?x))")
            .await?
            .is_empty()
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// The same holds of an attribute named under a concept a macro's
/// expansion declares: read above the use or below it, it is the
/// concept's derived attribute, which no rule here concludes. What is
/// still refused is a read that did read another relation than the one
/// a later form makes the name: a derived attribute `list/count` of the
/// concept `list`, read before a macro's use declares a concept
/// `list/count`, saying to declare the concept above. (A `(concept …)`
/// is declared before what reads it wherever it is written.)
#[dialog_common::test]
async fn it_reads_under_a_concept_the_document_declares_after_it_as_declared_above() -> Result<()> {
    let kind = "(rule (syntax (concept (?name ?t name: ?x)
                  (xyz.list/name of: ?t is: ?x as: :text cardinality: :one)))
                (expand (list-kind ?name)))";
    let rule = "(rule (xyz.out ?t v: ?x) (list/count ?t ?x))";
    let declare = "(list-kind list)";
    for order in [[kind, rule, declare], [kind, declare, rule]] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                r#"{} (assert (xyz.list/name of: list:1 is: "a"))"#,
                order.join("\n")
            ))
            .await?;
        assert!(
            report(&mut notebook, "(select (xyz.out ?t v: ?x))")
                .await?
                .is_empty(),
            "{order:?}"
        );
    }
    // A macro's use declares `list/count` a concept after the rule read
    // it as the derived attribute of `list`: the rule read another
    // relation, and is refused, saying to declare the concept above.
    let counted = "(rule (syntax (concept (?name ?t is: ?x)
                     (xyz.list/count of: ?t is: ?x as: :text cardinality: :one)))
                   (expand (count-kind ?name)))";
    let mut notebook = Notebook::open().await?;
    let refused = notebook
        .submit(&format!(
            "{kind} {declare} {counted} {rule} (count-kind list/count)"
        ))
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Refused(why)))
            if why.contains("`list/count`") && why.contains("declare the concept above")),
        "{refused:?}"
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// Every attribute line of a concept or a command says its cardinality:
/// one without `cardinality:` is refused at that form, saying to write
/// `cardinality: :one` or `cardinality: :many`, and nothing of the
/// document is declared. A line read in a rule's body or a select is a
/// read, which takes every claim, and needs none.
#[dialog_common::test]
async fn it_refuses_a_concept_line_that_says_no_cardinality() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for text in [
        "(concept (memo ?t text: ?x)
           (xyz.memo/text of: ?t is: ?x as: :text))",
        "(concept (memo/add text: ?x)
           (xyz.memo.add/text of: ?c is: ?x as: :text in: :channel))",
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why)))
                if why.contains("cardinality: :one") && why.contains("cardinality: :many")),
            "{text}: {refused:?}"
        );
    }
    let unknown = notebook
        .submit("(select (memo ?t text: ?x))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&unknown, Err(Ok(Error::Unknown(_)))),
        "{unknown:?}"
    );
    notebook
        .submit(
            r#"(assert (xyz.memo x:1 text: "a"))
               (rule (xyz.out ?t v: ?x) (xyz.memo/text of: ?t is: ?x))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (xyz.out ?t v: ?x))").await?,
        vec![r#"(xyz.out x:1 v: "a")"#]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A derived attribute's relation is named by a hash, which no person
/// is shown: an answer asked once, an answer kept standing, and what a
/// check of the fixtures says all name it as it is written.
#[dialog_common::test]
async fn it_shows_no_hash_of_a_derived_attribute() -> Result<()> {
    let concepts = r#"
        (concept (list ?l name: ?n)
          (xyz.list/name of: ?l is: ?n as: :text cardinality: :one))
        (rule (list/label ?l ?n) (list ?l name: ?n))"#;
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{concepts} (assert (list list:home name: "Home"))"#
        ))
        .await?;
    let asked = report(&mut notebook, "(select (list/label ?l ?n))").await?;
    assert_eq!(asked, vec![r#"(list/label list:home is: "Home")"#]);
    // Kept standing.
    let checked = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{concepts}\n(select (list/label ?l ?n))"),
    );
    let query = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            dialog_notation::Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("a query: {:?}", checked.diagnostics()))?;
    let live = dialog_notation::live::Live::new(notebook.branch.clone());
    let mut standing = live.standing(query)?;
    let kept = standing.poll(&notebook.operator).await?.unwrap_or_default();
    let kept: Vec<String> = kept.iter().map(ToString::to_string).collect();
    assert_eq!(kept, vec![r#"(list/label list:home is: "Home")"#]);
    let mut said = Vec::new();
    for fixture in [
        include_str!("fixtures/todo.clj"),
        include_str!("fixtures/notebook.clj"),
        include_str!("fixtures/table.clj"),
    ] {
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &format!("{}\n{fixture}", include_str!("fixtures/core.clj")),
        );
        said.extend(
            checked
                .diagnostics()
                .iter()
                .map(|diagnostic| diagnostic.message.clone()),
        );
    }
    // What is refused says something: a fold in a derived attribute's
    // head, and the notebook read without core, which refuses four
    // uses of what core declares.
    for text in [
        format!("{concepts} (rule (list/count-open ?l (count ?t)) (xyz.todo ?t list: ?l))"),
        include_str!("fixtures/notebook.clj").to_string(),
    ] {
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &text,
        );
        said.extend(
            checked
                .diagnostics()
                .iter()
                .map(|diagnostic| diagnostic.message.clone()),
        );
    }
    assert!(
        said.iter().any(|said| said.contains("list/count-open")),
        "{said:?}"
    );
    assert!(said.len() > 1, "{said:?}");
    let hashed: Vec<&String> = said
        .iter()
        .chain(&kept)
        .filter(|said| said.contains("dialog.n.c."))
        .collect();
    assert!(hashed.is_empty(), "{hashed:?}");
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A concept whose body reads another concept is a concept, whatever
/// its name: under a name with a `/` whose first part is a declared
/// concept it is read through its body, not as a derived attribute that
/// nothing concludes, and so is one whose field is an entry with a
/// constant key. In a document of its own or beside its parent alike,
/// and above the concept it reads or below it. One whose name has no
/// `/` is a concept too: an attribute is derived under it.
#[dialog_common::test]
async fn it_reads_a_concept_over_another_concept_under_a_name_with_a_slash() -> Result<()> {
    let alt = r#"(concept (alt ?d v: ?v)
           (xyz.alt/v of: ?d is: ?v as: :text cardinality: :one))
         (concept (doc ?d title: ?t)
           (xyz.doc.meta/title of: ?d is: ?t as: :text cardinality: :one))
         (assert (alt doc:1 v: "x"))
         (assert (doc doc:1 title: "T"))"#;
    let plain = "(concept (doc/plain ?d part: ?v) (alt ?d v: ?v))";
    let keyed = r#"(concept (doc/parts ?d key: "a" part: ?v) (alt ?d v: ?v))"#;
    for together in [false, true, true] {
        let mut notebook = Notebook::open().await?;
        if together {
            // Above what it reads or below it alike.
            notebook.submit(&format!("{alt} {plain} {keyed}")).await?;
            notebook = Notebook::open().await?;
            notebook.submit(&format!("{plain} {keyed} {alt}")).await?;
        } else {
            notebook.submit(alt).await?;
            notebook.submit(plain).await?;
            notebook.submit(keyed).await?;
        }
        assert_eq!(
            report(&mut notebook, "(select (doc/plain ?d part: ?p))").await?,
            vec![r#"(xyz.alt doc:1 v: "x")"#],
            "together: {together}"
        );
        assert_eq!(
            report(
                &mut notebook,
                r#"(select (doc/parts ?d key: "a" part: ?w))"#
            )
            .await?,
            vec![r#"(xyz.alt doc:1 v: "x")"#],
            "together: {together}"
        );
    }
    // A concept with no `/` over another, in either order, and an
    // attribute derived under it, in the same document and in a later one.
    let plain = "(concept (plain ?d part: ?v) (alt ?d v: ?v))";
    let derived = "(rule (plain/len ?d ?v) (plain ?d part: ?v))";
    for (first, second) in [(alt, plain), (plain, alt)] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{first} {second} {derived}"))
            .await?;
        assert_eq!(
            report(&mut notebook, "(select (plain/len ?d ?v))").await?,
            vec![r#"(plain/len doc:1 is: "x")"#]
        );
        let mut later = Notebook::open().await?;
        later.submit(&format!("{first} {second}")).await?;
        later.submit(derived).await?;
        assert_eq!(
            report(&mut later, "(select (plain/len ?d ?v))").await?,
            vec![r#"(plain/len doc:1 is: "x")"#]
        );
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A refusal names what the author wrote: their form and their
/// variables, never one the compiler made or a name in the notation's
/// own namespace. A head whose field Dialog-DB finds unbound, and a
/// select that names no field, are each said so.
#[dialog_common::test]
async fn it_says_a_refusal_in_the_authors_terms() -> Result<()> {
    let alt = r#"(concept (alt ?d v: ?v)
           (xyz.alt/v of: ?d is: ?v as: :text cardinality: :one))
         (concept (doc ?d title: ?t)
           (xyz.doc.meta/title of: ?d is: ?t as: :text cardinality: :one))
         (concept (doc/plain ?d part: ?v) (alt ?d v: ?v))"#;
    // A rule that derives may build a record in its head: Dialog-DB
    // builds one (main's #957), so a concept's record is one value
    // (the maintainer, 2026-12-06), and this is no refusal any more.
    let mut notebook = Notebook::open().await?;
    notebook.submit(alt).await?;
    notebook
        .submitted(r#"(rule (doc/parts ?d part: {"a" ?v}) (alt ?d v: ?v))"#)
        .await?;
    for (text, says) in [("(select (doc/plain ?d ...))", "(select (doc/plain ?d ...))")] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(alt).await?;
        let refused = notebook.submitted(text).await;
        let said = match &refused {
            Err(error) => format!("{error:#}"),
            Ok(done) => panic!("{text} was not refused: {done:?}"),
        };
        assert!(said.contains(says), "{text}: {said}");
        assert!(session::leaks(&said).is_empty(), "{text}: {said}");
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A parameter name is a name like any other: one under the notation's namespace
/// is `Reserved`, in a rule's head, a premise and a select, so no
/// document concludes or reads a derived attribute by its hash. A parameter name
/// is a field of the read's own domain: one that names an attribute of
/// another domain, `io.contact/email:`, is refused, saying to read that
/// domain by itself. Nothing is written by a refusal.
#[dialog_common::test]
async fn it_refuses_a_label_the_notation_names_or_one_of_another_domain() -> Result<()> {
    let list = r#"(concept (list ?l name: ?n)
          (xyz.list/name of: ?l is: ?n as: :text cardinality: :one))
        (rule (list/label ?l ?n) (list ?l name: ?n))
        (assert (list list:1 name: "real"))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(list).await?;
    let hashed = report(&mut notebook, "(select (list/label ?l ?n))").await?;
    assert_eq!(hashed, vec![r#"(list/label list:1 is: "real")"#]);
    for (text, name) in [
        (
            r#"(rule (xyz.f ?l dialog.n.c.abcdefghijklmnopqrstuvwxyz/is: "forged") (xyz.list ?l name: ?n))"#,
            "dialog.n.c.abcdefghijklmnopqrstuvwxyz/is:",
        ),
        (
            r#"(rule (xyz.f ?l dialog.n/x: "forged") (xyz.list ?l name: ?n))"#,
            "dialog.n/x:",
        ),
        (
            "(select (xyz.foo ?e dialog.n.c.abcdefghijklmnopqrstuvwxyz/is: ?v))",
            "dialog.n.c.abcdefghijklmnopqrstuvwxyz/is:",
        ),
        (
            r#"(assert (xyz.foo foo:1 dialog.n.report.q/x: "forged"))"#,
            "dialog.n.report.q/x:",
        ),
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Reserved(said))) if said == name),
            "{text}: {refused:?}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (list/label ?l ?n))").await?,
        hashed
    );
    for text in [
        "(select (io.person ?p io.contact/email: ?e))",
        "(rule (xyz.out ?p a.b/c: ?e) (xyz.in ?p e: ?e))",
        "(select (list ?l list/label: ?x ...))",
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains("a parameter name is a field of")),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A line of a concept says its cardinality whatever else the body
/// holds: beside a read of another concept, a line that says none is
/// refused as one alone is. A body that is a read of a domain, not a
/// line, says no cardinality and reads every claim: it is accepted, as
/// the requirement is on lines.
#[dialog_common::test]
async fn it_refuses_a_line_with_no_cardinality_whatever_the_body_holds() -> Result<()> {
    let alt = "(concept (alt ?t text: ?x)
          (xyz.alt/text of: ?t is: ?x as: :text cardinality: :one))";
    for mixed in [
        "(concept (mix ?t text: ?x v: ?v) (alt ?t text: ?x) (xyz.b/v of: ?t is: ?v))",
        "(concept (mix ?t text: ?x v: ?v) (xyz.b/v of: ?t is: ?v) (alt ?t text: ?x))",
    ] {
        let mut notebook = Notebook::open().await?;
        let refused = notebook
            .submit(&format!("{alt} {mixed}"))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains("says no cardinality")),
            "{mixed}: {refused:?}"
        );
    }
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (m ?t text: ?x) (xyz.m ?t text: ?x))
               (assert (xyz.m/text of: m:1 is: "a"))
               (assert (xyz.m/text of: m:1 is: "b"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (m ?t text: ?x))").await?,
        vec![r#"(xyz.m m:1 text: "a")"#, r#"(xyz.m m:1 text: "b")"#]
    );
    Ok(())
}

/// A concept a macro's use declares, the macro a rule about syntax in
/// the agreed spelling, is read by a concept below it, as by a select,
/// and by one above it: the two answer the same.
#[dialog_common::test]
async fn it_reads_a_concept_a_macro_declares_above_a_concept() -> Result<()> {
    let kind = "(claim (:memo/text text) :xyz.memo/text)
        (deduce {:when #{(expand (app/memo-kind ?name))}
                 :assert #{(syntax (concept (?t ?name ?x) (?t :memo/text ?x)))}
                 :name :memo-kind})";
    let card = "(concept (?t :memo/card {:text ?x}) (?t :memo/note ?x))";
    let declare = "(app/memo-kind :memo/note)";
    for order in [[kind, declare, card], [kind, card, declare]] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                r#"{} (assert (memo:1 :memo/text "hello"))"#,
                order.join("\n")
            ))
            .await?;
        assert_eq!(
            report(&mut notebook, "(select (?t :memo/card {:text ?x}))").await?,
            vec![r#"(memo:1 :memo/card {:text "hello"})"#],
            "{order:?}"
        );
    }
    // A select in the same place, as before.
    let mut selected = Notebook::open().await?;
    selected
        .submit(&format!(
            r#"{kind}
               {declare}
               (assert (memo:1 :memo/text "hello"))"#
        ))
        .await?;
    assert_eq!(
        report(&mut selected, "(select (?t :memo/note ?x))").await?,
        vec![r#"(memo:1 :memo/note "hello")"#]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A name rules installed in an earlier document conclude or read as a
/// derived attribute is not declared as a concept later: the installed
/// rules would keep the derived relation while the same text written now
/// would read the stored one. The declaration is refused, naming where
/// the name was used, and the derived attribute still answers.
#[dialog_common::test]
async fn it_refuses_a_concept_over_a_name_installed_rules_derive() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (todo ?t title: ?x)
                 (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one))
               (rule (todo/tag ?t ?g) (todo ?t title: ?g))
               (rule (xyz.seen ?t v: ?g) (todo/tag ?t ?g))
               (assert (todo todo:1 title: "milk"))"#,
        )
        .await?;
    let before = report(&mut notebook, "(select (xyz.seen ?t v: ?g))").await?;
    assert_eq!(before, vec![r#"(xyz.seen todo:1 v: "milk")"#]);
    for declared in [
        "(concept (todo/tag ?t is: ?g)
           (xyz.todo/tag of: ?t is: ?g as: :text cardinality: :many))",
        "(concept (todo/tag ?t tag: ?g)
           (xyz.todo/tag of: ?t is: ?g as: :text cardinality: :many))",
    ] {
        let refused = notebook
            .submit(declared)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why)))
                if why.contains("todo/tag") && why.contains("(rule (todo/tag ?t ?g)")),
            "{declared}: {refused:?}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (xyz.seen ?t v: ?g))").await?,
        before
    );
    Ok(())
}

/// A head whose variable no premise binds is refused naming the
/// variable as the author wrote it, not the rule's identity or the field
/// Dialog-DB names it by: in a concept's head and in a write's.
#[dialog_common::test]
async fn it_says_an_unbound_head_variable_as_the_author_wrote_it() -> Result<()> {
    let claims = "(claim (:x/in text) :xyz.in/w)
        (claim (:x/out text) :xyz.out/v)";
    for text in [
        format!("{claims} (concept (?t :x/shown {{:v ?z}}) (?t :x/in ?w))"),
        format!("{claims} (assert (?t :x/out ?z) (?t :x/in ?w))"),
    ] {
        let mut notebook = Notebook::open().await?;
        let said = match notebook.submitted(&text).await {
            Err(error) => format!("{error:#}"),
            Ok(done) => panic!("{text} was not refused: {done:?}"),
        };
        assert!(said.contains("?z"), "{text}: {said}");
        assert!(session::leaks(&said).is_empty(), "{text}: {said}");
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// The same of the older rules and of a derived attribute: refused
/// naming the variable as written, and what `compile` refuses, called
/// directly, names a derived attribute as it is written.
#[dialog_common::test]
async fn it_says_an_unbound_head_variable_of_an_older_rule_as_the_author_wrote_it() -> Result<()> {
    let list = "(concept (list ?l name: ?n)
          (xyz.list/name of: ?l is: ?n as: :text cardinality: :one))";
    for text in [
        "(rule (xyz.out ?t v: ?z) (xyz.in ?t w: ?w))".to_string(),
        "(rule (assert (xyz.out ?t v: ?z)) (xyz.in ?t w: ?w))".to_string(),
        format!("{list} (rule (list/x ?l ?z) (list ?l name: ?n))"),
    ] {
        let mut notebook = Notebook::open().await?;
        let said = match notebook.submitted(&text).await {
            Err(error) => format!("{error:#}"),
            Ok(done) => panic!("{text} was not refused: {done:?}"),
        };
        assert!(said.contains("?z"), "{text}: {said}");
        assert!(session::leaks(&said).is_empty(), "{text}: {said}");
    }
    let text = format!("{list} (rule (list/count-open ?l (count ?t)) (xyz.todo ?t list: ?l))");
    let analysis = dialog_notation::Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&dialog_notation::parse(&text)?);
    let refused: Vec<String> = analysis
        .analyzed
        .iter()
        .filter_map(|tree| dialog_notation::compile(tree).err())
        .map(|error| error.to_string())
        .collect();
    assert!(!refused.is_empty(), "nothing refused");
    for said in refused {
        assert!(said.contains("list/count-open"), "{said}");
        assert!(session::leaks(&said).is_empty(), "{said}");
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// Concepts whose bodies read each other round cannot expand to
/// anything finite: one that reads itself, and whichever is written
/// first of two or of three, the
/// document is refused as a cycle naming every concept on it, and
/// nothing is declared.
#[dialog_common::test]
async fn it_refuses_concepts_that_read_each_other_round_in_any_order() -> Result<()> {
    let two = [
        "(concept (a ?t v: ?x) (b ?t v: ?x))",
        "(concept (b ?t v: ?x) (a ?t v: ?x))",
    ];
    let three = [
        "(concept (p ?t v: ?x) (q ?t v: ?x))",
        "(concept (q ?t v: ?x) (r ?t v: ?x))",
        "(concept (r ?t v: ?x) (p ?t v: ?x))",
    ];
    for (forms, names) in [
        (vec!["(concept (s ?t v: ?x) (s ?t v: ?x))"], vec!["(s "]),
        (vec![two[0], two[1]], vec!["(a ", "(b "]),
        (vec![two[1], two[0]], vec!["(a ", "(b "]),
        (
            vec![three[0], three[1], three[2]],
            vec!["(p ", "(q ", "(r "],
        ),
        (
            vec![three[2], three[1], three[0]],
            vec!["(p ", "(q ", "(r "],
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        let text = forms.join("\n");
        let refused = notebook
            .submit(&text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Cycle(form, through)))
                if names.iter().all(|name| form.contains(name) || through.iter().any(|part| part.contains(name)))),
            "{text}: {refused:?}"
        );
        // Nothing was declared: a later read of either is no concept.
        let read = format!("(select {}?t v: ?x))", names[0]);
        let unknown = notebook
            .submit(&read)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&unknown, Err(Ok(Error::Unknown(_)))),
            "{unknown:?}"
        );
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// What a refused form read as a derived attribute was never installed:
/// checked form by form, a form that reads `todo/tag` so and is refused
/// leaves nothing behind, and a later document declares `todo/tag` a
/// concept.
#[dialog_common::test]
async fn it_keeps_no_derived_use_of_a_form_that_was_refused() -> Result<()> {
    let mut analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = dialog_notation::check_forms(
        &mut analyzer,
        "(concept (todo ?t title: ?x)
           (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one))
         (rule (xyz.seen ?t v: ?g) (todo/tag ?t ?g) (frobnicate ?t))",
    );
    assert_eq!(checked.refusals().count(), 1, "{:?}", checked.diagnostics());
    let declared = dialog_notation::check(
        &mut analyzer,
        "(concept (todo/tag ?t is: ?g)
           (xyz.todo/tag of: ?t is: ?g as: :text cardinality: :many))",
    );
    assert!(
        declared.refusals().next().is_none(),
        "{:?}",
        declared.diagnostics()
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A derived attribute is named under the concept before its last `/`:
/// with concepts `nb` and `nb/blocks`, `nb/blocks/count` is the field
/// `count` of `nb/blocks`, and no field `blocks/count` of `nb`. With no
/// concept `nb/blocks` it is no derived attribute, and is refused.
#[dialog_common::test]
async fn it_names_a_derived_attribute_under_the_concept_before_its_last_slash() -> Result<()> {
    let nb = "(concept (nb ?l name: ?n)
          (xyz.nb/name of: ?l is: ?n as: :text cardinality: :one))";
    let blocks = "(concept (nb/blocks ?l name: ?n)
          (xyz.nb.blocks/name of: ?l is: ?n as: :text cardinality: :one))";
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{nb} {blocks}
               (rule (nb/blocks/count ?l ?n) (nb/blocks ?l name: ?n))
               (rule (nb/other ?l ?n) (nb ?l name: ?n))
               (assert (nb/blocks b:1 name: "blocks"))
               (assert (nb b:1 name: "nb"))"#
        ))
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (nb/blocks/count ?l ?n))").await?,
        vec![r#"(nb/blocks/count b:1 is: "blocks")"#]
    );
    let checked = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{nb} (rule (nb/blocks/count ?l ?n) (nb ?l name: ?n))"),
    );
    assert!(
        checked.refusals().next().is_some(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A name the notation writes itself is refused as `Reserved` at every
/// public way in, read into a tree, checked whole or form by form, and
/// said as the document wrote it.
#[dialog_common::test]
async fn it_refuses_a_name_the_notation_writes_at_every_way_in() -> Result<()> {
    use dialog_notation::{Analyzer, Syntax, check, check_forms, read};
    for name in [
        "dialog.n.c/list/label",
        "dialog.n.select",
        "dialog.n.c.abcdefghijklmnopqrstuvwxyz",
    ] {
        let text = format!("(select ({name} ?l is: ?n))");
        for form in read(&text)? {
            assert!(
                matches!(Syntax::try_from(&form), Err(Error::Reserved(said)) if said == name),
                "{text}"
            );
        }
        for checked in [
            check(
                &mut Analyzer::new()?.with_policies(dialog_html::policies()),
                &text,
            ),
            check_forms(
                &mut Analyzer::new()?.with_policies(dialog_html::policies()),
                &text,
            ),
        ] {
            let refused: Vec<_> = checked.refusals().collect();
            assert!(
                refused.iter().any(|refused| refused.message.contains(name)
                    && matches!(&refused.refusal, Some(Error::Reserved(said)) if said == name)),
                "{text}: {refused:?}"
            );
            assert!(checked.steps().is_empty(), "{text}");
        }
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A line, an elector's line and a call at the top level name an
/// attribute of a domain: one that names none, an undeclared `memo/note`,
/// a reserved `dialog.n.c/a/b` or a malformed `a.b/c/d`, is refused
/// naming it as written, and none is read as a stored attribute.
#[dialog_common::test]
async fn it_refuses_a_line_that_names_no_attribute_of_a_domain() -> Result<()> {
    for name in ["memo/note", "dialog.n.c/a/b", "a.b/c/d"] {
        for text in [
            format!("(concept (m ?t v: ?x) ({name} of: ?t is: ?x as: :text cardinality: :one))"),
            format!(
                "(concept (m ?t v: (min ?x)) ({name} of: ?t is: ?x as: [:a :b] cardinality: :many))"
            ),
            format!(
                "(concept (m ?t v: ?x) ({name} of: ?t is: (min ?x) as: [:a :b] cardinality: :many))"
            ),
            format!("({name} x:1 \"a\")"),
            format!("(select ({name} ?t ?x))"),
        ] {
            let mut notebook = Notebook::open().await?;
            let said = match notebook.submitted(&text).await {
                Err(error) => format!("{error:#}"),
                Ok(done) => panic!("{text} was not refused: {done:?}"),
            };
            assert!(said.contains(name), "{text}: {said}");
        }
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A name is a name: empty, ending or beginning with a `/`, with two
/// `/` together, with space in it or a variable's `?`, it declares no
/// concept, command or derived attribute, and is refused naming
/// it.
#[dialog_common::test]
async fn it_declares_nothing_under_a_name_that_is_no_name() -> Result<()> {
    let line = "(xyz.a/v of: ?t is: ?x as: :text cardinality: :one)";
    for name in ["a/", "/a", "a//b", "a/b/"] {
        for text in [
            format!("(concept ({name} ?t v: ?x) {line})"),
            format!(
                "(concept ({name} subject: ?x)
                   (xyz.go/subject of: ?c is: ?x as: :entity in: :channel cardinality: :many))"
            ),
            format!("(concept (a ?t v: ?x) {line}) (rule ({name} ?t ?x) (a ?t v: ?x))"),
        ] {
            let mut notebook = Notebook::open().await?;
            let said = match notebook.submitted(&text).await {
                Err(error) => format!("{error:#}"),
                Ok(done) => panic!("{text} was not refused: {done:?}"),
            };
            assert!(said.contains(name), "{text}: {said}");
        }
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A derived attribute is one a rule concludes in a concept's own
/// domain: here, how many of a list's to-dos are open. One that folds
/// is read and expanded, and not run: Dialog-DB refuses a fold in a
/// rule that derives, and the document is refused with that said.
/// One that folds nothing runs, and a write of one is refused.
#[dialog_common::test]
async fn it_derives_an_attribute_in_a_concepts_domain() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (list ?l name: ?n)
                 (xyz.list/name of: ?l is: ?n as: :text cardinality: :one))
               (concept (todo ?t list: ?l state: ?s)
                 (xyz.todo/list of: ?t is: ?l as: :entity cardinality: :one)
                 (xyz.todo/state of: ?t is: ?s as: [:open :done] cardinality: :one))"#,
        )
        .await?;
    let folded = notebook
        .submit(
            "(rule (list/count-open ?l (count ?t))
               (list ?l ...)
               (todo ?t list: ?l state: :open))",
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&folded, Err(Ok(Error::Unsupported(said))) if said.contains("is a fold in a rule that derives")),
        "{folded:?}"
    );

    // One that folds nothing is a derived relation like any other,
    // concluded and read under the one name.
    notebook
        .submit(
            r#"(rule (todo/home ?t ?n)
                 (todo ?t list: ?l ...)
                 (list ?l name: ?n))

               (assert (list list:home name: "Home"))
               (assert (todo todo:1 list: list:home state: :open))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo/home ?t ?n))").await?,
        vec![r#"(todo/home todo:1 is: "Home")"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (todo/home todo:1 is: ?n))").await?,
        vec![r#"(todo/home todo:1 is: "Home")"#]
    );

    // A concept's domain is concluded only, and nothing of a document
    // that writes it is written.
    let written = notebook
        .submit(
            r#"(assert (list list:work name: "Work"))
               (assert (todo/home todo:1 "Away"))"#,
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&written, Err(Ok(Error::Refused(why))) if why.contains("rules conclude and nothing writes")),
        "{written:?}"
    );
    assert!(
        report(&mut notebook, "(select (list ?l name: \"Work\"))")
            .await?
            .is_empty()
    );
    assert_eq!(
        report(&mut notebook, "(select (todo/home ?t ?n))").await?,
        vec![r#"(todo/home todo:1 is: "Home")"#]
    );
    Ok(())
}

const COUNTER: &str = "
    (claim (:counter/count natural) :xyz.counter/count)
    (command (:counter/increment! {:counter entity}) :xyz.counter/increment)
    (assert (?c :counter/count ?m)
      (_ :counter/increment! {:counter ?c})
      (?c :counter/count ?n)
      ({:of ?n :with 1} math/sum ?m))";

// legacy-only: goes with the older pipeline
/// An attribute takes its two terms unlabeled, the entity and then the
/// value: in a write, in a rule's head and premises, and in a query,
/// where it reads as `of:` and `is:` do.
#[dialog_common::test]
async fn it_reads_and_writes_an_attribute_by_its_two_terms_unlabeled() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(assert (xyz.todo/title todo:1 "Buy milk"))
               (assert (xyz.todo/state todo:1 :open))
               (assert (xyz.todo/title todo:2 "Call mum"))
               (assert (xyz.todo/state todo:2 :done))
               (rule (xyz.open/title ?t ?x)
                 (xyz.todo/title ?t ?x)
                 (xyz.todo/state ?t :open))"#,
        )
        .await?;
    let open = vec![r#"(xyz.open todo:1 title: "Buy milk")"#];
    assert_eq!(
        report(&mut notebook, "(select (xyz.open/title ?t ?x))").await?,
        open
    );
    assert_eq!(
        report(&mut notebook, "(select (xyz.open/title of: ?t is: ?x))").await?,
        open
    );
    Ok(())
}

/// `:counter/increment!` is declared, and sent it is issued: the rule
/// that reads it fires, and the count it asserts stays.
#[dialog_common::test]
async fn it_counts_with_a_command_a_rule_reads() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!("{COUNTER} (assert (counter:a :counter/count 1))"))
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    notebook
        .submit("(:counter/increment! {:counter counter:a})")
        .await?;
    notebook
        .submit("(:counter/increment! {:counter counter:a})")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?c :counter/count ?n))").await?,
        vec!["(counter:a :counter/count 3)"]
    );

    // A command declared and read by no rule is issued all the same,
    // and said so.
    let (_, diagnostics) = notebook
        .submit(
            "(command (:counter/reset! {:counter entity}) :xyz.counter/reset)
             (:counter/reset! {:counter counter:a})",
        )
        .await?;
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].message, "no rule reads this command");
    // One misspelled is no command, and nothing is written.
    let misspelled = notebook
        .submit("(:counter/incremnt! {:counter counter:a})")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&misspelled, Err(Ok(Error::Undeclared(name))) if name.contains("counter/incremnt!")),
        "{misspelled:?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (?c :counter/count ?n))").await?,
        vec!["(counter:a :counter/count 3)"]
    );
    Ok(())
}

/// "no rule reads this command" is said only where it is known (R10).
/// Said of a send no rule reads; not said where a rule the branch holds
/// reads it though the analyzer checking the send never saw that rule (a
/// fresh analyzer over the branch); said again once the only rule that
/// read it is retracted; never said of a receipt a rule writes into the
/// channel of a subject it names, which is no send.
#[dialog_common::test]
async fn it_says_a_command_is_unread_only_where_no_rule_reads_it() -> Result<()> {
    use dialog_notation::{Step, check};
    let declared = "(claim (:counter/count natural) :xyz.counter/count)
        (command (:counter/increment! {:counter entity}) :xyz.counter/increment)";
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{COUNTER} (assert (counter:a :counter/count 1))"))
        .await?;

    // A fresh analyzer over the branch: the rule that reads the command
    // is the branch's, not the analyzer's.
    let mut fresh = Notebook::on(notebook.operator.clone(), notebook.branch.clone())?;
    let (_, said) = fresh.submit(declared).await?;
    assert!(said.is_empty(), "{said:?}");
    let (_, said) = fresh
        .submit("(:counter/increment! {:counter counter:a})")
        .await?;
    assert!(said.is_empty(), "the branch's rule reads it: {said:?}");

    // The rule retracted, nothing reads it.
    let rule = check(&mut dialog_notation::Analyzer::new()?, COUNTER)
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        })
        .expect("the counting rule");
    notebook.submit(&format!("(retract {rule})")).await?;
    let (_, said) = notebook
        .submit("(:counter/increment! {:counter counter:a})")
        .await?;
    assert!(
        matches!(said.as_slice(), [warning]
            if warning.message == "no rule reads this command"
                && warning.unread.as_deref() == Some("xyz.counter/increment")),
        "{said:?}"
    );

    // A receipt is no send.
    let mut receipts = Notebook::open().await?;
    let (_, said) = receipts
        .submit(
            "(claim (:job/done text :in :channel) :xyz.job/done)
             (command (:job/run! {:job entity}) :xyz.job/run)
             (assert (?j :job/done \"yes\") (_ :job/run! {:job ?j}))
             (:job/run! {:job job:1})",
        )
        .await?;
    assert!(said.is_empty(), "{said:?}");
    Ok(())
}

/// A host names the commands it serves to the analyzer
/// (`Analyzer::serving`), and "no rule reads this command" is said only
/// of a send neither a rule nor the host reads (the maintainer,
/// 2026-12-16). A send of a command the host serves is said nothing of.
/// A command the host does not name, declared and read by no rule, is
/// said so still, and so is one whose claim misspells the attribute the
/// host serves: the host does not read what it does not name.
#[dialog_common::test]
async fn it_says_nothing_of_a_command_only_the_host_reads() -> Result<()> {
    let unread = |said: &[dialog_notation::Diagnostic], attribute: &str| {
        matches!(said, [warning]
            if warning.message == "no rule reads this command"
                && warning.unread.as_deref() == Some(attribute))
    };
    let analyzer = dialog_notation::Analyzer::new()?
        .with_policies(dialog_html::policies())
        .serving(["xyz.counter/reset"]);
    let mut notebook = Notebook::open_analyzed(analyzer).await?;

    let (_, said) = notebook
        .submit(
            "(command (:counter/reset! {:counter entity}) :xyz.counter/reset)
             (:counter/reset! {:counter counter:a})",
        )
        .await?;
    assert!(said.is_empty(), "the host serves it: {said:?}");

    let (_, said) = notebook
        .submit(
            "(command (:counter/stop! {:counter entity}) :xyz.counter/stop)
             (:counter/stop! {:counter counter:a})",
        )
        .await?;
    assert!(unread(&said, "xyz.counter/stop"), "{said:?}");

    let (_, said) = notebook
        .submit(
            "(command (:counter/rest! {:counter entity}) :xyz.counter/rset)
             (:counter/rest! {:counter counter:a})",
        )
        .await?;
    assert!(unread(&said, "xyz.counter/rset"), "{said:?}");

    // The same send under an analyzer serving nothing is said so.
    let mut plain = Notebook::open().await?;
    let (_, said) = plain
        .submit(
            "(command (:counter/reset! {:counter entity}) :xyz.counter/reset)
             (:counter/reset! {:counter counter:a})",
        )
        .await?;
    assert!(unread(&said, "xyz.counter/reset"), "{said:?}");
    Ok(())
}

/// A concept need not be about the entity its facts are of: a list's
/// items are the to-dos that name it. It reads from either side.
#[dialog_common::test]
async fn it_reads_and_writes_a_backlink_through_a_concept() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:todo/list entity) :xyz.todo/list)
               (concept (?l :list/item* {:todo ?t}) (?t :todo/list ?l))
               (assert (todo:1 :todo/list list:home))
               (assert (todo:2 :todo/list list:home))
               (assert (todo:3 :todo/list list:work))"#,
        )
        .await?;

    assert_eq!(
        report(&mut notebook, "(select (list:home :list/item* {:todo ?t}))").await?,
        vec![
            "(list:home :list/item* {:todo todo:1})",
            "(list:home :list/item* {:todo todo:2})",
        ]
    );
    assert_eq!(
        report(&mut notebook, "(select (?l :list/item* {:todo todo:3}))").await?,
        vec!["(list:work :list/item* {:todo todo:3})"]
    );
    Ok(())
}

/// A concept of two reads: an author has a name in one domain and an
/// address in another. Both must hold for the concept to, and its
/// absence is the absence of the two together.
#[dialog_common::test]
async fn it_joins_the_reads_a_concept_holds_and_negates_them_as_one() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:person/name* text) :io.person/name)
               (claim (:contact/email* text) :io.contact/email)
               (concept (?p :person/author* {:name ?n :email ?e})
                 (?p :person/name* ?n)
                 (?p :contact/email* ?e))
               (assert (person:ada :person/name* "Ada" :contact/email* "ada@example.com"))
               (assert (person:bob :person/name* "Bob"))"#,
        )
        .await?;

    assert_eq!(
        report(&mut notebook, "(select (?p :person/author* {:name ?n}))").await?,
        vec![r#"(person:ada :person/author* {:email "ada@example.com" :name "Ada"})"#],
        "the record is read whole"
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?p :person/name* ?n)
                   (?p :person/name* ?n)
                   (unless (?p :person/author* _)))"
        )
        .await?,
        vec![r#"(person:bob :person/name* "Bob")"#]
    );
    // What must not hold may stand anywhere among the premises: before
    // the read it excludes from, it is the same rule.
    assert_eq!(
        report(
            &mut notebook,
            "(select (?p :person/name* ?n)
               (unless (?p :person/author* _))
               (?p :person/name* ?n))"
        )
        .await?,
        vec![r#"(person:bob :person/name* "Bob")"#]
    );
    Ok(())
}

/// A concept derives: nothing is stored, and the relation holds while
/// its premises do. A concept of several premises keeps the values of a
/// row together.
#[dialog_common::test]
async fn it_derives_a_relation_and_reports_rows_of_several_premises() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:item/name text) :shop.item/name)
               (claim (:item/price natural) :shop.item/price)
               (assert (item:tea :item/name "Tea" :item/price 4))
               (assert (item:pot :item/name "Pot" :item/price 30))
               (assert (item:cup :item/name "Cup" :item/price 9))

               ; What costs less than ten.
               (concept (?i :shop/offer {:name ?n :price ?p})
                 (?i :item/name ?n :item/price ?p)
                 (?p < 10))

               (concept (?a :shop/pair* {:with ?b :total ?t})
                 (?a :shop/offer {:price ?p})
                 (?b :shop/offer {:price ?q})
                 (?p < ?q)
                 ({:of ?p :with ?q} math/sum ?t))"#,
        )
        .await?;

    assert_eq!(
        report(&mut notebook, "(select (?i :shop/offer {:name ?n}))").await?,
        vec![
            r#"(item:cup :shop/offer {:name "Cup" :price 9})"#,
            r#"(item:tea :shop/offer {:name "Tea" :price 4})"#,
        ]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?a :shop/pair* {:with ?b :total ?t}))"
        )
        .await?,
        vec!["(item:tea :shop/pair* {:total 13 :with item:cup})"]
    );
    Ok(())
}

/// A warning and what the compiler refuses both say where in the text
/// they are about.
#[dialog_common::test]
async fn it_says_where_a_warning_and_a_refusal_are() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(claim (:todo/text text) :xyz.todo/text)
             (claim (:a/n text) :xyz.a/n)
             (claim (:seen/n text) :xyz.seen/n)
             (command (:todo/snooze! {:todo entity}) :xyz.todo/snooze)",
        )
        .await?;
    let (_, diagnostics) = notebook
        .submit("(assert (todo:1 :todo/text \"x\"))\n  (:todo/snooze! {:todo todo:1})")
        .await?;
    let [warning] = diagnostics.as_slice() else {
        panic!("one warning: {diagnostics:?}");
    };
    let span = warning.span.expect("the warning has a place");
    assert_eq!((span.start.line, span.start.column), (1, 2));
    assert_eq!((span.end.line, span.end.column), (1, 32));

    let refused = notebook
        .submit("\n\n  (select (?a :a/n ?n) (?n like \"x\"))")
        .await
        .expect_err("the compiler has no counterpart for it");
    assert!(
        refused.to_string().contains("line 3, column 24"),
        "{refused:#}"
    );
    assert!(matches!(
        refused.downcast::<Error>(),
        Ok(Error::Unsupported(_))
    ));

    // A refusal by the analyzer says where the part it is about is.
    let refused = notebook
        .submit("(deduce (?a :seen/n ?n)\n  (?a :a/n ?n)\n  (frobnicate ?a))")
        .await
        .expect_err("nothing says what frobnicate is");
    assert!(
        refused.to_string().contains("line 3, column 3"),
        "{refused:#}"
    );
    assert!(matches!(
        refused.downcast::<Error>(),
        Ok(Error::Refused(why)) if why.contains("(frobnicate ?a) is no fact")
    ));
    Ok(())
}

/// What the comment above a rule says is kept as a fact about the rule,
/// so a rule is found by what it is for.
#[dialog_common::test]
async fn it_finds_a_rule_by_what_the_comment_above_it_says() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"; How a shop prices things.

               (claim (:item/name text) :shop.item/name)
               (claim (:item/price natural) :shop.item/price)
               (claim (:stock/count natural) :shop.stock/count)

               ; What costs less than ten.
               (concept (?i :shop/offer {:name ?n :price ?p})
                 (?i :item/name ?n :item/price ?p)
                 (?p < 10))

               (command (:shop/restock! {:item entity :count natural}) :shop.restock/item)

               ; Restocking sets the count.
               (assert (?i :stock/count ?n)
                 (_ :shop/restock! {:item ?i :count ?n}))

               (concept (?i :shop/dear {:name ?n})
                 (?i :item/name ?n :item/price ?p)
                 (?p > 100))"#,
        )
        .await?;
    let said = report(
        &mut notebook,
        r#"(claim (:rule/description text) :syntax.meta/description)
           (select (?rule :rule/description ?text))"#,
    )
    .await?;
    assert_eq!(said.len(), 2, "{said:?}");
    assert!(
        said.iter()
            .all(|row| row.starts_with("(rule:") && row.contains(" :rule/description ")),
        "{said:?}"
    );
    assert!(
        said.iter()
            .any(|row| row.ends_with(r#":rule/description "What costs less than ten.")"#))
    );
    assert!(
        said.iter()
            .any(|row| row.ends_with(r#":rule/description "Restocking sets the count.")"#))
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A rule has one head. Two written as one rule through `(all …)` are
/// refused, `all` being a name nothing defines, and nothing the document
/// says is written, the fact beside the rule included.
#[dialog_common::test]
async fn it_refuses_to_assert_and_retract_from_one_rule() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let refused = notebook
        .submit(
            r#"(assert (xyz.todo todo:1 list: list:home))
               (rule (all (assert (xyz.todo ?t list: ?to))
                          (retract (xyz.todo ?t list: ?from)))
                 (xyz.move ?t to: ?to)
                 (xyz.todo ?t list: ?from))"#,
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Unknown(form))) if form.starts_with("(all ")),
        "{refused:?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (xyz.todo ?t list: ?l))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

const MOVE: &str = "
    (claim (:todo/list entity) :xyz.todo/list)
    (command (:todo/move! {:todo entity :list entity}) :xyz.todo/move)";

/// Moving a to-do writes where it is and takes back where it was: two
/// rules of one head, each with the premises it needs. A tick reads
/// one state, so both see where the to-do was. A to-do on no list is
/// still put on one, since the write does not wait on what only the
/// retraction needs.
#[dialog_common::test]
async fn it_asserts_and_retracts_from_two_rules_of_one_head() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{MOVE}
             (assert (?t :todo/list ?to)
               (_ :todo/move! {{:todo ?t :list ?to}}))
             (retract (?t :todo/list ?from)
               (_ :todo/move! {{:todo ?t :list ?to}})
               (?t :todo/list ?from))
             (assert (todo:1 :todo/list list:home))"
        ))
        .await?;
    notebook
        .submit("(:todo/move! {:todo todo:1 :list list:work})")
        .await?;
    notebook
        .submit("(:todo/move! {:todo todo:2 :list list:work})")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/list ?l))").await?,
        vec![
            "(todo:1 :todo/list list:work)",
            "(todo:2 :todo/list list:work)"
        ]
    );
    Ok(())
}

/// The same move with its condition given a name: a concept names what
/// the command and the to-do's list bind, which holds in the tick while
/// the command does, and two rules of one head read it. Nothing stores
/// it. A deduction concluding a command for it, as this test once
/// wrote, is refused, `Error::Concluded`: a command is sent.
#[dialog_common::test]
async fn it_asserts_and_retracts_on_a_command_a_rule_deduces() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let concluded = notebook
        .submit(&format!(
            "{MOVE}
             (command (:todo/moved! {{:todo entity :to entity :from entity}}) :xyz.todo/moved)
             (deduce (?t :todo/moved! {{:todo ?t :to ?to :from ?from}})
               (_ :todo/move! {{:todo ?t :list ?to}})
               (?t :todo/list ?from))"
        ))
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&concluded, Err(Ok(Error::Concluded(_)))),
        "{concluded:?}"
    );
    notebook
        .submit(&format!(
            "{MOVE}
             (concept (?t :todo/moving* {{:to ?to :from ?from}})
               (_ :todo/move! {{:todo ?t :list ?to}})
               (?t :todo/list ?from))
             (assert (?t :todo/list ?to)
               (?t :todo/moving* {{:to ?to}}))
             (retract (?t :todo/list ?from)
               (?t :todo/moving* {{:from ?from}}))
             (assert (todo:1 :todo/list list:home))"
        ))
        .await?;
    notebook
        .submit("(:todo/move! {:todo todo:1 :list list:work})")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/list ?l))").await?,
        vec!["(todo:1 :todo/list list:work)"]
    );
    assert!(
        report(&mut notebook, "(select (?t :todo/moving* {:to ?to}))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// A relation derived from itself: two definitions of one concept, the
/// second reading what both conclude.
#[dialog_common::test]
async fn it_derives_a_relation_from_itself() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(claim (:fam/parent* entity) :fam.parent/child)
             (assert (person:ann :fam/parent* person:bea))
             (assert (person:bea :fam/parent* person:cal))
             (assert (person:cal :fam/parent* person:dee))

             (concept (?a :fam/ancestor* {:descendant ?c})
               (?a :fam/parent* ?c))
             (concept (?a :fam/ancestor* {:descendant ?c})
               (?a :fam/parent* ?b)
               (?b :fam/ancestor* {:descendant ?c}))",
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?a :fam/ancestor* {:descendant person:dee}))"
        )
        .await?,
        vec![
            "(person:ann :fam/ancestor* {:descendant person:dee})",
            "(person:bea :fam/ancestor* {:descendant person:dee})",
            "(person:cal :fam/ancestor* {:descendant person:dee})",
        ]
    );
    Ok(())
}

/// A document that installs a rule and issues the command it reads:
/// the rule fires in the transaction that installs it.
#[dialog_common::test]
async fn it_fires_a_rule_in_the_document_that_installs_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (report, diagnostics) = notebook
        .submit(&format!(
            "(assert (counter:a :counter/count 1))
             {COUNTER}
             (:counter/increment! {{:counter counter:a}})
             (select (?c :counter/count ?n))"
        ))
        .await?;
    assert!(diagnostics.is_empty());
    assert_eq!(report, vec!["(counter:a :counter/count 2)"]);
    Ok(())
}

/// A rule asserts a command, which issues it, and another rule reads
/// it in the tick after: archiving a list completes what is on it.
#[dialog_common::test]
async fn it_lets_a_rule_issue_a_command_another_rule_reads() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!(
            "{TODO}
             (command (:list/archive! {{:list entity}}) :xyz.list/archive)
             (assert (:todo/complete! {{:todo ?t}})
               (_ :list/archive! {{:list ?l}})
               (?t :todo/list ?l))"
        ))
        .await?;
    assert!(diagnostics.is_empty());
    notebook
        .submit(
            r#"(:todo/add! {:todo todo:1 :list list:home :text "Buy milk"})
               (:todo/add! {:todo todo:2 :list list:home :text "Call mum"})
               (:todo/add! {:todo todo:3 :list list:work :text "Ship it"})"#,
        )
        .await?;

    notebook
        .submit("(:list/archive! {:list list:home})")
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?t :todo/item {:text ?x :state :open}))"
        )
        .await?,
        vec![r#"(todo:3 :todo/item {:list list:work :state :open :text "Ship it"})"#]
    );
    // Neither command is on the branch.
    assert!(
        report(&mut notebook, "(select (?c :todo/complete! {:todo ?t}))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// An entity made from what a rule binds is the entity the same values
/// make anywhere: a rule and a write at the top level name one note.
#[dialog_common::test]
async fn it_derives_one_entity_from_the_same_values() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:note/text text) :xyz.note/text)
               (command (:note/jot! {:text text}) :xyz.note/jot)
               (assert (?n :note/text ?x)
                 (_ :note/jot! {:text ?x})
                 ({:text ?x} entity/from ?n))"#,
        )
        .await?;
    notebook.submit(r#"(:note/jot! {:text "hi"})"#).await?;
    notebook
        .submit(r#"(assert (?n :note/text "hi") ({:text "hi"} entity/from ?n))"#)
        .await?;
    notebook.submit(r#"(:note/jot! {:text "ho"})"#).await?;

    let notes = report(&mut notebook, "(select (?n :note/text ?x))").await?;
    assert_eq!(notes.len(), 2, "{notes:?}");
    assert!(
        notes
            .iter()
            .all(|note| note.starts_with("(id:") && note.contains(" :note/text ")),
        "{notes:?}"
    );
    Ok(())
}

/// Two commands in one document share a tick, so what they write to
/// one unstarred field is concurrent. The field elects one, and which
/// one does not depend on the order the commands were written in.
#[dialog_common::test]
async fn it_elects_one_of_two_writes_of_one_round_whatever_their_order() -> Result<()> {
    let add = r#"(:todo/add! {:todo todo:1 :list list:home :text "Buy milk"})"#;
    let complete = "(:todo/complete! {:todo todo:1})";
    let mut elected = Vec::new();
    for document in [[add, complete], [complete, add]] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(TODO).await?;
        notebook.submit(&document.join("\n")).await?;
        assert_eq!(
            report(
                &mut notebook,
                "(select (_ claim/many {:the :xyz.todo/state :of ?t :is ?s}))"
            )
            .await?,
            vec![
                "(xyz.todo todo:1 state: :done)",
                "(xyz.todo todo:1 state: :open)",
            ],
            "both writes are in the cell"
        );
        let last = report(&mut notebook, "(select (?t :todo/state ?s))").await?;
        assert_eq!(last.len(), 1, "one of them is elected: {last:?}");
        elected.push(last);
    }
    assert_eq!(elected[0], elected[1]);
    Ok(())
}

// legacy-only: goes with the older pipeline
/// Two definitions under one name, whose parameter names both fit what a query
/// writes: the query reports through each, and a row says which relation
/// it is of. A write says every field, so it is one definition's.
#[dialog_common::test]
async fn it_reports_through_every_definition_a_query_fits() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (todo ?t title: ?x done: ?d)
                 (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one) (xyz.todo/done of: ?t is: ?d cardinality: :one))
               (concept (todo ?t title: ?x pinned: ?p)
                 (xyz.note/title of: ?t is: ?x as: :text cardinality: :one) (xyz.note/pinned of: ?t is: ?p cardinality: :one))
               (assert (todo todo:1 title: "Buy milk" done: false))
               (assert (todo note:1 title: "Call Ada" pinned: true))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo ?t title: ?x ...))").await?,
        vec![
            r#"(xyz.note note:1 title: "Call Ada")"#,
            r#"(xyz.todo todo:1 title: "Buy milk")"#,
        ]
    );
    assert_eq!(
        report(&mut notebook, "(select (todo ?t pinned: ?p ...))").await?,
        vec!["(xyz.note note:1 pinned: true)"]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// What a name is kept as: not a name and an entity only, but a name,
/// what is named, and the parameters it is applied with. A definition is
/// kept under the entity its signature names, with `last`, so two
/// definitions of other parameters stand side by side under one name and
/// a later one of the same parameters replaces. Each definition holds
/// its own names for the fields, whatever attributes they are of.
#[dialog_common::test]
async fn it_keeps_definitions_on_a_branch_under_their_signatures() -> Result<()> {
    let notebook = Notebook::open().await?;
    let definitions = [
        "(concept (todo ?t title: ?x) (xyz.todo/text ?t ?x as: :text cardinality: :one))",
        "(concept (todo ?t name: ?x) (xyz.todo/text ?t ?x as: :text cardinality: :one))",
        // The first, corrected: the same signature.
        "(concept (todo ?t title: ?x) (xyz.todo/title ?t ?x as: :text cardinality: :one))",
    ];
    let name: AttributeDescriptor =
        serde_json::from_value(json!({ "the": "syntax.name/is", "as": "text:" }))?;
    let definition: AttributeDescriptor =
        serde_json::from_value(json!({ "the": "syntax.name/definition", "as": "record:" }))?;

    for text in definitions {
        let syntax = Syntax::try_from(&read(text)?[0])?;
        let Syntax::Application(_, operand) = &syntax else {
            panic!("an application");
        };
        let signature = Signature::of(&operand.items[0], "concept").expect("a signature");
        notebook
            .branch
            .transaction()
            .assert(ConceptStatement {
                this: signature.entity()?,
                with: vec![
                    name.resolve(Value::String(signature.name.clone()))?,
                    definition.resolve(Value::Record(syntax.encode()?))?,
                ],
            })
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;
    }
    notebook.branch.refresh(&notebook.operator).await?;

    // Everything named `todo`, by the name alone.
    let select: ConceptQuery = serde_json::from_value(json!({
        "assert": { "with": {
            "is": { "the": "syntax.name/is", "as": "text:" },
            "definition": { "the": "syntax.name/definition", "as": "record:" }
        } },
        "where": {
            "this": { "?": { "name": "this" } },
            "is": "todo",
            "definition": { "?": { "name": "definition" } }
        }
    }))?;
    let found: Vec<ConceptConclusion> = notebook
        .branch
        .query()
        .select(select)
        .perform(&notebook.operator)
        .try_vec()
        .await?;
    let mut kept = Vec::new();
    for conclusion in &found {
        let Value::Record(bytes) = conclusion
            .source()
            .lookup(&Term::<Any>::var("definition"))?
            .content()?
        else {
            panic!("a record");
        };
        kept.push(Syntax::decode(&bytes)?.to_string());
    }
    kept.sort();
    assert_eq!(
        kept,
        vec![
            "(concept (todo ?t name: ?x) (xyz.todo/text ?t ?x as: :text cardinality: :one))",
            "(concept (todo ?t title: ?x) (xyz.todo/title ?t ?x as: :text cardinality: :one))",
        ]
    );
    Ok(())
}

/// A struct is a value like 5: written as a field's value it is kept,
/// and comes back as the struct it was. With a variable in it, it is a
/// pattern: a query takes the kept struct apart by it. Read, a struct is
/// open: a record that holds more than it says still matches, and one
/// that lacks what it says does not.
#[dialog_common::test]
async fn it_keeps_a_struct_and_takes_it_apart_by_a_pattern() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:note/about any) :xyz.note/about)
               (claim (:person/name text) :xyz.person/name)
               (assert (note:1 :note/about {:author "Ada" :tags ["math" "engines"] :pinned true}))
               (assert (note:2 :note/about {:author "Grace"}))"#,
        )
        .await?;

    // Whole, under a variable.
    assert_eq!(
        report(&mut notebook, "(select (?n :note/about ?about))").await?,
        vec![
            r#"(note:1 :note/about {:author "Ada" :pinned true :tags ["math" "engines"]})"#,
            r#"(note:2 :note/about {:author "Grace"})"#,
        ]
    );
    // Taken apart. A struct that is read is open: it is any record that
    // holds what it says, so both notes have an author, and the row
    // says the whole record that was there.
    let both = vec![
        r#"(note:1 :note/about {:author "Ada" :pinned true :tags ["math" "engines"]})"#,
        r#"(note:2 :note/about {:author "Grace"})"#,
    ];
    assert_eq!(
        report(&mut notebook, "(select (?n :note/about {:author ?who}))").await?,
        both
    );
    // A trailing `...` says the same, and so does a struct with no
    // variable in it: read, it is not the value but what a record holds.
    assert_eq!(
        report(
            &mut notebook,
            "(select (?n :note/about {:author ?who ...}))"
        )
        .await?,
        both
    );
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/about {:author "Ada"}))"#
        )
        .await?,
        both[..1]
    );
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/about {:author ?who :tags [?first ?second] :pinned true}))"#
        )
        .await?,
        vec![r#"(note:1 :note/about {:author "Ada" :pinned true :tags ["math" "engines"]})"#]
    );
    // With a rest it is a map of at least its entries, and the rest is
    // the others, as a struct: both notes have an author.
    assert_eq!(
        report(
            &mut notebook,
            "(select (?n :note/about {:author ?who ... ?others}))"
        )
        .await?,
        vec![
            r#"(note:1 :note/about {:author "Ada" :pinned true :tags ["math" "engines"]})"#,
            r#"(note:2 :note/about {:author "Grace"})"#,
        ]
    );
    // A blank takes what is there and binds nothing; the row still says
    // what was there.
    assert_eq!(
        report(
            &mut notebook,
            "(select (?n :note/about {:author _ :tags [?first _] :pinned _}))"
        )
        .await?,
        vec![r#"(note:1 :note/about {:author "Ada" :pinned true :tags ["math" "engines"]})"#]
    );
    // A struct of constants is read in whatever order it is written
    // in.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/about {:pinned true :tags ["math" "engines"] :author "Ada"}))"#
        )
        .await?
        .len(),
        1
    );

    // A query of several premises is a rule laid over the branch for
    // the query alone, struct and all: nothing of it is stored.
    notebook
        .submit(r#"(assert (person:ada :person/name "Ada"))"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?p :person/name ?who)
               (?n :note/about {:author ?who :tags _ :pinned _})
               (?p :person/name ?who))",
        )
        .await?,
        vec![r#"(person:ada :person/name "Ada")"#]
    );

    // A concept that holds a struct is kept on the branch like any
    // other rule (format 4 of a stored rule writes a pattern), and the
    // branch derives from it.
    notebook
        .submit("(concept (?n :note/by* {:author ?who}) (?n :note/about {:author ?who}))")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?n :note/by* {:author ?who}))").await?,
        vec![
            r#"(note:1 :note/by* {:author "Ada"})"#,
            r#"(note:2 :note/by* {:author "Grace"})"#,
        ]
    );
    // A query of several premises reads through the kept rule.
    notebook
        .submit(r#"(assert (person:grace :person/name "Grace"))"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?p :person/name ?who)
               (?n :note/by* {:author ?who}) (?p :person/name ?who))",
        )
        .await?,
        vec![
            r#"(person:ada :person/name "Ada")"#,
            r#"(person:grace :person/name "Grace")"#,
        ]
    );

    // A rule that writes runs when a transaction commits, so it has to
    // be on the branch. One that holds a struct is: installed, it
    // writes what the struct takes out of the notes there are, and then
    // out of a note written after it.
    notebook
        .submit(
            "(claim (:signed/by text) :xyz.signed/by)
             (assert (?n :signed/by ?who)
               (?n :note/about {:author ?who}))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?n :signed/by ?who))").await?,
        vec![
            r#"(note:1 :signed/by "Ada")"#,
            r#"(note:2 :signed/by "Grace")"#,
        ]
    );
    notebook
        .submit(r#"(assert (note:3 :note/about {:author "Hedy" :pinned false}))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?n :signed/by ?who))").await?,
        vec![
            r#"(note:1 :signed/by "Ada")"#,
            r#"(note:2 :signed/by "Grace")"#,
            r#"(note:3 :signed/by "Hedy")"#,
        ]
    );
    Ok(())
}

/// What a name with two referents can be read as today. Written to an
/// unstarred relation, a referent written after another replaces it,
/// and two written in one round, which is what two replicas writing
/// apart come to, both stand. Read claim by claim, the first is one row
/// and the second is two. So a name that was re-pointed and a name two
/// definitions claim at once are told apart by what is already stored.
#[dialog_common::test]
async fn it_tells_a_name_that_was_repointed_from_one_claimed_twice() -> Result<()> {
    let rules = "(claim (:name/referent entity) :xyz.name/referent)
                 (command (:name/first! {:name entity}) :xyz.name.first/name)
                 (command (:name/second! {:name entity}) :xyz.name.second/name)
                 (assert (?n :name/referent concept:a)
                   (_ :name/first! {:name ?n}))
                 (assert (?n :name/referent concept:b)
                   (_ :name/second! {:name ?n}))";
    let first = "(:name/first! {:name name:todo})";
    let second = "(:name/second! {:name name:todo})";
    let every = "(select (_ claim/many {:the :xyz.name/referent :of ?n :is ?r}))";

    let mut repointed = Notebook::open().await?;
    repointed.submit(rules).await?;
    repointed.submit(first).await?;
    repointed.submit(second).await?;
    assert_eq!(
        report(&mut repointed, every).await?,
        vec!["(xyz.name name:todo referent: concept:b)"]
    );

    let mut twice = Notebook::open().await?;
    twice.submit(rules).await?;
    twice.submit(&format!("{first}\n{second}")).await?;
    assert_eq!(
        report(&mut twice, every).await?,
        vec![
            "(xyz.name name:todo referent: concept:a)",
            "(xyz.name name:todo referent: concept:b)",
        ]
    );
    assert_eq!(
        report(&mut twice, "(select (?n :name/referent ?r))")
            .await?
            .len(),
        1
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// One call, two ways to write it: the primary with no parameter name, and under
/// `of:`. A concept and a relation read the same through each, and a
/// write lands the same. A struct in the primary's place is the primary,
/// a value, and not the named parts written another way.
#[dialog_common::test]
async fn it_reads_a_call_the_same_however_its_primary_is_written() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(LEGACY_TODO).await?;
    notebook
        .submit(
            r#"(assert (todo/add todo: todo:1 list: list:home text: "Buy milk"))
               (assert (xyz.note text: "by label" of: note:1))
               (assert (xyz.note note:2 text: "by position"))"#,
        )
        .await?;

    let milk = vec![r#"(xyz.todo todo:1 text: "Buy milk")"#];
    for query in [
        "(select (todo ?t text: ?x ...))",
        "(select (todo text: ?x of: ?t ...))",
    ] {
        assert_eq!(report(&mut notebook, query).await?, milk, "{query}");
    }
    assert_eq!(
        report(&mut notebook, "(select (xyz.note of: ?n text: ?x))").await?,
        vec![
            r#"(xyz.note note:1 text: "by label")"#,
            r#"(xyz.note note:2 text: "by position")"#,
        ]
    );

    let record = notebook
        .submit(r#"(assert (xyz.note {:of note:3 :text (:text "by record")}))"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(matches!(record, Err(Ok(Error::Refused(_)))), "{record:?}");

    // Beside a part with no parameter name, `of:` would be the primary twice.
    let twice = notebook
        .submit("(select (xyz.note ?n of: ?m))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(matches!(twice, Err(Ok(Error::Refused(_)))));
    Ok(())
}

/// A form is held by a branch today: as a `record:` value, under the
/// entity its reference names. What comes back reads as the form that
/// went in, and names the same entity.
#[dialog_common::test]
async fn it_keeps_a_form_on_a_branch_under_the_entity_that_names_it() -> Result<()> {
    let notebook = Notebook::open().await?;
    let form = read(TODO)?.remove(0);
    let syntax = Syntax::try_from(&form)?;
    let entity = syntax.entity()?;

    let is: AttributeDescriptor =
        serde_json::from_value(json!({ "the": "syntax.form/is", "as": "record:" }))?;
    notebook
        .branch
        .transaction()
        .assert(ConceptStatement {
            this: entity.clone(),
            with: vec![is.resolve(Value::Record(syntax.encode()?))?],
        })
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;

    let select: ConceptQuery = serde_json::from_value(json!({
        "assert": { "with": { "is": { "the": "syntax.form/is", "as": "record:" } } },
        "where": { "this": { "entity:": entity.to_string() }, "is": { "?": { "name": "is" } } }
    }))?;
    let found: Vec<ConceptConclusion> = notebook
        .branch
        .query()
        .select(select)
        .perform(&notebook.operator)
        .try_vec()
        .await?;
    assert_eq!(found.len(), 1);
    let Value::Record(bytes) = found[0]
        .source()
        .lookup(&Term::<Any>::var("is"))?
        .content()?
    else {
        panic!("a record");
    };
    let kept = Syntax::decode(&bytes)?;
    assert_eq!(kept, syntax);
    assert_eq!(kept.entity()?, entity);
    assert_eq!(read(&kept.to_string())?[0].reference()?, form.reference()?);
    Ok(())
}

/// A kept form is a composite value, so a query takes it apart by a
/// pattern like any struct: the forms that apply a name are found by
/// the shape of an application, with no code that knows what a form is.
#[dialog_common::test]
async fn it_finds_a_kept_form_by_a_pattern_over_its_tree() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let is: AttributeDescriptor =
        serde_json::from_value(json!({ "the": "syntax.form/is", "as": "composite:map" }))?;
    let mut entities = Vec::new();
    for text in [
        "(todo ?t)",
        "(todo ?t state: :open)",
        "(done ?t)",
        "[todo ?t]",
    ] {
        let syntax = Syntax::try_from(&read(text)?[0])?;
        entities.push(syntax.entity()?.to_string());
        notebook
            .branch
            .transaction()
            .assert(ConceptStatement {
                this: syntax.entity()?,
                with: vec![is.resolve(syntax.value()?)?],
            })
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;
    }
    notebook.branch.refresh(&notebook.operator).await?;

    // Every application of `todo`, whatever it is applied to. A
    // reference holds its name as a symbol of no domain, written
    // `/todo`. The tuple that starts with `todo` applies nothing.
    let mut applies = report(
        &mut notebook,
        "(claim (:form/is any) :syntax.form/is)
         (select (?f :form/is {:type :application
                                     :operator {:type :reference :name /todo}
                                     :operand _}))",
    )
    .await?;
    applies.sort();
    let mut expected = vec![
        format!(
            "({} :form/is {{:operand {{:items [{{:name \"t\" :type :variable}}] :terms {{}} :type :parameters}} :operator {{:name /todo :type :reference}} :type :application}})",
            entities[0]
        ),
        format!(
            "({} :form/is {{:operand {{:items [{{:name \"t\" :type :variable}}] :terms {{:state {{:type :constant :value :open}}}} :type :parameters}} :operator {{:name /todo :type :reference}} :type :application}})",
            entities[1]
        ),
    ];
    expected.sort();
    assert_eq!(applies, expected);

    // Taken further apart: the applications, by the shape of their
    // parameters, whatever name they apply. A struct that is read is
    // open, so `terms: {}` is any terms at all and not "no named
    // part": a read has no way to say a record holds nothing more.
    let bare = report(
        &mut notebook,
        "(claim (:form/is any) :syntax.form/is)
         (select (?f :form/is {:type :application
                                     :operator {:type :reference :name ?name}
                                     :operand {:type :parameters :items ?items :terms {}}}))",
    )
    .await?;
    assert_eq!(bare.len(), 3, "{bare:?}");
    for applied in [0, 1, 2] {
        assert!(bare.iter().any(|row| row.contains(&entities[applied])));
    }

    // A tuple is no application, so it has no such shape, and it has
    // one of its own.
    let tuples = report(
        &mut notebook,
        "(claim (:form/is any) :syntax.form/is)
         (select (?f :form/is {:type :tuple :items ?items}))",
    )
    .await?;
    assert_eq!(tuples.len(), 1, "{tuples:?}");
    assert!(tuples[0].contains(&entities[3]));

    // With a rest, a pattern says only what it asks about: every kept
    // form that applies a name, whatever else its nodes hold.
    let named = report(
        &mut notebook,
        "(claim (:form/is any) :syntax.form/is)
         (select (?f :form/is {:operator {:name ?name ... ?reference} ... ?node}))",
    )
    .await?;
    assert_eq!(named.len(), 3, "{named:?}");

    // The parts of a node are a list, which `[ ]` takes apart: the kept
    // tuple of two parts.
    let pairs = report(
        &mut notebook,
        "(claim (:form/is any) :syntax.form/is)
         (select (?f :form/is {:type :tuple :items [_ _]}))",
    )
    .await?;
    assert_eq!(pairs.len(), 1, "{pairs:?}");
    assert!(pairs[0].contains(&entities[3]));
    // And by a run: every application whose first part is a variable.
    let first = report(
        &mut notebook,
        "(claim (:form/is any) :syntax.form/is)
         (select (?f :form/is {:operand {:items [{:type :variable :name ?variable} ... ?more]
                                               ... ?parameters}
                                     ... ?node}))",
    )
    .await?;
    assert_eq!(first.len(), 3, "{first:?}");
    Ok(())
}

/// A list is `[1 2 3]` where a value stands, the only spelling of one,
/// the one list the data model has, and a pattern of it takes a kept one
/// apart. `... ?run` after its items is the ones after them, and `...`
/// alone takes them and binds nothing. A list comes back written `[ ]`.
#[dialog_common::test]
async fn it_keeps_a_list_and_takes_it_apart_by_its_first_items() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:note/tags any) :xyz.note/tags)
               (claim (:note/about any) :xyz.note/about)
               (assert (note:1 :note/tags ["math" "engines" "looms"]))
               (assert (note:2 :note/tags ["math"]))
               (assert (note:3 :note/tags ["math" "engines"]))
               (assert (note:4 :note/about {:tags ["math" {:by "Ada"}]}))"#,
        )
        .await?;
    let one = r#"(note:1 :note/tags ["math" "engines" "looms"])"#;
    let two = r#"(note:2 :note/tags ["math"])"#;
    let three = r#"(note:3 :note/tags ["math" "engines"])"#;
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };

    // Whole, under a variable.
    assert_eq!(
        sorted(report(&mut notebook, "(select (?n :note/tags ?tags))").await?),
        vec![one, two, three]
    );
    // A list pattern with no run is the list of exactly its items.
    assert_eq!(
        report(&mut notebook, "(select (?n :note/tags [?only]))").await?,
        vec![two]
    );
    assert_eq!(
        report(&mut notebook, "(select (?n :note/tags [?a ?b]))").await?,
        vec![three]
    );
    assert_eq!(
        report(&mut notebook, "(select (?n :note/tags [?a ?b ?c]))").await?,
        vec![one]
    );
    // With a run it is a list that starts with them. A run may take
    // nothing.
    assert_eq!(
        sorted(
            report(
                &mut notebook,
                "(select (?n :note/tags [?first ?second ... ?more]))"
            )
            .await?
        ),
        vec![one, three]
    );
    assert_eq!(
        sorted(report(&mut notebook, r#"(select (?n :note/tags ["math" ...]))"#).await?),
        vec![one, two, three]
    );
    // A list with no variable in it is the value, and what a row prints
    // reads back as it.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/tags ["math" "engines" "looms"]))"#
        )
        .await?,
        vec![one]
    );
    // Inside a struct, and a struct inside it.
    assert_eq!(
        report(
            &mut notebook,
            "(select (?n :note/about {:tags [_ {:by ?who}]}))"
        )
        .await?,
        vec![r#"(note:4 :note/about {:tags ["math" {:by "Ada"}]})"#]
    );
    // A list may start with anything, a label too.
    notebook
        .submit("(assert (note:5 :note/tags [:open :done]))")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?n :note/tags [:open ...]))").await?,
        vec!["(note:5 :note/tags [:open :done])"]
    );
    // A `( )` where a value stands, not quoted, is refused, with what to
    // write.
    let bare = notebook
        .submit(r#"(select (?n :note/tags ("math" "engines")))"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&bare, Err(Ok(Error::Refused(why))) if why.contains("[1 2 3]")),
        "{bare:?}"
    );
    Ok(())
}

/// A quoted form where a value stands is the form as data (maintainer,
/// 2026-11-26; `design/macros/design-quote.md`), equal by content. A
/// variable in it is a literal: `'(todo ?t)` is not `'(todo ?u)`, and a
/// pattern does not bind it. It is no list: `'(1 2 3)` is the form
/// applying `1` to `2 3`, not the list `[1 2 3]`, and neither matches
/// the other. A quote holds one form.
#[dialog_common::test]
async fn it_reads_a_quoted_form_as_the_form_as_data() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:note/form any) :xyz.note/form)
               (assert (note:1 :note/form '(todo ?t title: "x")))
               (assert (note:2 :note/form '(1 2 3)))
               (assert (note:3 :note/form [1 2 3]))"#,
        )
        .await?;
    // Equal by content where a value stands, and the variable in it is
    // literal: another name is another form.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/form '(todo ?t title: "x")))"#
        )
        .await?
        .len(),
        1
    );
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/form '(todo ?u title: "x")))"#
        )
        .await?,
        Vec::<String>::new()
    );
    // A form is no list, and a list is no form.
    let numbers = |rows: Vec<String>| -> Vec<bool> {
        rows.iter().map(|row| row.starts_with("(note:2 ")).collect()
    };
    assert_eq!(
        numbers(report(&mut notebook, "(select (?n :note/form '(1 2 3)))").await?),
        vec![true]
    );
    assert_eq!(
        report(&mut notebook, "(select (?n :note/form [1 2 3]))").await?,
        vec!["(note:3 :note/form [1 2 3])"]
    );
    // A quote of two forms is refused.
    let two = notebook
        .submit("(select (?n :note/form (quote (a) (b))))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&two, Err(Ok(Error::Refused(why))) if why.contains("one form")),
        "{two:?}"
    );
    Ok(())
}

/// The tree `syntax/read` gives of a form's text is the quoted form
/// kept, so a select joining the two answers it. `syntax/read` with
/// labels has no agreed spelling yet (L16): this test is left as
/// written until it has one.
#[dialog_common::test]
async fn it_reads_the_tree_syntax_read_gives_as_the_quoted_form() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    dialog_notation::supplied::supply(
        &notebook.operator,
        &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
    );
    notebook
        .submit(
            r#"(assert (xyz.note note:1 form: '(todo ?t title: "x")))
               (assert (xyz.note note:2 form: '(1 2 3)))
               (assert (xyz.note note:3 form: [1 2 3]))"#,
        )
        .await?;
    // The reader's tree of the same text is the form kept.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (xyz.same ?n at: ?a)
                 (xyz.note ?n form: ?f)
                 (syntax/read text: "(todo ?t title: \"x\")" tree: ?f at: ?a))"#
        )
        .await?,
        vec!["(xyz.same note:1 at: 0)"]
    );
    Ok(())
}

/// What a form as a record rests on: a symbol with no domain is a value
/// today, a variable or an operator spelled as one included, and it is
/// not an attribute a claim can be made under.
#[dialog_common::test]
async fn it_holds_a_symbol_with_no_domain_as_a_value_and_not_as_an_attribute() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(claim (:form/head any) :xyz.form/head)
             (claim (:form/op any) :xyz.form/op)
             (claim (:form/var any) :xyz.form/var)
             (assert (form:1 :form/head /todo :form/op /+ :form/var /?x))",
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(concept (?f :form/read {:head ?h :var ?v :op ?o})
               (?f :form/head ?h :form/var ?v :form/op ?o))
             (select (?f :form/read {:head ?h :var ?v :op ?o}))"
        )
        .await?,
        vec!["(form:1 :form/read {:head /todo :op /+ :var /?x})"]
    );

    let claim = notebook
        .submit(r#"(claim (:form/text text) /text)"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(matches!(claim, Err(Ok(Error::Refused(_)))));
    Ok(())
}

/// What is not allowed is refused, and what Dialog-DB cannot yet run is
/// said, not approximated.
#[dialog_common::test]
async fn it_refuses_and_says_what_is_not_supported() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(TODO).await?;
    let why = |result: Result<(Vec<String>, Vec<dialog_notation::Diagnostic>)>| {
        result.map_err(|error| error.downcast::<Error>())
    };

    // A variable in `unless` is one a premise binds.
    let unbound = notebook
        .submit(
            "(select (?t :todo/text ?x)
               (?t :todo/text ?x)
               (unless (?t :todo/list ?l)))",
        )
        .await;
    assert!(matches!(why(unbound), Err(Ok(Error::Refused(_)))));

    // What retracting a command means is not decided, and nothing of
    // the document that says it is written.
    let retracted = notebook
        .submit(
            r#"(assert (todo:9 :todo/text "kept"))
               (retract (_ :todo/add! {:todo todo:1 :list list:home :text "Buy milk"}))"#,
        )
        .await;
    assert!(
        matches!(why(retracted), Err(Ok(Error::Unsupported(said))) if said.contains("retracts a command"))
    );
    assert!(
        report(&mut notebook, "(select (todo:9 :todo/text ?x))")
            .await?
            .is_empty()
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// What the older pipeline refuses of a write through a concept that
/// leaves a field out, and of a formula inside `unless`.
#[dialog_common::test]
async fn it_refuses_a_partial_write_and_a_formula_in_unless_in_the_older_spelling() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(LEGACY_TODO).await?;
    let why = |result: Result<(Vec<String>, Vec<dialog_notation::Diagnostic>)>| {
        result.map_err(|error| error.downcast::<Error>())
    };

    // A write through a concept says every field.
    let partial = notebook
        .submit("(rule (assert (todo ?t state: :done)) (todo/complete todo: ?t))")
        .await;
    assert!(matches!(why(partial), Err(Ok(Error::Refused(_)))));

    // A formula inside `unless` has nowhere to go.
    let formula = notebook
        .submit(
            "(select (xyz.counter ?c count: ?n)
               (xyz.counter ?c count: ?n)
               (unless (xyz.counter ?c count: (+ ?n : 1))))",
        )
        .await;
    assert!(matches!(why(formula), Err(Ok(Error::Unsupported(_)))));
    Ok(())
}

/// The table's rules, run on a branch, do what table.yaml's rules do: an
/// edit replaces a cell's content, a clear retracts the content so the
/// cell is no `:table/cell` while its address stays, a create makes the
/// cell, sheet or column at the command's own entity, and a rename or a
/// resize upserts the one field. What is run is `table.clj`, its views
/// left out (they are `table-views.clj`'s), with the facts it starts
/// from: the rules, and nothing of a view, are written.
#[dialog_common::test]
async fn it_runs_the_table_on_a_branch() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(include_str!("fixtures/table.clj")).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let cells = "(select (?c :table/cell {:sheet id:table/book/sheet1 :at ?at :content ?x}))";
    assert_eq!(report(&mut notebook, cells).await?.len(), 14);

    notebook
        .submit(r#"(:table/edit-cell! {:cell id:table/book/s1!B2 :content "5"})"#)
        .await?;
    notebook
        .submit("(:table/clear-cell! {:cell id:table/book/s1!C4})")
        .await?;
    notebook
        .submit(
            r#"(:table/create-cell! {:sheet id:table/book/sheet1 :at "E1" :content "Note" :time 1})"#,
        )
        .await?;
    let after = report(&mut notebook, cells).await?;
    assert_eq!(after.len(), 14, "{after:#?}");
    assert!(after.contains(
        &r#"(id:table/book/s1!B2 :table/cell {:at "B2" :content "5" :sheet id:table/book/sheet1})"#
            .to_string()
    ));
    assert!(!after.iter().any(|row| row.contains("s1!C4")), "{after:#?}");
    assert!(
        after
            .iter()
            .any(|row| row.contains(r#"{:at "E1" :content "Note""#)
                && row.contains(" :table/cell {")
                && !row.starts_with("(id:table/book/")),
        "{after:#?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (id:table/book/s1!C4 :cell/at ?at))").await?,
        vec![r#"(id:table/book/s1!C4 :cell/at "C4")"#]
    );

    notebook
        .submit(
            r#"(:table/create-sheet! {:table id:table/book :name "Sheet2" :order "n" :time 2})"#,
        )
        .await?;
    let made = report(
        &mut notebook,
        r#"(select (?s :table/sheet {:table id:table/book :name "Sheet2" :order "n"}))"#,
    )
    .await?;
    let entity = |row: &str| {
        row.trim_start_matches('(')
            .split_whitespace()
            .next()
            .map(str::to_string)
    };
    let sheet = entity(&made[0]).expect("a sheet");
    notebook
        .submit(&format!(
            r#"(:table/rename-sheet! {{:sheet {sheet} :name "Costs"}})"#
        ))
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (?s :table/sheet {:table id:table/book :name ?name :order ?order}))"
        )
        .await?,
        vec![
            format!(r#"({sheet} :table/sheet {{:name "Costs" :order "n" :table id:table/book}})"#),
            r#"(id:table/book/sheet1 :table/sheet {:name "Sheet1" :order "m" :table id:table/book})"#
                .to_string(),
        ]
    );

    notebook
        .submit(
            r#"(:table/create-column! {:sheet id:table/book/sheet1 :at "B" :width "80" :time 3})"#,
        )
        .await?;
    let columns = "(select (?k :table/column {:sheet id:table/book/sheet1 :at ?at :width ?w}))";
    let column = entity(&report(&mut notebook, columns).await?[0]).expect("a column");
    notebook
        .submit(&format!(
            r#"(:table/resize-column! {{:column {column} :width "120"}})"#
        ))
        .await?;
    assert_eq!(
        report(&mut notebook, columns).await?,
        vec![format!(
            r#"({column} :table/column {{:at "B" :sheet id:table/book/sheet1 :width "120"}})"#
        )]
    );
    Ok(())
}

/// The entity `entity/from` makes in a rule of a number a read gives is
/// the one it makes of the same number written. A written `1` is a
/// natural, stored and read as one; and a `1` another writer stores as a
/// signed integer names the same entity too, since `entity/derive`
/// derives from the value's reference, which is one for the two `1`s.
#[dialog_common::test]
async fn it_names_one_entity_of_a_number_read_and_written() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:todo/list entity) :xyz.todo/list)
               (claim (:todo/n integer) :xyz.todo/n)
               (concept (?t :todo/item {:list ?l :n ?n})
                 (?t :todo/list ?l)
                 (?t :todo/n ?n))
               (command (:todo/add! {:list entity :n integer}) :xyz.todo/add)
               (assert (?t :todo/list ?l :todo/n ?n)
                 (_ :todo/add! {:list ?l :n ?n})
                 ({:list ?l :n ?n} entity/from ?t))"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    notebook
        .submit(r#"(:todo/add! {:list list:home :n 1})"#)
        .await?;
    let made = report(&mut notebook, "(select (?t :todo/item {:n ?n}))").await?;
    assert_eq!(made.len(), 1, "{made:?}");
    let named = report(
        &mut notebook,
        "(select (?t :todo/n ?n) ({:list list:home :n 1} entity/from ?t))",
    )
    .await?;
    let entity = |row: &str| {
        row.trim_start_matches('(')
            .split_whitespace()
            .next()
            .map(str::to_string)
    };
    assert_eq!(named.len(), 1, "{made:?} {named:?}");
    assert_eq!(entity(&named[0]), entity(&made[0]), "{made:?} {named:?}");

    use dialog_query::formula::entity::derive;
    let domain = dialog_corpus::Value::String("xyz.todo".into());
    assert_eq!(
        derive(&domain, &dialog_corpus::Value::UnsignedInt(1)),
        derive(&domain, &dialog_corpus::Value::SignedInt(1)),
        "a natural 1 and a signed 1 derive one entity"
    );
    Ok(())
}

/// A formula in a concept's head over two reads is the formula of each
/// row's own values: four pairs, each with its one total. Its columns
/// were reported as fields of the entity each, and read back crossed:
/// eight rows, each pair with both totals (tonk's tour, T1).
#[dialog_common::test]
async fn it_reports_a_formula_in_the_head_of_each_rows_own_values() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:todo/hours natural) :tour.todo/hours)
               (assert (todo:milk :todo/hours 1))
               (assert (todo:mum :todo/hours 1))
               (assert (todo:deck :todo/hours 3))
               (assert (todo:seeds :todo/hours 2))"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let rows = report(
        &mut notebook,
        "(concept (?a :tour/morning* {:with ?b :total ?t})
           (?a :todo/hours ?p)
           (?b :todo/hours ?q)
           (?p < ?q)
           ({:of ?p :with ?q} math/sum ?t)
           (?t <= 4))
         (select (?a :tour/morning* {:with ?b :total ?t}))",
    )
    .await?;
    assert_eq!(
        rows,
        [
            "(todo:milk :tour/morning* {:total 3 :with todo:seeds})",
            "(todo:milk :tour/morning* {:total 4 :with todo:deck})",
            "(todo:mum :tour/morning* {:total 3 :with todo:seeds})",
            "(todo:mum :tour/morning* {:total 4 :with todo:deck})",
        ]
    );
    Ok(())
}

/// What the notebook's commands write, on a branch: an edit writes the
/// block's source, a move leaves the block under its new key alone, a
/// placement too, a removal takes the block's entries and its own
/// facts, and an insert at the tail makes a block with the source, kept
/// in the notebook's sequence.
#[dialog_common::test]
async fn it_runs_the_notebooks_commands() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!(
            "{}\n{}",
            include_str!("fixtures/core.clj"),
            include_str!("fixtures/notebook.clj")
        ))
        .await?;
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic.refusal.is_none()),
        "{diagnostics:?}"
    );
    let scratch = "id:notebook/scratch";
    let keys = |block: &str| format!("(select ({scratch} :notebook/at* {{?k {block}}}))");

    notebook
        .submit(&format!(
            r#"(:block/edit! {{:subject {scratch}/2 :source "edited" :notebook {scratch}}})"#
        ))
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            &format!("(select ({scratch}/2 :notebook/block {{:notebook ?n :source ?s}}))")
        )
        .await?,
        [format!(
            r#"({scratch}/2 :notebook/block {{:notebook {scratch} :source "edited"}})"#
        )]
    );

    notebook
        .submit(&format!(
            r#"(:block/move! {{:subject {scratch}/3 :notebook {scratch} :from "N9" :key "N7"}})"#
        ))
        .await?;
    let moved = report(&mut notebook, &keys(&format!("{scratch}/3"))).await?;
    assert_eq!(moved.len(), 1, "{moved:?}");
    assert!(moved[0].contains(r#"{"N7" "#), "{moved:?}");

    notebook
        .submit(&format!(
            r#"(:block/place! {{:subject {scratch}/3 :notebook {scratch} :key "N8"}})"#
        ))
        .await?;
    let placed = report(&mut notebook, &keys(&format!("{scratch}/3"))).await?;
    assert_eq!(placed.len(), 1, "{placed:?}");
    assert!(placed[0].contains(r#"{"N8" "#), "{placed:?}");

    notebook
        .submit(&format!(
            r#"(:block/remove! {{:subject {scratch}/2 :notebook {scratch} :key "N5"}})"#
        ))
        .await?;
    assert!(
        report(&mut notebook, &keys(&format!("{scratch}/2")))
            .await?
            .is_empty()
    );
    assert!(
        report(
            &mut notebook,
            &format!("(select ({scratch}/2 :notebook/block {{:notebook ?n :source ?s}}))")
        )
        .await?
        .is_empty()
    );

    notebook
        .submit(&format!(
            r#"(:block/insert! {{:notebook {scratch} :source "tail" :next case:none :prev {scratch}/3}})"#
        ))
        .await?;
    let made = report(
        &mut notebook,
        &format!(r#"(select (?b :notebook/block {{:notebook {scratch} :source "tail"}}))"#),
    )
    .await?;
    assert_eq!(made.len(), 1, "{made:?}");
    let block = made[0]
        .trim_start_matches('(')
        .split_whitespace()
        .next()
        .ok_or_else(|| anyhow::anyhow!("a block"))?
        .to_string();
    assert_eq!(
        report(&mut notebook, &keys(&block)).await?.len(),
        1,
        "the inserted block is in the sequence"
    );
    Ok(())
}

/// The notebook rules written as tonk's YAML writes them, each leaving
/// out what the rule's other premises already say, as they were written
/// before: `(old, new)`, each found in the fixture, once for each rule
/// that writes it.
const NOTEBOOK_REWRITES: [(&str, &str); 3] = [
    // The insert's `next` is the chain's, which is deduced from it.
    (
        "(?b :block/next* ?x)\n  (?b :block/insert! {:notebook ?n :source ?s :next ?x :prev ?p})\n",
        "(?b :block/next* ?x)\n  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})\n",
    ),
    // At the tail, as the chain's premise says.
    (
        "(?b :block/next* case:none)\n  (?b :block/insert! {:notebook ?n :source ?s :next case:none :prev ?p})",
        "(?b :block/next* case:none)\n  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})",
    ),
    // The fields the premise binds, retracted by value rather than each
    // field's every claim: both are of one value a block.
    (
        "(retract (?b :block/notebook _ :block/source _)",
        "(retract (?b :block/notebook ?n :block/source ?s)",
    ),
];

/// Every entry of the scratch notebook and every block's own facts, after
/// each of the notebook's commands: an insert at the tail, an insert
/// between two blocks, a removal.
async fn notebook_after_commands(fixture: &str) -> Result<Vec<Vec<String>>> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!("{}\n{fixture}", include_str!("fixtures/core.clj")))
        .await?;
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic.refusal.is_none()),
        "{diagnostics:?}"
    );
    let scratch = "id:notebook/scratch";
    let mut seen = Vec::new();
    for command in [
        format!(
            r#"(:block/insert! {{:notebook {scratch} :source "tail" :next case:none :prev {scratch}/3}})"#
        ),
        format!(
            r#"(:block/insert! {{:notebook {scratch} :source "middle" :next {scratch}/3 :prev {scratch}/2}})"#
        ),
        format!(r#"(:block/remove! {{:subject {scratch}/2 :notebook {scratch} :key "N5"}})"#),
    ] {
        notebook.submit(&command).await?;
        let mut rows = report(
            &mut notebook,
            &format!("(select ({scratch} :notebook/at* {{?k ?b}}))"),
        )
        .await?;
        rows.extend(
            report(
                &mut notebook,
                &format!("(select (?b :notebook/block {{:notebook {scratch} :source ?s}}))"),
            )
            .await?,
        );
        rows.sort();
        seen.push(rows);
    }
    Ok(seen)
}

/// The notebook's rules written as tonk's YAML writes them answer what
/// they answered as they were written before: the same entries and block
/// facts after every command, so the rewrite changes the rules'
/// identities and nothing they conclude. The commands do something: the
/// tail and the middle insert each add a block, and the removal takes
/// one away.
#[dialog_common::test]
async fn it_runs_the_notebook_alike_with_what_the_premises_say_left_out() -> Result<()> {
    let fixture = include_str!("fixtures/notebook.clj");
    let mut before = fixture.to_string();
    for (old, new) in NOTEBOOK_REWRITES {
        assert!(
            fixture.matches(new).count() >= 1,
            "the fixture writes {new:?}"
        );
        assert_eq!(fixture.matches(old).count(), 0, "{old:?} is rewritten");
        before = before.replace(new, old);
    }
    let now = notebook_after_commands(fixture).await?;
    assert_eq!(notebook_after_commands(&before).await?, now);
    let counts: Vec<usize> = now.iter().map(Vec::len).collect();
    assert!(
        counts[0] > 0 && counts[1] > counts[0] && counts[2] < counts[1],
        "the commands moved the notebook: {now:#?}"
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A derived attribute concludes the fields its parameter names name (gaps row
/// 48, the maintainer's word, 2026-11-25): a head may write `is:` beside
/// another parameter name, and a read of both answers both. Its two terms
/// unlabeled are sugar for `of:` and `is:`, and either spelling reads
/// what the other concluded. A read of a parameter name no rule concludes is
/// accepted and answers nothing. A tree built by hand with parameter names
/// compiles as the document's does.
#[dialog_common::test]
async fn it_concludes_and_reads_a_derived_attribute_with_labels() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (list ?l name: ?n)
                 (xyz.list/name of: ?l is: ?n as: :text cardinality: :one))
               (rule (list/label ?l is: ?n other: ?n) (list ?l name: ?n))
               (rule (list/title of: ?l is: ?n) (list ?l name: ?n))
               (rule (list/heading ?l ?n) (list ?l name: ?n))
               (assert (list list:home name: "Home"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (list/label ?l is: ?n other: ?o))").await?,
        vec![r#"(list/label list:home is: "Home" other: "Home")"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (list/label ?l wat: ?q))").await?,
        Vec::<String>::new()
    );
    for read in [
        "(select (list/title ?l ?n))",
        "(select (list/title of: ?l is: ?n))",
    ] {
        assert_eq!(
            report(&mut notebook, read).await?,
            vec![r#"(list/title list:home is: "Home")"#],
            "{read}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (list/heading of: ?l is: ?n))").await?,
        vec![r#"(list/heading list:home is: "Home")"#]
    );
    let tree = dialog_notation::parse(
        "(rule (dialog.n.c/list/tag ?l is: ?n other: ?n) (xyz.list ?l name: ?n))",
    )?
    .remove(0);
    let compiled = dialog_notation::compile(&tree);
    assert!(compiled.is_ok(), "{compiled:?}");
    Ok(())
}

/// What Dialog-DB refuses of an attribute's domain and name is refused
/// where a claim names it, `Error::InvalidRelation`, with Dialog-DB's own
/// reason: the check asks the engine's validation of a relation
/// (`dialog_query::attribute::Relation::validate`) and keeps no copy of
/// its rules, so what the check accepts the engine keeps. So is every
/// other way a relation's stored name is made (R9): a name Dialog-DB
/// refuses that a keyword holds, `9name`, `café`, `name/more`; the
/// relation a concept infers; a collection's domain; a command's
/// attribute. Each says the reason and where it is written.
#[dialog_common::test]
fn it_pins_what_dialog_db_refuses_of_an_attribute_today() -> Result<()> {
    for (attribute, said) in [
        (
            "Xyz.t/name",
            "invalid relation \"Xyz.t/name\": domain must start with a lowercase letter",
        ),
        (
            "xyz_q.t/name",
            "invalid relation \"xyz_q.t/name\": domain must contain only lowercase letters, \
             digits, hyphens, or dots",
        ),
        (
            "xyz.t/Name",
            "invalid relation \"xyz.t/Name\": name must start with a lowercase letter",
        ),
        (
            "xyz.t/na_me",
            "invalid relation \"xyz.t/na_me\": name must contain only lowercase letters, digits, \
             or hyphens",
        ),
        (
            "xyz.t/name-",
            "invalid relation \"xyz.t/name-\": name must not end with a hyphen",
        ),
    ] {
        for (text, count) in [
            (format!("(claim (:t/name text) :{attribute})"), 1),
            // A write through it names a relation no claim declares.
            (
                format!("(claim (:t/name integer) :{attribute}) (assert (x:1 :t/name 1))"),
                2,
            ),
        ] {
            let checked = dialog_notation::check(
                &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
                &text,
            );
            assert_eq!(
                checked.diagnostics().len(),
                count,
                "{text}: {:?}",
                checked.diagnostics()
            );
            let refused = &checked.diagnostics()[0];
            assert!(
                matches!(&refused.refusal, Some(Error::InvalidRelation(why)) if why == said),
                "{text}: {refused:?}"
            );
            assert_eq!(refused.message, said, "{text}");
            assert_eq!(
                refused.form.as_ref().map(ToString::to_string),
                Some(format!(":{attribute}")),
                "{text}"
            );
            assert_eq!(
                refused.path,
                vec![
                    dialog_notation::Segment::Item(0),
                    dialog_notation::Segment::Item(1)
                ],
                "{text}"
            );
        }
    }
    // Every other way a relation's stored name is made: a name no
    // keyword's rules refuse but Dialog-DB's do, a dotted domain with an
    // empty part, the relation a concept infers, a collection's domain,
    // and a command's attribute written bare. Each is
    // `Error::InvalidRelation` with the reason, at the part written.
    for (text, said, at) in [
        (
            "(claim (:t/name text) :xyz.t/9name)",
            "invalid relation \"xyz.t/9name\": name must start with a lowercase letter",
            ":xyz.t/9name",
        ),
        (
            "(claim (:t/name text) :xyz.t/caf\u{e9})",
            "invalid relation \"xyz.t/caf\u{e9}\": name must contain only lowercase letters, \
             digits, or hyphens",
            ":xyz.t/caf\u{e9}",
        ),
        (
            "(claim (:t/name text) :xyz.t/name/more)",
            "invalid relation \"xyz.t/name/more\": must contain exactly one '/'",
            ":xyz.t/name/more",
        ),
        (
            "(claim (:t/name text) :xyz..t/name)",
            "`xyz..t/name` has a domain with an empty part between its dots",
            ":xyz..t/name",
        ),
        (
            "(claim (:t/title text) :xyz.t/title) (concept (?t :todo/Card {:title ?x}) (?t :t/title ?x))",
            "invalid relation \"concept.todo/Card\": name must start with a lowercase letter",
            "(?t :todo/Card {:title ?x})",
        ),
        (
            "(claim (:t/title text) :xyz.t/title) (concept (?t :Todo/card {:title ?x}) (?t :t/title ?x))",
            "invalid relation \"concept.Todo/card\": domain must contain only lowercase letters, \
             digits, hyphens, or dots",
            "(?t :Todo/card {:title ?x})",
        ),
        (
            "(claim (:n/x {text entity}) :Xyz.n)",
            "Invalid attribute: Invalid symbol \"Xyz.n\": Symbol must start with a lowercase letter",
            ":Xyz.n",
        ),
        (
            "(claim (:n/x* {position entity}) :xyz..n)",
            "`xyz..n` has a domain with an empty part between its dots",
            ":xyz..n",
        ),
        (
            "(command (:t/go! {:page entity}) :xyz.t/Go)",
            "invalid relation \"xyz.t/Go\": name must start with a lowercase letter",
            ":xyz.t/Go",
        ),
    ] {
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            text,
        );
        let refusals: Vec<_> = checked.refusals().collect();
        let [refused] = refusals.as_slice() else {
            panic!("{text}: one refusal: {refusals:?}");
        };
        assert!(
            matches!(&refused.refusal, Some(Error::InvalidRelation(why)) if why == said),
            "{text}: {refused:?}"
        );
        assert_eq!(
            refused.span.and_then(|span| span.text(text)),
            Some(at),
            "{text}: {refused:?}"
        );
    }
    // A relation is read and written only through its claim, so one
    // written in full that no claim declares is undeclared, wherever it
    // is read or written: its claim is where its name is refused.
    for (text, at) in [
        ("(select (?x :xyz.t/na_me ?n))", ":xyz.t/na_me"),
        ("(select (?x :Xyz.t/name ?n))", ":Xyz.t/name"),
        ("(assert (x:1 :xyz.t/na_me 1))", ":xyz.t/na_me"),
        (
            "(claim (:t/name text) :xyz.t/name) (deduce (?x :xyz.t/Other ?n) (?x :t/name ?n))",
            ":xyz.t/Other",
        ),
    ] {
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            text,
        );
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refusals.as_slice(), [refused]
                if matches!(&refused.refusal, Some(Error::Undeclared(name)) if name == at)
                    && refused.span.and_then(|span| span.text(text)) == Some(at)),
            "{text}: {refusals:?}"
        );
    }
    Ok(())
}

/// At the limits of what Dialog-DB keeps, a document runs end to end: an
/// attribute of 64 bytes is claimed, written and read, and so is a
/// concept over it.
#[dialog_common::test]
async fn it_runs_a_document_at_the_limits_of_a_name() -> Result<()> {
    let attribute = format!("xyz.{}/name", "a".repeat(55));
    assert_eq!(attribute.len(), 64);
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"(claim (:t/name text) :{attribute})
               (concept (?x :t/card {{:name ?n}}) (?x :t/name ?n))
               (assert (t:1 :t/name "kept"))"#
        ))
        .await?;
    // The claim is read and said as the fact of its relation.
    let kept = r#"(t:1 :t/name "kept")"#.to_string();
    assert_eq!(
        report(&mut notebook, "(select (?x :t/name ?n))").await?,
        vec![kept]
    );
    assert_eq!(
        report(&mut notebook, "(select (?x :t/card {:name ?n}))").await?,
        vec![r#"(t:1 :t/card {:name "kept"})"#]
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// At the limits of what Dialog-DB keeps, in the older spelling: a
/// concept named in 63 bytes is declared, written and read; a domain
/// whose read makes an attribute of 64 is written and read. One byte
/// more of each is refused (`it_refuses_a_name_dialog_db_
/// cannot_keep_in_the_authors_terms`, `src/expand.rs`).
#[dialog_common::test]
async fn it_runs_a_document_at_the_limits_of_an_older_name() -> Result<()> {
    let concept = "c".repeat(63);
    let attribute = format!("xyz.{}/name", "a".repeat(55));
    let domain = format!("xyz.{}", "d".repeat(54));
    assert_eq!(
        (concept.len(), attribute.len(), domain.len() + "/name".len()),
        (63, 64, 63)
    );
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"(concept ({concept} ?x name: ?n)
                 ({attribute} of: ?x is: ?n as: :text cardinality: :one))
               (assert ({concept} t:1 name: "kept"))
               (assert ({domain} t:2 name: "also"))"#
        ))
        .await?;
    // The concept is read through its line, and said as the line's
    // domain.
    let kept = format!(
        r#"({} t:1 name: "kept")"#,
        attribute.split_once('/').unwrap().0
    );
    assert_eq!(
        report(&mut notebook, &format!("(select ({concept} ?x name: ?n))")).await?,
        vec![kept.clone()]
    );
    assert_eq!(
        report(&mut notebook, &format!("(select ({attribute} ?x ?n))")).await?,
        vec![kept]
    );
    assert_eq!(
        report(&mut notebook, &format!("(select ({domain} ?x name: ?n))")).await?,
        vec![format!(r#"({domain} t:2 name: "also")"#)]
    );
    Ok(())
}

/// Every claim of `xyz.p`'s fields on `entity`, read from the relation.
async fn claims_of(notebook: &mut Notebook, entity: &str) -> Result<Vec<String>> {
    let mut all = Vec::new();
    for field in ["n: ?v", "tag: ?v", "score: ?v"] {
        let read = format!("(select (xyz.p {entity} {field}) (xyz.p {entity} {field}))");
        all.extend(report(notebook, &read).await?);
    }
    Ok(all)
}

// legacy-only: goes with the older pipeline
/// A retract through a concept by its entity alone retracts every claim
/// of the concept's fields on that entity, not only the one a read under
/// `cardinality: :one` or an elector picks: two claims of each field, as
/// two documents or two replicas make them, are all gone, read from the
/// relation itself, for a field under `:one`, one under `:many` and one
/// under `max`, at the top level and in a rule a command fires. Another
/// entity's claims stay, and a retract of an entity that holds nothing
/// writes nothing.
#[dialog_common::test]
async fn it_retracts_every_claim_of_a_field_by_its_entity() -> Result<()> {
    let concept = r#"(concept (p ?t n: ?n tag: ?g score: (max ?s))
          (xyz.p/n of: ?t is: ?n as: :text cardinality: :one)
          (xyz.p/tag of: ?t is: ?g as: :text cardinality: :many)
          (xyz.p/score of: ?t is: ?s as: :integer cardinality: :many))
        (concept (p/drop subject: ?t)
          (xyz.p.drop/subject of: ?c is: ?t as: :entity in: :channel cardinality: :many))
        (rule (retract (p ?t)) (p/drop subject: ?t))"#;
    for retract in ["(retract (p x:1))", "(assert (p/drop subject: x:1))"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(concept).await?;
        for (n, g, s) in [("a", "red", 1), ("b", "blue", 2)] {
            notebook
                .submit(&format!(
                    r#"(assert (xyz.p x:1 n: "{n}" tag: "{g}" score: {s}))"#
                ))
                .await?;
        }
        notebook
            .submit(r#"(assert (xyz.p x:2 n: "kept" tag: "kept" score: 9))"#)
            .await?;
        assert_eq!(claims_of(&mut notebook, "x:1").await?.len(), 6);
        notebook.submit(retract).await?;
        assert_eq!(
            claims_of(&mut notebook, "x:1").await?,
            Vec::<String>::new(),
            "{retract}"
        );
        assert_eq!(claims_of(&mut notebook, "x:2").await?.len(), 3, "{retract}");
    }
    // An entity that holds nothing: no commit is made.
    let mut notebook = Notebook::open().await?;
    notebook.submit(concept).await?;
    let before = notebook.branch.revision();
    notebook.submit("(retract (p x:9))").await?;
    assert_eq!(notebook.branch.revision(), before);
    Ok(())
}

/// The claims `entity` holds of each of `fields`, read from each
/// attribute's relation, a `(domain, field)` each.
async fn claims_in(
    notebook: &mut Notebook,
    entity: &str,
    fields: &[(&str, &str)],
) -> Result<Vec<String>> {
    let mut all = Vec::new();
    for (domain, field) in fields {
        let read =
            format!("(select ({domain} {entity} {field}: ?v) ({domain} {entity} {field}: ?v))");
        all.extend(report(notebook, &read).await?);
    }
    Ok(all)
}

// legacy-only: goes with the older pipeline
/// A retract through a concept by its entity alone retracts every claim
/// of each field the entity holds, whichever of the concept's fields it
/// holds: each field's claims are retracted apart from the others', so
/// a field the entity holds nothing of leaves the rest to go. Every
/// subset of the fields, none included, with one claim and with two of
/// each field held, for a concept in one domain (a field under `:one`
/// and two under `:many`) and one over two domains, at the top level and
/// in a rule a command fires; read after each from the relations
/// themselves: the entity holds nothing of the concept, and another
/// entity holding every field keeps every claim.
#[dialog_common::test]
async fn it_retracts_by_its_entity_whichever_fields_it_holds() -> Result<()> {
    let concepts: [(&str, &[(&str, &str)]); 2] = [
        (
            r#"(concept (p ?t a: ?a b: ?b c: ?c)
                 (xyz.p/a of: ?t is: ?a as: :text cardinality: :one)
                 (xyz.p/b of: ?t is: ?b as: :text cardinality: :many)
                 (xyz.p/c of: ?t is: ?c as: :text cardinality: :many))"#,
            &[("xyz.p", "a"), ("xyz.p", "b"), ("xyz.p", "c")],
        ),
        (
            r#"(concept (p ?t a: ?a b: ?b)
                 (xyz.p/a of: ?t is: ?a as: :text cardinality: :one)
                 (abc.q/b of: ?t is: ?b as: :text cardinality: :many))"#,
            &[("xyz.p", "a"), ("abc.q", "b")],
        ),
    ];
    let command = r#"(concept (p/drop subject: ?t)
          (xyz.p.drop/subject of: ?c is: ?t as: :entity in: :channel cardinality: :many))
        (rule (retract (p ?t)) (p/drop subject: ?t))"#;
    for (concept, fields) in concepts {
        for held in 0..(1u32 << fields.len()) {
            for claims in [1, 2] {
                for retract in ["(retract (p x:1))", "(assert (p/drop subject: x:1))"] {
                    let case = format!("{concept} holding {held:b}, {claims} each, {retract}");
                    let mut notebook = Notebook::open().await?;
                    notebook.submit(concept).await?;
                    notebook.submit(command).await?;
                    for (at, (domain, field)) in fields.iter().enumerate() {
                        for claim in 0..claims {
                            if held & (1 << at) != 0 {
                                notebook
                                    .submit(&format!(
                                        r#"(assert ({domain} x:1 {field}: "{claim}"))"#
                                    ))
                                    .await?;
                            }
                        }
                        notebook
                            .submit(&format!(r#"(assert ({domain} x:2 {field}: "kept"))"#))
                            .await?;
                    }
                    assert_eq!(
                        claims_in(&mut notebook, "x:1", fields).await?.len(),
                        held.count_ones() as usize * claims,
                        "{case}"
                    );
                    notebook.submit(retract).await?;
                    assert_eq!(
                        claims_in(&mut notebook, "x:1", fields).await?,
                        Vec::<String>::new(),
                        "{case}"
                    );
                    assert_eq!(
                        claims_in(&mut notebook, "x:2", fields).await?.len(),
                        fields.len(),
                        "{case}"
                    );
                }
            }
        }
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A write through a concept's `cardinality: :one` field succeeds the
/// newest claim, as Dialog-DB's does, and does not clear the cell (gaps
/// row 50, decided): the other claims stay, as Dialog-DB keeps two
/// replicas' writes, and a retract that names a value retracts that
/// claim. So with claims "a" and "b", an assert of "c" through the
/// concept leaves "a" and "c", and a retract of "c" leaves "a", which a
/// read through the concept answers.
#[dialog_common::test]
async fn it_succeeds_the_newest_claim_through_a_cardinality_one_field() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (p ?t n: ?n)
                 (xyz.p/n of: ?t is: ?n as: :text cardinality: :one))"#,
        )
        .await?;
    let direct = "(select (xyz.p ?t n: ?n) (xyz.p ?t n: ?n))";
    let concept = "(select (p ?t n: ?n))";
    for (write, directly, through) in [
        (
            r#"(assert (xyz.p x:1 n: "a"))"#,
            vec![r#"(xyz.p x:1 n: "a")"#],
            vec![r#"(xyz.p x:1 n: "a")"#],
        ),
        (
            r#"(assert (xyz.p x:1 n: "b"))"#,
            vec![r#"(xyz.p x:1 n: "a")"#, r#"(xyz.p x:1 n: "b")"#],
            vec![r#"(xyz.p x:1 n: "b")"#],
        ),
        (
            r#"(assert (p x:1 n: "c"))"#,
            vec![r#"(xyz.p x:1 n: "a")"#, r#"(xyz.p x:1 n: "c")"#],
            vec![r#"(xyz.p x:1 n: "c")"#],
        ),
        (
            r#"(retract (p x:1 n: "c"))"#,
            vec![r#"(xyz.p x:1 n: "a")"#],
            vec![r#"(xyz.p x:1 n: "a")"#],
        ),
    ] {
        notebook.submit(write).await?;
        assert_eq!(report(&mut notebook, direct).await?, directly, "{write}");
        assert_eq!(report(&mut notebook, concept).await?, through, "{write}");
    }
    Ok(())
}

/// The attributes under `dialog.` the notation refuses to write are the
/// ones Dialog-DB refuses to commit, on a real branch, in both
/// directions: each attribute is claimed and written once through the
/// notation and once as a fact committed past it, and the two refuse
/// alike. The notation asks the engine's own predicate
/// (`dialog_corpus::tree::is_reserved`), so what its check accepts the
/// commit takes: `dialog.meta/x` was accepted at the check and refused
/// at the commit before. Under `dialog.rule/` only what a rule is stored
/// as is written; `dialog.rule/x` and a report such as
/// `dialog.rule/invalid` are refused by both.
#[dialog_common::test]
async fn it_refuses_the_writes_into_dialog_that_dialog_db_refuses() -> Result<()> {
    use dialog_corpus::{Cardinality, Changes, Fact, Instruction};
    for (domain, field) in [
        ("dialog.rule", "x"),
        ("dialog.rule", "source"),
        ("dialog.rule", "invalid"),
        ("dialog.concept", "x"),
        ("dialog.layer", "x"),
        ("dialog.command", "x"),
        ("dialog.provider", "x"),
        ("dialog.site.param", "x"),
        ("dialog.branch", "revision"),
        ("dialog.branch", "tree"),
        ("dialog.meta", "x"),
        ("dialog.anything", "v"),
        ("dialog.branch", "other"),
        ("dialog.rulex", "y"),
        ("dialog.db", "revision"),
    ] {
        let attribute = format!("{domain}/{field}");
        let notebook = Notebook::open().await?;
        let fact = Fact {
            the: attribute.parse()?,
            of: "x:1".parse()?,
            is: Value::String("v".into()),
        };
        let before = notebook.branch.revision();
        let committed = notebook
            .branch
            .transaction()
            .integrate(
                [Instruction::Assert(fact, Cardinality::Many)]
                    .into_iter()
                    .collect::<Changes>(),
            )
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await;
        let engine = matches!(
            &committed,
            Err(dialog_repository::CommitError::Fact(
                dialog_corpus::DialogCorpusError::ReservedRelation(_)
            ))
        );
        assert!(committed.is_ok() || engine, "{attribute}: {committed:?}");
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &format!(r#"(claim (:m/x text) :{attribute}) (assert (x:1 :m/x "v"))"#),
        );
        let refusals: Vec<_> = checked.refusals().collect();
        assert_eq!(
            !refusals.is_empty(),
            engine,
            "{attribute}: {refusals:?} against {committed:?}"
        );
        // A durable layer's pointer is the stack's to move: no
        // application and no rule writes `dialog.branch/…` (R-H1).
        assert!(
            domain != "dialog.branch" || engine,
            "{attribute} is the stack's own: {committed:?}"
        );
        if engine {
            assert_eq!(notebook.branch.revision(), before, "{attribute}");
            assert_eq!(refusals.len(), 1, "{attribute}: {refusals:?}");
            assert!(
                matches!(&refusals[0].refusal, Some(Error::DialogOwned(said)) if *said == attribute),
                "{attribute}: {refusals:?}"
            );
            assert!(
                refusals[0].message.contains(&format!("`{attribute}`"))
                    && refusals[0].message.contains("Dialog-DB's own"),
                "{attribute}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// A write into the namespace Dialog-DB keeps is refused in a rule's
/// head and by a retract as by an assert, `Error::DialogOwned`, and
/// nothing of the document is written, the write beside it included; a
/// read of one is taken: an embedder reads `dialog.rule/invalid`.
#[dialog_common::test]
async fn it_refuses_a_rule_that_writes_into_dialog_and_reads_from_it() -> Result<()> {
    let claims = "(claim (:t/n text) :xyz.t/n)
                  (claim (:meta/description text) :dialog.meta/description)
                  (claim (:anything/v integer) :dialog.anything/v)";
    for (text, attribute) in [
        (
            "(assert (?t :meta/description ?n) (?t :t/n ?n))",
            "dialog.meta/description",
        ),
        ("(retract (x:1 :anything/v 1))", "dialog.anything/v"),
        (
            "(retract (?t :meta/description ?n) (?t :t/n ?n))",
            "dialog.meta/description",
        ),
        (
            "(induce {:when #{(?t :t/n ?n)} :assert #{(?t :meta/description ?n)}})",
            "dialog.meta/description",
        ),
        // A deduction is held to the same: what it concludes every reader
        // of the relation sees, a branch's reports of its rules included.
        (
            "(deduce (?t :meta/description ?n) (?t :t/n ?n))",
            "dialog.meta/description",
        ),
        (
            "(claim (:rule/invalid* text) :dialog.rule/invalid)
             (deduce (?t :rule/invalid* ?n) (?t :t/n ?n))",
            "dialog.rule/invalid",
        ),
        // Into the session, where the engine admits the write, the
        // check refuses it all the same. A deduction may not say where its
        // conclusion goes at all (`Error::Placed`, below), so the write
        // into the session is an induction's.
        (
            "(claim (:rule/aside* text) {:the :dialog.rule/set-aside :in :session})
             (assert (?t :rule/aside* ?n) (?t :t/n ?n))",
            "dialog.rule/set-aside",
        ),
    ] {
        let document = format!("{claims} {text}");
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &document,
        );
        let refusals: Vec<_> = checked.refusals().collect();
        assert_eq!(refusals.len(), 1, "{text}: {:?}", checked.diagnostics());
        assert!(
            matches!(&refusals[0].refusal, Some(Error::DialogOwned(said)) if said == attribute),
            "{text}: {refusals:?}"
        );
        let mut notebook = Notebook::open().await?;
        let refused = notebook
            .submit(&format!(r#"{document} (assert (x:2 :t/n "kept"))"#))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::DialogOwned(said))) if said == attribute),
            "{text}: {refused:?}"
        );
        notebook.submit(claims).await?;
        assert_eq!(
            report(&mut notebook, "(select (?t :t/n ?n))").await?,
            Vec::<String>::new(),
            "{text}: nothing is written"
        );
    }
    // A deduction into the session is refused before what it names is
    // looked at: a deduced fact is in no layer.
    let placed = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!(
            "{claims} (claim (:rule/aside* text) {{:the :dialog.rule/set-aside :in :session}})
             (deduce (?t :rule/aside* ?n) (?t :t/n ?n))"
        ),
    );
    let refusals: Vec<_> = placed.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [refused]
            if matches!(&refused.refusal, Some(Error::Placed(_, layer)) if layer == ":session")),
        "{refusals:?}"
    );
    let read = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        "(claim (:rule/invalid text) :dialog.rule/invalid) (select (?r :rule/invalid ?why))",
    );
    assert!(read.refusals().next().is_none(), "{:?}", read.diagnostics());
    Ok(())
}

/// A document writes a rule with `deduce` or `induce`, never as a fact
/// (gaps row 51): a `dialog.rule/source` written by hand is refused at
/// the check, `Error::DialogOwned`, whatever text it holds, the
/// maintainer's ruling of 2026-12-16. Before, the check took it and the
/// commit refused it (#903, `CommitError::InvalidRule`). Nothing of the
/// document is written; a write after it, and a read of the attribute
/// it named, answer as before.
#[dialog_common::test]
async fn it_refuses_a_rule_written_by_hand_that_is_no_rule() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(claim (:p/n text) :xyz.p/n)
             (claim (:rule/source text) :dialog.rule/source)
             (claim (:rule/derives entity) :dialog.rule/derives)
             (claim (:rule/reads entity) :dialog.rule/reads)
             (claim (:rule/on entity) :dialog.rule/on)
             (concept (?t :p/card {:n ?n}) (?t :p/n ?n))",
        )
        .await?;
    notebook.submit(r#"(assert (x:1 :p/n "a"))"#).await?;
    let refused = notebook
        .submit(
            r#"(assert (x:3 :p/n "c"))
               (assert (rule:1 :rule/source "not a rule"
                 :rule/derives on:xyz.p/n :rule/reads on:xyz.p/n :rule/on on:xyz.p/n))"#,
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(
            &refused,
            Err(Ok(Error::DialogOwned(said))) if said == "dialog.rule/source"
        ),
        "{refused:?}"
    );
    notebook.submit(r#"(assert (x:2 :p/n "b"))"#).await?;
    assert!(
        report(&mut notebook, "(select (rule:1 :rule/derives ?s))")
            .await?
            .is_empty(),
        "nothing of the rule was written"
    );
    assert_eq!(
        report(&mut notebook, "(select (?t :p/card {:n ?n}))").await?,
        vec![r#"(x:1 :p/card {:n "a"})"#, r#"(x:2 :p/card {:n "b"})"#],
        "nor the write beside it"
    );
    assert_eq!(
        report(&mut notebook, "(select (?t :p/n ?n))").await?,
        vec![r#"(x:1 :p/n "a")"#, r#"(x:2 :p/n "b")"#]
    );
    Ok(())
}

/// Every way a document writes `dialog.rule/source` is refused at the
/// check, `Error::DialogOwned`, whatever value it writes and whatever
/// the claim's type: an assert, a retract, a rule's head (`assert`,
/// `induce`, `deduce`) and a write into a channel. The refusal tells the
/// author to write the rule with `deduce`, and nothing of the document is
/// written, the write beside it included. A read of it is taken (the
/// maintainer's ruling of 2026-12-16).
#[dialog_common::test]
async fn it_refuses_every_write_of_a_rules_body_from_a_document() -> Result<()> {
    let claims = "(claim (:t/n text) :xyz.t/n)
                  (claim (:rule/source any) :dialog.rule/source)";
    for text in [
        r#"(assert (rule:1 :rule/source "not a rule"))"#,
        "(assert (rule:1 :rule/source 7))",
        r#"(retract (rule:1 :rule/source "not a rule"))"#,
        "(assert (?t :rule/source ?n) (?t :t/n ?n))",
        "(induce {:when #{(?t :t/n ?n)} :assert #{(?t :rule/source ?n)}})",
        "(deduce (?t :rule/source ?n) (?t :t/n ?n))",
        r#"(claim (:rule/sent {:text text} :in :channel) :dialog.rule/source)
           (assert (rule:1 :rule/sent {:text "not a rule"}))"#,
    ] {
        let document = format!("{claims} {text}");
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &document,
        );
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refusals.as_slice(), [refused]
                if matches!(&refused.refusal, Some(Error::DialogOwned(said)) if said == "dialog.rule/source")
                    && refused.message.contains("`deduce`")),
            "{text}: {:?}",
            checked.diagnostics()
        );
        let mut notebook = Notebook::open().await?;
        let refused = notebook
            .submit(&format!(r#"{document} (assert (x:2 :t/n "kept"))"#))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::DialogOwned(said))) if said == "dialog.rule/source"),
            "{text}: {refused:?}"
        );
        notebook.submit(claims).await?;
        assert_eq!(
            report(&mut notebook, "(select (?t :t/n ?n))").await?,
            Vec::<String>::new(),
            "{text}: nothing is written"
        );
        assert_eq!(
            report(&mut notebook, "(select (rule:1 :rule/source ?s))").await?,
            Vec::<String>::new(),
            "{text}: no body is written"
        );
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A typed read of a derived attribute reads it as a typed read of a
/// stored attribute does (#866), written as a line is, `as:` the type of
/// the value under `is:`: with `list/label` derived from a text, a read
/// of it as an integer or an entity answers nothing, as text it
/// answers, and a join through a typed read of it answers as the same
/// join through the stored attribute's line. The primitive spelling, the
/// value wrapped in its type, `(:text ?n)`, is no document's: it is
/// refused, naming `as:`. A derived
/// attribute takes no `cardinality:`, which is what its rules conclude,
/// and `as:` with no `is:` to type is refused.
#[dialog_common::test]
async fn it_reads_a_derived_attribute_through_a_type_as_a_stored_one() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (list ?l name: ?n)
                 (xyz.list/name of: ?l is: ?n as: :text cardinality: :one))
               (rule (list/label ?l ?n) (list ?l name: ?n))
               (assert (list list:home name: "Home"))"#,
        )
        .await?;
    let home = vec![r#"(list/label list:home is: "Home")"#];
    for (read, answers) in [
        ("(select (list/label of: ?l is: ?n as: :integer))", vec![]),
        ("(select (list/label of: ?l is: ?n as: :entity))", vec![]),
        (
            "(select (list/label of: ?l is: ?n as: :text))",
            home.clone(),
        ),
        ("(select (list/label ?l is: ?n as: :text))", home.clone()),
    ] {
        assert_eq!(report(&mut notebook, read).await?, answers, "{read}");
    }
    for kind in [":integer", ":entity", ":text"] {
        let derived = report(
            &mut notebook,
            &format!("(select (xyz.out ?l v: ?n) (list/label of: ?l is: ?n as: {kind}))"),
        )
        .await?;
        let stored = report(
            &mut notebook,
            &format!("(select (xyz.out ?l v: ?n) (xyz.list/name of: ?l is: ?n as: {kind}))"),
        )
        .await?;
        assert_eq!(derived, stored, "{kind}");
    }
    for (read, says) in [
        (
            "(select (list/label of: ?l is: ?n as: :text cardinality: :one))",
            "cardinality:",
        ),
        ("(select (list/label of: ?l other: ?n as: :text))", "as:"),
        ("(select (list/label ?l (:text ?n)))", "is: ?n as: :text"),
        (
            "(select (list/label ?l (:integer ?n)))",
            "is: ?n as: :integer",
        ),
    ] {
        let refused = notebook
            .submit(read)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains(says)),
            "{read}: {refused:?}"
        );
    }
    Ok(())
}

/// A case a listed type does not list is refused wherever it is written
/// as a constant, naming the listing: an assert at the top level, a
/// write with premises, and a rule's head, one that writes and one that
/// sends a command; nothing is written. A listed case is written as
/// before. Through a variable the case is not known until the rule runs,
/// so a rule writing into the listed type a variable its premises read
/// as a wider type, an `entity` field of a command, is refused at the
/// check, `Error::Unlisted`, and installed nothing: before, it stored
/// `:huge` under the listed type when a command carried it. What is
/// stored is taken back whatever the claim says: a case the listing does
/// not list, written past the notation as a peer's or an older release's
/// data is, is read and retracted.
#[dialog_common::test]
async fn it_refuses_a_case_the_listing_does_not_list() -> Result<()> {
    use dialog_corpus::{Cardinality, Changes, Fact, Instruction};
    let claims = r#"(claim (:k/lvl [:low :mid :high]) :xyz.k/lvl)
        (command (:k/set! {:subject entity :to [:low :mid :high]}) :xyz.k/set)
        (command (:k/pass! {:subject entity :to entity}) :xyz.k/pass)
        (command (:k/bump! {:subject entity}) :xyz.k/bump)"#;
    let lvl = "(select (x:1 :k/lvl ?v))";
    for text in [
        "(assert (x:1 :k/lvl :huge))",
        "(assert (?t :k/lvl :huge) (?t :k/lvl :low))",
        "(assert (?t :k/lvl :huge) (_ :k/bump! {:subject ?t}))",
        "(:k/set! {:subject x:1 :to :huge})",
        "(assert (:k/set! {:subject ?t :to :huge}) (_ :k/bump! {:subject ?t}))",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(claims).await?;
        notebook.submit("(assert (x:1 :k/lvl :low))").await?;
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains("`:huge`") && why.contains("[:low :mid :high]")),
            "{text}: {refused:?}"
        );
        notebook.submit("(:k/bump! {:subject x:1})").await?;
        assert_eq!(
            report(&mut notebook, lvl).await?,
            vec!["(x:1 :k/lvl :low)"],
            "{text}"
        );
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(claims).await?;
    notebook.submit("(assert (x:1 :k/lvl :mid))").await?;
    assert_eq!(report(&mut notebook, lvl).await?, vec!["(x:1 :k/lvl :mid)"]);
    // Through a variable read as an entity: refused at the check.
    let passed = notebook
        .submit("(assert (?t :k/lvl ?l) (_ :k/pass! {:subject ?t :to ?l}))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&passed, Err(Ok(Error::Unlisted(unlisted)))
            if unlisted.variable == "?l" && unlisted.listing == "[:low :mid :high]"
                && unlisted.bound == "entity"),
        "{passed:?}"
    );
    // A send written so is said as written, not as the fact of the
    // invocation a rule about syntax makes of it: the form the rule
    // rewrote, as its author wrote it.
    let sent = notebook
        .submit("(assert (:k/set! {:subject ?t :to ?l}) (_ :k/pass! {:subject ?t :to ?l}))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&sent, Err(Ok(Error::Unlisted(unlisted)))
            if unlisted.write
                == "(assert (:k/set! {:subject ?t :to ?l}) (_ :k/pass! {:subject ?t :to ?l}))"
                && unlisted.variable == "?l" && unlisted.bound == "entity"),
        "{sent:?}"
    );
    notebook
        .submit("(:k/pass! {:subject x:1 :to :huge})")
        .await?;
    assert_eq!(
        report(&mut notebook, lvl).await?,
        vec!["(x:1 :k/lvl :mid)"],
        "no rule was installed"
    );
    // Through a variable read through the listing: taken.
    notebook
        .submit("(assert (?t :k/lvl ?l) (_ :k/set! {:subject ?t :to ?l}))")
        .await?;
    notebook
        .submit("(:k/set! {:subject x:1 :to :high})")
        .await?;
    assert_eq!(
        report(&mut notebook, lvl).await?,
        vec!["(x:1 :k/lvl :high)"]
    );
    // `:huge` stored past the notation, as a peer or an older release
    // would have, is read, and taken back.
    notebook
        .branch
        .transaction()
        .integrate(
            [Instruction::Assert(
                Fact {
                    the: "xyz.k/lvl".parse()?,
                    of: "x:1".parse()?,
                    is: Value::Entity("huge:".parse()?),
                },
                Cardinality::One,
            )]
            .into_iter()
            .collect::<Changes>(),
        )
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    assert_eq!(
        report(&mut notebook, lvl).await?,
        vec!["(x:1 :k/lvl :huge)"]
    );
    notebook.submit("(retract (x:1 :k/lvl :huge))").await?;
    assert_eq!(report(&mut notebook, lvl).await?, Vec::<String>::new());
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A formula in the head of a write with premises is computed from what
/// the premises matched, as the same head in a rule is: each match writes
/// its value, also a formula inside another and in two fields at once.
#[dialog_common::test]
async fn it_computes_a_formula_in_the_head_of_a_write_with_premises() -> Result<()> {
    let concept = r#"(concept (n ?t v: ?v w: ?w)
          (xyz.n/v of: ?t is: ?v as: :integer cardinality: :one)
          (xyz.n/w of: ?t is: ?w as: :integer cardinality: :one))"#;
    let read = "(select (n ?t v: ?v w: ?w))";
    for (write, after) in [
        (
            "(assert (n ?t v: (+ ?v : 1) w: ?w) (n ?t v: ?v w: ?w))",
            ["(xyz.n x:1 v: 2 w: 10)", "(xyz.n x:2 v: 6 w: 20)"],
        ),
        (
            "(assert (n ?t v: (* (+ ?v : 1) : 3) w: (- ?w : ?v)) (n ?t v: ?v w: ?w))",
            ["(xyz.n x:1 v: 6 w: 9)", "(xyz.n x:2 v: 18 w: 15)"],
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(concept).await?;
        notebook
            .submit("(assert (n x:1 v: 1 w: 10)) (assert (n x:2 v: 5 w: 20))")
            .await?;
        notebook.submit(write).await?;
        assert_eq!(report(&mut notebook, read).await?, after, "{write}");
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A read of a concept takes no pick, `(:last …)`, `(:all …)`, `(:max …)`
/// or `(:min …)`, as it takes no type or cardinality: the concept says
/// its field's cardinality, which replaced picks, and elects a claim by
/// the elector in its head. Each is refused naming the field and the
/// pick, saying to write it bare. A read of the domain itself still
/// takes one.
#[dialog_common::test]
async fn it_refuses_a_pick_on_a_concept_read() -> Result<()> {
    let concept = r#"(concept (n ?t v: ?v w: ?w)
          (xyz.n/v of: ?t is: ?v as: :integer cardinality: :one)
          (xyz.n/w of: ?t is: ?w as: :integer cardinality: :many))"#;
    for (read, pick) in [
        ("(select (n ?t v: (:last ?v) w: ?w))", "last"),
        ("(select (n ?t v: ?v w: (:all ?w)))", "all"),
        ("(select (n ?t v: ?v w: (:max ?w)))", "max"),
        ("(select (n ?t v: ?v w: (:min ?w)))", "min"),
    ] {
        let checked = dialog_notation::check(
            &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &format!("{concept} {read}"),
        );
        let refused: Vec<_> = checked
            .refusals()
            .map(|said| said.message.clone())
            .collect();
        assert!(
            refused.len() == 1
                && refused[0].contains(&format!("(:{pick} "))
                && refused[0].contains("a document writes no wrapper")
                && refused[0].contains("a concept's lines say"),
            "{read}: {refused:?}"
        );
    }
    let checked = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{concept} (select (xyz.n/w of: ?t is: (max ?w)) (xyz.n/w of: ?t is: (max ?w)))"),
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}

/// A pin, not a decision (the maintainer's rule that a document which
/// passes analysis does not fail at evaluation on the types of the values
/// it meets): what `max` answers today over values of several types, in
/// a concept's head and in a read's term. Over 3, -5 and 2.5 it answers
/// 3, and over a text and an entity it answers the text.
#[dialog_common::test]
async fn it_pins_what_max_answers_over_values_of_several_types_today() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:c/v* any) :xyz.c/v)
               (claim (:d/v* any) :xyz.d/v)
               (assert (c:1 :c/v* 3))
               (assert (c:1 :c/v* -5))
               (assert (c:1 :c/v* 2.5))
               (assert (d:1 :d/v* "a"))
               (assert (d:1 :d/v* :x))"#,
        )
        .await?;
    for (text, answers) in [
        (
            "(concept (?t :c/top {:v (max ?v)}) (?t :c/v* ?v))
             (select (?t :c/top {:v ?v}))",
            "(c:1 :c/top {:v 3})",
        ),
        ("(select (?t :c/v* (max ?v)))", "(c:1 :c/v* 3)"),
        (
            "(concept (?t :d/top {:v (max ?v)}) (?t :d/v* ?v))
             (select (?t :d/top {:v ?v}))",
            r#"(d:1 :d/top {:v "a"})"#,
        ),
        ("(select (?t :d/v* (max ?v)))", r#"(d:1 :d/v* "a")"#),
    ] {
        assert_eq!(report(&mut notebook, text).await?, vec![answers], "{text}");
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// The same pin in the older spelling: an elector on a line typed
/// `:integer` or `:float`, and a fold in a select's head or a writing
/// rule's head refused when it is compiled, so no document reaches the
/// engine's `reduce` folds, which refuse numbers of several types
/// ("cannot order").
#[dialog_common::test]
async fn it_pins_what_max_answers_over_values_of_several_types_on_a_typed_line() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(assert (xyz.c/v of: c:1 is: 3 cardinality: :many))
               (assert (xyz.c/v of: c:1 is: -5 cardinality: :many))
               (assert (xyz.c/v of: c:1 is: 2.5 cardinality: :many))"#,
        )
        .await?;
    for (text, answers) in [
        (
            "(concept (ci ?t v: (max ?v))
               (xyz.c/v of: ?t is: ?v as: :integer cardinality: :many))
             (select (ci ?t v: ?v))",
            "(xyz.c c:1 v: 3)",
        ),
        (
            "(concept (cf ?t v: (max ?v))
               (xyz.c/v of: ?t is: ?v as: :float cardinality: :many))
             (select (cf ?t v: ?v))",
            "(xyz.c c:1 v: 3.0)",
        ),
    ] {
        assert_eq!(report(&mut notebook, text).await?, vec![answers], "{text}");
    }
    for text in [
        "(select (xyz.out ?t m: (max ?v)) (xyz.c/v of: ?t is: ?v cardinality: :many))",
        "(select (xyz.out ?t n: (sum ?v)) (xyz.c/v of: ?t is: ?v cardinality: :many))",
        "(rule (assert (xyz.out ?t m: (max ?v))) (xyz.c/v of: ?t is: ?v cardinality: :many))",
    ] {
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains("is a fold")),
            "{text}: {refused:?}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (xyz.out ?t m: ?m))").await?,
        Vec::<String>::new()
    );
    Ok(())
}
