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
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step, Syntax, read};
use dialog_query::concept::descriptor::ConceptStatement;
use dialog_query::query::Output as _;
use dialog_query::{Any, AttributeDescriptor, ConceptConclusion, ConceptQuery, Term};
use serde_json::json;

#[path = "support/driven.rs"]
mod driven;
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
    (concept :todo/list :the xyz.todo/list :as entity)
    (concept :todo/text :the xyz.todo/text :as text)
    (concept :todo/state :the xyz.todo/state :as [:open :done])
    (concept :todo/item :the xyz.todo/item :as {:list entity :state [:done :open] :text text})
    (rule (deduce (?t :todo/item {:list ?l :text ?x :state ?s}))
      (?t :todo/list ?l) (?t :todo/text ?x) (?t :todo/state ?s))

    ; Adding a to-do, and completing one: commands, held on the channel
    ; for one round.
    (concept :todo/add :the xyz.todo/add :as {:todo entity :list entity :text text})
    (concept :todo/complete :the xyz.todo/complete :as {:todo entity})

    ; Adding a to-do opens it.
    (induce {:when   #{(_ :todo/add! {:todo ?t :list ?l :text ?x})}
             :assert #{(?t :todo/list ?l :todo/text ?x :todo/state :open)}})

    ; Completing one writes its state alone.
    (induce {:when   #{(_ :todo/complete! {:todo ?t})}
             :assert #{(?t :todo/state :done)}})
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
               (induce {:when   #{(_ :todo/add! {:todo ?t :list ?l :text ?x})}
                        :assert #{(?t :todo/list ?l :todo/text ?x :todo/state :open)}})
               (select (?t :todo/text ?x))
               (concept :todo/add :the xyz.todo/add :as {:todo entity :list entity :text text})
               (concept :todo/item :the xyz.todo/item :as {:list entity :state [:done :open] :text text})
               (rule (deduce (?t :todo/item {:list ?l :text ?x :state ?s}))
                 (?t :todo/list ?l) (?t :todo/text ?x) (?t :todo/state ?s))
               (concept :todo/list :the xyz.todo/list :as entity)
               (concept :todo/text :the xyz.todo/text :as text)
               (concept :todo/state :the xyz.todo/state :as [:open :done])"#,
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
/// `entity-from`: the same list and text make one to-do, on every
/// device, and it is the entity `entity-from` makes of the same list and
/// text written.
#[dialog_common::test]
async fn it_makes_an_entity_with_id_in_a_rule() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(concept :todo/list :the xyz.todo/list :as entity)
               (concept :todo/text :the xyz.todo/text :as text)
               (concept :todo/state :the xyz.todo/state :as [:open :done])
               (concept :todo/item :the xyz.todo/item :as {:list entity :state [:done :open] :text text})
               (rule (deduce (?t :todo/item {:list ?l :text ?x :state ?s}))
                 (?t :todo/list ?l) (?t :todo/text ?x) (?t :todo/state ?s))
               (concept :todo/add :the xyz.todo/add :as {:list entity :text text})
               (induce {:when   #{(_ :todo/add! {:list ?l :text ?x})
                                  ({:list ?l :text ?x} entity-from ?t)}
                        :assert #{(?t :todo/list ?l :todo/text ?x :todo/state :open)}})"#,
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
        r#"(select (?t :todo/text ?x) ({:list list:home :text "Buy milk"} entity-from ?t))"#,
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
    (concept :notebook/entry :the xyz.example.notebook :as {position entity})
    (concept :element/method :the xyz.tonk.element.method :as {text text})";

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
            r#"(concept :move/to :the xyz.move/to :as entity)
               (concept :move/at :the xyz.move/at :as text)
               (concept :block/placed :the xyz.block/placed :as {:at text})
               (rule (deduce (?x :block/placed* {:at ?p})) (?b :notebook/entry* {?p ?x}))
               (induce {:when   #{(?x :move/to ?b)
                                  (?x :move/at ?p)}
                        :assert #{(?b :notebook/entry* {?p ?x})}
                        :retract #{(?x :move/at ?p)}})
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
            "(concept :block/stray :the xyz.block/stray :as {:at text})
             (rule (deduce (?x :block/stray* {:at ?p}))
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
            r#"(concept :block/place :the xyz.block/place
                 :as {:subject entity :notebook entity :key text})
               (induce {:when   #{(_ :block/place! {:subject ?b :notebook ?n :key ?k})}
                        :assert #{(?n :notebook/entry* {?k ?b})}})
               (induce {:when    #{(_ :block/place! {:subject ?b :notebook ?n :key ?k})
                                   (?n :notebook/entry* {?old ?b})
                                   (unless (?old = ?k))}
                        :retract #{(?n :notebook/entry* {?old ?b})}})"#,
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
            r#"(concept :el/source :the xyz.el/source :as text)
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
            r#"(concept :todo/text :the xyz.todo/text :as text)
               (concept :todo/state :the xyz.todo/state :as [:open :done])
               (concept :todo/item :the xyz.todo/item :as {:state [:done :open] :text text})
               (rule (deduce (?t :todo/item {:text ?x :state ?s}))
                 (?t :todo/text ?x)
                 (?t :todo/state ?s))
               (assert (todo:1 :todo/text "Call mom" :todo/state :open))
               (assert (todo:2 :todo/text "Buy milk" :todo/state :done))
               (assert (todo:3 :todo/text "No state"))
               (concept :todo/said :the xyz.todo/said :as {:text any})
               (rule (deduce (?t :todo/said {:text ?x})) (?t :todo/item {:text ?x}))
               (concept :todo/shown :the xyz.todo/shown :as text)
               (rule (deduce (?t :todo/shown ?x)) (?t :todo/text ?x) (?t :todo/state _))"#,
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

/// Equality and inequality stand as premises: `(?a = ?b)`, and its
/// absence, `(unless (?a = ?b))`, in a concept and in a select.
#[dialog_common::test]
async fn it_compares_with_equality_and_inequality() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :pair/left :the xyz.pair/left :as text)
               (concept :pair/right :the xyz.pair/right :as text)
               (assert (pair:1 :pair/left "a" :pair/right "a"))
               (assert (pair:2 :pair/left "a" :pair/right "b"))
               (concept :pair/same :the xyz.pair/same :as {:left text})
               (rule (deduce (?p :pair/same {:left ?l}))
                 (?p :pair/left ?l :pair/right ?r)
                 (?l = ?r))
               (concept :pair/other :the xyz.pair/other :as {:left text})
               (rule (deduce (?p :pair/other {:left ?l}))
                 (?p :pair/left ?l :pair/right ?r)
                 (unless (?l = ?r)))"#,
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
    assert_eq!(
        report(
            &mut notebook,
            "(select (?p :pair/left ?l)
               (?p :pair/right ?r)
               (unless (?l = ?r)))"
        )
        .await?,
        vec![r#"(pair:2 :pair/left "a")"#]
    );
    Ok(())
}

/// `position` makes the key of an entry between two others, so
/// an entry written between two sorts between them.
#[dialog_common::test]
async fn it_places_an_entry_between_two_with_dialog_position() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            r#"{COLLECTIONS}
               (concept :block/insert :the xyz.block/insert
                 :as {{:block entity :notebook entity :after text :before text}})
               (induce {{:when   #{{(_ :block/insert! {{:block ?x :notebook ?b :after ?lo :before ?hi}})
                                    ({{:member ?x :after ?lo :before ?hi}} position ?at)}}
                        :assert #{{(?b :notebook/entry* {{?at ?x}})}}}})
               (concept :block/between :the xyz.block/between :as {{:at text}})
               (rule (deduce (?x :block/between* {{:at ?k}}))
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
            r#"(concept :todo/list :the xyz.todo/list :as entity)
               (concept :todo/text :the xyz.todo/text :as text)
               (concept :todo/tag :the xyz.todo/tag :as text)
               (concept :todo/add :the xyz.todo/add :as {:list entity :text text})
               (induce {:when   #{(?c :todo/add! {:list ?l :text ?x})}
                        :assert #{(?c :todo/list ?l :todo/text ?x)}})"#,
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
            r#"(induce {:when   #{({:relation :xyz.todo/add :payload {:list list:home :text "Buy milk"}}
                                   entity-from ?t)}
                        :assert #{(?t :todo/tag "made")}})"#,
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
            r#"(assert (todo:9 :todo/add! {:list list:home :text "first"}))
               (assert (todo:9 :todo/add! {:list list:home :text "second"}))"#,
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
            r#"(concept :todo/request :the xyz.todo/request :as entity)
                       (induce {:when   #{(?t :todo/request ?l)}
                                :assert #{(?t :todo/add! {:list ?l :text "fourth"})}
                                :retract #{(?t :todo/request ?l)}})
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
            r#"(concept :todo/list :the xyz.todo/list :as entity)
        (concept :todo/text :the xyz.todo/text :as text)
        (concept :todo/add :the xyz.todo/add :as {:list entity :text text})
        (concept :todo/request :the xyz.todo/add :as {:list entity :text text})
        (concept :todo/stored :the xyz.todo/add :as {:list entity :text text})
        (induce {:when   #{(?c :todo/add! {:list _ :text ?x})}
                 :assert #{(?c :todo/text ?x)}})
        (assert (todo:1 :todo/list list:home))"#,
        )
        .await?;
    for (written, expected) in [
        (
            r#"(assert (todo:9 :todo/request {:list list:home :text "direct"} :in :channel))"#,
            "direct",
        ),
        (
            r#"(induce {:when   #{(?t :todo/list ?l)}
                        :assert #{(?t :todo/request {:list ?l :text "rule"} :in :channel)}
                        :retract #{(?t :todo/list ?l)}})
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
    for written in [
        "(rule (deduce (?t :todo/add! {:list ?l :text \"d\"})) (?t :todo/list ?l))",
        "(rule (deduce (?t :todo/add! {:list ?l :text \"d\"})) (?t :todo/list ?l) ({:relation :xyz.todo/add :payload {:list ?l :text \"d\"}} entity-from ?t))",
        "(rule (deduce (?t :todo/request {:list ?l :text \"d\"} :in :channel)) (?t :todo/list ?l))",
        "(rule (deduce (?t :todo/request! {:list ?l :text \"d\"})) (?t :todo/list ?l))",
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
    for selector in ["claim-one", "claim-many"] {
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

/// A deduction, `deduce` or a concept, concludes into no channel. One that
/// does,
/// the default `:channel` or a named one, through `:in` or through a `!`
/// name (a claim declared in the channel, until a claim came to say no
/// layer, decision A' of 2026-12-20), is refused at the check, `Error::Concluded`,
/// as is one whose layer the body binds to a text, `Error::Refused`; into any
/// other layer it runs (`derived_layers.rs`). Nothing is installed. An inductive rule may
/// say where what it asserts goes: one asserting into `channel:outbox`
/// is accepted and runs.
#[dialog_common::test]
async fn it_refuses_a_deduction_concluding_into_a_channel_and_takes_an_induction() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :doc/title :the xyz.doc/title :as text)
        (concept :mail/body :the xyz.mail/body :as text)
        (concept :mail/queued :the xyz.mail/queued :as text)
        (concept :mail/note :the xyz.mail/note :as {:text text})
        (concept :mail/card :the xyz.mail/card :as {:text text})
        (concept :mail/kept :the xyz.mail/kept :as text)
        (concept :doc/layer :the xyz.doc/layer :as entity)
        (assert (doc:1 :doc/title "hello"))"#,
        )
        .await?;
    let before = notebook.branch.revision();
    for written in [
        "(rule (deduce (?d :mail/body ?t :in :channel)) (?d :doc/title ?t))",
        "(rule (deduce (?d :mail/body ?t :in channel:outbox)) (?d :doc/title ?t))",
        "(rule (deduce (?d :mail/queued! ?t)) (?d :doc/title ?t))",
        "(rule (deduce (?d :mail/note! {:text ?t})) (?d :doc/title ?t))",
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
    // Nor where the premises bind its layer to what is none.
    let misplaced = "(rule (deduce (?d :mail/body ?t :in ?t)) (?d :doc/title ?t))";
    let result = notebook.submit(misplaced).await;
    assert!(
        matches!(
            result.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Refused(why))) if why.contains("?t")
        ),
        "{result:?}"
    );
    assert_eq!(notebook.branch.revision(), before, "nothing is installed");
    // A concept concludes into a channel no more than a `deduce` does.
    let placed = notebook
        .submit("(rule (deduce (?d :mail/card {:text ?t} :in channel:outbox)) (?d :doc/title ?t))")
        .await;
    assert!(
        matches!(
            placed.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Concluded(_)))
        ),
        "{placed:?}"
    );
    assert_eq!(notebook.branch.revision(), before, "nothing is installed");
    // An induction says where it writes: into a named channel, it runs.
    let (_, diagnostics) = notebook
        .submit(
            "(induce {:when   #{(?d :doc/title ?t)}
                          :assert #{(?d :mail/body ?t :in channel:outbox)}})",
        )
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
    let claims = r#"(concept :k/lvl :the xyz.k/lvl :as [:low :mid :high])
        (concept :k/d :the xyz.k/d :as [:low :mid :high])
        (concept :k/raw :the xyz.k/raw :as keyword)
        (concept :k/name :the xyz.k/name :as text)
        (concept :k/ref :the xyz.k/ref :as entity)"#;
    let lvl = "(select (?t :k/lvl ?v))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(claims).await?;
    notebook
        .submit("(assert (x:1 :k/raw :huge)) (assert (x:1 :k/name \"n\"))")
        .await?;
    for (text, variable, bound) in [
        (
            "(induce {:when   #{(?t :k/raw ?r)
                                (?l = ?r)}
                      :assert #{(?t :k/lvl ?l)}})",
            "?l",
            "keyword",
        ),
        (
            "(induce {:when   #{(?t :k/raw ?r)
                                ({:relation :xyz.k/raw :payload ?r} entity-from ?l)}
                      :assert #{(?t :k/lvl ?l)}})",
            "?l",
            "entity",
        ),
        (
            "(rule (deduce (?t :k/d ?l)) (?t :k/raw ?l))",
            "?l",
            "keyword",
        ),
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
        .submit(
            "(induce {:when   #{(?t :k/raw ?r)
                                    (?l = :mid)
                                    (unless (?t :k/lvl ?l))}
                          :assert #{(?t :k/lvl ?l)}})",
        )
        .await?;
    assert_eq!(report(&mut notebook, lvl).await?, vec!["(x:1 :k/lvl :mid)"]);
    // Tied to a variable read through the listing: taken.
    notebook
        .submit("(rule (deduce (?t :k/d ?l)) (?t :k/lvl ?m) (?l = ?m))")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :k/d ?v))").await?,
        vec!["(x:1 :k/d :mid)"]
    );
    // The type mismatch says its article.
    let mistyped = notebook
        .submit(
            "(induce {:when   #{(?t :k/name ?n)}
                          :assert #{(?t :k/ref ?n)}})",
        )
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
    let document = r#"(concept :todo/title :the xyz.todo/title :as text)
                      (concept :todo/row :the app.todo/row :as {:html any})
                      (assert (todo:1 :todo/title "Buy milk"))
                      (view/html (?t :todo/row ?row) (?t :todo/title ?title) (?row = [:li ?title]))
                      (select (?t :todo/row {:html ?row}))"#;
    let mut notebook = Notebook::open().await?;
    let (rows, diagnostics) = notebook.submit(document).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(rows, vec![r#"(todo:1 :todo/row {:html [:li "Buy milk"]})"#]);
    let checked = dialog_notation::compiler::check(
        &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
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
/// | names and command flags `todo`, `todo/add`, `todo/complete`, `list/archive` | the seven declarations whole: claims `todo/list`, `todo/text`, `todo/state`, commands `todo/add`, `todo/complete`, `list/archive` (claims sent by their `!` names), concept `todo/pending` |
/// | `todo` described "Something to do, on a list." | the claim `todo/list` carries that comment whole |
/// | `todo` entity `t` | `todo/pending` entity `t` |
/// | `todo` lines `xyz.todo/{list,text,state}`, one, no layer | the three claims' attribute, cardinality one, no layer, descriptor; `todo/pending` lines `xyz.todo/{text,state}` |
/// | `todo` one descriptor | `todo/pending` one concept descriptor, `concept.todo/pending` |
/// | `todo/add` described "Adding a to-do, to a list." | the command `todo/add` carries it |
/// | `todo/add` no entity | a command is a claim: its invocation's entity is derived, no head names one |
/// | `todo/add` lines `xyz.todo.add/{list,text}`, one, channel | `todo/add` one attribute `xyz.todo/add`, payload `{:list entity :text text}`, cardinality one, sent as `todo/add!` in the channel |
/// | `todo/add` one descriptor | `todo/add` its attribute descriptor |
/// | a line described by the comment above it | `it_gives_a_concepts_optional_keyed_and_described_lines_as_data` |
/// | a line with no cardinality written reads `many` | a line's cardinality is its claim's: a starred claim reads `many`, same test, the positional line |
#[dialog_common::test]
async fn it_gives_what_a_document_declares_as_data() -> Result<()> {
    use dialog_notation::{
        Concept, Declaration, DeclarationSource, DeclaredClaim, Line, Segment, StoredClaim,
        phase::Claim,
    };
    let text = include_str!("fixtures/todo.clj");
    let checked = dialog_notation::compiler::check(&dialog_notation::Analyzer::new()?, text);
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    let (_, written) = dialog_notation::parse_written(text)?;
    let source = |at: usize| DeclarationSource {
        index: at,
        span: written.span(&[Segment::Item(at)]),
    };
    let mut expected = Vec::new();
    for (at, (name, kind, attr, layer, description, written_form, descriptor)) in [
        ("todo/list", "entity", "xyz.todo/list", "", Some("Something to do, on a list. A concept is one attribute: its relation and\ntype, and the attribute it is kept as; one value a to-do."), "(concept :todo/list :the xyz.todo/list :as entity)", json!({"the": "xyz.todo/list", "as": "entity:"})),
        ("todo/text", "text", "xyz.todo/text", "", None, "(concept :todo/text :the xyz.todo/text :as text)", json!({"the": "xyz.todo/text", "as": "text:"})),
        ("todo/state", "[:open :done]", "xyz.todo/state", "", None, "(concept :todo/state :the xyz.todo/state :as [:open :done])", json!({"the": "xyz.todo/state", "as": "entity:"})),
        // A command is a claim in no layer, sent by its `!` name (R46);
        // its descriptor names no layer.
        ("todo/add", "{:list entity :text text}", "xyz.todo/add", "", Some("Adding a to-do, to a list."), "(concept :todo/add :the xyz.todo/add :as {:list entity :text text})", json!({"the": "xyz.todo/add"})),
        ("todo/complete", "{:list entity :text text}", "xyz.todo/complete", "", Some("Completing one, found by its list and its text."), "(concept :todo/complete :the xyz.todo/complete :as {:list entity :text text})", json!({"the": "xyz.todo/complete"})),
        ("list/archive", "{:list entity}", "xyz.list/archive", "", Some("Archiving a list."), "(concept :list/archive :the xyz.list/archive :as {:list entity})", json!({"the": "xyz.list/archive"})),
    ].into_iter().enumerate() {
        assert_eq!(source(at).span.and_then(|span| span.text(text)), Some(written_form));
        let canonical = format!("(concept :{name} :the {attr} :as {kind}{layer})");
        let claim = Claim::read(&dialog_notation::parse(&canonical)?[0])
            .map_err(|(_, why)| why)?;
        expected.push(Declaration::Claim(DeclaredClaim {
            stored: Box::new(StoredClaim::of(&claim)?),
            claim,
            description: description.map(str::to_string),
            source: source(at),
            descriptor: serde_json::from_value(descriptor)?,
        }));
    }
    // The claim the concept concludes, declared just above it.
    let written_form = "(concept :todo/pending :the xyz.todo/pending :as {:text text})";
    assert_eq!(
        source(9).span.and_then(|span| span.text(text)),
        Some(written_form)
    );
    let claim = Claim::read(&dialog_notation::parse(written_form)?[0]).map_err(|(_, why)| why)?;
    expected.push(Declaration::Claim(DeclaredClaim {
        stored: Box::new(StoredClaim::of(&claim)?),
        claim,
        description: None,
        source: source(9),
        descriptor: serde_json::from_value(json!({"the": "xyz.todo/pending"}))?,
    }));
    expected.push(Declaration::Concept(Concept {
        source: source(10),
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
                layer: Some("memory".into()),
                key: None,
                description: None,
                parameter_name: Some("text".into()),
                descriptor: Some(serde_json::from_value(
                    json!({"the": "xyz.todo/text", "as": "text:", "in": "memory:"}),
                )?),
            },
            Line {
                attribute: "xyz.todo/state".into(),
                of: Syntax::Variable("t".into()),
                is: dialog_notation::parse(":open")?.remove(0),
                kind: Some(dialog_notation::parse(":entity")?.remove(0)),
                cardinality: Some("one".into()),
                optional: false,
                layer: Some("memory".into()),
                key: None,
                description: None,
                parameter_name: None,
                descriptor: Some(serde_json::from_value(
                    json!({"the": "xyz.todo/state", "as": "entity:", "in": "memory:"}),
                )?),
            },
        ],
        descriptors: vec![serde_json::from_value(
            json!({"with": {"pending": {"the": "xyz.todo/pending"}}}),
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
        let checked = dialog_notation::compiler::check(&dialog_notation::Analyzer::new()?, text);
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
            layer: Some("memory".into()),
            key: None,
            description: None,
            parameter_name: None,
            descriptor: Some(serde_json::from_value(descriptor)?),
        })
    };
    let claims = "(concept :t/title :the xyz.t/title :as text)
        (concept :t/due :the xyz.t/due :as text)\n";
    let title = |described: Option<&str>| -> Result<Line> {
        Ok(Line {
            description: described.map(str::to_string),
            parameter_name: Some("title".into()),
            ..line(
                "xyz.t/title",
                var("x"),
                json!({"the": "xyz.t/title", "as": "text:", "in": "memory:"}),
            )?
        })
    };
    let due = |described: Option<&str>| -> Result<Line> {
        let mut due = Line {
            description: described.map(str::to_string),
            parameter_name: Some("due".into()),
            ..line(
                "xyz.t/due",
                var("d"),
                json!({"the": "xyz.t/due", "as": "text:", "optional": true, "in": "memory:"}),
            )?
        };
        // A field a read may find missing.
        due.optional = true;
        Ok(due)
    };
    let card = json!({"with": {"card": {"the": "xyz.t/card"}}});

    // Optional in the head and the premise, each part described.
    let described = concept(&format!(
        "{claims}(concept :t/card :the xyz.t/card :as {{:title text :due (option text)}})
; A card, its due date where one is.
(rule (deduce (?t :t/card {{:title ?x :due (option ?d)}}))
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
    assert_eq!(described.source.index, 3);

    // Optional in one fact of several relations, nothing described.
    let inline = concept(&format!(
        "{claims}(concept :t/card :the xyz.t/card :as {{:due (option text) :title text}})
                 (rule (deduce (?t :t/card {{:title ?x :due (option ?d)}}))
  (?t :t/title ?x :t/due (option ?d)))"
    ))?;
    assert_eq!(
        inline,
        Concept {
            source: inline.source,
            name: "t/card".into(),
            description: None,
            entity: Some("t".into()),
            fields: vec![
                ("title".into(), var("x")),
                (
                    "due".into(),
                    dialog_notation::parse("(option ?d)")?.remove(0)
                ),
            ],
            lines: vec![title(None)?, due(None)?],
            descriptors: vec![serde_json::from_value(card)?],
        }
    );

    // A positional collection, read by its key.
    let keyed = concept(
        "(concept :n/at :the xyz.n.at :as {position entity})
(concept :n/placed :the demo.n/placed :as {:at text :block entity})
(rule (deduce (?n :n/placed* {:at ?k :block ?b})) (?n :n/at* {?k ?b}))",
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
                // The entry's value, the field `block`; its key is `key`.
                is: var("b"),
                kind: Some(dialog_notation::parse(":entity")?.remove(0)),
                cardinality: Some("many".into()),
                optional: false,
                layer: Some("memory".into()),
                key: Some(Key {
                    term: var("k"),
                    by: "position".into(),
                    parameter_name: Some("at".into()),
                }),
                description: None,
                parameter_name: Some("block".into()),
                descriptor: Some(serde_json::from_value(json!({
                    "the": {"domain": "xyz.n.at", "keyed": "sequence"},
                    "cardinality": "many",
                    "in": "memory:",
                    "as": "entity:"
                }))?),
            }],
            descriptors: vec![serde_json::from_value(
                json!({"with": {"placed": {"the": "demo.n/placed", "cardinality": "many"}}}),
            )?],
        }
    );
    Ok(())
}

/// The to-dos the write tests below start from: two, each with all
/// three fields, and a command that names one to drop.
const DROPPABLE: &str = r#"(concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/state :the xyz.todo/state :as [:open :done])
    (concept :todo/list :the xyz.todo/list :as entity)
    (concept :todo/item :the xyz.todo/item :as {:list entity :state [:done :open] :title text})
    (rule (deduce (?t :todo/item {:title ?title :state ?s :list ?l}))
      (?t :todo/title ?title)
      (?t :todo/state ?s)
      (?t :todo/list ?l))
    (concept :todo/drop :the xyz.todo/drop :as {:subject entity})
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
                if why.starts_with("(?t :todo/")
                    && why.contains("is written once and leaves its entity open")),
            "{text}: {refused:?}"
        );
        assert_eq!(droppable(&mut notebook).await?, before, "{text}");
    }
    Ok(())
}

/// A to-do replaced in one round: a rule retracts the facts of its
/// record, every field named, and another asserts them changed. What
/// both write holds afterwards (#863): finishing leaves the title, the
/// list and the state `:done`, and a rename to the title it had leaves
/// the to-do as it was.
#[dialog_common::test]
async fn it_replaces_a_record_by_retracting_it_and_asserting_it_changed() -> Result<()> {
    let replace = r#"(concept :todo/finish :the xyz.todo/finish :as {:subject entity})
        (concept :todo/rename :the xyz.todo/rename :as {:subject entity :title text})
        (induce {:when    #{(_ :todo/finish! {:subject ?t})
                            (?t :todo/item {:title ?title :state ?s :list ?l})}
                 :retract #{(?t :todo/title ?title :todo/state ?s :todo/list ?l)}})
        (induce {:when   #{(_ :todo/finish! {:subject ?t})
                           (?t :todo/item {:title ?title :state ?s :list ?l})}
                 :assert #{(?t :todo/title ?title :todo/state :done :todo/list ?l)}})
        (induce {:when    #{(_ :todo/rename! {:subject ?t :title ?new})
                            (?t :todo/item {:title ?title :state ?s :list ?l})}
                 :retract #{(?t :todo/title ?title :todo/state ?s :todo/list ?l)}})
        (induce {:when   #{(_ :todo/rename! {:subject ?t :title ?new})
                           (?t :todo/item {:title ?title :state ?s :list ?l})}
                 :assert #{(?t :todo/title ?new :todo/state ?s :todo/list ?l)}})"#;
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
            r#"(concept :item/title :the xyz.item/title :as text)
               (concept :item/tag :the xyz.item/tag :as text)
               (concept :item/retag :the xyz.item/retag :as {:subject entity :from text :to text})
               (induce {:when    #{(_ :item/retag! {:subject ?t :from ?from :to ?to})
                                   (?t :item/title ?title :item/tag* ?from)}
                        :retract #{(?t :item/title ?title :item/tag* ?from)}})
               (induce {:when   #{(_ :item/retag! {:subject ?t :from ?from :to ?to})
                                  (?t :item/title ?title :item/tag* ?from)}
                        :assert #{(?t :item/title ?title :item/tag* ?to)}})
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
             (induce {{:when    #{{(_ :todo/drop! {{:subject ?t}})}}
                      :retract #{{(?t :todo/state :open)}}}})"
        ))
        .await?;
    ruled.submit("(:todo/drop! {:subject todo:1})").await?;
    assert_eq!(droppable(&mut ruled).await?, kept);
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
            r#"(concept :todo/title :the xyz.todo/title :as text)
               (concept :todo/state :the xyz.todo/state :as [:open :done])
               (concept :todo/list :the xyz.todo/list :as entity)
               (concept :todo/tag :the xyz.todo/tag :as text)
               (concept :todo/item :the xyz.todo/item :as {:list entity :state [:done :open] :title text})
               (rule (deduce (?i :todo/item {:list ?l :title ?t :state ?s}))
                 (?i :todo/title ?t)
                 (?i :todo/state ?s)
                 (?i :todo/list ?l))

               (concept :todo/add :the xyz.todo/add :as {:todo entity :list entity :title text})
               (concept :todo/complete :the xyz.todo/complete :as {:todo entity})

               (induce {:when   #{(_ :todo/add! {:todo ?i :list ?l :title ?t})}
                        :assert #{(?i :todo/list ?l :todo/title ?t :todo/state :open)}})

               (induce {:when   #{(_ :todo/complete! {:todo ?i})}
                        :assert #{(?i :todo/state :done)}})"#,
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

/// An elector in a concept's head chooses one of a field's claims. Over
/// a listed type, `min` and `max` rank by the listing, written least
/// first: `min` is the one listed first, `max` the one listed last. A
/// starred claim adds a claim with each write and displaces none, so the
/// read gives the least or the greatest of what is held. A concept with
/// no elector chooses nothing: the read gives every claim. The elector
/// written on a premise's value is
/// `it_elects_by_the_elector_on_a_premise_as_the_head_does`.
#[dialog_common::test]
#[ignore = "waits for A2 (ranked order): `min` and `max` over a listed type are refused until a ranking by the listing is written (#1195)"]
async fn it_elects_a_claim_by_the_elector_in_a_concepts_head() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            "(concept :account/status :the xyz.account/status
               :as [:suspended :active :registered :archived])
             (concept :account/least :the xyz.account/least :as {:status any})
             (rule (deduce (?a :account/least {:status (min ?s)})) (?a :account/status* ?s))
             (concept :account/latest :the xyz.account/latest :as {:status any})
             (rule (deduce (?a :account/latest {:status (max ?s)})) (?a :account/status* ?s))
             (rule (deduce (?a :account/statuses* {:status ?s})) (?a :account/status* ?s))",
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    // Written so that neither the first write nor the last is the least
    // or the greatest: the elector ranks by the listing, not by when.
    for status in [":active", ":suspended", ":archived", ":registered"] {
        notebook
            .submit(&format!("(assert (acct:1 :account/status* {status}))"))
            .await?;
    }
    assert_eq!(
        report(&mut notebook, "(select (?a :account/least {:status ?s}))").await?,
        vec!["(acct:1 :account/least {:status :suspended})"]
    );
    assert_eq!(
        report(&mut notebook, "(select (?a :account/latest {:status ?s}))").await?,
        vec!["(acct:1 :account/latest {:status :archived})"]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (?a :account/statuses* {:status ?s}))"
        )
        .await?,
        vec![
            "(acct:1 :account/statuses* {:status :active})",
            "(acct:1 :account/statuses* {:status :archived})",
            "(acct:1 :account/statuses* {:status :registered})",
            "(acct:1 :account/statuses* {:status :suspended})",
        ]
    );
    Ok(())
}

/// An elector on the value of a concept's premise, `(?a :account/status*
/// (min ?s))`, is accepted, its member typed by the claim the premise reads,
/// and elects as the head's does: one row an account. Before, a member typed by
/// a claim narrower than `entity` was typed `entity` and the concept refused,
/// `Error::Mistyped`. A rule writing the elected value where text stands is
/// refused so, and the concepts answer after it as they did before it. Over a
/// listing of cases both are refused (`unranked_listing.rs`).
#[dialog_common::test]
async fn it_elects_by_the_elector_on_a_premise_as_the_head_does() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            "(concept :account/status :the xyz.account/status
               :as entity)
             (concept :account/standing :the xyz.account/standing :as {:status entity})
             (rule (deduce (?a :account/standing {:status ?s})) (?a :account/status* ?s-each) (?s = (min ?s-each)))
             (concept :account/topmost :the xyz.account/topmost :as {:status entity})
             (rule (deduce (?a :account/topmost {:status ?s})) (?a :account/status* ?s-each) (?s = (max ?s-each)))
             (concept :account/least :the xyz.account/least :as {:status any})
             (rule (deduce (?a :account/least {:status (min ?s)})) (?a :account/status* ?s))
             (concept :account/latest :the xyz.account/latest :as {:status any})
             (rule (deduce (?a :account/latest {:status (max ?s)})) (?a :account/status* ?s))",
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    for status in [":active", ":suspended", ":archived", ":registered"] {
        notebook
            .submit(&format!("(assert (acct:1 :account/status* {status}))"))
            .await?;
    }
    notebook
        .submit("(assert (acct:2 :account/status* :registered))")
        .await?;
    let elect = async |notebook: &mut Notebook, premise: &str, head: &str| -> Result<()> {
        let elected = report(
            notebook,
            &format!("(select (?a :{premise} {{:status ?s}}))"),
        )
        .await?;
        let chosen = report(notebook, &format!("(select (?a :{head} {{:status ?s}}))")).await?;
        assert_eq!(elected.len(), 2, "one row an account: {elected:?}");
        assert_eq!(
            elected,
            chosen
                .iter()
                .map(|row| row.replace(head, premise))
                .collect::<Vec<_>>(),
            "{premise} elects as {head} does"
        );
        assert!(
            elected.contains(&format!("(acct:2 :{premise} {{:status :registered}})")),
            "{elected:?}"
        );
        Ok(())
    };
    elect(&mut notebook, "account/standing", "account/least").await?;
    elect(&mut notebook, "account/topmost", "account/latest").await?;
    let note = "(concept :account/note :the xyz.account/note :as text)
                (rule (deduce (?a :account/note ?s)) (?a :account/status* ?s-each) (?s = (min ?s-each)))";
    let refused = notebook.submit(note).await;
    assert!(
        matches!(
            refused
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Mistyped(mistyped)))
                if mistyped.variable == "?s-each" && mistyped.declared == "text"
        ),
        "{refused:?}"
    );
    elect(&mut notebook, "account/standing", "account/least").await?;
    Ok(())
}

/// An elector on a premise's value over a `keyword` claim, `(?a
/// :badge/tag* (min ?k))`, is accepted and runs as one over an entity
/// does: the member is typed `keyword`, the claim's, where before it
/// was taken for `entity` and the concept refused, `Error::Mistyped`.
/// Each account answers once, with the claim the head's elector chooses.
#[dialog_common::test]
async fn it_elects_by_the_elector_on_a_premise_over_a_keyword() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            "(concept :badge/tag :the xyz.badge/tag :as keyword)
             (concept :badge/first :the xyz.badge/first :as {:tag keyword})
             (rule (deduce (?a :badge/first {:tag ?k})) (?a :badge/tag* ?k-each) (?k = (min ?k-each)))
             (concept :badge/least :the xyz.badge/least :as {:tag any})
             (rule (deduce (?a :badge/least {:tag (min ?k)})) (?a :badge/tag* ?k))",
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    for (account, tag) in [
        ("acct:1", ":gold"),
        ("acct:1", ":bronze"),
        ("acct:2", ":silver"),
    ] {
        notebook
            .submit(&format!("(assert ({account} :badge/tag* {tag}))"))
            .await?;
    }
    let first = report(&mut notebook, "(select (?a :badge/first {:tag ?k}))").await?;
    let least = report(&mut notebook, "(select (?a :badge/least {:tag ?k}))").await?;
    assert_eq!(first.len(), 2, "one row an account: {first:?}");
    assert_eq!(
        first,
        least
            .iter()
            .map(|row| row.replace("badge/least", "badge/first"))
            .collect::<Vec<_>>()
    );
    assert!(
        first.contains(&"(acct:2 :badge/first {:tag :silver})".to_string()),
        "{first:?}"
    );
    Ok(())
}

/// A member a read that elects binds and another read binds optionally,
/// `(?a :pref/tag* ?s-each) (?s = (min ?s-each)) (?a :pref/note (option ?s))`, is always
/// there, as one read requires it. A claim declaring it optional takes
/// it, and the concept is accepted.
#[dialog_common::test]
async fn it_keeps_an_elected_members_optional_read() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            "(concept :pref/tag :the xyz.pref/tag :as text)
             (concept :pref/note :the xyz.pref/note :as text)
             (concept :pref/first :the xyz.pref/first :as {:s (option text)})
             (rule (deduce (?a :pref/first {:s ?s}))
               (?a :pref/tag* ?s-each) (?s = (min ?s-each)) (?a :pref/note (option ?s)))",
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// A relation a macro's use declares, by a concept, is declared when
/// that form is expanded. A rule of the same document that reads it
/// above the use reads it as one below the use does, so the two orders
/// answer the same. A relation no form ever declares is refused once,
/// `Error::Undeclared`, saying what is missing, and nothing is written.
#[dialog_common::test]
async fn it_reads_a_name_the_document_declares_after_it_once_declared() -> Result<()> {
    let kind = "(deduce {:when #{(?form :syntax-form `(app/memo-kind ?name))}
                 :assert #{(?form :syntax-expansion* `(concept ?name :the xyz.memo/note :as {:text text}))
                           (?form :syntax-expansion* `(rule (deduce (?t ?name {:text ?x})) (?t :memo/text ?x)))}} @name :app/memo-kind)";
    let rule = "(rule (deduce (?t :out/v ?x)) (?t :memo/note {:text ?x}))";
    let declare = "(app/memo-kind :memo/note)";
    let open = || async {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                r#"(concept :memo/text :the xyz.memo/text :as text)
                   (concept :out/v :the xyz.out/v :as text)
                   (assert (x:1 :memo/text "the concept's"))"#,
            )
            .await?;
        anyhow::Ok(notebook)
    };
    for order in [[kind, rule, declare], [kind, declare, rule]] {
        let mut notebook = open().await?;
        notebook.submit(&order.join("\n")).await?;
        assert_eq!(
            report(&mut notebook, "(select (?t :out/v ?x))").await?,
            vec![r#"(x:1 :out/v "the concept's")"#],
            "{order:?}"
        );
    }
    // Never declared: one refusal, in the author's terms, and nothing
    // written.
    let mut notebook = open().await?;
    let claims = "(concept :memo/text :the xyz.memo/text :as text)
                  (concept :out/v :the xyz.out/v :as text)";
    let checked = driven::check(
        &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        &[claims, kind, rule].join("\n"),
    )
    .await?;
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [refused]
            if matches!(&refused.refusal, Some(Error::Undeclared(name)) if name == ":memo/note")),
        "{refusals:?}"
    );
    let refused = notebook
        .submit(&[kind, rule].join("\n"))
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Undeclared(name))) if name == ":memo/note"),
        "{refused:?}"
    );
    assert!(
        report(&mut notebook, "(select (?t :out/v ?x))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// A name under the notation's namespace is `Reserved` wherever a
/// document writes it, as the relation of a deduction's head, of a read
/// in a select and of a write, so no document concludes, reads or
/// writes what the notation writes itself. Nothing is written by a
/// refusal, and what was there answers as before.
#[dialog_common::test]
async fn it_refuses_a_relation_the_notation_names() -> Result<()> {
    let list = r#"(concept :list/name :the xyz.list/name :as text)
        (concept :list/label :the xyz.list/label :as {:name text})
        (rule (deduce (?l :list/label {:name ?n})) (?l :list/name ?n))
        (assert (list:1 :list/name "real"))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(list).await?;
    let labelled = report(&mut notebook, "(select (?l :list/label {:name ?n}))").await?;
    assert_eq!(labelled, vec![r#"(list:1 :list/label {:name "real"})"#]);
    for (text, name) in [
        (
            r#"(rule (deduce (?l :dialog.n.c.abcdefghijklmnopqrstuvwxyz/is "forged")) (?l :list/name ?n))"#,
            "dialog.n.c.abcdefghijklmnopqrstuvwxyz/is",
        ),
        (
            r#"(rule (deduce (?l :dialog.n/x "forged")) (?l :list/name ?n))"#,
            "dialog.n/x",
        ),
        (
            "(select (?e :dialog.n.c.abcdefghijklmnopqrstuvwxyz/is ?v))",
            "dialog.n.c.abcdefghijklmnopqrstuvwxyz/is",
        ),
        (
            r#"(assert (foo:1 :dialog.n.report.q/x "forged"))"#,
            "dialog.n.report.q/x",
        ),
    ] {
        let before = notebook.branch.revision();
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Reserved(said))) if said == name),
            "{text}: {refused:?}"
        );
        assert_eq!(notebook.branch.revision(), before, "{text}");
    }
    assert_eq!(
        report(&mut notebook, "(select (?l :list/label {:name ?n}))").await?,
        labelled
    );
    Ok(())
}

/// A concept a macro's use declares, the macro a rule about syntax in
/// the agreed spelling, is read by a concept below it, as by a select,
/// and by one above it: the two answer the same.
#[dialog_common::test]
async fn it_reads_a_concept_a_macro_declares_above_a_concept() -> Result<()> {
    let kind = "(concept :memo/text :the xyz.memo/text :as text)
        (concept :memo/note :the xyz.memo/note :as text)
        (deduce {:when #{(?form :syntax-form `(app/memo-kind ?name))}
                 :assert #{(?form :syntax-expansion* `(rule (deduce (?t ?name ?x)) (?t :memo/text ?x)))}} @name :memo-kind)";
    let card = "(concept :memo/card :the xyz.memo/card :as {:text any})
                (rule (deduce (?t :memo/card {:text ?x})) (?t :memo/note ?x))";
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

/// A head whose variable no premise binds is refused naming the
/// variable as the author wrote it, not the rule's identity or the field
/// Dialog-DB names it by: in a concept's head and in a write's.
#[dialog_common::test]
async fn it_says_an_unbound_head_variable_as_the_author_wrote_it() -> Result<()> {
    let claims = "(concept :x/in :the xyz.in/w :as text)
        (concept :x/out :the xyz.out/v :as text)";
    for text in [
        format!(
            "{claims} (concept :x/shown :the demo.x/shown :as {{:v any}})
                          (rule (deduce (?t :x/shown {{:v ?z}})) (?t :x/in ?w))"
        ),
        format!(
            "{claims} (induce {{:when   #{{(?t :x/in ?w)}}
                                :assert #{{(?t :x/out ?z)}}}})"
        ),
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

/// A name the notation writes itself is refused as `Reserved` at every
/// public way in: read into a tree, and checked whole or form by form,
/// said as the document wrote it.
#[dialog_common::test]
async fn it_refuses_a_name_the_notation_writes_at_every_way_in() -> Result<()> {
    use dialog_notation::compiler::{check, check_forms};
    use dialog_notation::{Analyzer, Syntax, read};
    for name in [
        "dialog.n.c/label",
        "dialog.n.select",
        "dialog.n.c.abcdefghijklmnopqrstuvwxyz",
    ] {
        for form in read(name)? {
            assert!(
                matches!(Syntax::try_from(&form), Err(Error::Reserved(said)) if said == name),
                "{name}"
            );
        }
        let text = format!("(select (?l :{name} ?n))");
        for checked in [
            check(
                &Analyzer::new()?.with_policies(dialog_html::policies()),
                &text,
            ),
            check_forms(
                &Analyzer::new()?.with_policies(dialog_html::policies()),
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

/// A read in a concept's premise, one with an elector, a write and a
/// select name a relation a claim declares: one that names none, an
/// undeclared `memo/note`, a reserved `dialog.n.c/a/b` or a malformed
/// `a.b/c/d`, is refused naming it as written, and none is read as a
/// stored attribute.
#[dialog_common::test]
async fn it_refuses_a_line_that_names_no_attribute_of_a_domain() -> Result<()> {
    for name in ["memo/note", "dialog.n.c/a/b", "a.b/c/d"] {
        for text in [
            format!(
                "(concept :m/card :the demo.m/card :as {{:v any}})
                     (rule (deduce (?t :m/card {{:v ?x}})) (?t :{name} ?x))"
            ),
            format!(
                "(concept :m/card :the demo.m/card :as {{:v any}})
                     (rule (deduce (?t :m/card {{:v (min ?x)}})) (?t :{name} ?x))"
            ),
            format!(
                "(concept :m/card :the demo.m/card :as {{:v any}})
                     (rule (deduce (?t :m/card {{:v ?x}})) (?t :{name} ?each) (?x = (min ?each)))"
            ),
            format!("(assert (x:1 :{name} \"a\"))"),
            format!("(select (?t :{name} ?x))"),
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

/// A name is a name: empty on either side of its `/`, or with two `/`,
/// it declares no concept, claim or deduced relation, and is refused
/// naming it, `Error::InvalidRelation`; nothing is installed.
#[dialog_common::test]
async fn it_declares_nothing_under_a_name_that_is_no_name() -> Result<()> {
    let claim = "(concept :a/v :the xyz.a/v :as text)";
    for name in ["a/", "/a", "a//b", "a/b/"] {
        for text in [
            format!("{claim} (rule (deduce (?t :{name} {{:v ?x}})) (?t :a/v ?x))"),
            format!("(concept :{name} :the xyz.go/subject :as {{:subject entity}})"),
            format!("{claim} (rule (deduce (?t :{name} ?x)) (?t :a/v ?x))"),
        ] {
            let mut notebook = Notebook::open().await?;
            let before = notebook.branch.revision();
            let refused = notebook
                .submit(&text)
                .await
                .map_err(|error| error.downcast::<Error>());
            assert!(
                matches!(&refused, Err(Ok(Error::InvalidRelation(why))) if why.contains(&format!("\"{name}\""))),
                "{text}: {refused:?}"
            );
            assert_eq!(notebook.branch.revision(), before, "{text}");
        }
    }
    Ok(())
}

/// A concept derives a relation of its own from the facts of others:
/// here, the name of the list a to-do is on. It is read with its subject
/// free or bound.
#[dialog_common::test]
async fn it_derives_an_attribute_in_a_concepts_domain() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :list/name :the xyz.list/name :as text)
               (concept :todo/list :the xyz.todo/list :as entity)
               (concept :todo/state :the xyz.todo/state :as [:open :done])
               (concept :todo/home :the xyz.todo/home :as {:name text})
               (rule (deduce (?t :todo/home {:name ?n}))
                 (?t :todo/list ?l)
                 (?l :list/name ?n))
               (assert (list:home :list/name "Home"))
               (assert (todo:1 :todo/list list:home :todo/state :open))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/home {:name ?n}))").await?,
        vec![r#"(todo:1 :todo/home {:name "Home"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (todo:1 :todo/home {:name ?n}))").await?,
        vec![r#"(todo:1 :todo/home {:name "Home"})"#]
    );
    Ok(())
}

const COUNTER: &str = "
    (concept :counter/count :the xyz.counter/count :as natural)
    (concept :counter/increment :the xyz.counter/increment :as {:counter entity})
    (induce {:when   #{(_ :counter/increment! {:counter ?c})
                       (?c :counter/count ?n)
                       ({:of ?n :with 1} math-sum ?m)}
             :assert #{(?c :counter/count ?m)}})";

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
            "(concept :counter/reset :the xyz.counter/reset :as {:counter entity})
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
    use dialog_notation::Step;
    use dialog_notation::compiler::check;
    let declared = "(concept :counter/count :the xyz.counter/count :as natural)
        (concept :counter/increment :the xyz.counter/increment :as {:counter entity})";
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
    let rule = check(&dialog_notation::Analyzer::new()?, COUNTER)
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        })
        .expect("the counting rule");
    notebook.submit(&format!("(uninstall {rule})")).await?;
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
            "(concept :job/done :the xyz.job/done :as text)
             (concept :job/run :the xyz.job/run :as {:job entity})
             (induce {:when   #{(_ :job/run! {:job ?j})}
                      :assert #{(?j :job/done! \"yes\")}})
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
            "(concept :counter/reset :the xyz.counter/reset :as {:counter entity})
             (:counter/reset! {:counter counter:a})",
        )
        .await?;
    assert!(said.is_empty(), "the host serves it: {said:?}");

    let (_, said) = notebook
        .submit(
            "(concept :counter/stop :the xyz.counter/stop :as {:counter entity})
             (:counter/stop! {:counter counter:a})",
        )
        .await?;
    assert!(unread(&said, "xyz.counter/stop"), "{said:?}");

    let (_, said) = notebook
        .submit(
            "(concept :counter/rest :the xyz.counter/rset :as {:counter entity})
             (:counter/rest! {:counter counter:a})",
        )
        .await?;
    assert!(unread(&said, "xyz.counter/rset"), "{said:?}");

    // The same send under an analyzer serving nothing is said so.
    let mut plain = Notebook::open().await?;
    let (_, said) = plain
        .submit(
            "(concept :counter/reset :the xyz.counter/reset :as {:counter entity})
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
            r#"(concept :todo/list :the xyz.todo/list :as entity)
               (concept :list/item :the xyz.list/item :as {:todo entity})
               (rule (deduce (?l :list/item* {:todo ?t})) (?t :todo/list ?l))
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
            r#"(concept :person/name :the io.person/name :as text)
               (concept :contact/email :the io.contact/email :as text)
               (concept :person/author :the io.person/author :as {:email text :name text})
               (rule (deduce (?p :person/author* {:name ?n :email ?e}))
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
            r#"(concept :item/name :the shop.item/name :as text)
               (concept :item/price :the shop.item/price :as natural)
               (assert (item:tea :item/name "Tea" :item/price 4))
               (assert (item:pot :item/name "Pot" :item/price 30))
               (assert (item:cup :item/name "Cup" :item/price 9))

               (concept :shop/offer :the demo.shop/offer :as {:name text :price natural})
               ; What costs less than ten.
               (rule (deduce (?i :shop/offer {:name ?n :price ?p}))
                 (?i :item/name ?n :item/price ?p)
                 (?p < 10))

               (concept :shop/pair :the demo.shop/pair :as {:with entity :total natural})
               (rule (deduce (?a :shop/pair* {:with ?b :total ?t}))
                 (?a :shop/offer {:price (natural ?p)})
                 (?b :shop/offer {:price (natural ?q)})
                 (?p < ?q)
                 ({:of ?p :with ?q} math-sum ?t))"#,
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
            "(concept :todo/text :the xyz.todo/text :as text)
             (concept :a/n :the xyz.a/n :as text)
             (concept :seen/n :the xyz.seen/n :as text)
             (concept :todo/snooze :the xyz.todo/snooze :as {:todo entity})",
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
        Ok(Error::UnknownFormula(..))
    ));

    // A refusal by the analyzer says where the part it is about is.
    let refused = notebook
        .submit("(rule (deduce (?a :seen/n ?n))\n  (?a :a/n ?n)\n  (frobnicate ?a))")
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

               (concept :item/name :the shop.item/name :as text)
               (concept :item/price :the shop.item/price :as natural)
               (concept :stock/count :the shop.stock/count :as natural)

               (concept :shop/offer :the demo.shop/offer :as {:name text :price natural})
               ; What costs less than ten.
               (rule (deduce (?i :shop/offer {:name ?n :price ?p}))
                 (?i :item/name ?n :item/price ?p)
                 (?p < 10))

               (concept :shop/restock :the shop.restock/item :as {:item entity :count natural})

               ; Restocking sets the count.
               (induce {:when   #{(_ :shop/restock! {:item ?i :count ?n})}
                        :assert #{(?i :stock/count ?n)}})

               (concept :shop/dear :the demo.shop/dear :as {:name text})
               (rule (deduce (?i :shop/dear {:name ?n}))
                 (?i :item/name ?n :item/price ?p)
                 (?p > 100))"#,
        )
        .await?;
    let said = report(
        &mut notebook,
        r#"(concept :rule/description :the syntax.meta/description :as text)
           (select (?rule :rule/description ?text))"#,
    )
    .await?;
    assert_eq!(said.len(), 2, "{said:?}");
    assert!(
        said[0].starts_with("(deduce:") && said[1].starts_with("(induce:"),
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

const MOVE: &str = "
    (concept :todo/list :the xyz.todo/list :as entity)
    (concept :todo/move :the xyz.todo/move :as {:todo entity :list entity})";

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
             (induce {{:when   #{{(_ :todo/move! {{:todo ?t :list ?to}})}}
                      :assert #{{(?t :todo/list ?to)}}}})
             (induce {{:when    #{{(_ :todo/move! {{:todo ?t :list ?to}})
                                   (?t :todo/list ?from)}}
                      :retract #{{(?t :todo/list ?from)}}}})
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
             (concept :todo/moved :the xyz.todo/moved :as {{:todo entity :to entity :from entity}})
             (deduce {{:when #{{(_ :todo/move! {{:todo ?t :list ?to}})
               (?t :todo/list ?from)}}
                      :assert #{{(?t :todo/moved! {{:todo ?t :to ?to :from ?from}})}}}})"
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
             (concept :todo/moving :the xyz.todo/moving :as {{:from entity :to entity}})
             (rule (deduce (?t :todo/moving* {{:to ?to :from ?from}}))
               (_ :todo/move! {{:todo ?t :list ?to}})
               (?t :todo/list ?from))
             (induce {{:when   #{{(?t :todo/moving* {{:to ?to}})}}
                      :assert #{{(?t :todo/list ?to)}}}})
             (induce {{:when    #{{(?t :todo/moving* {{:from ?from}})}}
                      :retract #{{(?t :todo/list ?from)}}}})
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
            "(concept :fam/parent :the fam.parent/child :as entity)
             (assert (person:ann :fam/parent* person:bea))
             (assert (person:bea :fam/parent* person:cal))
             (assert (person:cal :fam/parent* person:dee))

             (concept :fam/ancestor :the demo.fam/ancestor :as {:descendant entity})
             (rule (deduce (?a :fam/ancestor* {:descendant ?c}))
               (?a :fam/parent* ?c))
             (rule (deduce (?a :fam/ancestor* {:descendant ?c}))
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
             (concept :list/archive :the xyz.list/archive :as {{:list entity}})
             (induce {{:when   #{{(_ :list/archive! {{:list ?l}})
                                  (?t :todo/list ?l)}}
                      :assert #{{(:todo/complete! {{:todo ?t}})}}}})"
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
            r#"(concept :note/text :the xyz.note/text :as text)
               (concept :note/jot :the xyz.note/jot :as {:text text})
               (induce {:when   #{(_ :note/jot! {:text ?x})
                                  ({:text ?x} entity-from ?n)}
                        :assert #{(?n :note/text ?x)}})"#,
        )
        .await?;
    notebook.submit(r#"(:note/jot! {:text "hi"})"#).await?;
    notebook
        .submit(
            r#"(induce {:when   #{({:text "hi"} entity-from ?n)}
                            :assert #{(?n :note/text "hi")}})"#,
        )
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
                "(select (_ claim-many {:the :xyz.todo/state :of ?t :is ?s}))"
            )
            .await?,
            vec![
                "(xyz.todo {:of todo:1 :state :done})",
                "(xyz.todo {:of todo:1 :state :open})",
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
            r#"(concept :note/about :the xyz.note/about :as any)
               (concept :person/name :the xyz.person/name :as text)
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
        .submit(
            "(concept :note/by :the xyz.note/by :as {:author any})
                 (rule (deduce (?n :note/by* {:author ?who})) (?n :note/about {:author ?who}))",
        )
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
            "(concept :signed/by :the xyz.signed/by :as text)
             (induce {:when   #{(?n :note/about {:author ?who})
                                 (unless (?n :signed/by _))}
                      :assert #{(?n :signed/by ?who)}})",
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
    let rules = "(concept :name/referent :the xyz.name/referent :as entity)
                 (concept :name/first :the xyz.name.first/name :as {:name entity})
                 (concept :name/second :the xyz.name.second/name :as {:name entity})
                 (induce {:when   #{(_ :name/first! {:name ?n})}
                          :assert #{(?n :name/referent concept:a)}})
                 (induce {:when   #{(_ :name/second! {:name ?n})}
                          :assert #{(?n :name/referent concept:b)}})";
    let first = "(:name/first! {:name name:todo})";
    let second = "(:name/second! {:name name:todo})";
    let every = "(select (_ claim-many {:the :xyz.name/referent :of ?n :is ?r}))";

    let mut repointed = Notebook::open().await?;
    repointed.submit(rules).await?;
    repointed.submit(first).await?;
    repointed.submit(second).await?;
    assert_eq!(
        report(&mut repointed, every).await?,
        vec!["(xyz.name {:of name:todo :referent concept:b})"]
    );

    let mut twice = Notebook::open().await?;
    twice.submit(rules).await?;
    twice.submit(&format!("{first}\n{second}")).await?;
    assert_eq!(
        report(&mut twice, every).await?,
        vec![
            "(xyz.name {:of name:todo :referent concept:a})",
            "(xyz.name {:of name:todo :referent concept:b})",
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

/// A kept form is a value, so a query takes it apart by a pattern like any
/// other: the forms that apply a name are the lists that begin with it, with
/// no code that knows what a form is.
#[dialog_common::test]
async fn it_finds_a_kept_form_by_a_pattern_over_its_tree() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let is: AttributeDescriptor = serde_json::from_value(json!({ "the": "syntax.form/is" }))?;
    let mut entities = Vec::new();
    for text in [
        "(todo ?t)",
        "(todo {:state :open :of ?t})",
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

    let found = async |notebook: &mut Notebook, pattern: &str| -> Result<Vec<String>> {
        let select = format!(
            "(concept :form/is :the syntax.form/is :as any) (select (?f :form/is {pattern}))"
        );
        let mut rows = report(notebook, &select).await?;
        rows.sort();
        Ok(rows)
    };
    let kept = [
        "'(todo ?t)",
        "'(todo {:of ?t :state :open})",
        "'(done ?t)",
        "`[todo ?t]",
    ];
    for (pattern, forms) in [
        // Every application of `todo`, whatever it is applied to. The tuple
        // that starts with `todo` applies nothing.
        ("`(todo ... _)", vec![0, 1]),
        // The applications, whatever name they apply.
        ("`(?name ... _)", vec![0, 1, 2]),
        ("`(?name ?part)", vec![0, 1, 2]),
        ("`(todo {:state ?state ... _})", vec![1]),
        ("[_ _]", vec![3]),
        ("`[todo _]", vec![3]),
        // One that is applied to a variable, whatever it is called, is told
        // from others by the symbol the variable is.
        ("'(todo ?t)", vec![0]),
        ("'(todo ?other)", vec![]),
    ] {
        let rows = found(&mut notebook, pattern).await?;
        assert_eq!(rows.len(), forms.len(), "{pattern}: {rows:?}");
        for form in forms {
            let entity = &entities[form];
            assert!(
                rows.iter().any(|row| row.contains(entity)
                    && (form == 3 || row.ends_with(&format!("{})", kept[form])))),
                "{pattern}: {rows:?}"
            );
        }
    }
    Ok(())
}

/// A tuple is `[1 2 3]` where a value stands, and a pattern of it takes a
/// kept one apart. `... ?run` after its items is the ones after them, and
/// `...` alone takes them and binds nothing. It comes back written `[ ]`.
#[dialog_common::test]
async fn it_keeps_a_list_and_takes_it_apart_by_its_first_items() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :note/tags :the xyz.note/tags :as any)
               (concept :note/about :the xyz.note/about :as any)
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
            r#"(concept :note/form :the xyz.note/form :as any)
               (assert (note:1 :note/form '(?t :todo/title "x")))
               (assert (note:2 :note/form '(1 2 3)))
               (assert (note:3 :note/form [1 2 3]))"#,
        )
        .await?;
    // Equal by content where a value stands, and the variable in it is
    // literal: another name is another form.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/form '(?t :todo/title "x")))"#
        )
        .await?
        .len(),
        1
    );
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/form '(?u :todo/title "x")))"#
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

/// The tree `syntax-read` gives of a form's text is the quoted form
/// kept, so a select joining the two answers it.
#[dialog_common::test]
async fn it_reads_the_tree_syntax_read_gives_as_the_quoted_form() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    dialog_notation::supplied::supply(
        &notebook.operator,
        &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
    );
    notebook
        .submit(
            r#"(concept :note/form :the xyz.note/form :as any)
               (assert (note:1 :note/form '(?t :todo/title "x")))
               (assert (note:2 :note/form '(1 2 3)))
               (assert (note:3 :note/form [1 2 3]))"#,
        )
        .await?;
    // The reader's tree of the same text is the form kept.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (?n :note/same {:at ?a})
                 (?n :note/form ?f)
                 ({:text "(?t :todo/title \"x\")"} syntax-read {:tree ?f :at ?a}))"#
        )
        .await?,
        vec!["(note:1 :note/same {:at 0})"]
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
            "(concept :form/head :the xyz.form/head :as any)
             (concept :form/op :the xyz.form/op :as any)
             (concept :form/var :the xyz.form/var :as any)
             (assert (form:1 :form/head /todo :form/op /+ :form/var /?x))",
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(concept :form/read :the syntax.form/read :as {:head any :op any :var any})
             (rule (deduce (?f :form/read {:head ?h :var ?v :op ?o}))
               (?f :form/head ?h :form/var ?v :form/op ?o))
             (select (?f :form/read {:head ?h :var ?v :op ?o}))"
        )
        .await?,
        vec!["(form:1 :form/read {:head /todo :op /+ :var /?x})"]
    );

    let claim = notebook
        .submit(r#"(concept :form/text :the /text :as text)"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(claim, Err(Ok(Error::InvalidRelation(_)))),
        "{claim:?}"
    );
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

/// The entity `entity-from` makes in a rule of a number a read gives is
/// the one it makes of the same number written. A written `1` is a
/// natural, stored and read as one; and a `1` another writer stores as a
/// signed integer names the same entity too, since `entity-derive`
/// derives from the value's reference, which is one for the two `1`s.
#[dialog_common::test]
async fn it_names_one_entity_of_a_number_read_and_written() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(concept :todo/list :the xyz.todo/list :as entity)
               (concept :todo/n :the xyz.todo/n :as integer)
               (concept :todo/item :the xyz.todo/item :as {:list entity :n integer})
               (rule (deduce (?t :todo/item {:list ?l :n ?n}))
                 (?t :todo/list ?l)
                 (?t :todo/n ?n))
               (concept :todo/add :the xyz.todo/add :as {:list entity :n integer})
               (induce {:when   #{(_ :todo/add! {:list ?l :n ?n})
                                  ({:list ?l :n ?n} entity-from ?t)}
                        :assert #{(?t :todo/list ?l :todo/n ?n)}})"#,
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
        "(select (?t :todo/n ?n) ({:list list:home :n 1} entity-from ?t))",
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
            r#"(concept :todo/hours :the tour.todo/hours :as natural)
               (assert (todo:milk :todo/hours 1))
               (assert (todo:mum :todo/hours 1))
               (assert (todo:deck :todo/hours 3))
               (assert (todo:seeds :todo/hours 2))"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let rows = report(
        &mut notebook,
        "(concept :tour/morning :the demo.tour/morning :as {:total any :with entity})
         (rule (deduce (?a :tour/morning* {:with ?b :total ?t}))
           (?a :todo/hours ?p)
           (?b :todo/hours ?q)
           (?p < ?q)
           ({:of ?p :with ?q} math-sum ?t)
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
        ":retract #{(?b :block/notebook _ :block/source _)}",
        ":retract #{(?b :block/notebook ?n :block/source ?s)}",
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
            (format!("(concept :t/name :the {attribute} :as text)"), 1),
            // A write through it names a relation no claim declares.
            (
                format!("(concept :t/name :the {attribute} :as integer) (assert (x:1 :t/name 1))"),
                2,
            ),
        ] {
            let checked = dialog_notation::compiler::check(
                &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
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
                refused.form.as_ref().map(ToString::to_string).as_deref(),
                Some(attribute),
                "{text}"
            );
            assert_eq!(
                refused.path,
                vec![
                    dialog_notation::Segment::Item(0),
                    dialog_notation::Segment::Item(2)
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
            "(concept :t/name :the xyz.t/9name :as text)",
            "invalid relation \"xyz.t/9name\": name must start with a lowercase letter",
            "xyz.t/9name",
        ),
        (
            "(concept :t/name :the xyz.t/caf\u{e9} :as text)",
            "invalid relation \"xyz.t/caf\u{e9}\": name must contain only lowercase letters, \
             digits, or hyphens",
            "xyz.t/caf\u{e9}",
        ),
        (
            "(concept :t/name :the xyz.t/name/more :as text)",
            "invalid relation \"xyz.t/name/more\": must contain exactly one '/'",
            "xyz.t/name/more",
        ),
        (
            "(concept :t/name :the xyz..t/name :as text)",
            "`xyz..t/name` has a domain with an empty part between its dots",
            "xyz..t/name",
        ),
        (
            "(concept :n/x :the Xyz.n :as {text entity})",
            "Invalid attribute: Invalid symbol \"Xyz.n\": Symbol must start with a lowercase letter",
            "Xyz.n",
        ),
        (
            "(concept :n/x :the xyz..n :as {position entity})",
            "`xyz..n` has a domain with an empty part between its dots",
            "xyz..n",
        ),
        (
            "(concept :t/go :the xyz.t/Go :as {:page entity})",
            "invalid relation \"xyz.t/Go\": name must start with a lowercase letter",
            "xyz.t/Go",
        ),
    ] {
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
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
            "(concept :t/name :the xyz.t/name :as text) (deduce {:when #{(?x :t/name ?n)} :assert #{(?x :xyz.t/Other ?n)}})",
            ":xyz.t/Other",
        ),
    ] {
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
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
            r#"(concept :t/name :the {attribute} :as text)
               (concept :t/card :the xyz.t/card :as {{:name text}})
               (rule (deduce (?x :t/card {{:name ?n}})) (?x :t/name ?n))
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
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
            &format!(r#"(concept :m/x :the {attribute} :as text) (assert (x:1 :m/x "v"))"#),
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
    let claims = "(concept :t/n :the xyz.t/n :as text)
                  (concept :meta/description :the dialog.meta/description :as text)
                  (concept :anything/v :the dialog.anything/v :as integer)";
    for (text, attribute) in [
        (
            "(induce {:when   #{(?t :t/n ?n)}
                      :assert #{(?t :meta/description ?n)}})",
            "dialog.meta/description",
        ),
        ("(retract (x:1 :anything/v 1))", "dialog.anything/v"),
        (
            "(induce {:when    #{(?t :t/n ?n)}
                      :retract #{(?t :meta/description ?n)}})",
            "dialog.meta/description",
        ),
        (
            "(induce {:when #{(?t :t/n ?n)} :assert #{(?t :meta/description ?n)}})",
            "dialog.meta/description",
        ),
        // A deduction is held to the same: what it concludes every reader
        // of the relation sees, a branch's reports of its rules included.
        (
            "(rule (deduce (?t :meta/description ?n)) (?t :t/n ?n))",
            "dialog.meta/description",
        ),
        (
            "(concept :rule/invalid :the dialog.rule/invalid :as text)
             (rule (deduce (?t :rule/invalid* ?n)) (?t :t/n ?n))",
            "dialog.rule/invalid",
        ),
        // Into the session, where the engine admits the write, the
        // check refuses it all the same, of a deduction as of an induction.
        (
            "(concept :rule/aside :the dialog.rule/set-aside :as text)
             (rule (deduce (?t :rule/aside* ?n :in :session)) (?t :t/n ?n))",
            "dialog.rule/set-aside",
        ),
        (
            "(concept :rule/aside :the dialog.rule/set-aside :as text)
             (induce {:when   #{(?t :t/n ?n)}
                      :assert #{(?t :rule/aside* ?n :in :session)}})",
            "dialog.rule/set-aside",
        ),
    ] {
        let document = format!("{claims} {text}");
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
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
    let read = dialog_notation::compiler::check(
        &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        "(concept :rule/invalid :the dialog.rule/invalid :as text) (select (?r :rule/invalid ?why))",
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
            "(concept :p/n :the xyz.p/n :as text)
             (concept :rule/source :the dialog.rule/source :as text)
             (concept :rule/derives :the dialog.rule/derives :as entity)
             (concept :rule/reads :the dialog.rule/reads :as entity)
             (concept :rule/on :the dialog.rule/on :as entity)
             (concept :p/card :the xyz.p/card :as {:n text})
             (rule (deduce (?t :p/card {:n ?n})) (?t :p/n ?n))",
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
    let claims = "(concept :t/n :the xyz.t/n :as text)
                  (concept :rule/source :the dialog.rule/source :as any)";
    for text in [
        r#"(assert (rule:1 :rule/source "not a rule"))"#,
        "(assert (rule:1 :rule/source 7))",
        r#"(retract (rule:1 :rule/source "not a rule"))"#,
        "(induce {:when   #{(?t :t/n ?n)}
                  :assert #{(?t :rule/source ?n)}})",
        "(induce {:when #{(?t :t/n ?n)} :assert #{(?t :rule/source ?n)}})",
        "(rule (deduce (?t :rule/source ?n)) (?t :t/n ?n))",
        r#"(concept :rule/sent :the dialog.rule/source :as {:text text})
           (assert (rule:1 :rule/sent {:text "not a rule"} :in :channel))"#,
    ] {
        let document = format!("{claims} {text}");
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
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
    let claims = r#"(concept :k/lvl :the xyz.k/lvl :as [:low :mid :high])
        (concept :k/set :the xyz.k/set :as {:subject entity :to [:low :mid :high]})
        (concept :k/pass :the xyz.k/pass :as {:subject entity :to entity})
        (concept :k/bump :the xyz.k/bump :as {:subject entity})"#;
    let lvl = "(select (x:1 :k/lvl ?v))";
    for text in [
        "(assert (x:1 :k/lvl :huge))",
        "(induce {:when   #{(?t :k/lvl :low)}
                  :assert #{(?t :k/lvl :huge)}})",
        "(induce {:when   #{(_ :k/bump! {:subject ?t})}
                  :assert #{(?t :k/lvl :huge)}})",
        "(:k/set! {:subject x:1 :to :huge})",
        "(induce {:when   #{(_ :k/bump! {:subject ?t})}
                  :assert #{(:k/set! {:subject ?t :to :huge})}})",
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
        .submit(
            "(induce {:when   #{(_ :k/pass! {:subject ?t :to ?l})}
                          :assert #{(?t :k/lvl ?l)}})",
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&passed, Err(Ok(Error::Unlisted(unlisted)))
            if unlisted.variable == "?l" && unlisted.listing == "[:low :mid :high]"
                && unlisted.bound == "entity"),
        "{passed:?}"
    );
    // A send written so is said as written, not as the fact of the
    // invocation the compiler gives it: the fact, as its author wrote it.
    let sent = notebook
        .submit(
            "(induce {:when   #{(_ :k/pass! {:subject ?t :to ?l})}
                          :assert #{(:k/set! {:subject ?t :to ?l})}})",
        )
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&sent, Err(Ok(Error::Unlisted(unlisted)))
            if unlisted.write
                == "(:k/set! {:subject ?t :to ?l})"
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
        .submit(
            "(induce {:when   #{(_ :k/set! {:subject ?t :to ?l})}
                          :assert #{(?t :k/lvl ?l)}})",
        )
        .await?;
    notebook
        .submit("(:k/set! {:subject x:1 :to :high})")
        .await?;
    assert_eq!(
        report(&mut notebook, lvl).await?,
        vec!["(x:1 :k/lvl :high)"]
    );
    // `:huge` stored past the notation, as a peer or an older release
    // would have, is none of the cases: a concept of `any` reads it, and it
    // is taken back by that.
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
    notebook
        .submit("(concept :k/every :the xyz.k/lvl :as any)")
        .await?;
    let every = "(select (?t :k/every ?l))";
    assert_eq!(
        report(&mut notebook, every).await?,
        vec!["(x:1 :k/every :huge)"]
    );
    notebook.submit("(retract (x:1 :k/every :huge))").await?;
    assert_eq!(report(&mut notebook, every).await?, Vec::<String>::new());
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
            r#"(concept :c/v :the xyz.c/v :as any)
               (concept :d/v :the xyz.d/v :as any)
               (assert (c:1 :c/v* 3))
               (assert (c:1 :c/v* -5))
               (assert (c:1 :c/v* 2.5))
               (assert (d:1 :d/v* "a"))
               (assert (d:1 :d/v* :x))"#,
        )
        .await?;
    for (text, answers) in [
        (
            "(concept :c/top :the xyz.c/top :as {:v any}) (rule (deduce (?t :c/top {:v (max ?v)})) (?t :c/v* ?v))
             (select (?t :c/top {:v ?v}))",
            "(c:1 :c/top {:v 3})",
        ),
        ("(select (?t :c/v* (max ?v)))", "(c:1 :c/v* 3)"),
        (
            "(concept :d/top :the xyz.d/top :as {:v any}) (rule (deduce (?t :d/top {:v (max ?v)})) (?t :d/v* ?v))
             (select (?t :d/top {:v ?v}))",
            r#"(d:1 :d/top {:v "a"})"#,
        ),
        ("(select (?t :d/v* (max ?v)))", r#"(d:1 :d/v* "a")"#),
    ] {
        assert_eq!(report(&mut notebook, text).await?, vec![answers], "{text}");
    }
    Ok(())
}

/// `(max ?v)` or `(min ?v)` in a select's head, folding a variable
/// another premise binds, folds the select's rows by the head's subject,
/// as a concept's head folds a field and as SQL's `SELECT max(v) …
/// GROUP BY` (the coordinator's call on #1097's question 3, to confirm).
/// The head's relation is not read: it names what the select answers.
/// Before, the head was read as an election of `:out/m` and answered
/// nothing while `:out/m` held nothing. A head that elects what it reads
/// itself, `(select (?t :c/v* (max ?v)))`, answers as before. A select
/// kept standing follows a write under it.
#[dialog_common::test]
async fn it_folds_a_selects_rows_by_a_max_in_its_head() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :c/v :the xyz.c/v :as integer)
             (concept :c/name :the xyz.c/name :as text)
             (concept :out/m :the xyz.out/m :as integer)
             (assert (c:1 :c/v* 3))
             (assert (c:1 :c/v* -5))
             (assert (c:2 :c/v* 7))
             (assert (c:1 :c/name \"one\"))
             (assert (c:3 :c/name \"three\"))
             (concept :c/a :the xyz.c/a :as any)
             (assert (c:1 :c/a \"txt\"))
             (assert (c:2 :c/a 4))",
        )
        .await?;
    for (select, answers) in [
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v))",
            vec!["(c:1 :out/m 3)", "(c:2 :out/m 7)"],
        ),
        (
            "(select (?t :out/m (min ?v)) (?t :c/v* ?v))",
            vec!["(c:1 :out/m -5)", "(c:2 :out/m 7)"],
        ),
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v) (?t :c/name _))",
            vec!["(c:1 :out/m 3)"],
        ),
        (
            "(select (c:1 :out/m (max ?v)) (c:1 :c/v* ?v))",
            vec!["(c:1 :out/m 3)"],
        ),
        // The author's own `?s`, a name the lowering's templates use too.
        (
            "(select (?t :out/m (max ?s)) (?t :c/v* ?s))",
            vec!["(c:1 :out/m 3)", "(c:2 :out/m 7)"],
        ),
        (
            "(select (?o :out/m (max ?v)) (?o :c/v* ?v))",
            vec!["(c:1 :out/m 3)", "(c:2 :out/m 7)"],
        ),
        // A comparison makes nothing: the head elects what it reads, as
        // before.
        (
            "(select (?t :c/v* (max ?v)) (0 < ?v))",
            vec!["(c:1 :c/v* 3)", "(c:2 :c/v* 7)"],
        ),
        // The head's relation is a premise's too: the rows fold, so every
        // named subject answers the value the equality ties, held or not.
        (
            "(select (?t :c/v* (max ?v)) (?t :c/name _) (?v = 3))",
            vec!["(c:1 :c/v* 3)", "(c:3 :c/v* 3)"],
        ),
        // A value a formula makes is a value a premise binds.
        (
            "(select (?t :out/m (max ?n)) (?t :c/v* ?x) ({:of ?x :with 1} math-sum ?n))",
            vec!["(c:1 :out/m 4)", "(c:2 :out/m 8)"],
        ),
        (
            "(select (?t :c/v* (max ?v)))",
            vec!["(c:1 :c/v* 3)", "(c:2 :c/v* 7)"],
        ),
        // A select written twice in one document is asked once, its fold
        // laid over it once.
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v))
             (select (?t :out/m (max ?v)) (?t :c/v* ?v))",
            vec!["(c:1 :out/m 3)", "(c:2 :out/m 7)"],
        ),
        // A concept over a declared claim reads as the claim says: its
        // read folds, whichever document defines it.
        (
            "(concept :k/d :the xyz.k/d :as {:a text})
             (rule (deduce (?x :k/d {:a ?n})) (?x :c/name ?n))
             (concept :out/t :the xyz.out/t :as text)
             (select (?t :out/t (max ?v)) (?t :k/d {:a ?v}))",
            vec![r#"(c:1 :out/t "one")"#, r#"(c:3 :out/t "three")"#],
        ),
        // A formula reading `?v` binds it not: the head elects what it
        // reads, as before.
        (
            "(select (?t :c/v* (max ?v)) ({:of ?v :with 1} math-sum ?n))",
            vec!["(c:1 :c/v* 3)", "(c:2 :c/v* 7)"],
        ),
        // A value read of `any` that the head's claim does not hold is
        // left out, as a rule writing it leaves it out: c:1's text.
        (
            "(select (?t :out/m (max ?v)) (?t :c/a ?v))",
            vec!["(c:2 :out/m 4)"],
        ),
    ] {
        assert_eq!(report(&mut notebook, select).await?, answers, "{select}");
    }
    assert_eq!(
        report(&mut notebook, "(select (?t :out/m ?m))").await?,
        Vec::<String>::new(),
        "the head's relation holds nothing: it is not written"
    );
    let select = "(select (?t :out/m (max ?v)) (?t :c/v* ?v))";
    let live = dialog_notation::live::Live::new(notebook.branch.clone());
    let mut standing = live.standing(notebook.select(select)?)?;
    let env = notebook.operator.clone();
    standing.poll(&env).await?;
    notebook.submit("(assert (c:2 :c/v* 9))").await?;
    let answers = standing
        .poll(&env)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the write moved the select"))?;
    let mut answers: Vec<String> = answers.iter().map(ToString::to_string).collect();
    answers.sort();
    assert_eq!(answers, ["(c:1 :out/m 3)", "(c:2 :out/m 9)"]);
    Ok(())
}

/// A select whose head folds its rows is refused at the check, each with
/// its own variant, where it cannot answer as the author means, and
/// nothing is written; it is never read as an election of its head
/// instead:
/// - a premise a head fold does not take, `(option …)`, `unless`, a
///   supplied formula, or a tie of variables no other premise binds,
///   `Error::Unsupported`, naming the premise;
/// - a head of a listing, `keyword`, `any` or `boolean`, or a concept's
///   relation, `Error::Unsupported`;
/// - a variable tied to two values, `Error::Refused`, as a select's own
///   premises are;
/// - a relation naming several claims, `Error::Several`, as before (it
///   reads its head as before);
/// - a head of no subject, `Error::Refused`, as before (it reads its
///   head as before);
/// - a subject no read binds, a variable (an equality or a formula does
///   not) or a constant, `Error::Refused`;
/// - a head naming a layer, `:in` or a `!` name, `Error::Refused`;
/// - a head of several relations, one folding, `Error::Unsupported`;
/// - a value a read of what a rule concludes binds, `Error::Unsupported`;
/// - a relation no claim declares, `Error::Undeclared`;
/// - a head beside a premise that folds too, `Error::Unsupported`;
/// - a value the head's claim holds none of, `Error::Mistyped`, naming
///   the head as written;
/// - arithmetic making a value of another kind than the head's claim,
///   `Error::Unsupported`, naming the head.
#[dialog_common::test]
async fn it_refuses_a_select_head_fold_it_cannot_answer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :c/v :the xyz.c/v :as integer)
             (concept :c/name :the xyz.c/name :as text)
             (concept :out/m :the xyz.out/m :as integer)
             (concept :out/any :the xyz.out/any :as any)
             (concept :out/two :the xyz.out/two :as integer)
             (concept :out/two :the xyz.out/two-text :as text)
             (concept :c/ref :the xyz.c/ref :as entity)
             (concept :c/k :the xyz.c/k :as natural)
             (concept :c/kw :the xyz.c/kw :as keyword)
             (concept :out/level :the xyz.out/level :as [:low :high])
             (concept :out/kw :the xyz.out/kw :as keyword)
             (concept :out/b :the xyz.out/b :as boolean)
             (concept :c/ok :the xyz.c/ok :as boolean)
             (concept :out/f :the xyz.out/f :as float)
             (concept :out/s :the xyz.out/s :as symbol)
             (concept :out/y :the xyz.out/y :as bytes)
             (concept :out/i8 :the xyz.out/i8 :as integer8)
             (rule (deduce (?x :xyz.k/w ?v)) (?x :c/k ?v))
             (rule (deduce (?x :xyz.k/f {:a ?n})) (?x :c/k ?n))
             (assert (c:1 :c/v* 3))",
        )
        .await?;
    type Matched = fn(&Error) -> bool;
    let cases: &[(&str, Matched)] = &[
        // A tie of two variables no other premise reads would leave the
        // laid rule deriving what it does not bind.
        (
            "(select (?t :c/v* (max ?v)) (?t :c/name _) (?v = 3) (?q = ?r))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("(?q = ?r)") && why.contains("no other premise binds"))
            },
        ),
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v) (?q < ?r))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("(?q < ?r)") && why.contains("no other premise binds"))
            },
        ),
        // An equality may bind `?v`: tied to a variable nothing binds, it
        // is refused, though the head alone read `:c/v*` before.
        ("(select (?t :c/v* (max ?v)) (?v = ?w))", |error| {
            matches!(error, Error::Unsupported(why)
                if why.contains("(?v = ?w)") && why.contains("no other premise binds"))
        }),
        // A premise that is not plain is named, with the plain forms.
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* (option ?v)))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("(?t :c/v* (option ?v)) is none of these")
                    && why.contains("a read of one relation"))
            },
        ),
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* (option ?x)) (?v = ?x))",
            |error| matches!(error, Error::Unsupported(why) if why.contains("(option ?x)")),
        ),
        (
            "(select (?t :out/m (max ?v)) (?x :c/v* ?v) (?x :c/ref (option ?t)))",
            |error| matches!(error, Error::Unsupported(why) if why.contains("(option ?t)")),
        ),
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v :in :session))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains(":in :session) is none of these"))
            },
        ),
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v :c/name ?n))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains(":c/name ?n) is none of these"))
            },
        ),
        (
            "(select (?t :out/m (max ?n)) (?t :c/v* ?x) (?n = (+ 1 ?x)))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("?x)) is none of these"))
            },
        ),
        (
            "(select (c:1 :out/m (max ?v)) (c:1 :c/v* ?v) (unless (c:1 :c/name _)))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("(unless") && why.contains("is none of these"))
            },
        ),
        (
            "(select (?c :out/m (max ?n)) (?c :c/v* ?n) (?c :c/name ?s)
               ({:text ?s} syntax-read {:at ?k :tree ?t}))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("syntax-read") && why.contains("supplied formula"))
            },
        ),
        // The cases of a listing have no order to pick by.
        (
            "(select (?t :out/level (max ?v)) (?t :c/kw ?v))",
            |error| matches!(error, Error::Unranked(_, _, cases) if cases == "[:low :high]"),
        ),
        // Only a head of a word folds.
        ("(select (?t :out/kw (max ?v)) (?t :c/kw ?v))", |error| {
            matches!(error, Error::Unsupported(why)
                if why.contains(":out/kw") && why.contains("a concept of keyword"))
        }),
        // A premise relation no claim declares is refused as the select
        // refuses it, naming the claim to write, never as a concept.
        ("(select (?t :out/m (max ?v)) (?t :nope/x ?v))", |error| {
            matches!(error, Error::Undeclared(_))
        }),
        // A head of several relations, one folding, is refused, never
        // read as an election of `:out/m`.
        (
            "(select (?t :out/m (max ?v) :c/name ?n) (?t :c/v* ?v))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("folds ?v beside other relations"))
            },
        ),
        // A `!` name is the channel's: a layer.
        (
            "(select (?t :out/m! (max ?v)) (?t :c/v* ?v))",
            |error| matches!(error, Error::Refused(why) if why.contains("names a layer")),
        ),
        // `symbol` and `bytes` are words whose values are not ordered.
        (
            "(select (?t :out/s (max ?v)) (?t :c/v* ?v))",
            |error| matches!(error, Error::Unsupported(why) if why.contains("a concept of symbol")),
        ),
        (
            "(select (?t :out/y (max ?v)) (?t :c/v* ?v))",
            |error| matches!(error, Error::Unsupported(why) if why.contains("a concept of bytes")),
        ),
        // A number of another size is a misfit as for a rule's write.
        ("(select (?t :out/i8 (max ?v)) (?t :c/v* ?v))", |error| {
            matches!(error, Error::Mistyped(mistyped)
                if mistyped.folds && mistyped.declared == "integer8")
        }),
        // A value a concept's read binds, or one tied to it, is not yet
        // one a rule's write is typed by.
        ("(select (?t :out/m (max ?v)) (?t :xyz.k/w ?v))", |error| {
            matches!(error, Error::Unsupported(why)
                if why.contains("folds ?v, which a read of what a rule concludes binds"))
        }),
        (
            "(select (?t :out/m (max ?v)) (?t :xyz.k/w ?x) (?v = ?x))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("folds ?v, which a read of what a rule concludes binds"))
            },
        ),
        // A concept written with its relation in full holds its own
        // claim, a concept's too.
        (
            "(select (?t :out/m (max ?v)) (?t :xyz.k/f {:a ?v}))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("folds ?v, which a read of what a rule concludes binds"))
            },
        ),
        // A concept's relation is derived by the concept, never folded
        // into.
        ("(select (?t :xyz.k/w (max ?v)) (?t :c/v* ?v))", |error| {
            matches!(error, Error::Unsupported(why)
                if why.contains(":xyz.k/w") && why.contains("which a rule concludes"))
        }),
        // `boolean` is a word whose values are not ordered.
        ("(select (?t :out/b (max ?v)) (?t :c/ok ?v))", |error| {
            matches!(error, Error::Unsupported(why)
                if why.contains(":out/b") && why.contains("a concept of boolean")
                    && why.contains("ordered"))
        }),
        // A misfit is said as the head's fold, not a rule's write.
        ("(select (?t :out/f (max ?v)) (?t :c/v* ?v))", |error| {
            matches!(error, Error::Mistyped(mistyped) if mistyped.folds
                && error.to_string().contains("(?t :out/f (max ?v)) folds ?v")
                && !error.to_string().contains("rule"))
        }),
        ("(select (?t :out/any (max ?v)) (?t :c/v* ?v))", |error| {
            matches!(error, Error::Unsupported(why)
                if why.contains(":out/any") && why.contains("a concept of any"))
        }),
        // A `_` subject is refused by the head's reading, as before, on
        // any head.
        (
            "(select (_ :out/any (max ?v)) (?t :c/v* ?v))",
            |error| matches!(error, Error::Refused(why) if why.contains("reported of no entity")),
        ),
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v) (?v = 1) (?v = 2))",
            |error| matches!(error, Error::Refused(why) if why.contains("tied to both")),
        ),
        ("(select (?t :out/two (max ?v)) (?t :c/v* ?v))", |error| {
            matches!(error, Error::Several(..))
        }),
        (
            "(select (_ :out/m (max ?v)) (?t :c/v* ?v))",
            |error| matches!(error, Error::Refused(why) if why.contains("reported of no entity")),
        ),
        (
            "(select (?t :out/m (max ?n)) (?t :c/k ?x) ({:of ?x :with 1} math-sum ?n))",
            |error| {
                matches!(error, Error::Unsupported(why)
                if why.contains("(?t :out/m (max ?n)) folds ?n") && why.contains("arithmetic"))
            },
        ),
        (
            "(select (?t :out/m (max ?v)) (?t = c:1) (?x :c/v* ?v))",
            |error| matches!(error, Error::Refused(why) if why.contains("no premise reads")),
        ),
        (
            "(select (c:9 :out/m (max ?v)) (?x :c/v* ?v))",
            |error| matches!(error, Error::Refused(why) if why.contains("no premise reads")),
        ),
        (
            "(select (?t :out/m (max ?v)) (?x :c/v* ?v))",
            |error| matches!(error, Error::Refused(why) if why.contains("no premise reads")),
        ),
        (
            "(select (?t :out/m (max ?v) :in :session) (?t :c/v* ?v))",
            |error| matches!(error, Error::Refused(why) if why.contains("names a layer")),
        ),
        ("(select (?t :out/none (max ?v)) (?t :c/v* ?v))", |error| {
            matches!(error, Error::Undeclared(_))
        }),
        (
            "(select (?t :out/m (max ?v)) (?t :c/v* ?v) (?t :c/v* ?each) (?n = (count ?each)))",
            |error| matches!(error, Error::Unsupported(why) if why.contains("folds as well")),
        ),
        ("(select (?t :out/m (max ?n)) (?t :c/name ?n))", |error| {
            matches!(error, Error::Mistyped(mistyped)
                if mistyped.write.contains(":out/m") && mistyped.declared == "integer"
                    && mistyped.folds)
        }),
    ];
    for (select, matched) in cases {
        let before = notebook.branch.revision();
        let refused = notebook
            .submit(select)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(error)) if matched(error)),
            "{select}: {refused:?}"
        );
        assert_eq!(notebook.branch.revision(), before, "{select}");
    }
    // A concept the same document defines has no claim yet when the fold
    // is lifted: a value its read binds, or a head of its relation, is
    // refused as one an earlier document defined is, in the head's words.
    for (document, says) in [
        (
            "(rule (deduce (?x :xyz.k/z ?v)) (?x :c/k ?v))
             (select (?t :out/m (max ?v)) (?t :xyz.k/z ?v))",
            "folds ?v, which a read of what a rule concludes binds",
        ),
        (
            "(rule (deduce (?x :xyz.k/z ?v)) (?x :c/k ?v))
             (select (?t :out/m (max ?v)) (?t :xyz.k/z ?w) (?v = ?w))",
            "folds ?v, which a read of what a rule concludes binds",
        ),
        (
            "(rule (deduce (?x :xyz.k/z ?v)) (?x :c/k ?v))
             (select (?t :xyz.k/z (max ?v)) (?t :c/v* ?v))",
            "which a rule concludes",
        ),
        // A concept a rule about syntax expands to, and a view, which
        // defines one, have no claim yet either.
        (
            "(deduce {:when #{(?form :syntax-form `(app/my-kind ?name))}
                      :assert #{(?form :syntax-expansion* `(rule (deduce (?t ?name ?x)) (?t :c/k ?x)))}} @name :app/my-kind)
             (app/my-kind :xyz.k/q)
             (select (?t :out/m (max ?v)) (?t :xyz.k/q ?v))",
            "folds ?v, which a read of what a rule concludes binds",
        ),
        (
            "(concept :c/name :the xyz.c/name :as text)
             (view/html (?t :app/page [:h1 ?n]) (?t :c/name ?n))
             (select (?t :out/m (max ?v)) (?t :app/page ?v))",
            "folds ?v, which a read of what a rule concludes binds",
        ),
        (
            "(deduce {:when #{(?form :syntax-form `(app/my-kind ?name))}
                      :assert #{(?form :syntax-expansion* `(rule (deduce (?t ?name ?x)) (?t :c/k ?x)))}} @name :app/my-kind)
             (app/my-kind :xyz.k/q)
             (select (?t :xyz.k/q (max ?v)) (?t :c/v* ?v))",
            "which a rule concludes",
        ),
        // A concept or a view written with its relation in full holds its
        // own claim: refused as in a later document.
        (
            "(rule (deduce (?x :xyz.k/f {:a ?n})) (?x :c/k ?n))
             (select (?t :out/m (max ?v)) (?t :xyz.k/f {:a ?v}))",
            "folds ?v, which a read of what a rule concludes binds",
        ),
        (
            "(concept :c/name :the xyz.c/name :as text)
             (view/html (?t :xyz.app/page [:h1 ?n]) (?t :c/name ?n))
             (select (?t :out/m (max ?v)) (?t :xyz.app/page ?v))",
            "folds ?v, which a read of what a rule concludes binds",
        ),
        (
            "(rule (deduce (?x :xyz.k/f {:a ?n})) (?x :c/k ?n))
             (select (?t :xyz.k/f (max ?v)) (?t :c/v* ?v))",
            "which a rule concludes",
        ),
    ] {
        let checked = driven::check(
            &dialog_notation::Analyzer::new()?,
            &format!(
                "(concept :c/v :the xyz.c/v :as integer)
                 (concept :c/k :the xyz.c/k :as natural)
                 (concept :out/m :the xyz.out/m :as integer)
                 {document}"
            ),
        )
        .await?;
        let refusals: Vec<_> = checked.refusals().map(|found| &found.refusal).collect();
        assert!(
            matches!(refusals.as_slice(),
                [Some(Error::Unsupported(why))] if why.contains(says) && !why.contains("fold-")),
            "{document}: {:?}",
            checked.diagnostics()
        );
    }
    Ok(())
}

/// A concept concludes into a claim of a type that holds what it concludes,
/// as a `deduce` does: a natural into `integer`, alone or a member,
/// written out or read, and a listed keyword into `keyword`. One of a type
/// that does not hold it is refused, and nothing is written.
#[dialog_common::test]
async fn it_concludes_a_concept_into_a_claim_of_a_wider_type() -> Result<()> {
    const DEFINED: &str = "(concept :c/n :the xyz.c/n :as natural)
         (concept :c/s :the xyz.c/s :as [:done :todo])
         (concept :c/i :the xyz.c/i :as integer)
         (assert (c:1 :c/n 4 :c/s :done :c/i 2))";
    for (value, head, body, answered) in [
        ("integer", "7", "(?x :c/n _)", "7"),
        ("integer", "?n", "(?x :c/n ?n)", "4"),
        ("{:a integer}", "{:a 7}", "(?x :c/n _)", "{:a 7}"),
        ("{:a integer}", "{:a ?n}", "(?x :c/n ?n)", "{:a 4}"),
        ("keyword", "?s", "(?x :c/s ?s)", ":done"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(DEFINED).await?;
        let claim = format!("(concept :k/z :the xyz.k/z :as {value})");
        let mut rules = Vec::new();
        for rule in [
            format!("(rule (deduce (?x :k/z {head})) {body})"),
            format!("(deduce {{:when #{{{body}}} :assert #{{(?x :k/z {head})}}}})"),
        ] {
            let rule = format!("{claim} {rule}");
            let checked = check(&Analyzer::new()?, &format!("{DEFINED} {rule}"));
            rules.extend(checked.steps().iter().filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            }));
            notebook
                .submit(&rule)
                .await
                .map_err(|error| error.context(rule.clone()))?;
            assert_eq!(
                notebook.submit("(select (?x :k/z ?v))").await?.0,
                [format!("(c:1 :k/z {answered})")],
                "{rule}"
            );
        }
        assert_eq!(rules.len(), 2, "{claim} {head}");
        assert_eq!(rules[0], rules[1], "one rule, {claim} {head}");
    }
    for (value, head, body) in [
        ("text", "7", "(?x :c/n _)"),
        ("natural", "?i", "(?x :c/i ?i)"),
        ("{:a natural}", "{:a ?i}", "(?x :c/i ?i)"),
        ("[:done]", "?s", "(?x :c/s ?s)"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(DEFINED).await?;
        let before = notebook.branch.revision();
        let concept = format!(
            "(concept :k/z :the xyz.k/z :as {value}) (rule (deduce (?x :k/z {head})) {body})"
        );
        let refused = notebook.submit(&concept).await.expect_err(&concept);
        let error = refused.downcast_ref::<Error>();
        assert!(
            match value {
                "[:done]" => matches!(error, Some(Error::Unlisted(_))),
                "text" => matches!(error, Some(Error::Refused(why)) if why.contains("is no text")),
                _ => matches!(error, Some(Error::Mistyped(said)) if said.declared == "natural"),
            },
            "{concept}: {refused:?}"
        );
        assert_eq!(notebook.branch.revision(), before, "{concept}");
    }
    Ok(())
}

/// The value a concept's read binds is of the type its claim says, so a
/// select's head folds it, whether an earlier document defines the
/// concept or the select's own; and the fold is reported under a name a
/// concept concludes too, with nothing of the concept's in it.
#[dialog_common::test]
async fn it_folds_what_a_claimed_concept_concludes() -> Result<()> {
    const DEFINED: &str = "(concept :c/v :the xyz.c/v :as integer)
         (concept :out/m :the xyz.out/m :as integer)
         (concept :k/w :the xyz.k/w :as integer)
         (concept :k/z :the xyz.k/z :as integer)
         (rule (deduce (?x :k/w* ?v)) (?x :c/v* ?v))
         (rule (deduce (?x :k/z 7)) (?x :c/v* _))
         (assert (c:1 :c/v* 1))
         (assert (c:1 :c/v* 3))";
    for (select, answered) in [
        (
            "(select (?t :out/m (max ?v)) (?t :k/w* ?v))",
            "(c:1 :out/m 3)",
        ),
        ("(select (?t :k/z (max ?v)) (?t :c/v* ?v))", "(c:1 :k/z 3)"),
    ] {
        let mut later = Notebook::open().await?;
        later.submit(DEFINED).await?;
        assert_eq!(later.submit(select).await?.0, [answered], "{select}");
        let mut one = Notebook::open().await?;
        let (rows, _) = one.submit(&format!("{DEFINED} {select}")).await?;
        assert_eq!(rows, [answered], "{select}, one document");
    }
    Ok(())
}

/// A select naming no layer reads the primary, `:in :memory` (C1), and
/// so does its head fold: the laid rule folds what the select's premises
/// read, never a value the session alone holds, and a subject the
/// session alone holds answers nothing, as the select of the premises
/// alone does. A premise naming a layer is refused beside a head fold.
#[dialog_common::test]
async fn it_folds_a_selects_head_in_the_layer_its_premises_read() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :c/v :the xyz.c/v :as integer)
             (concept :out/m :the xyz.out/m :as integer)
             (assert (c:1 :c/v* 3))
             (assert (c:1 :c/v* 100 :in :session))
             (assert (c:2 :c/v* 9 :in :session))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :c/v* ?v))").await?,
        vec!["(c:1 :c/v* 3)"],
        "the premises alone read the primary"
    );
    assert_eq!(
        report(&mut notebook, "(select (?t :out/m (max ?v)) (?t :c/v* ?v))").await?,
        vec!["(c:1 :out/m 3)"],
        "the head fold folds what the premises read"
    );
    let refused = notebook
        .submit("(select (?t :out/m (max ?v)) (?t :c/v* ?v :in :session))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&refused, Err(Ok(Error::Unsupported(why)))
            if why.contains(":in :session) is none of these")),
        "{refused:?}"
    );
    Ok(())
}

/// A claim a rule about syntax declares beside a concept is the claim a
/// head fold reads and folds into, whether the
/// rule's use is in an earlier document or in the select's own: the
/// select folds, or is refused in the head's words, the same way in
/// both.
#[dialog_common::test]
async fn it_folds_a_selects_head_by_a_claim_a_rule_about_syntax_declares() -> Result<()> {
    const BASE: &str = "(concept :c/k :the xyz.c/k :as natural)
         (concept :c/v :the xyz.c/v :as natural)
         (concept :out/m :the xyz.out/m :as natural)
         (concept :k/a :the xyz.k/a :as natural)
         (assert (c:1 :c/v* 1))
         (assert (c:2 :c/v* 2))";
    let beside = |kind: &str, other: &str| {
        format!(
            "(deduce {{:when #{{(?form :syntax-form `(app/mc ?n ?f ?a))}}
                       :assert #{{(?form :syntax-expansion* `(concept ?n :the ?f :as {kind})) (?form :syntax-expansion* `{other})}}}} @name :app/mc)
             (app/mc :k/c xyz.k/c :k/a)"
        )
    };
    let concept = "(rule (deduce (?t ?a ?x)) (?t :c/k ?x))";
    for other in [concept] {
        for split in [true, false] {
            let run = |defined: String, select: &'static str| async move {
                let mut notebook = Notebook::open().await?;
                let submitted = match split {
                    true => {
                        notebook.submit(&format!("{BASE} {defined}")).await?;
                        notebook.submit(select).await
                    }
                    false => notebook.submit(&format!("{BASE} {defined} {select}")).await,
                };
                anyhow::Ok(submitted.map(|(rows, _)| rows))
            };
            let folded = run(
                beside("natural", other),
                "(select (?t :k/c (max ?v)) (?t :c/v* ?v))",
            )
            .await?;
            assert_eq!(
                folded.map_err(|error| anyhow::anyhow!("{other}, split {split}: {error}"))?,
                vec!["(c:1 :k/c 1)", "(c:2 :k/c 2)"],
                "{other}, split {split}"
            );
            for select in [
                "(select (?t :out/m (max ?v)) (?t :k/c ?v))",
                "(select (?t :k/c (max ?v)) (?t :c/v* ?v))",
            ] {
                let refused = run(beside("text", other), select)
                    .await?
                    .map_err(|error| error.downcast::<Error>());
                assert!(
                    matches!(&refused, Err(Ok(Error::Mistyped(mistyped))) if mistyped.folds),
                    "{other}, split {split}, {select}: {refused:?}"
                );
            }
        }
    }
    // So does one declared beside a form that defines nothing, in either
    // layout: what a form stands for is each of its forms.
    for other in [
        "(assert (c:9 :c/k 4))",
        "(rule (deduce (?t :out/m ?x)) (?t :c/k ?x))",
    ] {
        for split in [true, false] {
            let mut notebook = Notebook::open().await?;
            let defined = beside("natural", other);
            let select = "(select (?t :k/c (max ?v)) (?t :c/v* ?v))";
            let (rows, _) = match split {
                true => {
                    notebook.submit(&format!("{BASE} {defined}")).await?;
                    notebook.submit(select).await?
                }
                false => {
                    notebook
                        .submit(&format!("{BASE} {defined} {select}"))
                        .await?
                }
            };
            assert_eq!(
                rows,
                ["(c:1 :k/c 1)", "(c:2 :k/c 2)"],
                "{other}, split {split}"
            );
        }
    }
    Ok(())
}

/// A select's head fold derives its rows into a relation of a family
/// laid over its query alone (`dialog_query::notation::HEAD_FOLDED`): a
/// fact a peer stored under that relation, which the select's text
/// names, is no row of it. Written as a peer's data arrives, unchecked:
/// the select answers the fold of its premises as before, and an
/// unrelated read answers as before.
#[dialog_common::test]
async fn it_folds_a_selects_head_past_a_peers_fact_of_its_fold() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :c/v :the xyz.c/v :as integer)
             (concept :out/m :the xyz.out/m :as integer)
             (concept :c/name :the xyz.c/name :as text)
             (assert (c:1 :c/v* 3))
             (assert (c:2 :c/v* 7))
             (assert (c:1 :c/name \"one\"))",
        )
        .await?;
    let select = "(select (?t :out/m (max ?v)) (?t :c/v* ?v))";
    let query = notebook.select(select)?;
    let described = format!("{:?}", query.laid);
    let attribute: String = described
        .match_indices("dialog.n.")
        .map(|(start, _)| {
            described[start..]
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '/' | '-'))
                .collect::<String>()
        })
        .find(|name| name.ends_with("/max"))
        .ok_or_else(|| anyhow::anyhow!("no head fold laid: {described}"))?;
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            attribute.clone(),
        )?),
        of: "c:1".parse::<dialog_query::Entity>()?,
        is: dialog_query::Value::SignedInt(100),
        cardinality: Some(dialog_query::Cardinality::Many),
    };
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        statement.assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    assert_eq!(
        report(&mut notebook, select).await?,
        vec!["(c:1 :out/m 3)", "(c:2 :out/m 7)"],
        "the peer's fact under {attribute} is no row of the fold"
    );
    assert_eq!(
        report(&mut notebook, "(select (?t :c/name ?n))").await?,
        vec![r#"(c:1 :c/name "one")"#],
        "an unrelated read answers as before"
    );
    Ok(())
}

/// A fold stands in a field of a head that derives, or as the term of a
/// read in a premise: a `sum` in a select's head and a `max` in the
/// head of a rule that writes are each refused at the check, saying so,
/// so no document reaches the engine's folds there, and nothing is
/// written.
#[dialog_common::test]
async fn it_refuses_a_fold_in_a_selects_head_or_a_writing_rules_head() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :c/v :the xyz.c/v :as integer)
             (concept :out/m :the xyz.out/m :as integer)
             (assert (c:1 :c/v* 3))
             (assert (c:1 :c/v* -5))",
        )
        .await?;
    for (text, says) in [
        ("(select (?t :out/m (sum ?v)) (?t :c/v* ?v))", "is a fold"),
        (
            "(induce {:when   #{(?t :c/v* ?v)}
                      :assert #{(?t :out/m (max ?v))}})",
            "folds its value, in a rule that writes",
        ),
    ] {
        let before = notebook.branch.revision();
        let refused = notebook
            .submit(text)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why))) if why.contains(says)),
            "{text}: {refused:?}"
        );
        assert_eq!(notebook.branch.revision(), before, "{text}");
    }
    assert_eq!(
        report(&mut notebook, "(select (?t :out/m ?m))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

const HOME: &str = r#"(concept :todo/name :the xyz.todo/name :as text)
(concept :todo/where :the xyz.todo/where :as text)
(concept :todo/home :the xyz.todo/home :as {:name text})
(rule (deduce (?t :todo/home {:name ?n})) (?t :todo/name ?n) (?t :todo/where "home"))
(assert (todo:1 :todo/name "Tea"))
(assert (todo:1 :todo/where "home"))"#;

/// A document that writes the relation of a view no claim is declared for
/// is refused at the check, `Error::Derived`, naming the view by its
/// relation and the relations its body reads, which are what a document
/// writes instead: a fact asserted or retracted, and a rule that asserts
/// or retracts it. It has no place of its own for facts. A concept has a
/// claim, and is written: `one_name.rs`. Nothing of a refused document is
/// kept, and the view answers its deduction alone, as before.
#[dialog_common::test]
async fn it_refuses_a_write_of_a_views_relation() -> Result<()> {
    const HOME: &str = r#"(concept :todo/name :the xyz.todo/name :as text)
(concept :todo/where :the xyz.todo/where :as text)
(view/html (?t :todo/home [:b ?n]) (?t :todo/name ?n) (?t :todo/where "home"))
(assert (todo:1 :todo/name "Tea"))
(assert (todo:1 :todo/where "home"))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(HOME).await?;
    let select = "(select (?t :todo/home {:html ?h}))";
    let derived = vec![r#"(todo:1 :todo/home {:html [:b "Tea"]})"#];
    assert_eq!(report(&mut notebook, select).await?, derived);
    for write in [
        r#"(assert (todo:1 :todo/home {:html [:b "Away"]}))"#,
        r#"(retract (todo:1 :todo/home _))"#,
        r#"(rule (?t :todo/name ?n) @name :todo/home-set (assert (?t :todo/home {:html [:b ?n]})))"#,
        r#"(rule (?t :todo/name ?n) @name :todo/home-unset (retract (?t :todo/home {:html [:b ?n]})))"#,
        r#"(rule (?t :todo/name ?n) @name :todo/home-memo (assert (?t :todo/home {:html [:b ?n]} :in :memory)))"#,
        r#"(induce {:when #{(?t :todo/name ?n)} :assert #{(?t :todo/home {:html [:b ?n]})}})"#,
    ] {
        let refused = notebook
            .submit(&format!("(assert (todo:2 :todo/name \"kept?\"))\n{write}"))
            .await;
        assert!(
            matches!(
                refused
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Derived(derived)))
                    if derived.relation == ":todo/home"
                        && derived.reads == [":todo/name", ":todo/where"]
                        && write.contains(derived.write.as_str())
            ),
            "{write}: {refused:?}"
        );
        let said = format!("{:?}", refused.as_ref().err());
        assert!(
            said.contains("`:todo/name`, `:todo/where`"),
            "the refusal says what to write: {said}"
        );
        assert_eq!(
            report(&mut notebook, "(select (?t :todo/name ?n))").await?,
            vec![r#"(todo:1 :todo/name "Tea")"#],
            "{write}: nothing of the document is kept"
        );
        assert_eq!(report(&mut notebook, select).await?, derived, "{write}");
    }
    // What the refusal says to write is accepted and runs.
    notebook
        .submit(r#"(assert (todo:2 :todo/name "Coffee")) (assert (todo:2 :todo/where "home"))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, select).await?,
        vec![
            r#"(todo:1 :todo/home {:html [:b "Tea"]})"#,
            r#"(todo:2 :todo/home {:html [:b "Coffee"]})"#,
        ]
    );
    Ok(())
}

/// The same refusal, `Error::Derived`, whichever way a document names the
/// attribute a view derives into: its claim, a primitive fact naming the
/// attribute in full, a second claim declared over it, a retract by
/// pattern; and where the write stands before the definition, here a
/// view's no claim is declared for. Nothing of a refused document is
/// kept. A concept a claim is declared for is written as any relation is:
/// `one_name.rs`.
#[dialog_common::test]
async fn it_refuses_a_write_of_a_derived_attribute_however_named() -> Result<()> {
    const DECLARED: &str = r#"(concept :item/name :the xyz.item/name :as text)
(concept :item/page :the xyz.item/page :as {:html any})
(view/html (?i :item/page [:b ?n]) (?i :item/name ?n))
(assert (i:1 :item/name "one"))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(DECLARED).await?;
    for write in [
        r#"(assert (i:2 :item/page {:html [:b "two"]}))"#,
        r#"(induce {:assert #{(:memory claim-one {:the :xyz.item/page :of i:2 :is {:html [:b "two"]}})}})"#,
        r#"(concept :item/alias :the xyz.item/page :as {:html any})
           (assert (i:2 :item/alias {:html [:b "two"]}))"#,
        "(retract (i:1 :item/page _))",
    ] {
        let refused = notebook
            .submit(&format!("(assert (i:3 :item/name \"kept?\"))\n{write}"))
            .await;
        assert!(
            matches!(
                refused
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Derived(derived))) if derived.relation == ":item/page"
                    && derived.reads == [":item/name"]
            ),
            "{write}: {refused:?}"
        );
        assert_eq!(
            report(&mut notebook, "(select (?i :item/name ?n))").await?,
            vec![r#"(i:1 :item/name "one")"#],
            "{write}: nothing of the document is kept"
        );
    }
    // Written before the concept in one document: refused alike.
    let mut fresh = Notebook::open().await?;
    let refused = fresh
        .submit(
            r#"(concept :item/name :the xyz.item/name :as text)
               (assert (i:2 :item/card {:html [:b "two"]}))
               (view/html (?i :item/card [:b ?n]) (?i :item/name ?n))"#,
        )
        .await;
    assert!(
        matches!(
            refused
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Derived(derived))) if derived.relation == ":item/card"
        ),
        "{refused:?}"
    );
    let unkept = fresh.submit("(select (?i :item/name ?n))").await;
    assert!(
        matches!(
            unkept
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Undeclared(_)))
        ),
        "nothing of the document is kept, its claim neither: {unkept:?}"
    );
    Ok(())
}

/// A fact of a concept's relation a peer wrote, past the check that holds
/// a write here to the claim of its name, of a value the concept's record
/// does not hold, does not stop the replica:
/// it reads the branch again, the concept still answers the row it
/// derives of another subject, and an unrelated read answers as before.
/// The same fact of a subject the concept derives a row of hides no row
/// either: `it_answers_a_concepts_row_beside_a_peers_fact_of_its_subject`.
#[dialog_common::test]
async fn it_reads_on_past_a_fact_of_a_concepts_relation_a_peer_wrote() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(HOME).await?;
    notebook
        .submit(
            r#"(concept :note/body :the xyz.note/body :as text) (assert (note:a :note/body "kept"))"#,
        )
        .await?;
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            "xyz.todo/home".to_string(),
        )?),
        of: "todo:9".parse::<dialog_query::Entity>()?,
        is: dialog_query::Value::String("written by a peer".into()),
        cardinality: Some(dialog_query::Cardinality::One),
    };
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        statement.assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let rows = report(&mut notebook, "(select (?t :todo/home {:name ?n}))").await?;
    assert!(
        rows.contains(&r#"(todo:1 :todo/home {:name "Tea"})"#.to_string()),
        "the concept answers what it derives: {rows:?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (?n :note/body ?b))").await?,
        vec![r#"(note:a :note/body "kept")"#],
        "an unrelated read answers as before"
    );
    Ok(())
}

/// A fact of a concept's relation a peer wrote for a subject the concept
/// derives a row of, of a value that is no record of it, does not hide that
/// row from a reader of the record: the read elects among the values of the
/// record's shape (#1753). Nothing reports the peer's fact yet.
#[dialog_common::test]
async fn it_answers_a_concepts_row_beside_a_peers_fact_of_its_subject() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(HOME).await?;
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            "xyz.todo/home".to_string(),
        )?),
        of: "todo:1".parse::<dialog_query::Entity>()?,
        is: dialog_query::Value::String("written by a peer".into()),
        cardinality: Some(dialog_query::Cardinality::One),
    };
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        statement.assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let rows = report(&mut notebook, "(select (?t :todo/home {:name ?n}))").await?;
    assert_eq!(
        rows,
        vec![r#"(todo:1 :todo/home {:name "Tea"})"#],
        "the peer's fact is no record, and hides none"
    );
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/name ?n))").await?,
        vec![r#"(todo:1 :todo/name "Tea")"#],
        "what the concept reads is there"
    );
    Ok(())
}

/// A fact a peer wrote of a concept's relation, beside the row the concept
/// derives of its subject
/// (`it_answers_a_concepts_row_beside_a_peers_fact_of_its_subject`), is the
/// newest value to a reader of any, and is taken away by a primitive retract
/// naming the attribute in full, which the check lets through.
#[dialog_common::test]
async fn it_takes_away_a_peers_fact_of_a_concepts_relation_by_a_primitive_retract() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(HOME).await?;
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            "xyz.todo/home".to_string(),
        )?),
        of: "todo:1".parse::<dialog_query::Entity>()?,
        is: dialog_query::Value::String("written by a peer".into()),
        cardinality: Some(dialog_query::Cardinality::One),
    };
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        statement.assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    // The concept says a record, which a text is none of.
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/home ?v))").await?,
        vec![r#"(todo:1 :todo/home {:name "Tea"})"#]
    );
    notebook
        .submit("(concept :todo/every :the xyz.todo/home :as any)")
        .await?;
    let select = "(select (?t :todo/every ?v))";
    assert_eq!(
        report(&mut notebook, select).await?,
        vec![r#"(todo:1 :todo/every "written by a peer")"#]
    );
    notebook
        .submit(
            r#"(induce {:retract #{(:memory claim-one {:the :xyz.todo/home :of todo:1 :is "written by a peer"})}})"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, select).await?,
        vec![r#"(todo:1 :todo/every {:name "Tea"})"#],
        "the row answers again"
    );
    Ok(())
}

/// A concept over a claim a rule about syntax declares beside a concept
/// of its own reads as that claim says, whichever is written first in
/// the document: the claim is declared before any concept infers one,
/// so a concept written first infers none beside it (#1177).
///
/// With the concept in an earlier document, it infers a claim of its own,
/// and the later declaration, which would take its place, is refused
/// (#1180, `it_refuses_a_claim_that_would_take_another_claims_place`).
#[dialog_common::test]
async fn it_reads_a_concept_over_a_claim_a_macro_declares_in_either_order() -> Result<()> {
    const RULE: &str = "(concept :c/k :the xyz.c/k :as natural)
         (concept :k/b :the xyz.k/b :as natural)
         (assert (c:1 :c/k 1))
         (deduce {:when #{(?form :syntax-form `(app/mc ?n ?f ?a))}
                  :assert #{(?form :syntax-expansion* `(concept ?n :the ?f :as {:x natural}))
                            (?form :syntax-expansion* `(rule (deduce (?t ?a ?y)) (?t :c/k ?y)))}} @name :app/mc)";
    const CONCEPT: &str = "(concept :k/a :the xyz.k/a :as {:x natural})
                           (rule (deduce (?t :k/a {:x ?x})) (?t :c/k ?x))";
    const USE: &str = "(app/mc :k/a xyz.k/a :k/b)";
    const SELECT: &str = "(select (?t :k/a {:x ?x}))";
    let one = vec!["(c:1 :k/a {:x 1})"];
    for (order, documents, answered) in [
        (
            "concept first",
            vec![format!("{RULE} {CONCEPT} {USE} {SELECT}")],
            one.clone(),
        ),
        (
            "use first",
            vec![format!("{RULE} {USE} {CONCEPT} {SELECT}")],
            one.clone(),
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        let mut rows = Vec::new();
        for document in &documents {
            rows = notebook
                .submit(document)
                .await
                .map_err(|error| anyhow::anyhow!("{order}: {error:#}"))?
                .0;
        }
        assert_eq!(rows, answered, "{order}");
    }
    Ok(())
}

/// A concept whose record does not fit the claim a rule about syntax
/// declares beside a concept of its own is refused at the check in
/// either order, and nothing is written. The base accepted it with the
/// concept written first, where the concept had inferred a claim of its
/// own before the held one was declared (#1177).
#[dialog_common::test]
async fn it_refuses_a_concept_unlike_a_claim_a_macro_declares_in_either_order() -> Result<()> {
    const RULE: &str = "(concept :c/k :the xyz.c/k :as natural)
         (concept :k/b :the xyz.k/b :as natural)
         (assert (c:1 :c/k 1))
         (deduce {:when #{(?form :syntax-form `(app/mc ?n ?f ?a))}
                  :assert #{(?form :syntax-expansion* `(concept ?n :the ?f :as {:x natural}))
                            (?form :syntax-expansion* `(rule (deduce (?t ?a ?y)) (?t :c/k ?y)))}} @name :app/mc)";
    const CONCEPT: &str = "(rule (deduce (?t :k/a {:y ?x})) (?t :c/k ?x))";
    const USE: &str = "(app/mc :k/a xyz.k/a :k/b)";
    for (order, document) in [
        ("concept first", format!("{CONCEPT} {USE}")),
        ("use first", format!("{USE} {CONCEPT}")),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(RULE).await?;
        let before = notebook.branch.revision();
        let refused = notebook
            .submit(&document)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Refused(why)))
                if why.contains("no concept of `:k/a` with its record")),
            "{order}: {refused:?}"
        );
        assert_eq!(notebook.branch.revision(), before, "{order}");
    }
    Ok(())
}

/// Every order of `premises`.
fn premise_orders(premises: &[&str]) -> Vec<Vec<String>> {
    if premises.len() <= 1 {
        return vec![premises.iter().map(|p| p.to_string()).collect()];
    }
    let mut all = Vec::new();
    for (at, first) in premises.iter().enumerate() {
        let mut rest = premises.to_vec();
        rest.remove(at);
        for mut order in premise_orders(&rest) {
            order.insert(0, first.to_string());
            all.push(order);
        }
    }
    all
}

/// The variable names in `text`, each `?name` but `?` alone.
fn variable_names(text: &str) -> std::collections::BTreeSet<String> {
    let mut found = std::collections::BTreeSet::new();
    let mut rest = text;
    while let Some(at) = rest.find('?') {
        let name: String = rest[at + 1..]
            .chars()
            .take_while(|c| c.is_alphanumeric() || "-_".contains(*c))
            .collect();
        if !name.is_empty() {
            found.insert(name.clone());
        }
        rest = &rest[at + 1 + name.len()..];
    }
    found
}

/// `text` with each `?name` in `names` named as `names` says.
fn renamed_variables(text: &str, names: &std::collections::BTreeMap<String, String>) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find('?') {
        out.push_str(&rest[..=at]);
        let name: String = rest[at + 1..]
            .chars()
            .take_while(|c| c.is_alphanumeric() || "-_".contains(*c))
            .collect();
        out.push_str(names.get(&name).unwrap_or(&name));
        rest = &rest[at + 1 + name.len()..];
    }
    out.push_str(rest);
    out
}

/// A name for each variable in `text`, in the reverse of their
/// alphabetical order.
fn reversed_names(text: &str) -> std::collections::BTreeMap<String, String> {
    let all = variable_names(text);
    all.iter()
        .enumerate()
        .map(|(at, name)| (name.clone(), format!("v{:04}", all.len() - at)))
        .collect()
}

/// The claims a head fold below reads, and its head.
const HEAD_FOLD_CLAIMS: &str = "(concept :c/v :the xyz.c/v :as integer)
     (concept :c/name :the xyz.c/name :as text)
     (concept :c/tag :the xyz.c/tag :as text)
     (concept :out/m :the xyz.out/m :as integer)";
const HEAD_FOLD: &str = "(?h :out/m (max ?n))";

/// An analyzer that knows [`HEAD_FOLD_CLAIMS`].
fn head_fold_analyzer() -> Result<dialog_notation::Analyzer> {
    let mut analyzer = dialog_notation::Analyzer::new()?;
    let checked = dialog_notation::compiler::check(&analyzer, HEAD_FOLD_CLAIMS);
    analyzer.applied(&checked);
    assert_eq!(checked.refusals().count(), 0, "the claims are accepted");
    Ok(analyzer)
}

/// What the select of [`HEAD_FOLD`] over `premises` is refused with,
/// which is `Error::Unsupported`. `names` renames its variables.
fn head_fold_refusal(
    analyzer: &mut dialog_notation::Analyzer,
    names: &std::collections::BTreeMap<String, String>,
    premises: &[String],
) -> Result<String> {
    let select = renamed_variables(
        &format!("(select {HEAD_FOLD} {})", premises.join(" ")),
        names,
    );
    let checked = dialog_notation::compiler::check(analyzer, &select);
    let found = checked
        .refusals()
        .next()
        .ok_or_else(|| anyhow::anyhow!("not refused: {select}"))?;
    assert!(
        matches!(found.refusal, Some(Error::Unsupported(_))),
        "{select}: {found:?}"
    );
    Ok(found.message.clone())
}

/// Asserts that one select, in each of its `spellings`, is refused
/// alike: in every order of its premises, as written and with every
/// variable renamed so that their alphabetical order is reversed. A
/// spelling is its premises and what its refusal says of those that
/// block. Where that quotes a premise it is in the spelling's own names
/// and order; the rest of the message is one text for all, the head's
/// variables aside.
fn assert_head_fold_refused_alike(spellings: &[(&[&str], &str)]) -> Result<()> {
    let mut analyzer = head_fold_analyzer()?;
    let mut expected: Option<String> = None;
    for (premises, said) in spellings {
        let reversed = reversed_names(&format!("{HEAD_FOLD} {}", premises.join(" ")));
        for names in [Default::default(), reversed] {
            let head = renamed_variables(HEAD_FOLD, &names);
            let said = renamed_variables(said, &names);
            for order in premise_orders(premises) {
                let message = head_fold_refusal(&mut analyzer, &names, &order)?;
                assert!(
                    message.contains(&said),
                    "{order:?}, renamed {names:?}, does not say {said}: {message}"
                );
                let rest = message.replace(&said, "<said>").replace(&head, "<head>");
                assert_eq!(
                    &rest,
                    expected.get_or_insert_with(|| rest.clone()),
                    "{order:?}, renamed {names:?}"
                );
            }
        }
    }
    Ok(())
}

/// A head fold refused for its premises names the same premise, and says
/// the same of it, whatever order the premises are written in and
/// whatever their variables are named: premises are a set, and names are
/// the author's. Each case holds two blocking premises of different
/// forms: a supplied formula is named before a form a head fold does not
/// take, and of two refused alike the one of the least form.
#[dialog_common::test]
fn it_refuses_a_head_fold_alike_whatever_order_its_blocking_premises_are_in() -> Result<()> {
    let read = "(?h :c/v* ?n)";
    let cases = [
        (
            "({:text ?s} syntax-read {:at ?k :tree ?t})",
            "(?h :c/v* (option ?z))",
            "rows, and ({:text ?s} syntax-read {:at ?k :tree ?t}) asks a supplied formula: ",
        ),
        (
            "(?h :c/v* (option ?z))",
            "(unless (?h :c/name _))",
            "rows, and (?h :c/v* (option ?z)) is none of these: ",
        ),
        (
            "(?x = (count ?n))",
            "(?y = (distinct ?n))",
            "rows, and the premise (?x = (count ?n)) folds as well: fold the premise's read ",
        ),
        (
            "(?q = ?r)",
            "(?a < ?b)",
            "rows, and (?a < ?b) reads a variable no other premise binds, ",
        ),
    ];
    for (one, other, said) in cases {
        assert_head_fold_refused_alike(&[(&[read, one, other], said)])?;
    }
    Ok(())
}

/// Blocking premises alike but for their variables' names are counted
/// and said by their form with no variable named, whatever the names and
/// the order: to quote one of them would choose by either. One case for
/// each reason a premise blocks.
#[dialog_common::test]
fn it_refuses_a_head_fold_alike_whatever_its_variables_are_named() -> Result<()> {
    let read = "(?h :c/v* ?n)";
    let cases = [
        (
            "({:text ?s} syntax-read {:at ?k :tree ?t})",
            "({:text ?u} syntax-read {:at ?j :tree ?w})",
            "rows, and 2 premises of the form `({:text ?} syntax-read {:at ? :tree ?})` ask a \
             supplied formula: ",
        ),
        (
            "(?a :c/v* (option ?b))",
            "(?h :c/v* (option ?z))",
            "rows, and 2 premises of the form `(? :c/v* (option ?))` are none of these: ",
        ),
        (
            "(?b = (count ?n))",
            "(?x = (count ?n))",
            "rows, and 2 premises of the form `(? = (count ?))` fold as well: fold each \
             premise's read ",
        ),
        (
            "(?a < ?b)",
            "(?q < ?n)",
            "rows, and 2 premises of the form `(? < ?)` read variables no other premise binds, ",
        ),
    ];
    for (one, other, said) in cases {
        assert_head_fold_refused_alike(&[(&[read, one, other], said)])?;
    }
    Ok(())
}

/// Blocking premises that share their variables, so that nothing or
/// little but the names tells them apart, are counted alike in every
/// order and naming: a cycle of three, two cycles of two, a premise
/// written twice, and six where a variable compared with itself is no
/// renaming of one that is not.
#[dialog_common::test]
fn it_counts_every_blocking_premise_alike_in_a_head_fold_refusal() -> Result<()> {
    let cases: [(&[&str], usize); 4] = [
        (&["(?h :c/v* ?n)", "(?p < ?q)", "(?q < ?r)", "(?r < ?p)"], 3),
        (
            &[
                "(?h :c/v* ?n)",
                "(?a < ?b)",
                "(?b < ?a)",
                "(?c < ?d)",
                "(?d < ?c)",
            ],
            4,
        ),
        (&["(?h :c/v* ?n)", "(?a < ?b)", "(?a < ?b)"], 2),
        (
            &[
                "(?h :c/v* ?n)",
                "(?a < ?a)",
                "(?a < ?b)",
                "(?b < ?a)",
                "(?b < ?c)",
                "(?c < ?b)",
                "(?c < ?c)",
            ],
            6,
        ),
    ];
    for (premises, count) in cases {
        let said = format!(
            "rows, and {count} premises of the form `(? < ?)` read variables no other premise \
             binds, "
        );
        assert_head_fold_refused_alike(&[(premises, &said)])?;
    }
    Ok(())
}

/// The order written inside a premise that carries no meaning, of the
/// members of an `unless` or a set, the fields of a struct and the
/// relations of a fact of several, at any depth, changes neither which
/// premise a head fold's refusal names nor how many. In each case the
/// first premise is named, and as text its second spelling sorts after
/// the other premise.
#[dialog_common::test]
fn it_refuses_a_head_fold_alike_whatever_order_a_blocking_premise_is_written_in() -> Result<()> {
    let read = "(?h :c/v* ?n)";
    let cases = [
        (
            "(unless (?h :c/name _) (?h :c/v* _))",
            "(unless (?h :c/v* _) (?h :c/name _))",
            "(unless (?h :c/tag _))",
        ),
        (
            "(unless (?h :c/v* _) (unless (?h :c/name _) (?h :c/tag _)))",
            "(unless (unless (?h :c/tag _) (?h :c/name _)) (?h :c/v* _))",
            "(unless (?h :c/v* _) (unless (?h :c/name _) (?h :c/v* _)))",
        ),
        (
            "(unless (?h :c/name #{\"a\" \"c\"}))",
            "(unless (?h :c/name #{\"c\" \"a\"}))",
            "(unless (?h :c/name #{\"b\"}))",
        ),
        (
            "(unless (?h :c/name [{:a ?x :c ?y}]))",
            "(unless (?h :c/name [{:c ?y :a ?x}]))",
            "(unless (?h :c/name [{:b ?z}]))",
        ),
        (
            "(?h :c/name ?s :c/v* ?k)",
            "(?h :c/v* ?k :c/name ?s)",
            "(?h :c/tag ?t :c/v* ?j)",
        ),
    ];
    for (one, swapped, other) in cases {
        let said = |premise: &str| format!("rows, and {premise} is none of these: ");
        assert_head_fold_refused_alike(&[
            (&[read, one, other], &said(one)),
            (&[read, swapped, other], &said(swapped)),
        ])?;
    }
    // Two premises that write one struct's fields in different orders
    // are alike.
    let (one, swapped) = (
        "({:text ?s} syntax-read {:at ?k :tree ?t})",
        "({:text ?s} syntax-read {:tree ?t :at ?k})",
    );
    let (other, other_swapped) = (
        "({:text ?u} syntax-read {:at ?j :tree ?w})",
        "({:text ?u} syntax-read {:tree ?w :at ?j})",
    );
    let said = "rows, and 2 premises of the form `({:text ?} syntax-read {:at ? :tree ?})` ask a \
                supplied formula: ";
    assert_head_fold_refused_alike(&[
        (&[read, one, other_swapped], said),
        (&[read, swapped, other], said),
        (&[read, one, other], said),
        (&[read, swapped, other_swapped], said),
    ])
}

/// The order of a tuple's items and of a formula's positions carries
/// meaning, so premises alike but for it are of two forms: the one of the
/// least form is quoted, and the two are not counted as one.
#[dialog_common::test]
fn it_tells_the_order_of_a_tuple_and_a_formula_apart_in_a_head_fold_refusal() -> Result<()> {
    let read = "(?h :c/v* ?n)";
    let cases = [
        (
            "(unless (?h :c/name [1 ?a]))",
            "(unless (?h :c/name [?b 1]))",
            "rows, and (unless (?h :c/name [1 ?a])) is none of these: ",
        ),
        (
            "(1 < ?a)",
            "(?b < 1)",
            "rows, and (1 < ?a) reads a variable no other premise binds, ",
        ),
    ];
    for (one, other, said) in cases {
        assert_head_fold_refused_alike(&[(&[read, one, other], said)])?;
    }
    Ok(())
}

/// Several hundred premises alike are refused in time that does not run
/// away with their number, and alike as written, backwards and renamed:
/// comparisons of variables of their own, a chain of them, and ties of
/// one variable to each of the others.
#[dialog_common::test]
fn it_refuses_a_head_fold_of_hundreds_of_alike_premises_promptly() -> Result<()> {
    const COUNT: usize = 400;
    let mut analyzer = head_fold_analyzer()?;
    type Premise = fn(usize) -> String;
    let cases: [(&str, Premise); 3] = [
        ("(? < ?)", |at| format!("(?a{at} < ?b{at})")),
        ("(? < ?)", |at| format!("(?a{at} < ?a{})", at + 1)),
        ("(? = ?)", |at| format!("(?a = ?b{at})")),
    ];
    for (form, premise) in cases {
        let mut premises: Vec<String> = std::iter::once("(?h :c/v* ?n)".to_string())
            .chain((0..COUNT).map(premise))
            .collect();
        let said = format!(
            "rows, and {COUNT} premises of the form `{form}` read variables no other premise \
             binds, "
        );
        let reversed = reversed_names(&format!("{HEAD_FOLD} {}", premises.join(" ")));
        let started = dialog_common::time::Instant::now();
        let written = head_fold_refusal(&mut analyzer, &Default::default(), &premises)?;
        assert!(written.contains(&said), "{written}");
        premises.reverse();
        assert_eq!(
            head_fold_refusal(&mut analyzer, &Default::default(), &premises)?,
            written
        );
        assert_eq!(
            head_fold_refusal(&mut analyzer, &reversed, &premises)?,
            written.replace(HEAD_FOLD, &renamed_variables(HEAD_FOLD, &reversed))
        );
        // Far more than it takes, and far less than a refusal that
        // compares each premise with every other in rounds. That each
        // variable is asked for once is counted beside `lift_head`, in
        // `it_asks_once_whether_each_variable_of_a_head_fold_is_bound`.
        let taken = started.elapsed();
        assert!(taken.as_secs() < 10, "{form}: {taken:?}");
    }
    Ok(())
}

/// A head fold whose value the premises read as several kinds, none of
/// them the head's claim's, is refused naming the same kind whatever
/// order the premises are written in: the least by its written form.
/// Every order of the premises is tried. A value tied, `(?n = ?a)`, to
/// values read as several kinds is not yet alike in every order (#1202).
#[dialog_common::test]
fn it_refuses_a_head_fold_of_several_kinds_alike_whatever_their_order() -> Result<()> {
    const CLAIMS: &str = "(concept :c/v :the xyz.c/v :as integer)
         (concept :c/t :the xyz.c/t :as text)
         (concept :c/b :the xyz.c/b :as boolean)
         (concept :out/m :the xyz.out/m :as integer)";
    let cases: [(&[&str], &str); 1] = [(
        &["(?c :c/v* ?k)", "(?c :c/t* ?n)", "(?c :c/b* ?n)"],
        "boolean",
    )];
    for (premises, bound) in cases {
        for order in premise_orders(premises) {
            let select = format!("(select (?c :out/m (max ?n)) {})", order.join(" "));
            let checked = dialog_notation::compiler::check(
                &dialog_notation::Analyzer::new()?,
                &format!("{CLAIMS} {select}"),
            );
            let found = checked
                .refusals()
                .next()
                .ok_or_else(|| anyhow::anyhow!("not refused: {select}"))?;
            assert!(
                matches!(&found.refusal, Some(Error::Mistyped(mistyped))
                    if mistyped.bound == bound && mistyped.folds),
                "{select}: {found:?}"
            );
        }
    }
    Ok(())
}

/// A rule that writes a value its premises read as several kinds, more
/// than one of which the written claim does not hold, is refused naming
/// the same kind whatever order the premises are written in: the one that
/// is held by the other, as an integer among floats, is what both read.
#[dialog_common::test]
fn it_refuses_a_rule_writing_several_kinds_alike_whatever_its_premises_order() -> Result<()> {
    const CLAIMS: &str = "(concept :c/v :the xyz.c/v :as integer)
         (concept :d/f :the xyz.d/f :as float)
         (concept :o/t :the xyz.o/t :as text)";
    for order in premise_orders(&["(?c :c/v* ?n)", "(?c :d/f* ?n)"]) {
        let rule = format!("(rule (deduce (?c :o/t ?n)) {})", order.join(" "));
        let checked = dialog_notation::compiler::check(
            &dialog_notation::Analyzer::new()?,
            &format!("{CLAIMS} {rule}"),
        );
        let found = checked
            .refusals()
            .next()
            .ok_or_else(|| anyhow::anyhow!("not refused: {rule}"))?;
        assert!(
            matches!(&found.refusal, Some(Error::Mistyped(mistyped))
                if mistyped.bound == "integer" && mistyped.declared == "text" && !mistyped.folds),
            "{rule}: {found:?}"
        );
    }
    Ok(())
}

/// A claim that would take the place of a claim of its name and value
/// naming another attribute is refused at the check, `Error::Supplants` of a
/// view's and `Error::Overlapping` of an author's, and nothing is written; what
/// read the name before answers as before (#1180, #1187). Whether the claim it
/// would replace was inferred by a view,
/// declared by an earlier document, or declared earlier in the same one,
/// by a claim written or one a rule about syntax holds. Declaring a claim
/// again as it was declared is no replacement.
#[dialog_common::test]
async fn it_refuses_a_claim_that_would_take_another_claims_place() -> Result<()> {
    const BASE: &str = "(concept :c/k :the xyz.c/k :as natural)
         (concept :k/b :the xyz.k/b :as natural)
         (concept :k/c :the xyz.k/c :as natural)
         (assert (c:1 :c/k 1))
         (deduce {:when #{(?form :syntax-form `(app/mc ?n ?f ?a))}
                  :assert #{(?form :syntax-expansion* `(concept ?n :the ?f :as {:html any}))
                            (?form :syntax-expansion* `(rule (deduce (?t ?a ?y)) (?t :c/k ?y)))}} @name :app/mc)";
    const VIEW: &str = "(view/html (?t :k/a [:b ?x]) (?t :c/k ?x))";
    const SELECT: &str = "(select (?t :k/a {:html ?x}))";
    const WRITTEN: &str = "(concept :k/n :the xyz.k/n :as natural) (assert (c:1 :k/n 5))";
    let cases: [(&str, String, &str, String, bool); 6] = [
        (
            "a claim written over a view's relation",
            VIEW.to_string(),
            SELECT,
            "(concept :k/a :the xyz.k/a :as {:html any})".to_string(),
            true,
        ),
        (
            "a claim a rule about syntax holds over a view's relation",
            VIEW.to_string(),
            SELECT,
            "(app/mc :k/a xyz.k/a :k/b)".to_string(),
            true,
        ),
        (
            "a concept of another attribute over one of an earlier document",
            WRITTEN.to_string(),
            "(select (?t :k/n ?n))",
            "(concept :k/n :the abc.k/n :as natural)".to_string(),
            false,
        ),
        (
            "two claims of one name in one document",
            WRITTEN.to_string(),
            "(select (?t :k/n ?n))",
            "(concept :k/m :the xyz.k/m :as natural) (concept :k/m :the abc.k/m :as natural)"
                .to_string(),
            false,
        ),
        (
            "two claims rules about syntax hold, in one document",
            WRITTEN.to_string(),
            "(select (?t :k/n ?n))",
            "(app/mc :k/a xyz.k/a :k/b) (app/mc :k/a abc.k/a :k/c)".to_string(),
            false,
        ),
        (
            "a view between two claims rules about syntax hold",
            WRITTEN.to_string(),
            "(select (?t :k/n ?n))",
            format!("(app/mc :k/a xyz.k/a :k/b) {VIEW} (app/mc :k/a abc.k/a :k/c)"),
            false,
        ),
    ];
    for (case, earlier, select, later, concept) in cases {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{BASE} {earlier}")).await?;
        let answered = report(&mut notebook, select).await?;
        assert!(!answered.is_empty(), "{case}: the earlier select answers");
        let before = notebook.branch.revision();
        let refused = notebook
            .submit(&later)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            match concept {
                true => matches!(&refused, Err(Ok(Error::Supplants(..)))),
                false => matches!(&refused, Err(Ok(Error::Overlapping(..)))),
            },
            "{case}: {refused:?}"
        );
        assert_eq!(notebook.branch.revision(), before, "{case}");
        assert_eq!(report(&mut notebook, select).await?, answered, "{case}");
    }
    // A claim declared again as it was is no replacement.
    let mut notebook = Notebook::open().await?;
    notebook.submit(&format!("{BASE} {WRITTEN}")).await?;
    notebook
        .submit("(concept :k/n :the xyz.k/n :as natural)")
        .await?;
    notebook
        .submit("(concept :k/n :the xyz.k/n :as natural)")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :k/n ?n))").await?,
        vec!["(c:1 :k/n 5)"]
    );
    Ok(())
}

/// A peer's data never takes a claim's place: the name a claim gives a
/// relation is the checking session's, and a peer's facts are kept under
/// the attribute they name. A concept's select answers what the concept
/// derives after a peer wrote facts under another attribute of the
/// concept's name, as a later document's claim would have named it
/// (#1180).
#[dialog_common::test]
async fn it_reads_a_concept_past_a_peers_facts_of_another_attribute_of_its_name() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :c/k :the xyz.c/k :as natural)
             (assert (c:1 :c/k 1))
             (concept :k/a :the xyz.k/a :as {:x natural})
             (rule (deduce (?t :k/a {:x ?x})) (?t :c/k ?x))",
        )
        .await?;
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            "abc.k/a".to_string(),
        )?),
        of: "c:1".parse::<dialog_query::Entity>()?,
        is: dialog_query::Value::String("written by a peer".into()),
        cardinality: Some(dialog_query::Cardinality::One),
    };
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        statement.assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :k/a {:x ?x}))").await?,
        vec!["(c:1 :k/a {:x 1})"]
    );
    Ok(())
}
