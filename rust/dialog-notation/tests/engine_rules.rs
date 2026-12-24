//! A primitive `deduce` or `induce` is one engine rule: every fact it
//! asserts and retracts is a write of that rule (body format 6), each of
//! its own entity, so a toggle that retracts what it flips, and a rule
//! that writes two entities from one match, are stored once. A concept
//! is one stored `deduce`, and the relation it deduces reads the same
//! however a premise spells the read.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Bob's grocery list.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// The todo list.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// The engine rules `text` installs, by their entities, and how many of
/// each kind: deductive, inductive.
fn installed(text: &str) -> Result<(BTreeSet<String>, usize, usize)> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    let mut rules = BTreeSet::new();
    let (mut deduce, mut induce) = (0, 0);
    for step in checked.steps() {
        match step {
            Step::Deduce(rule) => {
                deduce += 1;
                rules.insert(rule.this().to_string());
            }
            Step::Induce(rule) => {
                induce += 1;
                rules.insert(rule.this().to_string());
            }
            _ => {}
        }
    }
    Ok((rules, deduce, induce))
}

/// The rows `select` answers.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// The engine rules each fixture installs: one a definition. The counts
/// pin what the fixtures store, a rule a `deduce` or `induce` whatever
/// it writes.
#[dialog_common::test]
fn it_installs_one_engine_rule_a_definition_of_each_fixture() -> Result<()> {
    let (grocery, deduce, induce) = installed(GROCERY)?;
    assert_eq!(
        (grocery.len(), deduce, induce),
        (GROCERY_RULES, 1, 1),
        "{grocery:?}"
    );
    let (todo, deduce, induce) = installed(TODO)?;
    assert_eq!(
        (todo.len(), deduce, induce),
        (TODO_RULES, TODO_DEDUCE, TODO_INDUCE),
        "{todo:?}"
    );
    Ok(())
}

/// The toggle written with its retraction, as one `induce` that
/// retracts the value it read and asserts the other, is one stored rule:
/// one `dialog.rule/source`. Sent, it flips the item; sent again, it
/// flips it back.
#[dialog_common::test]
async fn it_stores_a_toggle_that_retracts_what_it_flips_as_one_rule() -> Result<()> {
    let claims = "(claim (:grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (claim (:grocery/done* boolean) {:the :demo.grocery/done :cardinality :many})
                  (claim (:grocery/toggle {:item entity}) {:the :demo.grocery/toggle})";
    let toggle = "(induce {:when    #{(_ :grocery/toggle! {:item ?item})
                                     (?item :grocery/done* ?done)
                                     (?done boolean/not ?flipped)}
                           :retract #{(?item :grocery/done* ?done)}
                           :assert  #{(?item :grocery/done* ?flipped)}})";
    let (rules, deduce, induce) = installed(&format!("{claims}\n{toggle}"))?;
    assert_eq!((rules.len(), deduce, induce), (1, 0, 1), "{rules:?}");

    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{claims}\n{toggle}")).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit("(claim (:rule/source any) :dialog.rule/source)")
        .await?;
    let sources = rows(&mut notebook, "(select (?r :rule/source ?v))").await?;
    assert_eq!(sources.len(), 1, "{sources:?}");
    notebook
        .submit(r#"(assert (item:1 :grocery/name "milk")) (assert (item:1 :grocery/done* false))"#)
        .await?;
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done* ?d))").await?,
        ["(item:1 :grocery/done* true)"]
    );
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done* ?d))").await?,
        ["(item:1 :grocery/done* false)"]
    );
    Ok(())
}

/// A rule that writes two entities from one match is one rule, and one
/// match writes both.
#[dialog_common::test]
async fn it_stores_a_rule_writing_two_entities_from_one_match_as_one_rule() -> Result<()> {
    let text = r#"(claim (:pair/left* text) {:the :demo.pair/left :cardinality :many})
                  (claim (:pair/right* text) {:the :demo.pair/right :cardinality :many})
                  (claim (:pair/with* entity) {:the :demo.pair/with :cardinality :many})
                  (induce {:when   #{(?a :pair/with* ?b)}
                           :assert #{(?a :pair/right* "seen") (?b :pair/left* "seen")}})"#;
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (1, 0, 1), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook.submit("(assert (a:1 :pair/with* b:1))").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?x :pair/right* ?v))").await?,
        [r#"(a:1 :pair/right* "seen")"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?x :pair/left* ?v))").await?,
        [r#"(b:1 :pair/left* "seen")"#]
    );
    Ok(())
}

/// A concept is one stored `deduce`, and what it deduces is read the
/// same through the concept's relation in a query and through a plain
/// fact pattern in a rule's premise.
#[dialog_common::test]
async fn it_reads_a_deduced_attribute_alike_through_a_concept_and_a_fact() -> Result<()> {
    let text = r#"(claim (:grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (concept (?i :demo.grocery/label ?n) (?i :grocery/name ?n))"#;
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (1, 1, 0), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            r#"{text}
               (claim (:grocery/seen* text) {{:the :demo.grocery/seen :cardinality :many}})
               (induce {{:when   #{{(_ claim/many {{:the :demo.grocery/label :of ?i :is ?n}})}}
                        :assert #{{(?i :grocery/seen* ?n)}}}})"#
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(r#"(assert (item:1 :grocery/name "milk")) (assert (item:2 :grocery/name "eggs"))"#)
        .await?;
    let labels = rows(&mut notebook, "(select (?i :demo.grocery/label ?n))").await?;
    let seen = rows(&mut notebook, "(select (?i :grocery/seen* ?n))").await?;
    assert_eq!(labels.len(), 2, "{labels:?}");
    assert_eq!(
        labels
            .iter()
            .map(|row| row.replace(":demo.grocery/label", ":grocery/seen*"))
            .collect::<Vec<_>>(),
        seen
    );
    Ok(())
}

/// The engine rules the grocery list installs: its concept and its
/// toggle. Its view is kept as a shape and installs none.
const GROCERY_RULES: usize = 2;
/// The engine rules the todo list installs: its three `induce`s and the
/// `deduce`s of its two concepts that gather nothing, `:todo/open` and
/// `:list/entry*` (the two that gather are kept as shapes). A rule a
/// fact it wrote made seven.
const TODO_RULES: usize = 5;
/// The todo list's deductive rules.
const TODO_DEDUCE: usize = 2;
/// The todo list's inductive rules.
const TODO_INDUCE: usize = 3;

/// A read that asks whether its fact was deduced passes the question
/// to the engine's attribute premise: `:deduced true` reads what a rule
/// deduced, `:deduced false` what was written, and a variable reads both
/// and binds which each is. A read that asks nothing reads both alike.
#[dialog_common::test]
async fn it_reads_written_and_deduced_facts_as_a_read_asks() -> Result<()> {
    let text = r#"(claim (:grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (claim (:grocery/label* text) {:the :demo.grocery/label :cardinality :many})
                  (claim (:grocery/deduced* text) {:the :demo.grocery/deduced :cardinality :many})
                  (claim (:grocery/written* text) {:the :demo.grocery/written :cardinality :many})
                  (claim (:grocery/any* text) {:the :demo.grocery/any :cardinality :many})
                  (claim (:grocery/how* boolean) {:the :demo.grocery/how :cardinality :many})
                  (deduce {:when   #{(_ claim/one {:the :demo.grocery/name :of ?i :is ?n})}
                           :assert #{(_ claim/many {:the :demo.grocery/label :of ?i :is ?n})}})
                  (induce {:when   #{(_ claim/many {:the :demo.grocery/label :of ?i :is ?n :deduced true})}
                           :assert #{(:memory claim/many {:the :demo.grocery/deduced :of ?i :is ?n})}})
                  (induce {:when   #{(_ claim/many {:the :demo.grocery/label :of ?i :is ?n :deduced false})}
                           :assert #{(:memory claim/many {:the :demo.grocery/written :of ?i :is ?n})}})
                  (induce {:when   #{(_ claim/many {:the :demo.grocery/label :of ?i :is ?n})}
                           :assert #{(:memory claim/many {:the :demo.grocery/any :of ?i :is ?n})}})
                  (induce {:when   #{(_ claim/many {:the :demo.grocery/label :of ?i :is _ :deduced ?d})}
                           :assert #{(:memory claim/many {:the :demo.grocery/how :of ?i :is ?d})}})"#;
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(r#"(assert (item:1 :grocery/name "milk")) (assert (item:2 :grocery/label* "jam"))"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/deduced* ?n))").await?,
        [r#"(item:1 :grocery/deduced* "milk")"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/written* ?n))").await?,
        [r#"(item:2 :grocery/written* "jam")"#]
    );
    let mut any = rows(&mut notebook, "(select (?i :grocery/any* ?n))").await?;
    any.sort();
    assert_eq!(
        any,
        [
            r#"(item:1 :grocery/any* "milk")"#,
            r#"(item:2 :grocery/any* "jam")"#
        ]
    );
    let mut how = rows(&mut notebook, "(select (?i :grocery/how* ?d))").await?;
    how.sort();
    assert_eq!(
        how,
        [
            "(item:1 :grocery/how* true)",
            "(item:2 :grocery/how* false)"
        ]
    );
    Ok(())
}

/// A `select` asks whether a fact was deduced as a rule's premise does:
/// its fact is the engine's attribute premise, and `:deduced` passes
/// through to it. `true` answers what the rule deduced, `false` what was
/// written, and a variable both.
#[dialog_common::test]
async fn it_selects_written_and_deduced_facts_as_a_select_asks() -> Result<()> {
    let text = r#"(claim (:grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (claim (:grocery/label* text) {:the :demo.grocery/label :cardinality :many})
                  (deduce {:when   #{(_ claim/one {:the :demo.grocery/name :of ?i :is ?n})}
                           :assert #{(_ claim/many {:the :demo.grocery/label :of ?i :is ?n})}})"#;
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(r#"(assert (item:1 :grocery/name "milk")) (assert (item:2 :grocery/label* "jam"))"#)
        .await?;
    let select = |deduced: &str| {
        format!(
            "(select (_ claim/many {{:the :demo.grocery/label :of ?i :is ?n :deduced {deduced}}}))"
        )
    };
    let mut deduced = rows(&mut notebook, &select("true")).await?;
    deduced.sort();
    let mut written = rows(&mut notebook, &select("false")).await?;
    written.sort();
    let mut both = rows(&mut notebook, &select("?d")).await?;
    both.sort();
    assert_eq!(deduced, [r#"(demo.grocery item:1 label: "milk")"#]);
    assert_eq!(written, [r#"(demo.grocery item:2 label: "jam")"#]);
    assert_eq!(
        both,
        [
            r#"(demo.grocery item:1 label: "milk")"#,
            r#"(demo.grocery item:2 label: "jam")"#
        ]
    );
    Ok(())
}

/// A read that asks which rule its fact came through passes the
/// question to the engine's attribute premise: `:by ?rule` reads what a
/// rule deduced, binding the rule's entity, and no written fact; `:by`
/// the entity of a rule reads that rule's facts. A `select` asks alike.
#[dialog_common::test]
async fn it_reads_the_rule_a_fact_came_through_as_a_read_asks() -> Result<()> {
    let text = r#"(claim (:grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (claim (:grocery/kind text) {:the :demo.grocery/kind :cardinality :one})
                  (claim (:grocery/label* text) {:the :demo.grocery/label :cardinality :many})
                  (claim (:grocery/through* entity) {:the :demo.grocery/through :cardinality :many})
                  (deduce {:when   #{(_ claim/one {:the :demo.grocery/name :of ?i :is ?n})}
                           :assert #{(_ claim/many {:the :demo.grocery/label :of ?i :is ?n})}})
                  (deduce {:when   #{(_ claim/one {:the :demo.grocery/kind :of ?i :is ?k})}
                           :assert #{(_ claim/many {:the :demo.grocery/label :of ?i :is ?k})}})
                  (induce {:when   #{(_ claim/many {:the :demo.grocery/label :of ?i :is "milk" :by ?rule})}
                           :assert #{(:memory claim/many {:the :demo.grocery/through :of ?i :is ?rule})}})"#;
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk")) (assert (item:1 :grocery/kind "dairy"))
               (assert (item:2 :grocery/label* "milk"))"#,
        )
        .await?;
    // The one rule that deduced "milk" of item:1, and nothing of item:2,
    // whose label was written.
    let through = rows(&mut notebook, "(select (?i :grocery/through* ?r))").await?;
    let [row] = through.as_slice() else {
        anyhow::bail!("one rule deduced it: {through:?}");
    };
    let rule = row
        .strip_prefix("(item:1 :grocery/through* ")
        .and_then(|rest| rest.strip_suffix(')'))
        .filter(|rule| rule.starts_with("rule:"))
        .ok_or_else(|| anyhow::anyhow!("the entity of a rule: {row}"))?;
    let select = |by: &str| {
        format!("(select (_ claim/many {{:the :demo.grocery/label :of ?i :is ?n :by {by}}}))")
    };
    let mut asked = rows(&mut notebook, &select("?r")).await?;
    asked.sort();
    assert_eq!(
        asked,
        [
            r#"(demo.grocery item:1 label: "dairy")"#,
            r#"(demo.grocery item:1 label: "milk")"#
        ],
        "each deduced fact, and no written one"
    );
    assert_eq!(
        rows(&mut notebook, &select(rule)).await?,
        [r#"(demo.grocery item:1 label: "milk")"#],
        "the facts of the rule named"
    );
    // A write says nothing of the rule its fact comes through: one that
    // does is refused where the rule is compiled, and nothing is
    // installed.
    let written = notebook
        .submit(
            r#"(deduce {:when   #{(_ claim/one {:the :demo.grocery/kind :of ?i :is ?k})}
                        :assert #{(_ claim/many {:the :demo.grocery/label :of ?i :is "kind" :by ?r})}})"#,
        )
        .await;
    assert!(
        matches!(
            written.as_ref().map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Refused(why))) if why.contains("is written and says `:by")
        ),
        "{written:?}"
    );
    assert_eq!(
        rows(&mut notebook, &select("?r")).await?.len(),
        2,
        "the refused rule deduces nothing"
    );
    // What is asked is a rule's entity or a variable: anything else is
    // refused where the select is compiled.
    let refused = notebook.submit(&select("true")).await;
    assert!(
        matches!(
            refused.as_ref().map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Refused(why))) if why.contains("asks `:by`")
        ),
        "{refused:?}"
    );
    Ok(())
}

/// A retraction of `_` retracts whatever the cell holds, and nothing
/// else: the rule is one premise and one write, and an entity whose cell
/// holds nothing is left as it was. The retraction names its layer,
/// `:memory`, the one a short form writes into.
#[dialog_common::test]
async fn it_retracts_whatever_a_cell_holds() -> Result<()> {
    let text = "(claim (:grocery/name text) {:the :demo.grocery/name :cardinality :one})
                (claim (:grocery/tag* text) {:the :demo.grocery/tag :cardinality :many})
                (claim (:grocery/clear {:item entity}) {:the :demo.grocery/clear})
                (induce {:when    #{(_ :grocery/clear! {:item ?item})}
                         :retract #{(:memory claim/many {:the :demo.grocery/tag :of ?item :is _})}})";
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (1, 0, 1), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(
            r#"(assert (item:1 :grocery/tag* "red")) (assert (item:1 :grocery/tag* "blue")) (assert (item:1 :grocery/name "milk"))
               (assert (item:2 :grocery/tag* "green")) (assert (item:3 :grocery/name "eggs"))"#,
        )
        .await?;
    notebook.submit("(:grocery/clear! {:item item:1})").await?;
    notebook.submit("(:grocery/clear! {:item item:3})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/tag* ?t))").await?,
        [r#"(item:2 :grocery/tag* "green")"#]
    );
    let mut names = rows(&mut notebook, "(select (?i :grocery/name ?n))").await?;
    names.sort();
    assert_eq!(
        names,
        [
            r#"(item:1 :grocery/name "milk")"#,
            r#"(item:3 :grocery/name "eggs")"#
        ]
    );
    Ok(())
}

/// A member of a record a rule reads written with its type, `(boolean
/// ?done)` or `(boolean _)`, takes only a value of that type. A record
/// takes one holding more than it names, `... _` written or not: a
/// record in a fact pattern is open by default.
#[dialog_common::test]
async fn it_reads_a_records_typed_members_by_their_type() -> Result<()> {
    let text = r#"(claim (:grocery/entry* any) {:the :demo.grocery/entry :cardinality :many})
(claim (:grocery/seen* text) {:the :demo.grocery/seen :cardinality :many})
(claim (:grocery/open* text) {:the :demo.grocery/open :cardinality :many})
(claim (:grocery/flagged* text) {:the :demo.grocery/flagged :cardinality :many})
(induce {:when   #{(_ claim/many {:the :demo.grocery/entry :of ?item
                                  :is {:title (text ?title) :done (boolean ?done)}})}
         :assert #{(:memory claim/many {:the :demo.grocery/seen :of ?item :is ?title})}})
(induce {:when   #{(_ claim/many {:the :demo.grocery/entry :of ?item :is {:title (text ?title) ... _}})}
         :assert #{(:memory claim/many {:the :demo.grocery/open :of ?item :is ?title})}})
(induce {:when   #{(_ claim/many {:the :demo.grocery/entry :of ?item
                                  :is {:title (text ?title) :done (boolean _) ... _}})}
         :assert #{(:memory claim/many {:the :demo.grocery/flagged :of ?item :is ?title})}})"#;
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (3, 0, 3), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(
            r#"(assert (item:1 :grocery/entry* {:title "milk" :done true}))
               (assert (item:2 :grocery/entry* {:title "eggs" :done "yes"}))
               (assert (item:3 :grocery/entry* {:title "tea" :done false :note "loose"}))"#,
        )
        .await?;
    let sorted = |mut found: Vec<String>| {
        found.sort();
        found
    };
    assert_eq!(
        sorted(rows(&mut notebook, "(select (?i :grocery/seen* ?t))").await?),
        [
            r#"(item:1 :grocery/seen* "milk")"#,
            r#"(item:3 :grocery/seen* "tea")"#
        ],
        "typed: not eggs, whose done is no boolean"
    );
    assert_eq!(
        sorted(rows(&mut notebook, "(select (?i :grocery/open* ?t))").await?),
        [
            r#"(item:1 :grocery/open* "milk")"#,
            r#"(item:2 :grocery/open* "eggs")"#,
            r#"(item:3 :grocery/open* "tea")"#
        ]
    );
    assert_eq!(
        sorted(rows(&mut notebook, "(select (?i :grocery/flagged* ?t))").await?),
        [
            r#"(item:1 :grocery/flagged* "milk")"#,
            r#"(item:3 :grocery/flagged* "tea")"#
        ],
        "a blank typed boolean: not eggs"
    );
    Ok(())
}

/// A record in a fact pattern is open by default: with no `...` it takes
/// a stored record holding members it does not name. A record `==`
/// compares with is closed: it takes only a record holding exactly the
/// members it names.
#[dialog_common::test]
async fn it_reads_a_fact_record_open_and_compares_an_equal_record_closed() -> Result<()> {
    let text = r#"(claim (:grocery/entry* any) {:the :demo.grocery/entry :cardinality :many})
(claim (:grocery/seen* text) {:the :demo.grocery/seen :cardinality :many})
(claim (:grocery/exact* text) {:the :demo.grocery/exact :cardinality :many})
(induce {:when   #{(_ claim/many {:the :demo.grocery/entry :of ?item :is {:title ?title}})}
         :assert #{(:memory claim/many {:the :demo.grocery/seen :of ?item :is ?title})}})
(induce {:when   #{(_ claim/many {:the :demo.grocery/entry :of ?item :is ?entry})
                   (?entry = {:title ?title})}
         :assert #{(:memory claim/many {:the :demo.grocery/exact :of ?item :is ?title})}})"#;
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (2, 0, 2), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(
            r#"(assert (item:1 :grocery/entry* {:title "milk"}))
               (assert (item:2 :grocery/entry* {:title "tea" :note "loose"}))"#,
        )
        .await?;
    let sorted = |mut found: Vec<String>| {
        found.sort();
        found
    };
    assert_eq!(
        sorted(rows(&mut notebook, "(select (?i :grocery/seen* ?t))").await?),
        [
            r#"(item:1 :grocery/seen* "milk")"#,
            r#"(item:2 :grocery/seen* "tea")"#
        ],
        "open: tea, whose record also holds :note"
    );
    assert_eq!(
        sorted(rows(&mut notebook, "(select (?i :grocery/exact* ?t))").await?),
        [r#"(item:1 :grocery/exact* "milk")"#],
        "closed: not tea, whose record also holds :note"
    );
    Ok(())
}

/// A rule reads a keyed collection's entries, each by its key.
#[dialog_common::test]
async fn it_reads_a_collections_entries_by_key_in_a_rule() -> Result<()> {
    let text = "(claim (:list/item {text entity}) {:the :app.list.item :cardinality :one})
                (claim (:todo/listed* text) {:the :app.todo/listed :cardinality :many})
                (induce {:when   #{(?list :list/item {?position ?todo})}
                         :assert #{(?todo :todo/listed* ?position)}})";
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (1, 0, 1), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(r#"(assert (list:1 :list/item {"a" todo:1})) (assert (list:1 :list/item {"b" todo:2}))"#)
        .await?;
    let mut listed = rows(&mut notebook, "(select (?t :todo/listed* ?p))").await?;
    listed.sort();
    assert_eq!(
        listed,
        [
            r#"(todo:1 :todo/listed* "a")"#,
            r#"(todo:2 :todo/listed* "b")"#
        ]
    );
    Ok(())
}
