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
use dialog_notation::{Analyzer, Step, check};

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
    let mut analyzer = Analyzer::new()?;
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
        (GROCERY_RULES, 2, 1),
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
    let claims = "(claim (entity :grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (claim (entity :grocery/done boolean) {:the :demo.grocery/done :cardinality :many})
                  (command (:grocery/toggle {:item entity}) {:the :demo.grocery/toggle})";
    let toggle = "(induce {:when    #{(_ :grocery/toggle {:item ?item})
                                     (?item :grocery/done ?done)
                                     (?done boolean/not ?flipped)}
                           :retract #{(?item :grocery/done ?done)}
                           :assert  #{(?item :grocery/done ?flipped)}})";
    let (rules, deduce, induce) = installed(&format!("{claims}\n{toggle}"))?;
    assert_eq!((rules.len(), deduce, induce), (1, 0, 1), "{rules:?}");

    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{claims}\n{toggle}")).await?;
    assert!(said.is_empty(), "{said:?}");
    let sources = rows(&mut notebook, "(select (dialog.rule/source of: ?r is: ?v))").await?;
    assert_eq!(sources.len(), 1, "{sources:?}");
    notebook
        .submit(r#"(item:1 :grocery/name "milk") (item:1 :grocery/done false)"#)
        .await?;
    notebook.submit("(:grocery/toggle {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        ["(demo.grocery item:1 done: true)"]
    );
    notebook.submit("(:grocery/toggle {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        ["(demo.grocery item:1 done: false)"]
    );
    Ok(())
}

/// A rule that writes two entities from one match is one rule, and one
/// match writes both.
#[dialog_common::test]
async fn it_stores_a_rule_writing_two_entities_from_one_match_as_one_rule() -> Result<()> {
    let text = r#"(claim (entity :pair/left text) {:the :demo.pair/left :cardinality :many})
                  (claim (entity :pair/right text) {:the :demo.pair/right :cardinality :many})
                  (claim (entity :pair/with entity) {:the :demo.pair/with :cardinality :many})
                  (assert* [(?a :pair/right "seen") (?b :pair/left "seen")]
                    (?a :pair/with ?b))"#;
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (1, 0, 1), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(text).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook.submit("(a:1 :pair/with b:1)").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?x :pair/right ?v))").await?,
        [r#"(demo.pair a:1 right: "seen")"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?x :pair/left ?v))").await?,
        [r#"(demo.pair b:1 left: "seen")"#]
    );
    Ok(())
}

/// A concept is one stored `deduce`, and what it deduces is read the
/// same through the concept's relation in a query and through a plain
/// fact pattern in a rule's premise.
#[dialog_common::test]
async fn it_reads_a_deduced_attribute_alike_through_a_concept_and_a_fact() -> Result<()> {
    let text = r#"(claim (entity :grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (concept (?i :demo.grocery/label ?n) (?i :grocery/name ?n))"#;
    let (rules, deduce, induce) = installed(text)?;
    assert_eq!((rules.len(), deduce, induce), (1, 1, 0), "{rules:?}");
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            r#"{text}
               (claim (entity :grocery/seen text) {{:the :demo.grocery/seen :cardinality :many}})
               (assert (?i :grocery/seen ?n)
                 (_ claim/many {{:the :demo.grocery/label :of ?i :is ?n}}))"#
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(r#"(item:1 :grocery/name "milk") (item:2 :grocery/name "eggs")"#)
        .await?;
    let labels = rows(&mut notebook, "(select (?i :demo.grocery/label ?n))").await?;
    let seen = rows(&mut notebook, "(select (?i :grocery/seen ?n))").await?;
    assert_eq!(labels.len(), 2, "{labels:?}");
    assert_eq!(
        labels
            .iter()
            .map(|row| row.replace("label:", "seen:"))
            .collect::<Vec<_>>(),
        seen
    );
    Ok(())
}

/// The engine rules the grocery list installs: its two concepts and its
/// toggle, as before a form became one rule (each writes one fact).
const GROCERY_RULES: usize = 3;
/// The engine rules the todo list installs: its three `induce`s. A rule
/// a fact it wrote made seven.
const TODO_RULES: usize = 3;
/// The todo list's deductive rules.
const TODO_DEDUCE: usize = 0;
/// The todo list's inductive rules.
const TODO_INDUCE: usize = 3;

/// A read that asks whether its fact was deduced, `:deduced true`, is
/// refused where it is compiled, and nothing of the rule is installed:
/// the fact compiles to a concept read, which does not ask it, and the
/// question is not dropped.
#[dialog_common::test]
fn it_refuses_a_read_asking_deduced_rather_than_dropping_it() -> Result<()> {
    let text = r#"(claim (entity :grocery/name text) {:the :demo.grocery/name :cardinality :one})
                  (claim (entity :grocery/seen text) {:the :demo.grocery/seen :cardinality :many})
                  (induce {:when   #{(_ claim/one {:the :demo.grocery/name :of ?i :is ?n :deduced true})}
                           :assert #{(:memory claim/many {:the :demo.grocery/seen :of ?i :is ?n})}})"#;
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    let refused: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refused.as_slice(), [one] if matches!(&one.refusal, Some(dialog_notation::Error::Unsupported(why)) if why.contains(":deduced"))),
        "{refused:?}"
    );
    assert_eq!(installed(text)?.0.len(), 0);
    Ok(())
}
