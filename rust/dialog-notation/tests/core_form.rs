//! The core form, `(do {:effect #{…} :when #{…} …})`, and the forms over
//! it, `assert*`, `retract*`, `derive` and `derive*`, defined by rules
//! about syntax alone over the primitive `rule` (`fixtures/core-form.clj`),
//! and the same in the other shape, a key for each kind of effect,
//! `(do {:assert #{…} :retract #{…} :deduce #{…} :when #{…}})`
//! (`fixtures/core-form-keys.clj`).
//!
//! The word for a deduction here is `derive`: `deduce` and `induce` are
//! the notation's own core forms (decided 2026-12-06), and a document
//! may not define a word of either name.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

// Finding (FIXTURES): the two fixtures stay in the older spelling. In the
// agreed one a `do` of one kind of effect is one rule about syntax onto
// `induce` or `deduce`, and runs; a `do` whose effects are of two kinds,
// a deduction beside an assertion, stands for two forms, and a rule about
// syntax concluding two, `:assert #{(syntax ?f) (syntax ?g)}`, is refused:
// "… is a rule about syntax, and concludes one `(syntax template)`".

/// The core form with its effects in one set.
const EFFECTS: &str = include_str!("fixtures/core-form.clj");

/// The core form with a key for each kind of effect.
const KEYS: &str = include_str!("fixtures/core-form-keys.clj");

/// Items, their tags, and the commands that add one and retag one.
const ITEMS: &str = r#"
(concept (item ?i name: ?n)
  (xyz.item/name of: ?i is: ?n as: :text cardinality: :one))
(concept (item/tag ?i tag: ?g)
  (xyz.item/tag of: ?i is: ?g as: :text cardinality: :many))
(concept (item/add name: ?n)
  (xyz.item.add/name of: ?c is: ?n as: :text in: :channel cardinality: :one))
(concept (item/retag item: ?i from: ?a to: ?b)
  (xyz.item.retag/item of: ?c is: ?i as: :entity in: :channel cardinality: :one)
  (xyz.item.retag/from of: ?c is: ?a as: :text in: :channel cardinality: :one)
  (xyz.item.retag/to of: ?c is: ?b as: :text in: :channel cardinality: :one))
"#;

/// The rules of the example, written with the forms over `do`: adding
/// an item names it and tags it new, two keyword pairs after its
/// effects; an item tagged new is fresh; every item is named and known;
/// and retagging one asserts the new tag and retracts the old, written
/// as the core form itself, in the shape `shape` gives.
fn rules(retag: &str) -> String {
    format!(
        r#"
(assert* #{{(item ?i name: ?n) (item/tag ?i tag: "new")}} :name :add :doc "an item, tagged new"
  (item/add name: ?n)
  (id ?i name: ?n))
(derive (item/fresh ?i name: ?n)
  (item ?i name: ?n)
  (item/tag ?i tag: "new"))
(derive* #{{(item/named ?i name: ?n) (item/known ?i name: ?n)}}
  (item ?i name: ?n))
{retag}
"#
    )
}

/// Retagging, in the shape of `fixtures/core-form.clj`.
const RETAG_EFFECTS: &str = r#"(do {:effect #{(assert (item/tag ?i tag: ?b)) (retract (item/tag ?i tag: ?a))}
     :when #{(item/retag item: ?i from: ?a to: ?b)}})"#;

/// Retagging, in the shape of `fixtures/core-form-keys.clj`.
const RETAG_KEYS: &str = r#"(do {:assert #{(item/tag ?i tag: ?b)} :retract #{(item/tag ?i tag: ?a)}
     :when #{(item/retag item: ?i from: ?a to: ?b)}})"#;

/// The primitive rules `text` expands to, as text, after `ITEMS`.
fn expanded(shape: &str, text: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{ITEMS}\n{shape}\n{text}"));
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(checked
        .analyzed()
        .iter()
        .map(ToString::to_string)
        .filter(|rule| rule.contains("xyz.item") && !rule.starts_with("(rule (syntax"))
        .collect())
}

/// How many rules about syntax a fixture holds.
fn definitions(fixture: &str) -> usize {
    fixture.matches("(rule (syntax").count()
}

// legacy-only: goes with the older pipeline
/// Each effect of a `do` is a rule of its own over the same premises,
/// whichever shape it is written in, and each form over it is the `do`
/// it stands for: `assert*` a rule for each fact, the keyword pairs
/// after its effects left out of the rules, `derive` a derived rule,
/// `derive*` one for each fact, and a `do` that asserts one fact and
/// retracts another two rules.
#[dialog_common::test]
fn it_expands_the_core_form_and_the_forms_over_it_to_a_rule_for_each_effect() -> Result<()> {
    for (shape, retag) in [(EFFECTS, RETAG_EFFECTS), (KEYS, RETAG_KEYS)] {
        let rules = expanded(shape, &rules(retag))?;
        let heads: Vec<&str> = rules
            .iter()
            .filter_map(|rule| rule.strip_prefix("(rule "))
            .map(|rule| rule.split(" (").next().unwrap_or_default())
            .collect();
        assert_eq!(rules.len(), 7, "{rules:#?}");
        assert_eq!(
            rules
                .iter()
                .filter(|rule| rule.starts_with("(rule (assert (xyz.item"))
                .count(),
            3,
            "{rules:#?}"
        );
        assert_eq!(
            rules
                .iter()
                .filter(|rule| rule.starts_with("(rule (retract (xyz.item ?i tag:"))
                .count(),
            1,
            "{rules:#?}"
        );
        assert!(
            rules
                .iter()
                .all(|rule| !rule.contains(":add") && !rule.contains("tagged new")),
            "{rules:#?}"
        );
        assert_eq!(heads.len(), 7, "{heads:?}");
    }
    Ok(())
}

// legacy-only: goes with the older pipeline
/// A form over `do` that writes keyword pairs after its effects hands
/// them to the `do` as keys, whatever the keywords: a `do` that keeps
/// them, here as a struct it asserts, is given `:name` and `:doc`.
#[dialog_common::test]
fn it_hands_the_keyword_pairs_after_the_effects_to_the_do_as_keys() -> Result<()> {
    let lets_be = "(rule (syntax (rule (effects #{... ?effect}) ... ?premise))
  (expand (do {:effect #{... ?effect} :when #{... ?premise} ... _})))";
    assert!(EFFECTS.contains(lets_be));
    let keeps = EFFECTS.replace(
        lets_be,
        "(rule (syntax (rule (assert (xyz.item.made x:1 keys: {... ?keys}))))
  (expand (do {:effect ?effect :when ?premise ... ?keys})))",
    );
    let rules = expanded(
        &keeps,
        r#"(assert* #{(item ?i name: ?n)} :name :add :doc "an item" (item/add name: ?n) (id ?i name: ?n))"#,
    )?;
    assert_eq!(
        rules,
        vec![r#"(rule (assert (xyz.item.made x:1 keys: {:doc "an item" :name :add})))"#],
    );
    Ok(())
}

// legacy-only: goes with the older pipeline
/// The two shapes take as many rules about syntax as each other, but
/// one: the shape with a key for each kind of effect needs no rule to
/// make a deduction its fact.
#[dialog_common::test]
fn it_counts_the_rules_each_shape_takes() {
    assert_eq!(definitions(EFFECTS), 10);
    assert_eq!(definitions(KEYS), 9);
}

// legacy-only: goes with the older pipeline
/// The example run on a branch: adding an item names it and tags it new
/// through `assert*`, `derive` and `derive*` derive what they say, and
/// retagging it, a `do` that asserts the new tag and retracts the old,
/// lands both in the one commit the command's document makes.
#[dialog_common::test]
async fn it_runs_the_core_form_on_a_branch() -> Result<()> {
    for (shape, retag) in [(EFFECTS, RETAG_EFFECTS), (KEYS, RETAG_KEYS)] {
        let mut notebook = Notebook::open().await?;
        let (_, said) = notebook
            .submit(&format!("{ITEMS}\n{shape}\n{}", rules(retag)))
            .await?;
        assert!(said.is_empty(), "{said:?}");
        notebook
            .submit(r#"(assert (item/add name: "Milk"))"#)
            .await?;
        let (named, _) = notebook.submit("(select (item ?i name: ?n))").await?;
        assert_eq!(named.len(), 1, "{named:?}");
        assert!(named[0].ends_with(r#"name: "Milk")"#), "{named:?}");
        let entity = named[0]
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_string();
        for (question, answer) in [
            ("(select (item/tag ?i tag: ?g))", r#"tag: "new")"#),
            ("(select (item/fresh ?i name: ?n))", r#"name: "Milk")"#),
            ("(select (item/named ?i name: ?n))", r#"name: "Milk")"#),
            ("(select (item/known ?i name: ?n))", r#"name: "Milk")"#),
        ] {
            let (rows, _) = notebook.submit(question).await?;
            assert_eq!(rows.len(), 1, "{question}: {rows:?}");
            assert!(rows[0].ends_with(answer), "{question}: {rows:?}");
        }

        let edition = |notebook: &Notebook| {
            notebook
                .branch
                .revision()
                .map(|revision| revision.edition.value())
        };
        let before = edition(&notebook);
        notebook
            .submit(&format!(
                r#"(assert (item/retag item: {entity} from: "new" to: "old"))"#
            ))
            .await?;
        let after = edition(&notebook);
        let (tags, _) = notebook.submit("(select (item/tag ?i tag: ?g))").await?;
        assert_eq!(tags.len(), 1, "{tags:?}");
        assert!(tags[0].ends_with(r#"tag: "old")"#), "{tags:?}");
        assert_eq!(
            after,
            before.map(|edition| edition + 1),
            "the assertion and the retraction are one commit"
        );
        let (fresh, _) = notebook.submit("(select (item/fresh ?i name: ?n))").await?;
        assert!(fresh.is_empty(), "{fresh:?}");
    }
    Ok(())
}
