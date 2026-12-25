//! The core form, `(app/do {:effect #{…} :when #{…} …})`, and the forms over
//! it, `app/assert-each`, `app/retract-each`, `app/derive` and
//! `app/derive-each`, defined
//! by rules about syntax alone over the notation's core forms, `induce`
//! and `deduce` (`fixtures/core-form.clj`), and the same in the other
//! shape, a key for each kind of effect, `(app/do {:assert #{…} :retract #{…}
//! :deduce #{…} :when #{…}})` (`fixtures/core-form-keys.clj`).
//!
//! The words are a document's own: `deduce`, `induce` and `deduce*` are
//! the notation's, so a document's word for a deduction here is
//! `app/derive`, and for several facts `app/…-each`: a document's macro
//! word carries a namespace, a word without one being the dialog core's.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::Analyzer;
use dialog_notation::compiler::check;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The core form with its effects in one set.
const EFFECTS: &str = include_str!("fixtures/core-form.clj");

/// The core form with a key for each kind of effect.
const KEYS: &str = include_str!("fixtures/core-form-keys.clj");

/// The rules of either shape for a `do` that only deduces or only writes, as a
/// branch reads them. There every rule that takes a form has its say, where the
/// expander the fixtures were written for lets the more specific one alone take
/// it, and does not read these.
const ALONE: &str = "(deduce {:when   #{(?f :syntax/form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?deduce collection/member _)
                   (unless (?assert collection/member _))
                   (unless (?retract collection/member _))}
         :assert #{(?f :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{... ?deduce}}))}
         :name   :do/deduce})

; Writing alone. One that asserts and retracts is taken by both, which say
; one `induce` of it.
(deduce {:when   #{(?f :syntax/form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?assert collection/member _)
                   (unless (?deduce collection/member _))}
         :assert #{(?f :syntax/expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))}
         :name   :do/write})
(deduce {:when   #{(?f :syntax/form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :deduce (option #{... ?deduce}) :when (option #{... ?premise}) ... _}))
                   (?retract collection/member _)
                   (unless (?deduce collection/member _))}
         :assert #{(?f :syntax/expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))}
         :name   :do/write-retracting})";

/// `shape` with [`ALONE`] in the place of its rules of the kind.
fn on_a_branch(shape: &str) -> Result<String> {
    let (before, after) = shape
        .split_once("; Deducing alone.")
        .context("the rules of one kind")?;
    let (_, after) = after
        .split_once("; A form over `do` writes")
        .context("the forms over it")?;
    Ok(format!(
        "{before}\n{ALONE}\n\n; A form over `do` writes{after}"
    ))
}

/// Items, their tags, what is derived of them, and the commands that add
/// one and retag one.
const ITEMS: &str = r#"
(claim (:item/name text) :xyz.item/name)
(claim (:item/tag* text) :xyz.item/tag)
(claim (:item/fresh text) :xyz.item/fresh)
(claim (:item/named text) :xyz.item/named)
(claim (:item/known text) :xyz.item/known)
(claim (:item/add {:name text}) :xyz.item/add)
(claim (:item/retag {:item entity :from text :to text}) :xyz.item/retag)
"#;

/// The rules of the example, written with the forms over `do`: adding
/// an item names it and tags it new, two keyword pairs after its
/// effects; an item tagged new is fresh; every item is named and known;
/// and retagging one asserts the new tag and retracts the old, written
/// as the core form itself, in the shape `shape` gives.
fn rules(retag: &str) -> String {
    format!(
        r#"
(app/assert-each #{{(?i :item/name ?n) (?i :item/tag* "new")}} :name :add :doc "an item, tagged new"
  (_ :item/add! {{:name ?n}})
  ({{:name ?n}} entity/from ?i))
(app/derive (?i :item/fresh ?n)
  (?i :item/name ?n)
  (?i :item/tag* "new"))
(app/derive-each #{{(?i :item/named ?n) (?i :item/known ?n)}}
  (?i :item/name ?n))
{retag}
"#
    )
}

/// Retagging, in the shape of `fixtures/core-form.clj`.
const RETAG_EFFECTS: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// Retagging, in the shape of `fixtures/core-form-keys.clj`.
const RETAG_KEYS: &str = r#"(app/do {:assert #{(?i :item/tag* ?b)} :retract #{(?i :item/tag* ?a)}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// The primitive core forms `text` comes to, as text, after `ITEMS`:
/// each `induce` and `deduce` of the items, every fact written
/// `(layer claim/one {:the … :of … :is …})`.
fn expanded(shape: &str, text: &str) -> Result<Vec<String>> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{ITEMS}\n{shape}\n{text}"));
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(checked
        .analyzed()
        .iter()
        .map(ToString::to_string)
        .filter(|form| form.contains(":xyz.item"))
        .collect())
}

/// How many rules about syntax a fixture holds.
fn definitions(fixture: &str) -> usize {
    fixture.matches(":syntax/form ").count()
}

/// How many times `part` stands in `forms`.
fn counted(forms: &[String], part: &str) -> usize {
    forms.iter().map(|form| form.matches(part).count()).sum()
}

/// What a `do` asserts and retracts is one `induce`, and what it deduces
/// one `deduce`, over the same premises, whichever shape it is written
/// in, and each form over it is the `do` it stands for: `assert-each` an
/// `induce` of every fact, the keyword pairs after its effects left out,
/// `derive` a `deduce`, `derive-each` one `deduce` of every fact, and a
/// `do` that asserts one fact and retracts another one `induce` of both.
#[dialog_common::test]
fn it_expands_the_core_form_and_the_forms_over_it_to_a_core_form_for_each_kind() -> Result<()> {
    for (shape, retag) in [(EFFECTS, RETAG_EFFECTS), (KEYS, RETAG_KEYS)] {
        let forms = expanded(shape, &rules(retag))?;
        let kinds: Vec<&str> = forms
            .iter()
            .map(|form| form.split([' ', '{']).next().unwrap_or_default())
            .collect();
        assert_eq!(
            kinds,
            ["(induce", "(deduce", "(deduce", "(induce"],
            "{forms:#?}"
        );
        // `assert-each`: one `induce` writing both facts when an item
        // is added.
        assert_eq!(counted(&forms[..1], "(:memory claim/"), 2, "{forms:#?}");
        assert!(
            forms[0].contains("{:the :xyz.item/name :of ?i :is ?n}")
                && forms[0].contains(r#"{:the :xyz.item/tag :of ?i :is "new"}"#),
            "{forms:#?}"
        );
        // `derive`: one `deduce` of one fact; `derive-each`: one of two.
        assert_eq!(
            counted(&forms[1..2], ":the :xyz.item/fresh"),
            1,
            "{forms:#?}"
        );
        assert_eq!(
            counted(&forms[2..3], ":the :xyz.item/named"),
            1,
            "{forms:#?}"
        );
        assert_eq!(
            counted(&forms[2..3], ":the :xyz.item/known"),
            1,
            "{forms:#?}"
        );
        // The `do` retagging: one `induce`, asserting one tag and
        // retracting the other.
        assert!(
            forms[3].contains(":assert #{(:memory claim/many {:the :xyz.item/tag :of ?i :is ?b})}")
                && forms[3].contains(
                    ":retract #{(:memory claim/many {:the :xyz.item/tag :of ?i :is ?a})}"
                ),
            "{forms:#?}"
        );
        assert!(
            forms
                .iter()
                .all(|form| !form.contains(":add") && !form.contains("tagged new")),
            "{forms:#?}"
        );
    }
    Ok(())
}

/// A mixed do installs both rules. Its deduction follows the premise
/// after the write has landed, and disappears when the premise goes away.
#[dialog_common::test]
async fn it_writes_and_deduces_from_one_do() -> Result<()> {
    for (shape, asserting, retracting) in [
        (
            EFFECTS,
            "(app/do {:effect #{(assert (?i :item/tag* ?n)) (derive (?i :item/named ?n))} :when #{(?i :item/name ?n)}})",
            "(app/do {:effect #{(retract (?i :item/tag* ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/fresh ?n)}})",
        ),
        (
            KEYS,
            "(app/do {:assert #{(?i :item/tag* ?n)} :deduce #{(?i :item/named ?n)} :when #{(?i :item/name ?n)}})",
            "(app/do {:retract #{(?i :item/tag* ?n)} :deduce #{(?i :item/known ?n)} :when #{(?i :item/fresh ?n)}})",
        ),
    ] {
        let shape = on_a_branch(shape)?;
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{ITEMS}\n{shape}\n{asserting}\n{retracting}"))
            .await?;
        notebook
            .submit(r#"(assert (item:1 :item/name "Milk"))"#)
            .await?;
        for relation in ["tag*", "named"] {
            let question = format!(r#"(select (item:1 :item/{relation} "Milk"))"#);
            assert_eq!(notebook.submit(&question).await?.0.len(), 1, "{question}");
        }
        notebook
            .submit(r#"(assert (item:1 :item/fresh "Milk"))"#)
            .await?;
        assert!(
            notebook
                .submit("(select (item:1 :item/tag* ?t))")
                .await?
                .0
                .is_empty()
        );
        assert_eq!(
            notebook
                .submit(r#"(select (item:1 :item/known "Milk"))"#)
                .await?
                .0
                .len(),
            1
        );
        notebook
            .submit(r#"(retract (item:1 :item/fresh "Milk"))"#)
            .await?;
        assert!(
            notebook
                .submit("(select (item:1 :item/known ?v))")
                .await?
                .0
                .is_empty()
        );
    }
    Ok(())
}

/// A form over `do` that writes keyword pairs after its effects hands
/// them to the `do` as keys, whatever the keywords: a `do` that keeps
/// them, here as a record it asserts, is given `:name` and `:doc`.
#[dialog_common::test]
fn it_hands_the_keyword_pairs_after_the_effects_to_the_do_as_keys() -> Result<()> {
    let lets_be =
        "(deduce {:when   #{(?f :syntax/form `(app/do {:assert (option #{... ?assert}) :retract (option #{... ?retract})
                                :when (option #{... ?premise}) ... _}))}
         :assert #{(?f :syntax/expansion* `(induce {:when    #{... ?premise}
                                    :assert  #{... ?assert}
                                    :retract #{... ?retract}}))}
         :name   :do/write})";
    assert!(KEYS.contains(lets_be));
    let keeps = KEYS.replace(
        lets_be,
        "(deduce {:when   #{(?f :syntax/form `(app/do {:assert (option #{... ?assert}) :when (option #{... ?premise}) ... ?keys}))}
         :assert #{(?f :syntax/expansion* `(induce {:assert #{(x:1 :item/made {... ?keys})}}))}
         :name   :do/write})",
    );
    let rules = expanded(
        &format!("(claim (:item/made {{:doc text :name entity}}) :xyz.item/made)\n{keeps}"),
        r#"(app/assert-each #{(?i :item/name ?n)} :name :add :doc "an item" (_ :item/add! {:name ?n}) ({:name ?n} entity/from ?i))"#,
    )?;
    assert_eq!(
        rules,
        vec![
            r#"(induce {:assert #{(:memory claim/one {:the :xyz.item/made :of x:1 :is {:doc "an item" :name :add}})}})"#
        ],
    );
    Ok(())
}

/// The shape with its effects in one set takes the other shape's rules
/// and one more, which parts the effects of its set by their kind.
#[dialog_common::test]
fn it_counts_the_rules_each_shape_takes() {
    assert_eq!(definitions(KEYS), 8);
    assert_eq!(definitions(EFFECTS), 9);
}

/// The example run on a branch: adding an item names it and tags it new
/// through `assert-each`, `derive` and `derive-each` derive what they
/// say, and retagging it, a `do` that asserts the new tag and retracts
/// the old, lands both in the one commit the command's document makes.
#[dialog_common::test]
async fn it_runs_the_core_form_on_a_branch() -> Result<()> {
    for (shape, retag) in [(EFFECTS, RETAG_EFFECTS), (KEYS, RETAG_KEYS)] {
        let shape = on_a_branch(shape)?;
        let mut notebook = Notebook::open().await?;
        let (_, said) = notebook
            .submit(&format!("{ITEMS}\n{shape}\n{}", rules(retag)))
            .await?;
        assert!(said.is_empty(), "{said:?}");
        notebook.submit(r#"(:item/add! {:name "Milk"})"#).await?;
        let (named, _) = notebook.submit("(select (?i :item/name ?n))").await?;
        assert_eq!(named.len(), 1, "{named:?}");
        assert!(named[0].ends_with(r#":item/name "Milk")"#), "{named:?}");
        let entity = named[0]
            .trim_start_matches('(')
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_string();
        for (question, answer) in [
            ("(select (?i :item/tag* ?g))", r#" :item/tag* "new")"#),
            ("(select (?i :item/fresh ?n))", r#" :item/fresh "Milk")"#),
            ("(select (?i :item/named ?n))", r#" :item/named "Milk")"#),
            ("(select (?i :item/known ?n))", r#" :item/known "Milk")"#),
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
                r#"(:item/retag! {{:item {entity} :from "new" :to "old"}})"#
            ))
            .await?;
        let after = edition(&notebook);
        let (tags, _) = notebook.submit("(select (?i :item/tag* ?g))").await?;
        assert_eq!(tags.len(), 1, "{tags:?}");
        assert!(tags[0].ends_with(r#" :item/tag* "old")"#), "{tags:?}");
        assert_eq!(
            after,
            before.map(|edition| edition + 1),
            "the assertion and the retraction are one commit"
        );
        let (fresh, _) = notebook.submit("(select (?i :item/fresh ?n))").await?;
        assert!(fresh.is_empty(), "{fresh:?}");
    }
    Ok(())
}
