//! Claims about what the notation cannot do yet, each settled by the
//! smallest case that shows it: a passing test where the claim no longer
//! holds, an ignored one, naming the gap, where it does.
//!
//! - A keyed collection a rule derives, read by another rule's body (the
//!   reason `tests/fixtures/layered-todo.clj` stores `:sidebar/at`).
//! - `unless` over a read of a concept's record.
//! - Two plain definitions of one unstarred concept
//!   (`design/notation-integration.md`, A1).

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The rows `select` answers, sorted.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (mut rows, said) = notebook.submit(select).await?;
    anyhow::ensure!(said.is_empty(), "{select}: {said:?}");
    rows.sort();
    Ok(rows)
}

/// A document submitted, nothing said of it.
async fn submit(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, said) = notebook.submit(text).await?;
    anyhow::ensure!(said.is_empty(), "{text}: {said:?}");
    Ok(())
}

/// Items by title, a rule deriving a keyed collection of them keyed by
/// title, and a rule reading an entry of that collection in its body.
const DERIVED_KEYED: &str = r#"
    (claim (:item/title text :in :memory) :app.item/title)
    (claim (:list/at {text entity}) {:the :app.list/at :cardinality :one})
    (deduce (list:1 :list/at {?title ?item}) (?item :item/title ?title))
    (concept (?item :item/listed {:key ?key})
      (list:1 :list/at {?key ?item}))"#;

/// A keyed collection a rule derives is read by a select, and by another
/// rule's body: each item is listed under its title.
#[dialog_common::test]
#[ignore = "known gap: a keyed collection a rule derives reads back empty in another rule's \
            body: the select answers both entries, `(select (?item :item/listed {:key ?key}))` \
            answers `[]`"]
async fn it_reads_a_derived_keyed_collection_in_another_rules_body() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submit(&mut notebook, DERIVED_KEYED).await?;
    submit(
        &mut notebook,
        r#"(assert (item:a :item/title "Apples")) (assert (item:b :item/title "Bread"))"#,
    )
    .await?;
    assert_eq!(
        rows(&mut notebook, "(select (list:1 :list/at {?key ?item}))").await?,
        [
            "(app.list.at list:1 Apples: item:a)",
            "(app.list.at list:1 Bread: item:b)"
        ],
        "the select reads what the rule derives"
    );
    assert_eq!(
        rows(&mut notebook, "(select (?item :item/listed {:key ?key}))").await?,
        [
            r#"(concept.item item:a listed: {:key "Apples"})"#,
            r#"(concept.item item:b listed: {:key "Bread"})"#
        ],
        "another rule's body reads what the rule derives"
    );
    Ok(())
}

/// Items, which may be flagged; a concept of each item's flag as a
/// record; and a concept of the items whose record says no flag, by
/// `unless` over a read of that record.
const UNLESS_RECORD: &str = r#"
    (claim (:item/title text :in :memory) :app.item/title)
    (claim (:item/flag boolean :in :memory) :app.item/flag)
    (concept (?item :item/flagged {:on ?on})
      (?item :item/flag ?on))
    (concept (?item :item/plain {:title ?title})
      (?item :item/title ?title)
      (unless (?item :item/flagged {:on true})))"#;

/// `unless` over a read of a concept's record, a field of it constant:
/// an item whose record says it is flagged is left out, one whose record
/// says it is not, or that has none, is kept.
#[dialog_common::test]
#[ignore = "known gap: `unless` over a concept's record is refused: \"Dialog-DB refuses the \
            rule: Type inference failed: … concept.item/flagged … is negated: a read or a \
            formula holding a pattern, or a read by key, is more than one premise, and a \
            negation is of one\""]
async fn it_reads_unless_over_a_concepts_record() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submit(&mut notebook, UNLESS_RECORD).await?;
    submit(
        &mut notebook,
        r#"(assert (item:a :item/title "Apples" :item/flag true))
           (assert (item:b :item/title "Bread" :item/flag false))
           (assert (item:c :item/title "Cheese"))"#,
    )
    .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?item :item/plain {:title ?title}))"
        )
        .await?,
        [
            r#"(concept.item item:b plain: {:title "Bread"})"#,
            r#"(concept.item item:c plain: {:title "Cheese"})"#
        ]
    );
    Ok(())
}

/// `unless` over a read of a concept's record whose field is a variable
/// no other premise binds, `(unless (?x :some/concept {:field ?v}))`:
/// an item that has the record at all is left out.
#[dialog_common::test]
#[ignore = "known gap: `unless` over a concept's record is refused, as with a constant field: \
            \"… is negated: a read or a formula holding a pattern, or a read by key, is more \
            than one premise, and a negation is of one\""]
async fn it_reads_unless_over_a_concepts_record_with_a_free_field() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submit(
        &mut notebook,
        &UNLESS_RECORD.replace("{:on true}", "{:on ?any}"),
    )
    .await?;
    submit(
        &mut notebook,
        r#"(assert (item:a :item/title "Apples" :item/flag true))
           (assert (item:b :item/title "Bread" :item/flag false))
           (assert (item:c :item/title "Cheese"))"#,
    )
    .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?item :item/plain {:title ?title}))"
        )
        .await?,
        [r#"(concept.item item:c plain: {:title "Cheese"})"#]
    );
    Ok(())
}

/// Two plain definitions of one unstarred concept, as A1 writes them.
const IMPORTED: &str = r#"
    (concept (?d :doc/card {:title ?t}) (?d :doc/imported-title ?t))"#;
const EDITED: &str = r#"
    (concept (?d :doc/card {:title ?t}) (?d :doc/edited-title ?t))"#;
const TITLES: &str = r#"
    (claim (:doc/imported-title text :in :memory) :app.doc/imported-title)
    (claim (:doc/edited-title text :in :memory) :app.doc/edited-title)"#;

/// The card a select answers.
const CARD: &str = "(select (?d :doc/card {:title ?t}))";

/// A card's row.
fn card(title: &str) -> String {
    format!(r#"(concept.doc doc:a card: {{:title "{title}"}})"#)
}

/// A1: imported yields an older A, edited a newer B: one card is read,
/// B, whichever definition was installed first; with B's support
/// retracted, A.
#[dialog_common::test]
#[ignore = "known gap: A1 is not applied: an unstarred concept with two plain definitions \
            answers a card from each, `{:title \"A\"}` and `{:title \"B\"}`, where A1 elects \
            the newer, B"]
async fn it_elects_one_card_across_two_plain_definitions() -> Result<()> {
    for (first, second) in [(IMPORTED, EDITED), (EDITED, IMPORTED)] {
        let mut notebook = Notebook::open().await?;
        submit(&mut notebook, TITLES).await?;
        submit(&mut notebook, first).await?;
        submit(&mut notebook, second).await?;
        submit(&mut notebook, r#"(assert (doc:a :doc/imported-title "A"))"#).await?;
        submit(&mut notebook, r#"(assert (doc:a :doc/edited-title "B"))"#).await?;
        assert_eq!(rows(&mut notebook, CARD).await?, [card("B")]);
        submit(&mut notebook, r#"(retract (doc:a :doc/edited-title "B"))"#).await?;
        assert_eq!(rows(&mut notebook, CARD).await?, [card("A")]);
    }
    Ok(())
}
