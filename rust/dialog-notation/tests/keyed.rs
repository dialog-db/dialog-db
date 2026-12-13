//! A collection's key is an ordinary head field (the maintainer,
//! 2026-12-01: "OK I love it lets do it and call it a decision";
//! `design/macros/design-row-identity.md`). The variable in a line's
//! attribute name, `xyz.nb/?k`, is what makes the head field holding it
//! the key. A concept's keyed lines share one key; a line with no key is
//! one value of the entity, beside each of its rows; an assert binds the
//! key; the entry form `block: {?k ?b}` is gone from a concept's head.
//!
//! A key is a name: text, `"N1"` or `"tui"`. A label is an entity
//! value everywhere in the notation, `display: :tui` included, so a
//! label where a key goes is refused naming the field, never read as
//! a name.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The report of a document.
async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// What a document is refused with.
async fn refused(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(answered) => panic!("{text} is answered: {answered:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(error) => panic!("{text} fails with no notation error: {error:#}"),
        },
    }
}

/// A notebook's blocks, keyed by position.
const BLOCKS: &str = r#"
    (concept (nb/blocks ?n key: ?k block: ?b)
      (xyz.nb/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))
"#;

async fn blocks() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(BLOCKS).await?;
    notebook
        .submit(
            r#"(assert (nb/blocks nb:1 key: "N1" block: block:a))
               (assert (nb/blocks nb:1 key: "N2" block: block:b))"#,
        )
        .await?;
    Ok(notebook)
}

/// The key is a field: written with it, read back with it, by a key
/// variable and by a key constant.
#[dialog_common::test]
async fn it_writes_and_reads_a_collection_by_its_key_field() -> Result<()> {
    let mut notebook = blocks().await?;
    assert_eq!(
        report(&mut notebook, "(select (nb/blocks nb:1 key: ?k block: ?b))").await?,
        vec!["(xyz.nb nb:1 N1: block:a)", "(xyz.nb nb:1 N2: block:b)"]
    );
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (nb/blocks nb:1 key: "N2" block: ?b))"#
        )
        .await?,
        vec!["(xyz.nb nb:1 N2: block:b)"]
    );
    Ok(())
}

/// A retract takes back the entry at its key, and only that one.
#[dialog_common::test]
async fn it_retracts_the_entry_at_its_key() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook
        .submit(r#"(retract (nb/blocks nb:1 key: "N1" block: block:a))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (nb/blocks nb:1 key: ?k block: ?b))").await?,
        vec!["(xyz.nb nb:1 N2: block:b)"]
    );
    Ok(())
}

/// An assert that does not bind the key is refused, naming the key's
/// field, and writes nothing.
#[dialog_common::test]
async fn it_refuses_an_assert_without_the_key() -> Result<()> {
    let mut notebook = blocks().await?;
    let error = refused(&mut notebook, "(assert (nb/blocks nb:1 block: block:c))").await;
    assert!(
        matches!(&error, Error::Unkeyed(_, label) if label == "key"),
        "{error:?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (nb/blocks nb:1 key: ?k block: ?b))")
            .await?
            .len(),
        2,
        "nothing was written"
    );
    Ok(())
}

/// A label is an entity value, not a name: where a key goes it is
/// refused naming the field, in a write and in a read. Text is the key.
#[dialog_common::test]
async fn it_refuses_a_keyword_where_a_key_goes() -> Result<()> {
    let mut notebook = blocks().await?;
    let written = refused(
        &mut notebook,
        "(assert (nb/blocks nb:1 key: :N3 block: block:c))",
    )
    .await;
    assert!(
        matches!(&written, Error::Refused(why) if why.contains("key:") && why.contains("text")),
        "{written:?}"
    );
    let read = refused(
        &mut notebook,
        "(select (nb/blocks nb:1 key: :N1 block: ?b))",
    )
    .await;
    assert!(
        matches!(&read, Error::Refused(why) if why.contains("key:") && why.contains("text")),
        "{read:?}"
    );
    Ok(())
}

/// The entry form is gone from a concept's head: declaring it is
/// refused, saying the key's field.
#[dialog_common::test]
async fn it_refuses_the_entry_form_in_a_concepts_head() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let error = refused(
        &mut notebook,
        "(concept (nb/old ?n block: {?k ?b})
           (xyz.nb/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))",
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("key: ?k")),
        "{error:?}"
    );
    Ok(())
}

/// Two keyed lines of one concept share its key: a row is one (entity,
/// key), and its two fields are read at that key, never crossed: the
/// key given reads that key's markup and title alone.
#[dialog_common::test]
async fn it_joins_keyed_lines_that_share_a_key_without_crossing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (panel ?i variant: ?d markup: ?m title: ?t)
                 (xyz.panel.markup/?d of: ?i is: ?m as: :text cardinality: :one by: :name)
                 (xyz.panel.title/?d of: ?i is: ?t as: :text cardinality: :one by: :name))
               (assert (panel p:1 variant: "tui" markup: "[T]" title: "Terminal"))
               (assert (panel p:1 variant: "gui" markup: "<G>" title: "Browser"))"#,
        )
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (panel p:1 variant: "tui" markup: ?m title: ?t))"#
        )
        .await?,
        vec![
            r#"(xyz.panel.markup p:1 tui: "[T]")"#,
            r#"(xyz.panel.title p:1 tui: "Terminal")"#,
        ]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (panel p:1 variant: ?d markup: ?m title: ?t))"
        )
        .await?,
        vec![
            r#"(xyz.panel.markup p:1 gui: "<G>")"#,
            r#"(xyz.panel.markup p:1 tui: "[T]")"#,
            r#"(xyz.panel.title p:1 gui: "Browser")"#,
            r#"(xyz.panel.title p:1 tui: "Terminal")"#,
        ]
    );
    Ok(())
}

/// A line with no key is one value of the entity, beside each of its
/// rows.
#[dialog_common::test]
async fn it_repeats_an_unkeyed_line_beside_each_keyed_row() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (owned ?i variant: ?d markup: ?m owner: ?o)
                 (xyz.owned.markup/?d of: ?i is: ?m as: :text cardinality: :one by: :name)
                 (xyz.owned/owner of: ?i is: ?o as: :text cardinality: :one))
               (assert (owned o:1 variant: "tui" markup: "[T]" owner: "Ann"))
               (assert (owned o:1 variant: "gui" markup: "<G>" owner: "Ann"))"#,
        )
        .await?;
    for variant in ["gui", "tui"] {
        let markup = if variant == "gui" { "<G>" } else { "[T]" };
        assert_eq!(
            report(
                &mut notebook,
                &format!(r#"(select (owned o:1 variant: "{variant}" markup: ?m owner: ?o))"#)
            )
            .await?,
            vec![
                r#"(xyz.owned o:1 owner: "Ann")"#.to_string(),
                format!(r#"(xyz.owned.markup o:1 {variant}: "{markup}")"#),
            ]
        );
    }
    Ok(())
}

/// Two keyed lines under two different keys are refused, with the
/// present reason: they would give a row for every pair of entries.
#[dialog_common::test]
async fn it_refuses_two_different_keys_in_one_concept() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let error = refused(
        &mut notebook,
        "(concept (two ?e name: ?n source: ?s at: ?p block: ?b)
           (xyz.two.source/?n of: ?e is: ?s as: :text cardinality: :one by: :name)
           (xyz.two.block/?p of: ?e is: ?b as: :entity cardinality: :one by: :position))",
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("every pair")),
        "{error:?}"
    );
    Ok(())
}

/// A thing's name and note, and a display concept whose variant is its
/// key.
const DISPLAY: &str = r#"
    (concept (thing ?x name: ?n)
      (xyz.thing/name of: ?x is: ?n as: :text cardinality: :one))
    (concept (thing/noted ?x note: ?n)
      (xyz.thing/note of: ?x is: ?n as: :text cardinality: :one))
    (concept (display ?i variant: ?d markup: ?m)
      (xyz.display/?d of: ?i is: ?m as: :text cardinality: :one by: :name))
    (assert (thing thing:a name: "A"))
    (assert (thing/noted thing:a note: "note A"))
    (rule (display ?i variant: "tui" markup: ?m) (thing ?i name: ?m))
    (rule (display ?i variant: "gui" markup: ?m) (thing/noted ?i note: ?m))
"#;

/// Two rules for one entity, told apart by the key: a key constant reads
/// one rule's entry, a key variable both, never crossed. Waits on the
/// engine's election per key (`fix/derived-dictionary-election`): under
/// cardinality one a derived entry is elected per entity today, so one
/// of the two is lost.
#[dialog_common::test]
async fn it_tells_two_rules_for_one_entity_apart_by_their_key() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DISPLAY).await?;
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (display thing:a variant: "tui" markup: ?m))"#
        )
        .await?,
        vec![r#"(xyz.display thing:a tui: "A")"#]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (display thing:a variant: ?d markup: ?m))"
        )
        .await?,
        vec![
            r#"(xyz.display thing:a gui: "note A")"#,
            r#"(xyz.display thing:a tui: "A")"#,
        ]
    );
    Ok(())
}

/// A concept reading the blocks, through a claim of their positions,
/// threads the key: a read giving `:key` reads the block at that key,
/// one leaving it free every block with its key.
const CARDS: &str = r#"
    (claim (:nb/block* {position entity}) :xyz.nb)
    (concept (?n :nb/card* {:key ?k :block ?b})
      (?n :nb/block* {?k ?b}))
"#;

/// A concept threads the key: the asker's `:key`, given, is the key the
/// read it makes reads at.
#[dialog_common::test]
async fn it_threads_a_key_through_a_concept() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook.submit(CARDS).await?;
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (nb:1 :nb/card* {:key "N1" :block ?b}))"#
        )
        .await?,
        vec![r#"(concept.nb nb:1 card: {:block block:a :key "N1"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (nb:1 :nb/card* ?c))").await?,
        vec![
            r#"(concept.nb nb:1 card: {:block block:a :key "N1"})"#,
            r#"(concept.nb nb:1 card: {:block block:b :key "N2"})"#,
        ]
    );
    Ok(())
}

/// A label given for a key by an ask is refused as a label written
/// there is: `:N1` is an entity value, and a key is a name.
#[dialog_common::test]
async fn it_refuses_a_keyword_an_ask_gives_for_a_key() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook.submit(CARDS).await?;
    let error = refused(
        &mut notebook,
        "(select (nb:1 :nb/card* {:key :N1 :block ?b}))",
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains(":key :N1") && why.contains("no text")),
        "{error:?}"
    );
    Ok(())
}

/// The entries `{?k ?b}` spread in the order of their keys, each a
/// record of its key and its block, as the notebook's outline reads its
/// blocks; a notebook with none spreads nothing.
#[dialog_common::test]
async fn it_spreads_entries_in_the_order_of_their_keys() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook
        .submit(
            r#"(claim (:nb/title text) :xyz.nb/title)
               (claim (:nb/block* {position entity}) :xyz.nb)
               (assert (nb:1 :nb/title "Field notes"))
               (assert (nb:2 :nb/title "Untitled"))
               (concept (?n :nb/outline {:title ?t :blocks [... {?k {:key ?k :block ?b}}]})
                 (?n :nb/title ?t)
                 (?n :nb/block* {?k ?b}))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?n :nb/outline ?o))").await?,
        vec![
            r#"(concept.nb nb:1 outline: {:title "Field notes" :blocks [{:key "N1" :block block:a} {:key "N2" :block block:b}]})"#,
            r#"(concept.nb nb:2 outline: {:title "Untitled" :blocks []})"#,
        ]
    );
    Ok(())
}

/// Items listed by an integer index, and the dictionary their index is
/// meant to key: a rule taking that index for a key concludes from a
/// value whose type is known when the rule is defined.
const INDEXED: &str = r#"
    (concept (list/indexed ?l at: ?at item: ?i)
      (xyz.list.index/at of: ?l is: ?at as: :integer cardinality: :one)
      (xyz.list.index/item of: ?l is: ?i as: :entity cardinality: :one))
    (concept (list/item ?l key: ?k item: ?i)
      (xyz.list.item/?k of: ?l is: ?i as: :entity cardinality: :one by: :name))
    (assert (list/indexed list:x at: 7 item: item:a))
"#;

/// An integer where a key goes is refused in an assert, and in a rule
/// that concludes one, deduced or asserted on commit: the key's type is
/// known from the line the rule reads, so it is refused when the rule is
/// defined, naming the key's field, and nothing is installed.
#[dialog_common::test]
async fn it_refuses_a_rule_concluding_an_integer_key() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(INDEXED).await?;
    let written = refused(
        &mut notebook,
        "(assert (list/item list:x key: 7 item: item:a))",
    )
    .await;
    assert!(
        matches!(&written, Error::Refused(why) if why.contains("key:")),
        "{written:?}"
    );
    for rule in [
        "(rule (list/item ?l key: ?at item: ?i) (list/indexed ?l at: ?at item: ?i))",
        "(rule (assert (list/item ?l key: ?at item: ?i)) (list/indexed ?l at: ?at item: ?i))",
    ] {
        let error = refused(&mut notebook, rule).await;
        assert!(
            matches!(&error, Error::Refused(why)
                if why.contains("key:") && why.contains("?at") && why.contains("integer")),
            "{rule}: {error:?}"
        );
    }
    assert_eq!(
        report(
            &mut notebook,
            "(select (list/item list:x key: ?k item: ?i))"
        )
        .await?,
        Vec::<String>::new(),
        "no rule was installed and nothing was written"
    );
    Ok(())
}
