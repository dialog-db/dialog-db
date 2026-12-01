//! A collection's key is an ordinary head field (the maintainer,
//! 2026-12-01: "OK I love it lets do it and call it a decision";
//! `design/macros/design-row-identity.md`). The variable in a line's
//! attribute name, `xyz.nb/?k`, is what makes the head field holding it
//! the key. A concept's keyed lines share one key; a line with no key is
//! one value of the entity, beside each of its rows; an assert binds the
//! key; the entry form `block: {?k ?b}` is gone from a concept's head.
//!
//! A key is a name: text, `"N1"` or `"tui"`. A keyword is an entity
//! value everywhere in the notation, `display: :tui` included, so a
//! keyword where a key goes is refused naming the field, never read as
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

/// A notebook's blocks, keyed by position, and a query of each as a
/// record of its key and block.
const BLOCKS: &str = r#"
    (concept (nb/blocks ?n key: ?k block: ?b)
      (xyz.nb/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))
    (query (nb/row ?n is: ?r)
      (nb/blocks ?n key: ?k block: ?b)
      (is ?r {:key ?k :block ?b}))
    (query (nb/at ?n key: ?k is: ?b)
      (nb/blocks ?n key: ?k block: ?b))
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
        report(&mut notebook, "(select (nb/row nb:1 is: ?r))").await?,
        vec![
            r#"(nb/row nb:1 is: {:key "N1" :block block:a})"#,
            r#"(nb/row nb:1 is: {:key "N2" :block block:b})"#,
        ]
    );
    assert_eq!(
        report(&mut notebook, r#"(select (nb/at nb:1 key: "N2" is: ?b))"#).await?,
        vec![r#"(nb/at nb:1 is: block:b key: "N2")"#]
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
        report(&mut notebook, "(select (nb/row nb:1 is: ?r))").await?,
        vec![r#"(nb/row nb:1 is: {:key "N2" :block block:b})"#]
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
        report(&mut notebook, "(select (nb/row nb:1 is: ?r))")
            .await?
            .len(),
        2,
        "nothing was written"
    );
    Ok(())
}

/// A keyword is an entity value, not a name: where a key goes it is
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
    let read = refused(&mut notebook, "(select (nb/at nb:1 key: :N1 is: ?b))").await;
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
/// key), and its two fields are read at that key, never crossed.
#[dialog_common::test]
async fn it_joins_keyed_lines_that_share_a_key_without_crossing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (panel ?i variant: ?d markup: ?m title: ?t)
                 (xyz.panel.markup/?d of: ?i is: ?m as: :text cardinality: :one by: :name)
                 (xyz.panel.title/?d of: ?i is: ?t as: :text cardinality: :one by: :name))
               (query (panel/row ?i is: ?r)
                 (panel ?i variant: ?d markup: ?m title: ?t)
                 (is ?r {:variant ?d :markup ?m :title ?t}))
               (assert (panel p:1 variant: "tui" markup: "[T]" title: "Terminal"))
               (assert (panel p:1 variant: "gui" markup: "<G>" title: "Browser"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (panel/row p:1 is: ?r))").await?,
        vec![
            r#"(panel/row p:1 is: {:variant "gui" :markup "<G>" :title "Browser"})"#,
            r#"(panel/row p:1 is: {:variant "tui" :markup "[T]" :title "Terminal"})"#,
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
               (query (owned/row ?i is: ?r)
                 (owned ?i variant: ?d markup: ?m owner: ?o)
                 (is ?r {:variant ?d :markup ?m :owner ?o}))
               (assert (owned o:1 variant: "tui" markup: "[T]" owner: "Ann"))
               (assert (owned o:1 variant: "gui" markup: "<G>" owner: "Ann"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (owned/row o:1 is: ?r))").await?,
        vec![
            r#"(owned/row o:1 is: {:variant "gui" :markup "<G>" :owner "Ann"})"#,
            r#"(owned/row o:1 is: {:variant "tui" :markup "[T]" :owner "Ann"})"#,
        ]
    );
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
    (query (display/at ?i variant: ?d is: ?m)
      (display ?i variant: ?d markup: ?m))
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
            r#"(select (display/at thing:a variant: "tui" is: ?m))"#
        )
        .await?,
        vec![r#"(display/at thing:a is: "A" variant: "tui")"#]
    );
    assert_eq!(
        report(
            &mut notebook,
            "(select (display/at thing:a variant: ?d is: ?m))"
        )
        .await?,
        vec![
            r#"(display/at thing:a is: "A" variant: "tui")"#,
            r#"(display/at thing:a is: "note A" variant: "gui")"#,
        ]
    );
    Ok(())
}

/// A query threads the key: a parent's `variant: ?d`, given by the
/// asker, is the key the child reads at.
#[dialog_common::test]
async fn it_threads_a_key_through_a_query() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook
        .submit(
            "(query (nb/card ?n key: ?k is: ?c)
               (nb/at ?n key: ?k is: ?b)
               (is ?c {:block ?b}))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, r#"(select (nb/card nb:1 key: "N1" is: ?c))"#).await?,
        vec![r#"(nb/card nb:1 is: {:block block:a} key: "N1")"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (nb/card nb:1 key: ?k is: ?c))").await?,
        vec![
            r#"(nb/card nb:1 is: {:block block:a} key: "N1")"#,
            r#"(nb/card nb:1 is: {:block block:b} key: "N2")"#,
        ]
    );
    Ok(())
}

/// A keyword given for a key by an ask is refused as a keyword written
/// there is: a query head's `:tui` is an entity value, and a key is a
/// name.
#[dialog_common::test]
async fn it_refuses_a_keyword_an_ask_gives_for_a_key() -> Result<()> {
    let mut notebook = blocks().await?;
    let error = refused(&mut notebook, "(select (nb/at nb:1 key: :N1 is: ?b))").await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("key:") && why.contains("text")),
        "{error:?}"
    );
    Ok(())
}

/// An entry is a value a query answers, `is: {?k ?b}`: collecting such
/// answers gives one map of their keys, as the notebook's outline reads
/// its blocks.
#[dialog_common::test]
async fn it_collects_a_querys_entries_as_a_map_of_their_keys() -> Result<()> {
    let mut notebook = blocks().await?;
    notebook
        .submit(
            r#"(concept (nb/named ?n title: ?t)
                 (xyz.nb/title of: ?n is: ?t as: :text cardinality: :one))
               (assert (nb/named nb:1 title: "Field notes"))
               (assert (nb/named nb:2 title: "Untitled"))
               (query (nb/entry ?n is: {?k ?b})
                 (nb/blocks ?n key: ?k block: ?b))
               (query (nb/outline ?n is: ?o)
                 (nb/named ?n title: ?t)
                 (nb/entry ?n is: (distinct ?blocks))
                 (is ?o {:title ?t :blocks ?blocks}))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (nb/outline ?n is: ?o))").await?,
        vec![
            r#"(nb/outline nb:1 is: {:title "Field notes" :blocks {"N1" block:a "N2" block:b}})"#,
            r#"(nb/outline nb:2 is: {:title "Untitled" :blocks {}})"#,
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
