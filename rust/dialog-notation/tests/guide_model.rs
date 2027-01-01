//! The examples of the guide's chapter on the data model
//! (`guide/src/model.md`), each written here as it is there, in the
//! chapter's order, and the answers the chapter shows.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const NAME: &str = "(concept :grocery/name :the demo.grocery/name :as text)";

const NAMED: &str = r#"
(assert (item:1 :grocery/name "Oat milk"))
(assert (item:2 :grocery/name "Eggs"))
"#;

const DONE: &str = r#"
(concept :grocery/done :the demo.grocery/done :as boolean)

(assert (item:1 :grocery/done true))
"#;

const TAGS: &str = r#"
(concept :grocery/tag :the demo.grocery/tag :as text)

(assert (item:2 :grocery/tag* "breakfast"))
(assert (item:2 :grocery/tag* "baking"))
"#;

const SHOPS: &str = r#"
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)

(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:1 :grocery/shop shop:market))
(assert (item:2 :grocery/shop shop:market))
(assert (item:3 :grocery/name "Bread" :grocery/shop shop:bakery))
"#;

const ITEM: &str = r#"
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
"#;

const LINE: &str = r#"
; A line of the list.
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source ?ticked :fallback false} coalesce ?done))
"#;

const LEFT: &str = r#"
(concept :grocery/left :the demo.grocery/left :as boolean)

; An item still to buy.
(rule (deduce (?item :grocery/left true))
  (?item :grocery/item {:done false}))

(concept :shop/left :the demo.shop/left :as natural)

; How many items a shop still has for us.
(rule (deduce (?shop :shop/left (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop :grocery/left true))
"#;

/// The rows a document answers, sorted. A document of the chapter is never
/// warned of.
async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
}

/// The refusal of `text`, and what it says.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<(Error, String)> {
    let error = notebook
        .submit(text)
        .await
        .err()
        .with_context(|| format!("{text} is accepted"))?;
    let said = format!("{error:#}");
    let error = error
        .downcast::<Error>()
        .map_err(|error| anyhow::anyhow!("{text}: {error:#}"))?;
    Ok((error, said))
}

/// The chapter up to and with its shops.
async fn shops() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, NAME).await?;
    run(&mut notebook, NAMED).await?;
    run(&mut notebook, DONE).await?;
    run(
        &mut notebook,
        r#"(assert (item:1 :grocery/name "Oat milk, 1 L"))"#,
    )
    .await?;
    run(&mut notebook, TAGS).await?;
    run(
        &mut notebook,
        r#"(retract (item:2 :grocery/tag* "baking"))"#,
    )
    .await?;
    run(&mut notebook, SHOPS).await?;
    Ok(notebook)
}

/// One fact, and a claim: a fact of a relation no claim declares is refused
/// in the words the chapter prints and writes nothing; with the claim it is
/// written, and a value that is not of the claim's type is refused.
#[dialog_common::test]
async fn it_writes_a_fact_only_of_a_relation_a_claim_declares() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let first = r#"(assert (item:1 :grocery/name "Oat milk"))"#;
    let (refused, said) = refusal(&mut notebook, first).await?;
    assert!(matches!(refused, Error::Undeclared(..)), "{refused:?}");
    assert!(
        said.ends_with(
            ":grocery/name is a relation no concept declares: declare it, \
             `(concept :grocery/name :the domain.name/name :as text)`"
        ),
        "{said}"
    );

    run(&mut notebook, NAME).await?;
    let names = "(select (?item :grocery/name ?name))";
    assert_eq!(run(&mut notebook, names).await?, Vec::<String>::new());

    run(&mut notebook, NAMED).await?;
    assert_eq!(
        run(&mut notebook, names).await?,
        [
            r#"(item:1 :grocery/name "Oat milk")"#,
            r#"(item:2 :grocery/name "Eggs")"#,
        ]
    );

    let (refused, said) = refusal(&mut notebook, "(assert (item:2 :grocery/name 12))").await?;
    assert!(matches!(refused, Error::Refused(..)), "{refused:?}");
    assert!(said.ends_with("`12` is no text"), "{said}");
    assert_eq!(run(&mut notebook, names).await?.len(), 2);

    // Another text's short name for the same relation reads the same facts.
    let titled = "(concept :list/title :the demo.grocery/name :as text)
                  (select (?item :list/title ?title))";
    assert_eq!(
        run(&mut notebook, titled).await?,
        [
            r#"(item:1 :list/title "Oat milk")"#,
            r#"(item:2 :list/title "Eggs")"#,
        ]
    );
    Ok(())
}

/// Asking, and a second relation: a part written out narrows the question, a
/// question of two relations leaves out the item that lacks one, `option`
/// keeps it and `unless` asks for it.
#[dialog_common::test]
async fn it_answers_each_question_as_the_chapter_shows() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, NAME).await?;
    run(&mut notebook, NAMED).await?;
    for (text, rows) in [
        (
            "(select (item:1 :grocery/name ?name))",
            vec![r#"(item:1 :grocery/name "Oat milk")"#],
        ),
        (
            r#"(select (?item :grocery/name "Eggs"))"#,
            vec![r#"(item:2 :grocery/name "Eggs")"#],
        ),
    ] {
        assert_eq!(run(&mut notebook, text).await?, rows, "{text}");
    }

    run(&mut notebook, DONE).await?;
    for (text, rows) in [
        (
            "(select (?item :grocery/name ?name :grocery/done ?done))",
            vec![r#"(item:1 :grocery/name "Oat milk" :grocery/done true)"#],
        ),
        (
            "(select (?item :grocery/name ?name :grocery/done (option ?done)))",
            vec![
                r#"(item:1 :grocery/name "Oat milk" :grocery/done true)"#,
                r#"(item:2 :grocery/name "Eggs")"#,
            ],
        ),
        (
            "(select {:item ?item :name ?name} (?item :grocery/name ?name)
               (unless (?item :grocery/done true)))",
            vec![r#"{:item item:2 :name "Eggs"}"#],
        ),
    ] {
        assert_eq!(run(&mut notebook, text).await?, rows, "{text}");
    }
    Ok(())
}

/// Changing a fact, and taking one back: a relation of one value reads the
/// newest, a starred one keeps each until it is retracted.
#[dialog_common::test]
async fn it_reads_the_newest_of_one_and_every_one_of_many() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, NAME).await?;
    run(&mut notebook, NAMED).await?;
    run(
        &mut notebook,
        r#"(assert (item:1 :grocery/name "Oat milk, 1 L"))"#,
    )
    .await?;
    assert_eq!(
        run(&mut notebook, "(select (item:1 :grocery/name ?name))").await?,
        [r#"(item:1 :grocery/name "Oat milk, 1 L")"#]
    );

    run(&mut notebook, TAGS).await?;
    let tags = "(select (item:2 :grocery/tag* ?tag))";
    assert_eq!(
        run(&mut notebook, tags).await?,
        [
            r#"(item:2 :grocery/tag* "baking")"#,
            r#"(item:2 :grocery/tag* "breakfast")"#,
        ]
    );
    // Named plainly, the same relation is one value: a read gives the last.
    let last = run(&mut notebook, "(select (item:2 :grocery/tag ?tag))").await?;
    assert_eq!(last.len(), 1, "{last:?}");
    run(
        &mut notebook,
        r#"(retract (item:2 :grocery/tag* "baking"))"#,
    )
    .await?;
    assert_eq!(
        run(&mut notebook, tags).await?,
        [r#"(item:2 :grocery/tag* "breakfast")"#]
    );

    // A plain assert writes over the last value and leaves the others.
    run(&mut notebook, r#"(assert (item:2 :grocery/tag* "baking"))"#).await?;
    run(&mut notebook, r#"(assert (item:2 :grocery/tag "dinner"))"#).await?;
    let all = run(&mut notebook, tags).await?;
    assert_eq!(all.len(), 2, "{all:?}");
    assert!(all.contains(&r#"(item:2 :grocery/tag* "dinner")"#.to_string()));
    assert_eq!(
        run(&mut notebook, "(select (item:2 :grocery/tag ?tag))").await?,
        [r#"(item:2 :grocery/tag "dinner")"#]
    );
    Ok(())
}

/// An entity as a value: one blank as a value and as an entity follows the
/// item to its shop, and the answer is the record the question says.
#[dialog_common::test]
async fn it_follows_an_item_to_its_shop() -> Result<()> {
    let mut notebook = shops().await?;
    let shops = "(select {:name ?name :shop ?where}
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where))";
    assert_eq!(
        run(&mut notebook, shops).await?,
        [
            r#"{:name "Bread" :shop "Bakery"}"#,
            r#"{:name "Eggs" :shop "Market"}"#,
            r#"{:name "Oat milk, 1 L" :shop "Market"}"#,
        ]
    );
    Ok(())
}

/// A rule: without its claim it is refused with the claim to write; with it
/// each item has its line, a question names the members it cares about, and
/// a line follows the one fact that was written.
#[dialog_common::test]
async fn it_derives_a_line_of_the_list_while_its_conditions_hold() -> Result<()> {
    let mut notebook = shops().await?;
    let (refused, said) = refusal(&mut notebook, LINE).await?;
    assert!(
        matches!(&refused, Error::ClaimlessConcept(_, name, _) if name == "grocery/item"),
        "{refused:?}"
    );
    assert!(said.contains("(concept :grocery/item :the "), "{said}");

    run(&mut notebook, ITEM).await?;
    run(&mut notebook, LINE).await?;
    assert_eq!(
        run(&mut notebook, "(select (?item :grocery/item ?line))").await?,
        [
            r#"(item:1 :grocery/item {:done true :name "Oat milk, 1 L" :shop "Market"})"#,
            r#"(item:2 :grocery/item {:done false :name "Eggs" :shop "Market"})"#,
            r#"(item:3 :grocery/item {:done false :name "Bread" :shop "Bakery"})"#,
        ]
    );
    let eggs = r#"(item:2 :grocery/item {:done false :name "Eggs" :shop "Market"})"#;
    assert_eq!(
        run(
            &mut notebook,
            r#"(select (?item :grocery/item {:shop "Market" :done false}))"#
        )
        .await?,
        [eggs]
    );

    run(&mut notebook, "(assert (item:2 :grocery/done true))").await?;
    assert_eq!(
        run(&mut notebook, "(select (item:2 :grocery/item ?line))").await?,
        [r#"(item:2 :grocery/item {:done true :name "Eggs" :shop "Market"})"#]
    );
    Ok(())
}

/// Rules that read rules: a shop's count is of the items left there, a shop
/// with none has 0, and one new item moves it.
#[dialog_common::test]
async fn it_counts_what_is_left_in_each_shop() -> Result<()> {
    let mut notebook = shops().await?;
    run(&mut notebook, ITEM).await?;
    run(&mut notebook, LINE).await?;
    run(&mut notebook, "(assert (item:2 :grocery/done true))").await?;
    run(&mut notebook, LEFT).await?;
    let left = "(select (?shop :shop/name ?name :shop/left ?left))";
    assert_eq!(
        run(&mut notebook, left).await?,
        [
            r#"(shop:bakery :shop/name "Bakery" :shop/left 1)"#,
            r#"(shop:market :shop/name "Market" :shop/left 0)"#
        ]
    );
    run(
        &mut notebook,
        r#"(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery))"#,
    )
    .await?;
    assert_eq!(
        run(&mut notebook, left).await?,
        [
            r#"(shop:bakery :shop/name "Bakery" :shop/left 2)"#,
            r#"(shop:market :shop/name "Market" :shop/left 0)"#
        ]
    );
    // A number typed where the rule counts: stored, with a warning.
    let typed = "(assert (shop:bakery :shop/left 9))";
    let (_, said) = notebook.submit(typed).await?;
    let taken = "(retract (shop:bakery :shop/left 9))";
    assert!(
        matches!(said.as_slice(), [one] if one.message.contains(taken)
            && one.message.contains("The two compete, and the newest is read")),
        "{said:?}"
    );
    for (then, count) in [
        ("", 9),
        (
            r#"(assert (item:5 :grocery/name "Croissants" :grocery/shop shop:bakery))"#,
            3,
        ),
        ("(retract (item:5 :grocery/shop shop:bakery))", 9),
        (taken, 2),
    ] {
        run(&mut notebook, then).await?;
        let expected = format!(r#"(shop:bakery :shop/name "Bakery" :shop/left {count})"#);
        let market = r#"(shop:market :shop/name "Market" :shop/left 0)"#;
        assert_eq!(
            run(&mut notebook, left).await?,
            [expected.as_str(), market],
            "{then}"
        );
    }
    Ok(())
}

/// `into` pulls `from`: what `from` committed arrives as a peer's data.
async fn pull(into: &mut Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// What Bob has: the rules are stored with the groceries and travel with
/// them. A replica that read the claims and never the rules answers with
/// the lines once it has pulled.
#[dialog_common::test]
async fn it_carries_the_rules_with_the_facts() -> Result<()> {
    let (mut bob, mut alice) = Notebook::open_two().await?;
    for text in [NAME, NAMED, DONE, SHOPS, ITEM, LINE] {
        run(&mut bob, text).await?;
    }
    let claims = format!(
        "{NAME}
         (concept :grocery/done :the demo.grocery/done :as boolean)
         (concept :grocery/shop :the demo.grocery/shop :as entity)
         (concept :shop/name :the demo.shop/name :as text)
         {ITEM}"
    );
    run(&mut alice, &claims).await?;
    let lines = "(select (?item :grocery/item ?line))";
    assert_eq!(run(&mut alice, lines).await?, Vec::<String>::new());
    pull(&mut alice, &bob).await?;
    assert_eq!(run(&mut alice, lines).await?.len(), 3);
    Ok(())
}
