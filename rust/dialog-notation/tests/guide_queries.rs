//! The examples of the guide's chapter on queries (`guide/src/queries.md`),
//! each written here as it is there, in the chapter's order, and the answers
//! the chapter shows.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The data model the chapter before this one ends with.
const MODEL: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/tag :the demo.grocery/tag :as text)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)

(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/left :the demo.grocery/left :as boolean)
(concept :shop/left :the demo.shop/left :as natural)

; A line of the list.
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:value ?ticked :default false} coalesce ?done))

; An item still to buy.
(rule (deduce (?item :grocery/left true))
  (?item :grocery/item {:done false}))

; How many items a shop still has for us.
(rule (deduce (?shop :shop/left (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop :grocery/left true))
"#;

/// The list as the chapter before this one leaves it.
const LIST: &str = r#"
(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:1 :grocery/name "Oat milk, 1 L" :grocery/shop shop:market :grocery/done true))
(assert (item:2 :grocery/name "Eggs" :grocery/shop shop:market :grocery/done true))
(assert (item:3 :grocery/name "Bread" :grocery/shop shop:bakery))
(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery))
"#;

const OAT_MILK: &str = r#"(item:1 :grocery/name "Oat milk, 1 L")"#;
const EGGS: &str = r#"(item:2 :grocery/name "Eggs")"#;
const BREAD: &str = r#"(item:3 :grocery/name "Bread")"#;
const FLOUR: &str = r#"(item:4 :grocery/name "Flour")"#;

/// The rows a document answers, sorted. A document of the chapter is never
/// warned of.
async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
}

/// The list, with the eggs tagged for breakfast and then for baking.
async fn list() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, MODEL).await?;
    run(&mut notebook, LIST).await?;
    run(
        &mut notebook,
        r#"(assert (item:2 :grocery/tag* "breakfast"))"#,
    )
    .await?;
    run(&mut notebook, r#"(assert (item:2 :grocery/tag* "baking"))"#).await?;
    Ok(notebook)
}

/// Patterns over facts: one pattern answers every fact of its relation, a
/// second that shares a blank narrows it, and a blank follows a value to
/// another entity.
#[dialog_common::test]
async fn it_joins_two_patterns_on_the_blank_they_share() -> Result<()> {
    let mut notebook = list().await?;
    assert_eq!(
        run(&mut notebook, "(?item :grocery/name ?name)").await?,
        [OAT_MILK, EGGS, BREAD, FLOUR]
    );
    assert_eq!(
        run(&mut notebook, r#"(_ :grocery/tag* "baking")"#).await?,
        [r#"(item:2 :grocery/tag* "baking")"#]
    );
    let bakery = "(query (deduce (?item :my/at-bakery ?name))
  (?item :grocery/name ?name)
  (?item :grocery/shop shop:bakery))";
    assert_eq!(
        run(&mut notebook, bakery).await?,
        [
            r#"(item:3 :my/at-bakery "Bread")"#,
            r#"(item:4 :my/at-bakery "Flour")"#
        ]
    );
    let followed = "(query (deduce (?item :my/bought {:name ?name :shop ?where}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where))";
    assert_eq!(
        run(&mut notebook, followed).await?,
        [
            r#"(item:1 :my/bought {:name "Oat milk, 1 L" :shop "Market"})"#,
            r#"(item:2 :my/bought {:name "Eggs" :shop "Market"})"#,
            r#"(item:3 :my/bought {:name "Bread" :shop "Bakery"})"#,
            r#"(item:4 :my/bought {:name "Flour" :shop "Bakery"})"#,
        ]
    );
    Ok(())
}

/// What an answer is: values written out stand in it, equal answers are one,
/// and it gathers for each combination of its other blanks.
#[dialog_common::test]
async fn it_fills_in_what_a_question_says_an_answer_is() -> Result<()> {
    let mut notebook = list().await?;
    for (select, answers) in [
        (
            "(query (deduce (?shop :my/sells* ?name))
  (?item :grocery/shop ?shop)
  (?item :grocery/name ?name))",
            vec![
                r#"(shop:bakery :my/sells* "Bread")"#,
                r#"(shop:bakery :my/sells* "Flour")"#,
                r#"(shop:market :my/sells* "Eggs")"#,
                r#"(shop:market :my/sells* "Oat milk, 1 L")"#,
            ],
        ),
        (
            "(query (deduce (?shop :my/used true)) (_ :grocery/shop ?shop))",
            vec!["(shop:bakery :my/used true)", "(shop:market :my/used true)"],
        ),
        (
            "(query (deduce (?shop :my/items (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop))",
            vec!["(shop:bakery :my/items 2)", "(shop:market :my/items 2)"],
        ),
        (
            "(query (deduce (list:all :my/items (count ?item))) (?item :grocery/name _))",
            vec!["(list:all :my/items 4)"],
        ),
    ] {
        assert_eq!(run(&mut notebook, select).await?, answers, "{select}");
    }
    Ok(())
}

/// One value, or every one: a starred read gives every tag, a plain read the
/// last written, and `max` the greatest.
#[dialog_common::test]
async fn it_reads_one_value_every_value_or_the_greatest() -> Result<()> {
    let mut notebook = list().await?;
    assert_eq!(
        run(&mut notebook, "(item:2 :grocery/tag* ?tag)").await?,
        [
            r#"(item:2 :grocery/tag* "baking")"#,
            r#"(item:2 :grocery/tag* "breakfast")"#,
        ]
    );
    assert_eq!(
        run(&mut notebook, "(item:2 :grocery/tag ?tag)").await?,
        [r#"(item:2 :grocery/tag "baking")"#]
    );
    assert_eq!(
        run(
            &mut notebook,
            "(query (deduce (my:row :my/row* {:tag (max ?tag)})) (item:2 :grocery/tag* ?tag))"
        )
        .await?,
        [r#"{:tag "breakfast"}"#]
    );
    Ok(())
}

/// What may be missing: a plain read leaves out an item with no such fact,
/// `option` keeps it, and `unless` asks for the items without it.
#[dialog_common::test]
async fn it_says_what_a_missing_value_means() -> Result<()> {
    let mut notebook = list().await?;
    let done = [
        r#"(item:1 :grocery/name "Oat milk, 1 L" :grocery/done true)"#,
        r#"(item:2 :grocery/name "Eggs" :grocery/done true)"#,
    ];
    assert_eq!(
        run(
            &mut notebook,
            "(?item :grocery/name ?name :grocery/done ?done)"
        )
        .await?,
        done
    );
    assert_eq!(
        run(
            &mut notebook,
            "(?item :grocery/name ?name :grocery/done (option ?done))"
        )
        .await?,
        [done[0], done[1], BREAD, FLOUR]
    );
    let not_done = "(query (deduce (?item :my/missing ?name))
  (?item :grocery/name ?name)
  (unless (?item :grocery/done true)))";
    assert_eq!(
        run(&mut notebook, not_done).await?,
        [
            r#"(item:3 :my/missing "Bread")"#,
            r#"(item:4 :my/missing "Flour")"#
        ]
    );
    Ok(())
}

/// Rules: a relation nothing stores is asked for like any other.
#[dialog_common::test]
async fn it_answers_what_a_rule_derives() -> Result<()> {
    let mut notebook = list().await?;
    assert_eq!(
        run(&mut notebook, "(?item :grocery/left true)").await?,
        ["(item:3 :grocery/left true)", "(item:4 :grocery/left true)"]
    );
    Ok(())
}
