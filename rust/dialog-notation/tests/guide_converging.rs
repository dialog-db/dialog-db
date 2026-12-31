//! The examples of the guide's chapter on two people changing one thing
//! (`guide/src/converging.md`): what two replicas answer once each has
//! pulled the other's changes, for a relation of one value, for a tick,
//! and for a relation of many read through a pick.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/quantity :the demo.grocery/quantity :as natural)
(concept :grocery/want :the demo.grocery/want :as natural)
(concept :grocery/amount :the demo.grocery/amount :as natural)
"#;

const LIST: &str = r#"
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source ?ticked :fallback false} coalesce ?done))

(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(assert (shop:bakery :shop/name "Bakery"))
(assert (item:3 :grocery/name "Bread" :grocery/shop shop:bakery :grocery/done false))
"#;

const AMOUNT: &str = r#"
; How many to buy: the most anyone asked for.
(rule (deduce (?item :grocery/amount ?most))
  (?item :grocery/want* (max ?most)))
"#;

async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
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

/// Each pulls the other's, Bob first.
async fn sync(bob: &mut Notebook, alice: &mut Notebook) -> Result<()> {
    pull(bob, alice).await?;
    pull(alice, bob).await
}

/// Both replicas, holding the list.
async fn two() -> Result<(Notebook, Notebook)> {
    let (mut bob, mut alice) = Notebook::open_two().await?;
    run(&mut bob, CLAIMS).await?;
    run(&mut bob, LIST).await?;
    run(&mut bob, AMOUNT).await?;
    run(&mut alice, CLAIMS).await?;
    pull(&mut alice, &bob).await?;
    Ok((bob, alice))
}

/// What both replicas answer `asked`, which is one answer.
async fn both(bob: &mut Notebook, alice: &mut Notebook, asked: &str) -> Result<Vec<String>> {
    let answered = run(bob, asked).await?;
    assert_eq!(run(alice, asked).await?, answered, "{asked}");
    Ok(answered)
}

/// Two names for one item: each replica answers its own until they sync,
/// then both answer the same one of the two, and a name written after
/// that replaces it on both.
#[dialog_common::test]
async fn it_elects_one_name_on_both_replicas() -> Result<()> {
    let (mut bob, mut alice) = two().await?;
    let name = "(select (item:3 :grocery/name ?name))";
    run(&mut bob, r#"(assert (item:3 :grocery/name "Rye bread"))"#).await?;
    run(&mut alice, r#"(assert (item:3 :grocery/name "Sourdough"))"#).await?;
    assert_eq!(
        run(&mut bob, name).await?,
        [r#"(item:3 :grocery/name "Rye bread")"#]
    );
    assert_eq!(
        run(&mut alice, name).await?,
        [r#"(item:3 :grocery/name "Sourdough")"#]
    );

    sync(&mut bob, &mut alice).await?;
    let elected = both(&mut bob, &mut alice, name).await?;
    assert_eq!(elected.len(), 1, "{elected:?}");
    assert!(
        elected[0].contains("Rye bread") || elected[0].contains("Sourdough"),
        "{elected:?}"
    );
    let lines = both(
        &mut bob,
        &mut alice,
        "(select (item:3 :grocery/item ?line))",
    )
    .await?;
    assert_eq!(lines.len(), 1, "{lines:?}");

    run(
        &mut bob,
        r#"(assert (item:3 :grocery/name "Rye sourdough"))"#,
    )
    .await?;
    sync(&mut bob, &mut alice).await?;
    assert_eq!(
        both(&mut bob, &mut alice, name).await?,
        [r#"(item:3 :grocery/name "Rye sourdough")"#]
    );
    Ok(())
}

/// A tick on both: each tap ran its effect on its own replica and wrote
/// the same fact, so the bread is done once, on both.
#[dialog_common::test]
async fn it_ticks_once_what_both_ticked() -> Result<()> {
    let (mut bob, mut alice) = two().await?;
    run(&mut bob, "(:grocery/toggle! {:item item:3})").await?;
    run(&mut alice, "(:grocery/toggle! {:item item:3})").await?;
    sync(&mut bob, &mut alice).await?;
    assert_eq!(
        both(
            &mut bob,
            &mut alice,
            "(select (item:3 :grocery/done ?done))"
        )
        .await?,
        ["(item:3 :grocery/done true)"]
    );
    Ok(())
}

/// How many: a quantity of one value comes to one of the two asked for;
/// a relation of many keeps both, a read picks the greatest or the least
/// of them, and the rule answers the greatest on both replicas.
#[dialog_common::test]
async fn it_keeps_both_amounts_and_picks_the_greatest() -> Result<()> {
    let (mut bob, mut alice) = two().await?;
    run(&mut bob, "(assert (item:3 :grocery/quantity 2))").await?;
    run(&mut alice, "(assert (item:3 :grocery/quantity 3))").await?;
    run(&mut bob, "(assert (item:3 :grocery/want* 2))").await?;
    run(&mut alice, "(assert (item:3 :grocery/want* 3))").await?;
    sync(&mut bob, &mut alice).await?;

    let one = both(
        &mut bob,
        &mut alice,
        "(select (item:3 :grocery/quantity ?n))",
    )
    .await?;
    assert_eq!(one.len(), 1, "{one:?}");
    assert_eq!(
        both(&mut bob, &mut alice, "(select (item:3 :grocery/want* ?n))").await?,
        ["(item:3 :grocery/want* 2)", "(item:3 :grocery/want* 3)"]
    );
    assert_eq!(
        both(
            &mut bob,
            &mut alice,
            "(select (item:3 :grocery/want* (max ?n)))"
        )
        .await?,
        ["(item:3 :grocery/want* 3)"]
    );
    assert_eq!(
        both(
            &mut bob,
            &mut alice,
            "(select (item:3 :grocery/want* (min ?n)))"
        )
        .await?,
        ["(item:3 :grocery/want* 2)"]
    );
    assert_eq!(
        both(&mut bob, &mut alice, "(select (item:3 :grocery/amount ?n))").await?,
        ["(item:3 :grocery/amount 3)"]
    );
    Ok(())
}

const NEW_CLAIMS: &str = r#"
(concept :grocery/shelf :the demo.grocery/shelf :as text)
(concept :shop/size :the demo.shop/size :as natural)
"#;

const SHELF: &str = r#"
(rule (?item :grocery/name _)
  (unless (?item :grocery/shelf _))
  (assert (?item :grocery/shelf "unsorted")))
"#;

const SIZE: &str = r#"
(rule (deduce (?shop :shop/size (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop))
"#;

/// Butter named and moved to "dairy" by Alice stays there on both, though the
/// effect on the name runs on Bob's replica too, and a rule counts it once.
/// A new name leaves it there, and without a shelf it is unsorted again.
#[dialog_common::test]
async fn it_keeps_the_shelf_a_person_chose() -> Result<()> {
    let (mut bob, mut alice) = two().await?;
    run(&mut bob, NEW_CLAIMS).await?;
    run(&mut alice, NEW_CLAIMS).await?;
    run(&mut bob, SHELF).await?;
    run(&mut bob, SIZE).await?;
    pull(&mut alice, &bob).await?;
    run(&mut alice, r#"(assert (item:4 :grocery/name "Butter"))"#).await?;
    run(&mut alice, "(assert (item:4 :grocery/shop shop:bakery))").await?;
    let shelf = "(select (item:4 :grocery/shelf ?shelf))";
    let unsorted = [r#"(item:4 :grocery/shelf "unsorted")"#];
    assert_eq!(run(&mut alice, shelf).await?, unsorted);
    run(&mut alice, r#"(assert (item:4 :grocery/shelf "dairy"))"#).await?;
    for _ in 0..2 {
        sync(&mut bob, &mut alice).await?;
        for replica in [&mut bob, &mut alice] {
            run(replica, "(assert (item:3 :grocery/done true))").await?;
            run(replica, "(assert (item:3 :grocery/done false))").await?;
        }
    }
    let dairy = [r#"(item:4 :grocery/shelf "dairy")"#];
    assert_eq!(both(&mut bob, &mut alice, shelf).await?, dairy);
    assert_eq!(
        both(&mut bob, &mut alice, "(select (?shop :shop/size ?n))").await?,
        ["(shop:bakery :shop/size 2)"]
    );

    run(
        &mut alice,
        r#"(assert (item:4 :grocery/name "Salted butter"))"#,
    )
    .await?;
    assert_eq!(run(&mut alice, shelf).await?, dairy);
    run(&mut alice, "(retract (item:4 :grocery/shelf _))").await?;
    assert_eq!(run(&mut alice, shelf).await?, unsorted);
    Ok(())
}
