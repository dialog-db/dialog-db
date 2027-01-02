//! The examples of the guide's chapter on layers (`guide/src/layers.md`),
//! each written here as it is there, in the chapter's order: a fact kept
//! in the session, an effect that writes one, a rule and a view that read
//! one, and what of all that reaches another replica.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_html::StringHost;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What names the list's relations.
const CLAIMS: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/left :the demo.grocery/left :as boolean)
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
"#;

/// The list's rules, its toggle and its row, and the list.
const LIST: &str = r#"
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source ?ticked :fallback false} coalesce ?done))

(rule (deduce (?item :grocery/left true))
  (?item :grocery/item {:done false}))

(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(view/html (?item :grocery/row [:li
                                [:input {:type "checkbox" :checked ?done
                                         :onchange (:grocery/toggle! {:item ?item})}]
                                ?name])
  (?item :grocery/item {:name ?name :done ?done}))

(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:3 :grocery/name "Rye bread" :grocery/shop shop:bakery :grocery/done false))
(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery :grocery/done false))
(assert (item:5 :grocery/name "Butter" :grocery/shop shop:market :grocery/done false))
"#;

const HERE: &str = "(concept :grocery/here :the demo.grocery/here :as entity)";

const ENTER: &str = r#"
(concept :grocery/enter :the demo.grocery/enter :as {:shop entity})

; Walking into a shop says where this device is.
(rule (_ :grocery/enter! {:shop ?shop})
  (assert (app:grocery :grocery/here ?shop :in :session)))
"#;

const NEARBY: &str = r#"
(concept :grocery/nearby :the demo.grocery/nearby :as boolean)

; What is still to get in the shop this device is in.
(rule (deduce (?item :grocery/nearby true))
  (app:grocery :grocery/here ?shop :in :session)
  (?item :grocery/shop ?shop :grocery/left true))
"#;

const AISLE: &str = r#"
; The shop this device is in, and what to get there.
(view/html (app:grocery :grocery/around [:aside
                                        [:h2 "You are at " ?where]
                                        [:ul ... (distinct ?row)]])
  (app:grocery :grocery/here ?shop :in :session)
  (?shop :shop/name ?where)
  (?item :grocery/nearby true)
  (?item :grocery/row {:html ?row}))
"#;

async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
}

async fn list() -> Result<(Notebook, Notebook)> {
    let (mut bob, mut alice) = Notebook::open_two().await?;
    run(&mut bob, CLAIMS).await?;
    run(&mut bob, LIST).await?;
    run(&mut bob, HERE).await?;
    run(&mut alice, CLAIMS).await?;
    run(&mut alice, HERE).await?;
    Ok((bob, alice))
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

const BAKERY: &str = "(app:grocery :grocery/here shop:bakery)";
const MARKET: &str = "(app:grocery :grocery/here shop:market)";

/// A fact that stays here: written with `:in :session` it is found by a
/// read that names the session or reads every layer, and by none that
/// names no layer; a second write replaces it, and a retraction takes it
/// back.
#[dialog_common::test]
async fn it_keeps_a_fact_in_the_session_and_reads_it_only_there() -> Result<()> {
    let (mut bob, _) = list().await?;
    run(
        &mut bob,
        "(assert (app:grocery :grocery/here shop:bakery :in :session))",
    )
    .await?;
    for (asked, rows) in [
        ("(select (app:grocery :grocery/here ?shop))", vec![]),
        (
            "(select (app:grocery :grocery/here ?shop :in :session))",
            vec![BAKERY],
        ),
        (
            "(select (app:grocery :grocery/here ?shop :in ?layer))",
            vec![BAKERY],
        ),
        (
            "(select (app:grocery :grocery/here ?shop :in _))",
            vec![BAKERY],
        ),
        ("(select (item:3 :grocery/name ?name :in :session))", vec![]),
        (
            "(select (item:3 :grocery/name ?name :in _))",
            vec![r#"(item:3 :grocery/name "Rye bread")"#],
        ),
    ] {
        assert_eq!(run(&mut bob, asked).await?, rows, "{asked}");
    }
    run(
        &mut bob,
        "(retract (app:grocery :grocery/here _ :in :session))",
    )
    .await?;
    assert_eq!(
        run(&mut bob, "(select (app:grocery :grocery/here ?shop :in _))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// `:in _` has a row for each layer that holds a value, and a variable says
/// which. A starred read has each value once, an `unless` asks whether any
/// layer holds one, and a retraction takes it from every layer.
#[dialog_common::test]
async fn it_reads_in_any_layer_and_says_which() -> Result<()> {
    let (_, mut bob) = list().await?;
    run(&mut bob, HERE).await?;
    run(
        &mut bob,
        "(assert (app:grocery :grocery/here shop:bakery :in :session))",
    )
    .await?;
    let any = "(select (app:grocery :grocery/here ?shop :in _))";
    let which = "(select {:shop ?shop :layer ?layer} (app:grocery :grocery/here ?shop :in ?layer))";
    let none = "(select ?app (?app :shop/name _) (unless (?app :grocery/here _ :in _)))";
    assert_eq!(
        run(&mut bob, any).await?,
        ["(app:grocery :grocery/here shop:bakery)"]
    );
    assert_eq!(
        run(&mut bob, which).await?,
        ["{:shop shop:bakery :layer :session}"]
    );
    assert_eq!(run(&mut bob, none).await?.len(), 2);

    run(
        &mut bob,
        "(assert (app:grocery :grocery/here shop:market)) (assert (shop:market :grocery/here shop:market :in :session))",
    )
    .await?;
    let mut rows = run(&mut bob, any).await?;
    rows.sort();
    assert_eq!(
        rows,
        [
            "(app:grocery :grocery/here shop:bakery)",
            "(app:grocery :grocery/here shop:market)"
        ]
    );
    assert_eq!(run(&mut bob, none).await?, ["shop:bakery"]);

    run(&mut bob, "(assert (app:grocery :grocery/here shop:bakery))").await?;
    assert_eq!(run(&mut bob, any).await?.len(), 2);
    assert_eq!(
        run(
            &mut bob,
            "(select (app:grocery :grocery/here* ?shop :in _))"
        )
        .await?,
        ["(app:grocery :grocery/here* shop:bakery)"]
    );

    run(&mut bob, "(retract (app:grocery :grocery/here _ :in _))").await?;
    assert!(run(&mut bob, any).await?.is_empty());
    Ok(())
}

/// An effect names the layer it writes, a rule reads the session beside
/// the list, and a view of that is drawn again when the session changes.
#[dialog_common::test]
async fn it_follows_the_shop_this_device_is_in() -> Result<()> {
    let (mut bob, _) = list().await?;
    for text in [ENTER, NEARBY, AISLE] {
        run(&mut bob, text).await?;
    }
    let here = "(select (app:grocery :grocery/here ?shop :in :session))";
    let nearby = "(select (?item :grocery/nearby true))";
    assert_eq!(run(&mut bob, nearby).await?, Vec::<String>::new());

    run(&mut bob, "(:grocery/enter! {:shop shop:bakery})").await?;
    assert_eq!(run(&mut bob, here).await?, [BAKERY]);
    assert_eq!(
        run(&mut bob, nearby).await?,
        [
            "(item:3 :grocery/nearby true)",
            "(item:4 :grocery/nearby true)"
        ]
    );

    let mut page = bob
        .page(
            "(select (app:grocery :grocery/around {:html ?aisle}))",
            StringHost::default(),
        )
        .await?;
    bob.frame(&mut page).await?;
    assert_eq!(
        page.html.host_mut().html(),
        "<aside><h2>You are at Bakery</h2><ul>\
         <li><input type=\"checkbox\">Rye bread</li>\
         <li><input type=\"checkbox\">Flour</li></ul></aside>"
    );

    run(&mut bob, "(:grocery/toggle! {:item item:4})").await?;
    assert_eq!(
        run(&mut bob, nearby).await?,
        ["(item:3 :grocery/nearby true)"]
    );
    bob.frame(&mut page).await?;
    assert_eq!(
        page.html.host_mut().html(),
        "<aside><h2>You are at Bakery</h2><ul>\
         <li><input type=\"checkbox\">Rye bread</li></ul></aside>"
    );

    run(&mut bob, "(:grocery/enter! {:shop shop:market})").await?;
    assert_eq!(run(&mut bob, here).await?, [MARKET]);
    bob.frame(&mut page).await?;
    assert_eq!(
        page.html.host_mut().html(),
        "<aside><h2>You are at Market</h2><ul>\
         <li><input type=\"checkbox\">Butter</li></ul></aside>"
    );
    Ok(())
}

/// What reaches Alice: the list and what Bob ticked, and nothing of where
/// his phone is. Her own session says where her device is.
#[dialog_common::test]
async fn it_keeps_the_session_out_of_what_another_replica_pulls() -> Result<()> {
    let (mut bob, mut alice) = list().await?;
    for text in [ENTER, NEARBY] {
        run(&mut bob, text).await?;
    }
    run(
        &mut alice,
        "(concept :grocery/nearby :the demo.grocery/nearby :as boolean)",
    )
    .await?;
    run(
        &mut alice,
        "(concept :grocery/enter :the demo.grocery/enter :as {:shop entity})",
    )
    .await?;
    run(&mut bob, "(:grocery/enter! {:shop shop:bakery})").await?;
    run(&mut bob, "(:grocery/toggle! {:item item:4})").await?;
    pull(&mut alice, &bob).await?;

    assert_eq!(
        run(&mut alice, "(select (item:4 :grocery/done ?done))").await?,
        ["(item:4 :grocery/done true)"]
    );
    assert_eq!(
        run(
            &mut alice,
            "(select (app:grocery :grocery/here ?shop :in _))"
        )
        .await?,
        Vec::<String>::new()
    );
    let nearby = "(select (?item :grocery/nearby true))";
    assert_eq!(run(&mut alice, nearby).await?, Vec::<String>::new());

    run(&mut alice, "(:grocery/enter! {:shop shop:market})").await?;
    assert_eq!(
        run(&mut alice, nearby).await?,
        ["(item:5 :grocery/nearby true)"]
    );
    assert_eq!(
        run(
            &mut bob,
            "(select (app:grocery :grocery/here ?shop :in :session))"
        )
        .await?,
        [BAKERY]
    );
    Ok(())
}
