//! The examples of the guide's chapter on two apps and a rule between
//! them (`guide/src/adapting.md`): a recipe app's facts read as grocery
//! items by a rule, the tick that outlives its dinner when an item is the
//! food, and the tick that does not when an item is a dinner's need of a
//! food.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::{Analyzer, Step};

#[path = "support/driven.rs"]
mod driven;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The grocery list: its claims, its line, its toggle, and one item.
const LIST: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})

(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source ?ticked :fallback false} coalesce ?done))

(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:3 :grocery/name "Rye bread" :grocery/shop shop:bakery :grocery/done false))
"#;

/// Alice's recipe app: its claims, two recipes, and Saturday's dinner.
const RECIPES: &str = r#"
(concept :recipe/title :the app.recipe/title :as text)
(concept :recipe/needs :the app.recipe/needs :as entity)
(concept :food/name :the app.food/name :as text)
(concept :dinner/cook :the app.dinner/cook :as entity)

(assert (recipe:pancakes :recipe/title "Pancakes"))
(assert (recipe:pancakes :recipe/needs* food:flour))
(assert (recipe:pancakes :recipe/needs* food:eggs))
(assert (recipe:pancakes :recipe/needs* food:milk))
(assert (food:flour :food/name "Flour"))
(assert (food:eggs :food/name "Eggs"))
(assert (food:milk :food/name "Milk"))

(assert (dinner:1 :dinner/cook recipe:pancakes))
"#;

/// The first rules: an item is the food.
const FOOD: &str = r#"
; What a planned dinner needs is on the grocery list.
(rule (deduce (?food :grocery/name ?name))
  (_ :dinner/cook ?recipe)
  (?recipe :recipe/needs* ?food)
  (?food :food/name ?name))

; It is bought at the market.
(rule (deduce (?food :grocery/shop shop:market))
  (_ :dinner/cook ?recipe)
  (?recipe :recipe/needs* ?food))
"#;

/// The rules Bob keeps: an item is one dinner's need of one food.
const NEED: &str = r#"
(concept :grocery/need :the demo.grocery/need :as {:dinner entity :food entity})

; One dinner's need of one food, as a thing of its own.
(rule (deduce (?item :grocery/need {:dinner ?dinner :food ?food}))
  (?dinner :dinner/cook ?recipe)
  (?recipe :recipe/needs* ?food)
  ({:relation :demo.grocery/need :payload {:dinner ?dinner :food ?food}}
   entity-from ?item))

; A need is on the grocery list, under the food's name.
(rule (deduce (?item :grocery/name ?name))
  (?item :grocery/need {:food ?food})
  (?food :food/name ?name))

; It is bought at the market.
(rule (deduce (?item :grocery/shop shop:market))
  (?item :grocery/need _))
"#;

/// The list's clear, from the chapter on commands.
const CLEAR: &str = r#"
(concept :grocery/clear :the demo.grocery/clear :as {:shop entity})

(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/shop ?shop :grocery/done true)
  (retract (?item :grocery/name _))
  (retract (?item :grocery/shop _))
  (retract (?item :grocery/done _)))
"#;

/// A second effect on the clear, for a need: it is marked as got.
const GOT: &str = r#"
(concept :grocery/got :the demo.grocery/got :as boolean)

; Clearing the basket marks a dinner's need as got.
(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/need _)
  (?item :grocery/shop ?shop :grocery/done true)
  (assert (?item :grocery/got true)))
"#;

/// The condition the first of the rules gains: a need that is got is no
/// need.
const UNLESS: &str = "(unless (?item :grocery/got true))";

/// The names of the two food rules and of the rule that makes a need.
const FOOD_NAME_IS: &str = "deduce:1:7U3mRX3PAhhhxHHcT4g5QGiQgGW5CCAs27U9shic7BNv";
const FOOD_SHOP_IS: &str = "deduce:1:82YqQiEFAfvT6v8vEwY1HNYsuTyuGVfGWU6nXYhYGptG";
const NEED_IS: &str = "deduce:1:C4SVRGNbCDE4wDjndBQuqLPeW7VyAQSkejbaVxQmH25N";

const LINES: &str = "(select (?item :grocery/item ?line))";
const BREAD: &str = r#"(item:3 :grocery/item {:done false :name "Rye bread" :shop "Bakery"})"#;

async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
}

async fn kitchen(rules: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for text in [LIST, RECIPES, rules] {
        run(&mut notebook, text).await?;
    }
    Ok(notebook)
}

/// The lines of the list that are not the bread, as name and done.
async fn needed(notebook: &mut Notebook) -> Result<Vec<(String, bool)>> {
    let rows = run(notebook, LINES).await?;
    assert!(rows.iter().any(|row| row == BREAD), "{rows:?}");
    let mut found = Vec::new();
    for row in rows.iter().filter(|row| *row != BREAD) {
        assert!(row.contains(r#":shop "Market""#), "{row}");
        let name = ["Flour", "Eggs", "Milk"]
            .into_iter()
            .find(|name| row.contains(&format!(r#":name "{name}""#)))
            .with_context(|| row.clone())?;
        found.push((name.to_string(), row.contains(":done true")));
    }
    found.sort();
    Ok(found)
}

fn all(done: [bool; 3]) -> Vec<(String, bool)> {
    let [eggs, flour, milk] = done;
    vec![
        ("Eggs".into(), eggs),
        ("Flour".into(), flour),
        ("Milk".into(), milk),
    ]
}

/// The flour's item: the entity of the line named "Flour".
async fn flour(notebook: &mut Notebook) -> Result<String> {
    let rows = run(
        notebook,
        r#"(select (?item :grocery/item {:name "Flour"}))"#,
    )
    .await?;
    let [row] = rows.as_slice() else {
        anyhow::bail!("one flour: {rows:?}");
    };
    let item = row.trim_start_matches('(').split(' ').next();
    Ok(item.context("an entity")?.to_string())
}

/// One rule between two apps: the dinner's three foods are lines of the
/// list beside the bread, with nothing of the list changed and nothing
/// stored for them, and a tap ticks one.
#[dialog_common::test]
async fn it_puts_what_a_dinner_needs_on_the_list() -> Result<()> {
    let mut notebook = kitchen(FOOD).await?;
    assert_eq!(needed(&mut notebook).await?, all([false, false, false]));
    assert_eq!(flour(&mut notebook).await?, "food:flour");
    run(&mut notebook, "(:grocery/toggle! {:item food:flour})").await?;
    assert_eq!(needed(&mut notebook).await?, all([false, true, false]));

    // The dinner is cooked: its needs leave the list.
    run(
        &mut notebook,
        "(retract (dinner:1 :dinner/cook recipe:pancakes))",
    )
    .await?;
    assert_eq!(run(&mut notebook, LINES).await?, [BREAD]);
    Ok(())
}

/// The tick that outlives its dinner: with an item that is the food, next
/// week's pancakes put the flour on the list already ticked.
#[dialog_common::test]
async fn it_leaves_a_stale_tick_when_an_item_is_the_food() -> Result<()> {
    let mut notebook = kitchen(FOOD).await?;
    run(&mut notebook, "(:grocery/toggle! {:item food:flour})").await?;
    run(
        &mut notebook,
        "(retract (dinner:1 :dinner/cook recipe:pancakes))",
    )
    .await?;
    assert_eq!(
        run(&mut notebook, "(select (food:flour :grocery/done ?done))").await?,
        ["(food:flour :grocery/done true)"]
    );
    run(
        &mut notebook,
        "(assert (dinner:2 :dinner/cook recipe:pancakes))",
    )
    .await?;
    assert_eq!(needed(&mut notebook).await?, all([false, true, false]));
    Ok(())
}

/// The rules Bob keeps: an item is one dinner's need of one food, so the
/// same three lines are on the list, a tick is the need's, and next
/// week's pancakes put the flour on the list not done.
#[dialog_common::test]
async fn it_ticks_a_dinners_need_and_not_the_food() -> Result<()> {
    let mut notebook = kitchen(NEED).await?;
    assert_eq!(needed(&mut notebook).await?, all([false, false, false]));
    let first = flour(&mut notebook).await?;
    assert!(first.starts_with("id:"), "{first}");
    run(
        &mut notebook,
        &format!("(:grocery/toggle! {{:item {first}}})"),
    )
    .await?;
    assert_eq!(needed(&mut notebook).await?, all([false, true, false]));

    run(
        &mut notebook,
        "(retract (dinner:1 :dinner/cook recipe:pancakes))",
    )
    .await?;
    assert_eq!(run(&mut notebook, LINES).await?, [BREAD]);
    run(
        &mut notebook,
        "(assert (dinner:2 :dinner/cook recipe:pancakes))",
    )
    .await?;
    assert_eq!(needed(&mut notebook).await?, all([false, false, false]));
    assert_ne!(flour(&mut notebook).await?, first);
    assert_eq!(
        run(&mut notebook, "(select (food:flour :grocery/done ?done))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// The list's clear cannot take a derived line off the list: it takes the
/// tick back, and the flour is on the list again, not done.
#[dialog_common::test]
async fn it_cannot_clear_a_need_with_the_lists_own_effect() -> Result<()> {
    let mut notebook = kitchen(NEED).await?;
    run(&mut notebook, CLEAR).await?;
    let item = flour(&mut notebook).await?;
    run(
        &mut notebook,
        &format!("(:grocery/toggle! {{:item {item}}})"),
    )
    .await?;
    run(&mut notebook, "(:grocery/clear! {:shop shop:market})").await?;
    assert_eq!(needed(&mut notebook).await?, all([false, false, false]));
    Ok(())
}

/// The names of the rules `text` defines, in the order it writes them.
async fn rules(text: &str) -> Result<Vec<String>> {
    let checked = driven::check(&Analyzer::new()?, text).await?;
    assert_eq!(checked.refusals().count(), 0, "{text}");
    let named = checked.steps().iter().filter_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this().to_string()),
        _ => None,
    });
    Ok(named.collect())
}

/// The whole chapter on one repository, in the order Bob does it. A rule
/// written again is another rule, so each change retracts the old rule by
/// its name: the food rules for the need rules, and the rule that makes a
/// need for the one that leaves out what is got.
#[dialog_common::test]
async fn it_changes_a_rule_by_uninstalling_the_old_one() -> Result<()> {
    let before = format!("{LIST} {CLEAR} {RECIPES}");
    let known = rules(&before).await?;
    let mut notebook = kitchen(&format!("{CLEAR} {FOOD}")).await?;
    assert_eq!(flour(&mut notebook).await?, "food:flour");

    // Written beside the food rules, the need rules give a second line
    // for each food.
    let food: Vec<String> = (rules(&format!("{before} {FOOD}")).await?.into_iter())
        .filter(|name| !known.contains(name))
        .collect();
    assert_eq!(food, [FOOD_NAME_IS, FOOD_SHOP_IS]);
    // The one that gives the name too shows the line that takes the first
    // back. Both shop rules say the same shop, so nothing is said of those.
    let (_, said) = notebook.submit(NEED).await?;
    let line = format!("`(uninstall {FOOD_NAME_IS})`");
    assert!(
        matches!(said.as_slice(), [said] if said.message.contains(&line)),
        "{said:?}"
    );
    assert_eq!(run(&mut notebook, LINES).await?.len(), 7);
    run(
        &mut notebook,
        &format!("(uninstall {FOOD_NAME_IS})\n(uninstall {FOOD_SHOP_IS})"),
    )
    .await?;
    assert_eq!(needed(&mut notebook).await?, all([false, false, false]));
    let item = flour(&mut notebook).await?;
    assert!(item.starts_with("id:"), "{item}");

    // The rule that makes a need, replaced by the one with `unless`.
    let need = (rules(&format!("{before} {NEED}")).await?.into_iter())
        .find(|name| !known.contains(name))
        .context("the need rule")?;
    assert_eq!(need, NEED_IS);
    let closed = "entity-from ?item))";
    let start = NEED.find("; One dinner").context("the first rule")?;
    let end = NEED.find(closed).context("its end")? + closed.len();
    let mended = NEED[start..end].replace(closed, &format!("entity-from ?item)\n  {UNLESS})"));
    run(
        &mut notebook,
        &format!("{GOT}\n(uninstall {NEED_IS})\n{mended}"),
    )
    .await?;
    assert_eq!(needed(&mut notebook).await?, all([false, false, false]));
    run(
        &mut notebook,
        &format!("(:grocery/toggle! {{:item {item}}})"),
    )
    .await?;
    run(&mut notebook, "(:grocery/clear! {:shop shop:market})").await?;
    assert_eq!(
        needed(&mut notebook).await?,
        [("Eggs".to_string(), false), ("Milk".to_string(), false)]
    );
    Ok(())
}

/// A second effect on the same command marks the need as got, and the
/// rule that makes a need leaves out what is got: the flour is off the
/// list, the eggs and the milk stay, and so does the bread.
#[dialog_common::test]
async fn it_clears_a_need_that_is_got() -> Result<()> {
    let closed = "entity-from ?item))";
    assert!(NEED.contains(closed));
    let rules = NEED.replace(closed, &format!("entity-from ?item)\n  {UNLESS})"));
    let mut notebook = kitchen(&format!("{CLEAR} {GOT} {rules}")).await?;
    assert_eq!(needed(&mut notebook).await?, all([false, false, false]));
    let item = flour(&mut notebook).await?;
    run(
        &mut notebook,
        &format!("(:grocery/toggle! {{:item {item}}})"),
    )
    .await?;
    run(&mut notebook, "(:grocery/clear! {:shop shop:market})").await?;

    let rows = run(&mut notebook, LINES).await?;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(rows.iter().any(|row| row == BREAD), "{rows:?}");
    assert!(rows.iter().any(|row| row.contains(r#":name "Eggs""#)));
    assert!(rows.iter().any(|row| row.contains(r#":name "Milk""#)));
    assert_eq!(
        run(
            &mut notebook,
            &format!("(select ({item} :grocery/got ?got))")
        )
        .await?,
        [format!("({item} :grocery/got true)")]
    );
    Ok(())
}
