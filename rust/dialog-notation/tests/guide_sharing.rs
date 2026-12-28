//! The examples of the guide's chapter on sharing the list
//! (`guide/src/sharing.md`): what a pull brings to Alice's replica, and
//! what two people's changes come to once each has pulled the other's.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::{Analyzer, Error, apply, check_on};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What names the app's relations: the claims.
const CLAIMS: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/tag :the demo.grocery/tag :as text)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/add :the demo.grocery/add :as {:name text :shop entity})
"#;

/// The rule and the effects, which Bob's phone alone is given as text.
const RULES: &str = r#"
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source ?ticked :fallback false} coalesce ?done))

(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (?item :grocery/name ?name :grocery/shop ?shop :grocery/done false)))
"#;

const LIST: &str = r#"
(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:3 :grocery/name "Rye bread" :grocery/shop shop:bakery :grocery/done false))
(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery :grocery/done false))
"#;

const LINES: &str = "(select (?item :grocery/item ?line))";
const BREAD: &str = r#"(item:3 :grocery/item {:done false :name "Rye bread" :shop "Bakery"})"#;
const BOUGHT: &str = r#"(item:3 :grocery/item {:done true :name "Rye bread" :shop "Bakery"})"#;
const FLOUR: &str = r#"(item:4 :grocery/item {:done false :name "Flour" :shop "Bakery"})"#;
const BUTTER: &str = "(id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq :grocery/item \
                      {:done false :name \"Butter\" :shop \"Market\"})";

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

/// Bob's replica with the app and the list, and Alice's, which read the
/// claims and holds nothing.
async fn two() -> Result<(Notebook, Notebook)> {
    let (mut bob, mut alice) = Notebook::open_two().await?;
    for text in [CLAIMS, RULES, LIST] {
        run(&mut bob, text).await?;
    }
    run(&mut alice, CLAIMS).await?;
    Ok((bob, alice))
}

/// What arrives: before a pull Alice's replica answers nothing; after it,
/// the facts, the rule that derives the lines and the effect that receives
/// a tap are all there, though her replica was given neither as text.
#[dialog_common::test]
async fn it_brings_the_facts_the_rules_and_the_effects() -> Result<()> {
    let (bob, mut alice) = two().await?;
    assert_eq!(run(&mut alice, LINES).await?, Vec::<String>::new());
    pull(&mut alice, &bob).await?;
    assert_eq!(run(&mut alice, LINES).await?, [BREAD, FLOUR]);
    run(&mut alice, "(:grocery/toggle! {:item item:3})").await?;
    assert_eq!(run(&mut alice, LINES).await?, [BOUGHT, FLOUR]);
    Ok(())
}

/// The claims arrive too: a replica that was given no text at all asks for
/// the lines, and invokes the toggle, by the short names Bob claimed.
#[dialog_common::test]
async fn it_brings_the_claims() -> Result<()> {
    let (mut bob, mut alice) = Notebook::open_two().await?;
    for text in [CLAIMS, RULES, LIST] {
        run(&mut bob, text).await?;
    }
    pull(&mut alice, &bob).await?;
    let mut lines = Vec::new();
    for text in [LINES, "(:grocery/toggle! {:item item:3})", LINES] {
        let mut analyzer = Analyzer::new()?;
        let checked = check_on(&analyzer, &alice.branch, text, &alice.operator).await?;
        let applied = apply(&mut analyzer, &alice.branch, &checked, &alice.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        lines.push(rows);
    }
    assert_eq!(lines, [vec![BREAD, FLOUR], vec![], vec![BOUGHT, FLOUR]]);
    Ok(())
}

/// The views arrive as well, cut down here to their rows: a replica that
/// was given no text asks for the page by the claim Bob stored and is
/// answered its markup. Without the claims of the views' relations the same
/// question is refused there, since nothing says what the short name means.
#[dialog_common::test]
async fn it_brings_the_views_and_names_them_by_their_claims() -> Result<()> {
    let claims = r#"
(concept :grocery/row :the demo.grocery/row :as {:html any})
(concept :shop/list :the demo.shop/list :as {:html any})
(concept :grocery/page :the demo.grocery/page :as {:html any})
"#;
    let views = r#"
(view/html (?item :grocery/row [:li
                                [:input {:type "checkbox" :checked ?done
                                         :onchange (:grocery/toggle! {:item ?item})}]
                                ?name])
  (?item :grocery/item {:name ?name :done ?done}))

(view/html (?shop :shop/list [:section [:h2 ?where] [:ul ... (distinct ?row)]])
  (?shop :shop/name ?where)
  (?item :grocery/shop ?shop)
  (?item :grocery/row {:html ?row}))

(view/html (app:grocery :grocery/page [:main [:h1 "Groceries"] ... (distinct ?list)])
  (?shop :shop/list {:html ?list}))
"#;
    let select = "(select (app:grocery :grocery/page {:html ?page}))";
    for claimed in [false, true] {
        let (mut bob, mut alice) = Notebook::open_two().await?;
        for text in [CLAIMS, RULES, LIST] {
            run(&mut bob, text).await?;
        }
        if claimed {
            run(&mut bob, claims).await?;
        }
        run(&mut bob, views).await?;
        pull(&mut alice, &bob).await?;
        let mut analyzer = Analyzer::new()?;
        let checked = check_on(&analyzer, &alice.branch, select, &alice.operator).await?;
        if !claimed {
            let refused: Vec<_> = checked
                .refusals()
                .filter_map(|said| said.refusal.clone())
                .collect();
            assert!(
                matches!(refused.as_slice(), [Error::Undeclared(..)]),
                "{refused:?}"
            );
            continue;
        }
        let applied = apply(&mut analyzer, &alice.branch, &checked, &alice.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        assert!(
            matches!(rows.as_slice(), [drawn] if drawn.contains("\"Rye bread\"") && drawn.contains("\"Flour\"")),
            "{rows:?}"
        );
    }
    Ok(())
}

/// Two people, one list: Alice ticks the bread while Bob adds butter, and
/// each also adds butter. Once each has pulled the other's, both replicas
/// answer the same three lines, with one butter.
#[dialog_common::test]
async fn it_comes_to_one_list_on_both_replicas() -> Result<()> {
    let (mut bob, mut alice) = two().await?;
    pull(&mut alice, &bob).await?;

    let butter = r#"(:grocery/add! {:name "Butter" :shop shop:market})"#;
    run(&mut alice, "(:grocery/toggle! {:item item:3})").await?;
    run(&mut alice, butter).await?;
    run(&mut bob, butter).await?;
    assert_eq!(run(&mut bob, LINES).await?, [BUTTER, BREAD, FLOUR]);
    assert_eq!(run(&mut alice, LINES).await?, [BUTTER, BOUGHT, FLOUR]);

    pull(&mut bob, &alice).await?;
    pull(&mut alice, &bob).await?;
    let agreed = [BUTTER, BOUGHT, FLOUR];
    assert_eq!(run(&mut bob, LINES).await?, agreed);
    assert_eq!(run(&mut alice, LINES).await?, agreed);
    Ok(())
}
