//! A rule kept in the memory of the program that defines it and nowhere
//! else says so where it is defined (#2041).

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(claim :list/name :the app.list/name :as text)
    (claim :list/item* :the app.list/item :as entity)
    (claim :list/card :the app.list/card :as any)
    (claim :list/page :the app.list/page :as any)";

/// What the check of `definitions` says that is no refusal, in order.
async fn said(definitions: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{CLAIMS} {definitions}")).await?;
    Ok(said.into_iter().map(|said| said.message).collect())
}

/// Each says which rule it is, what keeps it from being stored, where it
/// answers and, where a premise may fold instead, how.
#[dialog_common::test]
async fn it_says_which_rule_is_not_stored_and_why() -> Result<()> {
    let where_it_answers = ", and such a rule is not stored yet. It answers in this program \
        until it stops. Another device finds nothing of what it concludes, and neither does \
        this one after a restart, until the rule is defined there again";
    let instead = |fold: &str| {
        format!(
            ". Where all it folds is one relation, fold in a premise, `(?of :relation* {fold})`, \
             and conclude the variable: that rule is stored"
        )
    };
    for (rule, because, instead) in [
        (
            "(assert (?l :list/card {:name ?n :items (count ?i)}) (?l :list/name ?n) (?l :list/item* ?i))",
            "its value holds a count beside other parts",
            instead("(count ?n)"),
        ),
        (
            "(assert (?l :list/card {:name ?n :items (distinct ?i)}) (?l :list/name ?n) (?l :list/item* ?i))",
            "its value holds a set of what it matches",
            instead("(distinct ?all)"),
        ),
        (
            "(assert (?l :list/card {:name ?n :items [... #{?i}]}) (?l :list/name ?n) (?l :list/item* ?i))",
            "its value holds a list with an item for each match",
            String::new(),
        ),
        (
            "(view/html (?l :list/page [:p ?n]) (?l :list/name ?n))
             (assert (?l :list/card {:shown ?page}) (?l :list/page {:html ?page}))",
            "it reads a view, or a rule that is not stored",
            String::new(),
        ),
    ] {
        assert_eq!(
            said(rule).await?,
            [format!(
                "this rule of app.list/card is not stored: {because}{where_it_answers}{instead}"
            )],
            "{rule}"
        );
    }
    Ok(())
}

/// A rule that is stored, one that folds in a premise among them, and a
/// view, which each program defines when it starts, are told nothing.
#[dialog_common::test]
async fn it_says_nothing_of_a_stored_rule_or_a_view() -> Result<()> {
    for rule in [
        "(assert (?l :list/card {:name ?n}) (?l :list/name ?n))",
        "(assert (?l :list/card (count ?i)) (?l :list/item* ?i))",
        "(assert (?l :list/card {:name ?n :items ?many}) (?l :list/name ?n) (?l :list/item* (count ?many)))",
        "(assert (?l :list/card {:name ?n :items ?all}) (?l :list/name ?n) (?l :list/item* (distinct ?all)))",
        "(view/html (?l :list/page [:ul ... #{[:li ?i]}]) (?l :list/name _) (?l :list/item* ?i))",
    ] {
        assert_eq!(said(rule).await?, [] as [String; 0], "{rule}");
    }
    Ok(())
}

/// The premise the warning gives makes the rule one another device finds,
/// with the rows the rule it replaces gives here, an empty list's too.
#[dialog_common::test]
async fn it_answers_elsewhere_by_the_premise_it_is_told_of() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{CLAIMS} (claim :list/kept :the app.list/kept :as any)
             (assert (l:1 :list/name \"Shop\")) (assert (l:2 :list/name \"Home\"))
             (assert (l:1 :list/item* i:1)) (assert (l:1 :list/item* i:2))
             (assert (?l :list/card {{:name ?n :items (count ?i)}})
               (?l :list/name ?n) (?l :list/item* ?i))
             (assert (?l :list/kept {{:name ?n :items ?many}})
               (?l :list/name ?n) (?l :list/item* (count ?many)))"
        ))
        .await?;
    const ROWS: [&str; 2] = [r#"{:items 2 :name "Shop"}"#, r#"{:items 0 :name "Home"}"#];
    let (kept, _) = notebook.submit("(select (?l :list/kept ?card))").await?;
    assert_eq!(
        kept,
        [
            format!("(l:1 :list/kept {})", ROWS[0]),
            format!("(l:2 :list/kept {})", ROWS[1]),
        ]
    );
    let (card, _) = notebook
        .submit("(select (?l :list/card {:items ?items}))")
        .await?;
    assert_eq!(card.len(), 2, "{card:?}");

    // Another program over the same branch, which has read no document.
    let mut other = Notebook::on(notebook.operator.clone(), notebook.branch.clone())?;
    let ask = async |notebook: &mut Notebook, relation: &str| -> Result<Vec<String>> {
        let text = format!(
            "{CLAIMS} (claim :list/kept :the app.list/kept :as any)
             (select (?l :list/{relation} ?card))"
        );
        Ok(notebook.submit(&text).await?.0)
    };
    assert_eq!(ask(&mut other, "kept").await?, kept);
    assert_eq!(ask(&mut other, "card").await?, [] as [String; 0]);
    Ok(())
}
