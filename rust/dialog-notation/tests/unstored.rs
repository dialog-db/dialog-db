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
    (claim :list/page :the app.list/page :as any)
    (claim :list/n :the app.list/n :as any)
    (claim :list/note* :the app.list/note :as any)
    (claim :todo/list :the app.todo/list :as entity)";

/// What the check of `definitions` says that is no refusal, in order.
async fn said(definitions: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{CLAIMS} {definitions}")).await?;
    Ok(said.into_iter().map(|said| said.message).collect())
}

const COUNT: &str = "its value holds a count inside a record or a list";
const SET: &str = "its value holds a set of what it matches inside a record or a list";
const LIST: &str = "its value holds a list with an item for each match";

/// Each says which rule it is, everything that keeps it from being stored,
/// where it answers and, where a premise may fold all of it instead, how.
#[dialog_common::test]
async fn it_says_which_rule_is_not_stored_and_why() -> Result<()> {
    let named = "(?l :list/name ?n) (?l :list/item* ?i)";
    let page = "(view/html (?l :list/page [:p ?n]) (?l :list/name ?n))";
    let reads_page = "it reads app.list/page, which is not stored";
    let count = "(assert (?l :list/card {:name ?n :items (count ?i)}) (?l :list/name ?n) (?l :list/item* ?i))";
    for (rules, because, folds) in [
        (count.to_string(), vec![COUNT], vec!["count"]),
        (
            "(assert (?l :list/card {:items (count ?i)}) (?l :list/name _) (?l :list/item* ?i))".into(),
            vec![COUNT],
            vec!["count"],
        ),
        (
            format!("(assert (?l :list/card {{:name ?n :items (distinct ?i)}}) {named})"),
            vec![SET],
            vec!["distinct"],
        ),
        (
            format!("(assert (?l :list/card {{:n (count ?i) :all (distinct ?i)}}) {named})"),
            vec![COUNT, SET],
            vec!["count", "distinct"],
        ),
        (
            format!("(assert (?l :list/card {{:name ?n :items [... #{{?i}}]}}) {named})"),
            vec![LIST],
            vec![],
        ),
        (
            format!("(assert (?l :list/card {{:n (count ?i) :items [... #{{?i}}]}}) {named})"),
            vec![COUNT, LIST],
            vec![],
        ),
        // What is counted is a subject, or is read by a second premise: no
        // one premise of the list folds it.
        (
            "(assert (?l :list/card {:name ?n :todos (count ?t)}) (?l :list/name ?n) (?t :todo/list ?l))".into(),
            vec![COUNT],
            vec![],
        ),
        (
            format!("(assert (?l :list/card {{:name ?n :items (count ?i)}}) {named} (?i :list/name _))"),
            vec![COUNT],
            vec![],
        ),
        // Of the values a claim takes, those of one type.
        (
            "(assert (?l :list/card {:name ?n :items (count ?i)}) (?l :list/name ?n) (?l :list/note* (text ?i)))".into(),
            vec![COUNT],
            vec![],
        ),
        (
            "(assert (?l :list/card {:name ?n :items (count ?i)}) (?l :list/name ?n) (?l :list/note* ?i))".into(),
            vec![COUNT],
            vec!["count"],
        ),
        // The last value alone, or those of one layer.
        (
            "(assert (?l :list/card {:name ?n :items (count ?i)}) (?l :list/name ?n) (?l :list/item ?i))".into(),
            vec![COUNT],
            vec![],
        ),
        (
            "(assert (?l :list/card {:items (count ?i)}) (?l :list/name _) (?l :list/item* ?i :in :session))".into(),
            vec![COUNT],
            vec![],
        ),
        // What another rule holds is not said to be this one's.
        (
            format!("{page} (assert (?l :list/card {{:shown ?page}}) (?l :list/page {{:html ?page}}))"),
            vec![reads_page],
            vec![],
        ),
        (
            "(view/html (?l :list/page [:ul ... #{[:li ?i]}]) (?l :list/name _) (?l :list/item* ?i))
             (assert (?l :list/card {:shown ?page}) (?l :list/page {:html ?page}))".into(),
            vec![reads_page],
            vec![],
        ),
        (
            format!("{page} (assert (?l :list/card {{:n (count ?i) :shown ?page}}) (?l :list/page {{:html ?page}}) (?l :list/item* ?i))"),
            vec![COUNT, reads_page],
            vec![],
        ),
    ] {
        assert_eq!(said(&rules).await?, [warning("card", &because, &folds)], "{rules}");
    }
    let both = format!("{count} (assert (?l :list/n {{:many ?k}}) (?l :list/card {{:items ?k}}))");
    assert_eq!(
        said(&both).await?,
        [
            warning("card", &[COUNT], &["count"]),
            warning("n", &["it reads app.list/card, which is not stored"], &[]),
        ]
    );
    Ok(())
}

/// The warning of the rule of `:list/<name>`.
fn warning(name: &str, because: &[&str], folds: &[&str]) -> String {
    let mut said = format!(
        "this rule of app.list/{name} is not stored: {}. It answers in this program until it \
         stops. Another device finds nothing of what it concludes, and neither does this one \
         after a restart, until the rule is defined there again",
        because.join(", and ")
    );
    if !folds.is_empty() {
        let shown: Vec<&str> = (folds.iter())
            .map(|word| if *word == "count" { "?many" } else { "?all" })
            .collect();
        let folds: Vec<String> = (folds.iter().zip(&shown))
            .map(|(word, shown)| format!("`(?of :relation* ({word} {shown}))`"))
            .collect();
        said.push_str(&format!(
            ". Fold in the premise that reads the values instead, {}, and show {} in the \
             record: that rule is stored",
            folds.join(" and "),
            shown.join(" and ")
        ));
    }
    said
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
             (claim :list/both :the app.list/both :as any)
             (claim :list/two :the app.list/two :as any)
             (assert (l:1 :list/name \"Shop\")) (assert (l:2 :list/name \"Home\"))
             (assert (l:1 :list/item* i:1)) (assert (l:1 :list/item* i:2))
             (assert (?l :list/card {{:name ?n :items (count ?i)}})
               (?l :list/name ?n) (?l :list/item* ?i))
             (assert (?l :list/kept {{:name ?n :items ?many}})
               (?l :list/name ?n) (?l :list/item* (count ?many)))
             (assert (?l :list/both {{:all (distinct ?i) :n (count ?i)}})
               (?l :list/name ?n) (?l :list/item* ?i))
             (assert (?l :list/two {{:all ?all :n ?many}}) (?l :list/name ?n)
               (?l :list/item* (count ?many)) (?l :list/item* (distinct ?all)))"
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

    let (both, _) = notebook.submit("(select (?l :list/both ?card))").await?;
    let (two, _) = notebook.submit("(select (?l :list/two ?card))").await?;
    assert_eq!(both.len(), 2, "{both:?}");
    assert_eq!(
        two,
        both.iter()
            .map(|row| row.replace("both", "two"))
            .collect::<Vec<_>>()
    );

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
