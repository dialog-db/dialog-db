//! One relation read two ways: as the entry at key `b` of a keyed
//! collection, `(?l :list/item* {"b" ?r})`, and by its name,
//! `(?l :item/b* ?r)`, the relation `xyz.list.item/b` both spell. An
//! entry written at the key, a member a rule concludes by the name and
//! an entry a rule concludes into the collection at the key are all of
//! it: every reader answers the three, a select, a concept and a view,
//! by the key, by any key and by the name. Unstarred, the readers elect
//! one and the same.

use anyhow::Result;
use dialog_html::StringHost;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The collection, the relation named into it, the concepts reading it
/// by key, by any key and by name, a written entry at `b`, and the rules
/// concluding a member by the name and an entry at the key.
const STARRED: &str = r#"
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:item/b* entity) :xyz.list.item/b)
(claim (:todo/title text) :xyz.todo/title)
(concept (?l :list/second* {:member ?r})
  (?l :list/item* {"b" ?r}))
(concept (?l :list/keyed* {:key ?k :member ?r})
  (?l :list/item* {?k ?r}))
(concept (?l :list/named* {:member ?r})
  (?l :item/b* ?r))
(assert (list:todos :list/item* {"b" todo:a}))
(assert (todo:z :todo/title "z"))
(assert (todo:c :todo/title "c"))
(deduce (list:todos :item/b* ?t)
  (?t :todo/title "z"))
(deduce (list:todos :list/item* {"b" ?t})
  (?t :todo/title "c"))
"#;

async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (answers, diagnostics) = notebook.submit(select).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(answers)
}

/// The members a row names, `todo:…`, sorted.
fn members(rows: &[String]) -> Vec<String> {
    let mut members: Vec<String> = rows
        .iter()
        .flat_map(|row| row.split_whitespace())
        .filter(|word| word.starts_with("todo:"))
        .map(|word| word.trim_end_matches(['}', ')']).to_string())
        .collect();
    members.sort();
    members
}

/// Every reader of the starred relation, a select and a concept, by the
/// key, by any key and by the name, answers the written entry, the
/// member concluded by the name and the entry concluded at the key.
#[dialog_common::test]
async fn every_reader_of_an_entry_read_by_key_and_by_name_answers_the_union() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    answers(&mut notebook, STARRED).await?;
    let all = ["todo:a", "todo:c", "todo:z"];
    for select in [
        r#"(select (list:todos :list/item* {"b" ?r}))"#,
        "(select (list:todos :item/b* ?r))",
        "(select (?l :list/second* {:member ?r}))",
        "(select (?l :list/keyed* {:key ?k :member ?r}))",
        "(select (?l :list/named* {:member ?r}))",
    ] {
        assert_eq!(
            members(&answers(&mut notebook, select).await?),
            all,
            "{select} answers the written entry and both concluded ones"
        );
    }
    let keyed = answers(&mut notebook, "(select (?l :list/keyed* {:key ?k :member ?r}))").await?;
    assert!(
        keyed.iter().all(|row| row.contains(r#":key "b""#)),
        "each under its key: {keyed:?}"
    );
    Ok(())
}

/// A view of the concept reading the collection at every key shows the
/// three, and the member a rule concludes by name comes and goes with
/// its premise as the page kept live follows it.
#[dialog_common::test]
async fn a_view_of_an_entry_read_by_key_follows_a_member_concluded_by_name() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    answers(&mut notebook, STARRED).await?;
    answers(
        &mut notebook,
        r#"(claim (:list/shown {:html any}) :xyz.list/shown)
           (claim (:list/name text) :xyz.list/name)
           (assert (list:todos :list/name "to-dos"))
           (view (?l :list/shown {:html ?p})
             (?l :list/name _)
             (?l :list/keyed* {:key ?k :member ?r})
             (?p = [:ul ... #{[:li ?r]}]))"#,
    )
    .await?;
    const SHOWN: &str = "(select (list:todos :list/shown {:html ?p}))";
    let mut page = notebook.page(SHOWN, StringHost::default()).await?;
    notebook.frame(&mut page).await?;
    let count = |html: &str| html.matches("<li>").count();
    assert_eq!(count(&page.html.host().html()), 3, "{}", page.html.host().html());
    answers(&mut notebook, r#"(retract (todo:z :todo/title "z"))"#).await?;
    notebook.frame(&mut page).await?;
    assert_eq!(count(&page.html.host().html()), 2, "{}", page.html.host().html());
    let mut fresh = notebook.page(SHOWN, StringHost::default()).await?;
    notebook.frame(&mut fresh).await?;
    assert_eq!(page.html.host().html(), fresh.html.host().html());
    Ok(())
}

/// Unstarred, the relation holds one member a list: a select by the
/// key, a select by the name and the concepts reading it each way elect
/// one, the same one.
#[dialog_common::test]
async fn every_reader_of_an_unstarred_entry_read_by_key_and_by_name_elects_one() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    answers(
        &mut notebook,
        r#"(claim (:list/lead {text entity}) {:the :xyz.list.lead :cardinality :one})
           (claim (:lead/b entity) {:the :xyz.list.lead/b :cardinality :one})
           (claim (:todo/title text) :xyz.todo/title)
           (concept (?l :list/second* {:member ?r})
             (?l :list/lead {"b" ?r}))
           (concept (?l :list/named* {:member ?r})
             (?l :lead/b ?r))
           (assert (list:todos :list/lead {"b" todo:a}))
           (assert (todo:z :todo/title "z"))
           (assert (todo:c :todo/title "c"))
           (deduce (list:todos :lead/b ?t)
             (?t :todo/title "z"))
           (deduce (list:todos :list/lead {"b" ?t})
             (?t :todo/title "c"))"#,
    )
    .await?;
    let mut elected = Vec::new();
    for select in [
        r#"(select (list:todos :list/lead {"b" ?r}))"#,
        "(select (list:todos :lead/b ?r))",
        "(select (?l :list/second* {:member ?r}))",
        "(select (?l :list/named* {:member ?r}))",
    ] {
        let members = members(&answers(&mut notebook, select).await?);
        assert_eq!(members.len(), 1, "{select} elects one: {members:?}");
        elected.push((select, members));
    }
    for (select, members) in &elected {
        assert_eq!(members, &elected[0].1, "{select} elects what {} does", elected[0].0);
    }
    Ok(())
}
