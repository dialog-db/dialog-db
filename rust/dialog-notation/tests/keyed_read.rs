//! A stored rule reading a keyed collection, `(?l :list/item* {?k ?r})`,
//! sees the entries another stored rule concludes into it beside the
//! ones written there: a concept and a `deduce` alike, by a variable
//! key, a text key and a range of keys, starred and unstarred, through a
//! recursion over the collection, and kept live, an entry coming and
//! going as the concluding rule's premises do.

use anyhow::Result;
use dialog_html::StringHost;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A list whose members a rule concludes, each to-do under its title,
/// and one member written; the concepts and the rule reading it.
const LISTED: &str = r#"
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:todo/title text) :xyz.todo/title)
(deduce (list:todos :list/item* {?title ?t})
  (?t :todo/title ?title))

(concept (?l :list/keyed* {:key ?k :member ?r})
  (?l :list/item* {?k ?r}))
(concept (?l :list/second* {:member ?r})
  (?l :list/item* {"b" ?r}))
(concept (?l :list/span* {:key ?k})
  (?l :list/item* {?k ?r})
  ("a" <= ?k)
  (?k < "c"))

(claim (:todo/listed* text) :xyz.todo/listed)
(deduce (?r :todo/listed* ?k)
  (?l :list/item* {?k ?r}))
"#;

const ROWS: &str = r#"
(assert (list:todos :list/item* {"a" todo:a}))
(assert (todo:b :todo/title "b"))
(assert (todo:c :todo/title "c"))
"#;

async fn listed() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for text in [LISTED, ROWS] {
        let (_, diagnostics) = notebook.submit(text).await?;
        anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    }
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (answers, diagnostics) = notebook.submit(select).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(answers)
}

/// A concept reading the list at every key answers the written member
/// and the concluded ones, each under its key; a `deduce` reading it
/// concludes of each.
#[dialog_common::test]
async fn a_rule_reads_every_entry_another_rule_concludes() -> Result<()> {
    let mut notebook = listed().await?;
    assert_eq!(
        answers(
            &mut notebook,
            "(select (?l :list/keyed* {:key ?k :member ?r}))"
        )
        .await?,
        [
            r#"(concept.list list:todos keyed: {:key "a" :member todo:a})"#,
            r#"(concept.list list:todos keyed: {:key "b" :member todo:b})"#,
            r#"(concept.list list:todos keyed: {:key "c" :member todo:c})"#,
        ]
    );
    assert_eq!(
        answers(&mut notebook, "(select (?r :todo/listed* ?k))").await?,
        [
            r#"(xyz.todo todo:a listed: "a")"#,
            r#"(xyz.todo todo:b listed: "b")"#,
            r#"(xyz.todo todo:c listed: "c")"#,
        ]
    );
    Ok(())
}

/// A concept reading the list at a text key answers the entry under it,
/// concluded as written.
#[dialog_common::test]
async fn a_rule_reads_the_entry_another_rule_concludes_at_a_key() -> Result<()> {
    let mut notebook = listed().await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :list/second* {:member ?r}))").await?,
        [r#"(concept.list list:todos second: {:member todo:b})"#]
    );
    Ok(())
}

/// A concept comparing the key it reads at takes the entries in range,
/// concluded and written alike.
#[dialog_common::test]
async fn a_rule_reads_a_range_of_the_keys_another_rule_concludes() -> Result<()> {
    let mut notebook = listed().await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :list/span* {:key ?k}))").await?,
        [
            r#"(concept.list list:todos span: {:key "a"})"#,
            r#"(concept.list list:todos span: {:key "b"})"#,
        ]
    );
    Ok(())
}

/// A collection of one member a key, unstarred, read by a concept: the
/// entry a rule concludes is read as the written one is.
#[dialog_common::test]
async fn a_rule_reads_an_unstarred_entry_another_rule_concludes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:list/lead {text entity}) {:the :xyz.list.lead :cardinality :one})
               (claim (:todo/title text) :xyz.todo/title)
               (deduce (list:todos :list/lead {"b" todo:b})
                 (todo:b :todo/title "b"))
               (concept (?l :list/led* {:key ?k :member ?r})
                 (?l :list/lead {?k ?r}))
               (assert (list:todos :list/lead {"a" todo:a}))
               (assert (todo:b :todo/title "b"))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        answers(
            &mut notebook,
            "(select (?l :list/led* {:key ?k :member ?r}))"
        )
        .await?,
        [
            r#"(concept.list list:todos led: {:key "a" :member todo:a})"#,
            r#"(concept.list list:todos led: {:key "b" :member todo:b})"#,
        ]
    );
    Ok(())
}

/// A rule reading the list and concluding entries of the list that
/// follows it reads what it concluded, and stops where it concludes
/// nothing new, though the lists follow each other round: the list
/// after next holds every member.
#[dialog_common::test]
async fn a_recursion_through_a_keyed_read_reaches_its_fixpoint() -> Result<()> {
    let mut notebook = listed().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:list/next entity) :xyz.list/next)
               (deduce (?after :list/item* {?k ?r})
                 (?l :list/item* {?k ?r})
                 (?l :list/next ?after))
               (assert (list:todos :list/next list:then))
               (assert (list:then :list/next list:last))
               (assert (list:last :list/next list:todos))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        answers(
            &mut notebook,
            "(select (list:last :list/keyed* {:key ?k :member ?r}))"
        )
        .await?,
        [
            r#"(concept.list list:last keyed: {:key "a" :member todo:a})"#,
            r#"(concept.list list:last keyed: {:key "b" :member todo:b})"#,
            r#"(concept.list list:last keyed: {:key "c" :member todo:c})"#,
        ]
    );
    Ok(())
}

/// The recursion read at a text key: the entry under "b" follows the
/// list on, and the list after next holds it alone of the concluded.
#[dialog_common::test]
async fn a_recursion_through_a_read_at_a_key_reaches_its_fixpoint() -> Result<()> {
    let mut notebook = listed().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:list/next entity) :xyz.list/next)
               (deduce (?after :list/item* {"b" ?r})
                 (?l :list/item* {"b" ?r})
                 (?l :list/next ?after))
               (assert (list:todos :list/next list:then))
               (assert (list:then :list/next list:last))
               (assert (list:last :list/next list:todos))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        answers(
            &mut notebook,
            "(select (list:last :list/keyed* {:key ?k :member ?r}))"
        )
        .await?,
        [r#"(concept.list list:last keyed: {:key "b" :member todo:b})"#]
    );
    Ok(())
}

/// A view of the concept, kept live: a to-do titled in the range is an
/// entry concluded, and a row inserted; retitled out of it, the row is
/// removed; and what the page holds after each frame is what a page
/// drawn afresh holds.
#[dialog_common::test]
async fn a_view_of_a_keyed_read_keeps_the_entries_a_rule_concludes() -> Result<()> {
    let mut notebook = listed().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(claim (:list/shown {:html any}) :xyz.list/shown)
               (claim (:list/name text) :xyz.list/name)
               (assert (list:todos :list/name "to-dos"))
               (view (?l :list/shown {:html ?p})
                 (?l :list/name _)
                 (?l :list/span* {:key ?k})
                 (?p = [:ol ... #{[:li ?k]}]))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    const SHOWN: &str = "(select (list:todos :list/shown {:html ?p}))";
    let mut page = notebook.page(SHOWN, StringHost::default()).await?;
    notebook.frame(&mut page).await?;
    assert_eq!(page.html.host().html(), "<ol><li>a</li><li>b</li></ol>");

    for (change, expected) in [
        (
            r#"(assert (todo:ab :todo/title "ab"))"#,
            "<ol><li>a</li><li>ab</li><li>b</li></ol>",
        ),
        (
            r#"(assert (todo:ab :todo/title "x"))"#,
            "<ol><li>a</li><li>b</li></ol>",
        ),
        (
            r#"(retract (todo:b :todo/title "b"))"#,
            "<ol><li>a</li></ol>",
        ),
    ] {
        let (_, diagnostics) = notebook.submit(change).await?;
        anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
        let edits = notebook.frame(&mut page).await?;
        assert!(!edits.is_empty(), "{change} is delivered");
        assert_eq!(page.html.host().html(), expected, "after {change}");
        let mut fresh = notebook.page(SHOWN, StringHost::default()).await?;
        notebook.frame(&mut fresh).await?;
        assert_eq!(
            page.html.host().html(),
            fresh.html.host().html(),
            "the kept page is the page drawn afresh after {change}"
        );
    }
    Ok(())
}
