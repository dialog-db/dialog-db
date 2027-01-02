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
(concept :list/item :the xyz.list.item :as {text entity})
(concept :todo/title :the xyz.todo/title :as text)
(rule (deduce (list:todos :list/item* {?title ?t}))
  (?t :todo/title ?title))

(concept :list/keyed :the xyz.list/keyed :as {:key text :member entity})
(rule (deduce (?l :list/keyed* {:key ?k :member ?r}))
  (?l :list/item* {?k ?r}))
(concept :list/second :the xyz.list/second :as {:member entity})
(rule (deduce (?l :list/second* {:member ?r}))
  (?l :list/item* {"b" ?r}))
(concept :list/span :the xyz.list/span :as {:key text})
(rule (deduce (?l :list/span* {:key ?k}))
  (?l :list/item* {?k ?r})
  ("a" <= ?k)
  (?k < "c"))

(concept :todo/listed :the xyz.todo/listed :as text)
(rule (deduce (?r :todo/listed* ?k))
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
            r#"(list:todos :list/keyed* {:key "a" :member todo:a})"#,
            r#"(list:todos :list/keyed* {:key "b" :member todo:b})"#,
            r#"(list:todos :list/keyed* {:key "c" :member todo:c})"#,
        ]
    );
    assert_eq!(
        answers(&mut notebook, "(select (?r :todo/listed* ?k))").await?,
        [
            r#"(todo:a :todo/listed* "a")"#,
            r#"(todo:b :todo/listed* "b")"#,
            r#"(todo:c :todo/listed* "c")"#,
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
        [r#"(list:todos :list/second* {:member todo:b})"#]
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
            r#"(list:todos :list/span* {:key "a"})"#,
            r#"(list:todos :list/span* {:key "b"})"#,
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
            r#"(concept :list/lead :the xyz.list.lead :as {text entity})
               (concept :todo/title :the xyz.todo/title :as text)
               (deduce {:when #{(todo:b :todo/title "b")}
                        :assert #{(list:todos :list/lead {"b" todo:b})}})
               (concept :list/led :the xyz.list/led :as {:key text :member entity})
               (rule (deduce (?l :list/led* {:key ?k :member ?r}))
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
            r#"(list:todos :list/led* {:key "a" :member todo:a})"#,
            r#"(list:todos :list/led* {:key "b" :member todo:b})"#,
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
            r#"(concept :list/next :the xyz.list/next :as entity)
               (rule (deduce (?after :list/item* {?k ?r}))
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
            r#"(list:last :list/keyed* {:key "a" :member todo:a})"#,
            r#"(list:last :list/keyed* {:key "b" :member todo:b})"#,
            r#"(list:last :list/keyed* {:key "c" :member todo:c})"#,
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
            r#"(concept :list/next :the xyz.list/next :as entity)
               (rule (deduce (?after :list/item* {"b" ?r}))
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
        [r#"(list:last :list/keyed* {:key "b" :member todo:b})"#]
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
            r#"(concept :list/shown :the xyz.list/shown :as {:html any})
               (concept :list/name :the xyz.list/name :as text)
               (assert (list:todos :list/name "to-dos"))
               (view/html (?l :list/shown [:ol ... (distinct [:li ?k])])
                 (?l :list/name _)
                 (?l :list/span* {:key ?k}))"#,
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

/// The entity of the one stored rule deriving into `on`, read from the
/// `dialog.rule/derives` index.
async fn rule_deriving(notebook: &mut Notebook, on: &str) -> Result<String> {
    let rows = answers(
        notebook,
        &format!(
            "(concept :rule/derives :the dialog.rule/derives :as entity)
             (select (?r :rule/derives {on}))"
        ),
    )
    .await?;
    let [row] = <[String; 1]>::try_from(rows)
        .map_err(|rows| anyhow::anyhow!("one rule derives {on}: {rows:?}"))?;
    row.split_whitespace()
        .map(|word| word.trim_start_matches('('))
        .find(|word| word.starts_with("deduce:"))
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("a rule entity in {row}"))
}

/// A view of the concept kept live while the rule concluding the list's
/// entries is installed and then retracted: the concluded rows come with
/// the rule and go with it, and the page kept is the page drawn afresh.
#[dialog_common::test]
async fn a_view_of_a_keyed_read_follows_the_concluding_rule_coming_and_going() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(concept :list/item :the xyz.list.item :as {text entity})
               (concept :todo/title :the xyz.todo/title :as text)
               (concept :list/keyed :the xyz.list/keyed :as {:key text :member entity})
               (rule (deduce (?l :list/keyed* {:key ?k :member ?r}))
                 (?l :list/item* {?k ?r}))
               (concept :list/shown :the xyz.list/shown :as {:html any})
               (concept :list/name :the xyz.list/name :as text)
               (assert (list:todos :list/name "to-dos"))
               (assert (list:todos :list/item* {"a" todo:a}))
               (assert (todo:b :todo/title "b"))
               (view/html (?l :list/shown [:ol ... (distinct [:li ?k])])
                 (?l :list/name _)
                 (?l :list/keyed* {:key ?k}))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    const SHOWN: &str = "(select (list:todos :list/shown {:html ?p}))";
    let mut page = notebook.page(SHOWN, StringHost::default()).await?;
    notebook.frame(&mut page).await?;
    assert_eq!(page.html.host().html(), "<ol><li>a</li></ol>");

    let (_, diagnostics) = notebook
        .submit(
            r#"(rule (deduce (list:todos :list/item* {?title ?t}))
                 (?t :todo/title ?title))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let rule = rule_deriving(&mut notebook, "on:xyz.list.item/_symbol").await?;
    for (change, expected) in [
        (None, "<ol><li>a</li><li>b</li></ol>"),
        (Some(format!("(uninstall {rule})")), "<ol><li>a</li></ol>"),
    ] {
        if let Some(change) = &change {
            let (_, diagnostics) = notebook.submit(change).await?;
            anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
        }
        let edits = notebook.frame(&mut page).await?;
        assert!(!edits.is_empty(), "{change:?} is delivered");
        assert_eq!(page.html.host().html(), expected, "after {change:?}");
        let mut fresh = notebook.page(SHOWN, StringHost::default()).await?;
        notebook.frame(&mut fresh).await?;
        assert_eq!(
            page.html.host().html(),
            fresh.html.host().html(),
            "the kept page is the page drawn afresh after {change:?}"
        );
    }
    Ok(())
}

/// A collection of one member a key, unstarred, holding a written entry
/// and a concluded one at the same key: every reader answers the one
/// entry the key elects, the same from a select and from a concept.
#[dialog_common::test]
async fn a_written_and_a_concluded_entry_at_one_unstarred_key_elect_one() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(concept :list/lead :the xyz.list.lead :as {text entity})
               (concept :todo/title :the xyz.todo/title :as text)
               (concept :list/led :the xyz.list/led :as {:key text :member entity})
               (rule (deduce (?l :list/led* {:key ?k :member ?r}))
                 (?l :list/lead {?k ?r}))
               (assert (list:todos :list/lead {"b" todo:a}))
               (assert (todo:b :todo/title "b"))
               (deduce {:when #{(todo:b :todo/title "b")}
                        :assert #{(list:todos :list/lead {"b" todo:b})}})"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let selected = answers(&mut notebook, "(select (list:todos :list/lead {\"b\" ?r}))").await?;
    let concept = answers(
        &mut notebook,
        "(select (?l :list/led* {:key ?k :member ?r}))",
    )
    .await?;
    assert_eq!(selected.len(), 1, "one entry at the key: {selected:?}");
    assert_eq!(concept.len(), 1, "one entry at the key: {concept:?}");
    let member = |row: &str| {
        row.split_whitespace()
            .find(|word| word.starts_with("todo:"))
            .map(|word| word.trim_end_matches(['}', ')']).to_string())
    };
    assert_eq!(
        member(&selected[0]),
        member(&concept[0]),
        "a select and a concept elect the same entry: {selected:?} {concept:?}"
    );
    Ok(())
}

/// Keys a rule concludes that are odd as names, an empty one, a digit, one
/// with a space, one with a slash and one beginning in uppercase, as a
/// position's name does: a concept reading the list at every
/// key answers each entry a select of the list answers, no more and no
/// fewer, and neither read fails.
#[dialog_common::test]
async fn a_rule_reads_concluded_entries_at_odd_keys_as_a_select_does() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(concept :list/item :the xyz.list.item :as {text entity})
               (concept :todo/title :the xyz.todo/title :as text)
               (concept :list/keyed :the xyz.list/keyed :as {:key text :member entity})
               (rule (deduce (?l :list/keyed* {:key ?k :member ?r}))
                 (?l :list/item* {?k ?r}))
               (rule (deduce (list:todos :list/item* {?title ?t}))
                 (?t :todo/title ?title))
               (assert (todo:e :todo/title ""))
               (assert (todo:d :todo/title "1"))
               (assert (todo:s :todo/title "a b"))
               (assert (todo:x :todo/title "x/y"))
               (assert (todo:u :todo/title "Upper"))
               (assert (todo:p :todo/title "plain"))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let members = |rows: &[String]| {
        let mut members: Vec<String> = rows
            .iter()
            .filter_map(|row| {
                row.split_whitespace()
                    .rev()
                    .find(|word| word.starts_with("todo:"))
                    .map(|word| word.trim_end_matches(['}', ')']).to_string())
            })
            .collect();
        members.sort();
        members
    };
    let selected = answers(&mut notebook, "(select (?l :list/item* {?k ?r}))").await?;
    let concept = answers(
        &mut notebook,
        "(select (?l :list/keyed* {:key ?k :member ?r}))",
    )
    .await?;
    for member in ["todo:p", "todo:u"] {
        assert!(
            members(&concept).contains(&member.to_string()),
            "{member} is read: {concept:?}"
        );
    }
    assert_eq!(
        members(&concept),
        members(&selected),
        "a concept and a select read the same entries: {concept:?} {selected:?}"
    );
    Ok(())
}

/// A positional collection whose members a rule places, each at the
/// position `position` makes: a concept reading it at every
/// position answers each member a select of the collection answers, at
/// the same position.
#[dialog_common::test]
async fn a_rule_reads_the_members_another_rule_places_in_a_positional_collection() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(concept :list/item :the xyz.list.item :as {position entity})
               (concept :todo/on :the xyz.todo/on :as entity)
               (concept :list/placed :the xyz.list/placed :as {:at text :member entity})
               (rule (deduce (?l :list/placed* {:at ?at :member ?r}))
                 (?l :list/item* {?at ?r}))
               (rule (deduce (?l :list/item* {?at ?t}))
                 (?t :todo/on ?l)
                 ({:member ?t :after "" :before ""} position ?at))
               (assert (todo:a :todo/on list:todos))
               (assert (todo:b :todo/on list:todos))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let selected = answers(&mut notebook, "(select (?l :list/item* {?at ?r}))").await?;
    let concept = answers(
        &mut notebook,
        "(select (?l :list/placed* {:at ?at :member ?r}))",
    )
    .await?;
    assert_eq!(selected.len(), 2, "both members are placed: {selected:?}");
    assert_eq!(concept.len(), 2, "the concept reads both: {concept:?}");
    let placed = |rows: &[String]| {
        let mut placed: Vec<(String, String)> = rows
            .iter()
            .filter_map(|row| {
                let member = row
                    .split_whitespace()
                    .find(|word| word.starts_with("todo:"))?
                    .trim_end_matches(['}', ')'])
                    .to_string();
                // A concept spells the position as a quoted value, a
                // select of the collection as the entry's label.
                let at = match row.split('"').nth(1) {
                    Some(at) => at.to_string(),
                    None => row
                        .split_whitespace()
                        .find(|word| word.ends_with(':') && !word.contains("list"))?
                        .trim_end_matches(':')
                        .to_string(),
                };
                Some((member, at))
            })
            .collect();
        placed.sort();
        placed
    };
    assert_eq!(
        placed(&concept),
        placed(&selected),
        "a concept and a select read each member at one position: {concept:?} {selected:?}"
    );
    Ok(())
}
