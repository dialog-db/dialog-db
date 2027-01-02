//! The conformance of a structured value's two readings
//! (`design/views/differential-subscriptions.md`): the value a select of
//! a shaped rule answers, and the fold of the edits a subscription of it
//! makes as the data changes. After every change, every fixture, the
//! value the edits fold to is the one the rule means, written out by
//! hand where the fixture is small, the one a subscription opened then
//! folds its first frame to, the one the select answers, and the one an
//! oracle puts together from the answers of plain rules, one per part of
//! the shape, each over premises, an identity and an order the test
//! writes by hand (`Level`), with no level, mount or host of the fold in
//! it and nothing of how the shape reads its premises (`Oracle`).
//! A select of a view is answered by the fold, so it is the oracle that
//! checks the fold against something else; one of a list or a record is
//! answered from what the rule is stored as.
//!
//! A view is such a rule, its value markup: it is drawn on a page by the
//! same edits, and after every change the page drawn from them is the
//! page drawn from nothing.

use anyhow::{Context, Result, bail};
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount, RowKey};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::{Shape, Subscription, ValueHost};
use dialog_notation::{Analyzer, Checked, Syntax, parse, stage};
use dialog_repository::Stack;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = accepted(analyzer, text)?;
    analyzer.applied(&checked);
    Ok(checked)
}

/// `text` checked, with nothing of it refused, and not yet landed.
fn accepted(analyzer: &Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {} {:?}", refused.message, refused.path);
    }
    Ok(checked)
}

/// `notebook`'s view `relation` of `subject` kept from no data over the
/// steps, each a `(label, notation)`, and drawn: before the first and
/// after each, its value is what a fresh subscription folds to and what
/// the select answers, and the page drawn from the edits is the page
/// drawn from nothing.
async fn conforms(
    notebook: &str,
    relation: &str,
    subject: &str,
    levels: &'static [Level],
    steps: &[(&str, &str)],
) -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = format!("(select ({subject} {relation} {{:html ?html}}))");
    let mut kept = Kept::open(stack, notebook, &select, levels, &env)
        .await?
        .drawn()?;
    kept.poll().await?;
    kept.conforms("drawn first").await?;
    for (step, text) in steps {
        kept.change(text).await?;
        kept.conforms(step).await?;
    }
    Ok(())
}

/// Items with a title, listed.
const ITEMS: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :item/title :the app.item/title :as text)
(assert (app:main :app/name "main"))
(view/html (app:main :app/list ?html)
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:ul {:class "items"}
             ... (distinct [:li {:data-item ?item} [:span {:class "title"} ?title]])]))
"#;

/// [`ITEMS`] as the test means it: an item's row is told apart by the
/// item, whose title is one value of it.
const ITEM_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    rows("(?item :item/title ?title)", &["item"]),
];

/// No rows, one, several; a row changed, one removed, down to none.
const ITEM_STEPS: [(&str, &str); 6] = [
    ("one row", r#"(assert (item:a :item/title "Milk"))"#),
    (
        "several rows",
        r#"(assert (item:b :item/title "Bread")) (assert (item:c :item/title "Tea"))"#,
    ),
    ("a row changed", r#"(assert (item:b :item/title "Rye"))"#),
    ("a row removed", r#"(retract (item:a :item/title "Milk"))"#),
    ("down to one", r#"(retract (item:c :item/title "Tea"))"#),
    ("no rows", r#"(retract (item:b :item/title "Rye"))"#),
];

#[dialog_common::test]
async fn it_keeps_a_list_as_its_rule_derives_it() -> Result<()> {
    conforms(ITEMS, ":app/list", "app:main", ITEM_LEVELS, &ITEM_STEPS).await
}

/// [`ITEMS`] with how many there are shown beside their rows
/// (`design/views/differential-subscriptions.md`, §3.6): the count is no
/// row, but a number of the row it stands in, set whole as items come and
/// go.
const COUNTED: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :item/title :the app.item/title :as text)
(assert (app:main :app/name "main"))
(view/html (app:main :app/counted ?html)
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:div [:p {:class "count"} (count ?item)]
             [:ul ... (distinct [:li {:data-item ?item} ?title])]]))
"#;

/// [`COUNTED`] as the test means it: the count gathers the items, each
/// one row of its own, and the list holds a row an item.
const COUNTED_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    rows("(?item :item/title _)", &["item"]),
    rows("(?item :item/title ?title)", &["item"]),
];

/// How many items there are beside their rows: the count and the page
/// drawn from the edits are the select's after each step, down to none.
#[dialog_common::test]
async fn it_keeps_a_count_beside_the_rows_it_counts() -> Result<()> {
    conforms(
        COUNTED,
        ":app/counted",
        "app:main",
        COUNTED_LEVELS,
        &ITEM_STEPS,
    )
    .await
}

/// Items read as a record whose `due` member is optional, each shown
/// with its due date where it has one.
const DATED: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :item/dated :the app.item/dated :as {:title text :due (option text)})
(assert (app:main :app/name "main"))
(view/html (app:main :app/dated ?html)
  (app:main :app/name _)
  (?item :item/dated {:title ?title :due (option ?due)})
  (?html = [:ul ... (distinct [:li {:data-item ?item} ?title (option [:small ?due])])]))
"#;

/// [`DATED`] as the test means it: an item's row stands whether or not
/// it has a due date, and the element showing the date is a row of its
/// own under it, one where the date is and none where it is not.
const DATED_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    rows("(?item :item/dated {:title ?title})", &["item"]),
    rows("(?item :item/dated {:due (option ?due)}) (text ?due)", &[]),
];

/// An item with no due date, one given a date, the date changed and
/// taken away, and the item gone.
const DATED_STEPS: [(&str, &str); 5] = [
    (
        "no date",
        r#"(assert (item:a :item/dated {:title "Milk"}))"#,
    ),
    (
        "a dated item beside it",
        r#"(assert (item:b :item/dated {:title "Bread" :due "monday"}))"#,
    ),
    (
        "a date given",
        r#"(assert (item:a :item/dated {:title "Milk" :due "friday"}))"#,
    ),
    (
        "a date taken away",
        r#"(assert (item:b :item/dated {:title "Bread"}))"#,
    ),
    (
        "an item gone",
        r#"(retract (item:a :item/dated {:title "Milk" :due "friday"}))"#,
    ),
];

/// An element showing an optional member of a record read is left out
/// where the member is absent, and its row stands: the page folded from
/// the edits is the select's after each step.
#[dialog_common::test]
async fn it_keeps_a_row_whose_records_optional_member_is_absent() -> Result<()> {
    conforms(DATED, ":app/dated", "app:main", DATED_LEVELS, &DATED_STEPS).await
}

/// The rows of a repeat no entry introduces are told apart, and ordered,
/// by their entity: `item:a`'s row, Milk, stands before `item:b`'s, Bread,
/// though Bread sorts first, on the page drawn from the edits as on the
/// one drawn from nothing.
#[dialog_common::test]
async fn it_orders_rows_no_entry_introduces_by_their_entity() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = "(select (app:main :app/list {:html ?html}))";
    let mut kept = Kept::open(stack, ITEMS, select, ITEM_LEVELS, &env)
        .await?
        .drawn()?;
    kept.poll().await?;
    kept.change(ITEM_STEPS[0].1).await?;
    kept.change(ITEM_STEPS[1].1).await?;
    kept.conforms("several rows").await?;
    let page = kept.page()?;
    let at = |title: &str| {
        page.find(title)
            .with_context(|| format!("{title} in {page}"))
    };
    assert!(
        at("Milk")? < at("Bread")? && at("Bread")? < at("Tea")?,
        "{page}"
    );
    Ok(())
}

/// Two ordered repeats side by side in one element, each the rows of a
/// keyed collection: a row the first adds at its end stands before the
/// first row the second shows, which is not the first of its entities.
const SIDE_BY_SIDE: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :app/as :the app.app.as :as {text entity})
(concept :app/bs :the app.app.bs :as {text entity})
(concept :a/text :the app.a/text :as text)
(concept :b/text :the app.b/text :as text)
(assert (app:main :app/name "main"))
(view/html (app:main :app/two ?html)
  (app:main :app/name _)
  (app:main :app/as {?ka ?x}) (?x :a/text ?a)
  (app:main :app/bs {?kb ?y}) (?y :b/text ?b)
  (?html = [:div ... (list [:p ?a] :by ?ka) ... (list [:i ?b] :by ?kb)]))
"#;

/// [`SIDE_BY_SIDE`] as the test means it: each repeat's rows told apart
/// by their entity and in the order of their key.
const SIDE_BY_SIDE_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    ordered(
        "(app:main :app/as {?ka ?x}) (?x :a/text ?a)",
        &["x"],
        &["ka"],
    ),
    ordered(
        "(app:main :app/bs {?kb ?y}) (?y :b/text ?b)",
        &["y"],
        &["kb"],
    ),
];

/// The second repeat shown against the order of its entities, then rows
/// of the first added after it, and one moved to its end by its key.
const SIDE_BY_SIDE_STEPS: [(&str, &str); 4] = [
    (
        "the second repeat's rows, y:2 shown first",
        r#"(assert (y:1 :b/text "z")) (assert (app:main :app/bs {"z" y:1}))
           (assert (y:2 :b/text "m")) (assert (app:main :app/bs {"m" y:2}))"#,
    ),
    (
        "a row of the first",
        r#"(assert (x:1 :a/text "a")) (assert (app:main :app/as {"a" x:1}))"#,
    ),
    (
        "a row at the first's end",
        r#"(assert (x:2 :a/text "b")) (assert (app:main :app/as {"b" x:2}))"#,
    ),
    (
        "a row moved to the first's end",
        r#"(retract (app:main :app/as {"a" x:1})) (assert (app:main :app/as {"c" x:1}))"#,
    ),
];

#[dialog_common::test]
async fn it_stands_a_row_at_a_repeats_end_before_the_next_repeats_first_shown() -> Result<()> {
    conforms(
        SIDE_BY_SIDE,
        ":app/two",
        "app:main",
        SIDE_BY_SIDE_LEVELS,
        &SIDE_BY_SIDE_STEPS,
    )
    .await
}

/// A positional relation read by a spread, an ordered bag: several
/// members may stand at one position, each its own row.
const BAG: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :app/entry :the app.app.entry :as {position entity})
(concept :item/title :the app.item/title :as text)
(assert (app:main :app/name "main"))
(view/html (app:main :app/bag ?html)
  (app:main :app/name _)
  (app:main :app/entry* {?at ?item}) (?item :item/title ?title)
  (?html = [:ul ... (list [:li {:data-item ?item} ?title] :by ?at)]))
"#;

/// [`BAG`] as the test means it: a row told apart by its member, in the
/// order of its position, members at one position in the order of their
/// identity.
const BAG_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    ordered(
        "(app:main :app/entry* {?at ?item}) (?item :item/title ?title)",
        &["item"],
        &["at"],
    ),
];

/// Three distinct members written at one position, in an order that is
/// not theirs; one at a position after it; one of the three taken off,
/// and the one after moved to the shared position.
const BAG_STEPS: [(&str, &str); 5] = [
    (
        "titles",
        r#"(assert (item:a :item/title "A")) (assert (item:b :item/title "B"))
           (assert (item:c :item/title "C")) (assert (item:d :item/title "D"))"#,
    ),
    (
        "two at one position",
        r#"(assert (app:main :app/entry* {"N" item:c})) (assert (app:main :app/entry* {"N" item:a}))"#,
    ),
    (
        "a third there, and one after",
        r#"(assert (app:main :app/entry* {"N" item:b})) (assert (app:main :app/entry* {"O" item:d}))"#,
    ),
    (
        "one of the three taken off",
        r#"(retract (app:main :app/entry* {"N" item:a}))"#,
    ),
    (
        "the one after moved among them",
        r#"(retract (app:main :app/entry* {"O" item:d})) (assert (app:main :app/entry* {"N" item:d}))"#,
    ),
];

/// Several distinct rows at one position of a positional relation, read
/// by a spread, all stand, in the order of their member, and the value
/// the edits fold to after each change is the one the select answers and
/// the oracle puts together.
#[dialog_common::test]
async fn it_keeps_several_rows_at_one_position_as_its_rule_means_it() -> Result<()> {
    conforms(BAG, ":app/bag", "app:main", BAG_LEVELS, &BAG_STEPS).await?;
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = "(select (app:main :app/bag {:html ?html}))";
    let mut kept = Kept::open(stack, BAG, select, BAG_LEVELS, &env)
        .await?
        .drawn()?;
    kept.poll().await?;
    for (_, text) in &BAG_STEPS[..3] {
        kept.change(text).await?;
    }
    kept.conforms("three at one position").await?;
    let page = kept.page()?;
    let at = |title: &str| {
        page.find(&format!(">{title}<"))
            .with_context(|| format!("{title} in {page}"))
    };
    assert!(
        at("A")? < at("B")? && at("B")? < at("C")? && at("C")? < at("D")?,
        "by member at one position, then by position: {page}"
    );
    Ok(())
}

const LAYERED: &str = include_str!("fixtures/layered-todo.clj");

/// The steps of the layered todo notebook every one of its views is kept
/// over: todos added, layers created and selected, a layer hidden and
/// shown, lowered and raised (a reorder), hidden and shown again.
const LAYERED_STEPS: [(&str, &str); 11] = [
    ("add", r#"(:todo/add! {:title "Milk" :at 1})"#),
    ("add another", r#"(:todo/add! {:title "Bread" :at 2})"#),
    ("create draft", r#"(:todo/create-layer! {:name "draft"})"#),
    ("create review", r#"(:todo/create-layer! {:name "review"})"#),
    (
        "select review",
        "(:todo/select-layer! {:layer memory:review})",
    ),
    (
        "hide draft",
        "(:todo/hide-layer! {:layer memory:draft :hidden true})",
    ),
    (
        "show draft",
        "(:todo/hide-layer! {:layer memory:draft :hidden false})",
    ),
    (
        "lower review",
        "(:todo/lower-layer! {:layer memory:review})",
    ),
    (
        "raise review",
        "(:todo/raise-layer! {:layer memory:review})",
    ),
    (
        "hide review",
        "(:todo/hide-layer! {:layer memory:review :hidden true})",
    ),
    (
        "show review",
        "(:todo/hide-layer! {:layer memory:review :hidden false})",
    ),
];

/// The sidebar as the test means it: a layer's row is told apart by the
/// layer, and stands at the position it holds.
const SIDEBAR_LEVELS: &[Level] = &[
    root("(cfg:sidebar :sidebar/top _)"),
    ordered(
        "(cfg:sidebar :sidebar/layer* ?layer) (?layer :layer/position ?at)
         (?layer :layer/label ?label
                 :layer/visibility {:visible ?visible} :layer/editing {:on ?editing}
                 :layer/dragged {:on ?dragged} :layer/hovered {:on ?hovered})",
        &["layer"],
        &["at"],
    ),
];

/// The todos as the test means it: a todo's row is told apart by the
/// todo, whose title, status and label are each one value of it, and
/// stands at its position in the list.
const LIST_LEVELS: &[Level] = &[
    root("(cfg:sidebar :sidebar/top _)"),
    ordered(
        "(cfg:sidebar :todo/item* ?todo) (?todo :todo/position ?at)
         (?todo :todo/visible-title {:layer ?layer :title ?title})
         (?todo :todo/status {:done ?done})
         (?done boolean-not ?undone)
         (?layer :layer/label ?label)",
        &["todo"],
        &["at"],
    ),
];

/// The page as the test means it: the todos and the sidebar it calls.
const PAGE_LEVELS: &[Level] = &[
    root("(cfg:sidebar :sidebar/top _)"),
    ordered(
        "(cfg:sidebar :todo/item* ?todo) (?todo :todo/position ?at)
         (?todo :todo/visible-title {:layer ?layer :title ?title})
         (?todo :todo/status {:done ?done})
         (?done boolean-not ?undone)
         (?layer :layer/label ?label)",
        &["todo"],
        &["at"],
    ),
    ordered(
        "(cfg:sidebar :sidebar/layer* ?layer) (?layer :layer/position ?at)
         (?layer :layer/label ?label
                 :layer/visibility {:visible ?visible} :layer/editing {:on ?editing}
                 :layer/dragged {:on ?dragged} :layer/hovered {:on ?hovered})",
        &["layer"],
        &["at"],
    ),
];

/// The sidebar's rows are told apart by their layer and stand at its
/// position: a reorder moves a row, on the page as in the value.
#[dialog_common::test]
async fn it_keeps_the_layered_sidebar_as_its_rule_derives_it() -> Result<()> {
    conforms(
        LAYERED,
        ":todo/sidebar",
        "cfg:sidebar",
        SIDEBAR_LEVELS,
        &LAYERED_STEPS,
    )
    .await
}

/// A reorder of the sidebar, a layer lowered below the one under it, is
/// one `move` of that layer's row: the layer's position attribute takes
/// a new value, which is the row's order and not its identity,
/// so the row stays the row it was. Its position, shown as `data-at`, is
/// set in place; no row is inserted or removed, and no other row moves.
#[dialog_common::test]
async fn it_moves_one_row_when_a_layer_is_lowered() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = "(select (cfg:sidebar :todo/sidebar {:html ?html}))";
    let mut kept = Kept::open(stack, LAYERED, select, SIDEBAR_LEVELS, &env)
        .await?
        .drawn()?;
    kept.poll().await?;
    kept.change(r#"(:todo/create-layer! {:name "draft"})"#)
        .await?;
    kept.change(r#"(:todo/create-layer! {:name "review"})"#)
        .await?;
    kept.conforms("two layers created").await?;
    let edits = kept
        .change("(:todo/lower-layer! {:layer memory:review})")
        .await?;
    kept.conforms("review lowered").await?;
    let moves = edits
        .iter()
        .filter(|edit| matches!(edit, Edit::Move { .. }))
        .count();
    assert_eq!(moves, 1, "one row moves: {edits:?}");
    assert!(
        edits
            .iter()
            .all(|edit| matches!(edit, Edit::Move { .. } | Edit::Set { .. })),
        "nothing is inserted or removed: {edits:?}"
    );
    let page = kept.page()?;
    let (review, draft) = (
        page.find("memory:review").context("review shown")?,
        page.find("memory:draft").context("draft shown")?,
    );
    assert!(review < draft, "review stands below draft: {page}");
    Ok(())
}

/// A todo's title is elected across the shown layers (`:todo/visible-title`,
/// `(max ?rank)`): renaming it in the layer edits go to, and hiding that
/// layer so the title elected falls back to Base's, each only set holes
/// of the todo's row, which stays the row it was: no row is added,
/// removed or moved, so a page keeps the element, and the input focused
/// in it.
#[dialog_common::test]
async fn it_sets_an_elected_title_in_place_when_it_is_renamed_or_its_layer_hidden() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = "(select (cfg:sidebar :todo/list {:html ?html}))";
    let mut kept = Kept::open(stack, LAYERED, select, LIST_LEVELS, &env)
        .await?
        .drawn()?;
    kept.poll().await?;
    kept.change(r#"(:todo/add! {:title "Milk" :at 1})"#).await?;
    kept.change(r#"(:todo/create-layer! {:name "draft"})"#)
        .await?;
    kept.change("(:todo/select-layer! {:layer memory:draft})")
        .await?;
    let checked = checked(
        &mut kept.analyzer.clone(),
        "(select (?todo :todo/visible-title {:title ?title}))",
    )?;
    let mut todos = Vec::new();
    for form in dialog_notation::answer(&kept.stack, &checked, kept.env)
        .await
        .forms
    {
        let rows = form.answered?;
        todos.extend(rows.iter().map(ToString::to_string));
    }
    let [todo] = todos.as_slice() else {
        bail!("one todo: {todos:?}");
    };
    let todo = todo
        .trim_start_matches('(')
        .split_whitespace()
        .next()
        .context("the todo's entity")?
        .to_string();
    for (step, text, title) in [
        (
            "renamed in draft, which wins",
            format!(r#"(:todo/rename! {{:item {todo} :title "Oat milk"}})"#),
            "Oat milk",
        ),
        (
            "draft hidden, so Base's title wins again",
            "(:todo/hide-layer! {:layer memory:draft :hidden true})".to_string(),
            "Milk",
        ),
    ] {
        let edits = kept.change(&text).await?;
        kept.conforms(step).await?;
        assert!(!edits.is_empty(), "{step}: something changed");
        assert!(
            edits.iter().all(|edit| matches!(edit, Edit::Set { .. })),
            "{step}: the row is set in place, {edits:?}"
        );
        assert!(
            kept.page()?.contains(&format!("value=\"{title}\"")),
            "{step}: {}",
            kept.page()?
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_layered_list_as_its_rule_derives_it() -> Result<()> {
    conforms(
        LAYERED,
        ":todo/list",
        "cfg:sidebar",
        LIST_LEVELS,
        &LAYERED_STEPS,
    )
    .await
}

#[dialog_common::test]
async fn it_keeps_the_layered_page_as_its_rule_derives_it() -> Result<()> {
    conforms(
        LAYERED,
        ":todo/page",
        "cfg:sidebar",
        PAGE_LEVELS,
        &LAYERED_STEPS,
    )
    .await
}

/// Boards hold lists, lists hold cards, and a card holds its checklist
/// items and, beside them, its tags: example (i) of the design note, a
/// value that is no markup, four levels deep, with two repeats side by
/// side under a card. A card keeps its items in a keyed collection, which
/// they stand in the order of; lists, cards and tags stand in the order
/// of their entities.
const BOARDS: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :list/board :the app.list/board :as entity)
(concept :list/name :the app.list/name :as text)
(concept :card/list :the app.card/list :as entity)
(concept :card/title :the app.card/title :as text)
(concept :card/items :the app.card.items :as {text entity})
(concept :item/text :the app.item/text :as text)
(concept :item/done :the app.item/done :as boolean)
(concept :tag/card :the app.tag/card :as entity)
(concept :tag/text :the app.tag/text :as text)
(concept :board/view :the app.board/view :as any)
(rule (deduce (?b :board/view {:name  ?bn
                                 :lists [... (distinct {:name  ?ln
                                              :cards [... (distinct {:title ?ct
                                                           :items (list {:text ?it :done ?id} :by ?k)
                                                           :tags  [... (distinct {:tag ?gt})]})]})]}))
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?c :card/items {?k ?i}) (?i :item/text ?it) (?i :item/done ?id)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
"#;

/// [`BOARDS`] of `b:1` as the test means it: each row told apart by its
/// what it shows, an item in the order of its key by the item and the key.
const BOARD_LEVELS: &[Level] = &[
    root("(b:1 :board/name ?bn)"),
    rows("(?l :list/board b:1) (?l :list/name ?ln)", &["ln"]),
    rows("(?c :card/list ?l) (?c :card/title ?ct)", &["ct"]),
    ordered(
        "(?c :card/items {?k ?i}) (?i :item/text ?it) (?i :item/done ?id)",
        &["i", "k"],
        &["k"],
    ),
    rows("(?g :tag/card ?c) (?g :tag/text ?gt)", &["gt"]),
];

/// Each change to the boards, as `(label, notation, the value after)`:
/// the value is what the rule means, written by hand.
const BOARD_STEPS: [(&str, &str, &str); 10] = [
    (
        "a board",
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:todo :list/board b:1 :list/name "To do"))
           (assert (c:1 :card/list l:todo :card/title "Milk"))
           (assert (c:1 :card/items {"b" i:1}))
           (assert (i:1 :item/text "2 L" :item/done false))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards [{:title "Milk" :items [{:text "2 L" :done false}] :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "an item added",
        r#"(assert (c:1 :card/items {"c" i:2}))
           (assert (i:2 :item/text "eggs" :item/done false))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards [{:title "Milk" :items [{:text "2 L" :done false} {:text "eggs" :done false}] :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        ITEM_REORDERED,
        r#"(retract (c:1 :card/items {"b" i:1}))
           (assert (c:1 :card/items {"d" i:1}))
           (assert (i:1 :item/text "milk 2 L"))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards [{:title "Milk" :items [{:text "eggs" :done false} {:text "milk 2 L" :done false}] :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "an item ticked",
        r#"(assert (i:1 :item/done true))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards [{:title "Milk" :items [{:text "eggs" :done false} {:text "milk 2 L" :done true}] :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "two items swap, and a third goes between them",
        r#"(retract (c:1 :card/items {"d" i:1}))
           (assert (c:1 :card/items {"a" i:1}))
           (retract (c:1 :card/items {"c" i:2}))
           (assert (c:1 :card/items {"z" i:2}))
           (assert (c:1 :card/items {"m" i:3}))
           (assert (i:1 :item/text "a milk"))
           (assert (i:2 :item/text "z eggs"))
           (assert (i:3 :item/text "m tea" :item/done false))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards [{:title "Milk" :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}] :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "a tag removed beside the items",
        r#"(retract (g:1 :tag/card c:1))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards [{:title "Milk" :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}] :tags []}]}]}"#,
    ),
    (
        "a list added before the other",
        r#"(assert (l:done :list/board b:1 :list/name "Done"))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards []} {:name "To do" :cards [{:title "Milk" :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}] :tags []}]}]}"#,
    ),
    (
        CARD_MOVED,
        r#"(assert (c:1 :card/list l:done))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards [{:title "Milk" :items [{:text "a milk" :done true} {:text "m tea" :done false} {:text "z eggs" :done false}] :tags []}]} {:name "To do" :cards []}]}"#,
    ),
    (
        CARD_REMOVED,
        r#"(retract (c:1 :card/list l:done))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards []} {:name "To do" :cards []}]}"#,
    ),
    (
        "the board renamed",
        r#"(assert (b:1 :board/name "Work"))"#,
        r#"{:name "Work" :lists [{:name "Done" :cards []} {:name "To do" :cards []}]}"#,
    ),
];

/// The step of [`BOARD_STEPS`] that removes a card with its items.
const CARD_REMOVED: &str = "a card removed with what is under it";

/// The edits of each step of [`BOARD_STEPS`], in the change notation
/// (`Shaped::said`): a change touches the rows it changes and no other;
/// an item put under another key moves, and is the row it was; a card
/// that goes, or moves, takes what is under it with it in one edit.
const BOARD_EDITS: [&[&str]; 10] = [
    &[
        r#"(set [:name] "Home")"#,
        r#"(add [:lists (... "To do")] {:name "To do"} :after nil)"#,
        r#"(add [:lists (... "To do") :cards (... "Milk")] {:title "Milk"} :after nil)"#,
        r#"(add [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "b"])] {:text "2 L" :done false} :after nil)"#,
        r#"(add [:lists (... "To do") :cards (... "Milk") :tags (... "shop")] {:tag "shop"} :after nil)"#,
    ],
    &[
        r#"(add [:lists (... "To do") :cards (... "Milk") :items (... [i:2 "c"])] {:text "eggs" :done false} :after [i:1 "b"])"#,
    ],
    &[
        r#"(move [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "b"])] [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "d"])] :after [i:2 "c"])"#,
        r#"(set [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "d"]) :text] "milk 2 L")"#,
    ],
    &[r#"(set [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "d"]) :done] true)"#],
    &[
        r#"(move [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "d"])] [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "a"])] :after nil)"#,
        r#"(set [:lists (... "To do") :cards (... "Milk") :items (... [i:1 "a"]) :text] "a milk")"#,
        r#"(add [:lists (... "To do") :cards (... "Milk") :items (... [i:3 "m"])] {:text "m tea" :done false} :after [i:1 "a"])"#,
        r#"(move [:lists (... "To do") :cards (... "Milk") :items (... [i:2 "c"])] [:lists (... "To do") :cards (... "Milk") :items (... [i:2 "z"])] :after [i:3 "m"])"#,
        r#"(set [:lists (... "To do") :cards (... "Milk") :items (... [i:2 "z"]) :text] "z eggs")"#,
    ],
    &[r#"(remove [:lists (... "To do") :cards (... "Milk") :tags (... "shop")])"#],
    &[r#"(add [:lists (... "Done")] {:name "Done"} :after nil)"#],
    &[
        r#"(move [:lists (... "To do") :cards (... "Milk")] [:lists (... "Done") :cards (... "Milk")] :after nil)"#,
    ],
    &[r#"(remove [:lists (... "Done") :cards (... "Milk")])"#],
    &[r#"(set [:name] "Work")"#],
];

/// The value `text` writes, as the notation reads it.
fn written(text: &str) -> Result<Syntax> {
    let [value] = <[Syntax; 1]>::try_from(parse(text)?)
        .map_err(|trees| anyhow::anyhow!("{text} is {} values", trees.len()))?;
    Ok(value)
}

/// What a value prints as, or `nothing`.
fn shown(value: Option<&Syntax>) -> String {
    value.map_or("nothing".into(), ToString::to_string)
}

/// One part of a shaped rule's value as the test means it, written by
/// hand and never taken from the shape: the premises its rows read,
/// beside those of the parts above it, its subject written as the
/// constant the select names; the variables that tell its rows apart;
/// and the key of the entry its rows stand in the order of, if any.
struct Level {
    reads: &'static str,
    identity: &'static [&'static str],
    order: &'static [&'static str],
}

/// The root of one subject, which reads `reads` and is one row.
const fn root(reads: &'static str) -> Level {
    Level {
        reads,
        identity: &[],
        order: &[],
    }
}

/// A repeat's rows, which read `reads`, told apart by `identity`, in the
/// order of their identity.
const fn rows(reads: &'static str, identity: &'static [&'static str]) -> Level {
    Level {
        reads,
        identity,
        order: &[],
    }
}

/// A repeat's rows, which read `reads`, told apart by `identity`, in the
/// order of `order`, the key of the entry that introduces them.
const fn ordered(
    reads: &'static str,
    identity: &'static [&'static str],
    order: &'static [&'static str],
) -> Level {
    Level {
        reads,
        identity,
        order,
    }
}

/// The variables `trees` name, each once, in the order they are named.
fn variables(trees: &[Syntax], into: &mut Vec<String>) {
    for tree in trees {
        match tree {
            Syntax::Variable(name) => {
                if !into.contains(name) {
                    into.push(name.clone());
                }
            }
            Syntax::Application(operator, operand) => {
                variables(std::slice::from_ref(&**operator), into);
                variables(&operand.items, into);
                for value in operand.terms.values() {
                    variables(std::slice::from_ref(value), into);
                }
            }
            Syntax::Map(entries) => {
                for (key, value) in entries {
                    variables(&[key.clone(), value.clone()], into);
                }
            }
            Syntax::Tuple(items) => variables(items, into),
            _ => {}
        }
    }
}

/// What a shaped rule means for one subject, read without its levels,
/// its mount, its host or the shape's own reading of its premises: each
/// part's rows are the answers of a plain rule, `(rule (deduce (b:1 :oracle/p2*
/// {:bn ?bn …})) …)`, over the premises the test writes for that part and
/// the parts above it ([`Level`]), and the value is put together here:
/// each repeat's rows those that agree with the row it stands in, told
/// apart by the identity the test writes, and ordered by the key it
/// writes, then by that identity. Only the value as written, its holes
/// and its repeats, is taken from the shape.
struct Oracle {
    shaped: dialog_notation::view::shape::Shaped,
    subject: Syntax,
    levels: &'static [Level],
    /// The variables each part's rule binds, its fields.
    fields: Vec<Vec<String>>,
    rules: String,
    /// A collapse found while the value was put together: two rows the
    /// identity the test writes takes for one, which show different
    /// values.
    collapsed: std::cell::RefCell<Option<String>>,
}

impl Oracle {
    fn of(subscription: &Subscription, levels: &'static [Level]) -> Result<Self> {
        let shaped = subscription.shaped.clone();
        let subject = subscription.subject.clone();
        if matches!(subject, Syntax::Variable(_)) {
            bail!("the oracle reads the value of one subject, and {subject} is any");
        }
        if levels.len() != shaped.parts.len() {
            bail!(
                "{} levels written for a shape of {} parts",
                levels.len(),
                shaped.parts.len()
            );
        }
        let mut rules = String::new();
        let mut fields = Vec::new();
        for at in 0..shaped.parts.len() {
            let mut line = vec![at];
            while let Some(parent) = shaped.parts[*line.last().expect("a line")].parent {
                line.push(parent);
            }
            line.reverse();
            let reads: Vec<&str> = line.iter().map(|above| levels[*above].reads).collect();
            let reads = reads.join("\n  ");
            let mut names = Vec::new();
            variables(&parse(&reads)?, &mut names);
            let head: Vec<String> = names
                .iter()
                .map(|name| format!(":{name} ?{name}"))
                .collect();
            rules.push_str(&format!(
                "(concept :oracle/p{at} :the app.oracle/p{at} :as any)\n\
                 (rule (deduce ({subject} :oracle/p{at}* {{:oracle true {}}}))\n  {reads})\n",
                head.join(" "),
            ));
            fields.push(names);
        }
        Ok(Self {
            shaped,
            subject,
            levels,
            fields,
            rules,
            collapsed: std::cell::RefCell::new(None),
        })
    }

    /// The claims and rules it reads by.
    fn rules(&self) -> String {
        self.rules.clone()
    }

    /// The value the rule means for its subject as `stack` stands, or
    /// nothing for none.
    async fn meant<E: dialog_notation::apply::Writer>(
        &self,
        analyzer: &Analyzer,
        stack: &Stack,
        env: &E,
    ) -> Result<Option<Syntax>> {
        let mut rows: Vec<Vec<Binding>> = Vec::new();
        for (at, fields) in self.fields.iter().enumerate() {
            let select = format!("(select ({} :oracle/p{at}* ?r))", self.subject);
            let checked = checked(&mut analyzer.clone(), &select)?;
            let mut part = Vec::new();
            for form in dialog_notation::answer(stack, &checked, env).await.forms {
                let answers = form.answered?;
                for answer in answers {
                    // `(subject :oracle/p0* {…})`, the fact read back.
                    let Some(Syntax::Map(entries)) =
                        answer.operand().and_then(|operand| operand.items.get(1))
                    else {
                        bail!("{answer} holds no record");
                    };
                    let mut binding = Binding::new();
                    for name in fields {
                        let (_, value) = entries
                            .iter()
                            .find(|(held, _)| held.to_string().trim_matches(':') == name)
                            .with_context(|| format!("{answer} holds no :{name}"))?;
                        binding.insert(name.clone(), value.clone());
                    }
                    part.push(binding);
                }
            }
            rows.push(part);
        }
        let roots = self.distinct(0, rows[0].iter().collect());
        let meant = roots
            .first()
            .map(|root| self.render(&self.shaped.parts[0].row, &rows, &[*root]))
            // A handler is answered as an author writes it.
            .map(|value| dialog_notation::view::shape::as_written(&value));
        if let Some(collapsed) = self.collapsed.borrow_mut().take() {
            bail!("{collapsed}");
        }
        Ok(meant)
    }

    /// `rows` of `part` told apart by its identity, in its order: of the
    /// rows of one identity, the one of the least order, as a member
    /// under two keys stands at its least. Rows of one identity that show
    /// different values are a collapse, which a shape must never make,
    /// and is kept to be said.
    fn distinct<'r>(&self, part: usize, rows: Vec<&'r Binding>) -> Vec<&'r Binding> {
        let level = &self.levels[part];
        let key = |names: &[&str], row: &Binding| {
            RowKey::new(names.iter().map(|name| {
                (
                    *name,
                    match row.get(*name) {
                        Some(Syntax::Constant(value)) => Some(value.clone()),
                        _ => None,
                    },
                )
            }))
        };
        let shows: Vec<&str> = self.shaped.parts[part]
            .holes
            .iter()
            .map(|name| name.split('[').next().unwrap_or(name))
            .filter(|name| !level.order.contains(name))
            .collect();
        let mut by: std::collections::BTreeMap<RowKey, &Binding> =
            std::collections::BTreeMap::new();
        for row in rows {
            let identity = key(level.identity, row);
            match by.get(&identity) {
                Some(held) => {
                    if key(&shows, held) != key(&shows, row) {
                        self.collapsed.borrow_mut().get_or_insert_with(|| {
                            format!(
                                "part {part}: {held:?} and {row:?} are one row by {:?} and show \
                                 different values",
                                level.identity
                            )
                        });
                    }
                    if key(level.order, row) < key(level.order, held) {
                        by.insert(identity, row);
                    }
                }
                None => {
                    by.insert(identity, row);
                }
            }
        }
        let mut kept: Vec<&Binding> = by.into_values().collect();
        kept.sort_by_key(|row| (key(level.order, row), key(level.identity, row)));
        kept
    }

    /// `shape` with its holes put in from `within`, the innermost last. A
    /// hole of a call is named as the callee wrote it, `?todo`, where the
    /// shape names it apart, `?todo[call2]`.
    fn render(&self, shape: &Shape, rows: &[Vec<Binding>], within: &[&Binding]) -> Syntax {
        let spliced = |items: &[Shape]| {
            let mut out = Vec::new();
            for item in items {
                match item {
                    Shape::Repeat(part) => out.extend(self.repeat(*part, rows, within)),
                    other => out.push(self.render(other, rows, within)),
                }
            }
            out
        };
        match shape {
            Shape::Literal(literal) => literal.clone(),
            Shape::Hole(name) => {
                let written = name.split('[').next().unwrap_or(name);
                within
                    .iter()
                    .rev()
                    .find_map(|row| row.get(written).cloned())
                    .unwrap_or_else(|| match *name == self.shaped.entity {
                        true => self.subject.clone(),
                        false => Syntax::Blank,
                    })
            }
            Shape::Record(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), self.render(value, rows, within)))
                    .collect(),
            ),
            Shape::Tuple(items) => Syntax::Tuple(spliced(items)),
            Shape::Apply(operator, items, terms) => Syntax::Application(
                operator.clone(),
                dialog_notation::Parameters {
                    items: spliced(items),
                    terms: terms
                        .iter()
                        .map(|(term, value)| (term.clone(), self.render(value, rows, within)))
                        .collect(),
                },
            ),
            Shape::Repeat(part) => Syntax::Tuple(self.repeat(*part, rows, within)),
            // What a row gathers of a part's rows: how many distinct
            // values its hole takes, or their set.
            Shape::Gathered(part) => {
                let mut members = self.repeat(*part, rows, within);
                members.sort_by_key(ToString::to_string);
                members.dedup();
                let counted = self.shaped.parts[*part]
                    .gather
                    .is_some_and(|gather| gather.word() == "count");
                match (counted, members.is_empty()) {
                    (true, _) => written(&members.len().to_string()).unwrap_or(Syntax::Blank),
                    (false, true) => written("#{}").unwrap_or(Syntax::Blank),
                    (false, false) => Syntax::Map(
                        members
                            .into_iter()
                            .map(|member| (Syntax::Reference(String::new()), member))
                            .collect(),
                    ),
                }
            }
        }
    }

    /// The rows of repeat `part` that agree with every row of `within`.
    fn repeat(&self, part: usize, rows: &[Vec<Binding>], within: &[&Binding]) -> Vec<Syntax> {
        let agree = |row: &Binding| {
            row.iter().all(|(name, value)| {
                within
                    .iter()
                    .all(|outer| outer.get(name).is_none_or(|held| held == value))
            })
        };
        self.distinct(part, rows[part].iter().filter(|row| agree(row)).collect())
            .into_iter()
            .map(|row| {
                let mut inner = within.to_vec();
                inner.push(row);
                self.render(&self.shaped.parts[part].row, rows, &inner)
            })
            .collect()
    }
}

/// The value of each variable one row binds.
type Binding = std::collections::BTreeMap<String, Syntax>;

/// `value` with the members of each record in it in the order of their names.
fn by_name(value: &Syntax) -> Syntax {
    match value {
        Syntax::Map(entries) => {
            let mut entries: Vec<(Syntax, Syntax)> = entries
                .iter()
                .map(|(key, value)| (key.clone(), by_name(value)))
                .collect();
            entries.sort_by_key(|(key, _)| key.to_string());
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(by_name).collect()),
        other => other.clone(),
    }
}

/// A select of a shaped rule's value, subscribed on one stack, its edits
/// folded into a value.
struct Kept<'a, E> {
    stack: Stack,
    /// What the rule means, read without its levels.
    oracle: Oracle,
    analyzer: Analyzer,
    /// The select, as written.
    select: String,
    subscription: Subscription,
    leveled: Leveled,
    mount: Mount,
    host: ValueHost,
    /// The page the edits draw, where its value is markup.
    page: Option<HtmlMount<StringHost>>,
    env: &'a E,
}

impl<'a, E: dialog_notation::apply::Writer> Kept<'a, E> {
    /// `notebook` installed on `stack`, and `select`, a select of the
    /// value of one subject of its shaped rule, subscribed, its value
    /// meant as `levels` say.
    async fn open(
        stack: Stack,
        notebook: &str,
        select: &str,
        levels: &'static [Level],
        env: &'a E,
    ) -> Result<Self> {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let installed = accepted(&analyzer, notebook)?;
        let (transaction, _) = stage(stack.transaction(), &analyzer, &installed, env).await?;
        transaction.commit().publish().perform(env).await?;
        analyzer.applied(&installed);
        let asked = accepted(&analyzer, select)?;
        let subscription = Subscription::edits(&analyzer, &asked)?
            .into_iter()
            .next()
            .with_context(|| format!("{select} is kept by a subscription"))?;
        let (leveled, mount, host) = Self::subscribe(&stack, &subscription)?;
        let oracle = Oracle::of(&subscription, levels)?;
        let rules = accepted(&analyzer, &oracle.rules()).with_context(|| oracle.rules())?;
        let (transaction, _) = stage(stack.transaction(), &analyzer, &rules, env).await?;
        transaction.commit().publish().perform(env).await?;
        analyzer.applied(&rules);
        Ok(Self {
            stack,
            oracle,
            analyzer,
            select: select.to_string(),
            subscription,
            leveled,
            mount,
            host,
            page: None,
            env,
        })
    }

    /// It, its edits drawn on a page too.
    fn drawn(mut self) -> Result<Self> {
        self.page = Some(Self::page_of(&self.subscription)?);
        Ok(self)
    }

    /// A page that holds nothing, of `subscription`'s markup.
    fn page_of(subscription: &Subscription) -> Result<HtmlMount<StringHost>> {
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        Ok(HtmlMount::new(StringHost::default(), places)?)
    }

    /// The page the edits drew.
    fn page(&self) -> Result<String> {
        Ok(self.page.as_ref().context("a page is drawn")?.host().html())
    }

    /// What a subscription opened now draws from nothing.
    async fn fresh_page(&self) -> Result<String> {
        let (mut leveled, mut mount, _) = Self::subscribe(&self.stack, &self.subscription)?;
        let mut page = Self::page_of(&self.subscription)?;
        page.apply(&mount.apply(leveled.poll(self.env).await?)?)?;
        Ok(page.host().html())
    }

    /// The value held agrees with what a fresh subscription folds its
    /// first frame to and with what the select answers, and the page the
    /// edits drew with the page drawn from nothing.
    async fn conforms(&self, step: &str) -> Result<()> {
        self.agree_now(step).await?;
        let (page, fresh) = (self.page()?, self.fresh_page().await?);
        if page != fresh {
            bail!("{step}: the edits draw\n  {page}\nand a fresh subscription\n  {fresh}");
        }
        Ok(())
    }

    /// A new subscription of `subscription`, holding nothing.
    fn subscribe(
        stack: &Stack,
        subscription: &Subscription,
    ) -> Result<(Leveled, Mount, ValueHost)> {
        let leveled = Live::over(stack.clone()).watch(subscription)?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        Ok((leveled, mount, subscription.shaped.host()))
    }

    /// The edits of what changed since the last poll, folded in.
    async fn poll(&mut self) -> Result<Vec<Edit>> {
        let frame = self.leveled.poll(self.env).await?;
        let edits = self.mount.apply(frame)?;
        self.host.apply(&edits)?;
        if let Some(page) = &mut self.page {
            page.apply(&edits)?;
        }
        Ok(edits)
    }

    /// What a subscription opened now folds its first frame to.
    async fn fresh(&self) -> Result<Option<Syntax>> {
        let (mut leveled, mut mount, mut host) = Self::subscribe(&self.stack, &self.subscription)?;
        host.apply(&mount.apply(leveled.poll(self.env).await?)?)?;
        Ok(host.value())
    }

    /// The value held agrees with `expected`, with what a fresh
    /// subscription folds its first frame to, and with what the select
    /// answers.
    async fn agree(&self, step: &str, expected: Option<&str>) -> Result<()> {
        let held = self.host.value();
        let expected = expected.map(written).transpose()?;
        if held != expected {
            bail!(
                "{step}: the rule means\n  {}\nand the edits fold to\n  {}",
                shown(expected.as_ref()),
                shown(held.as_ref())
            );
        }
        self.agree_now(step).await
    }

    /// The value held agrees with what a fresh subscription folds its
    /// first frame to, with what the select answers, and with what the
    /// [`Oracle`] reads the rule to mean without its levels.
    async fn agree_now(&self, step: &str) -> Result<()> {
        let held = self.host.value();
        let fresh = self.fresh().await?;
        if held != fresh {
            bail!(
                "{step}: the edits fold to\n  {}\nand a fresh subscription to\n  {}",
                shown(held.as_ref()),
                shown(fresh.as_ref())
            );
        }
        // A select says a record's members by their names, as every device
        // does, and the edits as the rule wrote them.
        let selected = self.selected().await?;
        if held.as_ref().map(by_name) != selected.as_ref().map(by_name) {
            bail!(
                "{step}: the edits fold to\n  {}\nand the select answers\n  {}",
                shown(held.as_ref()),
                shown(selected.as_ref())
            );
        }
        let meant = self
            .oracle
            .meant(&self.analyzer, &self.stack, self.env)
            .await?;
        if held != meant {
            bail!(
                "{step}: the edits fold to\n  {}\nand the rule, read row by row, means\n  {}",
                shown(held.as_ref()),
                shown(meant.as_ref())
            );
        }
        Ok(())
    }

    /// What the select answers: the value of its one row, or nothing for
    /// no row.
    async fn selected(&self) -> Result<Option<Syntax>> {
        let name = self
            .subscription
            .shaped
            .name
            .split_once('/')
            .map(|(_, name)| name)
            .context("a relation is domain/name")?;
        let checked = checked(&mut self.analyzer.clone(), &self.select)?;
        let mut values = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, self.env)
            .await
            .forms
        {
            let rows = form.answered?;
            for row in rows {
                // `(subject :domain/name value)`, the fact read back.
                let value = row
                    .operand()
                    .and_then(|operand| operand.items.get(1))
                    .with_context(|| format!("{row} holds no {name}"))?;
                values.push(value.clone());
            }
        }
        match <[Syntax; 1]>::try_from(values) {
            Ok([value]) => Ok(Some(value)),
            Err(values) if values.is_empty() => Ok(None),
            Err(values) => bail!("{} answers {} rows", self.select, values.len()),
        }
    }

    /// Send `text`, and fold the edits of what it changed.
    async fn change(&mut self, text: &str) -> Result<Vec<Edit>> {
        let checked = accepted(&self.analyzer, text)?;
        let (transaction, _) =
            stage(self.stack.transaction(), &self.analyzer, &checked, self.env).await?;
        transaction.commit().publish().perform(self.env).await?;
        self.analyzer.applied(&checked);
        self.poll().await
    }
}

#[dialog_common::test]
async fn it_keeps_a_structure_four_levels_deep_as_its_rule_means_it() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(
        stack,
        BOARDS,
        "(select (b:1 :board/view ?v))",
        BOARD_LEVELS,
        &env,
    )
    .await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for ((step, text, expected), said) in BOARD_STEPS.into_iter().zip(BOARD_EDITS) {
        let edits = kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
        let written: Vec<String> = edits
            .iter()
            .flat_map(|edit| kept.subscription.shaped.said(edit))
            .collect();
        assert_eq!(written, said, "{step}: the edits are {edits:?}");
    }
    Ok(())
}

/// The step of [`BOARD_STEPS`] that moves an item past another by its
/// key, and renames it.
const ITEM_REORDERED: &str = "an item given a key past another's, and renamed";

/// The step of [`BOARD_STEPS`] that moves a card to another list.
const CARD_MOVED: &str = "a card moved to another list";

/// A structure six levels deep, the root and five repeats each inside
/// the one before: nothing caps how deep a shape nests.
const DEEP: &str = r#"
(concept :n/name :the app.n/name :as text)
(concept :n/parent :the app.n/parent :as entity)
(concept :root/deep :the app.root/deep :as any)
(rule (deduce (?r :root/deep {:name ?rn
                            :kids [... (distinct {:name ?an
                                        :kids [... (distinct {:name ?bn
                                                    :kids [... (distinct {:name ?cn
                                                                :kids [... (distinct {:name ?dn
                                                                            :kids [... (distinct {:name ?en})]})]})]})]})]}))
  (?r :n/name ?rn)
  (?a :n/parent ?r) (?a :n/name ?an)
  (?b :n/parent ?a) (?b :n/name ?bn)
  (?c :n/parent ?b) (?c :n/name ?cn)
  (?d :n/parent ?c) (?d :n/name ?dn)
  (?e :n/parent ?d) (?e :n/name ?en))
"#;

/// [`DEEP`] of `n:r` as the test means it: each row told apart by the name
/// it shows.
const DEEP_LEVELS: &[Level] = &[
    root("(n:r :n/name ?rn)"),
    rows("(?a :n/parent n:r) (?a :n/name ?an)", &["an"]),
    rows("(?b :n/parent ?a) (?b :n/name ?bn)", &["bn"]),
    rows("(?c :n/parent ?b) (?c :n/name ?cn)", &["cn"]),
    rows("(?d :n/parent ?c) (?d :n/name ?dn)", &["dn"]),
    rows("(?e :n/parent ?d) (?e :n/name ?en)", &["en"]),
];

/// The six levels built, changed at the deepest, and cut in the middle.
const DEEP_STEPS: [(&str, &str, &str); 4] = [
    (
        "a line six deep",
        r#"(assert (n:r :n/name "r"))
           (assert (n:a :n/parent n:r :n/name "a"))
           (assert (n:b :n/parent n:a :n/name "b"))
           (assert (n:c :n/parent n:b :n/name "c"))
           (assert (n:d :n/parent n:c :n/name "d"))
           (assert (n:e :n/parent n:d :n/name "e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "e"}]}]}]}]}]}"#,
    ),
    (
        "a sibling at the sixth level, before the other, whose entity is first",
        r#"(assert (n:e2 :n/parent n:d :n/name "a e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "a e"} {:name "e"}]}]}]}]}]}"#,
    ),
    (
        "the deepest renamed, which stands first then",
        r#"(assert (n:e :n/name "0 e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "0 e"} {:name "a e"}]}]}]}]}]}"#,
    ),
    (
        "the third level cut: what is under it goes",
        r#"(retract (n:c :n/parent n:b))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids []}]}]}"#,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_structure_six_levels_deep_as_its_rule_means_it() -> Result<()> {
    keeps(
        DEEP,
        "(select (n:r :root/deep ?v))",
        DEEP_LEVELS,
        &DEEP_STEPS,
    )
    .await
}

/// A card with items and tags moved to another list in the transaction
/// that gives one of its items a key past another's: the card moves with
/// what is under it, and the item it carries stands where its key puts it
/// now, on a host that applied the edits as in a fresh subscription.
const CARRIED_STEPS: [(&str, &str, &str); 2] = [
    (
        "a card with two items and a tag, and another list",
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:todo :list/board b:1 :list/name "To do"))
           (assert (l:done :list/board b:1 :list/name "Done"))
           (assert (c:1 :card/list l:todo :card/title "Milk"))
           (assert (c:1 :card/items {"a" i:1}))
           (assert (c:1 :card/items {"m" i:2}))
           (assert (i:1 :item/text "a 2 L" :item/done false))
           (assert (i:2 :item/text "m eggs" :item/done false))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards []} {:name "To do" :cards [{:title "Milk" :items [{:text "a 2 L" :done false} {:text "m eggs" :done false}] :tags [{:tag "shop"}]}]}]}"#,
    ),
    (
        "the card moved and an item it holds given a key past the other's",
        r#"(assert (c:1 :card/list l:done))
           (retract (c:1 :card/items {"a" i:1}))
           (assert (c:1 :card/items {"z" i:1}))
           (assert (i:1 :item/text "z 2 L"))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards [{:title "Milk" :items [{:text "m eggs" :done false} {:text "z 2 L" :done false}] :tags [{:tag "shop"}]}]} {:name "To do" :cards []}]}"#,
    ),
];

#[dialog_common::test]
async fn it_orders_what_a_moved_row_carries_as_its_rule_means_it() -> Result<()> {
    keeps(
        BOARDS,
        "(select (b:1 :board/view ?v))",
        BOARD_LEVELS,
        &CARRIED_STEPS,
    )
    .await
}

/// A page that places the value of another shaped rule, a call: the
/// callee's lists stand in the page, kept by the page's levels.
const CALLED: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :board/open :the app.board/open :as boolean)
(concept :list/board :the app.list/board :as entity)
(concept :list/name :the app.list/name :as text)
(concept :board/lists :the app.board/lists :as any)
(concept :board/page :the app.board/page :as any)
(rule (deduce (?b :board/lists {:lists [... (distinct {:name ?ln})]}))
  (?b :board/open true)
  (?l :list/board ?b) (?l :list/name ?ln))
(rule (deduce (?b :board/page {:title ?bn :lists ?lists}))
  (?b :board/name ?bn)
  (?b :board/lists {:lists ?lists}))
"#;

/// [`CALLED`]'s page of `b:1` as the test means it: the lists it calls
/// in, each told apart by its name.
const CALLED_LEVELS: &[Level] = &[
    root("(b:1 :board/name ?bn) (b:1 :board/open true)"),
    rows("(?l :list/board b:1) (?l :list/name ?ln)", &["ln"]),
];

/// The page through its callee's answer and its absence: a part with no
/// answer leaves the page with none (§3.4), and a part with no rows
/// leaves it with an empty one.
const CALLED_STEPS: [(&str, &str, Option<&str>); 5] = [
    (
        "named and not open: the part has no answer, nor has the page",
        r#"(assert (b:1 :board/name "Home"))"#,
        None,
    ),
    (
        "opened with no lists",
        r#"(assert (b:1 :board/open true))"#,
        Some(r#"{:title "Home" :lists []}"#),
    ),
    (
        "a list",
        r#"(assert (l:1 :list/board b:1 :list/name "To do"))"#,
        Some(r#"{:title "Home" :lists [{:name "To do"}]}"#),
    ),
    (
        "renamed",
        r#"(assert (b:1 :board/name "Work"))"#,
        Some(r#"{:title "Work" :lists [{:name "To do"}]}"#),
    ),
    (
        "closed: the part goes, and the page with it",
        r#"(assert (b:1 :board/open false))"#,
        None,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_page_that_calls_another_rule_as_its_rule_means_it() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(
        stack,
        CALLED,
        "(select (b:1 :board/page ?v))",
        CALLED_LEVELS,
        &env,
    )
    .await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected) in CALLED_STEPS {
        kept.change(text).await?;
        kept.agree(step, expected).await?;
    }
    Ok(())
}

/// Example (i) with each row a record alone: each repeat is one row per
/// thing it shows, its rows told apart, and ordered, by that.
const RECORDS: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :list/board :the app.list/board :as entity)
(concept :list/name :the app.list/name :as text)
(concept :card/list :the app.card/list :as entity)
(concept :card/title :the app.card/title :as text)
(concept :item/card :the app.item/card :as entity)
(concept :item/text :the app.item/text :as text)
(concept :tag/card :the app.tag/card :as entity)
(concept :tag/text :the app.tag/text :as text)
(concept :board/view :the app.board/view :as any)
(rule (deduce (?b :board/view {:name  ?bn
                             :lists [... (distinct {:name  ?ln
                                          :cards [... (distinct {:title ?ct
                                                       :items [... (distinct {:text ?it})]
                                                       :tags  [... (distinct {:tag ?gt})]})]})]}))
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?i :item/card ?c)  (?i :item/text ?it)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
"#;

/// [`RECORDS`] of `b:1` as the test means it.
const RECORD_LEVELS: &[Level] = &[
    root("(b:1 :board/name ?bn)"),
    rows("(?l :list/board b:1) (?l :list/name ?ln)", &["ln"]),
    rows("(?c :card/list ?l) (?c :card/title ?ct)", &["ct"]),
    rows("(?i :item/card ?c) (?i :item/text ?it)", &["it"]),
    rows("(?g :tag/card ?c) (?g :tag/text ?gt)", &["gt"]),
];

/// Each change to the boards of records, and the value the rule means after:
/// two items of one card and two tags are each two rows, never their
/// product. A row written as a record, `[... (distinct {:name ?ln :cards …})]`,
/// keeps its fields in the order written.
const RECORDS_STEPS: [(&str, &str, &str); 5] = [
    (
        "a board with a list and no card",
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:1 :list/board b:1 :list/name "To do"))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards []}]}"#,
    ),
    (
        "a card with two items and two tags",
        r#"(assert (c:1 :card/list l:1 :card/title "Milk"))
           (assert (i:1 :item/card c:1 :item/text "2 L"))
           (assert (i:2 :item/card c:1 :item/text "oat"))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))
           (assert (g:2 :tag/card c:1 :tag/text "cold"))"#,
        r#"{:name "Home" :lists [{:name "To do" :cards [{:title "Milk" :items [{:text "2 L"} {:text "oat"}] :tags [{:tag "cold"} {:tag "shop"}]}]}]}"#,
    ),
    (
        "a second list, before the first by its name",
        r#"(assert (l:2 :list/board b:1 :list/name "Done"))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards []} {:name "To do" :cards [{:title "Milk" :items [{:text "2 L"} {:text "oat"}] :tags [{:tag "cold"} {:tag "shop"}]}]}]}"#,
    ),
    (
        "an item's text changed",
        r#"(assert (i:1 :item/text "3 L"))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards []} {:name "To do" :cards [{:title "Milk" :items [{:text "3 L"} {:text "oat"}] :tags [{:tag "cold"} {:tag "shop"}]}]}]}"#,
    ),
    (
        "a tag removed",
        r#"(retract (g:2 :tag/card c:1))"#,
        r#"{:name "Home" :lists [{:name "Done" :cards []} {:name "To do" :cards [{:title "Milk" :items [{:text "3 L"} {:text "oat"}] :tags [{:tag "shop"}]}]}]}"#,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_structure_of_records_as_its_rule_means_it() -> Result<()> {
    keeps(
        RECORDS,
        "(select (b:1 :board/view ?v))",
        RECORD_LEVELS,
        &RECORDS_STEPS,
    )
    .await
}

/// A repeat joined on a variable the root reads and does not show: the
/// board's owner is read at the root, so a board with no items has its
/// value, and an item is the board's where it has the board's owner.
const OWNED: &str = r#"
(concept :board/owner :the app.board/owner :as entity)
(concept :user/name :the app.user/name :as text)
(concept :item/owner :the app.item/owner :as entity)
(concept :item/text :the app.item/text :as text)
(concept :board/mine :the app.board/mine :as any)
(rule (deduce (?b :board/mine {:owner ?n :items [... (distinct {:text ?it})]}))
  (?b :board/owner ?o) (?o :user/name ?n)
  (?i :item/owner ?o) (?i :item/text ?it))
"#;

/// [`OWNED`] of `b:1` as the test means it: the owner is the root's,
/// and the items are joined on it.
const OWNED_LEVELS: &[Level] = &[
    root("(b:1 :board/owner ?o) (?o :user/name ?n)"),
    rows("(?i :item/owner ?o) (?i :item/text ?it)", &["it"]),
];

/// Each change to the owned board, and the value the rule means after.
const OWNED_STEPS: [(&str, &str, Option<&str>); 4] = [
    (
        "a board whose owner has no item",
        r#"(assert (u:1 :user/name "Ann"))
           (assert (b:1 :board/owner u:1))"#,
        Some(r#"{:owner "Ann" :items []}"#),
    ),
    (
        "an item of the owner and one of another",
        r#"(assert (u:2 :user/name "Bob"))
           (assert (i:1 :item/owner u:1 :item/text "milk"))
           (assert (i:2 :item/owner u:2 :item/text "tea"))"#,
        Some(r#"{:owner "Ann" :items [{:text "milk"}]}"#),
    ),
    (
        "the board given to the other",
        r#"(assert (b:1 :board/owner u:2))"#,
        Some(r#"{:owner "Bob" :items [{:text "tea"}]}"#),
    ),
    (
        "the board owned by no one: no value",
        r#"(retract (b:1 :board/owner u:2))"#,
        None,
    ),
];

#[dialog_common::test]
async fn it_keeps_a_repeat_joined_on_a_variable_the_root_reads() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(
        stack,
        OWNED,
        "(select (b:1 :board/mine ?v))",
        OWNED_LEVELS,
        &env,
    )
    .await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected) in OWNED_STEPS {
        kept.change(text).await?;
        kept.agree(step, expected).await?;
    }
    Ok(())
}

/// `notebook`'s `select` kept from no data over `steps`, each with the
/// value the rule means after it, written by hand, and meant as `levels`
/// say.
async fn keeps(
    notebook: &str,
    select: &str,
    levels: &'static [Level],
    steps: &[(&str, &str, &str)],
) -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(stack, notebook, select, levels, &env).await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected) in steps {
        kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
    }
    Ok(())
}

/// Rows of a keyed collection: they stand in the order of their keys,
/// and an entry is a row of its own. One put under another key moves there.
const KEYED: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :app/items :the app.app.items :as {text entity})
(concept :item/title :the app.item/title :as text)
(concept :app/ranked :the app.app/ranked :as any)
(rule (deduce (?a :app/ranked {:items (list {:title ?t} :by ?k)}))
  (?a :app/name _)
  (?a :app/items {?k ?i}) (?i :item/title ?t))
"#;

/// [`KEYED`] of `app:main` as the test means it.
const KEYED_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    ordered(
        "(app:main :app/items {?k ?i}) (?i :item/title ?t)",
        &["i", "k"],
        &["k"],
    ),
];

/// Each change to the keyed rows, the value the rule means after it, and
/// its edits.
const KEYED_STEPS: [(&str, &str, &str, &[&str]); 8] = [
    (
        "two rows, the later entity at the earlier key",
        r#"(assert (app:main :app/name "main"))
           (assert (app:main :app/items {"m" i:1}))
           (assert (app:main :app/items {"c" i:2}))
           (assert (i:1 :item/title "a"))
           (assert (i:2 :item/title "b"))"#,
        r#"{:items [{:title "b"} {:title "a"}]}"#,
        &[
            r#"(add [:items (... [i:2 "c"])] {:title "b"} :after nil)"#,
            r#"(add [:items (... [i:1 "m"])] {:title "a"} :after [i:2 "c"])"#,
        ],
    ),
    (
        "a row at a key before both",
        r#"(assert (app:main :app/items {"a" i:3})) (assert (i:3 :item/title "c"))"#,
        r#"{:items [{:title "c"} {:title "b"} {:title "a"}]}"#,
        &[r#"(add [:items (... [i:3 "a"])] {:title "c"} :after nil)"#],
    ),
    (
        "a key changed alone: the row moves, and nothing in it is set",
        r#"(retract (app:main :app/items {"a" i:3})) (assert (app:main :app/items {"z" i:3}))"#,
        r#"{:items [{:title "b"} {:title "a"} {:title "c"}]}"#,
        &[r#"(move [:items (... [i:3 "a"])] [:items (... [i:3 "z"])] :after [i:1 "m"])"#],
    ),
    (
        "a title changed alone: the row is set where it stands",
        r#"(assert (i:2 :item/title "z"))"#,
        r#"{:items [{:title "z"} {:title "a"} {:title "c"}]}"#,
        &[r#"(set [:items (... [i:2 "c"]) :title] "z")"#],
    ),
    (
        "a member put under a second key: it is a row at each",
        r#"(assert (app:main :app/items {"zz" i:2}))"#,
        r#"{:items [{:title "z"} {:title "a"} {:title "c"} {:title "z"}]}"#,
        &[r#"(add [:items (... [i:2 "zz"])] {:title "z"} :after [i:3 "z"])"#],
    ),
    (
        "its first key taken back: the row at the other stays",
        r#"(retract (app:main :app/items {"c" i:2}))"#,
        r#"{:items [{:title "a"} {:title "c"} {:title "z"}]}"#,
        &[r#"(remove [:items (... [i:2 "c"])])"#],
    ),
    (
        "a member put under a key before all others: a row more, at the start",
        r#"(assert (app:main :app/items {"b" i:2}))"#,
        r#"{:items [{:title "z"} {:title "a"} {:title "c"} {:title "z"}]}"#,
        &[r#"(add [:items (... [i:2 "b"])] {:title "z"} :after nil)"#],
    ),
    (
        "a row's entry taken back: the row goes",
        r#"(retract (app:main :app/items {"m" i:1}))"#,
        r#"{:items [{:title "z"} {:title "c"} {:title "z"}]}"#,
        &[r#"(remove [:items (... [i:1 "m"])])"#],
    ),
];

#[dialog_common::test]
async fn it_keeps_a_row_for_each_entry_of_a_keyed_collection() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(
        stack,
        KEYED,
        "(select (app:main :app/ranked ?v))",
        KEYED_LEVELS,
        &env,
    )
    .await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected, said) in KEYED_STEPS {
        let edits = kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
        let written: Vec<String> = edits
            .iter()
            .flat_map(|edit| kept.subscription.shaped.said(edit))
            .collect();
        assert_eq!(written, said, "{step}: the edits are {edits:?}");
    }
    Ok(())
}

/// Rows of a reorderable set: members of an ordinary starred relation,
/// each standing at the position it holds as an unstarred attribute of
/// its own, `:todo/position` (`design/notation-integration.md`, "Lists
/// and reorderable sets"). A move is one write of that attribute.
const POSITIONED: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :list/todo :the app.list/todo :as entity)
(concept :todo/position :the app.todo/position :as text)
(concept :todo/title :the app.todo/title :as text)
(concept :app/ordered :the app.app/ordered :as any)
(rule (deduce (?l :app/ordered {:items (list {:title ?title} :by ?pos)}))
  (?l :app/name _)
  (?l :list/todo* ?t) (?t :todo/position ?pos) (?t :todo/title ?title))
"#;

/// [`POSITIONED`] of `app:main` as the test means it: a todo's row is
/// told apart by the todo, and stands at its position.
const POSITIONED_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    ordered(
        "(app:main :list/todo* ?t) (?t :todo/position ?pos) (?t :todo/title ?title)",
        &["t"],
        &["pos"],
    ),
];

/// Each change to the positioned rows, the value the rule means after
/// it, and its edits.
const POSITIONED_STEPS: [(&str, &str, &str, &[&str]); 7] = [
    (
        "two members, the later entity at the earlier position",
        r#"(assert (app:main :app/name "main"))
           (assert (app:main :list/todo* t:1)) (assert (app:main :list/todo* t:2))
           (assert (t:1 :todo/position "m")) (assert (t:2 :todo/position "c"))
           (assert (t:1 :todo/title "a")) (assert (t:2 :todo/title "b"))"#,
        r#"{:items [{:title "b"} {:title "a"}]}"#,
        &[
            r#"(add [:items (... t:2)] {:title "b"} :after nil)"#,
            r#"(add [:items (... t:1)] {:title "a"} :after t:2)"#,
        ],
    ),
    (
        "a member at a position before both",
        r#"(assert (app:main :list/todo* t:3)) (assert (t:3 :todo/position "a"))
           (assert (t:3 :todo/title "c"))"#,
        r#"{:items [{:title "c"} {:title "b"} {:title "a"}]}"#,
        &[r#"(add [:items (... t:3)] {:title "c"} :after nil)"#],
    ),
    (
        "a position written alone: the row moves, and nothing in it is set",
        r#"(assert (t:3 :todo/position "z"))"#,
        r#"{:items [{:title "b"} {:title "a"} {:title "c"}]}"#,
        &["(move [:items (... t:3)] :after t:1)"],
    ),
    (
        "a title changed alone: the row is set where it stands",
        r#"(assert (t:2 :todo/title "z"))"#,
        r#"{:items [{:title "z"} {:title "a"} {:title "c"}]}"#,
        &[r#"(set [:items (... t:2) :title] "z")"#],
    ),
    (
        "a member moved to another's position: both stand, by identity",
        r#"(assert (t:3 :todo/position "c"))"#,
        r#"{:items [{:title "z"} {:title "c"} {:title "a"}]}"#,
        &["(move [:items (... t:3)] :after t:2)"],
    ),
    (
        "the lesser of the two moved past the other",
        r#"(assert (t:2 :todo/position "d"))"#,
        r#"{:items [{:title "c"} {:title "z"} {:title "a"}]}"#,
        &["(move [:items (... t:2)] :after t:3)"],
    ),
    (
        "a member taken off the list: its row goes",
        r#"(retract (app:main :list/todo* t:2))"#,
        r#"{:items [{:title "c"} {:title "a"}]}"#,
        &["(remove [:items (... t:2)])"],
    ),
];

/// A keyed spread ordered by a key its row reads, an unstarred attribute
/// of the row's own entity, under select and subscription alike: rows
/// stand by that key, a write of it alone moves the row, and two members
/// at one position both stand, in the order of their identity.
#[dialog_common::test]
async fn it_moves_a_row_whose_position_attribute_changes_alone() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(
        stack,
        POSITIONED,
        "(select (app:main :app/ordered ?v))",
        POSITIONED_LEVELS,
        &env,
    )
    .await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected, said) in POSITIONED_STEPS {
        let edits = kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
        let written: Vec<String> = edits
            .iter()
            .flat_map(|edit| kept.subscription.shaped.said(edit))
            .collect();
        assert_eq!(written, said, "{step}: the edits are {edits:?}");
    }
    Ok(())
}
