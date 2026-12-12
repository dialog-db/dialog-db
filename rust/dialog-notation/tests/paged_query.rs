//! A spike beside `tests/paged.rs`: the window in the query. Each list
//! joins `list/item` with one monotone rule and names the query that
//! draws its rows. One query, written once, pages whichever list a
//! window names, and no rule reads the window. The test plays the
//! renderer: it keeps the window, and draws each row by the view the
//! row names. `fixtures/paged-query.clj` holds what is written once,
//! `fixtures/paged-query-lists.clj` the two lists.
//! `design/macros/paged-views-spike.md` says what it found.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::live::{Live, Watched};
use dialog_notation::{Analyzer, Patch, Plan, Step, check, compile_with, parse, stage};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

const ROWS: &str = r#"
(assert (todo todo:a title: "a"))
(assert (todo todo:b title: "b"))
(assert (todo todo:c title: "c"))
(assert (todo todo:d title: "d"))
(assert (message message:1 at: 10 body: "one"))
(assert (message message:2 at: 20 body: "two"))
(assert (message message:3 at: 30 body: "three"))
(assert (window window:1 list: list:todos from: "b" to: "d"))
(assert (window window:2 list: list:messages from: 15 to: 100))
"#;

fn plan_of(asked: &str) -> Result<Plan> {
    let text = format!("{PAGED}\n{LISTS}\n{asked}");
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(&text)?);
    let refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(tree, &dialog_html::policies())?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!(
        "{asked} is no query whose answer is markup"
    ))
}

fn entity(uri: &str) -> Result<dialog_corpus::Value> {
    match parse(uri)?.as_slice() {
        [dialog_notation::Syntax::Constant(value)] => Ok(value.clone()),
        other => Err(anyhow::anyhow!("{other:?} is no entity")),
    }
}

async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

async fn opened() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &format!("{PAGED}\n{LISTS}")).await?;
    write(&mut notebook, ROWS).await?;
    Ok(notebook)
}

async fn page(notebook: &mut Notebook, window: &str) -> Result<String> {
    let (answers, _) = notebook
        .submit(&format!("(select (list/page {window} is: ?p))"))
        .await?;
    match answers.as_slice() {
        [one] => Ok(one.clone()),
        other => Err(anyhow::anyhow!("{other:?} is not one page")),
    }
}

/// The value of each `name` attribute in `hiccup`, in order.
fn attribute<'a>(hiccup: &'a str, name: &str) -> Vec<&'a str> {
    let marker = format!(":{name} \"");
    hiccup
        .match_indices(&marker)
        .filter_map(|(at, _)| {
            let rest = &hiccup[at + marker.len()..];
            rest.find('"').map(|end| &rest[..end])
        })
        .collect()
}

fn moved(patches: &[Patch]) -> (usize, usize) {
    patches.iter().fold((0, 0), |(i, r), patch| match patch {
        Patch::Insert { .. } => (i + 1, r),
        Patch::Remove { .. } => (i, r + 1),
        _ => (i, r),
    })
}

/// One query pages both lists, a text order and an integer one: each
/// window shows the members of its own list whose key is in its range,
/// in key order, each a place naming the member and its view.
#[dialog_common::test]
async fn it_pages_two_lists_by_one_query() -> Result<()> {
    let mut notebook = opened().await?;
    assert_eq!(
        page(&mut notebook, "window:1").await?,
        concat!(
            r#"[:ol {:data-list "list:todos"} "#,
            r#"[:list-row {:subject "todo:b" :data-key "b" :data-view "todo/row"}] "#,
            r#"[:list-row {:subject "todo:c" :data-key "c" :data-view "todo/row"}]]"#
        )
    );
    assert_eq!(
        page(&mut notebook, "window:2").await?,
        concat!(
            r#"[:ol {:data-list "list:messages"} "#,
            r#"[:list-row {:subject "message:2" :data-key "20" :data-view "message/row"}] "#,
            r#"[:list-row {:subject "message:3" :data-key "30" :data-view "message/row"}]]"#
        )
    );
    Ok(())
}

/// The renderer draws each row by the view the row names, which the
/// rule that joined the member to the list chose: the to-dos as items,
/// the messages as paragraphs.
#[dialog_common::test]
async fn it_draws_each_row_by_the_view_its_list_names() -> Result<()> {
    let mut notebook = opened().await?;
    let mut drawn = Vec::new();
    for window in ["window:1", "window:2"] {
        let page = page(&mut notebook, window).await?;
        for (subject, view) in attribute(&page, "subject")
            .into_iter()
            .zip(attribute(&page, "data-view"))
        {
            let (row, _) = notebook
                .submit(&format!("(select ({view} {subject} is: ?row))"))
                .await?;
            drawn.extend(row);
        }
    }
    assert_eq!(
        drawn,
        [
            r#"[:li "b"]"#,
            r#"[:li "c"]"#,
            r#"[:p [:time "20"] " " "two"]"#,
            r#"[:p [:time "30"] " " "three"]"#,
        ]
    );
    Ok(())
}

/// Kept live: a member added inside the window is one row inserted, one
/// outside it or in another list no patch, and the renderer moving the
/// window, a fact it writes and no rule reads, takes away the rows it
/// leaves and brings the ones it reaches.
#[dialog_common::test]
async fn it_moves_the_window_the_renderer_keeps_and_stays_live() -> Result<()> {
    let mut notebook = opened().await?;
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(
        plan_of("(select (list/page ?w is: ?p))")?,
        Some(entity("window:1")?),
    )?;
    watched.poll(&notebook.operator).await?;
    let keys = |watched: &Watched| {
        attribute(&watched.tree().hiccup(), "data-key")
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&watched), ["b", "c"]);

    write(&mut notebook, r#"(assert (todo todo:bb title: "bb"))"#).await?;
    let inside = watched.poll(&notebook.operator).await?;
    assert_eq!(moved(&inside), (1, 0), "{inside:?}");
    assert_eq!(keys(&watched), ["b", "bb", "c"]);

    write(&mut notebook, r#"(assert (todo todo:z title: "z"))"#).await?;
    let outside = watched.poll(&notebook.operator).await?;
    assert!(outside.is_empty(), "{outside:?}");

    write(
        &mut notebook,
        r#"(assert (message message:4 at: 25 body: "another list"))"#,
    )
    .await?;
    let other = watched.poll(&notebook.operator).await?;
    assert!(other.is_empty(), "{other:?}");

    write(
        &mut notebook,
        r#"(assert (window window:1 list: list:todos from: "c" to: "e"))"#,
    )
    .await?;
    let moved_to = watched.poll(&notebook.operator).await?;
    assert_eq!(moved(&moved_to), (1, 2), "{moved_to:?}");
    assert_eq!(keys(&watched), ["c", "d"]);
    Ok(())
}

/// The bounds are the query's own parameters, given by the one who asks
/// (spike finding 2, refused until 2026-12-01): a head label the body
/// only compares is bound by the ask's constant, as any query's is.
#[dialog_common::test]
async fn it_takes_bounds_as_the_querys_own_parameters() -> Result<()> {
    let mut notebook = opened().await?;
    let (span, diagnostics) = notebook
        .submit(
            r#"(query (list/span ?l from: ?lo to: ?hi is: ?span)
                 (list/item ?r list: ?l key: ?k view: ?v)
                 (<= ?lo : ?k)
                 (< ?k : ?hi)
                 (view ?span [:li ?k]))
               (select (list/span list:todos from: "b" to: "d" is: ?s))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut span = span;
    span.sort();
    assert_eq!(span, [r#"[:li "b"]"#, r#"[:li "c"]"#]);
    Ok(())
}

/// The window kept in the stack's `session:` layer, which never syncs.
/// The renderer writes its bounds with notation, through the stack: the
/// `window` concept's lines say `in: :session`, so a write of a window
/// lands there. The layer of the page that reads `list/item` in the
/// window is subscribed over the stack, and a move of the bounds moves
/// the rows it answers. The primary holds no window, and the crate's
/// driver, which subscribes through the branch, sees none.
///
/// 2026-12-01: the subscription is `Stack::subscribe` over one layer of
/// the plan. It moves to the live driver when that subscribes over a
/// stack (notation boundary step S3, `design/views/plan.md`).
#[dialog_common::test]
async fn it_moves_a_window_kept_in_the_session_layer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &format!("{PAGED}\n{LISTS}")).await?;
    let rows: String = ROWS
        .lines()
        .filter(|line| !line.contains("(window "))
        .collect::<Vec<_>>()
        .join("\n");
    write(&mut notebook, &rows).await?;

    let window = entity("window:1")?;
    let plan = plan_of("(select (list/page ?w is: ?p))")?;
    let layer = plan.layers.len() - 1;
    let query = plan.query(layer, Some(&window))?;
    if let Some(rule) = &query.rule {
        notebook.branch.overlay().assert(rule.clone())?;
    }

    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    // What the documents define, known to the analyzer that stages.
    let defined = check(&mut analyzer, &format!("{PAGED}\n{LISTS}"));
    anyhow::ensure!(defined.refusals().next().is_none(), "the documents check");
    let before = notebook.branch.revision();
    let mut staged = async |text: &str| -> Result<()> {
        let checked = check(&mut analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text} was refused: {refused:?}");
        }
        let (transaction, _) = stage(stack.transaction(), &checked, &notebook.operator).await?;
        transaction
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;
        Ok(())
    };
    staged(r#"(assert (window window:1 list: list:todos from: "b" to: "d"))"#).await?;

    let mut reader = stack.subscribe(query.select.clone());
    stack.settle(&notebook.operator).await?;
    reader.poll();
    // A row is reported under the window, its values together, the
    // member among them.
    let members = |results: &[_]| {
        ["todo:a", "todo:b", "todo:c", "todo:d"]
            .into_iter()
            .filter(|member| {
                results
                    .iter()
                    .any(|row| format!("{row:?}").contains(&format!("Entity({member})")))
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(members(&reader.results()), ["todo:b", "todo:c"]);

    // The renderer moves the window: each bound is of cardinality one,
    // so the new ones succeed the old.
    staged(r#"(assert (window window:1 list: list:todos from: "c" to: "e"))"#).await?;
    stack.settle(&notebook.operator).await?;
    let moved = reader.poll();
    assert!(!moved.is_empty(), "the move is delivered");
    assert_eq!(members(&reader.results()), ["todo:c", "todo:d"]);

    assert_eq!(
        notebook.branch.revision(),
        before,
        "nothing of the window reaches the primary"
    );
    let (primary, _) = notebook
        .submit("(select (window ?w list: ?l from: ?lo to: ?hi))")
        .await?;
    assert!(
        primary.is_empty(),
        "the primary holds no window: {primary:?}"
    );
    let live = Live::new(notebook.branch.clone());
    let mut watched = live.watch_plan(plan, Some(window))?;
    watched.poll(&notebook.operator).await?;
    assert_eq!(
        watched.tree().hiccup(),
        "",
        "the driver reads through the branch and sees no session: window"
    );
    Ok(())
}

/// `list/item` keyed under the list, the re-spelling
/// `design/macros/paged-views-spike.md` proposes under the keyed-field
/// decision of 2026-12-01: the list is the entity, the order key names
/// the attribute. One to-do is a member of two lists without conflict
/// (spike finding 6), and one window query pages either. A key is text,
/// so the integer-ordered `list:messages` of `fixtures/paged-query-lists.clj`
/// has no such spelling; the fixture keeps the member-held form for it.
#[dialog_common::test]
async fn it_pages_a_list_keyed_under_the_list() -> Result<()> {
    const KEYED: &str = r#"
        (concept (list/item ?l key: ?k member: ?r view: ?v)
          (xyz.list.item/?k of: ?l is: ?r as: :entity cardinality: :one by: :name)
          (xyz.list.view/?k of: ?l is: ?v as: :text cardinality: :one by: :name))
        (concept (window ?w list: ?l from: ?lo to: ?hi)
          (xyz.window/list of: ?w is: ?l as: :entity cardinality: :one)
          (xyz.window/from of: ?w is: ?lo cardinality: :one)
          (xyz.window/to of: ?w is: ?hi cardinality: :one))
        (concept (todo ?t title: ?title)
          (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
        (rule (list/item list:todos key: ?title member: ?t view: "todo/row")
          (todo ?t title: ?title))
        (rule (list/item list:starred key: ?title member: ?t view: "todo/star")
          (todo ?t title: ?title)
          (<= "c" : ?title)
          (< ?title : "d"))
        (query (list/row ?w key: ?k is: ?row)
          (window ?w list: ?l from: ?lo to: ?hi)
          (list/item ?l key: ?k member: ?r view: ?v)
          (<= ?lo : ?k)
          (< ?k : ?hi)
          (view ?row [:list-row {:subject ?r :data-key ?k :data-view ?v}]))
        (query (list/page ?w is: ?page)
          (window ?w list: ?l ...)
          (list/row ?w key: _ is: (distinct ?rows))
          (view ?page [:ol {:data-list ?l} ?rows]))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, KEYED).await?;
    write(
        &mut notebook,
        &format!(
            r#"(assert (todo todo:a title: "a"))
               (assert (todo todo:b title: "b"))
               (assert (todo todo:c title: "c"))
               (assert (todo todo:d title: "d"))
               (assert (window window:1 list: list:todos from: {} to: {}))
               (assert (window window:3 list: list:starred from: {} to: {}))"#,
            key("b"),
            key("d"),
            key("a"),
            key("z"),
        ),
    )
    .await?;
    assert_eq!(
        page(&mut notebook, "window:1").await?,
        format!(
            r#"[:ol {{:data-list "list:todos"}} [:list-row {{:subject "todo:b" :data-key {} :data-view "todo/row"}}] [:list-row {{:subject "todo:c" :data-key {} :data-view "todo/row"}}]]"#,
            key("b"),
            key("c"),
        )
    );
    assert_eq!(
        page(&mut notebook, "window:3").await?,
        format!(
            r#"[:ol {{:data-list "list:starred"}} [:list-row {{:subject "todo:c" :data-key {} :data-view "todo/star"}}]]"#,
            key("c"),
        )
    );
    Ok(())
}

/// A key as the notation writes it: text today. The maintainer is
/// reconsidering whether a key is text or a name; a respelling is this
/// one edit, and the rules above that key a list by a title, which is
/// text, then say how a title becomes a key.
fn key(name: &str) -> String {
    format!("{name:?}")
}
