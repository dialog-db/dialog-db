//! A spike beside `tests/paged.rs`: the window in the query. Each list
//! is a keyed collection a rule of its own concludes, and names the view
//! that draws its rows. One view, written once, pages whichever list a
//! window names, and no rule reads the window. The test plays the
//! renderer: it keeps the window, and draws each row by the view the
//! row names. `fixtures/paged-query.clj` holds what is written once,
//! `fixtures/paged-query-lists.clj` the two lists.
//! `design/macros/paged-views-spike.md` says what it found.

#![allow(deprecated)]

use anyhow::Result;
use dialog_html::StringHost;
use dialog_notation::live::Live;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Step, check, stage};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

const ROWS: &str = r#"
(assert (todo:a :todo/title "a"))
(assert (todo:b :todo/title "b"))
(assert (todo:c :todo/title "c"))
(assert (todo:d :todo/title "d"))
(assert (message:1 :message/at 10 :message/body "one"))
(assert (message:2 :message/at 20 :message/body "two"))
(assert (message:3 :message/at 30 :message/body "three"))
(assert (window:1 :window/list list:todos :window/from "b" :window/to "d"))
(assert (window:2 :window/list list:messages :window/from 15 :window/to 100))
"#;

/// What a list ordered by an integer needs and the notation does not
/// spell: a message joined to `list:messages` under its time. A keyed
/// collection's key is text, a keyword or a position, and
/// `{integer entity}` is refused, not supported yet.
const MESSAGES: &str = r#"
(deduce (list:messages :list/item* {?at ?m})
  (?m :message/at ?at))
"#;

/// The select `asked`, checked after the documents, as the subscription
/// [`Live::watch`] keeps.
fn subscription_of(asked: &str) -> Result<Subscription> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{PAGED}\n{LISTS}\n{asked}"));
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("refused: {} {:?}", refused.message, refused.path);
    }
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("{asked} is no select of a view"))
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
        .submit(&format!("(select ({window} :list/page {{:html ?p}}))"))
        .await?;
    match answers.as_slice() {
        [one] => Ok(one.clone()),
        other => Err(anyhow::anyhow!("{other:?} is not one page")),
    }
}

/// The value of each `name` attribute in `drawn`, in order: an answer's
/// markup, `:name "value"`, or a page's HTML, `name="value"`.
fn attribute<'a>(drawn: &'a str, name: &str) -> Vec<&'a str> {
    let markers = [format!(":{name} \""), format!(" {name}=\"")];
    let mut found: Vec<(usize, &str)> = markers
        .iter()
        .flat_map(|marker| {
            drawn.match_indices(marker.as_str()).filter_map(|(at, _)| {
                let rest = &drawn[at + marker.len()..];
                rest.find('"').map(|end| (at, &rest[..end]))
            })
        })
        .collect();
    found.sort();
    found.into_iter().map(|(_, value)| value).collect()
}

/// The rows a frame's edits insert and remove.
fn moved(edits: &[Edit]) -> (usize, usize) {
    edits.iter().fold((0, 0), |(i, r), edit| match edit {
        Edit::Insert { .. } => (i + 1, r),
        Edit::Remove { .. } => (i, r + 1),
        _ => (i, r),
    })
}

/// One query pages both lists, a text order and an integer one: each
/// window shows the members of its own list whose key is in its range,
/// in key order, each a place naming the member and its view.
#[dialog_common::test]
#[ignore = "spec question: list:messages orders by an integer, and a keyed collection's key \
            is text, a keyword or a position (`{integer entity}` is refused, not supported \
            yet), so no rule joins a message to the list under its time"]
async fn it_pages_two_lists_by_one_query() -> Result<()> {
    let mut notebook = opened().await?;
    write(&mut notebook, MESSAGES).await?;
    assert_eq!(
        page(&mut notebook, "window:1").await?,
        concat!(
            r#"(xyz.list window:1 page: {:html [:ol {:data-list list:todos} "#,
            r#"[:list-row {:subject todo:b :data-key "b" :data-view "todo/row"}] "#,
            r#"[:list-row {:subject todo:c :data-key "c" :data-view "todo/row"}]]})"#
        )
    );
    assert_eq!(
        page(&mut notebook, "window:2").await?,
        concat!(
            r#"(xyz.list window:2 page: {:html [:ol {:data-list list:messages} "#,
            r#"[:list-row {:subject message:2 :data-key 20 :data-view "message/row"}] "#,
            r#"[:list-row {:subject message:3 :data-key 30 :data-view "message/row"}]]})"#
        )
    );
    Ok(())
}

/// The renderer draws each row by the view the row names, which the
/// list the member joined names: the to-dos as items, the messages as
/// paragraphs.
#[dialog_common::test]
#[ignore = "spec question: list:messages orders by an integer, and a keyed collection's key \
            is text, a keyword or a position (`{integer entity}` is refused, not supported \
            yet), so no rule joins a message to the list under its time"]
async fn it_draws_each_row_by_the_view_its_list_names() -> Result<()> {
    let mut notebook = opened().await?;
    write(&mut notebook, MESSAGES).await?;
    let mut drawn = Vec::new();
    for window in ["window:1", "window:2"] {
        let page = page(&mut notebook, window).await?;
        let subjects = page
            .split(":subject ")
            .skip(1)
            .filter_map(|rest| rest.split_whitespace().next())
            .map(str::to_string)
            .collect::<Vec<_>>();
        for (subject, view) in subjects.iter().zip(attribute(&page, "data-view")) {
            let (row, _) = notebook
                .submit(&format!("(select ({subject} :{view} {{:html ?row}}))"))
                .await?;
            drawn.extend(row);
        }
    }
    assert_eq!(
        drawn,
        [
            r#"(xyz.todo todo:b row: {:html [:li "b"]})"#,
            r#"(xyz.todo todo:c row: {:html [:li "c"]})"#,
            r#"(xyz.message message:2 row: {:html [:p [:time 20] " " "two"]})"#,
            r#"(xyz.message message:3 row: {:html [:p [:time 30] " " "three"]})"#,
        ]
    );
    Ok(())
}

/// Kept live: a member added inside the window is one row inserted, one
/// outside it or in another list no edit, and the renderer moving the
/// window, a fact it writes and no rule reads, takes away the rows it
/// leaves and brings the ones it reaches.
#[dialog_common::test]
async fn it_moves_the_window_the_renderer_keeps_and_stays_live() -> Result<()> {
    let mut notebook = opened().await?;
    let mut page = notebook
        .page(
            "(select (window:1 :list/page {:html ?p}))",
            StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    let keys = |page: &session::Page<StringHost>| {
        attribute(&page.html.host().html(), "data-key")
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&page), ["b", "c"]);

    write(&mut notebook, r#"(assert (todo:bb :todo/title "bb"))"#).await?;
    let inside = notebook.frame(&mut page).await?;
    assert_eq!(moved(&inside), (1, 0), "{inside:?}");
    assert_eq!(keys(&page), ["b", "bb", "c"]);

    write(&mut notebook, r#"(assert (todo:z :todo/title "z"))"#).await?;
    let outside = notebook.frame(&mut page).await?;
    assert!(outside.is_empty(), "{outside:?}");

    write(
        &mut notebook,
        r#"(assert (message:4 :message/at 25 :message/body "another list"))"#,
    )
    .await?;
    let other = notebook.frame(&mut page).await?;
    assert!(other.is_empty(), "{other:?}");

    write(
        &mut notebook,
        r#"(assert (window:1 :window/list list:todos :window/from "c" :window/to "e"))"#,
    )
    .await?;
    let moved_to = notebook.frame(&mut page).await?;
    assert_eq!(moved(&moved_to), (1, 2), "{moved_to:?}");
    assert_eq!(keys(&page), ["c", "d"]);
    Ok(())
}

/// The bounds are the query's own parameters, given by the one who asks
/// (spike finding 2, refused until 2026-12-01): a head label the body
/// only compares is bound by the ask's constant, as any query's is.
///
/// CHANGED: the query drew each key as markup, `[:li ?k]`, in the
/// retired query-view spelling. A view's head takes no parameters (an
/// agreed query asked with constant bounds is refused,
/// `tests/chat.rs`, `it_has_no_segment_asked_with_constant_bounds_in_the_agreed_spelling`),
/// so the query answers the keys themselves.
#[dialog_common::test]
async fn it_takes_bounds_as_the_querys_own_parameters() -> Result<()> {
    let mut notebook = opened().await?;
    let (span, diagnostics) = notebook
        .submit(
            r#"(query (list/span ?l from: ?lo to: ?hi is: ?k)
                 (xyz.list.item/?k of: ?l is: ?r as: :entity by: :name)
                 (<= ?lo : ?k)
                 (< ?k : ?hi))
               (select (list/span list:todos from: "b" to: "d" is: ?k))"#,
        )
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        span,
        [
            r#"(list/span list:todos from: "b" is: "b" to: "d")"#,
            r#"(list/span list:todos from: "b" is: "c" to: "d")"#,
        ]
    );
    Ok(())
}

/// The window kept in the stack's `session:` layer, which never syncs.
/// The renderer writes its bounds with notation, through the stack: the
/// window's claims say `:in :session`, so a write of a window lands
/// there. The page is kept over the stack, and a move of the bounds
/// moves the rows it shows. The primary holds no window, and the page
/// kept through the branch alone sees none.
#[dialog_common::test]
async fn it_moves_a_window_kept_in_the_session_layer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &format!("{PAGED}\n{LISTS}")).await?;
    let rows: String = ROWS
        .lines()
        .filter(|line| !line.contains(":window/"))
        .collect::<Vec<_>>()
        .join("\n");
    write(&mut notebook, &rows).await?;

    let subscription = subscription_of("(select (window:1 :list/page {:html ?p}))")?;
    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    // What the documents define, known to the analyzer that stages.
    let defined: Checked = check(&mut analyzer, &format!("{PAGED}\n{LISTS}"));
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
    staged(r#"(assert (window:1 :window/list list:todos :window/from "b" :window/to "d"))"#)
        .await?;

    let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
    let mut leveled = Live::over(stack.clone()).watch(&subscription)?;
    let mut mount = Mount::new(leveled.chains().to_vec())?;
    let mut html = dialog_html::HtmlMount::new(StringHost::default(), places.clone())?;
    stack.settle(&notebook.operator).await?;
    html.apply(&mount.apply(leveled.poll(&notebook.operator).await?)?)?;
    let members = |drawn: &str| {
        attribute(drawn, "subject")
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    assert_eq!(members(&html.host().html()), ["todo:b", "todo:c"]);

    // The renderer moves the window: each bound is of one value a
    // window, so the new ones succeed the old.
    staged(r#"(assert (window:1 :window/list list:todos :window/from "c" :window/to "e"))"#)
        .await?;
    stack.settle(&notebook.operator).await?;
    let edits = mount.apply(leveled.poll(&notebook.operator).await?)?;
    assert!(!edits.is_empty(), "the move is delivered");
    html.apply(&edits)?;
    assert_eq!(members(&html.host().html()), ["todo:c", "todo:d"]);

    assert_eq!(
        notebook.branch.revision(),
        before,
        "nothing of the window reaches the primary"
    );
    let (primary, _) = notebook.submit("(select (?w :window/list ?l))").await?;
    assert!(
        primary.is_empty(),
        "the primary holds no window: {primary:?}"
    );
    let mut alone = Live::new(notebook.branch.clone()).watch(&subscription)?;
    let mut mount = Mount::new(alone.chains().to_vec())?;
    let mut html = dialog_html::HtmlMount::new(StringHost::default(), places)?;
    html.apply(&mount.apply(alone.poll(&notebook.operator).await?)?)?;
    assert_eq!(
        html.host().html(),
        "",
        "the page kept through the branch sees no session: window"
    );
    Ok(())
}

/// One to-do is a member of two lists without conflict (spike finding
/// 6), each list a keyed collection of its own, and one window query
/// pages either: `list:starred` joins the to-dos whose title is from
/// `c` up to `d`, drawn by `todo/star`.
#[dialog_common::test]
async fn it_pages_a_list_keyed_under_the_list() -> Result<()> {
    const STARRED: &str = r#"
        (deduce (list:starred :list/item* {?title ?t})
          (?t :todo/title ?title)
          ("c" <= ?title)
          (?title < "d"))
        (assert (list:starred :list/view "todo/star"))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, &format!("{PAGED}\n{LISTS}\n{STARRED}")).await?;
    write(
        &mut notebook,
        &format!(
            r#"(assert (todo:a :todo/title "a"))
               (assert (todo:b :todo/title "b"))
               (assert (todo:c :todo/title "c"))
               (assert (todo:d :todo/title "d"))
               (assert (window:1 :window/list list:todos :window/from {} :window/to {}))
               (assert (window:3 :window/list list:starred :window/from {} :window/to {}))"#,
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
            r#"(xyz.list window:1 page: {{:html [:ol {{:data-list list:todos}} [:list-row {{:subject todo:b :data-key {} :data-view "todo/row"}}] [:list-row {{:subject todo:c :data-key {} :data-view "todo/row"}}]]}})"#,
            key("b"),
            key("c"),
        )
    );
    assert_eq!(
        page(&mut notebook, "window:3").await?,
        format!(
            r#"(xyz.list window:3 page: {{:html [:ol {{:data-list list:starred}} [:list-row {{:subject todo:c :data-key {} :data-view "todo/star"}}]]}})"#,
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
