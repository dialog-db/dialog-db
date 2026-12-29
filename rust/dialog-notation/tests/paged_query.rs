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
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Step, stage};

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
(assert (message:1 :message/at "0010" :message/body "one"))
(assert (message:2 :message/at "0020" :message/body "two"))
(assert (message:3 :message/at "0030" :message/body "three"))
(assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from "b" :in :session)) (assert (window:1 :window/to "d" :in :session))
(assert (window:2 :window/list list:messages :in :session)) (assert (window:2 :window/from "0015" :in :session)) (assert (window:2 :window/to "0100" :in :session))
"#;

/// The select `asked`, checked after the documents, as the subscription
/// [`Live::watch`] keeps.
fn subscription_of(asked: &str) -> Result<Subscription> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{PAGED}\n{LISTS}\n{asked}"));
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

/// One query pages both lists, one by title and one by time: each
/// window shows the members of its own list whose key is in its range,
/// in key order, each a place naming the member and its view.
#[dialog_common::test]
async fn it_pages_two_lists_by_one_query() -> Result<()> {
    let mut notebook = opened().await?;
    assert_eq!(
        page(&mut notebook, "window:1").await?,
        concat!(
            r#"(window:1 :list/page {:html [:ol {:data-list list:todos} "#,
            r#"[:list-row {:subject todo:b :data-key "b" :data-view "todo/row"}] "#,
            r#"[:list-row {:subject todo:c :data-key "c" :data-view "todo/row"}]]})"#
        )
    );
    assert_eq!(
        page(&mut notebook, "window:2").await?,
        concat!(
            r#"(window:2 :list/page {:html [:ol {:data-list list:messages} "#,
            r#"[:list-row {:subject message:2 :data-key "0020" :data-view "message/row"}] "#,
            r#"[:list-row {:subject message:3 :data-key "0030" :data-view "message/row"}]]})"#
        )
    );
    Ok(())
}

/// The renderer draws each row by the view the row names, which the
/// list the member joined names: the to-dos as items, the messages as
/// paragraphs.
#[dialog_common::test]
async fn it_draws_each_row_by_the_view_its_list_names() -> Result<()> {
    let mut notebook = opened().await?;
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
            r#"(todo:b :todo/row {:html [:li "b"]})"#,
            r#"(todo:c :todo/row {:html [:li "c"]})"#,
            r#"(message:2 :message/row {:html [:p [:time "0020"] " " "two"]})"#,
            r#"(message:3 :message/row {:html [:p [:time "0030"] " " "three"]})"#,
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

    // A member of list:messages under a key inside window:1's range:
    // the window names list:todos, so its page makes no edit, while the
    // message's own list holds it.
    write(
        &mut notebook,
        r#"(assert (message:4 :message/at "bc" :message/body "another list"))"#,
    )
    .await?;
    let other = notebook.frame(&mut page).await?;
    assert!(other.is_empty(), "{other:?}");
    let (members, _) = notebook
        .submit(r#"(select (list:messages :list/item* {"bc" ?m}))"#)
        .await?;
    assert_eq!(
        members.len(),
        1,
        "message:4 is a member of list:messages: {members:?}"
    );

    write(
        &mut notebook,
        r#"(assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from "c" :in :session)) (assert (window:1 :window/to "e" :in :session))"#,
    )
    .await?;
    let moved_to = notebook.frame(&mut page).await?;
    assert_eq!(moved(&moved_to), (1, 2), "{moved_to:?}");
    assert_eq!(keys(&page), ["c", "d"]);
    Ok(())
}

/// The bounds read from the window's `session:` facts by a concept of
/// its span (spike finding 2): the keys of the members of the window's
/// list in its range, which a `deduce` concludes. The bounds were the
/// query's own parameters; parameters no premise binds went with `query`
/// (2026-12-13), and the window holds them. Moving the window moves the
/// span.
#[dialog_common::test]
async fn it_takes_bounds_from_the_windows_session_facts() -> Result<()> {
    let mut notebook = opened().await?;
    write(
        &mut notebook,
        r#"(concept :list/span :the demo.list/span :as {:key text}) (rule (deduce (?w :list/span* {:key ?k}))
             (?w :window/list ?l :in :session) (?w :window/from ?lo :in :session) (?w :window/to ?hi :in :session)
             (?l :list/item* {?k ?r})
             (?lo <= ?k)
             (?k < ?hi))"#,
    )
    .await?;
    let (span, diagnostics) = notebook
        .submit("(select (?w :list/span* {:key ?k}))")
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        span,
        [
            r#"(window:1 :list/span* {:key "b"})"#,
            r#"(window:1 :list/span* {:key "c"})"#,
            r#"(window:2 :list/span* {:key "0020"})"#,
            r#"(window:2 :list/span* {:key "0030"})"#,
        ]
    );

    write(
        &mut notebook,
        r#"(assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from "c" :in :session)) (assert (window:1 :window/to "e" :in :session))"#,
    )
    .await?;
    let (span, diagnostics) = notebook
        .submit("(select (window:1 :list/span* {:key ?k}))")
        .await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        span,
        [
            r#"(window:1 :list/span* {:key "c"})"#,
            r#"(window:1 :list/span* {:key "d"})"#,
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
    let defined: Checked = check(&analyzer, &format!("{PAGED}\n{LISTS}"));
    analyzer.applied(&defined);
    anyhow::ensure!(defined.refusals().next().is_none(), "the documents check");
    let before = notebook.branch.revision();
    let mut staged = async |text: &str| -> Result<()> {
        let checked = check(&analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text} was refused: {refused:?}");
        }
        let (transaction, _) =
            stage(stack.transaction(), &analyzer, &checked, &notebook.operator).await?;
        analyzer.applied(&checked);
        transaction
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;
        Ok(())
    };
    staged(r#"(assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from "b" :in :session)) (assert (window:1 :window/to "d" :in :session))"#)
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
    staged(r#"(assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from "c" :in :session)) (assert (window:1 :window/to "e" :in :session))"#)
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
        (rule (deduce (list:starred :list/item* {?title ?t}))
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
               (assert (window:1 :window/list list:todos :in :session)) (assert (window:1 :window/from {} :in :session)) (assert (window:1 :window/to {} :in :session))
               (assert (window:3 :window/list list:starred :in :session)) (assert (window:3 :window/from {} :in :session)) (assert (window:3 :window/to {} :in :session))"#,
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
            r#"(window:1 :list/page {{:html [:ol {{:data-list list:todos}} [:list-row {{:subject todo:b :data-key {} :data-view "todo/row"}}] [:list-row {{:subject todo:c :data-key {} :data-view "todo/row"}}]]}})"#,
            key("b"),
            key("c"),
        )
    );
    assert_eq!(
        page(&mut notebook, "window:3").await?,
        format!(
            r#"(window:3 :list/page {{:html [:ol {{:data-list list:starred}} [:list-row {{:subject todo:c :data-key {} :data-view "todo/star"}}]]}})"#,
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
