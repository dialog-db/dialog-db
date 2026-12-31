//! A view that passes another view's markup on as its own, `(view/html (?t
//! :hub/account ?view) … (?t :hub/view ?view))`, is stored, synced and drawn
//! as that markup.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::live::Live;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Step, apply, check_on};
use dialog_repository::Download;

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const TABS: &str = r#"(concept :tab/path :the app.tab/path :as text)
(concept :tab/user :the app.tab/user :as text)
(concept :tab/raw :the app.tab/raw :as {:html any})
(assert (tab:1 :tab/raw {:html "text"}))
(assert (tab:1 :tab/path "account" :tab/user "Ann" :tab/user* "Bob"))
"#;

const VIEW: &str = "(view/html (?tab :hub/view ?view)
  (?tab :tab/path ?path)
  (?tab :tab/user* ?user)
  (?view = [:section [:h1 ?path] ... (distinct [:p ?user])]))
";

const PASSED: &str = r#"(view/html (?tab :hub/account ?view)
  (?tab :tab/path "account")
  (?tab :hub/view ?view))
(view/html (?tab :hub/settings ?view)
  (?tab :tab/path "settings")
  (?tab :hub/view {:html ?view}))
"#;

async fn draw(notebook: &Notebook, view: &str) -> Result<String> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let select = format!("(select (tab:1 :{view} {{:html ?view}}))");
    let checked = check_on(&analyzer, &notebook.branch, &select, &notebook.operator).await?;
    let refused: Vec<_> = checked.refusals().map(|why| why.message.clone()).collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let subscription = checked.steps().iter().find_map(|step| match step {
        Step::Subscribed(subscription) => Some(subscription),
        _ => None,
    });
    let Some(subscription) = subscription else {
        anyhow::bail!("no view: {:?}", checked.steps())
    };
    let live = Live::new(notebook.branch.clone());
    let policies = dialog_html::policies();
    let frame = live.once(subscription, &policies, &notebook.operator);
    let (places, frame) = frame.await?;
    Ok(dialog_html::render(places, frame)?)
}

/// `text` written by a session that knows only what the branch holds.
async fn write(notebook: &Notebook, text: &str) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check_on(&analyzer, &notebook.branch, text, &notebook.operator).await?;
    apply(
        &mut analyzer,
        &notebook.branch,
        &checked,
        &notebook.operator,
    )
    .await?;
    Ok(())
}

#[dialog_common::test]
async fn it_draws_a_view_that_passes_another_on() -> Result<()> {
    let markup = "<section><h1>account</h1><p>Ann</p><p>Bob</p></section>";
    let whole = format!("{VIEW}{PASSED}");
    for documents in [&[&*whole][..], &[VIEW, PASSED]] {
        let (mut first, second) = Notebook::open_two().await?;
        first.submit(TABS).await?;
        for document in documents {
            if let Err(error) = first.submit(document).await {
                anyhow::bail!("{error:#}\n{document}");
            }
        }
        let upstream = second.branch.set_upstream(&first.branch);
        upstream.perform(&second.operator).await?;
        let pull = second.branch.pull(Download::MinimalRanges);
        pull.perform(&second.operator).await?;
        for notebook in [&first, &second] {
            assert_eq!(draw(notebook, "hub/account").await?, markup);
            assert_eq!(draw(notebook, "hub/settings").await?, "");
        }
    }
    Ok(())
}

/// A value that is no markup is refused where the view is written.
#[dialog_common::test]
async fn it_refuses_to_pass_on_what_is_no_markup() -> Result<()> {
    for view in [
        "(view/html (?tab :hub/account ?view) (?tab :tab/path ?view))",
        "(view/html (?tab :hub/account ?view) (?tab :tab/raw ?view))",
        "(view/html (?tab :hub/account ?view) (?tab :tab/raw {:html ?view}))",
        "(view/html (?tab :hub/account ?view) (?tab :tab/path _) (unless (?tab :tab/user ?view)))",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(TABS).await?;
        let refused = notebook.submit(view).await;
        let refused = refused.map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Unmarked(_, name))) if name == "view"),
            "{view}: {refused:?}"
        );
    }
    Ok(())
}

const TITLE: &str = "(concept :t/title :the app.t/title :as text)
(assert (tab:1 :t/title \"one\"))
";
const DRAWN: &str = "(view/html (?t :v/b [:p ?title]) (?t :t/title ?title))";
const ON: &str = "(view/html (?t :v/a ?view) (?t :v/b ?view))";
const BACK: &str = "(view/html (?t :v/b ?view) (?t :v/a ?view))";
const AROUND: &str = "(view/html (?t :v/b [:div ?view]) (?t :v/a {:html ?view}))";

/// Views that come to pass themselves on have no markup: the one that closes
/// the ring is refused, whichever document the others are in.
#[dialog_common::test]
async fn it_refuses_a_ring_of_views_in_one_document() -> Result<()> {
    let itself = "(view/html (?t :v/a ?view) (?t :v/a ?view))";
    let three = "(view/html (?t :v/a ?view) (?t :v/b ?view))
(view/html (?t :v/b ?view) (?t :v/c ?view))
(view/html (?t :v/c ?view) (?t :v/a ?view))";
    let (two, around) = (format!("{ON}\n{BACK}"), format!("{ON}\n{AROUND}"));
    for ring in [itself, &two, &around, three] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(TITLE).await?;
        let refused = notebook.submit(ring).await;
        let refused = refused.map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(
                &refused,
                Err(Ok(Error::Shape(ShapeError::Recursive { .. })))
            ),
            "{ring}: {refused:?}"
        );
    }
    Ok(())
}

/// The refusal takes no page down: what was drawn before is drawn after it,
/// also on a replica that got the views by a sync and closes the ring there.
#[dialog_common::test]
async fn it_keeps_drawing_after_a_ring_is_refused() -> Result<()> {
    let (mut first, second) = Notebook::open_two().await?;
    for document in [TITLE, DRAWN, ON] {
        first.submit(document).await?;
    }
    let upstream = second.branch.set_upstream(&first.branch);
    upstream.perform(&second.operator).await?;
    let pull = second.branch.pull(Download::MinimalRanges);
    pull.perform(&second.operator).await?;
    let on = |view: &str, read: &str| format!("(view/html (?t :{view} ?view) (?t :{read} ?view))");
    let (one, other) = (on("v/b", "v/c"), on("v/c", "v/a"));
    let (three, turned) = (format!("{one}\n{other}"), format!("{other}\n{one}"));
    for notebook in [&first, &second] {
        for ring in [BACK, &three, &turned, AROUND] {
            assert_eq!(draw(notebook, "v/a").await?, "<p>one</p>");
            let refused = write(notebook, ring).await;
            let refused = refused.map_err(|error| format!("{error:#}"));
            // With an element in the ring it is the commit that refuses it.
            let why = match ring {
                AROUND => "deepens",
                _ => "never of itself",
            };
            assert!(
                matches!(&refused, Err(said) if said.contains(why)),
                "{ring}: {refused:?}"
            );
            assert_eq!(draw(notebook, "v/a").await?, "<p>one</p>");
            assert_eq!(draw(notebook, "v/b").await?, "<p>one</p>");
        }
    }
    Ok(())
}

/// A page draws one view's markup: a variable two premises bind passes none on.
#[dialog_common::test]
async fn it_refuses_two_views_in_one_variable() -> Result<()> {
    for second in ["(?t :v/c ?view)", "(?t :t/title ?view)"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(TITLE).await?;
        notebook.submit(DRAWN).await?;
        notebook.submit(&DRAWN.replace(":v/b", ":v/c")).await?;
        let view = format!("(view/html (?t :v/a ?view) (?t :v/b ?view) {second})");
        let refused = notebook.submit(&view).await;
        let refused = refused.map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Unmarked(_, name))) if name == "view"),
            "{view}: {refused:?}"
        );
    }
    Ok(())
}

/// A view that read this one and no longer does can be passed on by it.
#[dialog_common::test]
async fn it_passes_on_a_view_that_read_it_before() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for document in [TITLE, &DRAWN.replace(":v/b", ":v/a"), AROUND] {
        notebook.submit(document).await?;
    }
    assert_eq!(draw(&notebook, "v/b").await?, "<div><p>one</p></div>");
    notebook.submit(DRAWN).await?;
    write(&notebook, ON).await?;
    assert_eq!(draw(&notebook, "v/a").await?, "<p>one</p>");
    Ok(())
}

/// Two replicas that close a ring between them, each with a view the other had
/// not seen, take no page down and no file of the application's with it: the
/// same views are taken again, as at each start, and what else is there lands.
#[dialog_common::test]
async fn it_takes_an_unchanged_view_that_a_peer_made_a_ring_of() -> Result<()> {
    let on = |view: &str, read: &str| format!("(view/html (?t :{view} ?view) (?t :{read} ?view))");
    let around = |view: &str, read: &str| {
        format!("(view/html (?t :{view} [:div ?view]) (?t :{read} {{:html ?view}}))")
    };
    let (a, b) = ("v/a", "v/b");
    for (one, other) in [
        (on(a, b), on(b, a)),
        (around(a, b), around(b, a)),
        (on(a, b), around(b, a)),
        (around(a, b), on(b, a)),
    ] {
        let (mut first, second) = Notebook::open_two().await?;
        for document in [TITLE, DRAWN, &DRAWN.replace(":v/b", ":v/a")] {
            first.submit(document).await?;
        }
        let upstream = second.branch.set_upstream(&first.branch);
        upstream.perform(&second.operator).await?;
        let pull = second.branch.pull(Download::MinimalRanges);
        pull.perform(&second.operator).await?;
        write(&first, &one).await?;
        write(&second, &other).await?;
        let pull = second.branch.pull(Download::MinimalRanges);
        pull.perform(&second.operator).await?;
        let drawn = (draw(&second, a).await?, draw(&second, b).await?);
        assert!(drawn.0.contains("<p>one</p>"), "{one} {other}: {drawn:?}");
        assert!(drawn.1.contains("<p>one</p>"), "{one} {other}: {drawn:?}");
        for (at, view) in [&other, &one, &other].into_iter().enumerate() {
            let new = format!("(view/html (?t :v/c [:i \"{at}\" ?title]) (?t :t/title ?title))");
            write(&second, &format!("{view}\n{new}")).await?;
            let html = draw(&second, "v/c").await?;
            assert!(html.contains(&at.to_string()), "{html}");
            let now = (draw(&second, a).await?, draw(&second, b).await?);
            assert_eq!(now, drawn, "{one} {other}");
        }
    }
    Ok(())
}

/// Rules of one relation add up: a rule of a list may read the page that
/// reads the list, where another gives the list too, and passes no view on by
/// it. It reads every page and the page every list, `*`: where either decides
/// on the one that won, the two close a cycle, and the commit refuses it.
#[dialog_common::test]
async fn it_takes_a_rule_of_a_list_that_reads_its_page() -> Result<()> {
    let back = "(rule (deduce (?t :l/b [?x])) (?t :t/title ?x) (?t :v/a* {:html _}))";
    let page = "(view/html (?t :v/a [:p ?x]) (?t :t/title ?x) (?t :l/b* [?x]))";
    let closes = |rule: &str| rule.replace('*', "");
    for (page, back, taken) in [
        (page.to_string(), back.to_string(), true),
        (closes(page), back.to_string(), false),
        (page.to_string(), closes(back), false),
        (closes(page), closes(back), false),
    ] {
        let notebook = Notebook::open().await?;
        for document in [
            TITLE,
            "(concept :l/b :the app.l/b :as any)
             (concept :v/a :the app.v/a :as {:html any})",
            "(rule (deduce (?t :l/b [?x])) (?t :t/title ?x))",
            page.as_str(),
        ] {
            write(&notebook, document).await?;
        }
        let before = notebook.branch.revision();
        match write(&notebook, &back).await {
            Ok(()) => assert!(taken, "{page} {back}"),
            Err(refused) => {
                let said = format!("{refused:#}");
                assert!(!taken && said.contains("closes-cycle: "), "{said}");
                assert_eq!(notebook.branch.revision(), before, "{said}");
            }
        }
        assert_eq!(draw(&notebook, "v/a").await?, "<p>one</p>");
    }
    Ok(())
}

/// One document may take a ring apart as it passes a view on: what it defines
/// anew is read as it says, and not as the branch holds it.
#[dialog_common::test]
async fn it_reads_a_view_as_the_document_defines_it() -> Result<()> {
    let back = "(view/html (?t :v/c ?view) (?t :v/a ?view))";
    let anew = DRAWN.replace(":v/b", ":v/c").replace(":p ", ":h2 ");
    let on = "(view/html (?t :v/a ?view) (?t :v/c ?view))";
    for document in [format!("{anew}\n{on}"), format!("{on}\n{anew}")] {
        let notebook = Notebook::open().await?;
        for before in [TITLE, &DRAWN.replace(":v/b", ":v/a"), back] {
            write(&notebook, before).await?;
        }
        write(&notebook, &document).await?;
        assert_eq!(draw(&notebook, "v/a").await?, "<h2>one</h2>");
        assert_eq!(draw(&notebook, "v/c").await?, "<h2>one</h2>");
    }
    Ok(())
}
