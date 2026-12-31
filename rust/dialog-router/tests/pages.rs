//! Pages written with `view/route`, opened by address and drawn on the tab
//! the address was opened in.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::Error;
use dialog_repository::Download;
use dialog_router::{DOCUMENT, Paths};

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
#[path = "support/pages.rs"]
mod support;
use session::Notebook;
use support::{draw, drawn, holding};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const NOTES: &str = r#"(concept :note/title :the demo.note/title :as text)
(assert (note:1 :note/title "First"))
"#;

/// The example of the README: the page is drawn on the tab its path is open
/// in, and on no other.
#[dialog_common::test]
async fn it_opens_and_draws_the_page_of_the_readme() -> Result<()> {
    let readme = include_str!("../README.md");
    let page = readme.split("```clj\n").nth(1).expect("an example");
    let page = page.split("```").next().expect("an example");
    let first = r#"(assert (note:1 :note/title "First"))"#;
    let mut notebook = holding(&[page, first]).await?;
    assert_eq!(
        drawn(&mut notebook, "/notes/note:1", "tab:1").await?,
        "<h1>First</h1>"
    );
    assert_eq!(draw(&notebook, "notes/page", "tab:2").await?, "");
    Ok(())
}

/// What a variable may hold is said in the page's condition as in its stored
/// path, and changes nothing of what the page is given.
#[dialog_common::test]
async fn it_draws_a_page_whose_values_hold_slashes() -> Result<()> {
    let page = r#"(view/route (?tab :item/page ?view)
  (?tab :route/path [(entity ?item) "@" (text ?model) "!" ?view-name])
  (?item :note/title ?title)
  (?view = [:p {:title ?view-name} ?title " as " ?model]))"#;
    let slashed = r#"(assert (note:a/b :note/title "Slashed"))"#;
    for documents in [&[NOTES, slashed, page][..], &[NOTES, page, slashed]] {
        let mut notebook = holding(documents).await?;
        assert_eq!(
            drawn(&mut notebook, "/note:a/b@app/note!card", "tab:1").await?,
            r#"<p title="card">Slashed as app/note</p>"#
        );
        let paths = Paths::of(&notebook.branch, &notebook.operator).await?;
        assert_eq!(paths.open("/a/b@app/note!card"), None);
    }
    Ok(())
}

/// What is left of a path is a list in the page too, and may be none.
#[dialog_common::test]
async fn it_draws_what_is_left_of_a_path() -> Result<()> {
    let page = r#"(view/route (?tab :files/page ?view)
  (?tab :route/path [:files ?drive ... ?folders])
  (?view = [:p {:title ?folders} ?drive]))"#;
    let mut notebook = holding(&[page]).await?;
    for (address, tab, is) in [
        ("/files/c", "tab:1", "[]"),
        (
            "/files/c/one/two",
            "tab:2",
            "[&quot;one&quot; &quot;two&quot;]",
        ),
    ] {
        let page = drawn(&mut notebook, address, tab).await?;
        assert_eq!(page, format!("<p title=\"{is}\">c</p>"), "{address}");
    }
    Ok(())
}

/// One view, read by a route for each of its paths, is drawn at each: from one
/// document or from two, and on a replica that got it by a pull.
#[dialog_common::test]
async fn it_draws_one_view_at_several_paths() -> Result<()> {
    let view = "(view/html (?tab :hub/view ?view)
  (?tab :route/path [?section])
  (?view = [:h1 ?section]))
";
    let routes = "(view/route (?tab :hub/account ?view)
  (?tab :route/path [:account])
  (?tab :hub/view {:html ?hub})
  (?view = [:main ?hub]))
(view/route (?tab :hub/settings ?view)
  (?tab :route/path [:settings])
  (?tab :hub/view {:html ?hub})
  (?view = [:main ?hub]))
";
    let whole = format!("{view}{routes}");
    for documents in [&[&*whole][..], &[view, routes]] {
        let (mut first, mut second) = Notebook::open_two().await?;
        first.submit(DOCUMENT).await?;
        for document in documents {
            first.submit(document).await?;
        }
        let upstream = second.branch.set_upstream(&first.branch);
        upstream.perform(&second.operator).await?;
        let pull = second.branch.pull(Download::MinimalRanges);
        pull.perform(&second.operator).await?;
        for notebook in [&mut first, &mut second] {
            for (section, tab) in [("account", "tab:1"), ("settings", "tab:2")] {
                assert_eq!(
                    drawn(notebook, &format!("/{section}"), tab).await?,
                    format!("<main><h1>{section}</h1></main>")
                );
            }
        }
    }
    Ok(())
}

/// A path that no router reads is refused where it is written, with nothing of
/// the document stored, and one that is accepted opens.
#[dialog_common::test]
async fn it_refuses_a_path_that_opens_nothing() -> Result<()> {
    let route = |path: &str| {
        format!(
            "(view/route (?tab :notes/page ?view)
  (?tab :route/path {path})
  (?view = [:h1 \"here\"]))"
        )
    };
    for (path, address) in [
        ("[]", "/"),
        ("[:n :b/c]", "/n/b/c"),
        ("[:n ?a]", "/n/1"),
        ("[:n (text ?a)]", "/n/1/2"),
        ("[:n (entity ?a)]", "/n/id:a/b"),
        ("[:n ... ?a]", "/n"),
        ("[... ?a :n]", "/1/2/n"),
        ("[:n (option ?a)]", "/n"),
        ("[:n (option (text ?a))]", "/n/1/2"),
        ("[?a \"@\" ?b]", "/1@2"),
        ("[?a ?a]", "/1/1"),
    ] {
        let mut notebook = holding(&[NOTES]).await?;
        notebook.submit(&route(path)).await?;
        let paths = Paths::of(&notebook.branch, &notebook.operator).await?;
        assert!(paths.open(address).is_some(), "{path}: {address}");
        assert!(paths.unread().is_empty(), "{path}");
    }
    let made = "a path is made of keywords, texts and variables";
    let variable = "what a path takes is a variable";
    let typed = "a path takes a text or an entity";
    for (path, why) in [
        ("[:n [?a]]", made),
        ("[:n {:e ?a}]", made),
        ("[:n 5]", made),
        ("[:n \"\" ?a]", "an empty text"),
        ("[:n (text (text ?a))]", variable),
        ("[:n (entity :b)]", variable),
        ("[:n ... :b]", variable),
        ("[:n (option [?a])]", variable),
        ("[:n (integer ?a)]", typed),
        ("[:n (option (integer ?a))]", typed),
        ("[:n (natural ?a)]", typed),
        ("[:n (float ?a)]", typed),
        ("[:n (boolean ?a)]", typed),
        ("[:n (bytes ?a)]", typed),
        ("[:n (keyword ?a)]", typed),
        ("[:n (symbol ?a)]", typed),
        ("[:n (some ?a)]", typed),
        ("[:n (any ?a)]", typed),
        ("[:n shop:a]", made),
        ("[:n (other/form ?a)]", "parentheses are not data"),
        ("[:n (option ?a) :b]", "as the last part"),
        ("[:n ... ?a ... ?b]", "stands twice in a list"),
    ] {
        let mut notebook = holding(&[NOTES]).await?;
        let refused = notebook.submit(&route(path)).await;
        let Err(error) = refused else {
            panic!("{path} is accepted")
        };
        let error = format!("{error:#}");
        assert!(error.contains(why), "{path}: {error}");
        let paths = Paths::of(&notebook.branch, &notebook.operator).await?;
        assert_eq!(paths.open("/n/1"), None, "{path}");
        assert!(paths.unread().is_empty(), "{path}");
    }
    Ok(())
}

/// A route has one path, as a condition, and what is no route is refused
/// where it is written, with nothing of the document stored.
#[dialog_common::test]
async fn it_refuses_a_route_without_one_path() -> Result<()> {
    for (route, why) in [
        (
            "(view/route (?tab :notes/page ?view)
  (?note :note/title ?title)
  (?view = [:h1 ?title]))",
            "a route needs its path as a condition",
        ),
        (
            "(view/route (?tab :notes/page ?view)
  (?tab :route/path [:notes ?a])
  (?tab :route/path [:other ?a])
  (?view = [:h1 ?a]))",
            "a route has one path",
        ),
    ] {
        let mut notebook = holding(&[NOTES]).await?;
        let refused = notebook
            .submit(route)
            .await
            .map_err(|error| error.downcast::<Error>());
        let Err(Ok(error)) = refused else {
            panic!("{route}: {refused:?}")
        };
        assert!(error.to_string().contains(why), "{error}");
        let paths = Paths::of(&notebook.branch, &notebook.operator).await?;
        assert_eq!(paths.open("/notes/x"), None);
    }
    Ok(())
}
