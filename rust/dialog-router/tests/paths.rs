//! Paths written on a branch, and the pages their addresses open.

use anyhow::Result;
use dialog_corpus::{Entity, Selector, Value};
use dialog_notation::Syntax;
use dialog_router::{DOCUMENT, Paths};
use futures_util::TryStreamExt as _;

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The pages the paths of these tests lead to.
const PAGES: &str = r#"(concept :note/title :the app.note/title :as text)
(concept :note/page :the app.note/page :as {:title text})
(rule (deduce (?n :note/page {:title ?title})) (?n :note/title ?title))
(concept :note/other :the app.note/other :as {:title text})
(rule (deduce (?n :note/other {:title ?title})) (?n :note/title ?title))
(view/html (?n :hub/page ?view)
  (?n :note/title ?title)
  (?view = [:p ?title]))
"#;

/// A branch that holds the router's document, [`PAGES`] and `text`.
async fn holding(text: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DOCUMENT).await?;
    notebook.submit(PAGES).await?;
    notebook.submit(text).await?;
    Ok(notebook)
}

async fn read(notebook: &Notebook) -> Result<Paths> {
    Ok(Paths::of(&notebook.branch, &notebook.operator).await?)
}

async fn paths(text: &str) -> Result<Paths> {
    read(&holding(text).await?).await
}

/// What `address` opens: the page, its variables and the path in parts.
fn opened(paths: &Paths, address: &str) -> Option<String> {
    let opened = paths.open(address)?;
    let params = opened.params.iter();
    let params: Vec<_> = params.map(|(name, is)| format!("{name}={is}")).collect();
    let at = Syntax::try_from(&opened.at).expect("a list").to_string();
    let page = opened.page.name.as_str();
    Some(format!("{page} {} {at}", params.join(",")))
}

fn page(paths: &Paths, address: &str) -> Option<String> {
    Some(paths.open(address)?.page.name.to_string())
}

#[dialog_common::test]
async fn it_takes_an_address_apart_as_its_path_says() -> Result<()> {
    let paths = paths(
        r#"(assert (:hub/page :page/path* '[]))
(assert (:note/page :page/path* '[:notes (entity ?note)]))
(assert (:note/page :page/path* '[:one ?note]))
(assert (:note/page :page/path* '[:day ?day ... ?rest]))
(assert (:note/other :page/path* '[(text ?entity) "@" (text ?model)]))
(assert (:note/other :page/path* '[:as ?kind "." ?ending]))
(assert (:note/other :page/path* '["my page/" :a]))
(assert (:note/other :page/path* '["café"]))
(assert (:note/other :page/path* '[:b "/my page/" ?c]))
(assert (:note/other :page/path* '[:x (option ?y)]))"#,
    )
    .await?;
    for (address, is) in [
        ("/", Some("hub/page:  []")),
        (
            "/notes/id:a/b",
            Some("note/page: note=id:a/b [:notes id:a/b]"),
        ),
        (
            "/notes/did%3Akey%3Az1/",
            Some("note/page: note=did:key:z1 [:notes did:key:z1]"),
        ),
        ("/notes/abc", None),
        (
            "/day/1/a/b",
            Some(r#"note/page: day=1,rest=a/b [:day "1" "a" "b"]"#),
        ),
        ("/day/1", Some(r#"note/page: day=1 [:day "1"]"#)),
        (
            "/day/1/a%2Fb/c",
            Some(r#"note/page: day=1,rest=a/b/c [:day "1" "a/b" "c"]"#),
        ),
        ("/day", None),
        (
            "/a/b@c/d",
            Some(r#"note/other: entity=a/b,model=c/d ["a/b" "@" "c/d"]"#),
        ),
        // Each delimiter splits where it is first, and what is last keeps the
        // rest.
        (
            "/a@b@c",
            Some(r#"note/other: entity=a,model=b@c ["a" "@" "b@c"]"#),
        ),
        ("/one/id:a", Some(r#"note/page: note=id:a [:one "id:a"]"#)),
        ("/one/id:a/b", None),
        (
            "/one/id:a%2Fb",
            Some(r#"note/page: note=id:a/b [:one "id:a/b"]"#),
        ),
        (
            "/as/a.b",
            Some(r#"note/other: ending=b,kind=a [:as "a" "." "b"]"#),
        ),
        ("/as/a/b.c", None),
        // An escape in small letters is the same one, and what is none stays as
        // it is.
        ("/caf%c3%a9", Some(r#"note/other:  ["café"]"#)),
        ("/caf%C3%A9", Some(r#"note/other:  ["café"]"#)),
        ("/one/%zz", Some(r#"note/page: note=%zz [:one "%zz"]"#)),
        ("/my%20page/a", Some(r#"note/other:  ["my page/" :a]"#)),
        (
            "/b/my%20page/1",
            Some(r#"note/other: c=1 [:b "/my page/" "1"]"#),
        ),
        ("/x", Some("note/other:  [:x]")),
        ("/x/1", Some(r#"note/other: y=1 [:x "1"]"#)),
        ("/x/1/2", None),
    ] {
        assert_eq!(opened(&paths, address).as_deref(), is, "{address}");
    }
    Ok(())
}

/// What another device wrote may be no path, or lead to a page this branch
/// does not have. It opens nothing, and the others open as before.
#[dialog_common::test]
async fn it_leaves_out_what_is_no_path() -> Result<()> {
    let paths = paths(
        r#"(assert (:hub/page :page/path '[:hub]))
(assert (:note/page :page/path* 5))
(assert (:note/page :page/path* "/notes"))
(assert (:note/page :page/path* '[:a [?x "@" ?y]]))
(assert (:note/page :page/path* '[:i ?x "" ?y]))
(assert (:note/page :page/path* '[:j (text (text ?x))]))
(assert (:note/page :page/path* '[:k (entity (text ?x))]))
(assert (:note/page :page/path* '[:b (other/form ?x)]))
(assert (:note/page :page/path* '[:c []]))
(assert (:note/page :page/path* '[:d {:e ?x}]))
(assert (:note/page :page/path* '[:e ... :f]))
(assert (:note/page :page/path* '[:g ...]))
(assert (:note/page :page/path* '[:h ... ?x ... ?y]))
(assert (:none/page :page/path* '[:none]))
(assert (note:1 :page/path* '[:one]))"#,
    )
    .await?;
    assert_eq!(page(&paths, "/hub").as_deref(), Some("hub/page:"));
    for address in [
        "/notes", "/a/b@c", "/i/xy", "/j/x", "/k/id:x", "/b/x", "/c", "/c/", "/d/x", "/e/f",
        "/g/x", "/h", "/h/x", "/none", "/one",
    ] {
        assert_eq!(page(&paths, address), None, "{address}");
    }
    // Each is told of, and one that leads to no page is a path all the same.
    assert_eq!(paths.unread().len(), 12);
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_out_a_page_that_was_taken_away() -> Result<()> {
    let mut notebook = holding(
        "(assert (:note/page :page/path '[?rest]))
(assert (:hub/page :page/path '[:hub]))",
    )
    .await?;
    let paths = read(&notebook).await?;
    assert_eq!(page(&paths, "/hub").as_deref(), Some("hub/page:"));
    let concluded = Value::Entity("on:concept.hub/page".parse::<Entity>()?);
    let rules = Selector::new()
        .the("dialog.rule/derives".parse()?)
        .is(concluded);
    let rules = notebook.branch.claims().select(rules);
    let rules = rules.perform(&notebook.operator).await?;
    let rules: Vec<_> = rules.map_ok(|rule| rule.to_owned()).try_collect().await?;
    assert!(!rules.is_empty());
    for rule in rules {
        let gone = format!("(uninstall {})", rule?.of);
        notebook.submit(&gone).await?;
    }
    let paths = read(&notebook).await?;
    assert_eq!(page(&paths, "/hub").as_deref(), Some("note/page:"));
    Ok(())
}

/// A page may be a concept that no rule concludes, with the view of it apart.
/// One the branch does not declare is no page.
#[dialog_common::test]
async fn it_opens_a_page_that_no_rule_concludes() -> Result<()> {
    let paths = paths(
        "(concept :shelf/page :the app.shelf/page :as text)
(assert (:shelf/page :page/path '[:shelf (text ?rest)]))
(assert (:shelf/none :page/path '[:none]))
",
    )
    .await?;
    let opened = paths.open("/shelf/a/b").expect("a page").page;
    assert_eq!(opened.name.as_str(), "shelf/page:");
    assert_eq!(opened.concept.as_str(), "app.shelf/page:");
    assert!(!opened.view);
    assert_eq!(page(&paths, "/none"), None);
    Ok(())
}

/// Markup may be stored and not concluded: such a page was not taken away.
#[dialog_common::test]
async fn it_opens_a_page_whose_markup_is_stored() -> Result<()> {
    let page_only = "(concept :shelf/page :the app.shelf/page :as {:html any})
(assert (:shelf/page :page/path '[:shelf]))
";
    assert_eq!(page(&paths(page_only).await?, "/shelf"), None);
    let stored = format!("{page_only}(assert (tab:1 :shelf/page {{:html '[:p \"Shelf\"]}}))\n");
    let paths = paths(&stored).await?;
    assert!(paths.open("/shelf").expect("a page").page.view);
    Ok(())
}

/// The most literal path wins, whichever was written first.
#[dialog_common::test]
async fn it_opens_the_most_literal_path() -> Result<()> {
    let paths = paths(
        r#"(assert (:note/other :page/path* '[... ?rest]))
(assert (:hub/page :page/path* '[:notes :new]))
(assert (:note/page :page/path* '[:notes ?note]))
(assert (:note/other :page/path* '[:notes ?note "@" ?model]))"#,
    )
    .await?;
    for (address, is) in [
        ("/notes/new", "hub/page:"),
        ("/notes/a", "note/page:"),
        ("/notes/a/b", "note/other:"),
        ("/notes/a@b", "note/other:"),
        ("/else/b", "note/other:"),
    ] {
        assert_eq!(page(&paths, address).as_deref(), Some(is), "{address}");
    }
    Ok(())
}

/// Of two pages at one path the one written last wins, and the space's own
/// over one that came with a library.
#[dialog_common::test]
async fn it_opens_the_spaces_own_page_and_then_the_newest() -> Result<()> {
    let mut notebook = holding("(assert (:note/page :page/path '[:notes ?note]))").await?;
    notebook
        .submit("(assert (:note/other :page/path '[:notes ?id]))")
        .await?;
    let paths = read(&notebook).await?;
    assert_eq!(page(&paths, "/notes/a").as_deref(), Some("note/other:"));

    let library = notebook.branch.revision().expect("a head").version();
    let paths =
        Paths::over_library(&notebook.branch, |at| *at == library, &notebook.operator).await?;
    assert_eq!(page(&paths, "/notes/a").as_deref(), Some("note/page:"));
    Ok(())
}

/// The routes Tonk has today, each beside the path it becomes: `{name}` takes
/// one part, `{*name}` may hold slashes.
const TONK: [&[(&str, &str)]; 2] = [
    &[
        ("/", "[]"),
        (
            "/{*entity}@{*model}!{*view}",
            r#"[(text ?entity) "@" (text ?model) "!" (text ?view)]"#,
        ),
        (
            "/{*entity}@{*model}",
            r#"[(text ?entity) "@" (text ?model)]"#,
        ),
        ("/{*model}", "[(text ?model)]"),
        ("/notebook", "[:notebook]"),
        ("/notebook/{*entity}", "[:notebook (text ?entity)]"),
        ("/console/tree", "[:console :tree]"),
        ("/console/tree/{*entity}", "[:console :tree (text ?entity)]"),
    ],
    &[
        ("/", "[]"),
        ("/settings", "[:settings]"),
        ("/settings/link", "[:settings :link]"),
        ("/join", "[:join]"),
        ("/join/{*url}", "[:join (text ?url)]"),
        ("/space/{id}", "[:space ?id]"),
        ("/space/{id}/{*rest}", "[:space ?id (text ?rest)]"),
        ("/{*rest}", "[(text ?rest)]"),
    ],
];

/// What an address opens of the routes above, by today's patterns.
#[dialog_common::test]
async fn it_opens_what_tonks_patterns_open() -> Result<()> {
    let opens: [&[(&str, &str, &str)]; 2] = [
        &[
            ("/", "/", ""),
            ("/notebook/", "/notebook", ""),
            (
                "/notebook/id:n/a/b",
                "/notebook/{*entity}",
                "entity=id:n/a/b",
            ),
            (
                "/notebook@m",
                "/{*entity}@{*model}",
                "entity=notebook,model=m",
            ),
            ("/console/tree/x", "/console/tree/{*entity}", "entity=x"),
            ("/console", "/{*model}", "model=console"),
            ("/tonk/person", "/{*model}", "model=tonk/person"),
            (
                "/tonk:bob@tonk/person",
                "/{*entity}@{*model}",
                "entity=tonk:bob,model=tonk/person",
            ),
            (
                "/id:a/b@tonk/person!a/b",
                "/{*entity}@{*model}!{*view}",
                "entity=id:a/b,model=tonk/person,view=a/b",
            ),
            ("/id:a@b@c", "/{*entity}@{*model}", "entity=id:a,model=b@c"),
            ("/id:a!b", "/{*model}", "model=id:a!b"),
        ],
        &[
            ("/settings/link", "/settings/link", ""),
            ("/settings/x", "/{*rest}", "rest=settings/x"),
            (
                "/join/https://a.b/c?d",
                "/join/{*url}",
                "url=https://a.b/c?d",
            ),
            ("/space/", "/{*rest}", "rest=space"),
            ("/space/abc/", "/space/{id}", "id=abc"),
            ("/space/did%3Akey%3Az1", "/space/{id}", "id=did:key:z1"),
            (
                "/space/main@home:did/x@y!z",
                "/space/{id}/{*rest}",
                "id=main@home:did,rest=x@y!z",
            ),
        ],
    ];
    for (routes, opens) in TONK.iter().zip(opens) {
        let pages = routes.iter().enumerate().map(|(at, (_, path))| {
            format!(
                "(view/html (?n :page/p{at} [:p ?title]) (?n :note/title ?title))
(assert (:page/p{at} :page/path '{path}))
"
            )
        });
        let paths = paths(&pages.collect::<String>()).await?;
        for (address, pattern, took) in opens {
            let opened = paths.open(address).expect(address);
            let at = routes.iter().position(|(is, _)| is == pattern);
            let page = format!("page/p{}:", at.expect(pattern));
            let params = opened.params.iter();
            let params: Vec<_> = params.map(|(name, is)| format!("{name}={is}")).collect();
            let opened = (opened.page.name.as_str(), params.join(","));
            assert_eq!(opened, (page.as_str(), took.to_string()), "{address}");
        }
    }
    Ok(())
}
