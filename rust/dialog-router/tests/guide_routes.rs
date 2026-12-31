//! The examples of the guide's chapter on addresses (`guide/src/routes.md`),
//! each written here as it is there, in the chapter's order, on the list and
//! the views of the chapters before it: the page each address opens, what it
//! draws, and what is stored.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{Error, Syntax};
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

/// The list with its commands, as the chapters before leave it, and an item
/// with a tag that holds a slash.
const LIST: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/tag :the demo.grocery/tag :as text)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})

(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source ?ticked :fallback false} coalesce ?done))

(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/add :the demo.grocery/add :as {:name text :shop entity})
(concept :grocery/rename :the demo.grocery/rename :as {:item entity :name text})
(concept :grocery/clear :the demo.grocery/clear :as {:shop entity})

(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (?item :grocery/name ?name :grocery/shop ?shop :grocery/done false)))

(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/shop ?shop :grocery/done true)
  (retract (?item :grocery/name _))
  (retract (?item :grocery/shop _))
  (retract (?item :grocery/tag* _))
  (retract (?item :grocery/done _)))

(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:3 :grocery/name "Rye bread" :grocery/shop shop:bakery :grocery/done false))
(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery))
(assert (item:5 :grocery/name "Butter" :grocery/shop shop:market))
(assert (item:6 :grocery/name "Limes" :grocery/shop shop:market :grocery/tag* "fruit/citrus"))
"#;

const ROW: &str = r#"
; An item as a line with a checkbox.
(view/html (?item :grocery/row [:li
                                [:input {:type "checkbox" :checked ?done
                                         :onchange (:grocery/toggle! {:item ?item})}]
                                ?name])
  (?item :grocery/item {:name ?name :done ?done}))
"#;

const SHOP: &str = r#"
; A shop: the items to get there, a field to add one, and a button to clear.
(view/html (?shop :shop/list [:section
                              [:h2 ?where]
                              [:ul ... (distinct ?row)]
                              [:form {:onsubmit {:assert (:grocery/add! {:name .currentTarget.elements.name.value
                                                                         :shop ?shop})
                                                 :prevent-default true}}
                               [:input {:name "name" :placeholder "Add an item"}]]
                              [:button {:onclick (:grocery/clear! {:shop ?shop})} "Clear the basket"]])
  (?shop :shop/name ?where)
  (?item :grocery/shop ?shop)
  (?item :grocery/row {:html ?row}))
"#;

const HOME: &str = r#"
; The first page: every shop, as a link to its own.
(view/route (?tab :grocery/home ?view)
  (?tab :route/path [])
  (?shop :shop/name ?where)
  (?view = [:main
            [:h1 "Groceries"]
            [:ul ... (distinct [:li [:a {:href ["/shop/" ?shop]} ?where]])]]))
"#;

const SHOP_PAGE: &str = r#"
; A shop's own page.
(view/route (?tab :shop/page ?view)
  (?tab :route/path [:shop (entity ?shop)])
  (?shop :shop/list {:html ?list})
  (?view = [:main [:a {:href "/"} "All shops"] ?list]))
"#;

const CALLED: &str = r#"
; Where to get what is called this.
(view/route (?tab :grocery/called ?view)
  (?tab :route/path [:called ?name])
  (?item :grocery/item {:name ?name :shop ?where})
  (?view = [:main [:h1 ?name] [:ul ... (distinct [:li ?where])]]))
"#;

const TAGGED: &str = r#"
; Everything with a tag, slashes in the tag included.
(view/route (?tab :grocery/tagged ?view)
  (?tab :route/path [:tag (text ?tag)])
  (?item :grocery/tag* ?tag)
  (?item :grocery/name ?name)
  (?view = [:main [:h1 ?tag] [:ul ... (distinct [:li ?name])]]))
"#;

const PRINT: &str = r#"
; A shop's items, for paper.
(view/route (?tab :shop/print ?view)
  (?tab :route/path [:shop (entity ?shop) ".print"])
  (?shop :shop/name ?where)
  (?item :grocery/shop ?shop)
  (?item :grocery/name ?name)
  (?view = [:main [:h1 ?where] [:ul ... (distinct [:li ?name])]]))
"#;

const MARKET: &str = r#"
; The market, at an address short enough to type.
(view/route (?tab :market/page ?view)
  (?tab :route/path [:market])
  (shop:market :shop/list {:html ?list})
  (?view = [:main ?list]))
"#;

/// A shop's list, as the chapter on the view draws it.
fn list(shop: &str, items: &[&str]) -> String {
    let rows = items.iter();
    let rows: String = rows
        .map(|name| format!(r#"<li><input type="checkbox">{name}</li>"#))
        .collect();
    format!(
        "<section><h2>{shop}</h2><ul>{rows}</ul>\
         <form><input name=\"name\" placeholder=\"Add an item\"></form>\
         <button>Clear the basket</button></section>"
    )
}

/// The list with the pages of the chapter up to one, and the page of an
/// address on it.
async fn app(pages: &[&str]) -> Result<Notebook> {
    let mut documents = vec![LIST, ROW, SHOP];
    documents.extend(pages);
    holding(&documents).await
}

/// "A page has a path".
#[dialog_common::test]
async fn it_opens_the_first_page_and_each_shops() -> Result<()> {
    let mut app = app(&[HOME, SHOP_PAGE]).await?;
    assert_eq!(
        drawn(&mut app, "/", "tab:1").await?,
        "<main><h1>Groceries</h1><ul>\
         <li><a href=\"/shop/shop%3Abakery\">Bakery</a></li>\
         <li><a href=\"/shop/shop%3Amarket\">Market</a></li></ul></main>"
    );
    let bakery = list("Bakery", &["Rye bread", "Flour"]);
    let bakery = format!("<main><a href=\"/\">All shops</a>{bakery}</main>");
    assert_eq!(drawn(&mut app, "/shop/shop:bakery", "tab:2").await?, bakery);

    let encoded = drawn(&mut app, "/shop/shop%3Abakery", "tab:3").await?;
    assert_eq!(encoded, bakery);

    // No entity, and one no shop is called.
    let paths = Paths::of(&app.branch, &app.operator).await?;
    assert_eq!(paths.open("/shop/bakery"), None);
    assert_eq!(drawn(&mut app, "/shop/shop:closed", "tab:3").await?, "");

    // "Each tab shows its own page", and a tab that goes back leaves its page.
    assert_eq!(draw(&app, "shop/page", "tab:1").await?, "");
    drawn(&mut app, "/", "tab:2").await?;
    assert_eq!(draw(&app, "shop/page", "tab:2").await?, "");
    Ok(())
}

/// "A page written without one is refused where it is defined".
#[dialog_common::test]
async fn it_refuses_a_page_without_a_path() -> Result<()> {
    let mut app = app(&[]).await?;
    let without = SHOP_PAGE.replace("  (?tab :route/path [:shop (entity ?shop)])\n", "");
    let refused = app.submit(&without).await.expect_err("no path");
    let refused = refused.downcast::<Error>()?.to_string();
    let why = "a route needs its path as a condition";
    assert!(refused.contains(why), "{refused}");
    Ok(())
}

/// "What a variable takes".
#[dialog_common::test]
async fn it_takes_a_segment_or_a_whole_value() -> Result<()> {
    let mut app = app(&[CALLED, TAGGED]).await?;
    assert_eq!(
        drawn(&mut app, "/called/Rye%20bread", "tab:1").await?,
        "<main><h1>Rye bread</h1><ul><li>Bakery</li></ul></main>"
    );
    assert_eq!(
        drawn(&mut app, "/tag/fruit/citrus", "tab:1").await?,
        "<main><h1>fruit/citrus</h1><ul><li>Limes</li></ul></main>"
    );
    let paths = Paths::of(&app.branch, &app.operator).await?;
    assert_eq!(paths.open("/called/Rye/bread"), None);
    let opened = paths.open("/called/7").expect("a page");
    assert_eq!(
        Syntax::try_from(&opened.at)?.to_string(),
        r#"[:called "7"]"#
    );
    Ok(())
}

/// "Text in a segment".
#[dialog_common::test]
async fn it_opens_the_more_literal_page() -> Result<()> {
    // Whichever is written last.
    for pages in [[SHOP_PAGE, PRINT], [PRINT, SHOP_PAGE]] {
        let mut app = app(&pages).await?;
        assert_eq!(
            drawn(&mut app, "/shop/shop:bakery.print", "tab:1").await?,
            "<main><h1>Bakery</h1><ul><li>Flour</li><li>Rye bread</li></ul></main>"
        );
        let paths = Paths::of(&app.branch, &app.operator).await?;
        let opened = paths.open("/shop/shop:bakery").expect("a page");
        assert_eq!(opened.page.name.as_str(), "shop/page:");
    }
    Ok(())
}

/// "One view at two addresses".
#[dialog_common::test]
async fn it_draws_one_list_at_two_addresses() -> Result<()> {
    let mut app = app(&[SHOP_PAGE, MARKET]).await?;
    let market = list("Market", &["Butter", "Limes"]);
    assert_eq!(
        drawn(&mut app, "/market", "tab:1").await?,
        format!("<main>{market}</main>")
    );
    let page = drawn(&mut app, "/shop/shop:market", "tab:2").await?;
    assert!(page.contains(&market), "{page}");
    Ok(())
}

/// "What is stored" and "Opening an address".
#[dialog_common::test]
async fn it_holds_the_paths_as_facts() -> Result<()> {
    let mut app = app(&[HOME, SHOP_PAGE, CALLED]).await?;
    let before = app.branch.revision();
    app.submit("(assert (:shop/page :page/path '[:shop (entity ?shop)]))")
        .await?;
    assert_eq!(app.branch.revision(), before, "the fact is there already");

    let (mut rows, _) = app.submit("(select (?page :page/path ?path))").await?;
    rows.sort();
    // The rows as this support prints a value: a variable and a form in one
    // are marked as held, where the chapter writes the notation.
    assert_eq!(
        rows,
        [
            "(:grocery/called :page/path [:called '?name])",
            "(:grocery/home :page/path [])",
            "(:shop/page :page/path [:shop '(entity ?shop)])",
        ]
    );

    let paths = Paths::of(&app.branch, &app.operator).await?;
    let opened = paths.open("/shop/shop:bakery").expect("a page");
    assert_eq!(
        Syntax::try_from(&opened.at)?.to_string(),
        "[:shop shop:bakery]"
    );
    Ok(())
}

/// A page at `[(text ?address)]` takes what is no other page's.
#[dialog_common::test]
async fn it_opens_a_page_for_every_other_address() -> Result<()> {
    let other = "(view/route (?tab :other/page ?view)
  (?tab :route/path [(text ?address)])
  (?view = [:p \"There is no \" ?address]))";
    let mut app = app(&[HOME, SHOP_PAGE, other]).await?;
    for (address, name) in [
        ("/", "grocery/home:"),
        ("/shop/shop:bakery", "shop/page:"),
        ("/shop/bakery", "other/page:"),
    ] {
        let paths = Paths::of(&app.branch, &app.operator).await?;
        let opened = paths.open(address).expect(address);
        assert_eq!(opened.page.name.as_str(), name, "{address}");
    }
    assert_eq!(
        drawn(&mut app, "/shop/bakery", "tab:1").await?,
        "<p>There is no shop/bakery</p>"
    );
    Ok(())
}

/// "A variable takes everything up to the first place where the text after it
/// occurs".
#[dialog_common::test]
async fn it_splits_at_the_first_text() -> Result<()> {
    let at = "(view/route (?tab :at/page ?view)
  (?tab :route/path [?item \"@\" ?shop])
  (?view = [:p ?item \" at \" ?shop]))";
    let mut app = app(&[at]).await?;
    let page = drawn(&mut app, "/a@b@c", "tab:1").await?;
    assert_eq!(page, "<p>a at b@c</p>");
    Ok(())
}

/// The order of the pages one address fits, on the device that wrote them and
/// on one that pulled them.
#[dialog_common::test]
async fn it_picks_the_same_page_on_every_device() -> Result<()> {
    let page = |name: &str, path: &str| {
        format!(
            "(view/route (?tab :pick/{name} ?view)
  (?tab :route/path {path})
  (?view = [:p \"here\"]))
"
        )
    };
    let a = page("a", "[:x ?one]");
    let b = page("b", "[:x ?two]");
    let whole = page("whole", "[:x (text ?all)]");
    let literal = page("literal", "[:x :y]");
    for (documents, address, picked) in [
        // No variable, before a segment each, before one that takes slashes:
        // whatever was stored last.
        (vec![&literal, &a, &whole], "/x/y", "pick/literal:"),
        (vec![&literal, &a, &whole], "/x/z", "pick/a:"),
        (vec![&literal, &a, &whole], "/x/y/z", "pick/whole:"),
        // As literal: the later commit.
        (vec![&a, &b], "/x/z", "pick/b:"),
        (vec![&b, &a], "/x/z", "pick/a:"),
        // In one commit: the name, in whichever order they stand.
        (vec![&format!("{a}{b}")], "/x/z", "pick/b:"),
        (vec![&format!("{b}{a}")], "/x/z", "pick/b:"),
    ] {
        let (mut first, second) = Notebook::open_two().await?;
        first.submit(DOCUMENT).await?;
        for document in documents {
            first.submit(document).await?;
        }
        let upstream = second.branch.set_upstream(&first.branch);
        upstream.perform(&second.operator).await?;
        let pull = second.branch.pull(Download::MinimalRanges);
        pull.perform(&second.operator).await?;
        for device in [&first, &second] {
            let paths = Paths::of(&device.branch, &device.operator).await?;
            let opened = paths.open(address).expect(address);
            assert_eq!(opened.page.name.as_str(), picked, "{address}");
        }
    }
    Ok(())
}

/// A page another device stores too, and later, is no newer than the one it
/// first came with: the page stored between the two keeps the address.
#[dialog_common::test]
async fn it_counts_a_page_from_when_it_was_first_stored() -> Result<()> {
    let page = |name: &str| {
        format!(
            "(view/route (?tab :pick/{name} ?view)
  (?tab :route/path [:x ?one])
  (?view = [:p \"here\"]))"
        )
    };
    let (a, b) = (page("a"), page("b"));
    let (mut first, mut second) = Notebook::open_two().await?;
    for document in [DOCUMENT, &a, &b] {
        first.submit(document).await?;
    }
    second.submit(DOCUMENT).await?;
    second
        .submit("(concept :route/note :the demo.route/note :as integer)")
        .await?;
    for note in 0..4 {
        let note = format!("(assert (x:1 :route/note {note}))");
        second.submit(&note).await?;
    }
    second.submit(&a).await?;
    let alone = Paths::of(&second.branch, &second.operator).await?;
    let alone = alone.open("/x/z").expect("a page");
    assert_eq!(alone.page.name.as_str(), "pick/a:");

    let upstream = second.branch.set_upstream(&first.branch);
    upstream.perform(&second.operator).await?;
    let pull = second.branch.pull(Download::MinimalRanges);
    pull.perform(&second.operator).await?;
    let paths = Paths::of(&second.branch, &second.operator).await?;
    let opened = paths.open("/x/z").expect("a page");
    assert_eq!(opened.page.name.as_str(), "pick/b:");
    Ok(())
}
