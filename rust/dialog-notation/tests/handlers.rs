//! Every handler an author writes is either a handler of a view, its
//! command declared and its reads checked, which a page binds and fires,
//! or refused at the check by its own variant, and nothing of the
//! document is kept. None is accepted and never fires
//! (`design/views/event-bindings.md`, §1; `design-principles.md`, "What
//! is accepted runs").

use anyhow::Result;
use dialog_html::{Fired, StringHost};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :app/button :the app.app/button :as {:html any})
(concept :item/title :the app.item/title :as text)
(concept :item/done :the app.item/done :as boolean)
(concept :item/button :the app.item/button :as any)
(concept :item/widget :the app.item/widget :as {:html any})
(concept :item/check :the app.item/check :as {:item entity :done boolean})"#;

/// A handler as each spelling writes it, `KEY` the key and `SEND` the
/// send of `item:1` checked.
const SEND: &str = "(:item/check! {:item app:main :done true})";

/// Each place a rule that is not a view puts markup, a handler `KEY
/// VALUE` in it: a value an `=` binds, a head written with markup, a
/// concept's head.
const ELSEWHERE: [&str; 3] = [
    "(rule (deduce (?i :item/button ?b)) (?i :item/title ?t) (?b = [:button {KEY VALUE} ?t]))",
    r#"(rule (deduce (app:main :app/button {:html [:button {KEY VALUE} "x"]})) (app:main :app/name _))"#,
    "(rule (deduce (?i :item/widget {:html [:button {KEY VALUE} ?t]})) (?i :item/title ?t))",
];

/// Each place a view holds its markup: bound by `=`, or written in the
/// head.
const VIEWS: [&str; 2] = [
    "(view/html (app:main :app/button ?h) (app:main :app/name ?n) (?h = [:button {KEY VALUE} ?n]))",
    r#"(view/html (app:main :app/button [:button {KEY VALUE} "x"]))"#,
];

/// Every spelling of a handler, by its key and its value.
fn spellings() -> Vec<(&'static str, String)> {
    vec![
        (":onclick", SEND.to_string()),
        (
            ":onclick",
            format!("{{:assert {SEND} :prevent-default true}}"),
        ),
        (":on/click", SEND.to_string()),
        (":on-click", SEND.to_string()),
        (":onClick", SEND.to_string()),
    ]
}

/// The refusals of `document`, checked whole, asserting nothing of it is
/// kept.
fn refused(document: &str) -> Result<Vec<Error>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, document);
    let refusals: Vec<Error> = checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect();
    if !refusals.is_empty() {
        assert!(
            checked.steps().is_empty(),
            "a refused document keeps nothing: {:?}",
            checked.steps()
        );
    }
    Ok(refusals)
}

/// A handler in markup no view holds, in any spelling and in any place a
/// rule or a concept writes markup, its premises or its head, is refused
/// as `Error::Handler`, naming the handler as written.
#[dialog_common::test]
fn it_refuses_a_handler_in_every_place_no_view_holds() -> Result<()> {
    for place in ELSEWHERE {
        for (key, value) in spellings() {
            let rule = place.replace("KEY", key).replace("VALUE", &value);
            let refusals = refused(&format!("{CLAIMS}\n{rule}"))?;
            assert!(
                refusals.iter().any(|error| matches!(error,
                    Error::Handler(handler, why) if handler.contains(key) && why.contains("view"))),
                "{rule}: {refusals:?}"
            );
        }
    }
    Ok(())
}

/// In a view, wherever it writes its markup, a key not spelled as HTML
/// spells it is refused as `Error::EventKey`, naming `:onclick`, and a
/// send of a command no document declares as no claim in the channel.
#[dialog_common::test]
fn it_refuses_a_misspelled_or_undeclared_handler_in_a_view() -> Result<()> {
    for place in VIEWS {
        for key in [":on/click", ":on-click", ":onClick"] {
            let view = place.replace("KEY", key).replace("VALUE", SEND);
            let refusals = refused(&format!("{CLAIMS}\n{view}"))?;
            assert!(
                refusals.iter().any(|error| matches!(error,
                    Error::EventKey(written, instead) if written == key && instead == ":onclick")),
                "{view}: {refusals:?}"
            );
        }
        let view = place
            .replace("KEY", ":onclick")
            .replace("VALUE", "(:item/nothing! {:item app:main})");
        let refusals = refused(&format!("{CLAIMS}\n{view}"))?;
        assert!(
            refusals.iter().any(|error| matches!(error,
                Error::Refused(why) if why.contains("item/nothing!") && why.contains("no concept in the channel"))),
            "{view}: {refusals:?}"
        );
    }
    Ok(())
}

/// A handler a view holds, wherever it writes its markup and in either
/// form, is bound by the page, and fired it sends its command, which
/// writes what the command's rule writes: a rule reads it, so sending it
/// warns of nothing.
#[dialog_common::test]
async fn it_fires_a_handler_a_view_holds_wherever_it_writes_its_markup() -> Result<()> {
    for place in VIEWS {
        for value in [
            SEND.to_string(),
            format!("{{:assert {SEND} :prevent-default true}}"),
        ] {
            let view = place.replace("KEY", ":onclick").replace("VALUE", &value);
            let mut notebook = Notebook::open().await?;
            let (_, said) = notebook
                .submit(&format!(
                    "{CLAIMS}\n{view}\n(assert (app:main :app/name \"Main\"))
                     (induce {{:when #{{(_ :item/check! {{:item ?i :done ?d}})}} \
                               :assert #{{(?i :item/done ?d)}}}})"
                ))
                .await?;
            assert!(said.is_empty(), "{view}: {said:?}");
            let mut page = notebook
                .page(
                    "(select (app:main :app/button {:html ?h}))",
                    StringHost::default(),
                )
                .await?;
            notebook.frame(&mut page).await?;
            let command = page.html.fired(&Fired {
                binding: 0,
                data: Vec::new(),
                command: None,
            })?;
            let sent = command.text()?;
            assert_eq!(sent, "(:item/check! {:done true :item app:main})", "{view}");
            let (_, said) = notebook.submit(&sent).await?;
            assert!(said.is_empty(), "{view}: {said:?}");
        }
    }
    Ok(())
}

/// The primitive `deduce` a view expands to holds its handlers as the
/// events of its markup, `:on/click (item/check! …)`: a page binds them,
/// so they are checked as a view's are, and one posting a command no
/// document declares is refused, nothing kept.
#[dialog_common::test]
fn it_refuses_an_undeclared_command_in_the_primitive_form_of_a_view() -> Result<()> {
    let primitive = |command: &str| {
        format!(
            r#"{CLAIMS}
            (deduce
              {{:when   #{{(_ claim-one {{:the :app.app/name :of ?a :is (text ?n)}})}}
               :assert #{{(_ claim-one
                           {{:the :app.app/button :of ?a
                            :is {{:html [:button {{:on/click ({command} {{:item ?a :done true}})}} ?n]}}}})}}}})"#
        )
    };
    assert!(refused(&primitive("item/check!"))?.is_empty());
    let refusals = refused(&primitive("item/nothing!"))?;
    assert!(
        refusals.iter().any(|error| matches!(error,
            Error::Refused(why) if why.contains("item/nothing!") && why.contains("no concept in the channel"))),
        "{refusals:?}"
    );
    Ok(())
}

/// An attribute that is not an event is never read as a handler, in a
/// view or in markup a rule computes: `:open`, `:hidden`, `:selected`,
/// `:novalidate` and `:content` are kept as written. Every attribute HTML
/// gives that starts with `on` is an event handler, so a string under
/// one, `:onerror "alert(1)"`, is refused as no handler, never kept as
/// an attribute a page would run.
#[dialog_common::test]
fn it_reads_no_attribute_that_is_not_an_event_as_a_handler() -> Result<()> {
    let markup = r#"[:details {:open true :hidden true} [:form {:novalidate true} [:option {:selected true :content "x"} ?n]]]"#;
    for place in [
        "(view/html (app:main :app/button ?h) (app:main :app/name ?n) (?h = MARKUP))",
        "(rule (deduce (?i :item/button ?b)) (?i :item/title ?n) (?b = MARKUP))",
    ] {
        let document = format!("{CLAIMS}\n{}", place.replace("MARKUP", markup));
        let refusals = refused(&document)?;
        assert!(refusals.is_empty(), "{document}: {refusals:?}");
    }
    let view = r#"(view/html (app:main :app/button ?h) (app:main :app/name ?n) (?h = [:img {:onerror "alert(1)"} ?n]))"#;
    let refusals = refused(&format!("{CLAIMS}\n{view}"))?;
    assert!(
        refusals.iter().any(|error| matches!(error,
            Error::Refused(why) if why.contains(":onerror") && why.contains("a handler is a send"))),
        "{refusals:?}"
    );
    Ok(())
}
