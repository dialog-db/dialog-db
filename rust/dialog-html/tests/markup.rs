//! Markup built as one value, a page's or a view's in the notation's
//! agreed spelling, drawn on the wire host: each element and attribute
//! read under the `ui` policy, and a handler, the record of the fact to
//! assert when the event fires, given to the page as a binding of the
//! event, an id and nothing to read, and given back as that fact when the
//! page sends the id. `tests/views.rs` of the notation runs it end to end
//! on the grocery row.
#![cfg(feature = "wire")]

use anyhow::Result;
use dialog_html::markup::Markup;
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Binding, Datum, Fired, HtmlError, HtmlNode, Refused};
use dialog_notation::{Syntax, parse};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A todo's page as `:todo/page` builds it, its button's handler the
/// record of the send of `:todo/complete`.
const PAGE: &str = r#"[:article [:h1 "Buy milk"] [:a {:href "/lists/list:home"} "Home"]
  [:button {:onclick {:in :control :claim :many :the :app.todo/complete
                      :of id:GgryNxr6cZ8rVmaX5FsdzCsKXrbsREVm2Xx8am9hXQ1Q
                      :is {:todo id:AY2Z3x843egLbuHAQ5uRByriDAqMKbaQPVw9Nzq2eRMo}}}
   "Done"]]"#;

fn one(text: &str) -> Result<Syntax> {
    Ok(parse(text)?.remove(0))
}

/// The page drawn: its elements and texts as the page is sent them, the
/// button's handler a binding of `click` under an id, with nothing to
/// read and no fact; the page sending that id back gives the handler's
/// fact.
#[dialog_common::test]
fn it_draws_markup_and_gives_a_handler_back_by_its_id() -> Result<()> {
    let mut drawn = Markup::new(WireHost::new());
    drawn.draw(&one(PAGE)?)?;
    let ops = drawn.host_mut().take();
    let created: Vec<&HtmlNode> = ops
        .iter()
        .filter_map(|op| match op {
            WireOp::Create { node, .. } => Some(node),
            _ => None,
        })
        .collect();
    let element =
        |tag: &str, attributes: &[(&str, &str)], events: Vec<Binding>| HtmlNode::Element {
            tag: tag.into(),
            attributes: attributes
                .iter()
                .map(|(name, value)| (name.to_string(), Some(value.to_string())))
                .collect(),
            events,
        };
    let click = Binding {
        kind: "click".into(),
        binding: 0,
        reads: Vec::new(),
        posts: true,
        prevent_default: false,
        stop_propagation: false,
    };
    assert_eq!(
        created,
        [
            &element("article", &[], Vec::new()),
            &element("h1", &[], Vec::new()),
            &HtmlNode::Text("Buy milk".into()),
            &element("a", &[("href", "/lists/list:home")], Vec::new()),
            &HtmlNode::Text("Home".into()),
            &element("button", &[], vec![click]),
            &HtmlNode::Text("Done".into()),
        ]
    );
    // Nothing of the fact reaches the page.
    let sent = serde_json::to_string(&ops)?;
    for secret in ["app.todo/complete", "GgryNx", "control"] {
        assert!(!sent.contains(secret), "{secret} in {sent}");
    }
    let fact = drawn.fired(&Fired {
        binding: 0,
        data: Vec::new(),
    })?;
    assert_eq!(
        fact.form(),
        one("(:control claim/many {:the :app.todo/complete \
               :of id:GgryNxr6cZ8rVmaX5FsdzCsKXrbsREVm2Xx8am9hXQ1Q \
               :is {:todo id:AY2Z3x843egLbuHAQ5uRByriDAqMKbaQPVw9Nzq2eRMo}})")?
    );
    Ok(())
}

/// An id never issued, and a page that read something off an event whose
/// handler asks nothing, give no fact.
#[dialog_common::test]
fn it_refuses_an_id_never_issued_and_reads_a_handler_does_not_ask() -> Result<()> {
    let mut drawn = Markup::new(WireHost::new());
    drawn.draw(&one(PAGE)?)?;
    assert!(matches!(
        drawn.fired(&Fired {
            binding: 7,
            data: Vec::new()
        }),
        Err(Refused::Unknown(7))
    ));
    assert!(matches!(
        drawn.fired(&Fired {
            binding: 0,
            data: vec![Datum::Text("x".into())]
        }),
        Err(Refused::Shape {
            reads: 0,
            sent: 1,
            ..
        })
    ));
    Ok(())
}

/// What the `ui` policy refuses of a template it refuses of markup drawn:
/// an element that runs what it holds, an address that runs as script,
/// an `on…` attribute holding anything but a handler; and a handler
/// under an attribute that names no event.
#[dialog_common::test]
fn it_refuses_what_the_ui_policy_refuses_and_a_handler_of_no_event() -> Result<()> {
    let handler = "{:in :control :claim :many :the :app.todo/complete \
                   :of id:GgryNxr6cZ8rVmaX5FsdzCsKXrbsREVm2Xx8am9hXQ1Q \
                   :is {:todo id:AY2Z3x843egLbuHAQ5uRByriDAqMKbaQPVw9Nzq2eRMo}}";
    for markup in [
        r#"[:script "alert(1)"]"#.to_string(),
        r#"[:a {:href "javascript:alert(1)"} "x"]"#.to_string(),
        r#"[:button {:onclick "alert(1)"} "x"]"#.to_string(),
        format!("[:button {{:title {handler}}} \"x\"]"),
    ] {
        let mut drawn = Markup::new(WireHost::new());
        let refused = drawn.draw(&one(&markup)?);
        assert!(
            matches!(refused, Err(HtmlError::Host(_))),
            "{markup}: {refused:?}"
        );
    }
    Ok(())
}

/// A list of elements where a child stands, which a deduction listing a
/// view's rows derives, is drawn as its elements, in order, where it
/// stands; an empty list draws nothing.
#[dialog_common::test]
fn it_draws_a_list_of_elements_as_its_elements_in_order() -> Result<()> {
    let tags = |markup: &str| -> Result<Vec<HtmlNode>> {
        let mut drawn = Markup::new(WireHost::new());
        drawn.draw(&one(markup)?)?;
        Ok(drawn
            .host_mut()
            .take()
            .into_iter()
            .filter_map(|op| match op {
                WireOp::Create { node, .. } => Some(node),
                _ => None,
            })
            .collect())
    };
    let element = |tag: &str| HtmlNode::Element {
        tag: tag.into(),
        attributes: Vec::new(),
        events: Vec::new(),
    };
    let text = |text: &str| HtmlNode::Text(text.into());
    assert_eq!(
        tags(r#"[:ul [[:li "Buy milk"] [:li "Call the plumber"]] [:li "Last"]]"#)?,
        [
            element("ul"),
            element("li"),
            text("Buy milk"),
            element("li"),
            text("Call the plumber"),
            element("li"),
            text("Last"),
        ]
    );
    assert_eq!(tags("[:ul []]")?, [element("ul")]);
    Ok(())
}
