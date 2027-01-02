//! An agreed `view` is a rule kept as the shape of its value, whether
//! its markup repeats or not, and a select of it
//! checks to a [`Step::Subscribed`]: a repeat is a nested level, a view
//! another view reads is a call of its rule, and a handler is the event
//! of a declared command whose fields may read the event.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Error, Step};

/// Items with a title, a list of them, a list of the done ones, and a
/// page that holds both lists.
const NOTEBOOK: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :item/title :the app.item/title :as text)
(concept :item/done :the app.item/done :as boolean)
(concept :item/rename :the app.item/rename :as {:item entity :title text})
(concept :item/check :the app.item/check :as {:item entity :done boolean})

(view/html (app:main :app/list ?html)
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:ul {:class "items"}
             ... (distinct [:li {:data-item ?item}
                    [:span {:class "title"} ?title]
                    [:input {:value ?title
                             :onchange (:item/rename! {:item ?item :title .target.value})}]])]))

(view/html (app:main :app/done ?html)
  (app:main :app/name _)
  (?item :item/done true)
  (?item :item/title ?title)
  (?html = [:ol {:class "done"}
             ... (distinct [:li {:data-item ?item} ?title])]))

(view/html (app:main :app/page ?html)
  (app:main :app/list {:html ?list})
  (app:main :app/done {:html ?done})
  (?html = [:main ?list ?done]))
"#;

fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("refused: {} {:?}", refused.message, refused.path);
    }
    Ok(checked)
}

/// The notebook, checked, and then `select`, checked by what it declared.
fn selected(notebook: &str, select: &str) -> Result<Checked> {
    let mut analyzer = analyzer()?;
    checked(&mut analyzer, notebook)?;
    checked(&mut analyzer, select)
}

/// The refusals checking `notebook` gives.
fn refusals(notebook: &str) -> Result<Vec<Error>> {
    let analyzer = analyzer()?;
    Ok(check(&analyzer, notebook)
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect())
}

fn subscribed(checked: &Checked) -> Option<&Subscription> {
    checked.steps().iter().find_map(|step| match step {
        Step::Subscribed(subscription) => Some(&**subscription),
        _ => None,
    })
}

/// A view with a repeat checks to a shape of two parts, the list and a
/// row per item under it, told apart by the item, which holds the handler reading what was
/// typed as the event it posts; a select of it is its subscription.
#[dialog_common::test]
fn an_agreed_view_with_a_repeat_checks_to_a_shape() -> Result<()> {
    let checked = selected(NOTEBOOK, "(select (?list :app/list {:html ?html}))")?;
    let subscription =
        subscribed(&checked).ok_or_else(|| anyhow::anyhow!("{:?}", checked.steps()))?;
    assert_eq!(subscription.shaped.parts.len(), 2, "{subscription:?}");
    // An item's title is a claim of one value, so the item alone tells
    // its rows apart.
    assert_eq!(
        subscription.shaped.parts[1].identity,
        vec!["item".to_string()]
    );
    assert!(
        subscription
            .shaped
            .value
            .to_string()
            .contains(":on/change (item/rename! {:item ?item :title .target.value})"),
        "{}",
        subscription.shaped.value
    );
    Ok(())
}

/// A view whose markup neither repeats nor places another view's is a
/// shape too, of its root alone: a select of it is its subscription, and
/// the page it gives is the fold of the root's one row.
#[dialog_common::test]
fn a_view_with_no_repeat_is_a_shape_of_its_root() -> Result<()> {
    let notebook = r#"
(concept :app/name :the app.app/name :as text)
(view/html (app:main :app/title ?html)
  (app:main :app/name ?name)
  (?html = [:h1 ?name]))
"#;
    let checked = selected(notebook, "(select (?app :app/title {:html ?html}))")?;
    let subscription =
        subscribed(&checked).ok_or_else(|| anyhow::anyhow!("{:?}", checked.steps()))?;
    assert_eq!(subscription.shaped.parts.len(), 1, "{subscription:?}");
    assert_eq!(subscription.shaped.value.to_string(), "{:html [:h1 ?name]}");
    Ok(())
}

/// A page holding two views, each with a repeat, is one shape: its root
/// and both lists' rows, each called in.
#[dialog_common::test]
fn a_page_of_two_views_checks_to_one_shape() -> Result<()> {
    let checked = selected(NOTEBOOK, "(select (?page :app/page {:html ?html}))")?;
    let subscription =
        subscribed(&checked).ok_or_else(|| anyhow::anyhow!("{:?}", checked.steps()))?;
    assert_eq!(subscription.shaped.parts.len(), 3, "{subscription:?}");
    Ok(())
}

/// A field reads only what a page gives of an event.
#[dialog_common::test]
fn a_handler_reading_an_unknown_path_is_refused() -> Result<()> {
    let refused = refusals(&NOTEBOOK.replace(".target.value", ".target.files"))?;
    assert!(
        refused
            .iter()
            .any(|error| matches!(error, Error::EventRead(read, instead)
            if read.contains("`.target.files`") && instead.contains(".target.value"))),
        "{refused:?}"
    );
    Ok(())
}

/// What the page reads off an event, text, a number or a boolean, fills
/// only a field whose type holds it: a read into a field that holds none
/// of it is refused at check, `Error::EventType`, naming the handler,
/// the field and the read, and nothing of the document is kept. Text
/// into an entity (`.detail.item`, `.target.value`), text into a
/// boolean, and `.checked` into text are refused; `.checked` into a
/// boolean, text into text, and a `.detail` read into text, a number or
/// a boolean are accepted.
#[dialog_common::test]
fn an_event_read_its_field_cannot_hold_is_refused() -> Result<()> {
    for (send, field, read, what, declared) in [
        (
            "(:item/rename! {:item .detail.item :title .target.value})",
            ":item",
            ".detail.item",
            "text, a number or a boolean",
            "entity",
        ),
        (
            "(:item/rename! {:item .target.value :title .target.value})",
            ":item",
            ".target.value",
            "text",
            "entity",
        ),
        (
            "(:item/check! {:item ?item :done .target.value})",
            ":done",
            ".target.value",
            "text",
            "boolean",
        ),
        (
            "(:item/rename! {:item ?item :title .target.checked})",
            ":title",
            ".target.checked",
            "a boolean",
            "text",
        ),
    ] {
        let notebook = NOTEBOOK.replace("(:item/rename! {:item ?item :title .target.value})", send);
        let mut analyzer = analyzer()?;
        let checked = check(&analyzer, &notebook);
        analyzer.applied(&checked);
        let refused: Vec<Error> = checked
            .refusals()
            .filter_map(|refused| refused.refusal.clone())
            .collect();
        assert!(
            refused.iter().any(
                |error| matches!(error, Error::EventType(handler, read_as, takes)
                if handler.contains(field) && handler.contains(read)
                    && read_as == what && takes == declared)
            ),
            "{send}: {refused:?}"
        );
        assert!(
            check(&analyzer, "(select (app:main :app/list {:html ?html}))")
                .refusals()
                .next()
                .is_some(),
            "{send}: nothing kept"
        );
    }
    for send in [
        "(:item/check! {:item ?item :done .target.checked})",
        "(:item/check! {:item ?item :done .detail.done})",
        "(:item/rename! {:item ?item :title .detail.title})",
    ] {
        refused_none(
            &NOTEBOOK.replace("(:item/rename! {:item ?item :title .target.value})", send),
        )?;
    }
    Ok(())
}

/// A browser's `.timeStamp` is fractional, so it fills a float field
/// only: into a natural or an integer field it is refused at check,
/// `Error::EventType`, never accepted there and refused at every click.
/// Into a float, a sized float or `any` it is accepted.
#[dialog_common::test]
fn a_time_stamp_fills_a_float_field_only() -> Result<()> {
    let stamped = |kind: &str| {
        NOTEBOOK
            .replace(
                "(concept :item/check :the app.item/check :as {:item entity :done boolean})",
                &format!(
                    "(concept :item/check :the app.item/check :as {{:item entity :done boolean}})\n\
                     (concept :item/stamp :the app.item/stamp :as {{:item entity :at {kind}}})"
                ),
            )
            .replace(
                "(:item/rename! {:item ?item :title .target.value})",
                "(:item/stamp! {:item ?item :at .timeStamp})",
            )
    };
    for kind in ["natural", "integer", "natural32", "integer64"] {
        let notebook = stamped(kind);
        assert!(
            notebook.contains(":item/stamp!"),
            "{kind}: the notebook changed"
        );
        let refused = refusals(&notebook)?;
        assert!(
            refused.iter().any(
                |error| matches!(error, Error::EventType(handler, read_as, takes)
                if handler.contains(":at") && handler.contains(".timeStamp")
                    && read_as == "a float" && takes == kind)
            ),
            "{kind}: {refused:?}"
        );
    }
    for kind in ["float", "any"] {
        refused_none(&stamped(kind))?;
    }
    Ok(())
}

/// `notebook` is accepted whole.
fn refused_none(notebook: &str) -> Result<()> {
    let refused = refusals(notebook)?;
    assert!(refused.is_empty(), "{refused:?}");
    Ok(())
}

/// A handler gives every field its command declares.
#[dialog_common::test]
fn a_handler_missing_a_field_is_refused() -> Result<()> {
    let refused = refusals(&NOTEBOOK.replace(
        "(:item/rename! {:item ?item :title .target.value})",
        "(:item/rename! {:title .target.value})",
    ))?;
    assert!(
        refused.iter().any(|error| matches!(error, Error::Refused(why)
            if why.contains(":item/rename!") && why.contains("leaves out") && why.contains("title"))),
        "{refused:?}"
    );
    Ok(())
}

/// A handler gives no field its command does not declare.
#[dialog_common::test]
fn a_handler_with_an_extra_field_is_refused() -> Result<()> {
    let refused = refusals(&NOTEBOOK.replace(
        "(:item/rename! {:item ?item :title .target.value})",
        "(:item/rename! {:item ?item :title .target.value :size 3})",
    ))?;
    assert!(
        refused
            .iter()
            .any(|error| matches!(error, Error::Refused(why)
            if why.contains(":item/rename!") && why.contains("size"))),
        "{refused:?}"
    );
    Ok(())
}

/// A handler sends a command the notebook declares.
#[dialog_common::test]
fn a_handler_sending_an_undeclared_command_is_refused() -> Result<()> {
    let refused = refusals(&NOTEBOOK.replace(
        "(:item/rename! {:item ?item :title .target.value})",
        "(:item/retitle! {:item ?item :title .target.value})",
    ))?;
    assert!(
        refused
            .iter()
            .any(|error| matches!(error, Error::Refused(why) if why.contains("item/retitle!"))),
        "{refused:?}"
    );
    Ok(())
}

/// A string under `:onclick` is script, and refused.
#[dialog_common::test]
fn a_string_under_onclick_is_refused() -> Result<()> {
    let refused = refusals(&NOTEBOOK.replace(
        "[:span {:class \"title\"} ?title]",
        "[:span {:class \"title\" :onclick \"alert(1)\"} ?title]",
    ))?;
    assert!(
        refused
            .iter()
            .any(|error| matches!(error, Error::Refused(why) if why.contains(":onclick"))),
        "{refused:?}"
    );
    Ok(())
}

/// The refusals checking `notebook` gives, asserting it installed and
/// selected nothing: a refused document compiles to no step.
fn refused_whole(notebook: &str) -> Result<Vec<Error>> {
    let analyzer = analyzer()?;
    let checked = check(&analyzer, notebook);
    assert!(
        checked.steps().is_empty(),
        "a refused document compiles to nothing: {:?}",
        checked.steps()
    );
    Ok(checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect())
}

/// An event's key is spelled as HTML spells it, `:onchange`
/// (`design/views/event-bindings.md`, §1): the retired `:on/change`, and
/// `:on-change` and `:onChange`, which would bind a kind no page fires,
/// are refused where the view is defined, each naming `:onchange`.
#[dialog_common::test]
fn an_event_key_not_spelled_as_html_spells_it_is_refused() -> Result<()> {
    for written in [":on/change", ":on-change", ":onChange"] {
        let refused = refused_whole(&NOTEBOOK.replace(":onchange", written))?;
        assert!(
            refused.iter().any(|error| matches!(error,
                Error::EventKey(key, instead) if key == written && instead == ":onchange")),
            "{written}: {refused:?}"
        );
    }
    Ok(())
}

/// A field reads only what a page gives of an event: `.clientX` and a
/// bare `.`, the event itself, are refused, naming the set
/// (`design/views/event-bindings.md`, §2).
#[dialog_common::test]
fn a_handler_reading_past_the_closed_set_is_refused() -> Result<()> {
    for path in [".clientX", "."] {
        let refused = refused_whole(&NOTEBOOK.replace(".target.value", path))?;
        assert!(
            refused.iter().any(|error| matches!(error,
                Error::EventRead(read, instead)
                    if read.contains(&format!("`{path}`")) && instead.contains(".target.value"))),
            "{path}: {refused:?}"
        );
    }
    Ok(())
}

/// A `dataset` read through the inline form is refused with what to
/// write instead: the row's variable the view wrote there, or the
/// element's event's detail (`design/views/event-bindings.md`, §2).
#[dialog_common::test]
fn a_dataset_read_is_refused_naming_what_to_write_instead() -> Result<()> {
    let refused = refused_whole(&NOTEBOOK.replace(".target.value", ".currentTarget.dataset.item"))?;
    assert!(
        refused.iter().any(|error| matches!(error,
            Error::EventRead(read, instead)
                if read.contains("`.currentTarget.dataset.item`")
                    && instead.contains("title: ?item")
                    && instead.contains(".detail.item"))),
        "{refused:?}"
    );
    Ok(())
}

/// An options map holds the command an event posts under `:assert`, and
/// beside it only `:prevent-default` and `:stop-propagation`: an empty
/// map, which posts nothing and does nothing, is refused as inert
/// (`Error::Inert`), and one with a key of no meaning as a malformed
/// handler (`Error::Handler`), each where the view is defined.
#[dialog_common::test]
fn an_empty_or_unknown_options_map_is_refused() -> Result<()> {
    let send = "(:item/rename! {:item ?item :title .target.value})";
    let refused = refused_whole(&NOTEBOOK.replace(send, "{}"))?;
    assert!(
        refused.iter().any(|error| matches!(error,
            Error::Inert(handler) if handler.contains(":onchange {}"))),
        "{{}}: {refused:?}"
    );
    let options = format!("{{:assert {send} :bubble true}}");
    let refused = refused_whole(&NOTEBOOK.replace(send, &options))?;
    assert!(
        refused.iter().any(|error| matches!(error,
            Error::Handler(handler, _) if handler.contains(":onchange"))),
        "{options}: {refused:?}"
    );
    Ok(())
}

/// A handler binds an event only in a view's markup, which a page keeps:
/// in markup a rule builds as a value, nothing draws it as an event, so
/// it would be accepted and never fire. It is refused where it is
/// written, a handler that reads its event and one that does not alike.
#[dialog_common::test]
fn a_handler_in_markup_no_view_holds_is_refused() -> Result<()> {
    for send in [
        "(:item/check! {:item ?item :done true})",
        "(:item/rename! {:item ?item :title .target.value})",
    ] {
        let notebook = format!(
            r#"
(concept :item/title :the app.item/title :as text)
(concept :item/done :the app.item/done :as boolean)
(concept :item/button :the app.item/button :as any)
(concept :item/rename :the app.item/rename :as {{:item entity :title text}})
(concept :item/check :the app.item/check :as {{:item entity :done boolean}})
(rule (deduce (?item :item/button ?button))
  (?item :item/title ?title)
  (?button = [:button {{:onclick {send}}} ?title]))
"#
        );
        let refused = refused_whole(&notebook)?;
        assert!(
            refused.iter().any(|error| matches!(error,
                Error::Handler(handler, why) if handler.contains(":onclick") && why.contains("view"))),
            "{send}: {refused:?}"
        );
    }
    Ok(())
}
