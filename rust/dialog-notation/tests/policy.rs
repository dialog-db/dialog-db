//! A view's template is read under the policy of `ui`, the HTML
//! renderer's, supplied by `dialog_html::policies()`. A view checked
//! where no renderer supplied that policy is refused as unchecked, never
//! accepted (`design/views/facets.md`).

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::view::places::{PlaceError, Places};
use dialog_notation::view::policy::{Policies, UI};
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Step};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A todo's title, and the claim of a todo's row a view derives.
const TODOS: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/row :the xyz.todo/row :as {:html any})"#;

/// A view of a todo's row whose markup is `template`, showing `?title`.
fn row(template: &str) -> String {
    format!("(view/html (?t :todo/row ?row) (?t :todo/title ?title) (?row = {template}))")
}

/// The first refusal of `text`, checked by `analyzer`.
fn refusal(analyzer: Analyzer, text: &str) -> Option<Error> {
    check(&analyzer, &format!("{TODOS}\n{text}"))
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone())
}

fn html() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// A view of a hyphenated attribute the page lists for its custom element
/// is accepted under that page's policy and laid out under it, on that
/// element alone; with no list, and on another element, it is refused as
/// unsafe.
#[dialog_common::test]
fn it_accepts_an_attribute_the_page_lists_and_lays_it_out() -> Result<()> {
    let view = row("[:wa-copy-button {:copy-label ?title} \"copy\"]");
    let listed = dialog_html::Html::default().listing("wa-copy-button", ["copy-label"])?;
    let page = |html| Policies::new().with(UI, html);
    let analyzer = Analyzer::new()?.with_policies(page(listed.clone()));
    let checked = check(
        &analyzer,
        &format!("{TODOS}\n{view}\n(select (?t :todo/row {{:html ?row}}))"),
    );
    let subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some(subscription),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("{:?}", checked.diagnostics()))?;
    assert!(Places::shaped(&subscription.shaped, &page(listed)).is_ok());

    for refused in [
        refusal(html()?, &view),
        refusal(analyzer.clone(), &row("[:wa-button {:copy-label ?title}]")),
    ] {
        assert!(matches!(&refused, Some(Error::Unsafe(_))), "{refused:?}");
    }
    Ok(())
}

/// `[:line …]` is a terminal's element, no element of a page: a view
/// that holds it is refused it by the HTML renderer's policy.
#[dialog_common::test]
fn it_refuses_a_terminal_element_under_ui() -> Result<()> {
    let refused = refusal(html()?, &row("[:line ?title]"));
    assert!(
        matches!(&refused, Some(Error::Shape(ShapeError::Template(said)))
            if said.contains("is no element a view makes")),
        "{refused:?}"
    );
    Ok(())
}

/// What the HTML renderer refuses as a way to script, a view is refused
/// as one, `Error::Unsafe`, its own variant rather than a renderer's
/// refusal said as text, and an `:onclick` that holds a value rather than
/// a send is no handler.
#[dialog_common::test]
fn it_refuses_an_unsafe_ui_view() -> Result<()> {
    for (template, named) in [
        ("[:script ?title]", "script"),
        ("[:a {:href ?title}]", "href"),
        ("[:div {:style ?title}]", "style"),
    ] {
        let refused = refusal(html()?, &row(template));
        assert!(
            matches!(&refused, Some(error @ Error::Unsafe(said))
                if said.contains(named) && error.to_string().contains("script")),
            "{template}: {refused:?}"
        );
    }
    let refused = refusal(html()?, &row("[:a {:onclick ?title}]"));
    assert!(
        matches!(&refused, Some(Error::Refused(said)) if said.contains("a handler is a send")),
        "{refused:?}"
    );
    Ok(())
}

/// A view checked by an analyzer given no policy is refused as
/// unchecked under `ui`: no template is read unchecked.
#[dialog_common::test]
fn it_refuses_a_ui_view_checked_with_no_policy() -> Result<()> {
    let refused = refusal(Analyzer::new()?, &row("[:li ?title]"));
    assert!(
        matches!(&refused, Some(Error::Unchecked(display)) if display == "ui"),
        "{refused:?}"
    );
    Ok(())
}

/// Where a select of a view is laid out, its places, the view is read
/// under the policy of `ui` it is given: laid out with no policy, it is
/// refused as unchecked; with the HTML renderer's, it is placed.
#[dialog_common::test]
fn it_reads_a_view_under_its_display_where_it_is_laid_out() -> Result<()> {
    let analyzer = html()?;
    let text = format!(
        "{TODOS}\n{}\n(select (?t :todo/row {{:html ?row}}))",
        row("[:li ?title]")
    );
    let checked = check(&analyzer, &text);
    let subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some(subscription),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("{:?}", checked.diagnostics()))?;
    let unchecked = Places::shaped(&subscription.shaped, &Policies::new());
    assert!(
        matches!(&unchecked, Err(PlaceError::Template(said)) if said.contains("ui")),
        "{unchecked:?}"
    );
    assert!(Places::shaped(&subscription.shaped, &dialog_html::policies()).is_ok());
    Ok(())
}

/// Markup a view binds through an equality premise, `(?h = [...])`, rather
/// than writing it in its head, is read under the policy at the check,
/// as markup in the head is: what the HTML renderer refuses as a way to
/// script is refused with the same `Error::Unsafe` either way; an
/// `:onclick` that holds a value rather than a send is refused as no
/// handler; safe markup is accepted, and refused as unchecked where no
/// policy is supplied.
#[dialog_common::test]
fn it_checks_markup_an_equality_binds_under_the_policy() -> Result<()> {
    let document = |view: String| {
        format!(
            "(concept :board/name :the app.board/name :as text)
(concept :board/page :the app.board/page :as {{:html any}})
{view}"
        )
    };
    let bound = |template: &str| {
        document(format!(
            "(view/html (?b :board/page ?h) (?b :board/name ?n) (?h = {template}))"
        ))
    };
    let inline = |template: &str| {
        document(format!(
            "(view/html (?b :board/page {template}) (?b :board/name ?n))"
        ))
    };
    let checked = |analyzer: Analyzer, text: &str| {
        check(&analyzer, text)
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone())
    };
    for template in ["[:script ?n]", "[:a {:href ?n}]", "[:div {:style ?n}]"] {
        let refused = checked(html()?, &bound(template));
        assert!(
            matches!(&refused, Some(Error::Unsafe(_))),
            "{template}: {refused:?}"
        );
        assert_eq!(refused, checked(html()?, &inline(template)), "{template}");
    }
    let refused = checked(html()?, &bound("[:a {:onclick ?n}]"));
    assert!(
        matches!(&refused, Some(Error::Refused(said)) if said.contains("a handler is a send")),
        "{refused:?}"
    );
    assert_eq!(checked(html()?, &bound("[:p ?n]")), None);
    let unchecked = checked(Analyzer::new()?, &bound("[:p ?n]"));
    assert!(
        matches!(&unchecked, Some(Error::Unchecked(display)) if display == "ui"),
        "{unchecked:?}"
    );
    Ok(())
}
