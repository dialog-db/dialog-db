//! A view's template is read under the policy of its display: the HTML
//! renderer's for `ui`, supplied by `dialog_html::policies()`, and a
//! terminal's for `tui` where one is supplied. A view of a display no
//! renderer supplied a policy for is refused as unchecked, never
//! accepted, whatever the display (`design/views/facets.md`).

use anyhow::Result;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, compile, compile_with, parse};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const TODOS: &str = r#"
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))"#;

/// The first refusal of `text`, analyzed by `analyzer`.
fn refusal(mut analyzer: Analyzer, text: &str) -> Result<Option<Error>> {
    Ok(analyzer
        .analyze(&parse(&format!("{TODOS}\n{text}"))?)
        .diagnostics
        .into_iter()
        .find_map(|diagnostic| diagnostic.refusal))
}

fn html() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// A terminal's renderer that takes every name.
#[derive(Debug)]
struct Terminal;

impl dialog_notation::view::policy::Policy for Terminal {
    fn element(&self, _: &str, _: &dialog_notation::Syntax) -> Result<(), Error> {
        Ok(())
    }

    fn attribute(
        &self,
        _: &str,
        _: &str,
        _: &dialog_notation::view::Attribute,
    ) -> Result<(), Error> {
        Ok(())
    }
}

/// The page's policy and the terminal's.
fn html_and_terminal() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies().with("tui", Terminal)))
}

/// `[:line …]` is a terminal's element: a view whose head says
/// `display: :tui` holds it under the terminal's policy, and is refused
/// as unchecked where no terminal policy is supplied; one whose head
/// says `:ui`, or no display, is refused it by the HTML renderer's.
#[dialog_common::test]
fn it_takes_a_terminal_element_under_tui_and_refuses_it_under_ui() -> Result<()> {
    let tui = "(query (todo/row ?t is: ?row display: :tui) \
               (todo ?t title: ?title) (view ?row [:line ?title]))";
    assert_eq!(refusal(html_and_terminal()?, tui)?, None);
    let unchecked = refusal(html()?, tui)?;
    assert!(
        matches!(&unchecked, Some(Error::Unchecked(display)) if display == "tui"),
        "{unchecked:?}"
    );
    for ui in [
        "(query (todo/row ?t is: ?row display: :ui) \
         (todo ?t title: ?title) (view ?row [:line ?title]))",
        "(query (todo/row ?t is: ?row) (todo ?t title: ?title) (view ?row [:line ?title]))",
    ] {
        let refused = refusal(html()?, ui)?;
        assert!(
            matches!(&refused, Some(Error::Refused(said)) if said.contains("is no element a view makes")),
            "{ui}: {refused:?}"
        );
    }
    Ok(())
}

/// What the HTML renderer refuses as a way to script, a `ui` view is
/// still refused as one; the same template under `tui` is the terminal
/// renderer's to judge: taken where it supplies a policy that takes it,
/// refused as unchecked where it supplies none.
#[dialog_common::test]
fn it_refuses_an_unsafe_ui_view_and_leaves_tui_to_its_renderer() -> Result<()> {
    for template in [
        "[:script ?title]",
        "[:a {:onclick ?title}]",
        "[:a {:href ?title}]",
        "[:div {:style ?title}]",
    ] {
        let ui = format!(
            "(query (todo/row ?t is: ?row display: :ui) (todo ?t title: ?title) \
             (view ?row {template}))"
        );
        let refused = refusal(html()?, &ui)?;
        assert!(
            matches!(&refused, Some(Error::Unsafe(_))),
            "{template}: {refused:?}"
        );
        let tui = ui.replace("display: :ui", "display: :tui");
        assert_eq!(refusal(html_and_terminal()?, &tui)?, None, "{template}");
        assert!(
            matches!(refusal(html()?, &tui)?, Some(Error::Unchecked(_))),
            "{template}"
        );
    }
    Ok(())
}

/// A view checked by an analyzer given no policy is refused as
/// unchecked, its own head saying `:ui`, saying no display, or saying
/// `:tui`: no template is read unchecked.
#[dialog_common::test]
fn it_refuses_a_ui_view_checked_with_no_policy() -> Result<()> {
    for ui in [
        "(query (todo/row ?t is: ?row display: :ui) (todo ?t title: ?title) (view ?row [:li ?title]))",
        "(query (todo/row ?t is: ?row) (todo ?t title: ?title) (view ?row [:li ?title]))",
    ] {
        let refused = refusal(Analyzer::new()?, ui)?;
        assert!(
            matches!(&refused, Some(Error::Unchecked(display)) if display == "ui"),
            "{ui}: {refused:?}"
        );
    }
    let tui = "(query (todo/row ?t is: ?row display: :tui) \
               (todo ?t title: ?title) (view ?row [:li ?title]))";
    let refused = refusal(Analyzer::new()?, tui)?;
    assert!(
        matches!(&refused, Some(Error::Unchecked(display)) if display == "tui"),
        "{refused:?}"
    );
    Ok(())
}

/// Where the view is laid out, it is read under the policy of the
/// display its head says once the ask's constants are in it: compiled
/// with no policy, a `ui` view is refused as unchecked; with the HTML
/// renderer's, it compiles.
#[dialog_common::test]
fn it_reads_a_view_under_its_display_where_it_is_laid_out() -> Result<()> {
    let text = format!(
        "{TODOS}\n(query (todo/row ?t is: ?row) (todo ?t title: ?title) (view ?row [:li ?title]))\n\
         (select (todo/row ?t is: ?row))"
    );
    let analysis = html()?.analyze(&parse(&text)?);
    let asked = analysis
        .analyzed
        .last()
        .ok_or_else(|| anyhow::anyhow!("the select"))?;
    let unchecked = compile(asked);
    assert!(
        matches!(&unchecked, Err(Error::Unchecked(display)) if display == "ui"),
        "{unchecked:?}"
    );
    assert!(compile_with(asked, &dialog_html::policies()).is_ok());
    Ok(())
}

/// Markup a view binds through an equality premise, `(?h = [...])`, rather
/// than writing it in its head, is read under the policy at the check,
/// as markup in the head is: what the HTML renderer refuses as a way to
/// script is refused with the same `ShapeError::Template` either way; an
/// `:onclick` that holds a value rather than a send is refused as no
/// handler; safe markup is accepted, and refused as unchecked where no
/// policy is supplied.
#[dialog_common::test]
fn it_checks_markup_an_equality_binds_under_the_policy() -> Result<()> {
    let document = |view: String| {
        format!(
            "(claim (:board/name text) :app.board/name)
(claim (:board/page {{:html any}}) :app.board/page)
{view}"
        )
    };
    let bound = |template: &str| {
        document(format!(
            "(view (?b :board/page {{:html ?h}}) (?b :board/name ?n) (?h = {template}))"
        ))
    };
    let inline = |template: &str| {
        document(format!(
            "(view (?b :board/page {{:html {template}}}) (?b :board/name ?n))"
        ))
    };
    let checked = |mut analyzer: Analyzer, text: &str| {
        dialog_notation::check(&mut analyzer, text)
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone())
    };
    for template in ["[:script ?n]", "[:a {:href ?n}]", "[:div {:style ?n}]"] {
        let refused = checked(html()?, &bound(template));
        assert!(
            matches!(&refused, Some(Error::Shape(ShapeError::Template(_)))),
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
