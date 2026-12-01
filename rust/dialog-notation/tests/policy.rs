//! A view's template is read under the policy of its display: the HTML
//! renderer's for `ui`, supplied by `dialog_html::policies()`, and none
//! for a display whose renderer supplies none. A `ui` view read with no
//! policy is refused as unchecked, never accepted
//! (`design/views/facets.md`).

use anyhow::Result;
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

/// `[:line …]` is a terminal's element: a view whose head says
/// `display: :tui` holds it, since no policy is supplied for `tui`; one
/// whose head says `:ui`, or no display, is refused it by the HTML
/// renderer's policy.
#[dialog_common::test]
fn it_takes_a_terminal_element_under_tui_and_refuses_it_under_ui() -> Result<()> {
    let tui = "(query (todo/row ?t is: ?row display: :tui) \
               (todo ?t title: ?title) (view ?row [:line ?title]))";
    assert_eq!(refusal(html()?, tui)?, None);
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
/// still refused as one; the same template under `tui` is that
/// renderer's to judge, and none is supplied here.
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
        assert_eq!(refusal(html()?, &tui)?, None, "{template}");
    }
    Ok(())
}

/// A `ui` view checked by an analyzer given no policy is refused as
/// unchecked, its own head saying `:ui` or saying no display, and nothing
/// of it is kept. A `tui` view is read: no renderer refuses its names.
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
    assert_eq!(refusal(Analyzer::new()?, tui)?, None);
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
