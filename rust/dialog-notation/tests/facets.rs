//! A view is written per facet, and each facet's renderer says which
//! names it accepts (`design/views/facets.md`). A query has a view for
//! each facet, `(view ?row [:line ?title] facet: :tui)`, a `select` asks
//! for one, `(select … facet: :tui)`, and a view written with no facet
//! is `ui`'s. A `ui` template is read under the HTML renderer's policy;
//! a facet with no policy accepts any name; and `ui` read with no policy
//! is refused, never read unchecked.

use anyhow::Result;
use dialog_notation::view::policy::{Policies, UI};
use dialog_notation::{Analyzer, Error, Node, Plan, Step, compile, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const TODO: &str = r#"
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))"#;

/// A to-do's row for a page and for a terminal.
const ROW: &str = r#"
    (query (todo/row ?t is: ?row)
      (todo ?t title: ?title)
      (view ?row [:li ?title])
      (view ?row [:line ?title] facet: :tui))"#;

/// The first refusal of `text`, analyzed by `analyzer`.
fn refusal(analyzer: &mut Analyzer, text: &str) -> Result<Option<Error>> {
    Ok(analyzer
        .analyze(&parse(text)?)
        .diagnostics
        .into_iter()
        .find_map(|diagnostic| diagnostic.refusal))
}

/// The plan `asked` compiles to after `documents`.
fn plan_of(documents: &[&str], asked: &str) -> Result<Plan> {
    let text = format!("{}\n{asked}", documents.join("\n"));
    let analysis = Analyzer::new()?.analyze(&parse(&text)?);
    let refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile(tree)?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!(
        "{asked} is no query whose answer is markup"
    ))
}

/// The tag of the plan's root.
fn tag(plan: &Plan) -> Option<String> {
    match &plan.template {
        Node::Element(element) => Some(element.tag.clone()),
        _ => None,
    }
}

fn template(text: &str, facet: &str, policies: &Policies) -> Result<Node, Error> {
    let tree = parse(text)
        .map_err(|error| Error::Refused(error.to_string()))?
        .remove(0);
    dialog_notation::view::template(&tree, facet, policies)
}

/// `[:line …]` is a terminal's element: a `tui` template holds it, since
/// no policy is supplied for `tui` and any name is accepted, and a `ui`
/// template is refused it under the HTML renderer's policy.
#[dialog_common::test]
fn it_takes_a_tui_element_under_tui_and_refuses_it_under_ui() -> Result<()> {
    let standard = Policies::standard();
    assert!(template("[:line ?title]", "tui", &standard).is_ok());
    let refused = template("[:line ?title]", UI, &standard);
    assert!(
        matches!(&refused, Err(Error::Refused(said)) if said.contains("is no element a view makes")),
        "{refused:?}"
    );
    // Through a document: the same view under each facet.
    let mut analyzer = Analyzer::new()?;
    let tui = format!(
        "{TODO}\n(query (todo/line ?t is: ?row) (todo ?t title: ?title) \
         (view ?row [:line ?title] facet: :tui))"
    );
    assert!(refusal(&mut analyzer, &tui)?.is_none());
    let ui = format!(
        "{TODO}\n(query (todo/line ?t is: ?row) (todo ?t title: ?title) \
         (view ?row [:line ?title]))"
    );
    let refused = refusal(&mut Analyzer::new()?, &ui)?;
    assert!(
        matches!(&refused, Some(Error::Refused(said)) if said.contains("is no element a view makes")),
        "{refused:?}"
    );
    Ok(())
}

/// What the HTML renderer refuses as a way to script, a `ui` template
/// still is refused as one; the same names under `tui`, whose renderer
/// supplies no policy here, are that renderer's to judge.
#[dialog_common::test]
fn it_refuses_an_unsafe_ui_template_and_leaves_tui_to_its_renderer() -> Result<()> {
    let standard = Policies::standard();
    for text in [
        "[:script ?title]",
        "[:a {:onclick ?title}]",
        "[:a {:href ?url}]",
        "[:div {:style ?css}]",
    ] {
        let refused = template(text, UI, &standard);
        assert!(
            matches!(&refused, Err(Error::Unsafe(_))),
            "{text}: {refused:?}"
        );
        assert!(template(text, "tui", &standard).is_ok(), "{text}");
    }
    let document = format!(
        "{TODO}\n(query (todo/bad ?t is: ?row) (todo ?t title: ?title) \
         (view ?row [:script ?title]))"
    );
    let refused = refusal(&mut Analyzer::new()?, &document)?;
    assert!(matches!(&refused, Some(Error::Unsafe(_))), "{refused:?}");
    Ok(())
}

/// A `ui` template is read only under a policy: with none supplied it is
/// refused as unchecked, by the reader and by an analyzer given no
/// policies, and nothing is defined. Another facet with none is read.
#[dialog_common::test]
fn it_refuses_a_ui_template_read_with_no_policy() -> Result<()> {
    let none = Policies::new();
    let refused = template("[:li ?title]", UI, &none);
    assert!(
        matches!(&refused, Err(Error::Unchecked(facet)) if facet == UI),
        "{refused:?}"
    );
    assert!(template("[:li ?title]", "tui", &none).is_ok());
    let mut analyzer = Analyzer::new()?.with_policies(Policies::new());
    let refused = refusal(&mut analyzer, &format!("{TODO}\n{ROW}"))?;
    assert!(
        matches!(&refused, Some(Error::Unchecked(facet)) if facet == UI),
        "{refused:?}"
    );
    // The refused document defined nothing: the query is unknown after.
    let asked = refusal(&mut analyzer, "(select (todo/row ?t is: ?row) facet: :tui)")?;
    assert!(
        matches!(&asked, Some(Error::Refused(_) | Error::Unknown(_))),
        "{asked:?}"
    );
    Ok(())
}

/// One query, a view for each facet: the facet asked is laid out, `ui`
/// where none is named.
#[dialog_common::test]
fn it_lays_out_the_view_of_the_facet_asked() -> Result<()> {
    let ui = plan_of(&[TODO, ROW], "(select (todo/row ?t is: ?row))")?;
    assert_eq!(ui.facet, UI);
    assert_eq!(tag(&ui).as_deref(), Some("li"));
    let tui = plan_of(&[TODO, ROW], "(select (todo/row ?t is: ?row) facet: :tui)")?;
    assert_eq!(tui.facet, "tui");
    assert_eq!(tag(&tui).as_deref(), Some("line"));
    Ok(())
}

/// Asked through a branch, each facet renders its own markup.
#[dialog_common::test]
async fn it_renders_the_facet_asked() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(&format!("{TODO}\n{ROW}")).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    notebook
        .submit(r#"(assert (todo todo:1 title: "Buy milk"))"#)
        .await?;
    let (ui, _) = notebook.submit("(select (todo/row ?t is: ?row))").await?;
    assert_eq!(ui, [r#"[:li "Buy milk"]"#]);
    let (tui, _) = notebook
        .submit("(select (todo/row ?t is: ?row) facet: :tui)")
        .await?;
    assert_eq!(tui, [r#"[:line "Buy milk"]"#]);
    Ok(())
}

/// A facet asked that the query has no view for is refused, naming the
/// facets it has; so is a facet asked of a query whose answer is not
/// markup.
#[dialog_common::test]
fn it_refuses_a_facet_the_query_has_no_view_for() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    assert!(refusal(&mut analyzer, &format!("{TODO}\n{ROW}"))?.is_none());
    let refused = refusal(
        &mut analyzer,
        "(select (todo/row ?t is: ?row) facet: :speech)",
    )?;
    assert!(
        matches!(&refused, Some(Error::Refused(said))
            if said.contains("`speech`") && said.contains("`ui`") && said.contains("`tui`")),
        "{refused:?}"
    );
    let plain = "(query (todo/titled ?t is: ?title) (todo ?t title: ?title))";
    assert!(refusal(&mut analyzer, plain)?.is_none());
    let refused = refusal(
        &mut analyzer,
        "(select (todo/titled ?t is: ?x) facet: :tui)",
    )?;
    assert!(
        matches!(&refused, Some(Error::Refused(said)) if said.contains("not markup")),
        "{refused:?}"
    );
    Ok(())
}

/// A view collects into its markup only a query with a view for its own
/// facet: one renderer draws the whole. Refused when it is defined.
#[dialog_common::test]
fn it_refuses_a_view_that_collects_a_query_without_its_facet() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let document = format!(
        r#"{TODO}
        (concept (list ?l name: ?name)
          (xyz.list/name of: ?l is: ?name as: :text cardinality: :one))
        (concept (todo/in ?t list: ?l)
          (xyz.todo/list of: ?t is: ?l as: :entity cardinality: :one))
        (query (todo/item ?t list: ?l is: ?item)
          (todo/in ?t list: ?l)
          (todo ?t title: ?title)
          (view ?item [:li ?title]))
        (query (list/screen ?l is: ?screen)
          (list ?l name: ?name)
          (todo/item _ list: ?l is: (distinct ?items))
          (view ?screen [:box ?name ?items] facet: :tui))"#
    );
    let refused = refusal(&mut analyzer, &document)?;
    assert!(
        matches!(&refused, Some(Error::Refused(said))
            if said.contains("todo/item") && said.contains("no view for `tui`")),
        "{refused:?}"
    );
    Ok(())
}

/// A query's answer is markup once per facet, and each view says the
/// same variable.
#[dialog_common::test]
fn it_refuses_two_views_of_one_facet_or_of_two_variables() -> Result<()> {
    for (query, said) in [
        (
            "(query (todo/two ?t is: ?row) (todo ?t title: ?title) \
             (view ?row [:li ?title]) (view ?row [:p ?title] facet: :ui))",
            "second view for `ui`",
        ),
        (
            "(query (todo/two ?t is: ?row) (todo ?t title: ?title) \
             (view ?row [:li ?title]) (view ?other [:line ?title] facet: :tui))",
            "the same variable",
        ),
        (
            "(query (todo/two ?t is: ?row) (todo ?t title: ?title) \
             (view ?row [:li ?title] facet: \"tui\"))",
            "facet: :tui",
        ),
    ] {
        let refused = refusal(&mut Analyzer::new()?, &format!("{TODO}\n{query}"))?;
        assert!(
            matches!(&refused, Some(Error::Refused(text)) if text.contains(said)),
            "{query}: {refused:?}"
        );
    }
    Ok(())
}
