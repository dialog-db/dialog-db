//! An agreed `view`, selected through an analyzer that keeps views as
//! plans ([`Analyzer::with_view_plans`]), checks to a [`Step::View`]: a
//! repeat is a nested level, a view another view reads is a call of its
//! query, and a handler is a send of a declared command whose fields
//! may read the event.

use anyhow::Result;
use dialog_notation::{Analyzer, Checked, Error, Step, check};

/// Items with a title, a list of them, a list of the done ones, and a
/// page that holds both lists.
const NOTEBOOK: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:item/title text) :app.item/title)
(claim (:item/done boolean) :app.item/done)
(command (:item/rename! {:item entity :title text}) :app.item/rename)
(command (:item/check! {:item entity :done boolean}) :app.item/check)

(view (app:main :app/list {:html ?html})
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:ul {:class "items"}
             (... [:li {:data-item ?item}
                    [:span {:class "title"} ?title]
                    [:input {:value ?title
                             :onchange (:item/rename! {:item ?item :title .target.value})}]])]))

(view (app:main :app/done {:html ?html})
  (app:main :app/name _)
  (?item :item/done true)
  (?item :item/title ?title)
  (?html = [:ol {:class "done"}
             (... [:li {:data-item ?item} ?title])]))

(view (app:main :app/page {:html ?html})
  (app:main :app/list {:html ?list})
  (app:main :app/done {:html ?done})
  (?html = [:main ?list ?done]))
"#;

fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?
        .with_policies(dialog_html::policies())
        .with_view_plans())
}

fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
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
    let mut analyzer = analyzer()?;
    Ok(check(&mut analyzer, notebook)
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect())
}

fn plan_of(checked: &Checked) -> Option<&dialog_notation::Plan> {
    checked.steps().iter().find_map(|step| match step {
        Step::View(plan) => Some(&**plan),
        _ => None,
    })
}

/// A view with a repeat checks to a plan of two levels: the list, and
/// a row per item under it, which holds the handler reading what was
/// typed.
#[dialog_common::test]
fn an_agreed_view_with_a_repeat_checks_to_a_plan() -> Result<()> {
    let checked = selected(NOTEBOOK, "(select (?list :app/list {:html ?html}))")?;
    let plan = plan_of(&checked).ok_or_else(|| anyhow::anyhow!("{:?}", checked.steps()))?;
    assert!(plan.layers.len() >= 2, "{:?}", plan.layers);
    assert!(plan.given.is_some(), "{plan:?}");
    Ok(())
}

/// Without the opt-in, the same select reads the view's markup as a
/// value, as before.
#[dialog_common::test]
fn without_view_plans_an_agreed_view_is_a_value() -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    checked(&mut analyzer, &NOTEBOOK.replace(" .target.value", " \"x\""))?;
    let checked = checked(&mut analyzer, "(select (?list :app/list {:html ?html}))")?;
    assert!(plan_of(&checked).is_none(), "{:?}", checked.steps());
    Ok(())
}

/// A page holding two views, each with a repeat, checks to one plan
/// that holds both lists' rows.
#[dialog_common::test]
fn a_page_of_two_views_checks_to_a_plan() -> Result<()> {
    let checked = selected(NOTEBOOK, "(select (?page :app/page {:html ?html}))")?;
    let plan = plan_of(&checked).ok_or_else(|| anyhow::anyhow!("{:?}", checked.steps()))?;
    assert!(plan.layers.len() >= 3, "{:?}", plan.layers);
    Ok(())
}

/// A field reads only what a page gives of an event.
#[dialog_common::test]
fn a_handler_reading_an_unknown_path_is_refused() -> Result<()> {
    let refused = refusals(&NOTEBOOK.replace(".target.value", ".target.files"))?;
    assert!(
        refused
            .iter()
            .any(|error| matches!(error, Error::Refused(why)
            if why.contains("`.target.files` is no read a page gives of an event")
                && why.contains(".target.value"))),
        "{refused:?}"
    );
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
