p='rust/dialog-notation/tests/view_shapes.rs'
s=open(p).read()
def rep(a,b):
    global s
    assert s.count(a)==1, a
    s=s.replace(a,b)
rep('''//! An agreed `view`, selected through an analyzer that keeps views as
//! plans ([`Analyzer::with_view_plans`]), checks to a [`Step::View`]: a
//! repeat is a nested level, a view another view reads is a call of its
//! query, and a handler is a send of a declared command whose fields
//! may read the event.''','''//! An agreed `view` whose markup repeats, or places another such view's
//! markup, is a rule kept as the shape of its value, and a select of it
//! checks to a [`Step::Subscribed`]: a repeat is a nested level, a view
//! another view reads is a call of its rule, and a handler is the event
//! of a declared command whose fields may read the event.''')
rep('''(view (app:main :app/list {:html ?html})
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
             (... [:li {:data-item ?item} ?title])]))''','''(view (app:main :app/list {:html ?html})
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:ul {:class "items"}
             (... [:li {:data-item ?item}
                    [:span {:class "title"} ?title]
                    [:input {:value ?title
                             :onchange (:item/rename! {:item ?item :title .target.value})}]]
                  key: ?item)]))

(view (app:main :app/done {:html ?html})
  (app:main :app/name _)
  (?item :item/done true)
  (?item :item/title ?title)
  (?html = [:ol {:class "done"}
             (... [:li {:data-item ?item} ?title] key: ?item)]))''')
rep('''fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?
        .with_policies(dialog_html::policies())
        .with_view_plans())
}''','''fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}''')
rep('''fn plan_of(checked: &Checked) -> Option<&dialog_notation::Plan> {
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
    checked(&mut analyzer, &NOTEBOOK.replace(" .target.value", " \\"x\\""))?;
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
}''','''fn subscribed(checked: &Checked) -> Option<&Subscription> {
    checked.steps().iter().find_map(|step| match step {
        Step::Subscribed(subscription) => Some(&**subscription),
        _ => None,
    })
}

/// A view with a repeat checks to a shape of two parts, the list and a
/// row per item under it, which holds the handler reading what was
/// typed as the event it posts; a select of it is its subscription.
#[dialog_common::test]
fn an_agreed_view_with_a_repeat_checks_to_a_shape() -> Result<()> {
    let checked = selected(NOTEBOOK, "(select (?list :app/list {:html ?html}))")?;
    let subscription =
        subscribed(&checked).ok_or_else(|| anyhow::anyhow!("{:?}", checked.steps()))?;
    assert_eq!(subscription.shaped.parts.len(), 2, "{subscription:?}");
    assert_eq!(subscription.shaped.parts[1].key, vec!["item".to_string()]);
    assert!(
        subscription
            .shaped
            .value
            .to_string()
            .contains(":on/change (item/rename! item: ?item title: .target.value)"),
        "{}",
        subscription.shaped.value
    );
    Ok(())
}

/// A view whose markup neither repeats nor places another view's is a
/// rule as any other: a select of it reads the value it derives.
#[dialog_common::test]
fn a_view_with_no_repeat_is_a_value() -> Result<()> {
    let notebook = r#"
(claim (:app/name text) :app.app/name)
(view (app:main :app/title {:html ?html})
  (app:main :app/name ?name)
  (?html = [:h1 ?name]))
"#;
    let checked = selected(notebook, "(select (?app :app/title {:html ?html}))")?;
    assert!(subscribed(&checked).is_none(), "{:?}", checked.steps());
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
}''')
rep('''use dialog_notation::{Analyzer, Checked, Error, Step, check};''','''use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Error, Step, check};''')
open(p,'w').write(s)
