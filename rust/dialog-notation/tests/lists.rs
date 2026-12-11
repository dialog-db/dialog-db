//! A view shows a list. The haiku todo list's view of a list repeats a
//! row for each task, `(... [:li …])`, and that one form is two rules
//! (`prelude.clj`, `repeat`): a deduction whose write folds a row for
//! each task into one value, `(list ?row by: ?position)`, ordered by the
//! position each task sits at in the list's keyed collection, and the
//! view drawing the list around that value, which it reads as one that
//! may be missing, so that a list with no tasks is drawn with none.
//! `dialog-html` draws a list standing as a child as its rows, in order.
//!
//! Through a standing selection the drawn list moves as tasks are added,
//! moved and removed, down to no task and back; a button drawn in a row
//! sends the command of that row's task; the two rules are the form's,
//! and retracting the two takes away all of it; and the two are named
//! by what they are, whatever the view's variables are called.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow, bail, ensure};
use dialog_corpus::Entity;
use dialog_html::markup::Markup;
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Fired, HtmlNode};
use dialog_notation::apply::{Installation, Writer};
use dialog_notation::live::Reader;
use dialog_notation::phase::{self, Core};
use dialog_notation::{
    Analyzer, Answer, ApplyError, Did, Error, Query, Step, Syntax, apply, check,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::ConceptQuery;
use dialog_repository::{Branch, Subscription};

/// The haiku todo list.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// The list's view, its markup repeating a row for each task, and the
/// commands that take a task off and move one.
const LISTED: &str = include_str!("fixtures/haiku-list.clj");

/// What asks for the view of list:home.
const SHOWN: &str = "(select (list:home :list/view {:html ?h}))";

/// `text` read as one form.
fn one(text: &str) -> Syntax {
    dialog_notation::parse(text)
        .expect("reads")
        .into_iter()
        .next()
        .expect("one form")
}

/// `text`, a core form, as a phase prints it.
fn core_form(text: &str) -> Syntax {
    Core::read(&one(text))
        .expect("a core form")
        .expect("a core form")
        .form()
}

/// The view of the list fixture.
fn view() -> Result<Syntax> {
    phase::read(LISTED)?
        .into_iter()
        .find(|form| form.applies() == Some("view"))
        .ok_or_else(|| anyhow!("no view"))
}

/// The view, written in the agreed spelling, expands by two rules about
/// syntax, `repeat` and then `view`, to two core forms: the deduction
/// listing a row for each task by its position, of an entity derived
/// from the view's relation and the list, and the view drawing the list
/// around the rows, read as a list that may be missing and an empty one
/// where it is. The button in a row sends the row's task, its invocation
/// derived in the deduction that builds the row.
#[dialog_common::test]
fn it_expands_a_view_that_repeats_to_a_fold_of_its_rows_and_a_drawing() -> Result<()> {
    let view = view()?;
    let steps: Vec<String> = phase::steps(&view)
        .map_err(|(_, error)| error)?
        .into_iter()
        .map(|step| step.rule)
        .collect();
    assert_eq!(steps, ["repeat", "view"]);
    // What the template names apart, `?row[0]`, is compared untagged:
    // a tagged name does not read back as text.
    let cores: Vec<String> = phase::expand_all(&view)
        .map_err(|(_, error)| error)?
        .iter()
        .map(|core| core.form().to_string().replace("[0]", ""))
        .collect();
    assert_eq!(
        cores,
        [
            core_form(
                r#"(deduce
                     {:when   #{(?list :list/item {?position ?todo})
                                (?todo :todo/title ?title)
                                (?todo :todo/status ?status)
                                (?row = [:li [:span ?status] ?title
                                            [:button {:onclick (?invocation :todo/complete {:todo ?todo})} "Done"]])
                                ({:view :list/view :of ?list} entity/from ?listed)
                                ({:relation :todo/complete :payload {:todo ?todo}} entity/from ?invocation)}
                      :assert #{(?listed :dialog.view/rows (list ?row by: ?position))}})"#
            ).to_string(),
            core_form(
                r#"(deduce
                     {:when   #{(?list :list/name ?name)
                                (?view = [:section [:h1 ?name] [:ul ?rows]])
                                ({:view :list/view :of ?list} entity/from ?listed)
                                (?listed :dialog.view/rows (option ?found))
                                (?none = [])
                                ({:source ?found :fallback ?none} coalesce ?rows)}
                      :assert #{(?list :list/view {:html ?view})}
                      :name   :list/view})"#
            ).to_string(),
        ]
    );
    // A view that repeats nothing is the one rule it was.
    let plain = one("(view (?list :list/view {:html ?view})
           (?list :list/name ?name)
           (?view = [:h1 ?name]))");
    assert_eq!(
        phase::steps(&plain)
            .map_err(|(_, error)| error)?
            .into_iter()
            .map(|step| step.rule)
            .collect::<Vec<_>>(),
        ["view"]
    );
    assert_eq!(phase::expand_all(&plain).map_err(|(_, e)| e)?.len(), 1);
    Ok(())
}

/// A document applied to `branch`: its answers' rows as text, sorted,
/// and what each form did.
async fn submit<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<(Vec<String>, Vec<Vec<Did>>), ApplyError> {
    let checked = check(analyzer, text);
    let applied = apply(branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        if let Ok(Answer::Rows(answered)) = form.answered {
            rows.extend(answered.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    let did = applied
        .report
        .forms
        .into_iter()
        .map(|form| form.did)
        .collect();
    Ok((rows, did))
}

/// The analyzer of `branch` once the todo list and its view are on it.
async fn listed<E: Writer>(branch: &Branch, operator: &E) -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    submit(&mut analyzer, branch, operator, TODO).await?;
    submit(&mut analyzer, branch, operator, LISTED).await?;
    Ok(analyzer)
}

/// The query `text` asks, checked by `analyzer`, kept standing on
/// `branch`: a subscription of the branch, which derives through the
/// rules stored on it.
fn subscribed(analyzer: &mut Analyzer, branch: &Branch, text: &str) -> Result<Standing> {
    let checked = check(analyzer, text);
    let query = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .ok_or_else(|| {
            anyhow!(
                "no query: {:?} {:?}",
                checked.refusals().collect::<Vec<_>>(),
                checked.steps()
            )
        })?;
    ensure!(
        query.rule.is_none(),
        "the view is read by no rule of its own"
    );
    Ok(Standing {
        subscription: branch.subscribe(query.select.clone()),
        query,
    })
}

/// A query kept standing.
struct Standing {
    query: Query,
    subscription: Subscription<ConceptQuery>,
}

impl Standing {
    /// The rows the query answers now, where they moved since the last
    /// poll.
    async fn poll<E: Reader>(&mut self, env: &E) -> Result<Option<Vec<Syntax>>> {
        if self.subscription.poll(env).await?.is_none() {
            return Ok(None);
        }
        Ok(Some(
            self.subscription
                .results()
                .iter()
                .map(|row| self.query.row(row))
                .collect::<Result<_, _>>()?,
        ))
    }
}

/// The markup a row of the view holds: the value of its `:html`.
fn markup(row: &Syntax) -> Result<Syntax> {
    let Syntax::Application(_, operand) = row else {
        bail!("{row} is no row");
    };
    let Some(Syntax::Map(entries)) = operand.terms.get("view") else {
        bail!("{row} has no record");
    };
    entries
        .iter()
        .find_map(|(key, value)| (key == &Syntax::Reference("html".into())).then(|| value.clone()))
        .ok_or_else(|| anyhow!("{row} has no :html"))
}

/// `markup` drawn by `dialog-html` on its wire host, and what was drawn,
/// in order: each element's tag and each text.
fn drawn(markup: &Syntax) -> Result<(Markup<WireHost>, Vec<String>)> {
    let mut page = Markup::new(WireHost::new());
    page.draw(markup)?;
    let outline = page
        .host_mut()
        .take()
        .into_iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element { tag, .. },
                ..
            } => Some(tag),
            WireOp::Create {
                node: HtmlNode::Text(text),
                ..
            } => Some(text),
            _ => None,
        })
        .collect();
    Ok((page, outline))
}

/// What a page shows of list:home with these tasks, each `(status
/// title)`: its name, and a row for each, in order.
fn outline(rows: &[(&str, &str)]) -> Vec<String> {
    let mut drawn: Vec<String> = ["section", "h1", "Home", "ul"].map(String::from).into();
    for (status, title) in rows {
        drawn.extend(["li", "span", status, title, "button", "Done"].map(String::from));
    }
    drawn
}

/// The one row a poll of the view of list:home gave, drawn.
fn shown(polled: Option<Vec<Syntax>>) -> Result<(Markup<WireHost>, Vec<String>)> {
    let rows = polled.ok_or_else(|| anyhow!("the view did not move"))?;
    let [row] = rows.as_slice() else {
        bail!("one view of list:home: {rows:?}");
    };
    drawn(&markup(row)?)
}

/// The list drawn through a standing selection, polled after each
/// change: a task created between two is drawn between them, one moved
/// past the others is drawn last, and one removed is drawn no more.
async fn draws_through_a_subscription<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = listed(branch, operator).await?;
    let mut standing = subscribed(&mut analyzer, branch, SHOWN)?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(
        now,
        outline(&[("todo", "Buy milk"), ("todo", "Call the plumber")])
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/create {:list list:home :title "Water the plants" :position "ab"})"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(
        now,
        outline(&[
            ("todo", "Buy milk"),
            ("todo", "Water the plants"),
            ("todo", "Call the plumber")
        ])
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/move {:list list:home :from "a" :to "c"})"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(
        now,
        outline(&[
            ("todo", "Water the plants"),
            ("todo", "Call the plumber"),
            ("todo", "Buy milk")
        ])
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/remove {:list list:home :position "b"})"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(
        now,
        outline(&[("todo", "Water the plants"), ("todo", "Buy milk")])
    );
    Ok(())
}

#[dialog_common::test]
async fn it_draws_a_lists_rows_in_order_through_a_subscription_on_a_volatile_branch() -> Result<()>
{
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    draws_through_a_subscription(&branch, &operator).await
}

/// On the filesystem provider. Native only: in the browser a peer is
/// kept in IndexedDB and OPFS, and the web run of
/// `it_draws_a_lists_rows_in_order_through_a_subscription_on_a_volatile_branch`
/// covers it there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_draws_a_lists_rows_in_order_through_a_subscription_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    draws_through_a_subscription(&branch, &operator).await
}

/// A list going from one task to none and back: with none the fold
/// derives no list, and the view is drawn with an empty one, its name
/// and its `ul` and no row; with one again it is drawn with it.
async fn draws_an_empty_list<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = listed(branch, operator).await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/remove {:list list:home :position "b"})"#,
    )
    .await?;
    let mut standing = subscribed(&mut analyzer, branch, SHOWN)?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(now, outline(&[("todo", "Buy milk")]));

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/remove {:list list:home :position "a"})"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(now, outline(&[]), "no row, and the list drawn still");

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/create {:list list:home :title "Buy bread" :position "m"})"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(now, outline(&[("todo", "Buy bread")]));
    Ok(())
}

#[dialog_common::test]
async fn it_draws_a_list_with_no_rows_and_with_one_again_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    draws_an_empty_list(&branch, &operator).await
}

/// On the filesystem provider; see the volatile one for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_draws_a_list_with_no_rows_and_with_one_again_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    draws_an_empty_list(&branch, &operator).await
}

/// What a row is drawn from changing while the view is subscribed: a
/// task's title and then its status redraw its row, the others as they
/// were and in their order; the list's name redraws the header and no
/// row; and the title of a task on no list redraws nothing.
async fn redraws_what_a_row_is_drawn_from<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = listed(branch, operator).await?;
    let mut standing = subscribed(&mut analyzer, branch, SHOWN)?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(
        now,
        outline(&[("todo", "Buy milk"), ("todo", "Call the plumber")])
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (?todo :todo/title "Buy oat milk") (list:home :list/item {"a" ?todo}))"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(
        now,
        outline(&[("todo", "Buy oat milk"), ("todo", "Call the plumber")]),
        "the retitled row is drawn with its new title, the other as it was"
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (?todo :todo/status :done) (list:home :list/item {"b" ?todo}))"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    assert_eq!(
        now,
        outline(&[("todo", "Buy oat milk"), ("done", "Call the plumber")]),
        "the row whose status changed is drawn done"
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (list:home :list/name "Errands"))"#,
    )
    .await?;
    let (_, now) = shown(standing.poll(operator).await?)?;
    let mut renamed = outline(&[("todo", "Buy oat milk"), ("done", "Call the plumber")]);
    renamed[2] = "Errands".into();
    assert_eq!(now, renamed, "the header is drawn with the new name");

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:stray :todo/title "On no list"))"#,
    )
    .await?;
    standing.poll(operator).await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:stray :todo/title "Still on no list"))"#,
    )
    .await?;
    // The view reads every title, so the subscription may look again;
    // no row of it moves.
    let moved = standing.subscription.poll(operator).await?;
    ensure!(
        moved.as_ref().is_none_or(|delta| delta.is_empty()),
        "a task on no list redraws nothing: {:?}",
        moved.map(|delta| (delta.asserted.len(), delta.retracted.len()))
    );
    Ok(())
}

#[dialog_common::test]
async fn it_redraws_what_a_row_is_drawn_from_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    redraws_what_a_row_is_drawn_from(&branch, &operator).await
}

/// On the filesystem provider; see the volatile one for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_redraws_what_a_row_is_drawn_from_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    redraws_what_a_row_is_drawn_from(&branch, &operator).await
}

/// A button drawn in a row sends the command of that row's task: the
/// page fires the second row's binding, the mount gives the handler, it
/// is sent, and the second task is done while the first is not.
#[dialog_common::test]
async fn it_sends_the_command_of_the_row_a_button_is_drawn_in() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = listed(&branch, &operator).await?;
    let mut standing = subscribed(&mut analyzer, &branch, SHOWN)?;
    let (page, _) = shown(standing.poll(&operator).await?)?;

    // The buttons are bound in the order they are drawn, a row's after
    // the row before it.
    let handler = page.fired(&Fired {
        binding: 1,
        data: Vec::new(),
    })?;
    let send = phase::handler::send(&handler)?;
    let (_, did) = submit(&mut analyzer, &branch, &operator, &send.form().to_string()).await?;
    ensure!(!did.is_empty(), "the send is applied");
    let (_, now) = shown(standing.poll(&operator).await?)?;
    assert_eq!(
        now,
        outline(&[("todo", "Buy milk"), ("done", "Call the plumber")])
    );
    Ok(())
}

/// The entities of the rules the forms of `did` installed, each form's.
fn installed(did: &[Vec<Did>]) -> Vec<Vec<Entity>> {
    did.iter()
        .map(|form| {
            form.iter()
                .filter_map(|did| match did {
                    Did::Installed(Installation::Deduction | Installation::Induction, rule) => {
                        rule.clone()
                    }
                    _ => None,
                })
                .collect()
        })
        .collect()
}

/// The `dialog.rule/source` facts stored under `rule`.
async fn source<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    rule: &Entity,
) -> Result<Vec<String>> {
    Ok(submit(
        analyzer,
        branch,
        operator,
        &format!("(select (dialog.rule/source of: {rule} is: ?v))"),
    )
    .await?
    .0)
}

/// The view is one form and two rules: what the form did names the two
/// it installed, deductions both. Retracting the two takes away every
/// fact either was stored as, and the view of the list is drawn no more;
/// nothing of either is left to derive. A rule is named by what it is,
/// so the view defined again is two other rules, which draw the list as
/// the new definition says.
async fn removes_both_rules<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    submit(&mut analyzer, branch, operator, TODO).await?;
    let (_, did) = submit(&mut analyzer, branch, operator, LISTED).await?;
    let forms = phase::read(LISTED)?;
    let at = forms
        .iter()
        .position(|form| form.applies() == Some("view"))
        .ok_or_else(|| anyhow!("no view"))?;
    let rules = installed(&did);
    let [fold, drawing] = rules[at].as_slice() else {
        bail!("the view installs two rules: {:?}", did[at]);
    };
    ensure!(
        did[at]
            .iter()
            .all(|did| !matches!(did, Did::Installed(Installation::Induction, _))),
        "{:?}",
        did[at]
    );
    for rule in [fold, drawing] {
        ensure!(
            !source(&mut analyzer, branch, operator, rule)
                .await?
                .is_empty()
        );
    }
    assert_eq!(
        submit(&mut analyzer, branch, operator, SHOWN)
            .await?
            .0
            .len(),
        1
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        &format!("(retract {fold})\n(retract {drawing})"),
    )
    .await?;
    for rule in [fold, drawing] {
        assert_eq!(
            source(&mut analyzer, branch, operator, rule).await?,
            Vec::<String>::new(),
            "{rule} is gone"
        );
    }
    assert_eq!(
        submit(&mut analyzer, branch, operator, SHOWN).await?.0,
        Vec::<String>::new()
    );
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/create {:list list:home :title "Water the plants" :position "ab"})"#,
    )
    .await?;
    assert_eq!(
        submit(&mut analyzer, branch, operator, SHOWN).await?.0,
        Vec::<String>::new(),
        "nor from a commit after"
    );

    // Defined again, with its rows and what is drawn around them both
    // changed, the view is two other rules, and the list is drawn as the
    // new definition says, and only so.
    let again = LISTED
        .replace("\"Done\"", "\"Finish\"")
        .replace("[:h1 ?name]", "[:h2 ?name]");
    let (_, did) = submit(&mut analyzer, branch, operator, &again).await?;
    let rules = installed(&did);
    let [refold, redrawing] = rules[at].as_slice() else {
        bail!("the view installs two rules: {:?}", did[at]);
    };
    ensure!(
        ![fold, drawing].contains(&refold) && ![fold, drawing].contains(&redrawing),
        "{refold} {redrawing}"
    );
    let shown = submit(&mut analyzer, branch, operator, SHOWN).await?.0;
    let [drawn] = shown.as_slice() else {
        bail!("one view of list:home: {shown:?}");
    };
    ensure!(
        drawn.contains("[:h2 \"Home\"]")
            && drawn.contains("\"Finish\"")
            && !drawn.contains("\"Done\""),
        "{drawn}"
    );
    for rule in [fold, drawing] {
        assert_eq!(
            source(&mut analyzer, branch, operator, rule).await?,
            Vec::<String>::new(),
            "{rule} stays gone"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_installs_two_rules_of_the_view_and_retracts_both_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    removes_both_rules(&branch, &operator).await
}

/// On the filesystem provider; see the volatile one for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_two_rules_of_the_view_and_retracts_both_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    removes_both_rules(&branch, &operator).await
}

/// The entities of the rules `text` compiles to after the todo list,
/// in order.
fn identities(text: &str) -> Result<Vec<Entity>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{TODO}\n{text}"));
    if let Some(refused) = checked.refusals().next() {
        bail!("{}", refused.message);
    }
    let before = {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        check(&mut analyzer, TODO).steps().len()
    };
    Ok(checked.steps()[before..]
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        })
        .collect())
}

/// The haiku todo list's view of a list as it was written by hand before
/// a view was split: a deduction folding the rows into `:list/rows`, and
/// a view reading them.
const HAND_WRITTEN: &str = r#"(claim (:list/rows any) {:the :app.list/rows :cardinality :one})
(deduce {:when   #{(?list :list/item {?position ?todo})
                   (?todo :todo/title ?title :todo/status ?status)
                   (?row = [:li [:span ?status] ?title
                            [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]])}
         :assert #{(?list :list/rows (list ?row by: ?position))}})
(claim (:list/view {:html any}) {:the :app.list/view :cardinality :many})
(view (?list :list/view {:html ?view})
  (?list :list/name ?name)
  (?list :list/rows ?rows)
  (?view = [:section [:h1 ?name] [:ul ?rows]]))"#;

/// The two rules of the view are named by what they are: the view with
/// every variable named otherwise compiles to the same two entities; so
/// do the two primitive forms it resolves to, written out; and the two
/// forms an author wrote by hand before the split, which list into a
/// relation of their own, are two other rules.
#[dialog_common::test]
fn it_names_the_two_rules_of_a_view_by_what_they_are() -> Result<()> {
    let view = view()?.to_string();
    let claim = "(claim (:list/view {:html any}) {:the :app.list/view :cardinality :many})";
    let split = identities(&format!("{claim}\n{view}"))?;
    assert_eq!(split.len(), 2, "{split:?}");

    let respelled = [
        ("?list", "?l"),
        ("?view", "?markup"),
        ("?name", "?n"),
        ("?position", "?at"),
        ("?todo", "?task"),
        ("?title", "?t"),
        ("?status", "?s"),
    ]
    .iter()
    .fold(view.clone(), |text, (from, to)| text.replace(from, to));
    ensure!(respelled != view);
    assert_eq!(identities(&format!("{claim}\n{respelled}"))?, split);

    let trees = phase::read(&format!("{TODO}\n{claim}\n{view}"))?;
    let mut relations = phase::Relations::new();
    let refused = phase::declare(&trees, &mut relations);
    ensure!(refused.is_empty(), "{refused:?}");
    let written = trees.last().ok_or_else(|| anyhow!("no view"))?;
    let primitive = phase::expand_all(written)
        .map_err(|(_, error)| error)?
        .iter()
        .map(|core| {
            phase::resolve(core, &relations)
                // Untagged: what the template names apart does not read
                // back as text, and the view names nothing `?row`.
                .map(|resolved| resolved.primitive.form().to_string().replace("[0]", ""))
                .map_err(|(_, error)| error)
        })
        .collect::<Result<Vec<_>, Error>>()?
        .join("\n");
    assert_eq!(identities(&format!("{claim}\n{primitive}"))?, split);

    let by_hand = identities(HAND_WRITTEN)?;
    assert_eq!(by_hand.len(), 2, "{by_hand:?}");
    ensure!(
        by_hand.iter().all(|rule| !split.contains(rule)),
        "{by_hand:?} {split:?}"
    );
    Ok(())
}

/// The fresh variables the view's two rules are written with name apart
/// what the template made, `?row[0]`, from what was written; the
/// identity of the rules is that of their canonical form, in which no
/// name is kept, so a document naming a variable `?row` meets no clash.
#[dialog_common::test]
fn it_keeps_a_variable_written_apart_from_one_the_split_makes() -> Result<()> {
    let view = view()?.to_string().replace("?title", "?row");
    let claim = "(claim (:list/view {:html any}) {:the :app.list/view :cardinality :many})";
    let renamed = identities(&format!("{claim}\n{view}"))?;
    let split = identities(&format!("{claim}\n{}", view.replace("?row", "?title")))?;
    assert_eq!(renamed, split);
    Ok(())
}

/// What `text` meets after the todo list: the refusal of each form
/// refused.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{TODO}\n{text}"));
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// A repeat a view cannot be split by is refused where the view is
/// expanded, as not supported, and nothing of the document is written:
/// two repeats in one markup, each a list of its own; rows that read
/// another variable the view reads outside the repeat; and rows of a
/// subject only the rows read, which a view with no rows could not be
/// drawn for. A rule written as a primitive form with a repeat in it
/// writes the two rules itself, and is refused where it is compiled.
#[dialog_common::test]
async fn it_refuses_a_repeat_a_view_cannot_be_split_by_and_writes_nothing() -> Result<()> {
    let claim = "(claim (:list/view {:html any}) {:the :app.list/view :cardinality :many})";
    let two = "(view (?list :list/view {:html ?view})
                 (?list :list/name ?name)
                 (?list :list/item {?position ?todo})
                 (?todo :todo/title ?title)
                 (?view = [:div [:ul (... [:li ?title])] [:ol (... [:li ?title])]]))";
    let other = "(view (?list :list/view {:html ?view})
                   (?list :list/name ?name)
                   (?list :list/item {?position ?todo})
                   (?todo :todo/title ?name)
                   (?view = [:section [:h1 ?name] [:ul (... [:li ?todo])]]))";
    let inside = "(view (?list :list/view {:html ?view})
                    (?list :list/item {?position ?todo})
                    (?todo :todo/title ?title)
                    (?view = [:ul (... [:li ?title])]))";
    let primitive = r#"(deduce
         {:when   #{(_ claim/one {:the :app.list/name :of ?list :is (text ?name)})
                    (?view = [:ul (... [:li ?name])])}
          :assert #{(_ claim/many {:the :app.list/view :of ?list :is {:html ?view}})}})"#;
    for (text, says) in [
        (two, "repeats more than one part"),
        (other, "?name"),
        (inside, "only inside the repeat"),
        (primitive, "(list ?row by: ?position)"),
    ] {
        let refused = refusals(&format!("{claim}\n{text}"))?;
        assert!(
            matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains(says)),
            "{text}: {refused:?}"
        );

        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let applied = submit(
            &mut analyzer,
            &branch,
            &operator,
            &format!("{TODO}\n{claim}\n{text}"),
        )
        .await;
        assert!(
            matches!(&applied, Err(ApplyError::Refused(diagnostic))
                if matches!(diagnostic.refusal, Some(Error::Unsupported(_)))),
            "{text}: {applied:?}"
        );
        assert_eq!(
            submit(
                &mut analyzer,
                &branch,
                &operator,
                "(select (dialog.rule/source of: ?r is: ?v))"
            )
            .await?
            .0,
            Vec::<String>::new(),
            "{text}: nothing written"
        );
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
