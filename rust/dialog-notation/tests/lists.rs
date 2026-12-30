//! A view shows a list. The haiku todo list's view of a list repeats a
//! row for each task, `... {?position [:li …]}`, and that
//! one form is one rule whose head holds its markup (`prelude.clj`,
//! `repeat`), kept as the shape of its value
//! (`design/views/differential-subscriptions.md`): a task's row is told
//! apart by the task and stands at the position the task sits at in the
//! list's keyed collection. A select of the view answers the fold of its
//! subscription, and a page of it is drawn by that subscription's edits,
//! the list with no tasks drawn with none.
//!
//! The drawn list moves as tasks are added, moved and removed, down to no
//! task and back; a button drawn in a row sends the command of that row's
//! task; the view is stored as two rules, its rows' and its own, and
//! defined again it is drawn as the new definition says.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow, bail, ensure};
use dialog_corpus::Entity;
use dialog_html::{Fired, HtmlMount, StringHost};
use dialog_notation::apply::{Installation, Writer};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::phase::{self, Core};
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Edit, Mount};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::{ShapeError, Subscription};
use dialog_notation::{Analyzer, ApplyError, Did, Error, Step, Syntax, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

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
        .find(|form| form.applies() == Some("view/html"))
        .ok_or_else(|| anyhow!("no view"))
}

/// The view, written in the agreed spelling, expands in three steps, the
/// display macro, the rule `markup` that puts the markup a premise binds
/// in the concept's head, and then the rule `concept`, to one core form:
/// the deduction of
/// the list's view whose head holds its markup, the repeat in it, and
/// the button in a row the event a page posts, `:on/click`, with the
/// row's task.
#[dialog_common::test]
fn it_expands_a_view_that_repeats_to_one_rule_whose_head_holds_its_markup() -> Result<()> {
    let view = view()?;
    let steps: Vec<String> = phase::steps(&view)
        .map_err(|(_, error)| error)?
        .into_iter()
        .map(|step| step.rule)
        .collect();
    assert_eq!(steps, ["view/html", "bound", "deduce"]);
    let cores: Vec<String> = phase::expand_all(&view)
        .map_err(|(_, error)| error)?
        .iter()
        .map(|core| core.form().to_string())
        .collect();
    assert_eq!(
        cores,
        [core_form(
            r#"(deduce
                 {:when   #{(?list :list/name ?name)
                            (?list :list/item {?position ?todo})
                            (?todo :todo/title ?title)
                            (?todo :todo/status ?status)}
                  :assert #{(?list :list/view
                              {:html [:section [:h1 ?name]
                                       [:ul ... {?position [:li [:span ?status] ?title
                                                  [:button {:on/click (todo/complete! {:todo ?todo})} "Done"]]}]]})}
                  :name   :list/view})"#
        )
        .to_string()]
    );
    // A view that repeats nothing has its markup in its head too.
    let plain = one("(view/html (?list :list/view ?view)
           (?list :list/name ?name)
           (?view = [:h1 ?name]))");
    assert_eq!(
        phase::steps(&plain)
            .map_err(|(_, error)| error)?
            .into_iter()
            .map(|step| step.rule)
            .collect::<Vec<_>>(),
        ["view/html", "bound", "deduce"]
    );
    let cores: Vec<String> = phase::expand_all(&plain)
        .map_err(|(_, e)| e)?
        .iter()
        .map(|core| core.form().to_string())
        .collect();
    assert_eq!(
        cores,
        [core_form(
            "(deduce {:when   #{(?list :list/name ?name)}
                      :assert #{(?list :list/view {:html [:h1 ?name]})}
                      :name   :list/view})"
        )
        .to_string()]
    );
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
    let applied = apply(analyzer, branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        if let Ok(answered) = form.answered {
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

/// The view of list:home on a page: the subscription its select is, kept
/// on `branch`, and the page its edits draw.
struct Page {
    leveled: Leveled,
    mount: Mount,
    html: HtmlMount<StringHost>,
}

impl Page {
    /// The select `text`, checked by `analyzer`, kept on `branch` and
    /// drawn on a page holding nothing.
    async fn open<E: Writer>(
        analyzer: &mut Analyzer,
        branch: &Branch,
        operator: &E,
        text: &str,
    ) -> Result<Self> {
        let checked = check(analyzer, text);
        analyzer.applied(&checked);
        let subscription: Subscription = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow!("no subscription: {:?}", checked.steps()))?;
        let stack = branch.stack().perform(operator).await?;
        let leveled = Live::over(stack).watch(&subscription)?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        Ok(Self {
            leveled,
            mount,
            html: HtmlMount::new(StringHost::default(), places)?,
        })
    }

    /// The edits of what changed since the last frame, drawn.
    async fn frame<E: Writer>(&mut self, branch: &Branch, operator: &E) -> Result<Vec<Edit>> {
        branch.refresh(operator).await?;
        let edits = self.mount.apply(self.leveled.poll(operator).await?)?;
        self.html.apply(&edits)?;
        Ok(edits)
    }

    /// What the page shows, in order: each element's tag and each text.
    fn outline(&self) -> Vec<String> {
        let html = self.html.host().html();
        let mut drawn = Vec::new();
        let mut rest = html.as_str();
        while !rest.is_empty() {
            match rest.strip_prefix('<') {
                Some(tag) => {
                    let end = tag.find('>').unwrap_or(tag.len());
                    let name = tag[..end].split(' ').next().unwrap_or_default();
                    if !name.starts_with('/') {
                        drawn.push(name.to_string());
                    }
                    rest = tag.get(end + 1..).unwrap_or_default();
                }
                None => {
                    let end = rest.find('<').unwrap_or(rest.len());
                    drawn.push(rest[..end].to_string());
                    rest = &rest[end..];
                }
            }
        }
        drawn
    }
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

/// The list drawn from the edits of its subscription, after each change:
/// a task created between two is drawn between them, one moved past the
/// others is moved last, and one removed is drawn no more.
async fn draws_through_a_subscription<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = listed(branch, operator).await?;
    let mut page = Page::open(&mut analyzer, branch, operator, SHOWN).await?;
    page.frame(branch, operator).await?;
    assert_eq!(
        page.outline(),
        outline(&[("todo", "Buy milk"), ("todo", "Call the plumber")])
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/create! {:list list:home :title "Water the plants" :position "ab"})"#,
    )
    .await?;
    page.frame(branch, operator).await?;
    assert_eq!(
        page.outline(),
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
        r#"(:todo/move! {:list list:home :from "a" :to "c"})"#,
    )
    .await?;
    let edits = page.frame(branch, operator).await?;
    ensure!(
        edits.iter().any(|edit| matches!(edit, Edit::Move { .. }))
            && !edits
                .iter()
                .any(|edit| matches!(edit, Edit::Insert { .. } | Edit::Remove { .. })),
        "a task moved moves its row: {edits:?}"
    );
    assert_eq!(
        page.outline(),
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
        r#"(:todo/remove! {:list list:home :position "b"})"#,
    )
    .await?;
    page.frame(branch, operator).await?;
    assert_eq!(
        page.outline(),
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

/// A list going from one task to none and back: with none it is drawn
/// with its name and its `ul` and no row; with one again it is drawn
/// with it.
async fn draws_an_empty_list<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = listed(branch, operator).await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/remove! {:list list:home :position "b"})"#,
    )
    .await?;
    let mut page = Page::open(&mut analyzer, branch, operator, SHOWN).await?;
    page.frame(branch, operator).await?;
    assert_eq!(page.outline(), outline(&[("todo", "Buy milk")]));

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/remove! {:list list:home :position "a"})"#,
    )
    .await?;
    page.frame(branch, operator).await?;
    assert_eq!(
        page.outline(),
        outline(&[]),
        "no row, and the list drawn still"
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(:todo/create! {:list list:home :title "Buy bread" :position "m"})"#,
    )
    .await?;
    page.frame(branch, operator).await?;
    assert_eq!(page.outline(), outline(&[("todo", "Buy bread")]));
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

/// What a row is drawn from changing while the view is kept: a task's
/// title and then its status set its row, the others as they were and
/// in their order; the list's name sets the header and no row; and the
/// title of a task on no list makes no edit.
async fn redraws_what_a_row_is_drawn_from<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = listed(branch, operator).await?;
    let mut page = Page::open(&mut analyzer, branch, operator, SHOWN).await?;
    page.frame(branch, operator).await?;
    assert_eq!(
        page.outline(),
        outline(&[("todo", "Buy milk"), ("todo", "Call the plumber")])
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(induce {:when   #{(list:home :list/item {"a" ?todo})
                              (unless (?todo :todo/title "Buy oat milk"))}
                    :assert #{(?todo :todo/title "Buy oat milk")}})"#,
    )
    .await?;
    let edits = page.frame(branch, operator).await?;
    ensure!(
        matches!(edits.as_slice(), [Edit::Set { .. }]),
        "the retitled row is set, and nothing else: {edits:?}"
    );
    assert_eq!(
        page.outline(),
        outline(&[("todo", "Buy oat milk"), ("todo", "Call the plumber")]),
        "the retitled row is drawn with its new title, the other as it was"
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(induce {:when   #{(list:home :list/item {"b" ?todo})
                              (unless (?todo :todo/status :done))}
                    :assert #{(?todo :todo/status :done)}})"#,
    )
    .await?;
    page.frame(branch, operator).await?;
    assert_eq!(
        page.outline(),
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
    page.frame(branch, operator).await?;
    let mut renamed = outline(&[("todo", "Buy oat milk"), ("done", "Call the plumber")]);
    renamed[2] = "Errands".into();
    assert_eq!(
        page.outline(),
        renamed,
        "the header is drawn with the new name"
    );

    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:stray :todo/title "On no list"))"#,
    )
    .await?;
    page.frame(branch, operator).await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:stray :todo/title "Still on no list"))"#,
    )
    .await?;
    let edits = page.frame(branch, operator).await?;
    ensure!(
        edits.is_empty(),
        "a task on no list makes no edit: {edits:?}"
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
/// page fires the second row's binding, the mount builds its command
/// from the row, it is sent, and the second task is done while the
/// first is not.
#[dialog_common::test]
async fn it_sends_the_command_of_the_row_a_button_is_drawn_in() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = listed(&branch, &operator).await?;
    let mut page = Page::open(&mut analyzer, &branch, &operator, SHOWN).await?;
    page.frame(&branch, &operator).await?;

    // The buttons are bound in the order they are drawn, a row's after
    // the row before it.
    let command = page.html.fired(&Fired {
        binding: 1,
        data: Vec::new(),
        command: None,
    })?;
    let (_, did) = submit(&mut analyzer, &branch, &operator, &command.text()?).await?;
    ensure!(!did.is_empty(), "the send is applied");
    page.frame(&branch, &operator).await?;
    assert_eq!(
        page.outline(),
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

/// The view is one form kept as a shape and stored as two rules, its rows
/// and what is drawn around them, and the select of it answers the list
/// drawn, by the program that defined it and by another on the branch.
/// Defined again, with both changed, it answers each as the new definition
/// says, and only so: the rule it was is taken back.
async fn keeps_the_view_as_a_shape<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    submit(&mut analyzer, branch, operator, TODO).await?;
    let (_, did) = submit(&mut analyzer, branch, operator, LISTED).await?;
    let forms = phase::read(LISTED)?;
    let at = forms
        .iter()
        .position(|form| form.applies() == Some("view/html"))
        .ok_or_else(|| anyhow!("no view"))?;
    let first = installed(&did)[at].clone();
    ensure!(
        first.len() == 2 && matches!(did[at].as_slice(), [Did::Shaped, ..]),
        "the view installs its rows and itself: {:?}",
        did[at]
    );
    let shown = submit(&mut analyzer, branch, operator, SHOWN).await?.0;
    let [drawn] = shown.as_slice() else {
        bail!("one view of list:home: {shown:?}");
    };
    ensure!(
        drawn.contains("[:h1 \"Home\"]") && drawn.contains("\"Done\""),
        "{drawn}"
    );

    let again = LISTED
        .replace("\"Done\"", "\"Finish\"")
        .replace("[:h1 ?name]", "[:h2 ?name]");
    let (_, did) = submit(&mut analyzer, branch, operator, &again).await?;
    ensure!(
        did[at]
            .iter()
            .any(|did| matches!(did, Did::Uninstalled(rule) if *rule == first[1])),
        "{:?}",
        did[at]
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
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_view_as_a_shape_and_defined_again_as_the_new_one_on_a_volatile_branch()
-> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    keeps_the_view_as_a_shape(&branch, &operator).await
}

/// On the filesystem provider; see the volatile one for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_view_as_a_shape_and_defined_again_as_the_new_one_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    keeps_the_view_as_a_shape(&branch, &operator).await
}

/// The entities of the rules `text` compiles to after the todo list,
/// in order.
fn identities(text: &str) -> Result<Vec<Entity>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{TODO}\n{text}"));
    if let Some(refused) = checked.refusals().next() {
        bail!("{}", refused.message);
    }
    let before = {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        check(&analyzer, TODO).steps().len()
    };
    Ok(checked.steps()[before..]
        .iter()
        .flat_map(|step| match step {
            Step::Deduce(rule) => vec![rule.this()],
            Step::Induce(rule) => vec![rule.this()],
            Step::Shaped(shaped) => shaped.stored.iter().map(|rule| rule.this()).collect(),
            _ => Vec::new(),
        })
        .collect())
}

/// The haiku todo list's view of a list as it was written by hand: a
/// deduction folding the rows into `:list/rows`, and a view reading them.
/// The rows hold no handler: markup a rule computes as a value is drawn
/// by nothing, so a handler in it is refused (`Error::Handler`).
const HAND_WRITTEN: &str = r#"(concept :list/rows :the app.list/rows :as any)
(deduce {:when   #{(?list :list/item {?position ?todo})
                   (?todo :todo/title ?title :todo/status ?status)
                   (?row = [:li [:span ?status] ?title
                            [:button "Done"]])}
         :assert #{(?list :list/rows (list ?row :by ?position))}})
(concept :list/view :the app.list/view :as {:html any})
(view/html (?list :list/view ?view)
  (?list :list/name ?name)
  (?list :list/rows ?rows)
  (?view = [:section [:h1 ?name] [:ul ?rows]]))"#;

/// A view that repeats is stored as a rule folding its rows and one that
/// reads them, the same two however its variables are named. One reading a
/// list an author folds by hand into a relation of its own repeats
/// nothing, and is one rule beside the author's.
#[dialog_common::test]
fn it_stores_the_same_rules_of_a_view_however_its_variables_are_named() -> Result<()> {
    let view = view()?.to_string();
    let claim = "(concept :list/view :the app.list/view :as {:html any})";
    let stored = identities(&format!("{claim}\n{view}"))?;
    assert_eq!(stored.len(), 2, "{stored:?}");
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
    assert_eq!(identities(&format!("{claim}\n{respelled}"))?, stored);
    let by_hand = identities(HAND_WRITTEN)?;
    assert_eq!(by_hand.len(), 2, "{by_hand:?}");
    Ok(())
}

/// A page that places the list's markup calls the list's view: the
/// view's variables are put in renamed apart, each tagged with the call,
/// so a variable the page writes that a renaming by text would make,
/// `?title-call1`, joins none of them. The page shows the list's name
/// beside the list, and each title in it.
#[dialog_common::test]
async fn it_keeps_a_variable_written_apart_from_one_a_call_makes() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = listed(&branch, &operator).await?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        "(concept :list/screen :the app.list/screen :as {:html any})
         (view/html (?list :list/screen ?html)
           (?list :list/view {:html ?shown})
           (?list :list/name ?title-call1)
           (?html = [:main [:p ?title-call1] ?shown]))",
    )
    .await?;
    let mut page = Page::open(
        &mut analyzer,
        &branch,
        &operator,
        "(select (list:home :list/screen {:html ?h}))",
    )
    .await?;
    page.frame(&branch, &operator).await?;
    let mut expected: Vec<String> = ["main", "p", "Home"].map(String::from).into();
    expected.extend(outline(&[
        ("todo", "Buy milk"),
        ("todo", "Call the plumber"),
    ]));
    assert_eq!(page.outline(), expected);
    Ok(())
}

/// What `text` meets after the todo list: the refusal of each form
/// refused.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{TODO}\n{text}"));
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// A view whose value cannot be kept as a shape is refused where it is
/// checked, as not supported, and nothing of the document is written:
/// rows of a subject only the rows read, whose value with no rows could
/// not be there. A rule written as a primitive form with a repeat in a
/// premise is refused where it is compiled. Rows that read a variable
/// the view reads outside the repeat are joined on it, and kept; so are
/// two repeats side by side over the same premises, each the same rows.
#[dialog_common::test]
async fn it_refuses_a_view_it_cannot_shape_and_writes_nothing() -> Result<()> {
    let claim = "(concept :list/view :the app.list/view :as {:html any})";
    let two = "(view/html (?list :list/view ?view)
                 (?list :list/name ?name)
                 (?list :list/item {?position ?todo})
                 (?todo :todo/title ?title)
                 (?view = [:div [:ul ... (distinct [:li ?title])]
                                [:ol ... (distinct [:li ?title])]]))";
    let inside = "(view/html (?list :list/view ?view)
                    (?list :list/item {?position ?todo})
                    (?todo :todo/title ?title)
                    (?view = [:ul ... (distinct [:li ?title])]))";
    let primitive = r#"(deduce
         {:when   #{(_ claim-one {:the :app.list/name :of ?list :is (text ?name)})
                    (?view = [:ul ... (distinct [:li ?name])])}
          :assert #{(_ claim-many {:the :app.list/view :of ?list :is {:html ?view}})}})"#;
    for text in [inside, primitive] {
        let refused = refusals(&format!("{claim}\n{text}"))?;
        // The rows of a subject only they read are refused as unrooted,
        // naming the subject; a repeat in a primitive rule's premise is
        // not supported.
        assert!(
            match text == inside {
                true => matches!(refused.as_slice(),
                    [Error::Shape(ShapeError::Unrooted(subject))] if subject == "list"),
                false => matches!(refused.as_slice(),
                    [Error::Unsupported(message)] if message.contains("in the rule's head")),
            },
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
                if matches!(diagnostic.refusal, Some(Error::Unsupported(_) | Error::Shape(_)))),
            "{text}: {applied:?}"
        );
        assert_eq!(
            submit(
                &mut analyzer,
                &branch,
                &operator,
                "(concept :rule/source :the dialog.rule/source :as any) (select (?r :rule/source ?v))"
            )
            .await?
            .0,
            Vec::<String>::new(),
            "{text}: nothing written"
        );
    }

    let other = "(view/html (?list :list/view ?view)
                   (?list :list/name ?name)
                   (?list :list/item {?position ?todo})
                   (?todo :todo/title ?name)
                   (?view = [:section [:h1 ?name] [:ul ... (distinct [:li ?todo])]]))";
    for (text, parts) in [(other, 2), (two, 3)] {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&analyzer, &format!("{TODO}\n{claim}\n{text}"));
        ensure!(
            checked.refusals().next().is_none(),
            "{text}: {:?}",
            checked.diagnostics()
        );
        ensure!(
            checked
                .steps()
                .iter()
                .any(|step| matches!(step, Step::Shaped(shaped) if shaped.parts.len() == parts)),
            "{text}: {:?}",
            checked.steps()
        );
    }
    Ok(())
}

/// A spread in markup whose row is no element, text a row reads,
/// `[:p ... (distinct ?title)]` or `[:ul ... {?position ?title}]`, or a constant,
/// would stand at no element of the page, so a mount of it could not
/// place it: it is refused where it is checked, as a row that is no
/// element, `ShapeError::Unelemented`, naming the spread, and nothing of
/// the document is written. A constant row reads nothing, and is refused
/// as unread, `ShapeError::Unread`. A spread of a variable, `[:ul ...
/// ?rows]`, is no spread of rows, and refused as malformed,
/// `ShapeError::Malformed`. The same rows each in an
/// element, `[:p ... (distinct [:span ?title])]`, are kept, and run: a select of
/// the view answers, and a page of its subscription is mounted and drawn,
/// a row each.
#[dialog_common::test]
async fn it_refuses_a_spread_in_markup_whose_row_is_no_element() -> Result<()> {
    let claim = "(concept :list/view :the app.list/view :as {:html any})";
    let viewed = |markup: &str| {
        format!(
            "(view/html (?list :list/view ?view)
               (?list :list/name ?name)
               (?list :list/item {{?position ?todo}})
               (?todo :todo/title ?title)
               (?view = [:section [:h1 ?name] {markup}]))"
        )
    };
    for markup in ["[:p ... (distinct ?title)]", "[:ul ... {?position ?title}]"] {
        let text = viewed(markup);
        let refused = refusals(&format!("{claim}\n{text}"))?;
        assert!(
            matches!(refused.as_slice(),
                [Error::Shape(ShapeError::Unelemented(spread))] if spread.starts_with("... ")),
            "{markup}: {refused:?}"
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
                if matches!(diagnostic.refusal, Some(Error::Shape(ShapeError::Unelemented(_))))),
            "{markup}: {applied:?}"
        );
        assert_eq!(
            submit(
                &mut analyzer,
                &branch,
                &operator,
                "(concept :rule/source :the dialog.rule/source :as any) (select (?r :rule/source ?v))"
            )
            .await?
            .0,
            Vec::<String>::new(),
            "{markup}: nothing written"
        );
    }
    // A constant row reads nothing, and is refused before it is placed.
    let refused = refusals(&format!(
        "{claim}\n{}",
        viewed(r#"[:p ... (distinct "a task")]"#)
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Shape(ShapeError::Unread(_))]),
        "{refused:?}"
    );
    let refused = refusals(&format!("{claim}\n{}", viewed("[:ul ... ?rows]")))?;
    assert!(
        matches!(refused.as_slice(), [Error::Shape(ShapeError::Malformed(spread))]
            if spread == "... ?rows"),
        "[:ul ... ?rows]: {refused:?}"
    );

    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    submit(&mut analyzer, &branch, &operator, TODO).await?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        &format!("{claim}\n{}", viewed("[:p ... (distinct [:span ?title])]")),
    )
    .await?;
    let (selected, _) = submit(&mut analyzer, &branch, &operator, SHOWN).await?;
    assert_eq!(selected.len(), 1, "a select answers: {selected:?}");
    let mut page = Page::open(&mut analyzer, &branch, &operator, SHOWN).await?;
    page.frame(&branch, &operator).await?;
    assert_eq!(
        page.outline(),
        [
            "section",
            "h1",
            "Home",
            "p",
            "span",
            "Buy milk",
            "span",
            "Call the plumber"
        ]
    );
    Ok(())
}

/// A board's lists, kept as a shape, for the rules below to read.
const BOARD_LISTS: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :board/open :the app.board/open :as boolean)
(concept :list/board :the app.list/board :as entity)
(concept :list/name :the app.list/name :as text)
(concept :board/lists :the app.board/lists :as any)
(concept :board/page :the app.board/page :as any)
(rule (deduce (?b :board/lists {:lists [... (distinct {:name ?ln})]}))
  (?b :board/open true) (?l :list/board ?b) (?l :list/name ?ln))
"#;

/// What a shaped rule cannot read, and two rules of one document that
/// keep one relation as a shape, are refused where they are checked,
/// each by its own variant, and nothing of the document that holds one
/// is written:
///
/// - a shaped rule that reads its own value;
/// - a second shaped rule of a relation in the same document.
///
/// In a later document, another rule of the relation supersedes the
/// first and is warned of, and the same rule again is no other rule.
#[dialog_common::test]
async fn it_refuses_a_shaped_read_it_cannot_keep_and_writes_nothing() -> Result<()> {
    let own = "(rule (deduce (?b :board/page {:title ?bn :seen [... (distinct {:title ?t})]}))
                 (?b :board/name ?bn) (?b :board/page {:title ?t}))";
    let page = "(rule (deduce (?b :board/page {:lists [... (distinct {:name ?ln})]}))
                  (?b :board/name _) (?l :list/board ?b) (?l :list/name ?ln))";
    let other = "(rule (deduce (?b :board/page {:names [... (distinct ?ln)]}))
                   (?b :board/name _) (?l :list/board ?b) (?l :list/name ?ln))";
    let refused_as = |text: &str, refused: &[Error]| match text {
        _ if text == own => matches!(refused,
            [Error::Shape(ShapeError::Recursive { relation, .. })] if relation == "app.board/page"),
        _ => matches!(refused,
            [Error::Shape(ShapeError::Redefined { relation })] if relation == "app.board/page"),
    };
    let twice = format!("{page}\n{other}");
    for text in [own, twice.as_str()] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &format!("{BOARD_LISTS}\n{text}"));
        analyzer.applied(&checked);
        let refused: Vec<Error> = checked
            .refusals()
            .filter_map(|diagnostic| diagnostic.refusal.clone())
            .collect();
        assert!(refused_as(text, &refused), "{text}: {refused:?}");

        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?;
        let applied = submit(
            &mut analyzer,
            &branch,
            &operator,
            &format!("{BOARD_LISTS}\n{text}"),
        )
        .await;
        assert!(
            matches!(&applied, Err(ApplyError::Refused(diagnostic))
                if matches!(diagnostic.refusal, Some(Error::Shape(_)))),
            "{text}: {applied:?}"
        );
        assert_eq!(
            submit(
                &mut analyzer,
                &branch,
                &operator,
                "(concept :rule/source :the dialog.rule/source :as any) (select (?r :rule/source ?v))"
            )
            .await?
            .0,
            Vec::<String>::new(),
            "{text}: nothing written"
        );
    }

    // In a later document, the same rule again says nothing, and another
    // rule supersedes the first, as a document defined again does, with
    // a warning that says so.
    let mut analyzer = Analyzer::new()?;
    let first = check(&analyzer, &format!("{BOARD_LISTS}\n{page}"));
    analyzer.applied(&first);
    ensure!(
        first.refusals().next().is_none(),
        "{:?}",
        first.diagnostics()
    );
    let warned = |checked: &dialog_notation::Checked| {
        checked
            .diagnostics()
            .iter()
            .filter(|said| said.message.contains("supersedes"))
            .count()
    };
    let again = check(&analyzer, page);
    analyzer.applied(&again);
    ensure!(
        again.refusals().next().is_none() && warned(&again) == 0,
        "{:?}",
        again.diagnostics()
    );
    let superseding = check(&analyzer, other);
    ensure!(
        superseding.refusals().next().is_none() && warned(&superseding) == 1,
        "{:?}",
        superseding.diagnostics()
    );
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
