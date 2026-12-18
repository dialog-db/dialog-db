//! The driver, `dialog_notation::live`, when a poll fails part way: a
//! read of the branch fails at each place a poll reads in turn, and the
//! polls after it give what the branch holds, with nothing lost of what
//! the subscriptions reported before the failure.

#![allow(deprecated)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use dialog_capability::{Command, Fork, Provider, Resume};
use dialog_common::{Held, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Put};
use dialog_effects::authority::Identify;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::Resolve;
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Step, check};
use dialog_repository::RemoteSite;
use dialog_search_tree::{DialogSearchTreeError, nodes};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// An env that is the notebook's, but for one read of a node, the one
/// it is armed for, which fails.
#[derive(Clone)]
struct Flaky<E> {
    env: E,
    /// How many node reads to let through before the one that fails;
    /// `usize::MAX` for none.
    left: Arc<AtomicUsize>,
    /// Whether the armed read has failed.
    failed: Arc<AtomicUsize>,
}

impl<E> Flaky<E> {
    fn new(env: E) -> Self {
        Flaky {
            env,
            left: Arc::new(AtomicUsize::new(usize::MAX)),
            failed: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Fail the read after `passing` more.
    fn arm(&self, passing: usize) {
        self.failed.store(0, Ordering::SeqCst);
        self.left.store(passing, Ordering::SeqCst);
    }

    fn disarm(&self) -> bool {
        self.left.store(usize::MAX, Ordering::SeqCst);
        self.failed.load(Ordering::SeqCst) > 0
    }
}

macro_rules! delegate {
    ($($command:ty),* $(,)?) => {
        $(
            impl<E: Provider<$command>> Provider<$command> for Flaky<E> {
                fn execute(&self, input: <$command as Command>::Input)
                    -> Resume<'_, <$command as Command>::Output> {
                    self.env.execute(input)
                }
            }
        )*
    };
}

delegate!(
    BlobRead,
    Get,
    Put,
    Resolve,
    Identify,
    ArchiveLoad,
    nodes::Write<CorpusNode>,
    nodes::Preload<CorpusNode>,
    BlobLoad,
    dialog_corpus::Preload,
    dialog_corpus::Speculation,
    Fork<RemoteSite, Resolve>,
);

impl<E: Provider<nodes::Read<CorpusNode>>> Provider<nodes::Read<CorpusNode>> for Flaky<E> {
    fn execute(
        &self,
        input: nodes::Read<CorpusNode>,
    ) -> Resume<'_, Result<Option<CorpusNode>, DialogSearchTreeError>> {
        let left = self.left.load(Ordering::SeqCst);
        if left == 0 {
            self.left.store(usize::MAX, Ordering::SeqCst);
            self.failed.fetch_add(1, Ordering::SeqCst);
            return Resume::now(Err(DialogSearchTreeError::Node(
                "a read made to fail".into(),
            )));
        }
        if left != usize::MAX {
            self.left.store(left - 1, Ordering::SeqCst);
        }
        self.env.execute(input)
    }
}

impl<E: Holds> Holds for Flaky<E> {
    fn held(&self, key: &str) -> Option<Held> {
        self.env.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.env.hold(key, handle)
    }
}

const TAGGED: &str = r#"
    (concept (task ?t title: ?title)
      (xyz.task/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (task/tag ?t tag: ?g)
      (xyz.task/tag of: ?t is: ?g as: :text cardinality: :many))
    (claim (:task/title text) :xyz.task/title)
    (claim (:task/tag* text) :xyz.task/tag)
    (concept (?t :task/pair* {:title ?title :tag ?g})
      (?t :task/title ?title)
      (?t :task/tag* ?g))
"#;

/// A select of a concept: what the concept's stored rule derives, read
/// with no rule of its own.
const PAIRED: &str = "(select (?t :task/pair* ?pair))";

/// A select joining two reads, which has a rule of its own deriving its
/// report: what a standing select lays on the overlay and holds.
const PAIRS: &str = "(select (?t :task/title ?title) (?t :task/tag* ?g))";

/// A row of each task, its title and a chip of each of its tags: the
/// tasks' fields claimed in the agreed spelling, of the attributes
/// `TAGGED`'s concepts read, which a view reads.
///
/// CHANGED: the row was a query view collecting another query view's
/// chips, `(task/chip ?t is: (distinct ?chips))`; a view's markup
/// repeats each tag instead. A flat view of a row a tag, `task/flat`,
/// showed a tag of many outside any repeat, which is refused now
/// (`Undetermined`); the tests that read it read the row.
const ROW: &str = r#"
    (claim (:task/title text) :xyz.task/title)
    (claim (:task/tag* text) :xyz.task/tag)
    (claim (:task/row {:html any}) :xyz.task/row)
    (view/html (?t :task/row ?row)
      (?t :task/title ?title)
      (?t :task/tag* ?g)
      (?row = [:li ?title ... #{[:span {:class "tag"} ?g]}]))
    (select (?t :task/row {:html ?row}))"#;

/// The select of the task row, as the subscription a watch keeps.
fn row() -> Result<Subscription> {
    let checked = check(
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
        ROW,
    );
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("the row is refused: {refused:?}");
    }
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no select of a view: {:?}", checked.steps()))
}

/// A page drawing `subscription`'s edits as HTML text.
fn page(subscription: &Subscription) -> Result<HtmlMount<StringHost>> {
    Ok(HtmlMount::new(
        StringHost::default(),
        Places::shaped(&subscription.shaped, &dialog_html::policies())?,
    )?)
}

/// `subscription` drawn once from `live`, as HTML text.
async fn drawn<E: dialog_notation::live::Reader>(
    live: &Live,
    subscription: &Subscription,
    env: &E,
) -> Result<String> {
    let (places, frame) = live
        .once(subscription, &dialog_html::policies(), env)
        .await?;
    Ok(dialog_html::render(places, frame)?)
}

/// A notebook with the concepts and one task with a tag.
async fn tasks() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(TAGGED).await?;
    notebook
        .submit(
            r#"(assert (task task:1 title: "Buy milk"))
               (assert (task/tag task:1 tag: "errand"))"#,
        )
        .await?;
    Ok(notebook)
}

/// What changes both layers of the row.
const CHANGE: &str = r#"(assert (task task:3 title: "Water plants"))
    (assert (task/tag task:3 tag: "home"))
    (assert (task/tag task:1 tag: "dairy"))"#;

/// How many places a poll may fail at that are tried.
const PLACES: usize = 200;

/// A view watched: whichever read of the poll after a change fails, the
/// polls after it leave the page as the branch draws it once. A read
/// that fails does not always fail the poll; one that does is counted,
/// and some must.
#[dialog_common::test]
async fn it_loses_nothing_of_a_view_when_a_poll_fails() -> Result<()> {
    let mut failures = 0;
    for passing in 0..PLACES {
        let mut notebook = tasks().await?;
        let env = Flaky::new(notebook.operator.clone());
        let live = Live::new(notebook.branch.clone());
        let subscription = row()?;
        let mut watched = live.watch(&subscription)?;
        let mut mount = Mount::new(watched.chains().to_vec())?;
        let mut page = page(&subscription)?;
        page.apply(&mount.apply(watched.poll(&env).await?)?)?;
        notebook.submit(CHANGE).await?;
        env.arm(passing);
        let polled = watched.poll(&env).await;
        if !env.disarm() {
            break;
        }
        match polled {
            Ok(frame) => page.apply(&mount.apply(frame)?)?,
            Err(_) => failures += 1,
        }
        for _ in 0..2 {
            page.apply(&mount.apply(watched.poll(&env).await?)?)?;
        }
        assert!(
            page.host().html().contains("dairy"),
            "{}",
            page.host().html()
        );
        assert_eq!(
            page.host().html(),
            drawn(&live, &subscription, &env).await?,
            "after a read failed with {passing} let through"
        );
    }
    assert!(failures > 0, "no poll was made to fail");
    Ok(())
}

/// A view's subscription meets no evaluation error from data: what the
/// check accepted is evaluated over whatever a replica holds, and a value
/// a premise cannot use answers nothing. A formula given a value it
/// cannot add, text where `math/sum` takes numbers, and a value stored
/// under the attribute in another type than the claim says, leave that
/// entity's row out, and the other entity's row stands; the poll is no
/// error. (At d778d09bb this test told an engine error naming a derived
/// attribute by its hash in the author's terms; no view reads a relation
/// named by a hash now, and no input found makes a view's poll fail, so
/// `Subscription::told` went with it. The datum is left out silently, not
/// reported: a spec question.)
#[dialog_common::test]
async fn it_meets_no_evaluation_error_from_data_a_views_premises_cannot_use() -> Result<()> {
    let page = "(claim (:item/page {:html any}) :app.item/page)";
    for (definitions, data) in [
        (
            "(claim (:item/v any) :app.item/v)
             (view/html (?i :item/page ?p)
               (?i :item/v ?v) ({:of ?v :with 1} math/sum ?w) (?p = [:b ?w]))",
            r#"(assert (item:1 :item/v "seven")) (assert (item:2 :item/v 7))"#,
        ),
        (
            "(claim (:item/n integer) :app.item/v)
             (view/html (?i :item/page ?p)
               (?i :item/n ?v) ({:of ?v :with 1} math/sum ?w) (?p = [:b ?w]))",
            r#"(claim (:item/raw text) :app.item/raw)
               (assert (item:2 :item/n 7))"#,
        ),
    ] {
        // Arithmetic of an `any` read is no one number type, refused at
        // the check (the maintainer, 2026-12-16, "Approve narrowing"): the
        // integer case below asks the same of one type.
        if definitions.contains(":item/v any") {
            let checked = check(
                &mut Analyzer::new()?.with_policies(dialog_html::policies()),
                &format!("{page}\n{definitions}"),
            );
            let refused: Vec<_> = checked
                .refusals()
                .filter_map(|said| said.refusal.clone())
                .collect();
            assert!(
                matches!(refused.as_slice(), [dialog_notation::Error::Unsupported(_)]),
                "{definitions}: {refused:?}"
            );
            continue;
        }
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{page}\n{definitions}")).await?;
        notebook.submit(data).await?;
        if definitions.contains(":item/n") {
            // Text stored under the integer claim's attribute, written as
            // a peer's data arrives: by a claim of another type over it.
            notebook
                .submit(r#"(claim (:item/as-text text) :app.item/v) (assert (item:1 :item/as-text "seven"))"#)
                .await?;
        }
        let checked = check(
            &mut Analyzer::new()?.with_policies(dialog_html::policies()),
            &format!("{page}\n{definitions}\n(select (?i :item/page {{:html ?p}}))"),
        );
        let subscription = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("{:?}", checked.diagnostics()))?;
        let mut leveled = Live::new(notebook.branch.clone()).watch(&subscription)?;
        let frame = leveled.poll(&notebook.operator).await;
        let said = format!("{frame:?}");
        assert!(frame.is_ok(), "{definitions}: {said}");
        assert!(
            said.contains("item:2"),
            "{definitions}: the good row stands: {said}"
        );
        assert!(
            !said.contains("item:1"),
            "{definitions}: the bad row is left out: {said}"
        );
    }
    Ok(())
}

/// A select of a concept kept standing follows writes through it: two
/// claims of a `cardinality: :one` field answer the newest, and a
/// retract of the entity alone, which retracts every claim, leaves it
/// answering nothing of that entity, as a select asked once does.
#[dialog_common::test]
async fn it_keeps_a_select_standing_through_a_retract_of_every_claim() -> Result<()> {
    const NAMED: &str = "(concept (p ?t n: ?n) (xyz.p/n of: ?t is: ?n as: :text cardinality: :one))
         (claim (:p/n text) :xyz.p/n)
         (concept (?t :p/name ?n) (?t :p/n ?n))";
    let select = "(select (?t :p/name ?n))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(NAMED).await?;
    let live = Live::new(notebook.branch.clone());
    let mut standing = live.standing(notebook.select(select)?)?;
    let env = notebook.operator.clone();
    notebook.submit(r#"(assert (xyz.p x:1 n: "a"))"#).await?;
    notebook.submit(r#"(assert (xyz.p x:1 n: "b"))"#).await?;
    notebook.submit(r#"(assert (xyz.p x:2 n: "kept"))"#).await?;
    let answers = standing.poll(&env).await?.unwrap_or_default();
    let mut selected = notebook.submit(select).await?.0;
    selected.sort();
    assert_eq!(sorted(answers), selected);
    assert_eq!(selected.len(), 2, "{selected:?}");
    notebook.submit("(retract (p x:1))").await?;
    let answers = standing
        .poll(&env)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the retract moved the select"))?;
    let mut selected = notebook.submit(select).await?.0;
    selected.sort();
    assert_eq!(sorted(answers), selected);
    assert_eq!(selected.len(), 1, "{selected:?}");
    assert!(selected[0].contains("kept"), "{selected:?}");
    Ok(())
}

/// A select of a concept kept standing: whichever read of the poll
/// after a change fails, a poll after it gives the answers the branch
/// gives.
#[dialog_common::test]
async fn it_loses_nothing_of_a_selection_when_a_poll_fails() -> Result<()> {
    let mut failures = 0;
    for passing in 0..PLACES {
        let mut notebook = tasks().await?;
        let env = Flaky::new(notebook.operator.clone());
        let live = Live::new(notebook.branch.clone());
        let select = notebook.select(PAIRED)?;
        let mut standing = live.standing(&select)?;
        let mut answers = standing.poll(&env).await?;
        notebook.submit(CHANGE).await?;
        env.arm(passing);
        let polled = standing.poll(&env).await;
        if !env.disarm() {
            break;
        }
        match polled {
            Ok(Some(now)) => answers = Some(now),
            Ok(None) => {}
            Err(_) => failures += 1,
        }
        for _ in 0..2 {
            if let Some(now) = standing.poll(&env).await? {
                answers = Some(now);
            }
        }
        let given = sorted(answers.unwrap_or_default());
        assert!(
            given.iter().any(|answer| answer.contains("dairy")),
            "{given:?}"
        );
        assert_eq!(
            given,
            sorted(live.select(&select, &env).await?),
            "after a read failed with {passing} let through"
        );
    }
    assert!(failures > 0, "no poll was made to fail");
    Ok(())
}

/// The rules a select kept standing lays on the branch's session overlay
/// are taken off when the last that holds them is dropped: two standings
/// of one select share their rule, and the one left is kept current
/// after the other is dropped. A rule on the overlay the driver did not
/// lay stays. A watched view lays nothing: its levels are the engine's
/// subscriptions of its chains, polled or dropped. A select of a concept
/// alone lays nothing either: the concept's rule is stored on the branch.
#[dialog_common::test]
async fn it_takes_off_the_overlay_what_it_laid_when_the_last_holder_goes() -> Result<()> {
    let mut notebook = tasks().await?;
    let overlay = notebook.branch.overlay().clone();
    let before = overlay.len();
    let live = Live::new(notebook.branch.clone());

    let subscription = row()?;
    let mut watched = live.watch(&subscription)?;
    let mut mount = Mount::new(watched.chains().to_vec())?;
    let mut page = page(&subscription)?;
    page.apply(&mount.apply(watched.poll(&notebook.operator).await?)?)?;
    assert_eq!(
        overlay.len(),
        before,
        "a polled watch of a view lays nothing"
    );
    let concept = live.standing(notebook.select(PAIRED)?)?;
    assert_eq!(
        overlay.len(),
        before,
        "a standing select of a concept lays nothing"
    );
    drop(concept);

    let pairs = notebook.select(PAIRS)?;
    assert!(pairs.rule.is_some(), "a select of two reads has a rule");
    let first = live.standing(&pairs)?;
    let laid = overlay.len();
    assert!(laid > before, "a standing select lays its rule");
    let mut second = live.standing(&pairs)?;
    assert_eq!(
        overlay.len(),
        laid + 1,
        "the rule two standings share is laid once, and held by both"
    );
    drop(first);
    assert_eq!(overlay.len(), laid, "the rule the second holds stays");
    notebook.submit(CHANGE).await?;
    let answers = second
        .poll(&notebook.operator)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the change moved the pairs"))?;
    assert_eq!(
        sorted(answers),
        sorted(live.select(&pairs, &notebook.operator).await?)
    );
    page.apply(&mount.apply(watched.poll(&notebook.operator).await?)?)?;
    assert_eq!(
        page.host().html(),
        drawn(&live, &subscription, &notebook.operator).await?
    );
    drop(second);
    drop(watched);
    assert_eq!(
        overlay.len(),
        before,
        "the last standing dropped takes its rule off"
    );

    // A rule of the select laid by someone else before it stands.
    let theirs = pairs
        .rule
        .clone()
        .ok_or_else(|| anyhow::anyhow!("a select with a rule"))?;
    overlay.assert(theirs)?;
    let with_theirs = overlay.len();
    let standing = live.standing(&pairs)?;
    drop(standing);
    assert_eq!(
        overlay.len(),
        with_theirs,
        "a rule the driver did not lay stays"
    );
    Ok(())
}

/// Answers as text, sorted.
fn sorted(answers: Vec<dialog_notation::Syntax>) -> Vec<String> {
    let mut said: Vec<String> = answers.iter().map(ToString::to_string).collect();
    said.sort();
    said
}

/// Two `Live`s made apart on one branch, each keeping one select
/// standing, share the rule it lays: the first dropped, the second is
/// still kept current; the second dropped, the overlay is as it was
/// before either.
#[dialog_common::test]
async fn it_keeps_a_rule_two_lives_hold_until_both_let_go() -> Result<()> {
    let mut notebook = tasks().await?;
    let overlay = notebook.branch.overlay().clone();
    let before = overlay.len();
    let pairs = notebook.select(PAIRS)?;
    let first = Live::new(notebook.branch.clone());
    let second = Live::new(notebook.branch.clone());
    let mut one = first.standing(&pairs)?;
    one.poll(&notebook.operator).await?;
    let evaluated = one.recomputes();
    let mut other = second.standing(&pairs)?;
    other.poll(&notebook.operator).await?;
    // The second only writes that it holds the rule, beside it: a
    // subscription already standing evaluates nothing again for it.
    assert!(one.poll(&notebook.operator).await?.is_none());
    assert_eq!(one.recomputes(), evaluated, "a hold costs a poll nothing");
    drop(one);
    drop(first);
    notebook.submit(CHANGE).await?;
    let answers = other
        .poll(&notebook.operator)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the change moved the pairs"))?;
    assert_eq!(
        sorted(answers),
        sorted(second.select(&pairs, &notebook.operator).await?),
        "the second still has the rule the first laid"
    );
    drop(other);
    assert_eq!(overlay.len(), before, "both gone, nothing is left laid");
    Ok(())
}

/// Laying a rule is all or nothing: a write that fails part way, after
/// the rule and before its marks or its holder, leaves nothing laid on
/// the overlay, and laying again afterwards works. One rule takes four
/// writes: the rule, that it is laid, what it derives and its holder.
#[dialog_common::test]
async fn it_leaves_nothing_laid_when_laying_fails_part_way() -> Result<()> {
    let mut notebook = tasks().await?;
    let overlay = notebook.branch.overlay().clone();
    let before = overlay.len();
    let live = Live::new(notebook.branch.clone());
    let pairs = notebook.select(PAIRS)?;
    let mut failed_at = 0;
    for writes in 0.. {
        dialog_notation::fail_laying_after(Some(writes));
        let laid = live.standing(&pairs);
        dialog_notation::fail_laying_after(None);
        match laid {
            Ok(kept) => {
                drop(kept);
                break;
            }
            Err(dialog_notation::live::LiveError::Rule(_)) => failed_at = writes,
            Err(other) => return Err(other.into()),
        }
        assert_eq!(
            overlay.len(),
            before,
            "after {writes} writes, nothing is left laid"
        );
    }
    assert_eq!(failed_at, 3, "the fourth write is the last of the rule's");
    let kept = live.standing(&pairs)?;
    assert!(overlay.len() > before);
    drop(kept);
    assert_eq!(overlay.len(), before);
    Ok(())
}

/// What the notation lays it takes off with its last holder, even where
/// an embedder asserted the same rule after it was laid: the rule is one
/// fact on the overlay, and it is the notation's. An embedder that
/// asserts a rule before the notation lays it keeps it, as the notation
/// only holds a rule it finds there. This pins what `Live` documents.
#[dialog_common::test]
async fn it_takes_off_a_rule_an_embedder_asserted_after_it_was_laid() -> Result<()> {
    let mut notebook = tasks().await?;
    let overlay = notebook.branch.overlay().clone();
    let before = overlay.len();
    let live = Live::new(notebook.branch.clone());
    let pairs = notebook.select(PAIRS)?;
    let rule = pairs
        .rule
        .clone()
        .ok_or_else(|| anyhow::anyhow!("a select with a rule"))?;
    // Asserted after: taken off with the last holder.
    let kept = live.standing(&pairs)?;
    overlay.assert(rule.clone())?;
    drop(kept);
    assert_eq!(overlay.len(), before, "the rule went with the last holder");
    // Asserted before: held, never laid, so kept.
    overlay.assert(rule.clone())?;
    let asserted = overlay.len();
    let kept = live.standing(&pairs)?;
    drop(kept);
    assert_eq!(
        overlay.len(),
        asserted,
        "the embedder's rule is still there"
    );
    Ok(())
}

/// Two selects kept on one branch whose report relations are named
/// alike, after two sites, are refused where the second is laid: the two
/// would answer as one. Names are shortened until two sites meet.
#[dialog_common::test]
async fn it_refuses_a_report_two_sites_would_derive_alike() -> Result<()> {
    let mut notebook = tasks().await?;
    dialog_notation::name_sites_with(0);
    let pairs = notebook.select(PAIRS);
    let other = notebook.select("(select (?t :task/title ?title) (?t :task/tag* \"errand\"))");
    dialog_notation::name_sites_with(12);
    let (pairs, other) = (pairs?, other?);
    let live = Live::new(notebook.branch.clone());
    let kept = live.standing(&pairs)?;
    let refused = live.standing(&other);
    assert!(
        matches!(
            refused,
            Err(dialog_notation::live::LiveError::Notation(
                dialog_notation::Error::Clash(..)
            ))
        ),
        "{:?}",
        refused.err()
    );
    // What it says names no relation the notation made.
    let said = refused
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
    assert!(session::leaks(&said).is_empty(), "{said}");
    drop(kept);
    Ok(())
}

/// A poll of a standing select that fails where its answers are put
/// together, after its rows moved, gives nothing; the next poll gives
/// the answers as the branch stands, though no row moved since.
#[dialog_common::test]
async fn it_answers_after_a_poll_failed_putting_the_answers_together() -> Result<()> {
    let mut notebook = tasks().await?;
    let live = Live::new(notebook.branch.clone());
    let select = notebook.select(PAIRED)?;
    let mut standing = live.standing(&select)?;
    standing.poll(&notebook.operator).await?;
    notebook.submit(CHANGE).await?;
    standing.fail_next_answer();
    let failed = standing.poll(&notebook.operator).await;
    assert!(
        matches!(
            failed,
            Err(dialog_notation::live::LiveError::Notation(
                dialog_notation::Error::Refused(_)
            ))
        ),
        "{:?}",
        failed.err()
    );
    let now = standing
        .poll(&notebook.operator)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the move was lost"))?;
    assert_eq!(
        sorted(now),
        sorted(live.select(&select, &notebook.operator).await?)
    );
    Ok(())
}

/// What Dialog-DB says when it fails to evaluate is its own text, which
/// may name a derived attribute by its hash; a standing select says it
/// in the author's terms, from the names of what it holds.
#[dialog_common::test]
async fn it_tells_an_evaluation_error_in_the_authors_terms() -> Result<()> {
    let notebook = Notebook::open().await?;
    let checked = dialog_notation::check(
        &mut dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies()),
        "(concept (list ?l name: ?n)
           (xyz.list/name of: ?l is: ?n as: :text cardinality: :one))
         (rule (list/label ?l ?n) (list ?l name: ?n))
         (select (list/label ?l ?n) (list ?l name: ?n))",
    );
    let select = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("a select: {:?}", checked.diagnostics()))?;
    let hash = format!("{:?}", checked.steps())
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '.'))
        .find(|part| part.starts_with("dialog.n.c."))
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("no derived relation"))?;
    let live = Live::new(notebook.branch.clone());
    let standing = live.standing(select)?;
    let error = dialog_notation::live::LiveError::Evaluation(
        dialog_query::EvaluationError::UnboundVariable {
            variable_name: format!("{hash}/is"),
        },
    );
    // Display is Dialog-DB's text, the hash in it.
    assert!(error.to_string().contains(&hash), "{error}");
    let told = standing.told(&error);
    assert!(told.contains("list/label"), "{told}");
    assert!(!told.contains("dialog.n.c."), "{told}");
    Ok(())
}
