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
"#;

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
    (view (?t :task/row {:html ?row})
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
             (view (?i :item/page {:html ?p})
               (?i :item/v ?v) ({:of ?v :with 1} math/sum ?w) (?p = [:b ?w]))",
            r#"(assert (item:1 :item/v "seven")) (assert (item:2 :item/v 7))"#,
        ),
        (
            "(claim (:item/n integer) :app.item/v)
             (view (?i :item/page {:html ?p})
               (?i :item/n ?v) ({:of ?v :with 1} math/sum ?w) (?p = [:b ?w]))",
            r#"(claim (:item/raw text) :app.item/raw)
               (assert (item:2 :item/n 7))"#,
        ),
    ] {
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
    let checked = check(
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{NAMED}\n{select}"),
    );
    let query = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("a select: {:?}", checked.diagnostics()))?;
    let mut standing = notebook.branch.subscribe(query.select.clone());
    if let Some(rule) = &query.rule {
        standing = standing.with(rule);
    }
    let env = notebook.operator.clone();
    let answers = |standing: &dialog_repository::Subscription<_>| -> Result<Vec<String>> {
        let mut said = standing
            .results()
            .iter()
            .map(|row| Ok(query.row(row)?.to_string()))
            .collect::<Result<Vec<String>>>()?;
        said.sort();
        Ok(said)
    };
    notebook.submit(r#"(assert (xyz.p x:1 n: "a"))"#).await?;
    notebook.submit(r#"(assert (xyz.p x:1 n: "b"))"#).await?;
    notebook.submit(r#"(assert (xyz.p x:2 n: "kept"))"#).await?;
    standing.poll(&env).await?;
    let mut selected = notebook.submit(select).await?.0;
    selected.sort();
    assert_eq!(answers(&standing)?, selected);
    assert_eq!(selected.len(), 2, "{selected:?}");
    notebook.submit("(retract (p x:1))").await?;
    standing.poll(&env).await?;
    let mut selected = notebook.submit(select).await?.0;
    selected.sort();
    assert_eq!(answers(&standing)?, selected);
    assert_eq!(selected.len(), 1, "{selected:?}");
    assert!(selected[0].contains("kept"), "{selected:?}");
    Ok(())
}
