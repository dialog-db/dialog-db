//! Layers through the notation, end to end: a document declares its
//! layers, writes into them with the primitive `(layer claim/one {…})`,
//! reads them back by name with `select`, has rules read and write them,
//! keeps a selection and a view of them live, and sends a command from a
//! view's button that writes into one. Every write goes through a stack,
//! and every read through the same stack, as [`answer`] and
//! [`Live::over`] take one. Each case runs on the volatile provider and,
//! natively, on the filesystem one.
//!
//! The layers are named: `session:a` and `session:b`, two session
//! layers a write creates, and `memory:kept`, a durable one the document
//! declares.

use anyhow::{Context, Result};
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Binding, Fired, HtmlMount, HtmlNode, StringHost};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Query, Step, answer, check, stage};
use dialog_query::concept::query::ConceptQuery;
use dialog_repository::{Branch, CommitError, Revision, Stack};

/// The claims every case reads, and the document's durable layer,
/// declared in the primary, where the stack opened after builds it. The
/// two session layers need no declaration: a write into one creates it.
const LAYERS: &str = r#"
(claim (:note/text text) {:the :xyz.note/text :cardinality :one})
(claim (:note/shown* text) {:the :xyz.note/shown :cardinality :many})
(claim (:note/copy text) {:the :xyz.note/copy :cardinality :one})
(claim (:note/picked* text) {:the :xyz.note/picked :cardinality :many})
(claim (:note/layer entity) {:the :xyz.note/layer :cardinality :one})
(induce {:assert #{(:memory claim/one {:the :dialog.layer/type :of memory:kept :is branch:})}})"#;

/// The branch, the stack over it, and the analyzer the documents are
/// checked with.
struct Layered<'a, E> {
    branch: &'a Branch,
    stack: Stack,
    operator: &'a E,
    analyzer: Analyzer,
}

impl<'a, E: Writer> Layered<'a, E> {
    /// [`LAYERS`] and `more` applied to `branch`, and a stack opened over
    /// it after.
    async fn open(branch: &'a Branch, operator: &'a E, more: &str) -> Result<Self> {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = checked(&mut analyzer, &format!("{LAYERS}\n{more}"))?;
        dialog_notation::apply(branch, &checked, operator).await?;
        let stack = branch.stack().perform(operator).await?;
        Ok(Layered {
            branch,
            stack,
            operator,
            analyzer,
        })
    }

    /// `text` staged through the stack and committed, or why the commit
    /// was refused.
    async fn try_write(&mut self, text: &str) -> Result<Result<(), CommitError>> {
        let checked = checked(&mut self.analyzer, text)?;
        let (transaction, _) = stage(self.stack.transaction(), &checked, self.operator).await?;
        let committed = transaction.commit().publish().perform(self.operator).await;
        self.branch.refresh(self.operator).await?;
        Ok(committed.map(|_| ()))
    }

    /// `text` staged through the stack and committed.
    async fn write(&mut self, text: &str) -> Result<()> {
        self.try_write(text)
            .await?
            .with_context(|| format!("writing {text}"))
    }

    /// Every row the selects of `text` answer through `stack`, sorted.
    async fn rows_through(&mut self, stack: &Stack, text: &str) -> Result<Vec<String>> {
        let checked = checked(&mut self.analyzer, text)?;
        rows(answer(stack, &checked, self.operator).await)
    }

    /// Every row the selects of `text` answer through the stack, sorted.
    async fn rows(&mut self, text: &str) -> Result<Vec<String>> {
        let stack = self.stack.clone();
        self.rows_through(&stack, text).await
    }

    /// Every row the selects of `text` answer on the bare branch, sorted.
    async fn rows_of_branch(&mut self, text: &str) -> Result<Vec<String>> {
        let checked = checked(&mut self.analyzer, text)?;
        rows(answer(self.branch, &checked, self.operator).await)
    }

    /// The one select `text` holds, kept standing on the stack.
    fn kept(&mut self, text: &str) -> Result<Kept> {
        let checked = checked(&mut self.analyzer, text)?;
        let query = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Query(query) => Some((**query).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("{text} holds no select"))?;
        let mut watched = self.stack.subscription(query.select.clone());
        if let Some(rule) = &query.rule {
            watched = watched.with(rule);
        }
        Ok(Kept {
            query,
            watched,
            polled: false,
        })
    }

    /// The one view `text` selects, as the subscription of its shape.
    fn subscription(&mut self, text: &str) -> Result<Subscription> {
        let checked = checked(&mut self.analyzer, text)?;
        checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("{text} holds no select of a view"))
    }

    /// Selections and views kept on the stack.
    fn live(&self) -> Live {
        Live::over(self.stack.clone())
    }
}

/// `text` checked, nothing of it refused.
fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text} was refused: {}", refused.message);
    }
    Ok(checked)
}

/// Every row `answers` holds, as text, sorted; the first form that
/// failed, as the error.
fn rows(answers: dialog_notation::Answers) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    for form in answers.forms {
        let answered = form.answered?;
        rows.extend(answered.iter().map(ToString::to_string));
    }
    rows.sort();
    Ok(rows)
}

/// A select kept standing on the stack: the query it compiles to, the
/// stack's subscription of it, and whether it was polled yet.
struct Kept {
    query: Query,
    watched: dialog_repository::Subscription<ConceptQuery>,
    polled: bool,
}

impl Kept {
    /// The answers after a poll, as text, sorted: all of them on the
    /// first poll, and after it `None` where no answer came or went.
    async fn poll<E: Writer>(&mut self, operator: &E) -> Result<Option<Vec<String>>> {
        let moved = self.watched.poll(operator).await?;
        let first = !std::mem::replace(&mut self.polled, true);
        match moved {
            Some(delta) if first || !delta.is_empty() => {}
            _ => return Ok(None),
        }
        let mut said = self
            .watched
            .results()
            .iter()
            .map(|row| Ok(self.query.row(row)?.to_string()))
            .collect::<Result<Vec<String>>>()?;
        said.sort();
        Ok(Some(said))
    }
}

/// A select of `xyz.note/text` in `layer`.
fn texts_in(layer: &str) -> String {
    format!("(select ({layer} claim/one {{:the :xyz.note/text :of ?n :is ?t}}))")
}

/// A write of `xyz.note/text` of `of` into `layer`.
fn text_into(layer: &str, of: &str, text: &str) -> String {
    format!(
        r#"(induce {{:assert #{{({layer} claim/one {{:the :xyz.note/text :of {of} :is "{text}"}})}}}})"#
    )
}

/// A retraction of `xyz.note/text` of `of` from `layer`.
fn text_out_of(layer: &str, of: &str, text: &str) -> String {
    format!(
        r#"(induce {{:retract #{{({layer} claim/one {{:the :xyz.note/text :of {of} :is "{text}"}})}}}})"#
    )
}

/// The row a select of `xyz.note/text` answers.
fn text_row(of: &str, text: &str) -> String {
    format!(r#"(xyz.note {of} text: "{text}")"#)
}

/// Run `case` on a fresh volatile branch.
macro_rules! volatile {
    ($case:ident) => {{
        let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
        let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        $case(&branch, &operator).await
    }};
}

/// Run `case` on a fresh branch of a peer kept on the filesystem.
#[cfg(not(target_arch = "wasm32"))]
macro_rules! filesystem {
    ($case:ident) => {{
        let root = tempfile::tempdir()?;
        let (operator, branch) = super::filesystem::branch(root.path()).await?;
        $case(&branch, &operator).await
    }};
}

/// A test of `case` on each provider: `$volatile` on the volatile one,
/// and `$filesystem`, native only, on the filesystem one. In the browser
/// a peer is kept in IndexedDB and OPFS, and the web run of `$volatile`
/// covers the same case there.
macro_rules! on_both {
    ($case:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            volatile!($case)
        }

        /// On the filesystem provider. Native only: the filesystem
        /// provider is the native one, and the web run of the volatile
        /// test covers the same case in the browser.
        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            filesystem!($case)
        }
    };
}

/// A fact written into a session layer by name is read back by a select
/// naming that layer, and not by one naming the other session layer or
/// the primary. A select naming no layer, `_`, reads every layer the
/// stack holds: it finds the fact too.
async fn reads_a_named_layer_back_by_name<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut layered = Layered::open(branch, operator, "").await?;
    layered
        .write(&text_into("session:a", "n:1", "in a"))
        .await?;
    assert_eq!(
        layered.rows(&texts_in("session:a")).await?,
        [text_row("n:1", "in a")],
        "the layer it was written into holds it"
    );
    assert!(
        layered.rows(&texts_in("session:b")).await?.is_empty(),
        "the other session layer does not"
    );
    assert!(
        layered.rows(&texts_in(":memory")).await?.is_empty(),
        "the primary does not"
    );
    assert_eq!(
        layered.rows(&texts_in("_")).await?,
        [text_row("n:1", "in a")],
        "a read naming no layer reads every layer the stack holds"
    );
    Ok(())
}

on_both!(
    reads_a_named_layer_back_by_name,
    it_reads_a_named_layer_back_by_name_on_a_volatile_stack,
    it_reads_a_named_layer_back_by_name_on_a_filesystem_stack
);

/// The same cell written in the primary and in a session layer, with
/// different values: a read naming either layer reads its own value.
async fn reads_each_layer_its_own_value<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut layered = Layered::open(branch, operator, "").await?;
    layered
        .write(&text_into(":memory", "n:1", "durable"))
        .await?;
    layered
        .write(&text_into("session:a", "n:1", "for now"))
        .await?;
    assert_eq!(
        layered.rows(&texts_in(":memory")).await?,
        [text_row("n:1", "durable")]
    );
    assert_eq!(
        layered.rows(&texts_in("session:a")).await?,
        [text_row("n:1", "for now")]
    );
    assert!(layered.rows(&texts_in("session:b")).await?.is_empty());
    Ok(())
}

on_both!(
    reads_each_layer_its_own_value,
    it_reads_each_layer_its_own_value_on_a_volatile_stack,
    it_reads_each_layer_its_own_value_on_a_filesystem_stack
);

/// A `deduce` whose premise reads a named layer derives from that layer
/// alone, and an `induce` whose conclusion names a layer writes there and
/// nowhere else.
async fn runs_rules_that_name_layers<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut layered = Layered::open(
        branch,
        operator,
        r#"(deduce {:when   #{(session:a claim/one {:the :xyz.note/text :of ?n :is (text ?t)})}
                   :assert #{(_ claim/many {:the :xyz.note/shown :of ?n :is ?t})}})
           (induce {:when   #{(session:a claim/one {:the :xyz.note/text :of ?n :is (text ?t)})}
                    :assert #{(session:b claim/one {:the :xyz.note/copy :of ?n :is ?t})}})"#,
    )
    .await?;
    layered.write(&text_into("session:a", "n:1", "one")).await?;
    layered.write(&text_into("session:b", "n:2", "two")).await?;
    layered.write(&text_into(":memory", "n:3", "three")).await?;
    assert_eq!(
        layered
            .rows("(select (_ claim/many {:the :xyz.note/shown :of ?n :is ?t}))")
            .await?,
        [r#"(xyz.note n:1 shown: "one")"#],
        "the deduction reads session:a alone"
    );
    let copies =
        |layer: &str| format!("(select ({layer} claim/one {{:the :xyz.note/copy :of ?n :is ?t}}))");
    assert_eq!(
        layered.rows(&copies("session:b")).await?,
        [r#"(xyz.note n:1 copy: "one")"#],
        "the induction wrote into session:b"
    );
    assert!(layered.rows(&copies("session:a")).await?.is_empty());
    assert!(layered.rows(&copies(":memory")).await?.is_empty());
    Ok(())
}

on_both!(
    runs_rules_that_name_layers,
    it_runs_rules_that_name_layers_on_a_volatile_stack,
    it_runs_rules_that_name_layers_on_a_filesystem_stack
);

/// The rule whose premise reads the layer a row of the primary names:
/// `cfg:1`'s `xyz.note/layer` binds `?l`, the layer the text is read in.
const PICKED: &str = r#"
(deduce {:when   #{(:memory claim/one {:the :xyz.note/layer :of cfg:1 :is ?l})
                   (?l claim/one {:the :xyz.note/text :of ?n :is (text ?t)})}
         :assert #{(_ claim/many {:the :xyz.note/picked :of ?n :is ?t})}})"#;

/// A select of what [`PICKED`] derives.
const PICKS: &str = "(select (_ claim/many {:the :xyz.note/picked :of ?n :is ?t}))";

/// A concept of what [`PICKED`] derives.
const PICKED_CONCEPT: &str = "(concept (?n :note/picks* ?t) (?n :note/picked* ?t))";

/// A select of [`PICKED_CONCEPT`]: what is kept standing.
const PICKED_SELECT: &str = "(select (?n :note/picks* ?t))";

/// `cfg:1` pointed at `layer`.
fn pick(layer: &str) -> String {
    format!(
        "(induce {{:assert #{{(:memory claim/one {{:the :xyz.note/layer :of cfg:1 :is {layer}}})}}}})"
    )
}

/// A `deduce` whose premise layer is a variable bound from a row of the
/// primary reads the layer the row names, and, the row pointed at the
/// other layer, that one.
async fn reads_the_layer_a_row_names<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut layered = Layered::open(branch, operator, PICKED).await?;
    layered
        .write(&text_into("session:a", "n:1", "in a"))
        .await?;
    layered
        .write(&text_into("session:b", "n:2", "in b"))
        .await?;
    layered.write(&pick("session:a")).await?;
    assert_eq!(
        layered.rows(PICKS).await?,
        [r#"(xyz.note n:1 picked: "in a")"#]
    );
    layered.write(&pick("session:b")).await?;
    assert_eq!(
        layered.rows(PICKS).await?,
        [r#"(xyz.note n:2 picked: "in b")"#]
    );
    Ok(())
}

on_both!(
    reads_the_layer_a_row_names,
    it_reads_the_layer_a_row_names_on_a_volatile_stack,
    it_reads_the_layer_a_row_names_on_a_filesystem_stack
);

/// The application selects the edit destination with a fact. Changing a
/// todo in draft keeps its original title readable from Base, and a
/// standing selection of the composed title follows the layers shown
/// (`tests/layered_todo.rs` drives the whole of milestone 1's table
/// through the notebook's rendered page).
async fn edits_a_todo_in_the_selected_durable_layer<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let notebook = checked(&mut analyzer, include_str!("../fixtures/layered-todo.clj"))?;
    dialog_notation::apply(branch, &notebook, operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let mut app = Layered {
        branch,
        stack,
        operator,
        analyzer,
    };
    let titles = "(select (?todo :todo/visible-title {:title ?title}))";
    let query = checked(&mut app.analyzer, titles)?
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .context("the titles are a query")?;
    let mut watched = app.stack.subscription(query.select.clone());
    if let Some(rule) = &query.rule {
        watched = watched.with(rule);
    }
    let shown = |watched: &dialog_repository::Subscription<_>| -> Result<Vec<String>> {
        watched
            .results()
            .iter()
            .map(|row| Ok(query.row(row)?.to_string()))
            .collect()
    };
    app.write(r#"(:todo/rename! {:item todo:milk :title "Milk"})"#)
        .await?;
    watched.poll(operator).await?;
    let first = shown(&watched)?;
    assert_eq!(first.len(), 1, "{first:?}");
    assert!(first[0].contains(r#""Milk""#), "{first:?}");
    app.write(r#"(:todo/create-layer! {:name "draft"})"#)
        .await?;
    assert_eq!(
        app.rows("(select (?layer :layer/label ?label))")
            .await?
            .len(),
        2
    );
    app.write("(:todo/select-layer! {:layer memory:draft})")
        .await?;
    app.write(r#"(:todo/rename! {:item todo:milk :title "Oat milk"})"#)
        .await?;
    watched.poll(operator).await?;
    let renamed = shown(&watched)?;
    assert!(renamed[0].contains("Oat milk"), "{renamed:?}");
    for (layer, title) in [("memory:draft", "Oat milk"), (":memory", "Milk")] {
        let query =
            format!("(select ({layer} claim/one {{:the :app.todo/title :of ?todo :is ?title}}))");
        let rows = app.rows(&query).await?;
        assert_eq!(rows, [format!(r#"(app.todo todo:milk title: "{title}")"#)]);
    }
    app.write("(:todo/select-layer! {:layer :memory})").await?;
    app.write(r#"(:todo/rename! {:item todo:milk :title "Coffee"})"#)
        .await?;
    for (hidden, title) in [(false, "Oat milk"), (true, "Coffee"), (false, "Oat milk")] {
        app.write(&format!(
            "(:todo/hide-layer! {{:layer memory:draft :hidden {hidden}}})"
        ))
        .await?;
        let read = app.rows(titles).await?;
        assert_eq!(read.len(), 1, "{read:?}");
        assert!(read[0].contains(title), "{read:?}");
        // The standing selection follows the layers shown: what it holds
        // after the poll is what a fresh select reads.
        watched.poll(operator).await?;
        let standing = shown(&watched)?;
        assert_eq!(standing, read, "hidden {hidden}");
    }
    Ok(())
}

on_both!(
    edits_a_todo_in_the_selected_durable_layer,
    it_edits_a_todo_in_the_selected_durable_layer_on_a_volatile_stack,
    it_edits_a_todo_in_the_selected_durable_layer_on_a_filesystem_stack
);

/// A concept of the notes in `session:a`.
const IN_A: &str = "(concept (?n :note/in-a ?t) (?n :note/text ?t :in session:a))";

/// A select of [`IN_A`].
const IN_A_SELECT: &str = "(select (?n :note/in-a ?t))";

/// The answer [`IN_A`] gives of a note.
fn in_a_row(of: &str, text: &str) -> String {
    format!(r#"(concept.note {of} in-a: "{text}")"#)
}

/// A select of a concept of a session layer kept standing on the stack:
/// a write into that layer after it stood is delivered, its retraction
/// is delivered, and a write into the other session layer moves nothing.
async fn keeps_a_selection_of_a_layer_live<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut layered = Layered::open(branch, operator, IN_A).await?;
    let mut standing = layered.kept(IN_A_SELECT)?;
    assert_eq!(
        standing.poll(operator).await?,
        Some(Vec::new()),
        "nothing yet"
    );
    layered.write(&text_into("session:a", "n:1", "hi")).await?;
    assert_eq!(
        standing.poll(operator).await?,
        Some(vec![in_a_row("n:1", "hi")]),
        "the write into session:a is delivered"
    );
    layered
        .write(&text_into("session:b", "n:2", "elsewhere"))
        .await?;
    assert_eq!(
        standing.poll(operator).await?,
        None,
        "a write into session:b moves nothing"
    );
    layered
        .write(&text_out_of("session:a", "n:1", "hi"))
        .await?;
    assert_eq!(
        standing.poll(operator).await?,
        Some(Vec::new()),
        "the retraction is delivered"
    );
    Ok(())
}

on_both!(
    keeps_a_selection_of_a_layer_live,
    it_keeps_a_selection_of_a_layer_live_on_a_volatile_stack,
    it_keeps_a_selection_of_a_layer_live_on_a_filesystem_stack
);

/// A view of the notes in `session:a`, a read that names the layer.
///
/// CHANGED: the view read a legacy concept whose line named the layer;
/// a view reads the agreed spelling, so the read names it,
/// `:in session:a`.
const NOTE_VIEW: &str = r#"
(claim (:memo/text text) :xyz.memo/text)
(claim (:memo/line {:html any}) :xyz.memo/line)
(view (?n :memo/line {:html ?line})
  (?n :memo/text ?t :in session:a)
  (?line = [:p ?t]))
(select (?n :memo/line {:html ?line}))"#;

/// A write of `xyz.memo/text` of `of` into `layer`.
fn memo_into(layer: &str, of: &str, text: &str) -> String {
    format!(
        r#"(assert (xyz.memo/text of: {of} is: "{text}" as: :text cardinality: :one in: {layer}))"#
    )
}

/// A retraction of `xyz.memo/text` of `of` from `layer`.
fn memo_out_of(layer: &str, of: &str, text: &str) -> String {
    format!(
        r#"(retract (xyz.memo/text of: {of} is: "{text}" as: :text cardinality: :one in: {layer}))"#
    )
}

/// A view of a session layer watched on the stack: the write into the
/// layer is drawn, the retraction is drawn away, and a write into the
/// other session layer draws nothing.
async fn watches_a_view_of_a_layer<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut layered = Layered::open(branch, operator, "").await?;
    let subscription = layered.subscription(NOTE_VIEW)?;
    let mut watched = layered.live().watch(&subscription)?;
    let mut mount = Mount::new(watched.chains().to_vec())?;
    let mut page = HtmlMount::new(
        StringHost::default(),
        Places::shaped(&subscription.shaped, &dialog_html::policies())?,
    )?;
    page.apply(&mount.apply(watched.poll(operator).await?)?)?;
    assert_eq!(page.host().html(), "", "nothing yet");
    layered.write(&memo_into("session:a", "n:1", "hi")).await?;
    page.apply(&mount.apply(watched.poll(operator).await?)?)?;
    assert_eq!(
        page.host().html(),
        "<p>hi</p>",
        "the write into session:a is drawn"
    );
    layered
        .write(&memo_into("session:b", "n:2", "elsewhere"))
        .await?;
    let edits = mount.apply(watched.poll(operator).await?)?;
    assert!(
        edits.is_empty(),
        "a write into session:b draws nothing: {edits:?}"
    );
    layered
        .write(&memo_out_of("session:a", "n:1", "hi"))
        .await?;
    page.apply(&mount.apply(watched.poll(operator).await?)?)?;
    assert_eq!(page.host().html(), "", "the retraction is drawn away");
    Ok(())
}

on_both!(
    watches_a_view_of_a_layer,
    it_watches_a_view_of_a_layer_on_a_volatile_stack,
    it_watches_a_view_of_a_layer_on_a_filesystem_stack
);

/// A standing selection of what [`PICKED`] derives follows `cfg:1` from
/// `session:a` to `session:b`.
async fn follows_the_layer_a_row_names_live<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut layered =
        Layered::open(branch, operator, &format!("{PICKED}\n{PICKED_CONCEPT}")).await?;
    layered
        .write(&text_into("session:a", "n:1", "in a"))
        .await?;
    layered
        .write(&text_into("session:b", "n:2", "in b"))
        .await?;
    layered.write(&pick("session:a")).await?;
    let mut standing = layered.kept(PICKED_SELECT)?;
    assert_eq!(
        standing.poll(operator).await?,
        Some(vec![r#"(concept.note n:1 picks: "in a")"#.to_string()])
    );
    layered.write(&pick("session:b")).await?;
    assert_eq!(
        standing.poll(operator).await?,
        Some(vec![r#"(concept.note n:2 picks: "in b")"#.to_string()]),
        "the row pointed at session:b, the selection reads session:b"
    );
    Ok(())
}

on_both!(
    follows_the_layer_a_row_names_live,
    it_follows_the_layer_a_row_names_live_on_a_volatile_stack,
    it_follows_the_layer_a_row_names_live_on_a_filesystem_stack
);

/// A view of the notes in `session:a`, each with a button that sends
/// `:note/stamp`; and the rule that writes what the command says into
/// `session:a`.
///
/// CHANGED: the view was written as the rule a `view` is, a `deduce`
/// computing the markup as a value, and its rows read back through a
/// standing selection of that rule. A handler binds an event only in a
/// view's markup now (markup a rule computes as a value is drawn by
/// nothing), so it is a `view`, kept on the stack as its shape and drawn
/// on a page that posts the button's command.
const STAMPED: &str = r#"
(command (:note/stamp {:note entity}) {:the :xyz.note/stamp})
(claim (:note/row {:html any}) {:the :xyz.note/row})
(view (?n :note/row {:html ?view})
  (?n :note/text ?t :in session:a)
  (?view = [:li [:button {:onclick (:note/stamp {:note ?n})}] ?t]))
(induce {:when   #{(_ :note/stamp {:note ?n})}
         :assert #{(session:a claim/one {:the :xyz.note/text :of ?n :is "stamped"})}})"#;

/// Each text node `ops` create or set.
fn texts(ops: &[WireOp]) -> Vec<String> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Text(text),
                ..
            }
            | WireOp::Set {
                node: HtmlNode::Text(text),
                ..
            } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

/// A command sent through a view's button writes into a session layer,
/// and the view, kept on the stack, is redrawn with it.
async fn redraws_a_view_after_its_button_writes_a_layer<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut layered = Layered::open(branch, operator, STAMPED).await?;
    layered
        .write(&text_into("session:a", "n:1", "draft"))
        .await?;
    let subscription = layered.subscription("(select (?n :note/row {:html ?h}))")?;
    let mut watched = layered.live().watch(&subscription)?;
    let mut mount = Mount::new(watched.chains().to_vec())?;
    let mut page = HtmlMount::new(
        WireHost::new(),
        Places::shaped(&subscription.shaped, &dialog_html::policies())?,
    )?;
    page.apply(&mount.apply(watched.poll(operator).await?)?)?;
    let ops = page.host_mut().take();
    assert_eq!(texts(&ops), ["draft"], "one row of n:1: {ops:?}");
    let bindings: Vec<Binding> = ops
        .iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element { events, .. },
                ..
            } => Some(events.clone()),
            _ => None,
        })
        .flatten()
        .collect();
    let [handler] = bindings
        .try_into()
        .map_err(|bindings| anyhow::anyhow!("one handler: {bindings:?}"))?;
    let command = page.fired(&Fired {
        binding: handler.binding,
        data: Vec::new(),
    })?;
    layered.write(&command.text()?).await?;
    assert_eq!(
        layered.rows(&texts_in("session:a")).await?,
        [text_row("n:1", "stamped")],
        "the command wrote into session:a"
    );
    page.apply(&mount.apply(watched.poll(operator).await?)?)?;
    let ops = page.host_mut().take();
    assert_eq!(texts(&ops), ["stamped"], "the view is redrawn: {ops:?}");
    Ok(())
}

on_both!(
    redraws_a_view_after_its_button_writes_a_layer,
    it_redraws_a_view_after_its_button_writes_a_layer_on_a_volatile_stack,
    it_redraws_a_view_after_its_button_writes_a_layer_on_a_filesystem_stack
);

/// A write into a session layer commits nothing to the primary: the
/// branch's revision does not move, the bare branch reads nothing, and a
/// second stack over the same primary holds nothing in its own
/// `session:a`. A write into the durable layer moves the revision, and a
/// stack opened after reads it. (An earlier stack sees the update too.)
async fn keeps_a_session_write_out_of_the_primary<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut layered = Layered::open(branch, operator, "").await?;
    let before: Option<Revision> = branch.revision();
    layered
        .write(&text_into("session:a", "n:1", "for now"))
        .await?;
    assert_eq!(branch.revision(), before, "nothing was committed");
    assert!(
        layered.rows_of_branch(&texts_in("_")).await?.is_empty(),
        "the bare branch reads nothing"
    );
    let other = branch.stack().perform(operator).await?;
    assert!(
        layered
            .rows_through(&other, &texts_in("session:a"))
            .await?
            .is_empty(),
        "another stack's session:a holds nothing"
    );
    assert!(
        layered
            .rows_through(&other, &texts_in("_"))
            .await?
            .is_empty(),
        "and another stack reads nothing anywhere"
    );

    layered
        .write(&text_into("memory:kept", "n:2", "kept"))
        .await?;
    assert_ne!(branch.revision(), before, "the durable write committed");
    assert_eq!(
        layered.rows(&texts_in("memory:kept")).await?,
        [text_row("n:2", "kept")],
        "the stack that wrote it reads it"
    );
    let fresh = branch.stack().perform(operator).await?;
    assert_eq!(
        layered
            .rows_through(&fresh, &texts_in("memory:kept"))
            .await?,
        [text_row("n:2", "kept")],
        "a stack opened over the primary after reads it"
    );
    assert!(
        layered.rows(&texts_in(":memory")).await?.is_empty(),
        "the durable layer is not the primary"
    );
    assert!(
        layered.rows_of_branch(&texts_in("_")).await?.is_empty(),
        "and the bare branch, which holds no durable layer, reads nothing"
    );
    assert!(
        layered.rows(&texts_in(":memory")).await?.is_empty(),
        "the durable layer is not the primary"
    );
    Ok(())
}

on_both!(
    keeps_a_session_write_out_of_the_primary,
    it_keeps_a_session_write_out_of_the_primary_on_a_volatile_stack,
    it_keeps_a_session_write_out_of_the_primary_on_a_filesystem_stack
);

/// A write into a durable layer the stack does not hold, one the primary
/// does not declare (`memory:nowhere`), is refused at commit as
/// [`CommitError::UnboundLayer`], naming the layer, and nothing of the
/// document is written: the primary does not move and the layer the same
/// document also wrote holds nothing.
async fn refuses_a_write_into_a_layer_it_does_not_hold<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut layered = Layered::open(branch, operator, "").await?;
    let before = branch.revision();
    let refused = layered
        .try_write(&format!(
            "{}\n{}",
            text_into("session:a", "n:1", "here"),
            text_into("memory:nowhere", "n:1", "there")
        ))
        .await?;
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if layer == "memory:nowhere"),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before, "the primary does not move");
    assert!(
        layered.rows(&texts_in("_")).await?.is_empty(),
        "nothing was written anywhere"
    );
    Ok(())
}

on_both!(
    refuses_a_write_into_a_layer_it_does_not_hold,
    it_refuses_a_write_into_a_layer_it_does_not_hold_on_a_volatile_stack,
    it_refuses_a_write_into_a_layer_it_does_not_hold_on_a_filesystem_stack
);

/// A read of a layer the stack does not hold answers no row and no
/// error: a session layer no write created yet reads as empty, and so
/// does a durable layer the primary does not declare.
async fn reads_nothing_of_a_layer_it_does_not_hold<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut layered = Layered::open(branch, operator, "").await?;
    layered
        .write(&text_into("session:a", "n:1", "here"))
        .await?;
    assert!(layered.rows(&texts_in("session:nowhere")).await?.is_empty());
    assert!(layered.rows(&texts_in("memory:nowhere")).await?.is_empty());
    Ok(())
}

on_both!(
    reads_nothing_of_a_layer_it_does_not_hold,
    it_reads_nothing_of_a_layer_it_does_not_hold_on_a_volatile_stack,
    it_reads_nothing_of_a_layer_it_does_not_hold_on_a_filesystem_stack
);

/// A durable write through one stack, read through another stack over
/// the same primary, opened before the write.
async fn durable_write_seen_by_an_earlier_stack<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<Vec<String>> {
    let mut layered = Layered::open(branch, operator, "").await?;
    let other = branch.stack().perform(operator).await?;
    layered
        .write(&text_into("memory:kept", "n:2", "kept"))
        .await?;
    layered.rows_through(&other, &texts_in("memory:kept")).await
}

/// A stack opened before another stack's durable write reads it, once
/// its primary has moved past the commit.
#[dialog_common::test]
async fn reads_a_durable_write_of_another_stack() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    assert_eq!(
        durable_write_seen_by_an_earlier_stack(&branch, &operator).await?,
        [text_row("n:2", "kept")]
    );
    Ok(())
}

/// What a layer named in a form becomes on the bare branch, with no
/// stack: a select naming a session layer a stack holds answers nothing,
/// and says nothing of why, since the branch holds no such layer; and a
/// document writing into one through [`dialog_notation::apply`], which
/// runs on the bare branch, is refused at commit as
/// [`CommitError::UnboundLayer`] and writes nothing. Layers are read and
/// written through a stack: [`answer`] and [`stage`] take one, and
/// [`Live::over`] keeps a selection or a view on one.
async fn names_no_stack_layer_on_the_bare_branch<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut layered = Layered::open(branch, operator, "").await?;
    layered
        .write(&text_into("session:a", "n:1", "here"))
        .await?;
    assert!(
        layered
            .rows_of_branch(&texts_in("session:a"))
            .await?
            .is_empty(),
        "the bare branch reads nothing of the stack's session:a"
    );
    let before = branch.revision();
    let checked = checked(
        &mut layered.analyzer,
        &text_into("session:a", "n:2", "there"),
    )?;
    let applied = dialog_notation::apply(branch, &checked, operator).await;
    assert!(
        matches!(
            &applied,
            Err(dialog_notation::ApplyError::Commit(CommitError::UnboundLayer { layer, .. }))
                if layer == "session:a"
        ),
        "{applied:?}"
    );
    assert_eq!(branch.revision(), before, "nothing was committed");
    assert_eq!(
        layered.rows(&texts_in("session:a")).await?,
        [text_row("n:1", "here")],
        "and nothing reached the stack's session:a"
    );
    Ok(())
}

on_both!(
    names_no_stack_layer_on_the_bare_branch,
    it_names_no_stack_layer_on_the_bare_branch_on_a_volatile_branch,
    it_names_no_stack_layer_on_the_bare_branch_on_a_filesystem_branch
);
