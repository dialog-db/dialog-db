//! What a commit leaves owed when it moves the watermark past what a
//! durable layer received and its rules did not run over (#1370).

use std::any::Any;
use std::mem::take;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use dialog_capability::{Capability, Command, Policy as _, Provider, Resume};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::Value;
use dialog_corpus::tree::CorpusNode;
use dialog_effects::memory::{Cell as CellScope, Publish, Resolve, Version};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::DeductiveRule;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_search_tree::{DialogSearchTreeError, nodes};
use futures_util::future::{Either, pending, select};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::*;
use crate::helpers::Interposed;
use crate::layer_type_attr;
use crate::repository::branch::induction::Owed;
use crate::rules::source_attr;
use crate::{CommitError, Download, HeldCaches, PublishError, PullError};

const OTHER: &str = "memory:other";

#[cfg(not(target_arch = "wasm32"))]
type Action<P> = Box<dyn for<'a> FnOnce(&'a P) -> Interposed<'a> + Send>;
#[cfg(target_arch = "wasm32")]
type Action<P> = Box<dyn for<'a> FnOnce(&'a P) -> Interposed<'a>>;

/// The cell whose next write waits for an action, and the action.
type Armed<P> = Option<(&'static str, Action<P>)>;

/// An env that lists the cells read and written through it, and does
/// something else before the next write of one a test names.
#[derive(Clone)]
struct Cells<P> {
    inner: P,
    log: Arc<Mutex<Vec<String>>>,
    armed: Arc<Mutex<Armed<P>>>,
    /// Where the next write of tree nodes is to fail: what the next write of
    /// `owed` says once it is made, and what those nodes wait for.
    cut: Arc<Mutex<Option<Cut>>>,
}

/// See [`Cells::cut`].
type Cut = (Option<oneshot::Sender<()>>, Option<oneshot::Receiver<()>>);

impl<P> Cells<P> {
    fn new(inner: P) -> Self {
        Self {
            inner,
            log: Arc::default(),
            armed: Arc::default(),
            cut: Arc::default(),
        }
    }

    fn before<F>(&self, cell: &'static str, action: F)
    where
        F: for<'a> FnOnce(&'a P) -> Interposed<'a> + ConditionalSend + 'static,
    {
        *self.armed.lock() = Some((cell, Box::new(action)));
    }

    /// Fail the next write of tree nodes, once `owed` has been written.
    fn lose_nodes_after_owed(&self) {
        let (named, wait) = oneshot::channel();
        *self.cut.lock() = Some((Some(named), Some(wait)));
    }

    /// The reads and writes of the marks since last asked.
    fn marks(&self) -> Vec<String> {
        let mut log = take(&mut *self.log.lock());
        log.retain(|entry| entry.ends_with("owed") || entry.ends_with("induction"));
        log
    }
}

impl<P: Holds> Holds for Cells<P> {
    fn held(&self, key: &str) -> Option<Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.inner.held_or(key, make)
    }
}

impl<C, P> Provider<C> for Cells<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let of = &input as &dyn Any;
        let read = of.downcast_ref::<Capability<Resolve>>();
        let write = of.downcast_ref::<Capability<Publish>>();
        if of.is::<nodes::Write<CorpusNode>>()
            && let Some(wait) = self.cut.lock().as_mut().and_then(|cut| cut.1.take())
        {
            return Resume::later(async move {
                let _ = wait.await;
                let lost: Result<(), _> = Err(DialogSearchTreeError::Node("lost".into()));
                let lost: Box<dyn Any> = Box::new(lost);
                *lost.downcast::<C::Output>().expect("a write's answer")
            });
        }
        if let Some(read) = read {
            let cell = &CellScope::of(read).cell;
            self.log.lock().push(format!("read {cell}"));
        }
        let Some(cell) = write.map(|write| CellScope::of(write).cell.clone()) else {
            return self.inner.execute(input);
        };
        self.log.lock().push(format!("write {cell}"));
        if cell == "owed"
            && let Some(named) = self.cut.lock().as_mut().and_then(|cut| cut.0.take())
        {
            return Resume::later(async move {
                let written = self.inner.execute(input).await;
                let _ = named.send(());
                written
            });
        }
        let mut armed = self.armed.lock();
        let Some((_, action)) = armed.take_if(|(named, _)| *named == cell) else {
            return self.inner.execute(input);
        };
        Resume::later(async move {
            action(&self.inner).await;
            self.inner.execute(input).await
        })
    }
}

/// Commit `changes` on `branch` through a stack opened for it.
macro_rules! stacked {
    ($branch:expr, $env:expr, $changes:expr) => {{
        $branch.refresh($env).await?;
        let stack = $branch.stack().perform($env).await?;
        stack.assert($changes).perform($env).await?;
        $branch.refresh($env).await?;
    }};
}

/// Commit `changes` on `branch` alone, which reads no layer.
macro_rules! alone {
    ($branch:expr, $env:expr, $changes:expr) => {{
        $branch.refresh($env).await?;
        let transaction = $branch.transaction().assert($changes);
        transaction.commit().publish().perform($env).await?;
        $branch.refresh($env).await?;
    }};
}

mod behind;
mod once;
mod saved;
mod waits;
mod withdrew;

fn note(of: &str) -> Result<Changes> {
    write(PRIMARY, "doc/body", of, "b")
}

/// `cmd/done` of each of `documents`.
fn done(documents: &[&str]) -> Result<Changes> {
    let mut changes = Changes::new();
    for of in documents {
        let done = Value::String("a".into());
        changes.associate("cmd/done".parse()?, of.parse()?, done, Cardinality::Many);
    }
    Ok(changes)
}

/// The branch `name` with `memory:notes`, an effect triggered in it, and
/// titles for `documents`.
async fn listening<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    documents: &[&str],
) -> Result<Branch> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    stacked!(branch, operator, effect(Some(NOTES), None)?);
    for of in documents {
        stacked!(branch, operator, write(PRIMARY, "doc/title", of, "a")?);
    }
    Ok(branch)
}

/// What the effect wrote, through a stack opened afresh, and taken away, so
/// that what fires again shows.
async fn fired<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let rows = seen(&stack, operator, None).await?;
    let mut taken = Changes::new();
    for row in &rows {
        let of = row.split(' ').next().unwrap_or_default().parse()?;
        taken.dissociate("log/seen".parse()?, of, Value::String("a".into()));
    }
    if !rows.is_empty() {
        stack.assert(taken).perform(operator).await?;
        branch.refresh(operator).await?;
    }
    Ok(rows)
}

/// Whether the cell of the branch `name` says that anything is owed.
async fn recorded<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
) -> Result<bool> {
    let cell = repo.branch(name).cell::<Owed>("owed");
    cell.resolve().perform(operator).await?;
    Ok(cell.content().is_some_and(|owed| owed.owes()))
}

/// The version of the cell of what is owed the branch `name` holds, which
/// each write moves.
async fn written<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
) -> Result<Option<Version>> {
    let cell = repo.branch(name).cell::<Owed>("owed");
    cell.resolve().perform(operator).await?;
    Ok(cell.edition().map(|edition| edition.version))
}

const NONE: [String; 0] = [];

/// The first commit of a branch writes the cell, with where the rules of an
/// earlier release stopped, and no later one that wakes no rule and owes
/// nothing does. An environment reads it once for a branch, at the first commit:
/// a handle opened again knows what the one before it knew.
async fn nothing<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = minted(&repo, &operator, done(&["doc:1"])?).await?;
    let cells = Cells::new(operator.clone());
    let fresh = repo.branch("fresh").open().perform(&cells).await?;
    for wrote in [1, 0, 0] {
        stacked!(fresh, &cells, note(&format!("doc:3{wrote}"))?);
        let mut log = cells.marks();
        log.retain(|entry| entry == "write owed");
        assert_eq!(log.len(), wrote, "the first commit alone writes the cell");
    }
    listening(&repo, &operator, "main", &["doc:1"]).await?;
    let stands = written(&repo, &operator, "main").await?;
    assert!(stands.is_some());
    let again = repo.branch("main").open().perform(&cells).await?;
    cells.marks();
    stacked!(again, &cells, note("doc:6")?);
    assert_eq!(cells.marks(), ["read induction", "write induction"]);
    // An environment that knows nothing of the branch reads it.
    HeldCaches::of(&operator).clear();
    let branch = repo.branch("main").open().perform(&cells).await?;
    cells.marks();
    stacked!(branch, &cells, note("doc:7")?);
    let mut first = cells.marks();
    first.sort();
    assert_eq!(first, ["read induction", "read owed", "write induction"]);
    for at in 0..3 {
        stacked!(branch, &cells, note(&format!("doc:1{at}"))?);
        alone!(branch, &cells, note(&format!("doc:2{at}"))?);
        assert_eq!(
            cells.marks(),
            ["read induction", "write induction"].repeat(2)
        );
    }
    assert_eq!(written(&repo, &operator, "main").await?, stands);
    // What a layer receives is caught up by the commit that reads it.
    point(&branch, &operator, &minted).await?;
    stacked!(branch, &cells, note("doc:8")?);
    // It woke the effect, so its head is named before it stands.
    let woke = ["read induction", "write owed", "write induction"];
    assert_eq!(cells.marks(), woke);
    assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);
    assert!(!recorded(&repo, &operator, "main").await?);
    Ok(())
}

/// What is owed is written before the head and the watermark move. A writer
/// that stops before the head lands nothing. One that stops between the head
/// and the watermark leaves the watermark, and the next commit goes on from
/// what is owed at the head, once.
async fn stopped<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = minted(&repo, &operator, done(&["doc:1"])?).await?;
    for before in ["owed", "induction"] {
        let branch = listening(&repo, &operator, before, &["doc:1"]).await?;
        point(&branch, &operator, &minted).await?;
        let cells = Cells::new(operator.clone());
        let stopping = repo.branch(before).open().perform(&cells).await?;
        let (stop, stopped) = oneshot::channel();
        cells.before(before, move |_| {
            Box::pin(async move {
                let _ = stop.send(());
                pending::<()>().await
            })
        });
        cells.marks();
        let transaction = stopping.transaction().assert(note("doc:7")?);
        let commit = Box::pin(transaction.commit().publish().perform(&cells));
        let Either::Right(_) = select(commit, stopped).await else {
            anyhow::bail!("{before}: the commit was not stopped");
        };
        let mut log = cells.marks();
        log.retain(|entry| entry.starts_with("write"));
        let wrote = ["write owed", "write induction"];
        let reached = if before == "owed" { 1 } else { 2 };
        assert_eq!(log, wrote[..reached], "{before}");
        assert_eq!(
            recorded(&repo, &operator, before).await?,
            before != "owed",
            "{before}"
        );

        let branch = repo.branch(before).open().perform(&operator).await?;
        let reader = branch.query();
        let query = reader.select(note_query()?);
        let bodies: Vec<ConceptConclusion> = query.perform(&operator).try_vec().await?;
        let landed = usize::from(before != "owed");
        assert_eq!(bodies.len(), landed, "{before}: whether it landed");
        alone!(branch, &operator, note("doc:8")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{before}");
        stacked!(branch, &operator, note("doc:9")?);
        assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);
        stacked!(branch, &operator, note("doc:10")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{before}: once");
    }
    Ok(())
}

fn note_query() -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("body".into(), Term::var("body"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "body": text("doc/body", None) } }))?,
        terms,
    })
}

/// Two writers over one store: while the first, whose commit leaves the
/// layer owed, is before its head, the second commits, and the first is
/// refused; while it is between the head and the watermark, the second
/// commits on what it landed. What the layer received fires once.
async fn between<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = minted(&repo, &operator, done(&["doc:1"])?).await?;
    for (name, through_a_stack) in [("stack", true), ("alone", false)] {
        for before in ["owed", "induction"] {
            let name = format!("{name}-{before}");
            let branch = listening(&repo, &operator, &name, &["doc:1"]).await?;
            point(&branch, &operator, &minted).await?;
            let cells = Cells::new(operator.clone());
            let first = repo.branch(&name).open().perform(&cells).await?;
            let second = repo.branch(&name).open().perform(&operator).await?;
            let raced: Arc<Mutex<Option<Result<()>>>> = Arc::default();
            let outcome = Arc::clone(&raced);
            cells.before(before, move |operator| {
                Box::pin(async move {
                    let commit = async {
                        match through_a_stack {
                            true => stacked!(second, operator, note("doc:8")?),
                            false => alone!(second, operator, note("doc:8")?),
                        }
                        Ok(())
                    };
                    let committed = commit.await;
                    *outcome.lock() = Some(committed);
                })
            });
            first.refresh(&cells).await?;
            let transaction = first.transaction().assert(note("doc:7")?);
            let landed = transaction.commit().publish().perform(&cells).await;
            raced.lock().take().expect("the second committed")?;
            match before {
                "owed" => assert!(
                    matches!(
                        landed,
                        Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
                    ),
                    "{name}: {landed:?}"
                ),
                _ => drop(landed?),
            }

            let fires = [row("doc:1", "a")];
            let now = fired(&branch, &operator).await?;
            assert_eq!(now, &fires[usize::from(!through_a_stack)..], "{name}");
            stacked!(branch, &operator, note("doc:9")?);
            let then = fired(&branch, &operator).await?;
            assert_eq!(then, &fires[usize::from(through_a_stack)..], "{name}");
            stacked!(branch, &operator, note("doc:10")?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: once");
        }
    }
    Ok(())
}

/// Where a tree the rules ran over is held by no store, what arrived since
/// fires nothing, not all of it again, and the layer goes on from there.
/// Where that tree could not be asked for now, what arrived waits for it.
async fn earlier<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let documents = ["doc:1", "doc:2", "doc:3"];
    let mut trees = Vec::new();
    // Each tree holds what the one before it does.
    for of in documents {
        trees.push(minted(&repo, &operator, done(&[of])?).await?);
    }
    for (name, fault) in [("gone", Fault::Absent), ("away", Fault::Away)] {
        let branch = listening(&repo, &operator, name, &documents).await?;
        point(&branch, &operator, &trees[0]).await?;
        stacked!(branch, &operator, note("doc:6")?);
        assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);
        point(&branch, &operator, &trees[1]).await?;
        alone!(branch, &operator, note("doc:7")?);

        let failing = Failing::new(operator.clone());
        failing.fault(Blake3Hash::from(*trees[0].tree.hash()), fault);
        let through = repo.branch(name).open().perform(&failing).await?;
        stacked!(through, &failing, note("doc:8")?);
        assert!(failing.failed() > 0, "{name}: the commit read it");
        assert_eq!(fired(&branch, &operator).await?, NONE, "{name}");
        if fault == Fault::Away {
            stacked!(branch, &operator, note("doc:9")?);
            assert_eq!(fired(&branch, &operator).await?, [row("doc:2", "a")]);
        }

        point(&branch, &operator, &trees[2]).await?;
        stacked!(branch, &operator, note("doc:10")?);
        assert_eq!(fired(&branch, &operator).await?, [row("doc:3", "a")]);
        stacked!(branch, &operator, note("doc:11")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: once");
    }
    Ok(())
}

/// A layer withdrawn while something of it is owed is owed nothing at the
/// next commit through a stack, and declared again it fires on what arrives
/// from then on. The same tree under another name is another layer's, and
/// fires what reads that one.
async fn withdrawn<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let one = minted(&repo, &operator, done(&["doc:1"])?).await?;
    let two = minted(&repo, &operator, done(&["doc:2"])?).await?;
    let branch = listening(&repo, &operator, "main", &["doc:1", "doc:2"]).await?;
    point(&branch, &operator, &one).await?;
    alone!(branch, &operator, note("doc:5")?);
    assert!(recorded(&repo, &operator, "main").await?);

    let mut undeclared = Changes::new();
    let kind = Value::Entity(LayerType::Branch.entity());
    undeclared.dissociate(layer_type_attr(), NOTES.parse()?, kind);
    alone!(branch, &operator, undeclared);
    stacked!(branch, &operator, note("doc:6")?);
    declare(&branch, &operator).await?;
    stacked!(branch, &operator, note("doc:7")?);
    assert_eq!(fired(&branch, &operator).await?, NONE);
    point(&branch, &operator, &two).await?;
    stacked!(branch, &operator, note("doc:8")?);
    assert_eq!(fired(&branch, &operator).await?, [row("doc:2", "a")]);

    let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
    alone!(branch, &operator, other);
    let on_other = effect(Some(OTHER), None)?.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?;
    stacked!(branch, &operator, on_other);
    point_at(&branch, &operator, OTHER, &one).await?;
    alone!(branch, &operator, note("doc:9")?);
    stacked!(branch, &operator, note("doc:10")?);
    assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);
    stacked!(branch, &operator, note("doc:11")?);
    assert_eq!(fired(&branch, &operator).await?, NONE);
    Ok(())
}

/// What this replica writes into a layer that is owed fires as it is
/// written, and not again with what the layer received.
async fn own_writes<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let mut rows = done(&["doc:1"])?;
    for at in 0..1500 {
        let body = Value::String("a".into());
        let of = format!("doc:x{at}").parse()?;
        rows.associate("doc/body".parse()?, of, body, Cardinality::Many);
    }
    let minted = minted(&repo, &operator, rows).await?;
    let writes = || write(NOTES, "cmd/done", "doc:2", "a");

    // What the write and the effect it fires read of the layer is held.
    let plain = listening(&repo, &operator, "plain", &["doc:1", "doc:2"]).await?;
    point(&plain, &operator, &minted).await?;
    stacked!(plain, &operator, note("doc:9")?);
    let failing = Failing::new(operator.clone());
    let plain = repo.branch("plain").open().perform(&failing).await?;
    stacked!(plain, &failing, writes()?);
    let held = failing.asked();

    let branch = listening(&repo, &operator, "main", &["doc:1", "doc:2"]).await?;
    point(&branch, &operator, &minted).await?;
    let blocks = [Blake3Hash::from(*minted.tree.hash())];
    let blocks = reachable_blocks(&operator, branch.of(), blocks).await?;
    let failing = Failing::new(operator.clone());
    for block in blocks.into_iter().filter(|block| !held.contains(block)) {
        failing.fault(block, Fault::Away);
    }
    let through = repo.branch("main").open().perform(&failing).await?;
    stacked!(through, &failing, writes()?);
    assert!(failing.failed() > 0, "the layer does not read whole");
    let stack = through.stack().perform(&failing).await?;
    assert_eq!(seen(&stack, &operator, None).await?, [row("doc:2", "a")]);
    let mut taken = Changes::new();
    let a = Value::String("a".into());
    taken.dissociate("log/seen".parse()?, "doc:2".parse()?, a);
    stacked!(through, &failing, taken);

    stacked!(branch, &operator, note("doc:9")?);
    assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);
    stacked!(branch, &operator, note("doc:10")?);
    assert_eq!(fired(&branch, &operator).await?, NONE);
    Ok(())
}

/// The rule deriving `to` from `from`, both typed `as_` where it is given.
fn copied(to: &str, from: &str, as_: Option<&str>) -> Result<DeductiveRule> {
    let field = |the: &str| match as_ {
        Some(as_) => json!({ "the": the, "as": as_ }),
        None => json!({ "the": the }),
    };
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "v": field(to) } },
        "when": [{
            "assert": { "with": { "value": field(from) } },
            "where": { "this": var("this"), "value": var("v") }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// Three rules that may not answer together, stored in a layer: the newest is
/// set aside. While what the layer received does not read whole, this replica
/// writes the one between again, which leaves its place and opens nothing, or
/// retracts it. A rule a commit retracts itself wakes nothing, so neither
/// fires what the newest derives, then or once the layer reads: this replica
/// wrote it before the rest arrived. What is written later fires where the
/// newest answers. Where a peer then retracts the one this replica wrote
/// again, the newest answers what stood, and that fires.
async fn own_rules<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let closing = copied("x/v", "x/v", None)?;
    let rules = [
        copied("x/v", "x/n", Some("integer:"))?,
        closing.clone(),
        copied("x/v", "x/s", Some("text:"))?,
    ];
    let on: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "cardinality": "many" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "x/v" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "seen" } }
                }
            },
            {
                "assert": { "with": { "title": text("doc/title", Some(PRIMARY)) } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "title" } }
                }
            }
        ],
        "unless": guard("seen", json!({
            "the": "log/seen", "cardinality": "many", "in": PRIMARY
        }))
    }))?;
    let on = on.labeled(Label {
        trigger: Some("x/v".into()),
    })?;
    let mut first = None;
    for rule in rules {
        let mut rows = Changes::new();
        rule.assert(&mut rows);
        first = Some(mint_apart(&repo, &operator, "rules", rows).await?);
    }
    let first = first.expect("the donor's revision");
    let mut rows = Changes::new();
    for at in 0..1500 {
        let body = Value::String("a".into());
        let of = format!("doc:x{at}").parse()?;
        rows.associate("doc/body".parse()?, of, body, Cardinality::Many);
    }
    let later = mint_apart(&repo, &operator, "rules", rows).await?;
    let again = || -> Result<Changes> {
        let mut changes = Changes::new();
        closing.clone().assert(&mut changes);
        Ok(changes.into_layer(OTHER.parse()?))
    };

    let gone = || -> Result<Changes> {
        let mut changes = Changes::new();
        closing.clone().retract(&mut changes);
        Ok(changes.into_layer(OTHER.parse()?))
    };

    // A peer retracts the one between, after all of it.
    let mut rows = Changes::new();
    closing.clone().retract(&mut rows);
    let without = mint_apart(&repo, &operator, "rules", rows).await?;

    let mut held = HashSet::new();
    for (name, retracted, by_a_peer) in [
        ("plain-again", false, false),
        ("main-again", false, false),
        ("plain-again-then-gone", false, true),
        ("main-again-then-gone", false, true),
        ("plain", true, false),
        ("main", true, false),
    ] {
        let reads = name.starts_with("plain");
        let branch = repo.branch(name).open().perform(&operator).await?;
        declare(&branch, &operator).await?;
        let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
        alone!(branch, &operator, other);
        point_at(&branch, &operator, OTHER, &first).await?;
        stacked!(branch, &operator, on.clone());
        for document in ["doc:1", "doc:2"] {
            stacked!(
                branch,
                &operator,
                write(PRIMARY, "doc/title", document, "a")?
            );
        }
        stacked!(branch, &operator, write(PRIMARY, "x/s", "doc:1", "a")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "it is set aside");

        point_at(&branch, &operator, OTHER, &later).await?;
        let failing = Failing::new(operator.clone());
        if reads {
            stacked!(branch, &operator, note("doc:9")?);
            // A block a cache holds is not asked for, and which leaf holds
            // what differs from run to run: the write asks for all it needs.
            HeldCaches::of(&operator).clear();
        } else {
            let blocks = [Blake3Hash::from(*later.tree.hash())];
            let blocks = reachable_blocks(&operator, branch.of(), blocks).await?;
            for block in blocks.into_iter().filter(|block| !held.contains(block)) {
                failing.fault(block, Fault::Away);
            }
        }
        let through = repo.branch(name).open().perform(&failing).await?;
        let change = if retracted { gone()? } else { again()? };
        stacked!(through, &failing, change);
        held = failing.asked();
        assert_eq!(failing.failed() > 0, !reads, "{name}");
        assert_eq!(fired(&branch, &operator).await?, NONE, "{name}");
        if by_a_peer {
            point_at(&branch, &operator, OTHER, &without).await?;
            stacked!(branch, &operator, note("doc:10")?);
            let fires = [row("doc:1", "a")];
            assert_eq!(fired(&branch, &operator).await?, fires, "{name}");
            stacked!(branch, &operator, note("doc:11")?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: once");
            continue;
        }
        stacked!(branch, &operator, note("doc:10")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: later");
        stacked!(branch, &operator, write(PRIMARY, "x/s", "doc:2", "a")?);
        let fires = [row("doc:2", "a")];
        let fires = &fires[usize::from(!retracted)..];
        assert_eq!(fired(&branch, &operator).await?, fires, "{name}: written");
    }
    Ok(())
}

/// What is owed counts at the watermark it was written for alone: a
/// release that does not know the cell moves the watermark and leaves it.
/// A commit of records alone, which takes the watermark along, takes what
/// is owed with it. A cell of no form this release reads fails no commit.
async fn other_marks<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = minted(&repo, &operator, done(&["doc:1"])?).await?;
    for (name, fires) in [("older", false), ("records", true), ("unknown", false)] {
        let branch = listening(&repo, &operator, name, &["doc:1"]).await?;
        point(&branch, &operator, &minted).await?;
        alone!(branch, &operator, note("doc:5")?);
        match name {
            "older" => {
                let cell = repo.branch(name).cell::<Owed>("owed");
                cell.resolve().perform(&operator).await?;
                let owed = cell.content().expect("what is owed");
                alone!(branch, &operator, note("doc:6")?);
                cell.resolve().perform(&operator).await?;
                cell.publish(owed).perform(&operator).await?;
            }
            "records" => {
                let mut record = Changes::new();
                let of = "dialog:x".parse()?;
                let is = Value::String("x".into());
                record.associate("dialog.test/x".parse()?, of, is, Cardinality::One);
                arrive(&branch, &operator, record).await?;
            }
            _ => {
                let cell = repo.branch(name).cell::<String>("owed");
                assert!(cell.resolve().perform(&operator).await.is_err());
                let raw = repo.branch(name).cell::<Owed>("owed");
                raw.resolve().perform(&operator).await?;
                raw.retract().perform(&operator).await?;
                let cell = repo.branch(name).cell::<String>("owed");
                cell.publish("later".into()).perform(&operator).await?;
            }
        }
        let branch = repo.branch(name).open().perform(&operator).await?;
        stacked!(branch, &operator, note("doc:7")?);
        let now = fired(&branch, &operator).await?;
        assert_eq!(now, &[row("doc:1", "a")][usize::from(!fires)..], "{name}");
        alone!(branch, &operator, note("doc:8")?);
    }
    Ok(())
}

/// A pointer of a name the primary declares no layer is owed nothing.
async fn undeclared<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let minted = minted(&repo, &operator, done(&["doc:1"])?).await?;
    let branch = listening(&repo, &operator, "main", &["doc:1"]).await?;
    let first = written(&repo, &operator, "main").await?;
    assert!(first.is_some());
    for name in [OTHER, "session:x", "doc:1"] {
        point_at(&branch, &operator, name, &minted).await?;
        alone!(branch, &operator, note("doc:5")?);
        assert!(!recorded(&repo, &operator, "main").await?, "{name}");
        assert_eq!(written(&repo, &operator, "main").await?, first, "{name}");
    }
    Ok(())
}

/// Where the one effect there is is stored: beside the facts that trigger
/// it, in another layer, in the primary or in the session store.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kept {
    Beside,
    Elsewhere,
    Primary,
    SessionStore,
}

/// What a layer received fires the one effect there is, once, wherever that
/// is stored: a layer that does not read may hold it, and then what each
/// layer received waits. A commit through the stack while the layer does not
/// read, one on the branch alone, and both, take nothing away.
async fn only_effect<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let rule = || effect(Some(NOTES), None);
    let mut both = done(&["doc:1"])?;
    rule()?.assert(&mut both);
    let mut alone_there = write(PRIMARY, "doc/body", "doc:5", "b")?;
    rule()?.assert(&mut alone_there);
    let with_it = minted(&repo, &operator, both).await?;
    let facts = mint_apart(&repo, &operator, "facts", done(&["doc:1"])?).await?;
    let rule_apart = mint_apart(&repo, &operator, "rule", alone_there).await?;
    for kept in [
        Kept::Beside,
        Kept::Elsewhere,
        Kept::Primary,
        Kept::SessionStore,
    ] {
        for (at, commits) in [&["stack"][..], &["alone"], &["stack", "alone", "stack"]]
            .into_iter()
            .enumerate()
        {
            let case = format!("{kept:?}, {commits:?}");
            let name = format!("{kept:?}-{at}").to_lowercase();
            let failing = Failing::new(operator.clone());
            let branch = repo.branch(&name).open().perform(&failing).await?;
            declare(&branch, &operator).await?;
            let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
            alone!(branch, &failing, other);
            // One stack throughout: another has a session store of its own.
            let stack = branch.stack().perform(&failing).await?;
            let commit = async |changes: Changes| -> Result<()> {
                stack.assert(changes).perform(&failing).await?;
                branch.refresh(&failing).await?;
                Ok(())
            };
            commit(write(PRIMARY, "doc/title", "doc:1", "a")?).await?;
            let away = match kept {
                Kept::Beside => {
                    point(&branch, &operator, &with_it).await?;
                    &with_it
                }
                Kept::Elsewhere => {
                    point(&branch, &operator, &facts).await?;
                    point_at(&branch, &operator, OTHER, &rule_apart).await?;
                    &rule_apart
                }
                Kept::Primary | Kept::SessionStore => {
                    let into = match kept {
                        Kept::Primary => PRIMARY,
                        _ => "session:",
                    };
                    stack
                        .assert(rule()?.at(into.parse()?))
                        .perform(&failing)
                        .await?;
                    point(&branch, &operator, &facts).await?;
                    &facts
                }
            };
            let block = Blake3Hash::from(*away.tree.hash());
            failing.fault(block, Fault::Away);
            for (at, through) in commits.iter().enumerate() {
                let change = note(&format!("doc:2{at}"))?;
                match *through {
                    "stack" => commit(change).await.context(case.clone())?,
                    _ => alone!(branch, &failing, change),
                }
            }
            assert!(
                commits == ["alone"] || failing.failed() > 0,
                "{case}: a commit asked for the layer"
            );
            failing.heal();
            // A live stack reads again what did not read as a sync begins.
            let sync = stack.sync(Download::MinimalRanges);
            Box::pin(sync.perform(&failing)).await?;
            commit(note("doc:30")?)
                .await
                .context(format!("{case}, healed"))?;
            commit(note("doc:31")?).await?;
            let fires = seen(&stack, &operator, None)
                .await
                .context(format!("{case}, read"))?;
            assert_eq!(fires, [row("doc:1", "a")], "{case}");
            let mut taken = Changes::new();
            let a = Value::String("a".into());
            taken.dissociate("log/seen".parse()?, "doc:1".parse()?, a);
            commit(taken).await.context(format!("{case}, taken"))?;
            commit(note("doc:32")?).await?;
            assert_eq!(seen(&stack, &operator, None).await?, NONE, "{case}: once");
        }
    }
    Ok(())
}

/// A tree of `rows` a writer of its own minted.
async fn mint_apart<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    rows: Changes,
) -> Result<Revision> {
    let donor = repo.branch(name).open().perform(operator).await?;
    arrive(&donor, operator, rows).await?;
    donor.refresh(operator).await?;
    Ok(donor.revision().expect("the donor's revision"))
}

/// An effect that arrives runs over what stands. Where its layer does not
/// read yet it does at the commit that reads it, once, with what this
/// replica wrote meanwhile, into the primary or a layer.
async fn effect_away<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let mut rule = Changes::new();
    effect(None, None)?.assert(&mut rule);
    let rule = minted(&repo, &operator, rule).await?;
    for through_a_stack in [true, false] {
        for into in [PRIMARY, OTHER] {
            if !through_a_stack && into == OTHER {
                continue;
            }
            let case = format!("into {into}, through a stack: {through_a_stack}");
            let name = format!("{}-{through_a_stack}", into.len());
            let failing = Failing::new(operator.clone());
            let branch = repo.branch(&name).open().perform(&failing).await?;
            declare(&branch, &operator).await?;
            let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
            alone!(branch, &failing, other);
            for of in ["doc:1", "doc:2"] {
                stacked!(branch, &failing, write(PRIMARY, "doc/title", of, "a")?);
            }
            point(&branch, &operator, &rule).await?;
            let block = Blake3Hash::from(*rule.tree.hash());
            failing.fault(block, Fault::Away);
            let change = write(into, "cmd/done", "doc:1", "a")?;
            match through_a_stack {
                true => stacked!(branch, &failing, change),
                false => alone!(branch, &failing, change),
            }
            assert!(
                !through_a_stack || failing.failed() > 0,
                "{case}: the commit asked for the layer"
            );
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: unread");
            failing.heal();
            stacked!(branch, &failing, note("doc:7")?);
            let fires = fired(&branch, &operator).await?;
            assert_eq!(fires, [row("doc:1", "a")], "{case}");
            stacked!(branch, &failing, write(into, "cmd/done", "doc:2", "a")?);
            let fires = fired(&branch, &operator).await?;
            assert_eq!(
                fires,
                [row("doc:2", "a")],
                "{case}: then on what is written"
            );
        }
    }
    Ok(())
}

on_both_providers! {
    only_effect:
        it_fires_the_only_effect_wherever_it_is_stored_on_a_volatile_replica,
        it_fires_the_only_effect_wherever_it_is_stored_on_a_filesystem_replica;
    effect_away:
        it_runs_an_effect_over_what_was_written_before_its_layer_read_on_a_volatile_replica,
        it_runs_an_effect_over_what_was_written_before_its_layer_read_on_a_filesystem_replica;
    nothing:
        it_writes_no_cell_where_nothing_is_owed_on_a_volatile_replica,
        it_writes_no_cell_where_nothing_is_owed_on_a_filesystem_replica;
    stopped:
        it_catches_up_after_a_writer_stopped_between_its_writes_on_a_volatile_replica,
        it_catches_up_after_a_writer_stopped_between_its_writes_on_a_filesystem_replica;
    between:
        it_fires_once_where_two_writers_commit_on_a_volatile_replica,
        it_fires_once_where_two_writers_commit_on_a_filesystem_replica;
    earlier:
        it_goes_on_past_an_earlier_tree_that_is_gone_on_a_volatile_replica,
        it_goes_on_past_an_earlier_tree_that_is_gone_on_a_filesystem_replica;
    withdrawn:
        it_owes_a_withdrawn_layer_nothing_on_a_volatile_replica,
        it_owes_a_withdrawn_layer_nothing_on_a_filesystem_replica;
    own_rules:
        it_fires_nothing_for_a_rule_it_wrote_again_or_retracted_itself_on_a_volatile_replica,
        it_fires_nothing_for_a_rule_it_wrote_again_or_retracted_itself_on_a_filesystem_replica;
    own_writes:
        it_fires_its_own_writes_once_while_owed_on_a_volatile_replica,
        it_fires_its_own_writes_once_while_owed_on_a_filesystem_replica;
    other_marks:
        it_owes_at_the_watermark_it_was_written_for_on_a_volatile_replica,
        it_owes_at_the_watermark_it_was_written_for_on_a_filesystem_replica;
    undeclared:
        it_owes_an_undeclared_name_nothing_on_a_volatile_replica,
        it_owes_an_undeclared_name_nothing_on_a_filesystem_replica;
}

/// An effect a durable layer holds, which no commit here has run, then comes
/// in the primary too: it is new there, and fires over what holds.
async fn held_in_a_layer_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let rule = effect(None, None)?;
    let mut rows = Changes::new();
    rule.clone().assert(&mut rows);
    let layer = minted(&repo, operator, rows).await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    declare(&branch, operator).await?;
    for (the, is) in [("doc/title", "a"), ("cmd/done", "yes")] {
        branch
            .transaction()
            .integrate(write(PRIMARY, the, "doc:1", is)?)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;
    }
    point(&branch, operator, &layer).await?;
    assert_eq!(fired(&branch, operator).await?, Vec::<String>::new());
    let mut rows = Changes::new();
    rule.assert(&mut rows);
    arrive(&branch, operator, rows).await?;
    branch.refresh(operator).await?;
    stacked!(branch, operator, note("doc:0")?);
    assert_eq!(fired(&branch, operator).await?, [row("doc:1", "a")]);
    Ok(())
}

#[dialog_common::test]
async fn it_fires_an_effect_only_a_layer_held_on_a_volatile_replica() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    held_in_a_layer_scenario(&operator, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_an_effect_only_a_layer_held_on_a_volatile_replica` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_an_effect_only_a_layer_held_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    held_in_a_layer_scenario(&operator, &peer).await
}

/// An effect on `cmd/done` in `memory:notes` as [`effect`], which writes
/// `log/also` for a document with a title.
fn also() -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "also": text("log/also", None) } },
        "when": [
            {
                "assert": { "with": { "done": text("cmd/done", Some(NOTES)) } },
                "where": { "this": var("this"), "done": var("also") }
            },
            {
                "assert": { "with": { "title": text("doc/title", Some(PRIMARY)) } },
                "where": { "this": var("this"), "title": var("title") }
            }
        ],
        "unless": guard("also", text("log/also", Some(PRIMARY)))
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?)
}

/// What [`also`] wrote, taken away as [`fired`] does.
async fn fired_also<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    let predicate = json!({ "with": { "also": text("log/also", None) } });
    let query = ConceptQuery {
        predicate: serde_json::from_value(predicate)?,
        terms,
    };
    let rows: Vec<ConceptConclusion> = branch
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    let mut taken = Changes::new();
    for row in &rows {
        let also = Value::String("a".into());
        taken.dissociate("log/also".parse()?, row.entity().clone(), also);
    }
    if !rows.is_empty() {
        alone!(branch, operator, taken);
    }
    Ok(rows.iter().map(|row| row.entity().to_string()).collect())
}

/// What a layer receives before `Branch::upgrade_rules` moves the rule that
/// reads it fires the moved rule, once, whatever commits were made between:
/// none, one on the branch alone, one through a stack, or both, and whether
/// the layer reads then or only later. What the layer held when the earlier
/// release stopped does not. A rule that ran all along fires once for it too.
async fn upgraded<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let betweens = [&[][..], &["alone"], &["stack"], &["alone", "stack"]];
    for (between, away) in betweens
        .into_iter()
        .flat_map(|it| [(it, false), (it, true)])
    {
        let name = format!("main-{}-{away}", between.join("-"));
        let repo = test_repo(&operator, &peer).await;
        let failing = Failing::new(operator.clone());
        let branch = repo.branch(&name).open().perform(&failing).await?;
        let mut held = Changes::new();
        LayerDeclaration::new(NOTES.parse()?, LayerType::Branch).assert(&mut held);
        for of in ["doc:0", "doc:1"] {
            let title = Value::String("a".into());
            held.associate("doc/title".parse()?, of.parse()?, title, Cardinality::Many);
        }
        held.associate(
            source_attr(),
            "rule:11111111111111111111111111111111".parse()?,
            Value::Bytes(effect(Some(NOTES), None)?.encode()),
            Cardinality::One,
        );
        also()?.assert(&mut held);
        arrive(&branch, &operator, held).await?;
        let before = minted(&repo, &operator, done(&["doc:0"])?).await?;
        point(&branch, &operator, &before).await?;
        alone!(branch, &failing, note("doc:5")?);

        let received = minted(&repo, &operator, done(&["doc:1"])?).await?;
        point(&branch, &operator, &received).await?;
        if away {
            failing.fault(Blake3Hash::from(*received.tree.hash()), Fault::Away);
        }
        let mut ran = Vec::new();
        for (at, how) in between.iter().enumerate() {
            let changes = note(&format!("doc:6{at}"))?;
            match *how {
                "stack" => stacked!(branch, &failing, changes),
                _ => alone!(branch, &failing, changes),
            }
            ran.extend(fired_also(&branch, &operator).await?);
        }
        let moved = branch.upgrade_rules().perform(&failing).await?;
        assert_eq!(moved.reinstalled.len(), 1, "{name}: {moved:?}");
        stacked!(branch, &failing, note("doc:7")?);
        if away {
            assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: unread");
            alone!(branch, &failing, note("doc:71")?);
            failing.heal();
            stacked!(branch, &failing, note("doc:72")?);
        }
        assert_eq!(
            fired(&branch, &operator).await?,
            [row("doc:1", "a")],
            "{name}"
        );
        ran.extend(fired_also(&branch, &operator).await?);
        stacked!(branch, &failing, note("doc:8")?);
        assert_eq!(fired(&branch, &operator).await?, NONE, "{name}: once");
        ran.extend(fired_also(&branch, &operator).await?);
        assert_eq!(ran, ["doc:1"], "{name}: the rule that ran all along");
    }
    Ok(())
}

on_both_providers! {
    upgraded:
        it_fires_a_moved_rule_for_what_a_layer_received_on_a_volatile_replica,
        it_fires_a_moved_rule_for_what_a_layer_received_on_a_filesystem_replica;
}
/// Throwaway: the same script on a replica that reads the layer all along
/// and on one that does not for a while.
async fn zz_script<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    chain: &[Revision],
    own: &[Changes],
    in_layer: bool,
    on: &InductiveRule,
    away: Option<&HashSet<Blake3Hash>>,
    peer_at_once: bool,
    follows: Option<&Changes>,
) -> Result<(Vec<Vec<String>>, HashSet<Blake3Hash>, u64)> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
    alone!(branch, operator, other);
    point_at(&branch, operator, OTHER, &chain[0]).await?;
    if !in_layer {
        stacked!(branch, operator, on.clone());
    }
    stacked!(branch, operator, write(PRIMARY, "x/s", "doc:1", "a")?);
    let mut out = vec![fired(&branch, operator).await?];
    let peer = repo
        .branch(format!("{name}-peer").as_str())
        .open()
        .perform(operator)
        .await?;

    point_at(&branch, operator, OTHER, &chain[1]).await?;
    peer.pull(Download::MinimalRanges)
        .from(&branch)
        .perform(operator)
        .await?;
    let failing = Failing::new(operator.clone());
    let mut blocks_out = HashSet::new();
    match away {
        None => stacked!(branch, operator, note("doc:9")?),
        Some(held) => {
            HeldCaches::of(operator).clear();
            let blocks = [Blake3Hash::from(*chain[1].tree.hash())];
            let blocks = reachable_blocks(operator, branch.of(), blocks).await?;
            for block in blocks.into_iter().filter(|block| !held.contains(block)) {
                failing.fault(block.clone(), Fault::Away);
                blocks_out.insert(block);
            }
        }
    }
    let through = repo.branch(name).open().perform(&failing).await?;
    for change in own {
        stacked!(through, &failing, change.clone());
    }
    let asked = failing.asked();
    let failed = failing.failed();
    HeldCaches::of(operator).clear();
    let branch = repo.branch(name).open().perform(operator).await?;
    if let Some(last) = chain.get(2) {
        if !peer_at_once {
            stacked!(branch, operator, note("doc:90")?);
        }
        if let Some(change) = follows {
            peer.refresh(operator).await?;
            peer.pull(Download::MinimalRanges)
                .from(&branch)
                .perform(operator)
                .await?;
            stacked!(peer, operator, change.clone());
            stacked!(peer, operator, note("doc:91")?);
        } else {
            point_at(&peer, operator, OTHER, last).await?;
        }
        branch.refresh(operator).await?;
        branch
            .pull(Download::MinimalRanges)
            .from(&peer)
            .perform(operator)
            .await?;
    }
    stacked!(branch, operator, write(OTHER, "doc/body", "doc:10", "b")?);
    out.push(fired(&branch, operator).await?);
    stacked!(branch, operator, note("doc:11")?);
    out.push(fired(&branch, operator).await?);
    stacked!(branch, operator, write(PRIMARY, "x/s", "doc:2", "a")?);
    out.push(fired(&branch, operator).await?);
    stacked!(branch, operator, note("doc:12")?);
    out.push(fired(&branch, operator).await?);
    Ok((out, asked, failed))
}

#[dialog_common::test]
async fn zz_orders() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let closing = copied("x/v", "x/v", None)?;
    let numbers = copied("x/v", "x/n", Some("integer:"))?;
    let texts = copied("x/v", "x/s", Some("text:"))?;
    let on: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "value": { "the": "x/v" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "seen" } } }
        }]
    }))?;
    let on = on.labeled(Label {
        trigger: Some("x/v".into()),
    })?;
    let op = |name: &str| -> Changes {
        let mut changes = Changes::new();
        match name {
            "C+" => closing.clone().assert(&mut changes),
            "C-" => closing.clone().retract(&mut changes),
            "T+" => texts.clone().assert(&mut changes),
            "T-" => texts.clone().retract(&mut changes),
            "E+" => on.clone().assert(&mut changes),
            "E-" => on.clone().retract(&mut changes),
            _ => {}
        }
        changes
    };
    let mut bad = 0;
    let mut unread = 0;
    let mut run = 0;
    for in_layer in [false, true] {
        let alphabet: &[&str] = if in_layer {
            &["C+", "C-", "E+", "E-"]
        } else {
            &["C+", "C-", "T+", "T-"]
        };
        let mut owns: Vec<Vec<&str>> = alphabet.iter().map(|a| vec![*a]).collect();
        for a in alphabet {
            for b in alphabet {
                if a != b {
                    owns.push(vec![a, b]);
                }
            }
        }
        for own in &owns {
            for first in ["", "C+", "C-", "E+"] {
                if first == "E+" && !in_layer {
                    continue;
                }
                for last in ["none", "", "C+", "C-", "T-", "E-"] {
                    if last == "E-" && !in_layer {
                        continue;
                    }
                    for at_once in [true, false] {
                        if last == "none" && !at_once {
                            continue;
                        }
                        run += 1;
                        let (operator, peer) = (&operator, &peer);
                        let repo = test_repo(operator, peer).await;
                        let donor = "rules";
                        let mut chain = Vec::new();
                        let mut rev = None;
                        for rule in [&numbers, &closing, &texts] {
                            let mut rows = Changes::new();
                            rule.clone().assert(&mut rows);
                            rev = Some(mint_apart(&repo, operator, donor, rows).await?);
                        }
                        if in_layer {
                            rev = Some(mint_apart(&repo, operator, donor, op("E+")).await?);
                        }
                        chain.extend(rev);
                        let mut rows = op(first);
                        for at in 0..700 {
                            let body = Value::String("a".into());
                            rows.associate(
                                "doc/body".parse()?,
                                format!("doc:x{at}").parse()?,
                                body,
                                Cardinality::Many,
                            );
                        }
                        chain.push(mint_apart(&repo, operator, donor, rows).await?);
                        if last != "none" {
                            let mut rows = op(last);
                            rows.associate(
                                "doc/body".parse()?,
                                "doc:y".parse()?,
                                Value::String("a".into()),
                                Cardinality::Many,
                            );
                            chain.push(mint_apart(&repo, operator, donor, rows).await?);
                        }
                        let owned: Vec<Changes> = own
                            .iter()
                            .map(|name| Ok(op(name).into_layer(OTHER.parse()?)))
                            .collect::<Result<_>>()?;
                        let follows = match std::env::var("FOLLOWS") {
                            Ok(_) if last == "none" => continue,
                            Ok(_) => Some(op(last).into_layer(OTHER.parse()?)),
                            Err(_) => None,
                        };
                        let case = format!(
                            "effect in layer {in_layer} first {first:?} own {own:?} last {last:?} at once {at_once}"
                        );
                        let read = zz_script(
                            &repo,
                            operator,
                            "read",
                            &chain,
                            &owned,
                            in_layer,
                            &on,
                            None,
                            at_once,
                            follows.as_ref(),
                        )
                        .await;
                        let (want, held, _) = match read {
                            Ok(read) => read,
                            Err(error) => {
                                println!("ZR {case} read: {error:.200}");
                                continue;
                            }
                        };
                        println!("ZW {case}: {want:?}");
                        match zz_script(
                            &repo,
                            operator,
                            "away",
                            &chain,
                            &owned,
                            in_layer,
                            &on,
                            Some(&held),
                            at_once,
                            follows.as_ref(),
                        )
                        .await
                        {
                            Ok((got, _, failed)) => {
                                if failed == 0 {
                                    unread += 1;
                                }
                                if got != want {
                                    bad += 1;
                                    println!(
                                        "ZD {case} failed {failed}: read {want:?} away {got:?}"
                                    );
                                }
                            }
                            Err(error) => println!("ZE {case}: {error:.300}"),
                        }
                    }
                }
            }
        }
    }
    println!("ZZ run {run} differ {bad} nothing unread {unread}");
    Ok(())
}
