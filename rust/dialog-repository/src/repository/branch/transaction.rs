mod batch;
mod induce;
#[cfg(test)]
mod invariants;
#[cfg(test)]
mod later_links_tests;
#[cfg(test)]
mod later_session_tests;
#[cfg(test)]
mod layer_head_migration;
#[cfg(test)]
mod left_rule_migration;
#[cfg(test)]
mod migration;
#[cfg(test)]
mod oracle;
#[cfg(test)]
mod pick_migration;
#[cfg(test)]
mod quarantine;
#[cfg(test)]
mod refuse_tests;
#[cfg(test)]
mod sized_float_migration;
pub(crate) use induce::{
    ahead, caught_up, fetch_stretches, fetch_watched, induction_ignores, probe_lines,
};
mod query;
mod retractions;
mod succession;
mod transact;
mod withdraw;
pub(in crate::repository::branch) use batch::refuse_unwritable_value;
pub use batch::*;
use batch::{apply_shares, mint_link, retract_from_overlay};
pub use query::{TransactionQuery, TransactionSelectQuery};
pub use retractions::{Retraction, RetractionOutcome, Retractions};
pub(crate) use succession::ReadSettlement;
#[cfg(test)]
pub(crate) use succession::{settle, stored_claims};
pub use transact::Transact;
pub(crate) use withdraw::{concludes, installs_by};

use crate::Channel;
use crate::Moment;
use crate::origin_of;
use crate::placement::{Observed, channel_layer, is_layer, layer_type_attr, session_layer};
use crate::repository::branch::commit::{Minted, Outcome};
use crate::repository::branch::context::begin_successor;
use crate::repository::branch::session::Composite;
use crate::repository::source::{Live, View};
use crate::rules::{SharedRuleCache, TriggerFootprint, is_rule_attribute, on_attr, reads_attr};
pub(crate) use crate::stack::durable::DurableLayer;
use crate::stack::durable::{Durables, Pinned};
use crate::stack::layout::Layout;
use crate::stack::registry::Registry;
use crate::stack::subscribe::Scheduled;
use crate::{
    Branch, CommitError, Ephemeral, PublishError, RemoteSite, Report, Revision, Snapshot, Staged,
};
use dialog_capability::{Fork, Provider};
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Change, Changes, Entity, Statement, Value};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, OperatorExt as _};
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::blob::Size as BlobSize;
use dialog_effects::memory::{self, Edition, Publish, Resolve};
use dialog_search_tree::nodes;
use futures_util::future::join;
use std::collections::BTreeSet;
use std::sync::Arc;

/// A transaction on a line of the repository.
///
/// `L` is the [`Line`] the transaction runs on, and it decides what
/// committing does:
///
/// - `&`[`Branch`]: `.commit().perform(&env)` STAGES the batch. It mints
///   a revision on the branch's own origin — the successor edition of
///   the head, exactly what a published commit would mint — but the
///   branch head does not move and nothing becomes visible. The returned
///   [`TransactionBatch`] chains further commits and finally
///   [`publish`](TransactionBatch::publish)es the whole chain with one
///   head CAS. A one-shot writer commits and publishes in one step with
///   [`.commit().publish()`](TransactionCommit::publish).
/// - [`TransactionBatch`]: the same, extending the staged chain by one
///   more commit.
/// - `&`[`Snapshot`]: commits advance the snapshot in place, minted on
///   the snapshot's own lineage. Nothing publishes; a snapshot is a fork,
///   not a stage.
///
/// Created by [`Branch::transaction`], [`Snapshot::transaction`], or
/// [`TransactionBatch::transaction`]. Accumulates durable changes via
/// `.assert()` / `.retract()` and *transient* facts (commands) via
/// `.dispatch()`.
///
/// Transients are visible to every read through [`query`](Self::query)
/// and to inductive-rule bodies during commit-time induction, but they
/// never enter the durable batch: they live for exactly one induction
/// round and leave no trace in the committed tree.
///
/// # A transaction reads and commits against one revision
///
/// Opening a transaction pins its line at the head the line stands at
/// then ([`Line::pin`]). Every query of the transaction reads that
/// revision, however a commit through another handle of the branch
/// moves the head meanwhile, and the commit builds on it: a branch
/// transaction's publish CAS's the head cell against the version it
/// read when it opened, so a head that moved since is refused with
/// [`PublishError::VersionMismatch`](crate::PublishError::VersionMismatch)
/// rather than built over, and a snapshot transaction's advance is
/// refused the same way when a commit through the same handle moved
/// the snapshot. The caller opens a new transaction on the fresh head.
pub struct Transaction<L: Line> {
    line: L,
    /// The head the line stood at when the transaction opened: what
    /// its queries read and its commit builds on.
    pinned: L::Pin,
    /// The durable writes, held so reading them is a range read (see
    /// [`Staged`]); exported to a [`Changes`] batch once, at commit.
    pub(super) changes: Staged,
    transients: Staged,
    /// The stack this transaction commits through, if one: its layers,
    /// which its reads and its induction see, and which take the writes
    /// named for them.
    stack: Option<StackContext>,
    /// Where the commit puts what it found of the facts this transaction
    /// retracts, if asked ([`tell`](Self::tell)).
    tell: Option<Retractions>,
}

/// What a transaction through a [`Stack`](crate::Stack) carries: the
/// composite its reads and its induction see, the memory layers that
/// take their shares once the commit publishes, the durable layers whose
/// next trees its commit mints and points the primary at, and the
/// channels the publish lands what the transaction wrote into them in.
#[derive(Clone)]
pub(crate) struct StackContext {
    /// The primary's branch entity, whose `dialog.branch/revision` cell
    /// the stack reads in `session:` from the branch metadata.
    pub(crate) branch: Entity,
    /// The stack's own layer, `session:`, where it records the revisions
    /// of its layers.
    pub(crate) own: Ephemeral,
    /// Where the stack last recorded the primary.
    pub(crate) observed: Observed,
    pub(crate) composite: Composite,
    /// The stack's memory layers, its own first, as they stood when the
    /// transaction opened.
    pub(crate) memories: Vec<(Entity, Ephemeral)>,
    /// The stack's session layers and channels, by name: the publish
    /// creates the ones the transaction wrote into first.
    pub(crate) registry: Registry,
    /// The durable layers, each at the revision the primary pointed it
    /// at when the transaction opened.
    pub(crate) durables: Vec<DurableLayer>,
    /// The stack's durable layers, and where the transaction read them
    /// from: its commit refuses a primary other than the one the layers
    /// were read at, and its publish records where it left them.
    pub(crate) pinned: Pinned,
    pub(crate) state: Arc<Durables>,
    /// What each layer name of the stack stands for: the publish carries
    /// it to the head it leaves, with what the commit declared laid over
    /// it (see [`layout`](crate::stack::layout)).
    pub(crate) layout: Arc<Layout>,
    /// The stack's channels, the loopback first: the publish lands on
    /// each one's outside end what the transaction wrote into it, the
    /// commands it dispatched in the loopback's.
    pub(crate) channels: Vec<Channel>,
    /// What the outside ends of the channels other than the loopback
    /// sent, each named for its channel: stimulus of the first tick, read
    /// as rows of the channel, landing nowhere.
    pub(crate) received: Changes,
    /// The durable layers' pointer facts the stack itself writes into the
    /// primary beside the transaction's writes, as machinery: what a
    /// sync's merge of a layer two replicas moved names. Nothing an
    /// application or a rule writes may name a `dialog.` relation, so a
    /// pointer is never one of the transaction's own writes.
    pub(crate) pointers: Changes,
    /// Whether a sync commits, and nobody's write waits for it: what the sync
    /// brought by reference is asked for, for the rules to run over.
    pub(crate) syncing: bool,
    /// The stack's mark that a poll of its subscriptions is scheduled:
    /// set by a publish that moved the primary or wrote into a memory
    /// layer.
    pub(crate) scheduled: Arc<Scheduled>,
}

/// What a [`Transaction`] runs on: a `&`[`Branch`], a `&`[`Snapshot`]
/// or a [`TransactionBatch`]. Sealed; the three lines are the only ones.
///
/// Opening a transaction pins the line (see [`Transaction`]): the pin is
/// what the line has of a head that another handle can move. A branch's
/// is the revision in its head cell together with the cell version the
/// commit's CAS expects; a snapshot's is the revision it holds; a staged
/// chain is owned by its transaction, so nothing else can move it and it
/// pins nothing.
pub trait Line: sealed::Sealed {
    /// What the transaction holds of the line's head from open to
    /// commit.
    type Pin;

    /// Read the line's head now: the one read of it a transaction makes.
    fn pin(&self) -> Self::Pin;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for &crate::Branch {}
    impl Sealed for &crate::Snapshot {}
    impl Sealed for super::TransactionBatch {}
}

impl Line for &Branch {
    type Pin = Option<Edition<Revision>>;

    fn pin(&self) -> Self::Pin {
        // One read of the cell, so the revision built on and the version
        // the publish CAS's against name the same head.
        self.revision.edition()
    }
}

impl Line for &Snapshot {
    type Pin = Revision;

    fn pin(&self) -> Self::Pin {
        self.revision()
    }
}

impl Line for TransactionBatch {
    type Pin = ();

    fn pin(&self) -> Self::Pin {}
}

impl<L: Line> Transaction<L> {
    pub(crate) fn on(line: L) -> Self {
        let pinned = line.pin();
        Transaction {
            line,
            pinned,
            changes: Staged::default(),
            transients: Staged::default(),
            stack: None,
            tell: None,
        }
    }

    /// Commit through `stack`: induction reads its layers, and the
    /// writes placed outside the primary are handed back as the shares of
    /// its memory layers instead of landing in the tree.
    pub(crate) fn with_stack(mut self, stack: StackContext) -> Self {
        self.stack = Some(stack);
        self
    }

    /// Mark the rules this transaction writes as ones the line holds
    /// already, in the form an earlier release stored them: its commit is
    /// not refused for what they amount to together (see
    /// [`Staged::restates`]).
    pub(crate) fn restating(mut self) -> Self {
        self.changes.restate();
        self
    }

    /// Report into `report` what the commit could not check, each rule
    /// it set aside because its firings did not settle
    /// ([`Entry::Unsettled`](crate::Entry::Unsettled)), and each that left
    /// rows out for a value past a limit
    /// ([`Entry::RowsLeftOut`](crate::Entry::RowsLeftOut)). The commit of
    /// a rule judges it with the rules it may recur through, fetching
    /// those this replica does not hold. One that cannot be fetched now
    /// refuses nothing: the commit lands, and `report` holds
    /// [`Entry::RecursionUnchecked`](crate::Entry::RecursionUnchecked). It
    /// can be read once the commit returns.
    pub fn reporting(mut self, report: &Report) -> Self {
        self.changes.report_into(report.clone());
        self
    }

    /// Assert a claim into this transaction.
    pub fn assert<C: Statement>(mut self, claim: C) -> Self {
        self.changes.assert(claim);
        self
    }

    /// Retract a claim from this transaction.
    pub fn retract<C: Statement>(mut self, claim: C) -> Self {
        self.changes.retract(claim);
        self
    }

    /// Have the commit put in `retractions` which of the facts this
    /// transaction retracts it found stored, and which it did not: the
    /// commit reads each one to take it out, so this reads nothing more.
    /// What `retractions` held is dropped now, so a transaction built again
    /// for another try ([`Branch::transact`]) starts it afresh. A later
    /// transaction on the same chain is asked for itself, with a
    /// [`Retractions`] of its own.
    ///
    /// ```no_run
    /// # use dialog_repository::{Branch, Retractions};
    /// # use dialog_corpus::Changes;
    /// # async fn example<Env>(branch: &Branch, env: &Env, retract: Changes) -> anyhow::Result<()>
    /// # where Env: dialog_repository::StackEnv {
    /// let retractions = Retractions::new();
    /// branch
    ///     .transact(|transaction| {
    ///         let transaction = transaction.integrate(retract.clone()).tell(&retractions);
    ///         async move { Ok::<_, dialog_repository::CommitError>(transaction) }
    ///     })
    ///     .perform(env)
    ///     .await?;
    /// for retraction in retractions.take() {
    ///     if !retraction.held {
    ///         println!("{:?} was not stored", retraction.fact);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn tell(mut self, retractions: &Retractions) -> Self {
        retractions.take();
        self.tell = Some(retractions.clone());
        self
    }

    /// Dispatch a claim as a *transient* fact (a command): a write into
    /// [`channel:`](crate::CHANNEL), as `.at(channel_layer())` is.
    /// Visible to reads and to inductive-rule bodies during this commit
    /// as a row of `channel:`, seeding commit-time induction, but never
    /// committed to the branch.
    pub fn dispatch<C: Statement>(mut self, claim: C) -> Self {
        self.transients.assert(claim);
        self
    }

    /// Integrate an external [`Changes`] batch into this transaction.
    ///
    /// Each instruction is replayed as if it had been asserted or
    /// retracted on the transaction directly — `Assert` becomes an
    /// entry under its cardinality, `Retract` a retraction entry —
    /// and the batch's asset changes are staged on the transaction.
    /// Useful for callers that build a [`Changes`] independently
    /// (e.g. a reactor accumulating effect outputs across rounds) and
    /// need to merge it into a running transaction.
    pub fn integrate(mut self, changes: Changes) -> Self {
        self.changes.apply(changes);
        self
    }

    /// Whether nothing is written in this transaction yet: committed so, it
    /// makes no revision.
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty() && self.transients.is_empty()
    }

    /// Finalize the transaction into a commit command.
    ///
    /// `perform` first runs commit-time induction: the commit's delta
    /// (durable changes and dispatched transients alike) probes the
    /// `dialog.rule/on` trigger index, matching inductive rules fire
    /// against the transaction view, and their durable novelty folds
    /// into the commit while transient heads seed further rounds. Only
    /// then is the durable batch committed; transients are dropped,
    /// never written.
    pub fn commit(self) -> TransactionCommit<L> {
        TransactionCommit {
            line: self.line,
            pinned: self.pinned,
            changes: self.changes.clone(),
            transients: self.transients.export(),
            allow_empty: false,
            canonicalize: false,
            amend: false,
            stack: self.stack,
            tell: self.tell,
        }
    }
}

impl<L: Line> Transaction<L> {
    /// The staged layers [`Transaction::query`] reads over the line:
    /// the durable writes, then the transients, read as rows of
    /// [`channel:`](crate::CHANNEL). Shared, not copied.
    fn layers(&self) -> Vec<Staged> {
        self.layers_over(&mut Composite::default())
    }

    /// [`layers`](Self::layers), read over `composite`: a share of a
    /// layer it holds is read as the layer with the share applied
    /// instead (see [`Composite::absorb`]), as the publish lands it and
    /// as a round of induction reads it.
    fn layers_over(&self, composite: &mut Composite) -> Vec<Staged> {
        let mut layers: Vec<Staged> = Vec::with_capacity(2);
        if !self.changes.is_empty() {
            layers.push(self.changes.clone());
        }
        if !self.transients.is_empty() {
            layers.push(self.transients.clone().in_layer(channel_layer()));
        }
        // Each other share is read as the layer it is written into; one
        // into a name that is no layer reads as nothing, as it lands
        // nowhere.
        for (layer, share) in self.changes.shares() {
            if !is_layer(layer) {
                continue;
            }
            // One whose retractions are not named is applied once the
            // read has named the facts they take.
            let named = share.cells_retracted_through().is_empty();
            if !named || !composite.absorb(layer, share, Moment::PENDING) {
                layers.push(Staged::from(share.clone()).in_layer(layer.clone()));
            }
        }
        layers
    }
}

impl Transaction<&Branch> {
    /// Run queries against this transaction's "as-if committed" view of
    /// the branch, at the revision the transaction opened at.
    ///
    /// Pending asserts and retracts are surfaced through a
    /// [`TransactionQuery`] handle — assertions show up alongside the
    /// stored facts; retractions tombstone matching facts in the stored
    /// stream before the merge. Dispatched transients are part of the
    /// view too. The transaction itself stays open and committable.
    pub fn query(&self) -> TransactionQuery<'_> {
        let mut composite = match &self.stack {
            Some(stack) => stack.composite.clone(),
            // Over no stack, a share of `session:` is read as the
            // branch's session overlay with it applied, as the publish
            // lands it there. A transaction with none reads the line as
            // it always did.
            None if self
                .changes
                .shares()
                .iter()
                .any(|(layer, _)| *layer == session_layer()) =>
            {
                Composite::of(self.view().to_source())
            }
            None => return TransactionQuery::new(self.view(), self.layers()),
        };
        let layers = self.layers_over(&mut composite);
        TransactionQuery::new(self.view(), layers).over(composite)
    }

    /// Read ahead what the commit of this transaction reads whatever it
    /// writes: which relations the stored rules watch and read, in the
    /// primary and in each durable layer, and, atop a head another branch or
    /// another issuer minted, what that head counts of this one's own. The
    /// commit does not wait for it again, and where an earlier commit left it
    /// for this head nothing is read. A failure is left for the commit to say.
    pub async fn read_ahead<Env>(&self, env: &Env)
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let composite = self.stack.as_ref().map(|stack| &stack.composite);
        let count = async {
            let Some(head) = self.pinned.as_ref().map(|edition| &edition.content) else {
                return;
            };
            let Ok(operator) = Identify.perform(env).await else {
                return;
            };
            let (_, origin) = self
                .line
                .commit_identity(operator.profile(), &operator.did());
            let (contexts, subject) = (self.line.contexts(), self.line.subject());
            begin_successor(head, &origin, &contexts, &subject, &crate::erased(env)).await;
        };
        join(ahead(self.view(), composite, env), count).await;
    }

    /// The branch at the revision this transaction pinned.
    pub(crate) fn view(&self) -> View<'_> {
        View::at(
            Live::Branch(self.line),
            self.pinned.as_ref().map(|edition| &edition.content),
        )
    }
}

impl Transaction<&Snapshot> {
    /// Run queries against this transaction's "as-if committed" view of
    /// the snapshot, at the revision the transaction opened at. See
    /// [`Transaction::<&Branch>::query`].
    pub fn query(&self) -> TransactionQuery<'_> {
        let view = View::at(Live::Snapshot(self.line), Some(&self.pinned));
        // A share of `session:` is read as the snapshot's overlay with it
        // applied, as the commit lands it there.
        if !self
            .changes
            .shares()
            .iter()
            .any(|(layer, _)| *layer == session_layer())
        {
            return TransactionQuery::new(view, self.layers());
        }
        let mut composite = Composite::of(view.to_source());
        let layers = self.layers_over(&mut composite);
        TransactionQuery::new(view, layers).over(composite)
    }
}

impl Branch {
    /// Start a transaction on this branch.
    ///
    /// Use `.assert()` and `.retract()` to accumulate changes, then
    /// either `.commit().publish().perform(&env)` to commit and publish
    /// in one step, or `.commit().perform(&env)` to stage a
    /// [`TransactionBatch`] that chains further commits before one
    /// atomic publish.
    pub fn transaction(&self) -> Transaction<&Branch> {
        Transaction::on(self)
    }
}

impl Snapshot {
    /// Start a transaction on this snapshot: the same [`Transaction`]
    /// a branch runs, committing through [`Snapshot::commit`].
    ///
    /// Use `.assert()` and `.retract()` to accumulate changes, then
    /// `.commit().perform(&env)` to apply them; the snapshot advances to
    /// the revision `perform` returns. The transaction reads and builds
    /// on the revision the snapshot holds now (see [`Transaction`]).
    /// Clone first to keep the view you have.
    pub fn transaction(&self) -> Transaction<&Snapshot> {
        Transaction::on(self)
    }
}

/// Command committing a [`Transaction`]: runs commit-time induction
/// over the transaction's delta, then mints the settled durable batch
/// on the line.
///
/// What `perform` returns follows the line — see [`Transaction`]. The
/// builder mirrors [`Commit`](crate::Commit)'s surface
/// ([`allow_empty`](Self::allow_empty) /
/// [`canonicalize`](Self::canonicalize)); the difference is the
/// induction step in front and that transients never reach the
/// durable batch.
pub struct TransactionCommit<L: Line> {
    pub(super) line: L,
    pub(super) pinned: L::Pin,
    pub(super) changes: Staged,
    pub(super) transients: Changes,
    pub(super) allow_empty: bool,
    pub(super) canonicalize: bool,
    pub(super) amend: bool,
    pub(super) stack: Option<StackContext>,
    pub(super) tell: Option<Retractions>,
}

impl<L: Line> TransactionCommit<L> {
    /// Mint a revision even when the settled change batch leaves the
    /// indexes untouched. See [`Commit::allow_empty`](crate::Commit::allow_empty).
    pub fn allow_empty(mut self) -> Self {
        self.allow_empty = true;
        self
    }

    /// Flush write buffers to the leaves before publishing. See
    /// [`Commit::canonicalize`](crate::Commit::canonicalize).
    pub fn canonicalize(mut self) -> Self {
        self.canonicalize = true;
        self
    }
}

impl TransactionCommit<&Snapshot> {
    /// Run induction, then execute the commit, advancing the snapshot to
    /// the returned [`Revision`] (or returning the unchanged head when
    /// the settled batch is a no-op).
    pub async fn perform<Env>(self, env: &Env) -> Result<Revision, CommitError>
    where
        Env: Provider<BlobSize>
            + Provider<BlobImport>
            + Provider<Get>
            + Provider<BlobRead>
            + Provider<Put>
            + Provider<Import>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<Resolve>
            + Provider<Publish>
            + Provider<Identify>
            + Provider<Attest>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let snapshot = self.line;
        // The revision the transaction opened at: what it read, and
        // what the commit builds on. A commit through the same handle
        // since has moved the snapshot past it, and the advance below
        // would refuse to build over that commit: refuse now, with the
        // same answer, before settling and inducing.
        let previous = self.pinned;
        if snapshot.revision() != previous {
            return Err(PublishError::VersionMismatch {
                expected: Some(memory::Version::from(previous.tree.hash())),
                current: memory::Current::Unknown,
            }
            .into());
        }
        // A snapshot holds what a branch alone does: the primary, its
        // overlay as `session:` and the loopback `channel:`. The link is
        // minted as a branch's is: a write the commit stages into
        // `session:` lands in the snapshot's overlay once the commit has
        // landed, one into any other layer is refused with
        // `UnboundLayer`, nothing written, and what a rule derives into
        // one is set aside and reported in `session:`.
        let overlay = snapshot.overlay().clone();
        // The line the commit mints on is inherited from the snapshot's
        // earlier commits, or allocated now for its first: random rather
        // than derived, because two clones of one base must not share
        // it. The advance refuses a head that moved since the
        // transaction opened, whichever line it was minted on.
        let lineage = match snapshot.head().1 {
            Some(lineage) => lineage,
            None => Entity::new()?,
        };
        // A snapshot commit reports only its revision: the transients
        // induction emitted surface on a staged
        // [`TransactionBatch::induced`] alone.
        let (outcome, _, ticks, _, _, _, _, _, retractions) = Box::pin(mint_link(
            View::at(Live::Snapshot(snapshot), Some(&previous)),
            |_, issuer| (lineage.clone(), origin_of(&lineage, issuer)),
            self.changes,
            self.transients,
            self.allow_empty,
            self.canonicalize,
            None,
            None,
            Vec::new(),
            &[],
            self.tell,
            None,
            env,
        ))
        .await?;
        let revision = match outcome {
            Outcome::Unchanged(revision) => revision,
            Outcome::Minted(minted) => {
                let Minted {
                    revision,
                    record,
                    context,
                    replaced: _,
                } = *minted;
                snapshot.advance(&previous, revision.clone(), lineage)?;
                // Seed the memos once the head has moved: the next
                // commit's skip-table walk starts at this record, and the
                // context memo answers the successor's context without
                // an ancestry walk.
                let version = revision.version();
                snapshot.caches().records.insert(version, record);
                if let Some(context) = context {
                    snapshot.caches().contexts.insert(version, context);
                }
                revision
            }
        };
        // The commit has landed, and a landed commit is never reported as
        // failed: its writes into `session:` and the report of what it set
        // aside land in the overlay now, tick by tick. Applying them, which
        // writes no asset and no layer declaration (both were refused or
        // set aside before the mint), cannot fail today; were it to, the
        // failure is logged and the revision returned.
        let landed = retract_from_overlay(&overlay, retractions).and_then(|()| {
            let commit = [ticks.len()];
            apply_shares(&[(session_layer(), overlay)], None, ticks, &commit)
        });
        if let Err(error) = landed {
            tracing::warn!(%error, "a snapshot commit's session writes were not applied");
        }
        Ok(revision)
    }
}

/// What a settled change batch writes of the machinery under `dialog.`,
/// found in one pass over it.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Machinery {
    /// Whether it touches the trigger structures, i.e. asserts or
    /// retracts `dialog.rule/on` or `dialog.rule/reads` facts.
    pub(crate) triggers: bool,
    /// Whether it writes a rule fact ([`is_rule_attribute`]): when it
    /// does not, the tree it commits holds the rule facts of the tree it
    /// was committed onto, which carries its rules root to the new head
    /// (see [`RuleCache::rules_root`]).
    ///
    /// [`RuleCache::rules_root`]: crate::RuleCache
    pub(crate) rules: bool,
    /// Whether it writes a layer declaration, `dialog.layer/type`: a
    /// stack it is committed through lays it over what its layer names
    /// stand for once the publish has won (see
    /// [`layout`](crate::stack::layout)).
    pub(crate) declarations: bool,
}

/// What `changes`, a settled change batch, writes of the machinery
/// (see [`Machinery`]): one pass over it, the one the rule probes made,
/// which looks no further than the prefix of an attribute outside
/// `dialog.`.
pub(crate) fn machinery(changes: &Changes) -> Machinery {
    let mut found = Machinery::default();
    let (on, reads, declaration) = (on_attr(), reads_attr(), layer_type_attr());
    for (_, attribute, _) in changes.iter() {
        if !attribute.as_str().starts_with("dialog.") {
            continue;
        }
        found.triggers |= *attribute == on || *attribute == reads;
        found.rules |= is_rule_attribute(attribute);
        found.declarations |= *attribute == declaration;
    }
    found
}

/// What `changes`, a settled change batch, files rules under, which the
/// trigger footprint gains by it. `None` where it withdraws a rule: another
/// may be filed there still.
pub(crate) fn filed(changes: &Changes) -> Option<TriggerFootprint> {
    let (on, reads) = (on_attr(), reads_attr());
    let mut filed = TriggerFootprint::default();
    for (_, the, change) in changes.iter() {
        let keys = match the {
            the if *the == on => &mut filed.on,
            the if *the == reads => &mut filed.reads,
            _ => continue,
        };
        match change {
            Change::Assert(Value::Entity(key), _) => keys.insert(key.clone()),
            _ => return None,
        };
    }
    Some(filed)
}

/// Carry the trigger footprint cached at `previous` forward to
/// `revision`, with what the commit files rules under added.
///
/// The footprint is a pure function of the committed `dialog.rule/on`
/// and `dialog.rule/reads` facts, so a commit that withdraws none of them
/// (checked after induction, which may fold rule installs into the batch)
/// tells the one at the head it minted. Without this every
/// commit advances the head past the cache's key and the steady-state
/// commit re-pays both footprint range scans. Where it files none either, so
/// do the rules read under each key.
pub(crate) fn carry_footprint(
    cache: &SharedRuleCache,
    previous: Option<&Revision>,
    revision: &Revision,
    filed: TriggerFootprint,
) {
    if let Some(previous) = previous
        && filed.on.is_empty()
        && filed.reads.is_empty()
    {
        return cache.carry_filed(previous, revision.clone());
    }
    let footprint = match previous {
        // A genesis commit sees an empty line: no committed rules
        // exist, so the empty footprint is exact.
        None => Some(Arc::default()),
        Some(previous) => cache.footprint(previous),
    };
    let Some(mut footprint) = footprint else {
        return;
    };
    // Shared with the head built on, unless a key is new to it.
    if !filed.on.is_subset(&footprint.on) || !filed.reads.is_subset(&footprint.reads) {
        let gains = Arc::make_mut(&mut footprint);
        gains.on.extend(filed.on);
        gains.reads.extend(filed.reads);
    }
    cache.record_footprint(revision.clone(), footprint);
}

/// Carry the revoked identifiers cached at `previous` forward to
/// `revision`, with `revoked`, the identifiers the commit revokes, added.
/// The set is a superset filter: a declaration or a withdrawal removes a
/// revocation and nothing here, which is safe, as dispatch confirms an
/// identifier the set holds with an exact probe before it calls an effect
/// dormant. So the cost of a commit stays flat in the revocations a
/// branch holds: no commit rescans them. The same set is shared when the
/// commit revokes nothing new.
pub(crate) fn carry_revocations<'a>(
    cache: &SharedRuleCache,
    previous: Option<&Revision>,
    revision: &Revision,
    revoked: impl Iterator<Item = &'a str>,
) {
    let held: Option<Arc<BTreeSet<String>>> = match previous {
        None => Some(Arc::default()),
        Some(previous) => cache.revocations(previous),
    };
    let Some(mut held) = held else {
        return;
    };
    for identifier in revoked {
        if !held.contains(identifier) {
            Arc::make_mut(&mut held).insert(identifier.to_owned());
        }
    }
    cache.record_revocations(revision.clone(), held);
}

impl Branch {
    /// Run commit-time induction with no changes of this transaction's
    /// own: catches inductive rules up over `(watermark, head]` — the
    /// facts that entered the branch through pulls, raw commits, or a
    /// crash-interrupted instant — and commits whatever durable
    /// novelty they derive. A no-op (returning the unchanged head)
    /// when the watermark is already at the head or the lag fires
    /// nothing.
    ///
    /// This is the explicit post-pull instant: call it after
    /// [`pull`](Self::pull) to let level-triggered rules enforce
    /// themselves over the merged-in facts.
    pub async fn induce<Env>(&self, env: &Env) -> Result<Revision, CommitError>
    where
        Env: Provider<BlobSize>
            + Provider<BlobImport>
            + Provider<Get>
            + Provider<BlobRead>
            + Provider<Put>
            + Provider<Import>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<Resolve>
            + Provider<Publish>
            + Provider<Identify>
            + Provider<Attest>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        // Its rules run over the head: one that lost the race runs them
        // again over the head that won.
        Box::pin(
            self.transact(|transaction| async move { Ok::<_, CommitError>(transaction) })
                .perform(env),
        )
        .await
    }
}
