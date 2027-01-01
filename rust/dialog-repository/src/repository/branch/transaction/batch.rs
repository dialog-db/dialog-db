//! Staged transaction chains: commit without publishing, publish once.
//!
//! A commit on a branch transaction does NOT move the branch head.
//! It mints the revision — on the branch's own origin, at the successor
//! edition, byte-identical to what a published commit would mint — and
//! hands back a [`TransactionBatch`] holding the staged chain. Further
//! transactions extend the chain; [`TransactionBatch::publish`] moves
//! the branch head to the chain tip with one CAS, making every staged
//! commit visible atomically, at exactly the versions minted.
//!
//! This is what lets a writer record a fact naming its own commit
//! without prediction or a second published commit: commit once, read
//! the minted [`Version`] off the batch, assert it in the next commit
//! on the same chain, publish. Either both commits become visible or
//! neither does.
//!
//! A batch that loses the publish CAS (the head moved: a pull, another
//! writer) is stale wholesale — its editions are taken. Recovery is to
//! re-run the transaction against the fresh head, minting fresh
//! versions; nothing staged is ever rewritten.

use super::induce::{
    Firing, Induction, Reads, Replacing, RuleEnv, Run, Writes, arrivals, awaits_migration, induce,
    read_triggers, unmigrated, withdrew,
};
use super::retractions::{Asked, Retractions};
use super::succession;
use super::withdraw;
use super::{
    Line, Machinery, Transaction, TransactionCommit, carry_footprint, carry_revocations, filed,
    machinery,
};
use crate::Channel;
use crate::Ephemeral;
use crate::EphemeralRevision;
use crate::Moment;
use crate::placement::{
    Observed, Recorded, Scheme, channel_layer, discovered, is_channel, is_discovery, is_session,
    memory_layer, refuse_layered_declarations, refuse_unbuildable_layers, session_layer,
    take_dispatched, writes_pointer,
};
use crate::report::Entry;
use crate::repository::archive::erased;
use crate::repository::branch::asset::store_assets;
use crate::repository::branch::attributes::Declarations;
use crate::repository::branch::commit::{Amended, Mint, Minted, Outcome, read_where_it_writes};
use crate::repository::branch::induction::{
    Alone, Before, CellBeside, NameHead, Outstanding, OwedCell,
};
use crate::repository::branch::migrate::{Came, Unsent, came_since, has_moved, unsent};
use crate::repository::branch::resolve_readable;
use crate::repository::branch::session::{Composite, Erased, QueryEnv, leaves, shared_metadata};
use crate::repository::branch::shown::Shown;
use crate::repository::branch::transaction::{DurableLayer, StackContext};
use crate::repository::branch::upstream::Bases;
use crate::repository::fetch::alongside;
use crate::repository::source::{Caches, Live, View};
use crate::rules::error::{
    Held, RuleError, refuse_invalid_rules, refuse_laid_facts, refuse_reserved_shares,
    set_aside_report,
};
use crate::rules::graph::{RuleEdit, RuleGraph, may_be_refused};
use crate::rules::syntax::refuse_joint;
use crate::rules::{TriggerFootprint, is_noted_attribute, source_attr};
use crate::stack::durable::{
    Durables, Finds, Lacked, Left, Local, Pointed, Stood, Unread, cell, corrupt, elected, judge,
    merge_claims, note_rules, point, read_failure,
};
use crate::stack::layout::{Written, declared_in};
use crate::stack::registry::{Registry, record as discovery};
use crate::untyped::Untyped;
use crate::{
    Branch, Cell, Checkpoint, CommitError, PublishError, QueryLayer, RemoteSite, Revision, Routes,
    SelectQuery, Snapshot, SnapshotClaims, Staged, TransactionQuery, TreeEnv, TreeReference,
    origin_of,
};
use dialog_capability::history::Origin;
use dialog_capability::{Capability, Did, Fork, Provider};
use dialog_common::time::{Duration, sleep};
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::Instruction;
use dialog_corpus::history::{
    CausalityCache, Context, ContextCache, RecordCache, RevisionRecord, Version,
};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::tree::{Replaced, WriteScope};
use dialog_corpus::{
    Change, Changes, DialogCorpusError, Entity, Fact, Relation as CorpusRelation, Select, Selector,
    Statement, Update as _, Value,
};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, Operator, OperatorExt as _};
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::blob::Size as BlobSize;
use dialog_effects::memory::{Current, Publish, Resolve, Version as MemoryVersion};
use dialog_query::query::Application;
use dialog_query::query::Output as _;
use dialog_query::rule::statement::operator_attr;
use dialog_query::{AttributeQuery, Cardinality, DeductiveRule, Relation, Term};
use dialog_search_tree::Cache;
use dialog_search_tree::nodes;
use futures_util::future::{Either, FusedFuture, OptionFuture, join, select, try_join3};
use futures_util::{FutureExt as _, StreamExt as _, TryFutureExt as _, stream};
use std::collections::{BTreeMap, BTreeSet};
use std::iter::once;
use std::iter::repeat_n;
use std::mem::take;
use std::pin::pin;
use std::slice::from_ref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

/// A staged chain of commits on a branch: minted, persisted, invisible.
///
/// Produced by committing a branch [`Transaction`] (or another link on
/// the same batch). Every staged commit is a real revision on the
/// branch's OWN origin — the successor edition of the head the chain
/// builds on — so [`version`](Self::version) reports exactly what
/// [`publish`](Self::publish) makes visible, synchronously and without
/// prediction. Until publish, the branch head does not move: staged
/// blocks persist to the shared archive (unreachable garbage if the
/// batch is dropped), but no head cell, watermark, or shared memo
/// changes.
///
/// Reads through [`claims`](Self::claims) / [`select`](Self::select) /
/// [`query`](Self::query) serve the staged state.
///
/// Publish CAS's the branch head from the head the chain was staged
/// from to the chain tip. If the head moved in between, publish fails
/// with [`PublishError::VersionMismatch`] and the whole batch is stale:
/// its editions now belong to whatever advanced the head. Recovery is
/// to re-run the transaction on the fresh head — versions come out
/// fresh, which is why a fact citing a staged version must ride the
/// same batch as the commit it cites.
#[must_use = "staged commits are invisible until .publish().perform(&env) moves the branch head"]
pub struct TransactionBatch {
    /// The staged view: reads serve the chain tip, and commits mint on
    /// the branch's own line (see `Snapshot::staged`). Carries the
    /// version-keyed memos (records, contexts, causality) batch-locally:
    /// a dropped batch's versions can be re-minted with different
    /// content by the retry, so nothing keyed by them may leak into the
    /// branch's shared memos before the publish CAS settles who owns
    /// them. Content-keyed caches (nodes, spills, rules, plans, spine)
    /// are shared with the branch.
    snapshot: Snapshot,
    /// The branch head cell as checkpointed when staging began; publish
    /// CAS's the chain tip against it.
    head: Checkpoint<Revision>,
    /// The same cell, for the empty-chain staleness re-check.
    cell: Cell<Revision>,
    /// What the head and the layers' shares are shown under at publish.
    shown: Shown,
    /// The cell version staging began at, compared on an empty-chain
    /// publish.
    base_version: Option<MemoryVersion>,
    /// The branch's induction watermark cell, advanced at publish (every
    /// staged commit induced, so the published head is fully induced).
    induction: Cell<Revision>,
    /// What the inductive rules owe the durable layers, and what the first
    /// link found them to owe: the links after it build on a staged head,
    /// where nothing arrives.
    owed: OwedCell,
    owing: Outstanding,
    /// The branch's bases cell, which keeps the records of dropped merges.
    bases: Cell<Bases>,
    /// The staged links in chain order, for seeding the branch's
    /// verified-record memo once the head has actually advanced.
    chain: Vec<(Version, RevisionRecord)>,
    /// The chain tip's causal context, for the branch's context memo.
    context: Option<Arc<Context>>,
    /// What the chain tip replaced, for a link that amends it.
    replaced: Replaced,
    /// The branch's shared memos, seeded at publish.
    records: RecordCache,
    contexts: ContextCache,
    /// The transients rule heads emitted while inducing the staged
    /// links, across every round of every link. See
    /// [`induced`](Self::induced).
    induced: Changes,
    /// The writes of this chain placed outside the primary, tick by
    /// tick in the order the ticks ran, each tick's by the layer each is
    /// placed on, as a stack routes them: what its memory layers take
    /// once the chain publishes, one instant per tick that wrote a layer.
    /// Empty for a chain committed on the branch alone.
    shares: Vec<Vec<(Entity, Changes)>>,
    /// How many ticks of [`shares`](Self::shares) each commit of this
    /// chain wrote, in order: a commit's ticks are written at one time.
    commits: Vec<usize>,
    /// The stack's memory layers, by name, that take the shares.
    memories: Vec<(Entity, Ephemeral)>,
    /// The branch's session overlay, and the facts the staged links
    /// retract that only it holds: retracted from it once the publish
    /// lands, so what a transaction read is what its publish leaves.
    overlay: Ephemeral,
    overlay_retractions: Vec<Withdrawn>,
    /// The session overlay as the links so far leave it, once one moved it.
    moved: Moved,
    /// The stack the chain was committed through, as its last link read
    /// it. [`transaction`](Self::transaction) carries it to where the
    /// chain leaves the layers and hands it to the next link; the publish
    /// lands in it what the chain wrote. `None` for a chain committed on
    /// the branch alone.
    stack: Option<StackContext>,
    /// The tree of the head the chain was built on: where the stack's
    /// layers were read, and where its layer names were resolved.
    base: Option<TreeReference>,
    /// How many ticks of [`shares`](Self::shares) the memory layers of
    /// [`stack`](Self::stack) hold.
    absorbed: usize,
    /// What the last link through a stack dispatched and its rules wrote
    /// into the channels, which the publish of the chain that far would
    /// land on them: read by [`transaction`](Self::transaction) alone.
    /// `None` after the first link, whose it is all of
    /// [`dispatched`](Self::dispatched) and [`induced`](Self::induced).
    landing: Option<Changes>,
    /// Where this chain left the stack's durable layers it moved, by
    /// layer: the revision each layer's writes left it at, or the one a
    /// pointer the chain wrote itself names (`None`: pointed nowhere),
    /// which the chain's primary commit points at. Nothing publishes
    /// them: the primary's publish is the layers' too.
    durables: Vec<Stood>,
    /// The commands the chain's transactions dispatched themselves, the
    /// writes into `channel:` among them, and their writes into the
    /// other channels, named for each: with [`induced`](Self::induced),
    /// what the publish lands on the stack's channels.
    dispatched: Changes,
    /// How many ticks the chain's links ran, every link's induction
    /// rounds summed.
    ticks: u32,
    /// The layer declarations the chain's commits wrote into the primary,
    /// in the order they wrote them: once the publish has won, laid over
    /// what the stack's layer names stand for (see
    /// [`layout`](crate::stack::layout)).
    declared: Vec<Written>,
    /// What a migration this chain is holds until it runs its rules.
    pub(crate) migrating: Option<Box<Migrating>>,
}

/// What the links of a migration leave for its last one.
#[derive(Clone, Default)]
pub(crate) struct Migrating {
    /// Whether this replica's rules last ran on the release before this one.
    pub(crate) needed: bool,
    /// Whether the head it goes on from asks for a migration by itself, and not
    /// only the mark of where this replica's rules last ran.
    pub(crate) behind: bool,
    /// Whether its links are minted on a line used once, so that they can be
    /// pushed before the branch has them.
    pub(crate) ahead: bool,
    /// The branch, by name, where it has a remote that this is to be pushed to
    /// before the branch goes forward.
    pub(crate) shared: Option<String>,
    /// Where they did.
    pub(crate) mark: Option<Revision>,
    /// What arrived in the primary since they did.
    pub(crate) arrived: Vec<Instruction>,
    /// The history of that, where a migration may have to settle it.
    pub(crate) records: Vec<Came>,
    /// The writer this device is, where it minted the head, over what came:
    /// then what it wrote before may be unknown to whoever wrote that. A head
    /// it took as it came knows all of it.
    pub(crate) merged: Option<Origin>,
    /// What this device had written, or had from others, that whoever wrote
    /// what came last had not seen. `None` where that is not known.
    pub(crate) unsent: Option<Vec<Unsent>>,
    /// The rules that came since they did and that never ran here.
    pub(crate) unrun: Replacing,
    /// The cells the links wrote.
    pub(crate) touched: BTreeSet<(CorpusRelation, Entity)>,
    /// What a concept or an attribute was called, and is now, as the
    /// application says.
    pub(crate) renamed: Vec<(Entity, Entity)>,
    /// What the application writes under another name by itself: the name it
    /// had, and the one it has now.
    pub(crate) carries: BTreeSet<(Entity, Entity)>,
    /// The rules the application withdraws by itself, and what it installs for
    /// each.
    pub(crate) replaces: BTreeSet<(Entity, Entity)>,
    /// What the next link runs the rules over.
    pub(crate) runs: Option<(Vec<Instruction>, Replacing)>,
    /// What was set aside as they ran: each rule, and why.
    pub(crate) aside: BTreeSet<(Entity, String)>,
}

impl TransactionBatch {
    /// A migration of `branch`, with nothing in it yet: `None` where the
    /// branch has no head. No rule runs in its links, and they are minted on
    /// `line`, or on the branch's own.
    pub(crate) async fn migrating<Env>(
        branch: &Branch,
        line: Option<Entity>,
        env: &Env,
    ) -> Result<Option<Self>, CommitError>
    where
        Env: RuleEnv + Provider<Identify>,
    {
        let Some(pinned) = branch.revision.edition() else {
            return Ok(None);
        };
        let version = pinned.version.clone();
        let tip = pinned.content;
        let view = View::at(Live::Branch(branch), Some(&tip));
        let composite = Composite::of(view.to_source());
        let declarations = Declarations::none();
        let nothing = Changes::new();
        let reads = Reads {
            composite: &composite,
            durables: &[],
            stacked: false,
            state: None,
            asleep: &[],
            withdrew: &[],
            declarations: &declarations,
            sent: &nothing,
            restates: true,
            report: None,
            firing: Firing::Lag,
        };
        let mark = branch
            .owed()
            .beside(branch.induction_cell(), Some(&tip), env);
        let mark = mark.await?.map(|(mark, _)| mark);
        let needed = awaits_migration(branch, mark.as_ref(), &tip);
        let behind = awaits_migration(branch, Some(&tip), &tip);
        let authority = Identify.perform(env).await?;
        let (own, origin) = branch.commit_identity(authority.profile(), &authority.did());
        // The branch's writer, whatever line the links are minted on: it made
        // the merge a pull left.
        let merged = (tip.origin() == origin).then_some(origin);
        let ahead = line.is_some();
        let line = line.unwrap_or(own);
        // Read beside what arrived, so that nothing waits for it alone.
        let records = async {
            match &mark {
                Some(mark) if merged.is_some() || has_moved(mark) => {
                    Box::pin(came_since(&branch.subject(), mark, &tip, erased(env))).await
                }
                _ => Ok(Vec::new()),
            }
        };
        let nothing = Changes::new();
        let arrived = arrivals(&view, reads, &nothing, true, env);
        let unsent = unsent(branch, &tip, merged, erased(env));
        let (arrived, records, unsent) = try_join3(arrived, records, unsent).await?;
        let mut owing = arrived.owing;
        // A head a migration landed is one the rules ran up to, though the
        // process ends before the mark says so.
        owing.woke = true;
        let entries = branch.caches().limits.entry_capacity();
        let caches = Caches {
            causality: CausalityCache::deferred(entries),
            contexts: ContextCache::deferred(entries),
            records: Cache::deferred(entries),
            ..branch.caches()
        };
        let overlay = branch.overlay().clone();
        let root = tip.tree.clone();
        Ok(Some(TransactionBatch {
            snapshot: Snapshot::staged(branch.subject(), tip.clone(), caches, line).migrating(),
            head: branch.revision.checkpoint_at(Some(version.clone())),
            cell: branch.revision.clone(),
            shown: branch.shown().clone(),
            base_version: Some(version),
            induction: branch.induction_cell().clone(),
            owed: branch.owed().clone(),
            owing,
            bases: branch.bases().clone(),
            chain: Vec::new(),
            context: None,
            replaced: Replaced::default(),
            records: branch.records(),
            contexts: branch.contexts(),
            induced: Changes::new(),
            commits: Vec::new(),
            shares: Vec::new(),
            memories: vec![(session_layer(), overlay.clone())],
            overlay,
            overlay_retractions: Vec::new(),
            moved: Moved::default(),
            stack: None,
            base: Some(root),
            absorbed: 0,
            landing: None,
            durables: Vec::new(),
            dispatched: Changes::new(),
            ticks: 0,
            declared: Vec::new(),
            migrating: Some(Box::new(Migrating {
                needed,
                behind,
                ahead,
                shared: None,
                mark,
                records,
                merged,
                unsent,
                arrived: arrived
                    .rows
                    .into_iter()
                    .filter(|(layer, _)| *layer == memory_layer())
                    .flat_map(|(_, rows)| rows)
                    .collect(),
                ..Migrating::default()
            })),
        }))
    }

    /// The staged view, for a migration to rewrite.
    pub(crate) fn staged_view(&self) -> &Snapshot {
        &self.snapshot
    }

    /// Take the commit a migration made on the staged view itself, at the
    /// tip, as a link of the chain.
    pub(crate) fn adopt(&mut self) {
        let version = self.snapshot.revision().version();
        let caches = self.snapshot.caches();
        if let Some(record) = caches.records.get_cached(&version) {
            self.context = None;
            self.chain.push((version, record.as_ref().clone()));
            self.commits.push(0);
        }
    }

    /// Whether it publishes to `branch`, through this handle or another.
    pub(crate) fn is_of(&self, branch: &Branch) -> bool {
        self.cell.is(&branch.revision)
    }

    /// Whether anything is staged.
    pub(crate) fn is_unchanged(&self) -> bool {
        self.chain.is_empty()
    }
}

/// Facts a link of a chain retracts from the session overlay.
struct Withdrawn {
    /// How many ticks of the chain's shares come before them: what those
    /// write into the session, these take out again.
    after: usize,
    facts: Vec<Fact>,
}

impl Withdrawn {
    /// `facts`, retracted after `after` ticks; none for no fact.
    fn after(after: usize, facts: Vec<Fact>) -> Option<Self> {
        (!facts.is_empty()).then_some(Self { after, facts })
    }
}

/// The branch's session overlay as the links of a chain leave it, and how
/// far along the chain it is: each link lands its own writes on it, so a
/// chain's length does not weigh on its links.
#[derive(Default)]
struct Moved {
    /// The branch's overlay at the revision it was copied at, with what the
    /// links did to it since. `None` while no link has moved it.
    overlay: Option<(EphemeralRevision, Ephemeral)>,
    /// How many of the chain's ticks are in it, and how many of its
    /// retractions.
    ticks: usize,
    withdrawn: usize,
    /// The commit the last of the ticks is of, how many ticks come before
    /// that commit's first, and the time its rows are written at: a link
    /// that amends it writes at that time too.
    commit: usize,
    before: usize,
    written: Option<Moment>,
}

impl Moved {
    /// The copy the links write on, made from `overlay` for the first.
    fn over(&mut self, overlay: &Ephemeral) -> &Ephemeral {
        let (_, moved) = self.overlay.get_or_insert_with(|| {
            let copy = overlay.extending(Changes::new());
            (copy.revision(), copy)
        });
        moved
    }

    /// The time the rows of the tick at `at` are written at, of commits
    /// that wrote as many ticks as `commits` says.
    fn written(&mut self, at: usize, commits: &[usize]) -> Moment {
        while let Some(ticks) = commits.get(self.commit)
            && at >= self.before + ticks
        {
            self.before += ticks;
            self.commit += 1;
            self.written = None;
        }
        *self.written.get_or_insert_with(Moment::next)
    }

    /// Land what the links of the chain did to the session since the last
    /// time, as [`land_chain`] does on the publish. `writes` says whether
    /// their writes into `session:` go to the branch's overlay.
    fn follow(
        &mut self,
        overlay: &Ephemeral,
        withdrawn: &[Withdrawn],
        ticks: &[Vec<(Entity, Changes)>],
        commits: &[usize],
        writes: bool,
    ) -> Result<(), CommitError> {
        let own = session_layer();
        loop {
            if let Some(gone) = withdrawn.get(self.withdrawn)
                && gone.after <= self.ticks
            {
                self.withdrawn += 1;
                retract_from_overlay(self.over(overlay), gone.facts.clone())?;
                continue;
            }
            let Some(shares) = ticks.get(self.ticks) else {
                return Ok(());
            };
            let written = self.written(self.ticks, commits);
            self.ticks += 1;
            for (_, share) in shares.iter().filter(|(layer, _)| writes && *layer == own) {
                self.over(overlay).apply_at(share.clone(), written)?;
            }
        }
    }
}

/// The facts `changes` retracts that `overlay` holds. A transaction's
/// read hides such a fact, and the commit's retraction of it lands
/// nothing in the tree, which never held it: the publish retracts it
/// from the overlay, so the overlay's row does not come back.
///
/// `changes` hold the facts each retraction takes
/// ([`name_retracted`](succession::name_retracted)): the overlay alone does
/// not say which value a read returns last.
fn overlay_retractions(changes: &Staged, overlay: &Ephemeral) -> Vec<Fact> {
    let mut retracted = Vec::new();
    if overlay.is_empty() {
        return retracted;
    }
    for (the, of, change) in changes.log() {
        let Change::Retract(value) = change else {
            continue;
        };
        let cell = Selector::new().the(the.clone()).of(of.clone());
        if !overlay.scan(&cell.is(value.clone())).is_empty() {
            retracted.push(Fact {
                the: the.clone(),
                of: of.clone(),
                is: value.clone(),
            });
        }
    }
    retracted
}

/// Retract `facts` from the session overlay, once the publish that
/// retracted them landed.
pub(super) fn retract_from_overlay(
    overlay: &Ephemeral,
    facts: Vec<Fact>,
) -> Result<(), CommitError> {
    if facts.is_empty() {
        return Ok(());
    }
    overlay.apply(retractions(facts.into_iter()))?;
    Ok(())
}

/// The retraction of each of `facts`.
fn retractions(facts: impl Iterator<Item = Fact>) -> Changes {
    let mut changes = Changes::new();
    for fact in facts {
        changes.dissociate(fact.the, fact.of, fact.is);
    }
    changes
}

impl TransactionBatch {
    /// The [`Version`] of the chain tip — for a batch with staged
    /// commits, the version the latest one minted, which is exactly the
    /// version [`publish`](Self::publish) makes visible. A batch whose
    /// commits were all no-ops reports the version of the head it was
    /// staged from.
    ///
    /// This is authoritative, not predicted: the commit that minted it
    /// has already happened. A writer that wants a fact naming its own
    /// commit stages the commit, reads this, and asserts it in the next
    /// link of the same batch.
    pub fn version(&self) -> Version {
        self.snapshot.revision().version()
    }

    /// The chain tip: the [`Revision`] publish will move the branch
    /// head to.
    pub fn revision(&self) -> Revision {
        self.snapshot.revision()
    }

    /// The caches the staged view reads and commits through.
    #[cfg(test)]
    pub(crate) fn caches(&self) -> &Caches {
        self.snapshot.caches()
    }

    /// The transient facts inductive rules concluded while this chain
    /// was staged: every transient head emitted in any induction round
    /// of any staged link. The transients the transactions dispatched
    /// themselves are not included; the caller already holds those.
    ///
    /// Induction reads these as the next round's stimulus and then drops
    /// them, so nothing is ever committed for them. A host that runs its
    /// own handlers for a command (outside the rule system) reads them
    /// here, before [`publish`](Self::publish) consumes the batch, and
    /// runs them after the publish lands. Without that, a rule whose
    /// head is such a command commits cleanly and nothing happens.
    pub fn induced(&self) -> &Changes {
        &self.induced
    }

    /// The writes placed outside the primary that this chain's commits
    /// made, the ones their rules derived included, tick by tick: one
    /// entry per tick that wrote a layer, in the order the ticks ran,
    /// each holding that tick's writes by the layer each is placed on.
    /// A link's own writes are its first tick, and each induction round
    /// after it is one more. Once the chain publishes, each layer takes
    /// each tick's writes as an instant of its own, in this order.
    pub fn shares(&self) -> &[Vec<(Entity, Changes)>] {
        &self.shares
    }

    /// How many ticks the chain ran: the rounds of induction of every
    /// staged link, summed. A link whose writes and commands fired
    /// nothing runs one; one with nothing to read runs none.
    pub(crate) fn ticks(&self) -> u32 {
        self.ticks
    }

    /// The rows the publish lands on the outside end of the loopback,
    /// [`channel:`](crate::CHANNEL), as it lands them: the facts the
    /// chain's transactions dispatched and its rules dispatched, bound
    /// for no layer, grouped by entity.
    pub(crate) fn looped(&self) -> Vec<Fact> {
        let mut written = self.dispatched.clone();
        written.merge(self.induced.clone());
        written.take_shares();
        written
            .iter()
            .filter_map(|(of, the, change)| match change {
                Change::Assert(is, _) | Change::AssertThrough(is, _) => Some(Fact {
                    the: the.clone(),
                    of: of.clone(),
                    is: is.clone(),
                }),
                Change::Retract(_) | Change::RetractThrough(..) => None,
            })
            .collect()
    }

    /// Start the next transaction on this chain. Its commit extends the
    /// batch by one more staged revision.
    ///
    /// On a chain committed through a stack it reads and writes every
    /// layer the first link did, each as the chain leaves it, but the
    /// durable ones the chain has withdrawn the declaration of: a write
    /// into one of those is refused with
    /// [`CommitError::UnboundLayer`], as it is once the withdrawal has
    /// published, until a link declares the layer again. A durable layer an
    /// earlier link declares that the stack did not hold is not among them:
    /// the stack builds it once the chain publishes.
    ///
    /// On a chain committed on the branch alone it reads the branch's
    /// session overlay as it stands now, as the chain leaves it.
    pub fn transaction(mut self) -> Transaction<TransactionBatch> {
        // Again: the session may have moved since the last link.
        self.read_session();
        match self.carried() {
            Some(stack) => Transaction::on(self).with_stack(stack),
            None => Transaction::on(self),
        }
    }

    /// Read the branch's session overlay under the staged view, as a commit
    /// on the branch does: what a later link and a read of the batch read of
    /// it is what the publish of the chain so far would leave. It is the
    /// overlay itself, shared, while no link has moved it.
    fn read_session(&mut self) {
        // The branch's overlay moved under the copy: begin again from it.
        if let Some((from, _)) = &self.moved.overlay
            && *from != self.overlay.revision()
        {
            self.moved = Moved::default();
        }
        // Through a stack `session:` is the stack's own layer, not the
        // branch's overlay, and no link writes into this one. As in the
        // publish, nothing here can fail today: an asset and a layer
        // declaration in `session:` were refused or set aside before the
        // link was minted.
        if let Err(error) = self.moved.follow(
            &self.overlay,
            &self.overlay_retractions,
            &self.shares,
            &self.commits,
            self.stack.is_none(),
        ) {
            tracing::warn!(%error, "a batch's session writes are not read by its next link");
        }
        let session = match &self.moved.overlay {
            Some((_, moved)) => moved,
            None => &self.overlay,
        };
        self.snapshot.read_under(session.clone());
    }

    /// The stack the chain was committed through, for its next link, with
    /// each layer where the chain leaves it: the primary at the
    /// chain's tip, under the branch's session overlay, each durable layer
    /// at the tree the chain minted for it, and each memory layer with the
    /// chain's writes into it applied, a session layer the publish would
    /// create among them. Its own layer records where they stand, as the
    /// publish of what the chain holds would, and the durable layers the
    /// chain withdrew are left out.
    ///
    /// The batch keeps the stack with every layer, for a later link that
    /// declares one again and for the publish.
    ///
    /// What the outside ends of the channels sent, and the pointers a
    /// sync's merge names, were the first link's, and are not read again.
    fn carried(&mut self) -> Option<StackContext> {
        let stack = self.stack.as_mut()?;
        let overlay = self.snapshot.overlay().clone();
        if let Some(source) = stack.composite.sources.first_mut() {
            *source = Live::Snapshot(&self.snapshot).pin().into_source();
        }
        if !self.durables.is_empty() {
            let mut stands = stack.pinned.clone();
            stack.state.settle(&mut stands, self.durables.clone());
            stack.composite.read_durables(&stack.state.lines(&stands));
        }
        // As the publish lands them: a session layer or a channel written
        // into for the first time is created, which records it in the
        // stack's own layer.
        let own = session_layer();
        let written = Moment::next();
        for (layer, share) in self.shares.iter().skip(self.absorbed).flatten() {
            let held = |(held, _): &(Entity, Ephemeral)| held == layer;
            if is_session(layer) && !stack.composite.memories.iter().any(held) {
                stack
                    .composite
                    .absorb(&own, &discovery(layer, own.clone()), written);
            }
            stack.composite.absorb(layer, share, written);
        }
        stack.channels = stack.channels.iter().map(Channel::apart).collect();
        let mut landing =
            take(&mut self.landing).unwrap_or_else(|| landing(&self.dispatched, &self.induced));
        let channelled = landing.take_shares();
        for (layer, _) in &channelled {
            if is_channel(layer) && !stack.composite.channels.contains(layer) {
                stack
                    .composite
                    .absorb(&own, &discovery(layer, channel_layer()), written);
                stack.composite.channels.push(layer.clone());
                stack.channels.push(Channel::new(layer.clone()));
            }
        }
        land_on(&stack.channels, landing, channelled);
        self.absorbed = self.shares.len();
        stack.composite.unshared.clear();
        stack.received = Changes::new();
        stack.pointers = Changes::new();
        // A copy of the stack's own layer: the stack's holds nothing of the
        // chain until it publishes.
        if let Some((_, own)) = stack.composite.memories.first_mut() {
            *own = own.extending(Changes::new());
            stack.own = own.clone();
        }
        stack.memories = stack.composite.memories.clone();
        let mut carried = stack.clone();
        carried.observed = Observed::default();
        let tip = self.snapshot.revision();
        let recorded = Recorded {
            branch: &carried.branch,
            primary: Some(&tip),
            observed: &carried.observed,
            memories: &carried.memories,
            channels: &carried.channels,
            own: &carried.own,
        };
        // Only a batch holding an asset is refused, and these are revisions.
        let _ = recorded.record();
        let withdrawn = carried.layout.withdrawn(
            carried.durables.iter().map(|durable| durable.layer.clone()),
            &overlay,
            &self.declared,
        );
        if !withdrawn.is_empty() {
            carried
                .durables
                .retain(|durable| !withdrawn.contains(&durable.layer));
            carried.composite.drop_durables(&withdrawn);
        }
        Some(carried)
    }

    /// Assert a claim into the next transaction on this chain.
    /// Shorthand for `.transaction().assert(claim)`.
    pub fn assert<C: Statement>(self, claim: C) -> Transaction<TransactionBatch> {
        self.transaction().assert(claim)
    }

    /// Retract a claim in the next transaction on this chain.
    /// Shorthand for `.transaction().retract(claim)`.
    pub fn retract<C: Statement>(self, claim: C) -> Transaction<TransactionBatch> {
        self.transaction().retract(claim)
    }

    /// Dispatch a transient into the next transaction on this chain.
    /// Shorthand for `.transaction().dispatch(claim)`.
    pub fn dispatch<C: Statement>(self, claim: C) -> Transaction<TransactionBatch> {
        self.transaction().dispatch(claim)
    }

    /// The staged fact index, serving the chain tip.
    pub fn claims(&self) -> SnapshotClaims<'_> {
        self.snapshot.claims()
    }

    /// Query the staged state with an application.
    pub fn select<Q: Application>(&self, query: Q) -> SelectQuery<'_, Q> {
        self.snapshot.select(query)
    }

    /// Open a query over the staged state.
    pub fn query(&self) -> QueryLayer<'_> {
        self.snapshot.query()
    }

    /// Publish the staged chain: one CAS moving the branch head to the
    /// chain tip. See [`BatchPublish::perform`].
    pub fn publish(self) -> BatchPublish {
        BatchPublish { batch: self }
    }
}

/// Command publishing a [`TransactionBatch`] — created by
/// [`TransactionBatch::publish`], executed with `.perform(&env)`.
pub struct BatchPublish {
    batch: TransactionBatch,
}

impl BatchPublish {
    /// Move the branch head to the staged chain tip, CAS'd against the
    /// head the chain was staged from. On success every staged commit
    /// becomes visible atomically — at exactly the versions minted — the
    /// branch's shared memos are seeded with the staged records, and the
    /// induction watermark advances to the tip. On a lost CAS nothing is
    /// adopted and the batch is consumed: re-run the transaction against
    /// the fresh head.
    ///
    /// A batch whose commits were all no-ops publishes nothing, but does
    /// not silently succeed from a stale view either: the head is
    /// re-read and compared, so "nothing to do" judged against a
    /// superseded head fails with the same
    /// [`VersionMismatch`](PublishError::VersionMismatch) any other
    /// stale write gets.
    pub async fn perform<Env>(self, env: &Env) -> Result<Revision, CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
    {
        // Boxed: a commit's own future holds this one.
        let (tip, _) = Box::pin(self.perform_if(None, env)).await?;
        Ok(tip)
    }

    /// Publish as [`perform`](Self::perform) does, where `first` answers that
    /// it is to go on: it is run once everything the head needs beside it is
    /// written, so that whoever finds the chain's tip as a head, and be it in
    /// another replica's hands, finds what is noted for it here. Where it
    /// answers no, the chain is given up as one whose head was not won is.
    /// Not asked for a chain that holds nothing. The answer is the tip, and
    /// whether the branch is there.
    pub(crate) async fn perform_if<Env>(
        self,
        first: Option<Untyped<'_, bool>>,
        env: &Env,
    ) -> Result<(Revision, bool), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
    {
        let TransactionBatch {
            snapshot,
            head,
            cell,
            shown,
            base_version,
            induction,
            owed,
            mut owing,
            bases,
            chain,
            context,
            replaced: _,
            records,
            contexts,
            induced,
            shares,
            commits,
            memories,
            overlay,
            overlay_retractions,
            moved: _,
            stack,
            base: root,
            absorbed: _,
            landing: _,
            durables,
            dispatched,
            ticks: _,
            declared,
            migrating,
        } = self.batch;
        if migrating.is_some() {
            return Err(CommitError::NeedsMigration(
                "a migration publishes with `TransactionBatch::migrate`".to_string(),
            ));
        }
        let stack = stack.map(Arc::new);
        let tip = snapshot.revision();
        let alone = take(&mut owing.alone);
        // Where the chain left each layer the rules owe something, known
        // before the layers are settled.
        let woke = owing.woke;
        let owing = owing.after(&tip, |layer| {
            let stood = durables.iter().find(|stood| stood.layer == *layer)?;
            let revision = stood.revision.as_ref()?;
            Some(revision.tree.clone())
        });
        // Through a stack, what the chain wrote into its channels, the
        // commands its transactions dispatched and the ones its rules
        // dispatched in any tick among them, lands on each channel's
        // outside end once the publish has won, as one tick of its log:
        // a refused publish lands none, so a dispatch re-run from a moved
        // head re-runs no effect.
        // The stack's own layer then records the revision of every layer
        // that moved, the channels' among them, so the recording names
        // where each stands once the dispatch is done.
        // A layer the chain wrote into that the stack did not hold yet is
        // created as it lands, and recorded with the rest.
        let land = || -> Result<(), CommitError> {
            if let Some(stack) = &stack {
                let mut written = dispatched;
                written.merge(induced);
                land_in(&stack.registry, written);
                let head = cell.content();
                record_revisions(stack, head.as_ref().unwrap_or(&tip))?;
            }
            Ok(())
        };
        // The durable layers have no head: the trees the chain minted
        // for them are named by the primary's commit, so once the
        // primary's publish has won they stand there, and a lost one
        // leaves them pointed where they were, the minted trees an orphan
        // block set nothing names.
        // Another caller of the stack can have published on top of this
        // chain before its own publish was answered: the stack stands at
        // that head then, and nothing takes it back to this one.
        //
        // The memory layers take their shares only once the primary's
        // commit is published: a refused publish shows in no layer. They
        // take them as the head moves, under one lock, so a poll finds the
        // write in the head and in every layer or in none. Each tick lands
        // as its own instant, in the order the ticks ran. What a link
        // retracted of the session is taken out where that link stood
        // among them.
        //
        // Whoever finds the head at the tip does this, the writer or, before
        // it is answered, another caller: it holds all it needs.
        let wrote = writes(&shares);
        let show = {
            let (stack, cell, tip, root) = (stack.clone(), cell.clone(), tip.clone(), root.clone());
            let published = !chain.is_empty();
            move || -> Result<(), CommitError> {
                if let Some(stack) = &stack
                    && cell.read(|head| *head == tip) != Some(false)
                {
                    let mut stands = stack.pinned.clone();
                    stack.state.settle(&mut stands, durables);
                    stands.at = Some(tip.tree.clone());
                    stack.state.set(stands);
                    stack.state.forget_superseded();
                    // What the stack's layer names stand for moves to the
                    // tip with what the chain declared; a stack that
                    // resolved elsewhere meanwhile resolves at its next
                    // read.
                    stack.layout.published(root.as_ref(), &tip, &declared)?;
                }
                land_chain(
                    &overlay,
                    &overlay_retractions,
                    &memories,
                    stack.as_ref().map(|stack| &stack.registry),
                    shares,
                    &commits,
                )?;
                if let Some(stack) = stack.filter(|_| published) {
                    schedule(&stack, true, wrote);
                }
                Ok(())
            }
        };

        if chain.is_empty() {
            // Nothing staged. A same-value publish would bump the cell
            // version and fail concurrent writers spuriously, so re-read
            // and compare instead — mirroring the no-op handling in
            // `Commit::perform`. The induction watermark still advances
            // below: a no-op transaction was still an inducing instant
            // (this is what lets `Branch::induce` adopt a head).
            resolve_readable(&cell, &shown, env).await?;
            let actual = cell.edition().map(|edition| edition.version);
            if actual != base_version {
                return Err(PublishError::VersionMismatch {
                    expected: base_version,
                    current: Current::Unknown,
                }
                .into());
            }
            // Another writer may have run the rules up to this same head
            // since the chain read the watermark. What it owes at it stands
            // then, and not what this chain passed over from further back.
            let standing = induction.read(|mark| (mark.edition, mark.tree.clone()));
            let stood = standing.as_ref().map(|(_, tree)| tree.clone());
            if !owing.is_empty() && stood.as_ref() != Some(&tip.tree) {
                induction.resolve().perform(env).await?;
            }
            let stands = induction.read(|mark| mark.tree.clone());
            if stood == stands || stands.as_ref() != Some(&tip.tree) {
                let edition = standing.map(|(edition, _)| edition);
                owed.record(edition, &tip, owing, false, env).await?;
            }
            owed.note(alone, env).await?;
            advance_watermark(&induction, &tip, Some(tip.version()), env).await?;
            shown.change(show)?;
            land()?;
            if let Some(stack) = &stack {
                schedule(stack, false, wrote);
            }
            return Ok((tip, true));
        }

        // The head the chain built on, by the first parent of its first
        // link: where the watermark stands when no other writer moved it.
        let base = chain
            .first()
            .and_then(|(_, record)| record.parents.first().cloned());
        // The merges the chain leaves behind are written before the head
        // that drops them.
        let dropped = &snapshot.caches().dropped;
        // And what the rules have run over: every staged commit ran them, and
        // until the mark says so another writer finds a head they seem not to
        // have reached. An effect that met no layer is noted with it, as
        // whoever finds the head named does not run it again. Where the head
        // is not won, this names a revision no head is, which the next commit
        // that writes here drops, and notes a rule nobody holds, which goes
        // once one is installed. A commit published at once wrote both beside
        // its blocks, and writes nothing here.
        let mark = induction.content();
        let standing = mark.map(|mark| mark.edition);
        try_join3(
            dropped.save::<_, CommitError>(&bases, env),
            owed.record(standing, &tip, owing, woke, env)
                .map_err(CommitError::from),
            owed.note(Alone::installing(alone.installed.clone()), env),
        )
        .await?;
        if let Some(first) = first
            && !first.await
        {
            return Ok((tip, false));
        }
        let write = shown.wait(tip.clone(), Box::new(show));
        let mut write = Some(write);
        let answer = head
            .publish_as(tip.clone(), env, |landed| match write.take() {
                Some(write) => write.show(landed),
                None => Ok(()),
            })
            .await;
        // Where the store does not say that it refused the write, it may have
        // taken it: the write is left waiting for the head to be read again.
        if let (Err(PublishError::VersionMismatch { .. }), Some(write)) = (&answer, write.take()) {
            write.refused();
        }
        answer??;

        // Only now that the head has actually advanced do the staged
        // records and context enter the branch's shared memos: they are
        // keyed by version, and until the CAS settled, a competing
        // writer could have owned these editions.
        for (version, record) in chain {
            records.insert(version, Arc::new(record));
        }
        if let Some(context) = context {
            contexts.insert(tip.version(), context);
        }

        // Advance the induction watermark: every staged commit ran
        // commit-time induction, so the published head is fully induced.
        // A process that ends before this leaves the watermark, and what was
        // written before the head tells the next inducing instant how far the
        // rules ran.
        //
        // What the rules dispatched is on its channel by then: the next
        // instant does not run them again to dispatch it.
        let landed = land();
        // The effects that met a layer are noted before the mark moves.
        owed.note(alone, env).await?;
        advance_watermark(&induction, &tip, base, env).await?;
        landed?;
        Ok((tip, true))
    }
}

/// Land `written` on the outside ends of the channels of `registry`,
/// the loopback first: what it writes bound for no layer in the
/// loopback's, what it writes into each other channel in that one's, a
/// channel the stack did not hold yet created first. Every channel is
/// landed in, so every reader waiting is woken, whether or not anything
/// landed for it.
fn land_in(registry: &Registry, mut written: Changes) {
    let shares = written.take_shares();
    for (layer, _) in &shares {
        if is_channel(layer) {
            registry.bind_channel(layer);
        }
    }
    land_on(&registry.channels(), written, shares);
}

/// Land `written` on the loopback, the first of `channels`, and on each
/// other its share of `shares`, as [`land_in`] does.
fn land_on(channels: &[Channel], written: Changes, mut shares: Vec<(Entity, Changes)>) {
    for (at, channel) in channels.iter().enumerate() {
        if at == 0 {
            channel.land(&written);
            continue;
        }
        match shares
            .iter()
            .position(|(layer, _)| layer == channel.entity())
        {
            Some(index) => channel.land(&shares.swap_remove(index).1),
            None => channel.land(&Changes::new()),
        }
    }
}

/// Advance the induction watermark `induction` to `tip`, the head this
/// writer has just landed, built on the head whose version is `base`.
///
/// The watermark is local to a replica, but one replica can have more
/// than one writer: two processes over one store, say. In the window
/// after the head moved and before this write, another writer can land
/// a commit on `tip` and advance the watermark itself. A lost CAS here
/// must not fail a commit whose head has already landed. So the cell is
/// read again, and moved to `tip` only while it still stands at `base`,
/// or at no revision. Anywhere else, another writer moved it on, or left
/// it behind, which the next inducing instant catches up over.
async fn advance_watermark<Env>(
    induction: &Cell<Revision>,
    tip: &Revision,
    base: Option<Version>,
    env: &Env,
) -> Result<(), CommitError>
where
    Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
{
    if induction.content().as_ref() == Some(tip) {
        return Ok(());
    }
    match induction.publish(tip.clone()).perform(env).await {
        Err(PublishError::VersionMismatch { .. }) => {}
        other => return other.map_err(CommitError::from),
    }
    induction.resolve().perform(env).await?;
    if induction.content().as_ref() == Some(tip) {
        return Ok(());
    }
    let standing = induction.content().map(|revision| revision.version());
    if standing.is_some() && standing != base {
        return Ok(());
    }
    match induction.publish(tip.clone()).perform(env).await {
        Err(PublishError::VersionMismatch { .. }) => Ok(()),
        other => other.map_err(CommitError::from),
    }
}

/// Command committing a branch transaction (or a chain link) and
/// publishing in one step — created by [`TransactionCommit::publish`],
/// executed with `.perform(&env)`. The one-shot form: equivalent to
/// staging the batch and immediately publishing it.
pub struct TransactionPublish<L: Line> {
    commit: TransactionCommit<L>,
}

impl<'a> TransactionCommit<&'a Branch> {
    /// Commit and publish in one step: stage the batch, then move the
    /// branch head to it. The one-shot write path.
    pub fn publish(self) -> TransactionPublish<&'a Branch> {
        TransactionPublish { commit: self }
    }
}

impl TransactionCommit<TransactionBatch> {
    /// Fold this link into the chain's tip instead of staging a new
    /// commit after it: the tip keeps its version, and its tree grows to
    /// include this link's changes. Committing a chain as one commit or as
    /// a commit followed by amends records the same history, and after
    /// canonicalizing the same tree.
    ///
    /// Only a staged revision is amended, one this batch minted and nobody
    /// has seen: a published revision never changes under a version
    /// others may hold. A batch with nothing staged commits as usual.
    pub fn amend(mut self) -> Self {
        self.amend = true;
        self
    }

    /// Commit this link and publish the whole staged chain in one step.
    pub fn publish(self) -> TransactionPublish<TransactionBatch> {
        TransactionPublish { commit: self }
    }
}

impl TransactionPublish<&Branch> {
    /// Run induction, mint the commit, and publish it — returning the
    /// newly-published [`Revision`] (or the unchanged head when the
    /// settled batch is a no-op).
    ///
    /// Fails with [`VersionMismatch`](PublishError::VersionMismatch) when
    /// another writer moved the head first; the transaction is consumed,
    /// for its caller to build again over the new head.
    #[deprecated(
        note = "a commit that loses its branch's race fails; use `Branch::transact`, which builds the transaction again over the head that won"
    )]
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
        // Boxed: a large future, which every caller's holds and moves.
        Box::pin(self.once(env)).await
    }

    /// [`perform`](Self::perform), for the commands that build on it.
    pub(crate) async fn once<Env>(self, env: &Env) -> Result<Revision, CommitError>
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
        let staging: Untyped<'_, _> = Box::pin(self.commit.stage_to_publish(env));
        let batch = staging.await?;
        batch.publish().perform(env).await
    }
}

impl TransactionPublish<TransactionBatch> {
    /// Commit the link, then publish the whole staged chain — returning
    /// the newly-published [`Revision`].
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
        let batch = Box::pin(self.commit.perform(env)).await?;
        batch.publish().perform(env).await
    }
}

impl Transaction<TransactionBatch> {
    /// Run queries against this transaction's "as-if committed" view of
    /// the staged chain. See [`Transaction::<&Branch>::query`].
    pub fn query(&self) -> TransactionQuery<'_> {
        // The batch owns its snapshot, so nothing else moves it: pinning
        // it per query reads the chain tip.
        let view = Live::Snapshot(&self.line.snapshot).pin();
        let mut composite = match &self.stack {
            Some(stack) => stack.composite.clone(),
            // Over no stack, a share of `session:` is read as the branch's
            // session overlay with it applied, as for a branch.
            None if self
                .changes
                .shares()
                .iter()
                .any(|(layer, _)| *layer == session_layer()) =>
            {
                Composite::of(view.to_source())
            }
            None => return TransactionQuery::new(view, self.layers()),
        };
        let layers = self.layers_over(&mut composite);
        TransactionQuery::new(view, layers).over(composite)
    }
}

impl TransactionCommit<&Branch> {
    /// Run induction, then STAGE the commit: mint it on the branch's
    /// own origin — the successor edition of the head, exactly what a
    /// published commit would mint — without moving the branch head.
    /// The returned [`TransactionBatch`] chains further commits and
    /// publishes the lot with one CAS.
    ///
    /// Staging needs no publish capability; only
    /// [`TransactionBatch::publish`] does.
    pub async fn perform<Env>(self, env: &Env) -> Result<TransactionBatch, CommitError>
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
        let branch = self.line;
        let mut batch = Box::pin(self.stage(None, env)).await?;
        batch.snapshot.stage_on(branch);
        batch.read_session();
        Ok(batch)
    }

    /// Stage the commit for a caller that publishes it at once. What its rules
    /// ran over is written beside its blocks, and the publish then has only the
    /// head and the watermark to write.
    pub(crate) async fn stage_to_publish<Env>(
        self,
        env: &Env,
    ) -> Result<TransactionBatch, CommitError>
    where
        Env: Provider<BlobSize>
            + Provider<BlobImport>
            + Provider<Get>
            + Provider<BlobRead>
            + Provider<Put>
            + Provider<Import>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<Resolve>
            + Provider<Publish>
            + Provider<Identify>
            + Provider<Attest>
            + Provider<ArchiveLoad>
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
        let branch = self.line;
        let names = CellBeside {
            owed: branch.owed(),
            mark: branch.induction_cell(),
            env,
        };
        Box::pin(self.stage(Some(&names), env)).await
    }

    /// [`perform`](Self::perform), without handing the batch its branch: a
    /// commit published at once opens no later link and reads nothing of
    /// the batch, so it pays nothing for what only they need. `names` is as for
    /// [`mint_link`].
    async fn stage<Env>(
        mut self,
        names: Option<&dyn NameHead>,
        env: &Env,
    ) -> Result<TransactionBatch, CommitError>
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
        let branch = self.line;

        // The head the transaction pinned when it opened: what its
        // queries read, what the mint builds on, and the publish CAS
        // target. If anything advanced the cell since, publish fails
        // rather than silently adopting a chain built on a superseded
        // head.
        let base_version = self.pinned.as_ref().map(|edition| edition.version.clone());
        let head = branch.revision.checkpoint_at(base_version.clone());
        let cell = branch.revision.clone();
        let base = self.pinned.map(|edition| edition.content);

        // A head that moved since the transaction opened makes the chain
        // stale before it is staged: its publish would lose the CAS, so
        // refuse here, before settling, inducing and minting a link
        // nobody can publish. The CAS at publish stays the guarantee;
        // this is only the early word.
        if !branch.revision.is_at(base_version.as_ref()) {
            return Err(PublishError::VersionMismatch {
                expected: base_version,
                current: Current::Unknown,
            }
            .into());
        }

        // Validate the durable revisions used by this transaction at its
        // pinned primary. Adding an empty layer invalidates the cache's tree
        // marker even when every pinned revision is still correct.
        if let Some(stack) = &self.stack
            && stack.pinned.at != base.as_ref().map(|head| head.tree.clone())
            && !stack.state.layers().is_empty()
        {
            let (resolved, moved) = stack.state.at(base.as_ref(), erased(env)).await?;
            if moved {
                stack.scheduled.set();
            }
            if !resolved.stands_as(&stack.pinned) {
                return Err(PublishError::VersionMismatch {
                    expected: base_version,
                    current: Current::Unknown,
                }
                .into());
            }
        }

        // A durable layer whose tree does not read where every dispatch
        // reads it is taken out of the layers the commit reads and builds
        // on, before anything is settled: its claims are unread claims.
        if let Some(stack) = self.stack.as_mut() {
            Box::pin(stack.probe(base.as_ref(), env)).await?;
        }

        // The line staged commits mint on: the branch's own identity,
        // derived once here (memoized) so the batch's snapshot can carry
        // it for the links that follow.
        let authority = Identify.perform(env).await?;
        let (line, _) = branch.commit_identity(authority.profile(), &authority.did());
        let overlay = branch.overlay().clone();

        // The layers a write named for them lands in once the commit
        // publishes: the stack's, its own `session:` among them, and on
        // a branch alone, the branch's session overlay as `session:`.
        let mut stack = self.stack;
        let memories = match &stack {
            Some(stack) => stack.memories.clone(),
            None => vec![(session_layer(), overlay.clone())],
        };
        let root = base.as_ref().map(|head| head.tree.clone());
        let written = written_layers(stack.as_ref(), &self.changes);
        let earlier = Outstanding::default();
        let minting: Untyped<'_, _> = Box::pin(mint_link(
            View::at(Live::Branch(branch), base.as_ref()),
            |profile, issuer| branch.commit_identity(profile, issuer),
            self.changes,
            self.transients,
            self.allow_empty,
            self.canonicalize,
            None,
            stack.as_ref(),
            Vec::new(),
            &earlier,
            self.tell,
            names,
            Firing::Lag,
            env,
        ));
        let minted = minting.await;
        let (outcome, induced, shares, durables, dispatched, ticks, declared, owing, retractions) =
            match minted {
                Ok(minted) => minted,
                Err(error) => {
                    // What a commit reads before its rules may be out of reach
                    // on a replica that holds a part of the branch. That the
                    // branch is to be migrated is known here, and said first.
                    if let Some(head) = &base
                        && branch.rules_await_migration(head, env).await?
                    {
                        return Err(unmigrated());
                    }
                    let refused = Refused {
                        stack: stack.as_ref(),
                        base: root.as_ref(),
                        written: &written,
                    };
                    return Err(Box::pin(refused.judge(error, erased(env))).await);
                }
            };

        // A rule's read found that the tree of a layer does not read through,
        // and the rule waits: the stack stands without it from here, and
        // reports it.
        if let Some(stack) = stack.as_mut()
            && stack.found()
        {
            stack.reread(base.as_ref(), env).await?;
            stack.scheduled.set();
        }

        // Version-keyed memos are batch-local (see the field docs on
        // `TransactionBatch::snapshot`); content-keyed caches stay
        // shared with the branch. The batch-local ones are sized by the
        // budget the branch's caches were built with.
        let entries = branch.caches().limits.entry_capacity();
        let caches = Caches {
            causality: CausalityCache::deferred(entries),
            contexts: ContextCache::deferred(entries),
            records: Cache::deferred(entries),
            ..branch.caches()
        };

        Ok(match outcome {
            Outcome::Unchanged(tip) => TransactionBatch {
                snapshot: Snapshot::staged(branch.subject(), tip, caches, line),
                head,
                cell,
                shown: branch.shown().clone(),
                base_version,
                induction: branch.induction_cell().clone(),
                owed: branch.owed().clone(),
                owing,
                bases: branch.bases().clone(),
                chain: Vec::new(),
                context: None,
                replaced: Replaced::default(),
                records: branch.records(),
                contexts: branch.contexts(),
                induced,
                commits: vec![shares.len()],
                shares,
                memories,
                overlay,
                overlay_retractions: Vec::from_iter(Withdrawn::after(0, retractions)),
                moved: Moved::default(),
                stack,
                base: root,
                absorbed: 0,
                landing: None,
                durables,
                dispatched,
                ticks,
                declared,
                migrating: None,
            },
            Outcome::Minted(minted) => {
                let Minted {
                    revision,
                    record,
                    context,
                    replaced,
                } = *minted;
                let snapshot = Snapshot::staged(branch.subject(), revision.clone(), caches, line);
                let version = revision.version();
                snapshot
                    .caches()
                    .records
                    .insert(version, Arc::new(record.clone()));
                if let Some(context) = &context {
                    snapshot.caches().contexts.insert(version, context.clone());
                }
                TransactionBatch {
                    snapshot,
                    head,
                    cell,
                    shown: branch.shown().clone(),
                    base_version,
                    induction: branch.induction_cell().clone(),
                    owed: branch.owed().clone(),
                    owing,
                    bases: branch.bases().clone(),
                    chain: vec![(version, record)],
                    context,
                    replaced,
                    records: branch.records(),
                    contexts: branch.contexts(),
                    induced,
                    commits: vec![shares.len()],
                    shares,
                    memories,
                    overlay,
                    overlay_retractions: Vec::from_iter(Withdrawn::after(0, retractions)),
                    moved: Moved::default(),
                    stack,
                    base: root,
                    absorbed: 0,
                    landing: None,
                    durables,
                    dispatched,
                    ticks,
                    declared,
                    migrating: None,
                }
            }
        })
    }
}

impl TransactionCommit<TransactionBatch> {
    /// Run induction, then extend the staged chain by one more commit,
    /// minted on the same line at the next edition. See
    /// [`TransactionCommit::<&Branch>::perform`].
    pub async fn perform<Env>(self, env: &Env) -> Result<TransactionBatch, CommitError>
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
        let mut batch = self.line;
        let (base, lineage) = batch.snapshot.head();
        let line = lineage.expect("a transaction batch's line is seeded at construction");

        // Amend only a staged revision: the chain's tip, which nobody has
        // seen. A batch with nothing staged sits on the published head,
        // which is never amended; its amend is an ordinary commit.
        let amend = match (self.amend, batch.chain.last()) {
            (true, Some((_, record))) => Some(Amended {
                record: record.clone(),
                context: batch.context.clone(),
                replaced: batch.replaced.clone(),
            }),
            _ => None,
        };
        let amending = amend.is_some();
        let staged = take(&mut batch.durables);
        let written = written_layers(self.stack.as_ref(), &self.changes);
        // The rules of a migration run once, over what arrived before it, when
        // every link is in.
        let run = batch.migrating.as_mut().and_then(|migrating| {
            for (the, of, _) in self.changes.log() {
                migrating.touched.insert((the.clone(), of.clone()));
            }
            let (rows, replaced) = migrating.runs.take()?;
            Some(Run {
                rows,
                replaced,
                ..Run::default()
            })
        });
        let firing = match (&run, &batch.migrating) {
            (Some(run), _) => Firing::Over(run),
            (None, Some(_)) => Firing::Held,
            (None, None) => Firing::Lag,
        };

        let minting: Untyped<'_, _> = Box::pin(mint_link(
            View::at(Live::Snapshot(&batch.snapshot), Some(&base)),
            |_, issuer| (line.clone(), origin_of(&line, issuer)),
            self.changes,
            self.transients,
            self.allow_empty,
            self.canonicalize,
            amend,
            self.stack.as_ref(),
            staged,
            &batch.owing,
            self.tell,
            None,
            firing,
            env,
        ));
        let minted = minting.await;
        let (outcome, induced, shares, durables, dispatched, ticks, declared, owing, retractions) =
            match minted {
                Ok(minted) => minted,
                Err(error) => {
                    let refused = Refused {
                        stack: self.stack.as_ref(),
                        base: batch.base.as_ref(),
                        written: &written,
                    };
                    return Err(Box::pin(refused.judge(error, erased(env))).await);
                }
            };
        if let Some((migrating, run)) = batch.migrating.as_mut().zip(run) {
            migrating.aside = run.aside.into_inner();
        }
        batch.durables = durables;
        batch.owing.withdrew = owing.withdrew;
        batch.owing.installed.extend(owing.installed);
        batch.owing.withdraw(owing.withdrawn);
        batch.owing.woke |= owing.woke;
        batch.owing.alone.extend(owing.alone);
        if batch.stack.is_some() {
            batch.landing = Some(landing(&dispatched, &induced));
        }
        induced.assert(&mut batch.induced);
        batch.dispatched.merge(dispatched);
        batch.ticks += ticks;
        batch.declared.extend(declared);
        // An amended tip is one commit with the link it amends.
        match batch.commits.last_mut().filter(|_| amending) {
            Some(ticks) => *ticks += shares.len(),
            None => batch.commits.push(shares.len()),
        }
        batch
            .overlay_retractions
            .extend(Withdrawn::after(batch.shares.len(), retractions));
        batch.shares.extend(shares);

        if let Outcome::Minted(minted) = outcome {
            let Minted {
                revision,
                record,
                context,
                replaced,
            } = *minted;
            batch.snapshot.advance(&base, revision.clone(), line)?;
            let version = revision.version();
            batch
                .snapshot
                .caches()
                .records
                .insert(version, Arc::new(record.clone()));
            if let Some(context) = &context {
                batch
                    .snapshot
                    .caches()
                    .contexts
                    .insert(version, context.clone());
            }
            if amending {
                // The amended tip keeps its version and record; the chain
                // holds it once, as it would a single commit.
                batch.chain.pop();
            }
            batch.chain.push((version, record));
            batch.context = context;
            batch.replaced = replaced;
        }
        batch.read_session();
        Ok(batch)
    }
}

/// What a link that dispatched `dispatched`, whose rules wrote `induced`,
/// lands on the channels of its stack.
fn landing(dispatched: &Changes, induced: &Changes) -> Changes {
    let mut landing = dispatched.clone();
    landing.merge(induced.clone());
    landing
}

/// Fold `more` shares into `shares`, layer by layer.
fn merge_shares(shares: &mut Vec<(Entity, Changes)>, more: Vec<(Entity, Changes)>) {
    for (layer, changes) in more {
        match shares.iter_mut().find(|(held, _)| *held == layer) {
            Some((_, held)) => held.merge(changes),
            None => shares.push((layer, changes)),
        }
    }
}

/// Land each tick's share of each layer in it, tick by tick in the order
/// the ticks ran: a layer mints one instant per tick that changed it, so
/// a reader of its instants sees every state the rules saw. A session
/// layer the stack, `registry`, does not hold yet is created by the
/// first share of it; a share of any other layer the stack does not
/// hold was refused or dropped at commit, so none is left over here.
///
/// `commits` says how many of the ticks each commit wrote. Every row a
/// commit writes, into whichever layer and at whichever tick, is written
/// at one time ([`Moment`]).
pub(super) fn apply_shares(
    memories: &[(Entity, Ephemeral)],
    registry: Option<&Registry>,
    ticks: Vec<Vec<(Entity, Changes)>>,
    commits: &[usize],
) -> Result<(), CommitError> {
    for (shares, written) in ticks.into_iter().zip(moments(commits)) {
        land_tick(memories, registry, shares, written)?;
    }
    Ok(())
}

/// [`apply_shares`], with what the links of a chain retracted from the
/// session `overlay` taken out of it where each link stood among the ticks:
/// after what the links before it wrote, and before what it and those after
/// it did, as their commits one at a time leave it.
fn land_chain(
    overlay: &Ephemeral,
    withdrawn: &[Withdrawn],
    memories: &[(Entity, Ephemeral)],
    registry: Option<&Registry>,
    ticks: Vec<Vec<(Entity, Changes)>>,
    commits: &[usize],
) -> Result<(), CommitError> {
    let mut withdrawn = withdrawn.iter().peekable();
    for (at, (shares, written)) in ticks.into_iter().zip(moments(commits)).enumerate() {
        while let Some(gone) = withdrawn.next_if(|gone| gone.after <= at) {
            retract_from_overlay(overlay, gone.facts.clone())?;
        }
        land_tick(memories, registry, shares, written)?;
    }
    for gone in withdrawn {
        retract_from_overlay(overlay, gone.facts.clone())?;
    }
    Ok(())
}

/// The time each tick is written at, of commits that wrote as many ticks as
/// `commits` says: one time a commit.
fn moments(commits: &[usize]) -> impl Iterator<Item = Moment> + '_ {
    commits.iter().flat_map(|ticks| {
        let written = Moment::next();
        repeat_n(written, *ticks)
    })
}

/// Land one tick's `shares`, as [`apply_shares`] says.
fn land_tick(
    memories: &[(Entity, Ephemeral)],
    registry: Option<&Registry>,
    shares: Vec<(Entity, Changes)>,
    written: Moment,
) -> Result<(), CommitError> {
    for (layer, changes) in shares {
        if let Some((_, memory)) = memories.iter().find(|(held, _)| *held == layer) {
            // A discovery record written into the stack's own layer
            // opens the layer it names, as a write into it would.
            if let Some(registry) = registry.filter(|_| layer == session_layer()) {
                for named in discovered(&changes) {
                    if is_session(&named) {
                        registry.bind_session(&named);
                    } else {
                        registry.bind_channel(&named);
                    }
                }
            }
            memory.apply_at(changes, written)?;
        } else if let Some(registry) = registry.filter(|_| is_session(&layer)) {
            registry.bind_session(&layer).apply_at(changes, written)?;
        }
    }
    Ok(())
}

/// The layers `changes`, a link through `stack`, is written into: a read
/// that fails in one of them, a rule's read the write fires included,
/// refuses the write. Only a stack has durable layers to blame, and only a
/// link writing into a layer has any: a branch alone, or a link writing
/// into the primary alone, collects nothing.
fn written_layers(stack: Option<&StackContext>, changes: &Staged) -> Vec<Entity> {
    if stack.is_none() {
        return Vec::new();
    }
    changes
        .shares()
        .iter()
        .map(|(layer, _)| layer.clone())
        .collect()
}

/// A link of a chain whose mint failed, and what its failure is judged by.
struct Refused<'a> {
    /// The stack the link was committed through, if one.
    stack: Option<&'a StackContext>,
    /// The tree of the head the chain was built on.
    base: Option<&'a TreeReference>,
    /// The layers the link writes into.
    written: &'a [Entity],
}

impl Refused<'_> {
    /// The error the commit of a link whose mint failed with `error`
    /// answers. Nothing was written, and what the stack reads is as it was:
    /// a block this commit asked for and no store answered is no reason to
    /// refuse a read that does not need it.
    ///
    /// A read the commit made of a durable layer's tree in a rule's body
    /// can meet a block that is on no store this replica reaches. The commit
    /// then fails as a read of that layer that takes the block fails, with
    /// `UnreadLayer` naming the layer, the tree and the block. When the link
    /// writes into that layer, the read was one its write fired, and the
    /// write is refused as one that meets the block itself, `LayerUnread`.
    /// Run again, the commit asks for the block again, and lands once a
    /// store answers.
    ///
    /// A write into a layer that met the block has already said so
    /// (`LayerUnread`, or `RetractionUnread` beside an older claim), and
    /// any other failure is the commit's own.
    async fn judge(self, error: CommitError, store: &dyn TreeEnv) -> CommitError {
        let Some(stack) = self.stack else {
            return error;
        };
        let state = &stack.state;
        match &error {
            // A rule of this commit found the tree so, and the layers are
            // read again without the claims naming it.
            CommitError::LayerUnread { tree, .. } if state.is_faulted(tree) => {
                return match state.repin(self.base, store).await {
                    Ok(_) => {
                        stack.scheduled.set();
                        error
                    }
                    Err(unread) => unread,
                };
            }
            CommitError::RetractionUnread { .. } | CommitError::LayerUnread { .. } => return error,
            _ => {}
        }
        let Some((layer, tree)) = state.blame(&stack.pinned, &error, store).await else {
            return error;
        };
        let reason = read_failure(&error);
        match self.written.contains(&layer) {
            true => CommitError::LayerUnread {
                layer,
                tree,
                reason,
            },
            false => {
                // Where a dispatch cannot look up the rules of the layer, each
                // commit would be refused for a layer it does not write: those
                // after this one go on without it until the block is here.
                let local = Local(store);
                let block = state.missing_block(&tree, &reason, &local).await;
                let failed = state.unheld_lookups(&tree, &local).await;
                let failed = failed.unwrap_or_default();
                if let Some(block) = block
                    && let name = block.to_string()
                    && failed.iter().any(|text| text.contains(&name))
                {
                    let why = Unread::away(reason.clone());
                    state.lacks(&tree, Lacked::Triggers(Some(block)), why);
                    if let Err(unread) = state.repin(self.base, store).await {
                        return unread;
                    }
                    stack.scheduled.set();
                }
                CommitError::Fact(DialogCorpusError::UnreadLayer {
                    layer,
                    tree: tree.to_string(),
                    reason,
                })
            }
        }
    }
}

/// Schedule a poll of the subscriptions of `stack`, when the publish of a
/// chain moved the primary or wrote into a memory layer: what a
/// subscription reads. A write into a channel alone does not.
fn schedule(stack: &StackContext, published: bool, wrote: bool) {
    if published || wrote {
        stack.scheduled.set();
    }
}

/// Whether `shares` write anything into a memory layer.
fn writes(shares: &[Vec<(Entity, Changes)>]) -> bool {
    shares
        .iter()
        .flatten()
        .any(|(_, changes)| !changes.is_empty())
}

/// Record in the stack's own layer the revision of every layer of the
/// stack that moved, once `tip` has published and the dispatch's writes
/// have landed on its channels: one row under `last` for each memory layer
/// and channel whose revision is not the one the own layer holds,
/// replacing the row it held, as one instant; a publish after which no
/// layer stands anywhere new writes nothing and mints no instant. Every
/// memory layer's and every channel's row is its
/// `dialog.layer/revision`. The primary has no row of the stack's: the
/// branch metadata read as `session:` carries its
/// `dialog.branch/revision`, and the stack moves its mark of where it
/// last recorded the primary to `tip`.
///
/// The stack's own row names the revision its own layer stood at before
/// the records that followed its last change: once this dispatch's
/// writes into it have landed, the revision they left it at, and for a
/// dispatch that wrote nothing into it, the one it already stood at.
/// The recording is written as a record ([`Ephemeral::record`]), which
/// does not move that revision, so recording is never itself a move of
/// the stack's own layer, and a dispatch that wrote nothing into
/// `session:` and moved no other layer records nothing.
///
/// The layers are the stack's own, read live, and not the ones `stack`
/// holds, which a later link of a chain reads with the chain's writes
/// applied.
fn record_revisions(stack: &StackContext, tip: &Revision) -> Result<(), CommitError> {
    let recorded = Recorded {
        branch: &stack.branch,
        primary: Some(tip),
        observed: &stack.observed,
        memories: &stack.registry.memories(),
        channels: &stack.registry.channels(),
        own: stack.layout.own(),
    };
    recorded.record()?;
    Ok(())
}

/// Route `shares`, the writes named for a layer, to where each lands:
/// one named for `memory:` is the primary's and comes back as the second
/// value; one named for a layer among `held` goes to it, and so does
/// one named for a session layer the stack has not created yet, when the
/// writes go `through_stack`; one named for a name that is no layer is
/// dropped, and writes nothing; one named for any other layer, a durable
/// layer the primary declares nowhere, is refused.
fn route_shares(
    shares: Vec<(Entity, Changes)>,
    held: &[Entity],
    through_stack: bool,
) -> Result<(Vec<(Entity, Changes)>, Changes), CommitError> {
    let mut routed = Vec::new();
    let mut primary = Changes::new();
    let memory = memory_layer();
    for (layer, share) in shares {
        if layer == memory {
            primary.merge(share);
        } else if held.contains(&layer) {
            routed.push((layer, share));
        } else if Scheme::of(&layer).is_none() {
            continue;
        } else if through_stack && is_session(&layer) {
            routed.push((layer, share));
        } else {
            let attribute = facts(&share).map(|(the, _)| the.to_string()).min();
            return Err(CommitError::UnboundLayer {
                attribute: attribute.unwrap_or_default(),
                layer: layer.to_string(),
            });
        }
    }
    Ok((routed, primary))
}

/// Refuse a write into a durable layer standing at a tree found not to
/// read through ([`DurableLayer::blocked`], [`Durables::faulted`]) with
/// [`CommitError::LayerUnread`], naming the layer, the tree and what did
/// not read, before anything reads the layer: a rule the write fires,
/// reading the layer, would fail first, and the write would be refused as
/// a read is, though its run that found the tree not to read was refused
/// as a write. The tree stays held so until the next sync, and the write
/// would be refused at its mint all the same. A tree only an effect's read
/// missed a block of ([`Durables::missed`]) is no such tree: a write that
/// needs none of it lands ([`refuse_missed`]). A layer standing at a claim
/// that could not be read now (its tree not fetched while offline) is
/// left to the mint, which reads the claim again and merges it when it
/// reads; and a layer a sync's merge repoints is the merge's to write.
fn refuse_unread_layers(
    shares: &[(Entity, Changes)],
    stack: &StackContext,
) -> Result<(), CommitError> {
    // A stack whose layers all read, which is every stack but one holding
    // a claim it cannot read, looks at nothing more.
    if stack
        .durables
        .iter()
        .all(|durable| durable.blocked.is_none())
    {
        return Ok(());
    }
    for (layer, _) in shares {
        let Some((claim, why)) = stack
            .durables
            .iter()
            .find(|durable| durable.layer == *layer)
            .and_then(|durable| durable.blocked.as_ref())
        else {
            continue;
        };
        if stack.state.is_faulted(&claim.tree)
            && stack.state.missed(&claim.tree).is_none()
            && !writes_pointer(&stack.pointers, layer)
        {
            return Err(CommitError::LayerUnread {
                layer: layer.clone(),
                tree: claim.tree.clone(),
                reason: why.reason.clone(),
            });
        }
    }
    Ok(())
}

/// The durable layers of `stack` as a write into one of them reads them, after
/// the links that left them at `staged`, where one stands at a tree an effect's
/// read missed a block of: at that tree, which the rules of the commit do not
/// read. `None` where none does, and the stack's composite says all of it.
fn beside_missed(stack: &StackContext, staged: &[Stood]) -> Option<Vec<DurableLayer>> {
    let missed = |tree: &TreeReference| stack.state.missed(tree).is_some();
    let mut blocked = stack.durables.iter().filter_map(|it| it.blocked.as_ref());
    if !blocked.any(|(claim, _)| missed(&claim.tree)) {
        return None;
    }
    let mut stands = stack.pinned.clone();
    stack.state.settle(&mut stands, staged.to_vec());
    Some(stack.state.lines(&stands))
}

/// Refuse a write of `shares` into one of `lines`, durable layers of `state`,
/// that needs a block an effect's read missed ([`Durables::missed`]) with
/// [`CommitError::LayerUnread`]: one that writes a cell the block holds. The
/// local archive alone is asked, so no remote is asked for the block again.
/// What else the write reads of the tree, it reads as any write does.
async fn refuse_missed(
    state: &Durables,
    lines: &[DurableLayer],
    shares: &[(Entity, Changes)],
    store: &dyn TreeEnv,
) -> Result<(), CommitError> {
    let archive = state.archive();
    let local = Local(store);
    for (layer, share) in shares {
        let line = lines.iter().find(|line| line.layer == *layer);
        let Some((claim, why)) = line.and_then(|line| line.blocked.as_ref()) else {
            continue;
        };
        let Some(missing) = state.missed(&claim.tree) else {
            continue;
        };
        for (of, the, _) in share.iter() {
            let Err(error) = cell(&archive, &claim.tree, the, of, &local).await else {
                continue;
            };
            let text = error.to_string();
            let block = state.missing_block(&claim.tree, &text, &local).await;
            if block.as_ref() == Some(&missing.block) {
                return Err(CommitError::LayerUnread {
                    layer: layer.clone(),
                    tree: claim.tree.clone(),
                    reason: why.reason.clone(),
                });
            }
        }
    }
    Ok(())
}

/// Of `lines`, durable layers of a stack, those `shares` write into that do not
/// read, each with the tree it stands at.
fn unread_among(
    lines: &[DurableLayer],
    shares: &[(Entity, Changes)],
) -> Vec<(Entity, TreeReference)> {
    let unread = lines.iter().filter_map(|line| {
        let (claim, _) = line.blocked.as_ref()?;
        Some((line.layer.clone(), claim.tree.clone()))
    });
    unread
        .filter(|(line, _)| shares.iter().any(|(layer, _)| layer == line))
        .collect()
}

/// `error`, of a read that a write made for itself, as the refusal of the write
/// where what did not read is one of `into`, the layers it writes into.
fn as_write(error: CommitError, into: &[(Entity, TreeReference)]) -> CommitError {
    match error {
        CommitError::Fact(DialogCorpusError::UnreadLayer {
            layer,
            tree,
            reason,
        }) => match into.iter().find(|(line, _)| *line == layer) {
            Some((_, tree)) => CommitError::LayerUnread {
                layer,
                tree: tree.clone(),
                reason,
            },
            None => CommitError::Fact(DialogCorpusError::UnreadLayer {
                layer,
                tree,
                reason,
            }),
        },
        error => error,
    }
}

/// The refusal of those of `shares`, the writes named for each layer, that
/// hold a change `refused` picks, or an asset:
/// [`CommitError::UnboundLayer`], naming the least such layer and the least
/// attribute such a change of it writes, by name (none for an asset alone).
/// `None` when none does.
fn unbound<'a>(
    shares: impl Iterator<Item = &'a (Entity, Changes)>,
    refused: impl Fn(&Change) -> bool,
) -> Option<CommitError> {
    let (layer, attribute) = shares
        .filter_map(|(layer, share)| {
            let attribute = facts(share)
                .filter(|(_, change)| refused(change))
                .map(|(the, _)| the.to_string())
                .min();
            match attribute {
                None if !share.has_assets() => None,
                attribute => Some((layer.to_string(), attribute.unwrap_or_default())),
            }
        })
        .min()?;
    Some(CommitError::UnboundLayer { attribute, layer })
}

/// The changes `share` holds, keyed entries among them, each with its
/// attribute.
fn facts(share: &Changes) -> impl Iterator<Item = (&CorpusRelation, &Change)> {
    share
        .iter()
        .map(|(_, the, change)| (the, change))
        .chain(share.iter_in().map(|(_, _, the, change)| (the, change)))
}

/// NaN is not a value: a commit that would write one is refused before
/// anything lands, as deserialization and the rule compiler refuse it.
/// So is a decimal with more than [`MAX_DECIMAL_PLACES`] places, which a
/// read through a decimal or integer type omits: a commit's own writes
/// never land a number those reads drop. What its rules derive is not
/// checked (see [`mint_link`]).
///
/// [`MAX_DECIMAL_PLACES`]: dialog_corpus::MAX_DECIMAL_PLACES
pub(crate) fn refuse_unwritable<'a>(
    changes: impl Iterator<Item = &'a Change>,
) -> Result<(), CommitError> {
    for value in changes.filter_map(Change::asserted) {
        refuse_unwritable_value(value)?;
    }
    Ok(())
}

/// Refuse a `value` no commit writes, as [`refuse_unwritable`] does.
pub(in crate::repository::branch) fn refuse_unwritable_value(
    value: &dialog_corpus::Value,
) -> Result<(), CommitError> {
    let reason = match value {
        dialog_corpus::Value::Float(float) if float.is_nan() => "NaN is not a value".to_string(),
        dialog_corpus::Value::Decimal(decimal) if decimal.exceeds_decimal_places() => format!(
            "a decimal has at most {} places after the point",
            dialog_corpus::MAX_DECIMAL_PLACES
        ),
        _ => return Ok(()),
    };
    Err(dialog_corpus::DialogCorpusError::InvalidValue(reason).into())
}

/// The rules whose bodies a link writes, each with the layer it writes them
/// into, those of `changes` the primary, and whether it leaves one there or
/// takes the last of what it names away.
fn rules_written(
    changes: &Changes,
    ticks: &[Vec<(Entity, Changes)>],
) -> Vec<(Entity, Entity, bool)> {
    let source = source_attr();
    let mut rules: BTreeMap<(Entity, Entity), Vec<&Value>> = BTreeMap::new();
    let primary = memory_layer();
    let layered = ticks.iter().flatten();
    let layered = layered.map(|(layer, written)| (layer, written));
    for (layer, written) in once((&primary, changes)).chain(layered) {
        for (rule, the, change) in written.iter() {
            if *the != source {
                continue;
            }
            let bodies = rules.entry((layer.clone(), rule.clone())).or_default();
            bodies.retain(|body| *body != change.value());
            bodies.extend(change.asserted());
        }
    }
    let rules = rules.into_iter();
    rules
        .map(|((layer, rule), bodies)| (layer, rule, !bodies.is_empty()))
        .collect()
}

/// Mint one staged link on `view`, the line at the revision the link
/// builds on: run commit-time induction over the batch, then [`Mint`]
/// the settled changes on the line `line` names, carrying the trigger
/// footprint forward. Nothing is published or adopted — the caller owns
/// what happens to the [`Outcome`], to the transients induction emitted,
/// and to the shares, returned alongside it.
///
/// Through a `stack`, settlement and induction read the stack's
/// composite, and the writes placed outside the primary, the ones the
/// rules derived included, are taken out before anything is settled or
/// minted and returned as the shares, tick by tick: the link's own
/// writes first, then each induction round's that wrote a layer. The
/// tree never holds a fact placed on a memory layer.
///
/// The rules that were left behind in `earlier` do not run: an earlier link of the chain
/// found that they have yet to run over what came before it.
///
/// Asked to `tell`, it puts there what it found of the facts the link's own
/// writes retract, once it has minted them.
///
/// Where the link woke or installed a rule, `names` is told the revision it
/// mints beside its blocks: that of a link published at once, not of one staged,
/// which may never be a head.
#[allow(clippy::too_many_arguments)]
pub(super) async fn mint_link<Env>(
    view: View<'_>,
    line: impl FnOnce(&Did, &Did) -> (Entity, Origin),
    changes: Staged,
    transients: Changes,
    allow_empty: bool,
    canonicalize: bool,
    amend: Option<Amended>,
    stack: Option<&StackContext>,
    staged: Vec<Stood>,
    earlier: &Outstanding,
    tell: Option<Retractions>,
    names: Option<&dyn NameHead>,
    firing: Firing<'_>,
    env: &Env,
) -> Result<Link, CommitError>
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
    // The commit's own writes, into the primary and into each layer.
    refuse_unwritable(changes.log().iter().map(|(_, _, change)| change).chain(
        changes.shares().iter().flat_map(|(_, share)| {
            share
                .iter()
                .map(|(_, _, change)| change)
                .chain(share.iter_in().map(|(_, _, _, change)| change))
        }),
    ))?;
    // A discovery record written through a stack into its own layer is
    // no declaration: it opens the layer it names (see
    // [`refuse_layered_declarations`]).
    let own = session_layer();
    let through_stack = stack.is_some();
    refuse_unbuildable_layers(
        changes
            .log()
            .iter()
            .map(|(the, of, change)| (of, the, change))
            .chain(changes.shares().iter().flat_map(|(layer, share)| {
                let recording = through_stack && *layer == own;
                share
                    .iter()
                    .chain(
                        share
                            .iter_in()
                            .map(|(_, of, the, change)| (of, the, change)),
                    )
                    .filter(move |(of, _, change)| {
                        !(recording
                            && matches!(change, Change::Assert(value, _) if is_discovery(of, value)))
                    })
            })),
    )?;
    let operator = Identify.perform(env).await?;
    let line = line(operator.profile(), &operator.did());
    let composite = match stack {
        Some(stack) => stack.composite.clone(),
        None => Composite::of(view.to_source()),
    };
    // The rules the link writes, by the names they lead from and to.
    let mut own_rules: Option<RuleGraph> = None;
    // Every rule body the link writes is checked before its shares are
    // routed: one written into a layer as well as one into the primary.
    // A deductive rule is refused, too, where with the rules beneath it
    // it puts a relation on a cycle of rules typing it twice: a peer's
    // such rule is set aside, the commit's own refused where its author
    // can act. Only a commit writing a deductive rule pays for the look,
    // and its rules are held by the boxed check alone.
    {
        let (typed, syntax) = {
            let (rules, syntax) = refuse_invalid_rules(&changes, &view.rule_cache())?;
            let typed = (!rules.is_empty() && !changes.restates()).then(|| {
                let (composite, changes) = (&composite, &changes);
                let metadata = shared_metadata(from_ref(&view), &operator);
                Box::pin(async move {
                    refuse_self_test(composite, metadata.clone(), changes, &rules, env).await?;
                    refuse_recursion(composite, metadata, changes, rules, env).await
                })
            });
            let taken = [source_attr(), operator_attr()];
            let withdrawn = || {
                let retracted = |(the, of, change): &(CorpusRelation, Entity, Change)| {
                    let gone = taken.contains(the) && matches!(change, Change::Retract(_));
                    gone.then(|| of.clone())
                };
                changes.log().iter().filter_map(retracted).collect()
            };
            let syntax = (!syntax.is_empty())
                .then(|| Box::pin(refuse_joint(view.to_source(), syntax, withdrawn(), env)));
            (typed, syntax)
        };
        if let Some(syntax) = syntax {
            syntax.await?;
        }
        if let Some(typed) = typed {
            // Where the look waits for a remote, what the commit reads
            // next is fetched in the same round trips, and so is what it
            // writes into: rules are long, and a few of them fill the
            // buffers of the tree, which are then carried to its leaves.
            let ahead = || {
                let triggers = Box::pin(read_triggers(view.clone(), env));
                let written = Box::pin(read_where_it_writes(&view, changes.export(), erased(env)));
                async {
                    join(triggers, written).await;
                }
            };
            own_rules = Some(alongside(typed, ahead).await?);
        }
    }
    // The layers a write named for them (`in:`) can land in: the
    // stack's, its own `session:` among them, and any session layer it
    // creates by the write, and on a line alone, the line's session
    // overlay as `session:`. A write named for a name that is no layer is
    // dropped, one named for any other layer is refused before anything
    // is settled or minted, and one named for `memory:` is the
    // primary's. A durable layer whose newest claim this replica cannot
    // read is held too: a write into it is refused there with
    // `CommitError::LayerUnread`, and its claims are left as they are.
    let durable: Vec<Entity> = stack
        .iter()
        .flat_map(|stack| stack.durables.iter())
        .map(|durable| durable.layer.clone())
        .collect();
    let held: Vec<Entity> = stack
        .iter()
        .flat_map(|stack| stack.memories.iter().map(|(layer, _)| layer.clone()))
        .chain(durable.iter().cloned())
        .chain(once(session_layer()))
        .collect();
    // A fact under a relation only the notation lays is written into no
    // layer.
    refuse_laid_facts(&changes)?;
    // Nor a fact under a name the engine keeps, but the engine's own,
    // written into a session or durable layer.
    refuse_reserved_shares(&changes)?;
    // The staged writes stay named past the settled batch that shadows
    // them below: the declarations they hold are written as machinery.
    let mut written = changes;
    let mut transients = transients;
    let mut shares = written.take_shares();
    let mut asked = tell.map(Asked::new);
    if let Some(asked) = &mut asked {
        let primary = memory_layer();
        for (the, of, change) in written.log() {
            asked.wrote(&primary, the, of, change);
        }
        for (layer, share) in &shares {
            for (of, the, change) in share.iter() {
                asked.wrote(layer, the, of, change);
            }
        }
    }
    // What the link's own writes read of a layer an effect waits for, and the
    // layers they go into that do not read.
    let (mut reads, mut into) = (None, Vec::new());
    if let Some(stack) = stack
        && !shares.is_empty()
    {
        into = unread_among(&stack.durables, &shares);
        if let Some(lines) = beside_missed(stack, &staged) {
            Box::pin(refuse_missed(&stack.state, &lines, &shares, erased(env))).await?;
            into = unread_among(&lines, &shares);
            let mut over = composite.clone();
            over.read_missed(&lines);
            reads = Some(over);
        }
    }
    let refused = |error| as_write(error, &into);
    let reads = reads.as_ref().unwrap_or(&composite);
    // A retraction is, from here on, of the facts it takes.
    let through = Box::pin(succession::name_retracted(
        reads,
        &shared_metadata(from_ref(&view), &operator),
        &mut written,
        &mut shares,
        env,
    ))
    .await
    .map_err(refused)?;
    // The publish takes these out of the overlay.
    let withdrawn = overlay_retractions(&written, view.overlay());
    if let Some(asked) = &mut asked {
        for named in through {
            asked.named(named);
        }
        let primary = memory_layer();
        for fact in &withdrawn {
            asked.found(&primary, fact.clone(), true);
        }
    }
    // A declaration is read from the primary alone: one written into a
    // layer is refused before anything is settled.
    refuse_layered_declarations(&shares, through_stack)?;
    // Every write that lands nowhere is found at once, so that which one
    // the refusal names follows no order they were made in.
    let memory = memory_layer();
    let loopback = channel_layer();
    let lands = |layer: &Entity| {
        *layer == memory
            || *layer == loopback
            || held.contains(layer)
            || Scheme::of(layer).is_none()
            || through_stack && (is_session(layer) || is_channel(layer))
    };
    if let Some(refused) = unbound(shares.iter().filter(|(layer, _)| !lands(layer)), |_| true) {
        return Err(refused);
    }
    // A write into a channel is a dispatch: the first tick's stimulus,
    // read as a row of the channel, landing in no layer. One into the
    // loopback, `channel:`, is bound for no layer, as a dispatched
    // command is. A channel is one by its name: the publish creates one
    // the stack does not hold yet. A line alone has the loopback and no
    // other channel: a write into one was refused above, as one into a
    // session layer it does not hold was.
    let mut routed = Vec::with_capacity(shares.len());
    for (layer, share) in shares {
        if layer == loopback {
            transients.merge(share);
        } else if is_channel(&layer) {
            transients.merge(share.into_layer(layer));
        } else {
            routed.push((layer, share));
        }
    }
    let shares = routed;
    let (shares, primary) = route_shares(shares, &held, through_stack)?;
    if let Some(stack) = stack {
        refuse_unread_layers(&shares, stack)?;
    }
    written.apply(primary);
    // Only a link retracting something into a layer has a retraction
    // to check; every other commit goes on as it did, building no view
    // and boxing no future for it.
    let shares = if retracts_into_layers(&shares) {
        Box::pin(without_deduced_retractions(
            reads,
            shared_metadata(from_ref(&view), &operator),
            (&written, shares),
            asked.as_mut().map(|asked| (asked, durable.as_slice())),
            env,
        ))
        .await
        .map_err(refused)?
    } else {
        shares
    };
    // The link's commands and its writes into channels, before the rows
    // the channels' outside ends sent and the stack's revision rows join
    // its stimulus: what its publish lands on the stack's channels.
    let mut dispatched = transients.clone();
    let looped = take_dispatched(&mut dispatched);
    dispatched.merge(looped);
    // Through a stack, the revision of every layer that moved since the
    // stack last recorded it is the dispatch's stimulus, read as rows of
    // `session:`: a rule premised on a layer's revision fires when the
    // layer moved. A recording does not move the stack's own layer, so
    // its row is stimulus only when something else wrote into it since.
    // It is the first link's alone, the one on the branch: a later link of
    // the chain, on the staged revision, follows a link that read it.
    if let Some(stack) = stack
        && view.branch().is_some()
    {
        let recorded = Recorded {
            branch: &stack.branch,
            primary: view.revision(),
            observed: &stack.observed,
            memories: &stack.memories,
            channels: &stack.channels,
            own: &stack.own,
        };
        transients.merge(recorded.stimulus().into_layer(session_layer()));
        transients.merge(stack.received.clone());
    }
    let (mut changes, mut aside, mut deferred) = Box::pin(succession::settle(
        composite.clone(),
        shared_metadata(from_ref(&view), &operator),
        &written,
        env,
    ))
    .await?;
    // Beside everything the commit waits for from the first round to the
    // write: what is read ahead may hold what a read of the commit waits for,
    // so once begun it is run on, to its end and past the write. Dropped with a
    // block still on its way, it would leave the next commit to ask for that
    // one again, or not, by which of the two came first. A remote that does not
    // answer holds the commit up for [`HELD_UP`] at most. It begins when the
    // commit first asks a remote: one that finds all it reads here reads
    // nothing more.
    let parent = amend.is_none().then_some(line.1);
    let mut log = written.log().iter();
    let retracts = log.any(|(_, _, change)| change.asserted().is_none());
    let reads_ahead =
        deferred.is_some() || retracts || written.holds_rules() || written.holds_effects();
    let begun = AtomicBool::new(false);
    let mut ahead = OptionFuture::from(reads_ahead.then(|| {
        let overlay = shared_metadata(from_ref(&view), &operator);
        let composite = composite.clone();
        let fetching = Routes::of(env).asked();
        let (written, begun) = (&written, &begun);
        Box::pin(async move {
            fetching.await;
            begun.store(true, Ordering::Relaxed);
            succession::look_ahead(composite, overlay, written, parent, env).await;
        })
    }))
    .fuse();
    // A rule the link retracts does not fire in it.
    let retracted = withdraw::retracted_rules(&changes);
    if !retracted.is_empty() {
        Box::pin(withdraw::withdraw_retracted_rules(
            &view.to_source(),
            &retracted,
            &mut changes,
            env,
        ))
        .await?;
    }
    // An upgrade takes a body from an entity to install it elsewhere. It
    // uninstalls nothing, and a body it leaves there stays.
    let mut uninstalled = match written.restates() {
        true => Vec::new(),
        false => withdraw::uninstalled_rules(&changes),
    };
    if !uninstalled.is_empty() {
        uninstalled = Box::pin(withdraw::withdraw_uninstalled_rules(
            &view.to_source(),
            &uninstalled,
            &mut changes,
            env,
        ))
        .await?;
    }
    // The link's own writes into layers are its first tick: the rounds
    // read each layer as that tick leaves it, and they are stimulus of
    // the first round, as the link's writes into the primary are.
    for (layer, share) in &shares {
        changes.merge(share.clone().into_layer(layer.clone()));
    }
    let asleep = earlier.asleep();
    // Beside the first induction it is asked whether the writes change
    // anything at all. Where they do not, that one is dropped, and the next
    // reacts to nothing of them, as where it had settled them itself.
    let unsettled = deferred.is_some() && shares.is_empty();
    let mut idle = unsettled.then(|| {
        let overlay = shared_metadata(from_ref(&view), &operator);
        let settled = succession::unchanged(composite.clone(), overlay, &written, env);
        (settled, transients.clone())
    });
    // Twice at most: once the writes are settled they are not again.
    let mut stimulus = transients;
    let ran = loop {
        let raced = {
            // Pinned where it is made, and waited for in one place: it is
            // large, each move of it costs, and what is held at two waits
            // shares its room with nothing else of this commit's.
            let mut induction = pin!(induce(
                &view,
                Reads {
                    composite: &composite,
                    durables: stack.map_or(&[], |stack| &stack.durables),
                    stacked: stack.is_some(),
                    state: stack.map(|stack| &*stack.state),
                    asleep: &asleep,
                    withdrew: &[],
                    declarations: written.declarations(),
                    sent: &dispatched,
                    restates: written.restates(),
                    report: written.report(),
                    firing,
                },
                Writes {
                    changes: &mut changes,
                    deferred: deferred.as_mut(),
                },
                stimulus,
                Some(Held {
                    layers: &held,
                    creates: through_stack,
                    durable: &durable,
                }),
                env,
            ));
            let induction = pin!(beside(induction.as_mut(), &mut ahead));
            first(induction, idle.take()).await
        };
        let induced = match raced {
            Ok(induced) => induced?,
            Err(((cells, without), start)) => {
                succession::replace(&mut changes, cells);
                if let Some(deferred) = &mut deferred {
                    deferred.close();
                }
                Induction::Settled(start, without)
            }
        };
        match induced {
            Induction::Ran(ran) => break ran,
            Induction::Settled(start, without) => {
                aside.extend(without);
                stimulus = start;
            }
        }
    };
    let (induced, rounds, ran, induced_aside, asserted, mut owing, gone) = *ran;
    aside.extend(induced_aside);
    // What the rules derived is not checked against the place limit. A
    // rule can copy a peer's decimal past it, and refusing the commit
    // would refuse every later one too, since the fact stays in the
    // induction lag. It lands as a peer's would, and every read through a
    // decimal or integer type omits it (#1159).
    // The link's own writes into layers are its first tick; what the
    // rules derived into a layer follows, one tick per round that wrote
    // one, routed the same way. Induction left every round's writes in
    // `changes` too, merged, for the rounds to read: they land tick by
    // tick instead, so the merged copy is dropped.
    changes.take_shares();
    let mut ticks = Vec::with_capacity(1 + rounds.len());
    for round in rounds {
        // What a rule derived is not refused as the link's own writes are:
        // the rule may be one a peer wrote, and data this replica did not
        // write never makes its commits fail. A write into a durable layer
        // the stack does not hold, or on a branch alone into any layer but
        // the primary and `session:`, was set aside as the rule fired, so
        // every round routes; a declaration it writes into a layer lands
        // there, and one no stack can build is set aside by the stack that
        // opens it ([`crate::SetAsideLayer`]).
        let (derived, primary) = route_shares(round, &held, through_stack)?;
        changes.merge(primary);
        if !derived.is_empty() {
            ticks.push(derived);
        }
    }
    // A rule body a rule's firing retracted is withdrawn as one the
    // link retracts itself, and the index facts are settled under every
    // entity a body is retracted from, once every write is in.
    let retracted = withdraw::retracted_rules(&changes);
    if !retracted.is_empty() {
        beside(
            Box::pin(withdraw::settle_retracted_rules(
                &view.to_source(),
                &retracted,
                &uninstalled,
                &mut changes,
                env,
            )),
            &mut ahead,
        )
        .await?;
    }
    // Boxed, and only where a rule may go: most commits withdraw none.
    let written_in = || shares.iter().chain(ticks.iter().flatten());
    let withdraws = !retracted.is_empty()
        || withdraw::unfiles(&changes)
        || written_in().any(|(_, share)| share.has_recorded());
    if withdraws {
        let primary = view.to_source();
        let withdrawn = withdraw::withdrawals(&changes, &primary, written_in(), &composite, env);
        owing.withdraw(Box::pin(withdrawn).await?);
    }
    let machinery = machinery(&changes);
    // The layers the link declares in the primary, looked for only in a
    // link through a stack that writes a declaration at all.
    let declared = if machinery.declarations && stack.is_some() {
        declared_in(&changes)
    } else {
        Vec::new()
    };
    // The durable layers the stack drops as this link publishes, by the
    // declarations its rules leave: what is asserted into one no read
    // would answer.
    let dropped = match stack {
        Some(stack) if !durable.is_empty() && !declared.is_empty() => {
            let source = view.to_source();
            let session = source.overlay();
            let session = session.extending(retractions(
                overlay_retractions(&written, session).into_iter(),
            ));
            stack
                .layout
                .withdrawn(durable.iter().cloned(), &session, &declared)
        }
        _ => Vec::new(),
    };
    // A write of the link's own into one is refused, nothing written. A
    // retraction from one loses nothing.
    let lost = shares.iter().filter(|(layer, _)| dropped.contains(layer));
    if let Some(refused) = unbound(lost, |change| change.asserted().is_some()) {
        return Err(refused);
    }
    // What a rule asserted into one stays in it, and is reported: a
    // peer may have written the rule, so it refuses nothing.
    aside.extend(
        asserted
            .iter()
            .filter(|derived| dropped.contains(&derived.layer))
            .map(|derived| (derived.rule.clone(), derived.hidden())),
    );
    // The link's own writes into layers are its first tick.
    if !shares.is_empty() {
        ticks.insert(0, shares);
    }
    // Rules that wait run over what came meanwhile, and by then nothing tells
    // that this replica took one back itself.
    if view.branch().is_none() {
        owing.withdrew.clone_from(&earlier.withdrew);
    }
    if owing.waits() || earlier.waits() {
        let writes = rules_written(&changes, &ticks);
        if !writes.is_empty() {
            let durables = stack.map(|stack| &stack.durables[..]).unwrap_or_default();
            let held = |layer: &Entity| match *layer == memory_layer() {
                true => view.revision().map(|head| head.tree.clone()),
                false => {
                    let mut durables = durables.iter();
                    let durable = durables.find(|durable| durable.layer == *layer)?;
                    Some(durable.revision.as_ref()?.tree.clone())
                }
            };
            let archive = ArchiveScope::new(view.subject());
            beside(
                Box::pin(withdrew(&mut owing, &writes, held, &archive, erased(env))),
                &mut ahead,
            )
            .await;
        }
    }
    // The durable layers' pointers are the stack's to write, as machinery,
    // past the refusal of a `dialog.` relation the link's own writes and
    // its rules meet: a sync's merge names them (`StackContext::pointers`),
    // and so does each layer the link writes into, below. A layer the
    // sync's merge repoints then stands where the tree the link mints
    // points it, read back below. A link that writes none pays a probe of
    // two cells per durable layer.
    let mut pointers = match stack {
        Some(stack) => stack.pointers.clone(),
        None => Changes::new(),
    };
    let repointed: Vec<&DurableLayer> = stack
        .iter()
        .flat_map(|stack| stack.durables.iter())
        .filter(|durable| writes_pointer(&pointers, &durable.layer))
        .collect();
    let mut durables = match stack {
        Some(stack) => beside(
            Box::pin(mint_durables(
                &stack.state,
                &stack.durables,
                &mut ticks,
                &mut pointers,
                &mut aside,
                staged,
                asked.as_mut(),
                &operator,
                env,
            )),
            &mut ahead,
        )
        .await
        .inspect(|stood| stack.state.keep_missed(take(&mut owing.missed), stood))?,
        None => staged,
    };
    let Machinery {
        triggers: touches,
        rules: touches_rule_facts,
        ..
    } = machinery;
    let previous = view.revision().cloned();
    let mut machinery = beside(
        pin!(store_assets(&view, changes.take_assets(), env)),
        &mut ahead,
    )
    .await?;
    if !pointers.is_empty() {
        machinery.extend(pointers.into_instructions());
    }
    // The attributes the link declares and withdraws are the engine's own
    // writes, machinery past the refusal of a `dialog.` relation the
    // link's own writes meet: no statement can write them.
    // A link that declares nothing builds no source for it.
    // The identifiers the link revokes, which the revocations cached at
    // the head it mints hold beside those carried (see
    // `carry_revocations`).
    let revoked: Vec<String> = written
        .declarations()
        .revoked()
        .map(str::to_owned)
        .collect();
    if !written.declarations().is_empty() {
        let declarations = written.declarations().clone();
        let source = view.to_source();
        machinery.extend(
            beside(
                Box::pin(declarations.instructions(&source, env)),
                &mut ahead,
            )
            .await?,
        );
    }
    // What the engine alone wrote of the link's changes (a rule
    // installed, a concept marked, a layer declared: see
    // `Update::record`) is machinery; the rest is the application's, and
    // a `dialog.` relation in it is refused. A link holding any is
    // checked here and written whole as machinery, in one pass; one
    // holding none is written as the application's, the tree refusing.
    let scope = if changes.has_recorded() {
        if let Some(the) = changes.reserved_application_write() {
            return Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
                the.to_string(),
            )));
        }
        WriteScope::Machinery
    } else {
        WriteScope::Application
    };
    let rule_cache = view.rule_cache();
    // Kept where something may be set aside: the view goes with the write.
    let reporting = (deferred.is_some() || !aside.is_empty() || !gone.is_empty())
        .then(|| Box::new(view.to_source()));
    let rule_edits = if touches_rule_facts {
        RuleEdit::of(&changes, &rule_cache, own_rules.get_or_insert_default())
    } else {
        None
    };
    let filed = match touches {
        true => filed(&changes),
        false => Some(TriggerFootprint::default()),
    };
    let tells = asked
        .is_some()
        .then(|| shared_metadata(from_ref(&view), &operator));
    let mut told = Vec::new();
    let writes = owing.woke || !owing.alone.installed.is_empty();
    let outcome = beside(
        pin!(
            Mint {
                view,
                changes: changes.into_stream(),
                entries: Vec::new(),
                machinery,
                scope,
                allow_empty,
                canonicalize,
                amend,
                told: asked.is_some().then_some(&mut told),
                deferred: deferred
                    .as_ref()
                    .filter(|deferred| deferred.is_open())
                    .map(|deferred| (deferred, &mut aside)),
                rebuild: None,
                keeps_level: false,
                entry: names.filter(|_| writes).map(|names| Before {
                    names,
                    owing: owing.clone(),
                    wrote: durables
                        .iter()
                        .filter_map(|stood| {
                            let revision = stood.revision.as_ref()?;
                            Some((stood.layer.clone(), revision.tree.clone()))
                        })
                        .collect(),
                }),
            }
            .perform(env, |_, _| line)
        ),
        &mut ahead,
    )
    .await?;
    if begun.load(Ordering::Relaxed) && !ahead.is_terminated() {
        select(&mut ahead, pin!(sleep(HELD_UP))).await;
    }
    drop(ahead);
    // What a rule derived and was set aside, and a rule a write was settled
    // without, is reported in `session:`,
    // `dialog.rule/set-aside` of the rule, why, replacing what an earlier
    // commit said of the rule: the stack's own layer, or a branch alone's
    // overlay. It lands with the commit, a query sees it once the commit
    // lands, and it is read by no rule of this commit. What an earlier commit
    // said of a cycle a rule of which is withdrawn is taken back.
    if let Firing::Over(run) = firing {
        run.aside.lock().extend(aside.iter().cloned());
    }
    if let Some(reporting) = reporting.filter(|_| !aside.is_empty() || !gone.is_empty()) {
        let session = match stack {
            Some(stack) => &stack.own,
            None => reporting.overlay(),
        };
        let report = set_aside_report(aside, &gone, session);
        if !report.is_empty() {
            ticks.push(vec![(session_layer(), report)]);
        }
    }
    if let Some(mut asked) = asked {
        for (fact, held) in told {
            asked.found(&memory, fact, held);
        }
        // Read off what stood before the link, once the link has read each of
        // these cells to write it: nothing is fetched for it.
        let asserted = asked.asserted();
        if let Some(metadata) = tells.as_ref().filter(|_| !asserted.is_empty()) {
            let replaced = succession::replaced(reads, metadata, asserted, env);
            asked.replaced(Box::pin(replaced).await);
        }
        asked.tell();
    }
    if let Outcome::Minted(minted) = &outcome {
        if let Some(stack) = stack {
            for durable in repointed {
                let claims = Box::pin(durable.claims_in(&minted.revision.tree, env)).await?;
                durables.retain(|stood| stood.layer != durable.layer);
                durables.push(Stood::read(&stack.state, durable.layer.clone(), claims));
            }
        }
        if let Some(filed) = filed {
            carry_footprint(&rule_cache, previous.as_ref(), &minted.revision, filed);
        }
        carry_revocations(
            &rule_cache,
            previous.as_ref(),
            &minted.revision,
            revoked.iter().map(String::as_str),
        );
        if !touches_rule_facts {
            rule_cache.carry_rules_root(
                previous.as_ref().map(|revision| *revision.tree.hash()),
                Some(*minted.revision.tree.hash()),
            );
        } else if let Some(edits) = rule_edits {
            rule_cache.carry_graph(
                previous.as_ref().map(|revision| *revision.tree.hash()),
                Some(*minted.revision.tree.hash()),
                edits,
                own_rules.get_or_insert_default(),
            );
        }
    }
    Ok((
        outcome, induced, ticks, durables, dispatched, ran, declared, owing, withdrawn,
    ))
}

/// Whether any of `shares` retracts a fact: what
/// [`without_deduced_retractions`] has to look at.
fn retracts_into_layers(shares: &[(Entity, Changes)]) -> bool {
    shares.iter().any(|(_, share)| {
        share
            .iter()
            .any(|(_, _, change)| matches!(change, Change::Retract(_)))
    })
}

/// Refuse a commit writing a deductive rule that causes a relation on a
/// cycle of rules to be concluded or read there under two types
/// (`RuleError::TypedRecursion`, [`TypedCycle::caused`]): it, among the
/// rules in force once the commit's retractions are applied, gives the
/// cycle a type it did not have without the commit. Nothing of the commit
/// is written. A relation typed twice already, by a peer's rules or an
/// older release's, refuses nothing for being there: a rule of it is set
/// aside ([`QuarantineReason::TypedRecursion`]), and counts for nothing. A
/// rule the commit brings that reads would set aside so, for any relation
/// it concludes, is refused, since its author can act on it here.
///
/// So is one closing a cycle through an absence test, which reads would set
/// a rule aside over that they leave in force without the commit
/// (`RuleError::Deepens` where the cycle makes a value deeper each time
/// round, `RuleError::Unkept` where a rule asks of a relation on it what the
/// rows of a cycle do not keep, else `RuleError::Closes`). One that tests for what it concludes by
/// itself is refused before that ([`refuse_self_test`]).
///
/// Only a commit writing a rule that may be on such a cycle, or may put a
/// rule in force that is, is analysed
/// ([`may_be_refused`]).
///
/// The rules are read where they are. A replica holding part of them
/// fetches the rest, and where it cannot fetch one now the commit is not
/// refused for it: the commit is judged without the rules waiting for a
/// relation when one of those is out of reach, and not at all when a rule
/// the written ones may recur through is. A recursion let through so is
/// set aside by every read, as a peer's is, and the commit's report, where
/// it has one, says the check was not whole ([`Entry::RecursionUnchecked`]).
///
/// Returns the graph of `rules`, for the one the line holds after the
/// commit.
///
/// [`QuarantineReason::TypedRecursion`]: dialog_query::session::QuarantineReason::TypedRecursion
async fn refuse_recursion(
    composite: &Composite,
    metadata: Ephemeral,
    changes: &Staged,
    rules: Vec<DeductiveRule>,
    env: &Erased<'_>,
) -> Result<RuleGraph, CommitError> {
    let layers = || {
        let shares = changes
            .shares()
            .iter()
            .filter(|(layer, _)| !is_channel(layer))
            .map(|(layer, share)| Staged::from(share.clone()).in_layer(layer.clone()));
        once(changes.clone()).chain(shares).collect::<Vec<_>>()
    };
    let beneath = QueryEnv::over(composite.clone(), metadata, env);
    // The graph of the rules held clears most commits, by name alone. It
    // never refuses one: any it does not clear, and any beside a rule this
    // replica cannot read, is judged by the program itself.
    // Only what the rules written can reach is read, for both.
    let (view, unheld) = beneath.noting_unheld();
    let own = RuleGraph::written(&rules);
    let unchecked = || {
        if let Some(report) = changes.report() {
            let mut rules: Vec<Entity> = rules.iter().map(DeductiveRule::this).collect();
            rules.sort();
            rules.dedup();
            report.record(Entry::RecursionUnchecked { rules });
        }
    };
    let withdrawing = OnceLock::new();
    let leaving = |rule: &Entity| leaves(withdrawing.get_or_init(layers), rule);
    let Some(held) = unheld.pass(view.rules_around(&own, leaving).await)? else {
        unchecked();
        return Ok(own);
    };
    if !may_be_refused(&held, &own) {
        #[cfg(test)]
        beneath
            .assert_judged(layers(), rules.clone(), &None, true)
            .await;
        return Ok(own);
    }
    let (view, unheld) = beneath.noting_unheld();
    let waiting = unheld.pass(view.awaiting(&held, &own).await)?;
    if waiting.is_none() {
        unchecked();
    }
    let waiting = waiting.unwrap_or_default();
    let (view, unheld) = beneath.deriving(&held, &own);
    #[cfg(test)]
    let written = rules.clone();
    let judged = view.commits_recursion(layers(), rules.clone(), &waiting);
    let Some(caused) = unheld.pass(judged.await)? else {
        unchecked();
        return Ok(own);
    };
    #[cfg(test)]
    beneath
        .assert_judged(layers(), written, &caused, false)
        .await;
    match caused {
        Some((rule, reason)) => Err(CommitError::InvalidRule { rule, reason }),
        None => Ok(own),
    }
}

/// Refuse a commit writing a rule that tests, under `unless`, for what it
/// concludes itself (`RuleError::TestsItself`): the first of `rules`, by
/// identity, that does. What it concludes of that relation answers nothing
/// beside any other rules, so its author is told rather than left to find it
/// set aside.
///
/// Not one held here already, a peer's or an older release's, which the
/// commit does not bring: a document saved again is not refused for it. Where
/// this replica cannot tell for now whether it holds the rule, the commit is
/// not refused, and its report, where it has one, says the check was not
/// whole.
async fn refuse_self_test(
    composite: &Composite,
    metadata: Ephemeral,
    changes: &Staged,
    rules: &[DeductiveRule],
    env: &Erased<'_>,
) -> Result<(), CommitError> {
    let mut refused: Vec<(Entity, &DeductiveRule, RuleError)> = rules
        .iter()
        .filter_map(|rule| {
            let reason = RuleError::tests_itself(rule)?;
            Some((rule.this(), rule, reason))
        })
        .collect();
    if refused.is_empty() {
        return Ok(());
    }
    refused.sort_by(|(one, ..), (other, ..)| one.cmp(other));
    let beneath = QueryEnv::over(composite.clone(), metadata, env);
    for (entity, rule, reason) in refused {
        let (view, unheld) = beneath.noting_unheld();
        match unheld.pass(view.holds_rule(rule).await)? {
            Some(true) => {}
            Some(false) => {
                return Err(CommitError::InvalidRule {
                    rule: entity,
                    reason,
                });
            }
            None => {
                if let Some(report) = changes.report() {
                    report.record(Entry::RecursionUnchecked {
                        rules: vec![entity],
                    });
                }
            }
        }
    }
    Ok(())
}

/// `shares` without each retraction of a fact no layer holds written and
/// a rule deduces.
///
/// Retracting a deduction does nothing: it holds while what it is deduced
/// from holds. Placed in a memory layer, the retraction of a fact the
/// layer does not hold is kept as a tombstone that hides the fact in the
/// lines beneath, and a fact of the same value written there later would
/// be hidden by a retraction of something that was never written. So it
/// is not placed. A retraction of a fact some layer holds written is
/// kept: that is the what-if a session layer is for. So is one of a fact
/// the durable layer it names holds, though a session layer hides it from
/// every read of the composite. And so is one of what the commit itself
/// writes: into the layer before it ([`without_unsaid`]), or into another one,
/// the primary by `written` among them, where the retraction hides it as it
/// would had that been a commit of its own.
///
/// Called for `shares` that [retract](retracts_into_layers) something.
/// `asked`, with the durable layers, is told what was found of the facts
/// retracted from the other ones; a durable layer's mint tells its own.
async fn without_deduced_retractions(
    composite: &Composite,
    metadata: Ephemeral,
    (written, mut shares): (&Staged, Vec<(Entity, Changes)>),
    mut asked: Option<(&mut Asked, &[Entity])>,
    env: &Erased<'_>,
) -> Result<Vec<(Entity, Changes)>, CommitError> {
    let view = QueryEnv::over(composite.clone(), metadata.clone(), env);
    for at in 0..shares.len() {
        let (layer, share) = &shares[at];
        let layer = layer.clone();
        let retracted: Vec<(Entity, CorpusRelation, Value)> = share
            .iter()
            .filter_map(|(of, the, change)| match change {
                Change::Retract(is) => Some((of.clone(), the.clone(), is.clone())),
                Change::Assert(..) | Change::AssertThrough(..) | Change::RetractThrough(..) => None,
            })
            .collect();
        for (of, the, is) in retracted {
            let stands = stands(&view, &the, &of, &is).await?;
            if let Some((asked, durable)) = &mut asked
                && !durable.contains(&layer)
            {
                let fact = Fact {
                    the: the.clone(),
                    of: of.clone(),
                    is: is.clone(),
                };
                let held = stands == Stands::Written
                    && taken_from(composite, &layer, &view, (&the, &of, &is)).await?;
                asked.found(&layer, fact, held);
            }
            if stands == Stands::Deduced
                && !stored_in(composite, &layer, &metadata, (&the, &of, &is), env).await?
            {
                let mut others = shares.iter().filter(|(other, _)| *other != layer);
                if says(written.cell(&the, &of), &is)
                    || others.any(|(_, share)| says(share.cell(None, &the, &of), &is))
                {
                    continue;
                }
                let (_, share) = &mut shares[at];
                let cell = share.take_cell(&the, &of);
                share.put_cell(the, of, without_unsaid(cell, &is));
            }
        }
    }
    Ok(shares)
}

/// `cell`, the changes of one cell of a layer that does not store `is`,
/// without each retraction of `is` that finds nothing to take.
///
/// One that follows an assertion of `is` takes what that wrote, so it stays:
/// the fact would otherwise be left in the layer, though the commit took it
/// back. The assertion stays with it, since under cardinality one it also
/// replaces what the layer held. A second retraction finds nothing again,
/// and neither does one after another value took the place of `is`
/// ([`says_after`]).
fn without_unsaid(mut cell: Vec<Change>, is: &Value) -> Vec<Change> {
    let mut said = false;
    cell.retain(|change| {
        let taken = matches!(change, Change::Retract(value) if value == is);
        let before = said;
        said = says_after(before, change, is);
        !taken || before
    });
    cell
}

/// Whether the changes of `cell`, one after another, leave `is` written.
fn says(cell: &[Change], is: &Value) -> bool {
    cell.iter()
        .fold(false, |said, change| says_after(said, change, is))
}

/// Whether `is` is written once `change` is made, where it was if `said`. A
/// write under cardinality one takes the place of what is of its own
/// [stratum](Value::stratum) alone: a number leaves an entity where it is.
fn says_after(said: bool, change: &Change, is: &Value) -> bool {
    match change {
        Change::Retract(value) if value == is => false,
        Change::Assert(value, _) | Change::AssertThrough(value, _) if value == is => true,
        Change::Assert(value, Cardinality::One) | Change::AssertThrough(value, _) => {
            said && value.stratum() != is.stratum()
        }
        Change::Assert(..) | Change::Retract(_) | Change::RetractThrough(..) => said,
    }
}

/// Whether the durable layer `layer` of `composite` stores `the` of `of` as
/// `is`, read alone: what a session layer hides from a read of the composite
/// is there all the same. A memory layer's rows are never hidden from one.
async fn stored_in(
    composite: &Composite,
    layer: &Entity,
    metadata: &Ephemeral,
    (the, of, is): (&CorpusRelation, &Entity, &Value),
    env: &Erased<'_>,
) -> Result<bool, CommitError> {
    let mut lines = composite.sources.iter().zip(&composite.names);
    let Some((source, _)) = lines.find(|(_, name)| name.as_ref() == Some(layer)) else {
        return Ok(false);
    };
    let view = QueryEnv::over(Composite::of(source.clone()), metadata.clone(), env);
    written(&view, the, of, is).await
}

/// Whether a retraction from the memory layer `layer` takes the fact that
/// `view`, over `composite`, finds written: the layer stores it, or it reads
/// in the primary or a durable layer, where the retraction hides it. What
/// another memory layer alone stores goes on reading.
async fn taken_from(
    composite: &Composite,
    layer: &Entity,
    view: &QueryEnv<'_>,
    (the, of, is): (&CorpusRelation, &Entity, &Value),
) -> Result<bool, CommitError> {
    let selector = Selector::new()
        .the(the.clone())
        .of(of.clone())
        .is(is.clone());
    let mut elsewhere = false;
    for (held, memory) in &composite.memories {
        if !memory.scan(&selector).is_empty() {
            if held == layer {
                return Ok(true);
            }
            elsewhere = true;
        }
    }
    if !elsewhere {
        return Ok(true);
    }
    let durables = composite.names.iter().flatten().cloned();
    for line in once(memory_layer()).chain(durables) {
        let selector = selector.clone().in_layer(line);
        let mut rows = Provider::<Select<'_>>::execute(view, selector).await?;
        if rows.next().await.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether some layer `view` reads holds `the` of `of` written as `is`.
async fn written(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
    is: &Value,
) -> Result<bool, CommitError> {
    let selector = Selector::new()
        .the(the.clone())
        .of(of.clone())
        .is(is.clone());
    let mut rows = Provider::<Select<'_>>::execute(view, selector).await?;
    Ok(rows.next().await.is_some())
}

/// How a fact reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stands {
    /// Some layer holds it written.
    Written,
    /// By deduction alone.
    Deduced,
    /// Not at all.
    Nowhere,
}

/// How `the` of `of` is `is` as `view` reads: [`Stands::Deduced`] where no
/// layer holds it written and a read of deduced facts finds it.
async fn stands(
    view: &QueryEnv<'_>,
    the: &CorpusRelation,
    of: &Entity,
    is: &Value,
) -> Result<Stands, CommitError> {
    if written(view, the, of, is).await? {
        return Ok(Stands::Written);
    }
    // No layer holds it, so whatever answers is deduced. The read does not
    // ask for that: a relation on a cycle of rules cannot say it.
    let read = AttributeQuery::new(
        Term::from(Relation::from(the.clone())),
        Term::from(of.clone()),
        Term::Constant(is.clone()),
        Term::blank(),
        Some(Cardinality::Many),
    );
    let deduced = Box::pin(Application::perform(read, view).try_vec())
        .await
        .map_err(|error| CommitError::Induction(error.to_string()))?;
    Ok(match deduced.is_empty() {
        true => Stands::Nowhere,
        false => Stands::Deduced,
    })
}

/// What [`mint_link`] mints: the link's outcome on the primary, the
/// transients its rules emitted, its writes into memory layers tick by
/// tick, the trees it minted for durable layers, by layer, the
/// commands it dispatched itself, how many ticks its induction ran, the
/// layer declarations it wrote into the primary, what its rules owe the
/// durable layers, and the facts its own writes take out of the session
/// overlay.
pub(super) type Link = (
    Outcome,
    Changes,
    Vec<Vec<(Entity, Changes)>>,
    Vec<Stood>,
    Changes,
    u32,
    Vec<Written>,
    Outstanding,
    Vec<Fact>,
);

/// How many durable layers one link mints at once.
const LAYERS_TOGETHER: usize = 16;

/// What the writes of one link into a durable layer come to.
struct Landed {
    /// Where the layer stands.
    stood: Stood,
    /// The claims the layer's pointer retracts, when the pointer is to be
    /// written: `None` for a layer that stands where it stood.
    retract: Option<Vec<Pointed>>,
    /// The rules set aside in settling the writes, each with why.
    without: Vec<(Entity, String)>,
}

/// Take the writes into `durables` out of `ticks` and mint each
/// layer's, every tick of them together, as the layer's next tree: on
/// the tree an earlier link of the chain minted for it (`staged`), or on
/// the one the primary pointed it at when the dispatch began. The writes
/// are settled against the layer as a commit on it would settle them.
/// Each layer a write moved gets its pointer facts in `pointers`, which
/// the primary's commit writes as machinery, naming the tree it was
/// minted at. Answers the minted
/// revisions, by layer, `staged` among them. Nothing is published: the
/// primary's commit is what names them.
///
/// A layer whose readable claims name more than one revision, or stand
/// beside a claim this replica cannot read
/// ([`DurableLayer::contested`]), and whose pointer this link does not
/// already name, has its claims merged first ([`merge_claims`]), as a
/// sync merges them, and the writes build on the merge: the newest
/// claim, merged with every other this replica can read. When the newest
/// claim is one this replica cannot read, the write is refused with
/// [`CommitError::LayerUnread`], naming the layer and the block. Every
/// claim the merge descends from is retracted beside the pointer to what
/// the writes mint. Built on one claim, the next revision of this
/// replica's line would claim every revision of the line up to its
/// edition, its own write on another claim among them, which its tree
/// does not hold, and the next merge would screen that write out as seen
/// and removed.
///
/// A claim this replica cannot read is never retracted and never
/// superseded: the pointer is then written beside it ([`point`]), and
/// the tree minted on a line named for the claims left beside
/// ([`Durables::lineage`]), so whichever replica reads both merges them
/// and keeps every write of each.
#[allow(clippy::too_many_arguments)]
async fn mint_durables<Env>(
    state: &Durables,
    durables: &[DurableLayer],
    ticks: &mut Vec<Vec<(Entity, Changes)>>,
    pointers: &mut Changes,
    aside: &mut Vec<(Entity, String)>,
    mut staged: Vec<Stood>,
    mut asked: Option<&mut Asked>,
    operator: &Capability<Operator>,
    env: &Env,
) -> Result<Vec<Stood>, CommitError>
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
        + Provider<Identify>
        + Provider<Attest>
        + Provider<ArchiveLoad>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<BlobLoad>
        + Provider<dialog_corpus::Preload>
        + Provider<dialog_corpus::Speculation>
        + Provider<Fork<RemoteSite, Resolve>>
        + TreeEnv
        + Holds
        + ConditionalSync
        + 'static,
{
    if durables.is_empty() {
        return Ok(staged);
    }
    let mut writes: Vec<(Entity, Changes)> = Vec::new();
    for tick in ticks.iter_mut() {
        let (into, rest): (Vec<_>, Vec<_>) = take(tick)
            .into_iter()
            .partition(|(layer, _)| durables.iter().any(|durable| durable.layer == *layer));
        *tick = rest;
        merge_shares(&mut writes, into);
    }
    ticks.retain(|tick| !tick.is_empty());
    // No layer's mint reads what another's writes, so the layers are read
    // together. What each comes to is taken in the order of the writes, the
    // first refusal included.
    let finds: Vec<Finds<'_>> = writes.iter().map(|_| Finds::over(state)).collect();
    let mut minting = Vec::with_capacity(writes.len());
    for ((layer, share), finds) in writes.into_iter().zip(&finds) {
        let Some(durable) = durables.iter().find(|durable| durable.layer == layer) else {
            continue;
        };
        let at = staged.iter().position(|stood| stood.layer == layer);
        let earlier = at.map(|at| staged.remove(at));
        let pointed = writes_pointer(pointers, &layer);
        let tells = asked.is_some();
        let rules = writes_rules(&share);
        minting.push(Box::pin(async move {
            // A write that cannot read through the tree it would build on
            // takes that tree out of the layer and is made again: at most
            // once a claim, and once more for a read that answered when
            // asked of the local archive.
            let mut again = durable.contested.len() + durable.unread.len() + 3;
            let mut answered = false;
            let mut told = Vec::new();
            loop {
                told.clear();
                let minting = mint_durable(
                    finds,
                    durable,
                    &share,
                    earlier.clone(),
                    pointed,
                    operator,
                    tells.then_some(&mut told),
                    &mut answered,
                    env,
                );
                let minted = match Box::pin(minting).await {
                    Ok(Ok(landed)) => Ok((durable, landed, told, rules)),
                    Ok(Err(_)) if again > 0 => {
                        again -= 1;
                        continue;
                    }
                    Ok(Err(error)) | Err(error) => Err(error),
                };
                return minted;
            }
        }));
    }
    let mut minting = stream::iter(minting).buffered(LAYERS_TOGETHER);
    while let Some(minted) = minting.next().await {
        let (durable, landed, told, rules) = minted?;
        if let Some(asked) = &mut asked {
            for (fact, held) in told {
                asked.found(&durable.layer, fact, held);
            }
        }
        let Some(Landed {
            stood,
            retract,
            without,
        }) = landed
        else {
            continue;
        };
        aside.extend(without);
        if let (Some(retract), Some(revision)) = (retract, &stood.revision) {
            let apart = stood.apart.is_some();
            point(pointers, &stood.layer, revision, &retract, apart);
            if rules {
                note_rules(pointers, &stood.layer, revision, apart);
            }
        }
        staged.push(stood);
    }
    Ok(staged)
}

/// Whether `share` writes or takes back a fact that the layer it is minted
/// into is noted to have changed for ([`is_noted_attribute`],
/// [`note_rules`]).
fn writes_rules(share: &Changes) -> bool {
    let named = share.iter().map(|(_, the, _)| the);
    let mut every = named.chain(share.iter_in().map(|(_, _, the, _)| the));
    every.any(is_noted_attribute)
}

/// Mint `share`, the writes of one link into the durable layer
/// `durable`, as the layer's next tree, on the tree `earlier`, an
/// earlier link of the chain, left it at, or on what the claims of its
/// pointer name ([`mint_durables`], which writes the layer's pointer).
/// `pointed` says that the link names the layer's pointer already. `None`
/// when the writes leave a layer that stands nowhere as it was.
///
/// `Err` of the failure, inside `Ok`, when the write could not read
/// through the tree it builds on and that tree is now held as one that
/// does not read through
/// ([`Finds::fault`]), or the
/// read answered when asked of the local archive alone: the caller mints
/// again. Made again, the write finds the layer's newest claim among the
/// claims naming that tree, and is refused with
/// [`CommitError::LayerUnread`]: it is never built on an older claim, or
/// beside the newest. The cells the write settles
/// against are what is asked of the local archive, and a mint reads more
/// of the tree than those (the path of each index it writes): a write
/// that fails again once they answered, `answered`, holds the tree as
/// one that does not read through as well. A read this replica's own
/// storage failed to answer, or answered with bytes that are not the
/// block, fails.
///
/// A share that retracts is no different: one that cannot read through
/// the tree it builds on holds that tree as one that does not read
/// through, and made again is refused with [`CommitError::LayerUnread`],
/// as an assertion is, whatever ran before it. A retraction of a fact
/// the tree it builds on does not hold, minted beside an older claim it
/// cannot read through, fails with [`CommitError::RetractionUnread`]
/// when that claim may hold the fact ([`retracts_beside`]): a tree built
/// beside another holds no retraction of what that one holds.
#[allow(clippy::too_many_arguments)]
async fn mint_durable<Env>(
    state: &Finds<'_>,
    durable: &DurableLayer,
    share: &Changes,
    earlier: Option<Stood>,
    pointed: bool,
    operator: &Capability<Operator>,
    told: Option<&mut Vec<(Fact, bool)>>,
    answered: &mut bool,
    env: &Env,
) -> Result<Result<Option<Landed>, CommitError>, CommitError>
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
        + Provider<Identify>
        + Provider<Attest>
        + Provider<ArchiveLoad>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<BlobLoad>
        + Provider<dialog_corpus::Preload>
        + Provider<dialog_corpus::Speculation>
        + Provider<Fork<RemoteSite, Resolve>>
        + TreeEnv
        + Holds
        + ConditionalSync
        + 'static,
{
    let layer = durable.layer.clone();
    // The claims the pointer this link writes retracts, the readable
    // claims it leaves beside, the claims it cannot read, the line it
    // mints on when any claim is left unmerged, and whether a merge
    // moved the layer.
    let mut retract: Vec<Pointed> = Vec::new();
    let mut beside: Vec<Pointed> = Vec::new();
    let mut unread: Vec<(Pointed, Unread)> = Vec::new();
    let mut apart = durable.apart.clone();
    let mut moved = false;
    // Whether the standing claim, the only one the stack holds of the
    // layer, names a tree found not to read through since the stack read
    // it.
    let standing = durable
        .revision
        .as_ref()
        .filter(|revision| state.is_faulted(&revision.tree))
        .and_then(|revision| Pointed::naming(&layer, revision));
    let base = match earlier {
        // A layer an earlier link of the chain minted for stands on
        // that link's tree. Its pointer, written under `last`,
        // retired every claim; written beside claims it left
        // unmerged, it is retracted by name.
        //
        // The block a write of this link could not read under that tree
        // is one of a claim the layer stood at when the chain began, since
        // this replica holds what the chain minted: the write is refused
        // as one into the layer standing at that claim, naming its tree.
        Some(stood) => {
            if let Some(tree) = stood.revision.as_ref().map(|revision| &revision.tree)
                && let Some(why) = state.faulted(tree)
            {
                let claimed = durable.revision.as_ref().map(|revision| &revision.tree);
                for tree in claimed
                    .into_iter()
                    .chain(durable.contested.iter().map(|claim| &claim.tree))
                {
                    state.fault(tree, why.clone());
                }
                return Err(CommitError::LayerUnread {
                    layer,
                    tree: claimed.unwrap_or(tree).clone(),
                    reason: why.reason,
                });
            }
            apart = stood.apart;
            (beside, unread) = match stood.left {
                Left::Written { beside, unread } => (beside, unread),
                Left::Read(claims) => (
                    claims
                        .readable
                        .into_iter()
                        .skip(1)
                        .map(|(claim, _)| claim)
                        .collect(),
                    claims.unread,
                ),
            };
            if apart.is_some()
                && let Some(revision) = &stood.revision
            {
                retract.extend(Pointed::naming(&layer, revision));
            }
            stood.revision
        }
        // Every claim of the layer is read again here, the ones the
        // stack could not read when it last read them included: one that
        // reads now is merged, as a sync merges it.
        None if (!durable.contested.is_empty()
            || !durable.unread.is_empty()
            || standing.is_some())
            && !pointed =>
        {
            let claims: Vec<Pointed> = durable
                .contested
                .iter()
                .chain(&durable.unread)
                .chain(&standing)
                .cloned()
                .collect();
            let merged = Box::pin(merge_claims(state, &layer, &claims, &[], None, env)).await?;
            // The layer stands at its newest claim: when that does not
            // read, the write has nothing to build on and fails, rather
            // than build on an older claim beside it.
            if let Some(newest) = elected(&claims)
                && let Some((claim, why)) = merged.unread.iter().find(|(claim, _)| claim == newest)
            {
                return Err(CommitError::LayerUnread {
                    layer,
                    tree: claim.tree.clone(),
                    reason: why.reason.clone(),
                });
            }
            retract = merged.retract;
            beside = merged.beside;
            unread = merged.unread;
            apart = merged.apart;
            moved = merged.moved;
            merged.revision
        }
        None => durable.revision.clone(),
    };
    // Where one of the trees the write builds on lacks a block an effect's
    // read missed, so does the one it mints.
    let built: Vec<TreeReference> = base
        .iter()
        .map(|base| &base.tree)
        .chain(retract.iter().map(|claim| &claim.tree))
        .filter(|tree| state.hands_on(tree))
        .cloned()
        .collect();
    let lineage = apart.as_ref().unwrap_or(&durable.lineage);
    let retracts = share
        .iter()
        .any(|(_, _, change)| matches!(change, Change::Retract(_)));
    if retracts {
        let left: Vec<&Pointed> = beside
            .iter()
            .chain(
                unread
                    .iter()
                    .map(|(claim, _)| claim)
                    .filter(|claim| state.is_faulted(&claim.tree)),
            )
            .collect();
        Box::pin(retracts_beside(
            state,
            &layer,
            share,
            base.as_ref(),
            &left,
            erased(env),
        ))
        .await?;
    }
    let minting = async {
        let view = durable.view_at(base.as_ref());
        let share = Staged::from(share.clone());
        let (mut settled, mut without, deferred) = Box::pin(succession::settle(
            Composite::of(view.to_source()),
            shared_metadata(from_ref(&view), operator),
            &share,
            env,
        ))
        .await?;
        if let Some(mut deferred) = deferred
            && let Some((cells, more)) = Box::pin(deferred.settle()).await?
        {
            succession::replace(&mut settled, cells);
            without.extend(more);
        }
        drop(view);
        let minted = Box::pin(durable.mint(base.as_ref(), settled, lineage, told, env)).await?;
        Ok((minted, without))
    };
    let (minted, without) = match minting.await {
        Ok(minted) => minted,
        Err(error) => {
            // Nothing to build on, nothing of a claim to read: the
            // failure is the write's own.
            let Some(base) = &base else {
                return Err(error);
            };
            // The cells the write settles against, read from the local
            // archive alone: what tells a tree this replica does not
            // hold all of from a store that failed.
            let archive = state.archive();
            let local = Local(erased(env));
            let locally = async {
                for (of, the, _) in share.iter() {
                    cell(&archive, &base.tree, the, of, &local).await?;
                }
                Ok(())
            };
            // A failure naming a block, and not one of bytes this replica
            // holds that do not verify, is a read of the tree.
            let reason = read_failure(&error);
            let unheld = !corrupt(&error) && reason.contains("blake3#");
            let judged = match judge(error, locally).await? {
                Ok(()) if *answered && unheld => Err(Unread::away(reason.clone())),
                judged => judged,
            };
            return match judged {
                // An assertion and a retraction alike: the tree is held
                // as one that does not read through, and the write is
                // made again, which finds the layer's newest claim among
                // the claims naming it and is refused with `LayerUnread`.
                Err(why) => {
                    // The tree the write builds on, and every claim it
                    // was merged from: which of them holds the block
                    // that does not read is not known, and a write built
                    // beside them all loses nothing.
                    state.fault(&base.tree, why.clone());
                    for claim in &retract {
                        state.fault(&claim.tree, why.clone());
                    }
                    Ok(Err(CommitError::Induction(format!(
                        "{layer} does not read through: {}",
                        why.reason
                    ))))
                }
                Ok(()) => {
                    *answered = true;
                    Ok(Err(CommitError::Induction(format!(
                        "a write into {layer} could not read the tree it builds on: {reason}"
                    ))))
                }
            };
        }
    };
    let revision = match minted {
        Some(minted) => {
            moved = true;
            state.inherit(&minted.tree, built.iter());
            minted
        }
        None => match base {
            Some(base) => base,
            None => return Ok(Ok(None)),
        },
    };
    Ok(Ok(Some(Landed {
        stood: Stood {
            layer,
            revision: Some(revision),
            apart,
            left: Left::Written { beside, unread },
        },
        retract: moved.then_some(retract),
        without,
    })))
}

/// Refuse `share`, a write into `layer` that retracts, when one of its
/// retractions takes out a fact that `base`, the revision the write
/// builds on, does not hold, and one of `left`, the claims the write is
/// minted beside, may hold it: a tree built beside another holds no
/// retraction of what that one holds, so landed there the retraction
/// would take nothing out, and the fact would be back at the next merge.
/// A claim may hold it when its tree holds it, or when the cell does not
/// read in its tree for a block this replica does not hold and cannot
/// fetch now; the refusal is [`CommitError::RetractionUnread`], naming
/// the tree and what could not be read. A retraction of a fact `base`
/// holds is made on `base` and merged with the claims beside as any
/// other write. A read this replica's own storage failed to answer, or
/// answered with bytes that are not the block, fails.
///
/// `left` holds the claims a write cannot read through: one whose tree
/// is held as not reading through, and one a merge could not read
/// through. A claim whose revision this replica never read is not among
/// them: the layer never stood at what it holds.
async fn retracts_beside(
    state: &Finds<'_>,
    layer: &Entity,
    share: &Changes,
    base: Option<&Revision>,
    left: &[&Pointed],
    store: &dyn TreeEnv,
) -> Result<(), CommitError> {
    if left.is_empty() {
        return Ok(());
    }
    let archive = state.archive();
    let local = Local(store);
    for (of, the, change) in share.iter() {
        let Change::Retract(value) = change else {
            continue;
        };
        if let Some(base) = base {
            match cell(&archive, &base.tree, the, of, store).await {
                Ok(held) if held.iter().any(|(held, _)| held == value) => continue,
                Ok(_) => {}
                // The mint meets the same read, and judges it.
                Err(_) => continue,
            }
        }
        for claim in left {
            let reason = match cell(&archive, &claim.tree, the, of, store).await {
                Ok(held) if held.iter().any(|(held, _)| held == value) => format!(
                    "the tree holds {the} of {of}, and does not read through: {}",
                    state
                        .faulted(&claim.tree)
                        .map(|why| why.reason)
                        .unwrap_or_else(|| "a merge could not read it".into())
                ),
                Ok(_) => continue,
                Err(error) => {
                    let locally = async { Ok(cell(&archive, &claim.tree, the, of, &local).await?) };
                    match judge(error.into(), locally).await? {
                        Ok(held) if held.iter().all(|(held, _)| held != value) => continue,
                        Ok(_) => format!("the tree holds {the} of {of}, and does not read through"),
                        Err(why) => why.reason,
                    }
                }
            };
            return Err(CommitError::RetractionUnread {
                layer: layer.clone(),
                tree: claim.tree.clone(),
                reason,
            });
        }
    }
    Ok(())
}

/// The longest a commit that has all it needs waits for what it reads ahead.
/// A remote that answers does so sooner. One that says nothing must not keep
/// a save from ending that does not need its answer.
const HELD_UP: Duration = Duration::from_secs(1);

/// What `work` answers, with `ahead` run while it waits. `work` is pinned
/// where it stands: a commit's is large, and is not moved for this.
pub(super) async fn beside<T, A>(
    work: impl Future<Output = T> + Unpin,
    ahead: &mut (impl FusedFuture<Output = A> + Unpin),
) -> T {
    match select(work, ahead).await {
        Either::Left((answer, _)) => answer,
        Either::Right((_, work)) => work.await,
    }
}

/// What `work` answers, or what `other` does with what came beside it, if that
/// one answers first.
async fn first<T, S, With>(
    work: impl Future<Output = T> + Unpin,
    other: Option<(impl Future<Output = S> + Unpin, With)>,
) -> Result<T, (S, With)> {
    let Some((other, with)) = other else {
        return Ok(work.await);
    };
    match select(work, other).await {
        Either::Left((answer, _)) => Ok(answer),
        Either::Right((answer, _)) => Err((answer, with)),
    }
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::test_repo;
    use crate::{Branch, CommitError, PublishError};
    use anyhow::Result;
    use dialog_corpus::history::Edition;
    use dialog_peer::Peer;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::query::Output;
    use dialog_query::{Concept, Entity, Query, Term};
    use dialog_storage::provider::storage::VolatileSpace;

    pub mod note {
        #[derive(dialog_query::Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        pub struct Body(pub String);
    }

    #[derive(Concept, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Note {
        pub this: Entity,
        pub body: note::Body,
    }

    fn note(body: &str) -> Result<Note> {
        Ok(Note {
            this: Entity::new()?,
            body: note::Body(body.into()),
        })
    }

    async fn bodies(
        branch: &Branch,
        operator: &Peer<VolatileSpace, dialog_peer::Session>,
    ) -> Result<Vec<String>> {
        let mut bodies: Vec<String> = branch
            .query()
            .select(Query::<Note> {
                this: Term::var("this"),
                body: Term::var("body"),
            })
            .perform(operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|note| note.body.0)
            .collect();
        bodies.sort();
        Ok(bodies)
    }

    /// A staged chain is invisible on the branch until publish, then
    /// every link lands atomically at exactly the versions minted.
    #[dialog_common::test]
    async fn it_stages_privately_and_publishes_atomically() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let seed = branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let batch = branch
            .transaction()
            .assert(note("first")?)
            .commit()
            .perform(&operator)
            .await?;

        // The staged commit minted on the branch's own line, at the
        // head's successor edition — yet the branch head did not move.
        assert_eq!(
            batch.version().origin,
            seed.version().origin,
            "staged commits mint on the branch's own origin"
        );
        assert_eq!(batch.version().edition, seed.version().edition.successor());
        assert_eq!(branch.revision(), Some(seed.clone()));
        assert_eq!(bodies(&branch, &operator).await?, vec!["seed"]);

        // Chain a second link; the batch reads its own staged state.
        let batch = batch
            .assert(note("second")?)
            .commit()
            .perform(&operator)
            .await?;
        assert_eq!(
            batch.version().edition,
            seed.version().edition.successor().successor()
        );

        let tip = batch.revision();
        let head = batch.publish().perform(&operator).await?;
        assert_eq!(head, tip, "publish moves the head to the chain tip");
        assert_eq!(branch.revision(), Some(head));
        assert_eq!(
            bodies(&branch, &operator).await?,
            vec!["first", "second", "seed"]
        );

        Ok(())
    }

    /// The tonk flow: commit claims, read the minted version off the
    /// batch, assert a fact naming it in the next link, publish both
    /// atomically. The recorded version is exactly the one the branch
    /// history reports for the commit carrying the claims.
    #[dialog_common::test]
    async fn it_captures_the_version_a_commit_minted() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let batch = branch
            .transaction()
            .assert(note("claim")?)
            .commit()
            .perform(&operator)
            .await?;
        let version = batch.version();

        batch
            .assert(note(&format!("committed-at:{version}"))?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // The capture fact is on the branch, naming the version the
        // history actually holds for the claim commit.
        let recorded = bodies(&branch, &operator).await?;
        assert!(
            recorded.contains(&format!("committed-at:{version}")),
            "the capture fact names the minted version: {recorded:?}"
        );
        let log = branch.log(&operator, 4).await?;
        assert!(
            log.iter().any(|(recorded, _)| *recorded == version),
            "the branch history holds the captured version"
        );

        Ok(())
    }

    /// A batch whose base head moved loses the publish CAS loudly; a
    /// re-run against the fresh head reconciles.
    #[dialog_common::test]
    async fn it_fails_publish_after_the_head_moved_then_recovers() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let batch = branch
            .transaction()
            .assert(note("staged")?)
            .commit()
            .perform(&operator)
            .await?;

        // Another writer publishes while the batch is staged.
        branch
            .transaction()
            .assert(note("interloper")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let raced = batch.publish().perform(&operator).await;
        assert!(
            matches!(
                raced,
                Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
            ),
            "a batch staged on a superseded head must lose the CAS; got {raced:?}"
        );

        // Recovery: re-run against the fresh head.
        branch
            .transaction()
            .assert(note("staged")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            bodies(&branch, &operator).await?,
            vec!["interloper", "seed", "staged"]
        );

        Ok(())
    }

    /// A batch publishes while another writer has left the watermark behind
    /// its base: the head lands, and the watermark is not dragged forward
    /// from where the other writer left it, since it stands neither at the
    /// base nor at no revision. A watermark left behind is caught up at the
    /// next inducing instant.
    #[dialog_common::test]
    async fn it_publishes_a_batch_past_a_watermark_left_behind() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let genesis = branch
            .transaction()
            .assert(note("genesis")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let batch = branch
            .transaction()
            .assert(note("staged")?)
            .commit()
            .perform(&operator)
            .await?;
        let tip = batch.revision();

        // Another writer moves the watermark back to `genesis`.
        let other = repo.branch("main").induction();
        other.resolve().perform(&operator).await?;
        other.publish(genesis.clone()).perform(&operator).await?;

        let head = batch.publish().perform(&operator).await?;
        assert_eq!(head, tip);
        assert_eq!(branch.revision(), Some(tip));

        let watermark = repo.branch("main").induction();
        watermark.resolve().perform(&operator).await?;
        assert_eq!(watermark.content(), Some(genesis));
        Ok(())
    }

    /// Two writers over one replica: the first lands `tip` on `seed`, and
    /// before it advances the watermark, the second lands `tip2` on `tip`
    /// and advances the watermark to `tip2`. The first writer's advance
    /// loses its compare-and-set against a cell it last saw at `seed`; it
    /// does not fail, and leaves the watermark at `tip2`, past its own
    /// head.
    #[dialog_common::test]
    async fn it_leaves_a_watermark_another_writer_moved_past_the_tip() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let seed = branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // The first writer's view of the watermark, read before the moves.
        let stale = repo.branch("main").induction();
        stale.resolve().perform(&operator).await?;
        assert_eq!(stale.content(), Some(seed.clone()));

        let tip = branch
            .transaction()
            .assert(note("tip")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // The second writer, through a handle of its own, lands `tip2` on
        // `tip` and advances the watermark to it.
        let other = repo.branch("main").open().perform(&operator).await?;
        let tip2 = other
            .transaction()
            .assert(note("tip2")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let standing = repo.branch("main").induction();
        standing.resolve().perform(&operator).await?;
        assert_eq!(
            standing.content(),
            Some(tip2.clone()),
            "the other writer moved it on"
        );

        super::advance_watermark(&stale, &tip, Some(seed.version()), &operator).await?;

        let watermark = repo.branch("main").induction();
        watermark.resolve().perform(&operator).await?;
        assert_eq!(watermark.content(), Some(tip2));
        Ok(())
    }

    /// A writer whose view of the watermark is behind its head's base loses
    /// its first compare-and-set to another writer that advanced the
    /// watermark to that base. Read again, the cell stands at the base, so
    /// the writer publishes again and lands the watermark at its tip.
    #[dialog_common::test]
    async fn it_advances_a_watermark_another_writer_left_at_the_base() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let seed = branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // The writer's view of the watermark, read while it stood at `seed`.
        let stale = repo.branch("main").induction();
        stale.resolve().perform(&operator).await?;
        assert_eq!(stale.content(), Some(seed));

        // Another writer lands `base` and advances the watermark to it.
        let base = branch
            .transaction()
            .assert(note("base")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // The writer's own head, built on `base`.
        let tip = branch
            .transaction()
            .assert(note("tip")?)
            .commit()
            .perform(&operator)
            .await?
            .revision();

        let standing = repo.branch("main").induction();
        standing.resolve().perform(&operator).await?;
        assert_eq!(
            standing.content(),
            Some(base.clone()),
            "the other writer left it at the base"
        );

        super::advance_watermark(&stale, &tip, Some(base.version()), &operator).await?;

        let watermark = repo.branch("main").induction();
        watermark.resolve().perform(&operator).await?;
        assert_eq!(watermark.content(), Some(tip));
        Ok(())
    }

    /// A virgin branch stages a genesis chain: nothing exists on the
    /// branch until the batch publishes its first-ever head.
    #[dialog_common::test]
    async fn it_stages_a_genesis_chain() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_eq!(branch.revision(), None);

        let batch = branch
            .transaction()
            .assert(note("genesis")?)
            .commit()
            .perform(&operator)
            .await?;
        assert_eq!(batch.version().edition, Edition::GENESIS);
        assert_eq!(
            branch.revision(),
            None,
            "staging establishes no head on a virgin branch"
        );

        let head = batch.publish().perform(&operator).await?;
        assert_eq!(branch.revision(), Some(head));
        assert_eq!(bodies(&branch, &operator).await?, vec!["genesis"]);

        Ok(())
    }

    /// An all-no-op batch publishes nothing — but does not report
    /// success from a stale view either.
    #[dialog_common::test]
    async fn it_treats_an_empty_batch_as_a_noop_only_at_the_current_head() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let seed = branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // No changes staged: the batch sits at the head it was staged
        // from and publish is a no-op returning it.
        let batch = branch.transaction().commit().perform(&operator).await?;
        assert_eq!(batch.version(), seed.version());
        assert_eq!(batch.publish().perform(&operator).await?, seed);
        assert_eq!(branch.revision(), Some(seed.clone()));

        // The same no-op judged against a superseded head fails loudly.
        let stale = branch.transaction().commit().perform(&operator).await?;
        branch
            .transaction()
            .assert(note("interloper")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let raced = stale.publish().perform(&operator).await;
        assert!(
            matches!(
                raced,
                Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
            ),
            "an empty batch from a stale view must not silently succeed; got {raced:?}"
        );

        Ok(())
    }

    /// An amend folds into the staged tip: the tip keeps its version, and
    /// publishing makes both links visible at that one version.
    #[dialog_common::test]
    async fn it_amends_the_staged_tip_in_place() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let seed = branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let batch = branch
            .transaction()
            .assert(note("first")?)
            .commit()
            .perform(&operator)
            .await?;
        let staged = batch.version();

        let batch = batch
            .assert(note("second")?)
            .commit()
            .amend()
            .perform(&operator)
            .await?;
        assert_eq!(batch.version(), staged, "the amend keeps the tip's version");
        assert_eq!(batch.version().edition, seed.version().edition.successor());
        assert_eq!(branch.revision(), Some(seed), "nothing is published yet");

        let head = batch.publish().perform(&operator).await?;
        assert_eq!(head.version(), staged, "one version is published");
        assert_eq!(
            bodies(&branch, &operator).await?,
            vec!["first", "second", "seed"]
        );
        Ok(())
    }

    /// Committing and then amending records what one commit of the same
    /// changes records: canonicalized, the two trees are the same tree.
    #[dialog_common::test]
    async fn it_amends_to_the_tree_one_commit_would_have() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let (first, second) = (note("first")?, note("second")?);
        let whole = branch
            .transaction()
            .assert(first.clone())
            .assert(second.clone())
            .commit()
            .canonicalize()
            .perform(&operator)
            .await?;
        let amended = branch
            .transaction()
            .assert(first)
            .commit()
            .perform(&operator)
            .await?
            .assert(second)
            .commit()
            .amend()
            .canonicalize()
            .perform(&operator)
            .await?;

        assert_eq!(whole.version(), amended.version());
        assert_eq!(
            whole.revision().tree,
            amended.revision().tree,
            "one commit and a commit plus an amend make the same tree"
        );
        Ok(())
    }

    /// History recorded by an amend folds into what the amended commit
    /// already recorded at the same history key, exactly as two writes of
    /// one commit fold.
    ///
    /// Replacing a published value records a claim citing the version that
    /// published it; retracting the replacement in an amend writes the same
    /// history key and must keep that citation, as retracting it in the
    /// same commit does, rather than overwrite it with a record citing
    /// nothing.
    #[dialog_common::test]
    async fn it_folds_history_across_amends() -> Result<()> {
        use dialog_corpus::{Changes, Relation, Update as _, Value};

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let the: Relation = "note/body".parse()?;
        let of = dialog_corpus::Entity::new()?;
        let replace = |value: &str| {
            let mut changes = Changes::new();
            changes.associate(
                the.clone(),
                of.clone(),
                Value::String(value.into()),
                dialog_corpus::Cardinality::One,
            );
            changes
        };
        let retract = |value: &str| {
            let mut changes = Changes::new();
            changes.dissociate(the.clone(), of.clone(), Value::String(value.into()));
            changes
        };

        branch
            .transaction()
            .integrate(replace("a"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut both = replace("b");
        both.dissociate(the.clone(), of.clone(), Value::String("b".into()));
        let whole = branch
            .transaction()
            .integrate(both)
            .commit()
            .canonicalize()
            .perform(&operator)
            .await?;
        let amended = branch
            .transaction()
            .integrate(replace("b"))
            .commit()
            .perform(&operator)
            .await?
            .transaction()
            .integrate(retract("b"))
            .commit()
            .amend()
            .canonicalize()
            .perform(&operator)
            .await?;

        assert_eq!(whole.version(), amended.version());
        assert_eq!(
            whole.revision().tree,
            amended.revision().tree,
            "history folds across amends as it folds within a commit"
        );
        Ok(())
    }

    /// A chain canonicalized only at its last link reaches the canonical
    /// tree even when that link changes nothing: the canonicalize rides the
    /// amend, which replaces the tip's tree in place, so it is never dropped
    /// with the no-op.
    #[dialog_common::test]
    async fn it_canonicalizes_an_amend_that_changes_nothing() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // The same two links on the same head: the chains mint one
        // version, and differ only in when they canonicalized. The second
        // link retracts a fact the chain never held, so it changes nothing.
        let (seed, absent) = (note("seed")?, note("absent")?);
        let every_link = branch
            .transaction()
            .assert(seed.clone())
            .commit()
            .canonicalize()
            .perform(&operator)
            .await?
            .retract(absent.clone())
            .commit()
            .amend()
            .canonicalize()
            .perform(&operator)
            .await?;
        let last_link = branch
            .transaction()
            .assert(seed)
            .commit()
            .perform(&operator)
            .await?
            .retract(absent)
            .commit()
            .amend()
            .canonicalize()
            .perform(&operator)
            .await?;

        assert_eq!(every_link.version(), last_link.version());
        assert_eq!(
            every_link.revision().tree,
            last_link.revision().tree,
            "a chain canonicalized at its last link reaches the canonical tree \
             whether or not that link changed anything"
        );
        Ok(())
    }

    /// An amend that changes nothing leaves the line's live spine held, keyed
    /// by the tip's root, so the next link appends to it instead of opening
    /// the tip's root frame from bytes again.
    #[dialog_common::test]
    async fn it_keeps_the_spine_across_an_amend_that_changes_nothing() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let staged = branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .perform(&operator)
            .await?;
        let root = dialog_common::Blake3Hash::from(*staged.revision().tree.hash());
        assert_eq!(branch.spine().root(), Some(root.clone()));

        let amended = staged
            .retract(note("absent")?)
            .commit()
            .amend()
            .perform(&operator)
            .await?;
        assert_eq!(
            dialog_common::Blake3Hash::from(*amended.revision().tree.hash()),
            root,
            "an amend that changes nothing keeps the tip"
        );
        assert_eq!(
            branch.spine().root(),
            Some(root),
            "the spine is held for the next link"
        );
        Ok(())
    }

    /// A batch with nothing staged sits on the published head, which is
    /// never amended: its amend commits a new revision instead.
    #[dialog_common::test]
    async fn it_commits_an_amend_with_nothing_staged() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let seed = branch
            .transaction()
            .assert(note("seed")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let empty = branch.transaction().commit().perform(&operator).await?;
        assert_eq!(empty.revision(), seed, "an empty commit stages nothing");

        let batch = empty
            .assert(note("next")?)
            .commit()
            .amend()
            .perform(&operator)
            .await?;
        assert_eq!(
            batch.version().edition,
            seed.version().edition.successor(),
            "the published head is not amended; the amend commits"
        );
        Ok(())
    }
}
