use super::context::{Successor, successor};
use super::induction::Before;
use super::merge::merge_with_winner;
use super::transaction::induction_ignores;
use crate::repository::archive::erased;
use crate::repository::archive::persist;
use crate::repository::branch::transaction::succession::Deferred;
use crate::repository::source::{Live, View};
use crate::{
    Branch, CommitError, Index, PublishError, RemoteSite, RepositoryMemoryExt as _, Revision,
    Snapshot, TreeEnv, TreeReference, origin_of,
};
use dialog_capability::identity::Fields;
use dialog_capability::{Did, Fork, Provider};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::history::{
    Context, Edition, Origin, RevisionRecord, TreeHistory, Version, extend_skips,
};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::tree::{Replaced, Stamp, WriteScope};
use dialog_corpus::{ArchiveDelta, BufferedBatch, Changes};
use dialog_corpus::{Datum, DialogCorpusError, Entity, Fact, Instruction, Key, NUMBER_BAND, State};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, OperatorExt};
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::{Current, Publish, Resolve};
use dialog_search_tree::nodes;
use futures_util::future::try_join;
#[cfg(feature = "helpers")]
use futures_util::stream::{Empty, empty};
use futures_util::{Stream, StreamExt as _, TryFutureExt as _, stream};
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// How many times a commit that lost its branch's race to another writer
/// applies its instructions again over the head that won, before it gives
/// up with the publish's `VersionMismatch`.
pub(crate) const RETRIES: usize = 64;

/// Command that commits a stream of changes (assert/retract) to a branch
/// or a snapshot.
///
/// Created by [`Branch::commit`]. Execute with
/// `.perform(&env)`.
pub struct Commit<'a, Changes> {
    line: Live<'a>,
    changes: Changes,
    allow_empty: bool,
    canonicalize: bool,
    scope: WriteScope,
    entries: Vec<(Key, State<Datum>)>,
    merge: bool,
    rebuild: Option<Index>,
    keeps_level: bool,
}

impl<'a, Changes> Commit<'a, Changes> {
    pub(crate) fn new(line: impl Into<Live<'a>>, changes: Changes) -> Self {
        Self {
            line: line.into(),
            changes,
            allow_empty: false,
            canonicalize: false,
            scope: WriteScope::Application,
            entries: Vec::new(),
            merge: false,
            rebuild: None,
            keeps_level: false,
        }
    }

    /// Leave a head at format level 0 there, and begin a line with no head
    /// there, where this release would mint its own level
    /// ([`MINTS`](dialog_capability::identity::MINTS)): a release that reads
    /// level 0 alone goes on reading the line. A head past it stays there.
    ///
    /// For a commit that writes nothing such a release would misread, which
    /// is the caller's to know (see [`registry::apply`](super::registry)).
    pub(crate) fn keeping_level(mut self) -> Self {
        self.keeps_level = true;
        self
    }

    /// Build on `tree` in place of the base revision's own: the revision
    /// minted names it, with the batch's changes and its record applied.
    /// For a rewrite of the base's tree under another format (see
    /// [`Branch::rekey_storage`]), whose nodes the caller has persisted.
    /// The tree is written as it is, whatever format it carries.
    pub(crate) fn rebuilding(mut self, tree: Index) -> Self {
        self.rebuild = Some(tree);
        self
    }

    /// Permit reserved `dialog.*` attributes in the change stream.
    ///
    /// For machinery-written facts (delegation records); application
    /// commits keep the default [`WriteScope::Application`] rejection.
    pub(crate) fn machinery(mut self) -> Self {
        self.scope = WriteScope::Machinery;
        self
    }

    /// Append pre-built machinery entries (blob-index tombstones) to the same
    /// batch, so they seal, persist, and publish with the commit's data in
    /// one revision. Entries make the commit non-empty even when the change
    /// stream is all no-ops.
    pub(crate) fn with_entries(mut self, entries: Vec<(Key, State<Datum>)>) -> Self {
        self.entries = entries;
        self
    }

    /// Flush the write buffers to the leaves before publishing, so the
    /// revision names the *canonical* tree for its fact set.
    ///
    /// A commit buffers by default: writes land in bounded per-node buffers
    /// instead of reshaping the tree, which is what keeps an interactive commit
    /// cheap. The published root still identifies its content exactly (a node's
    /// hash covers its buffers as well as its links), so a buffered head reads,
    /// diffs, pushes, and verifies like any other.
    ///
    /// What buffering gives up is *canonicality*: two replicas holding the same
    /// facts hash differently if they buffered and flushed at different points.
    /// Nothing breaks, but they no longer recognize each other as equal by root
    /// comparison, so a fast-forward check finds work where there is none.
    ///
    /// Canonicalize when that matters:
    ///
    /// - importing a dataset, so the result is history-independent and two
    ///   importers of the same data converge on the same root;
    /// - at a checkpoint two replicas are expected to agree on bit for bit;
    /// - before a long quiet period, so the stored form is the compact one.
    ///
    /// A commit that mints nothing canonicalizes nothing: a batch that
    /// changes no fact keeps the head as it is, buffers included, unless
    /// [`allow_empty`](Self::allow_empty) asks for a revision. An
    /// [`amend`](TransactionCommit::amend) is the exception, since it
    /// replaces its tip's tree in place: a chain canonicalized at its
    /// last link reaches the canonical tree whether or not that link
    /// changed anything.
    ///
    /// ```no_run
    /// # use dialog_repository::Branch;
    /// # use dialog_corpus::Instruction;
    /// # use futures_util::stream;
    /// # async fn example<Env>(branch: &Branch, env: &Env, changes: Vec<Instruction>)
    /// # -> anyhow::Result<()>
    /// # where Env: dialog_capability::Provider<dialog_effects::memory::Resolve> {
    /// # let _ = (branch, env, changes);
    /// // branch.transaction().integrate(changes).commit().canonicalize().publish().perform(env).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn canonicalize(mut self) -> Self {
        self.canonicalize = true;
        self
    }

    /// Mint a revision even when the change stream leaves the indexes
    /// untouched (analogous to git's `--allow-empty`).
    ///
    /// By default such a commit is a no-op: the branch keeps its current
    /// revision. With `allow_empty` the revision is minted anyway — its
    /// DAG edge, skip links, and attribute claims land in the tree, so
    /// the lineage advances even though the data did not. Useful for
    /// marking a point in history or forcing a sync point.
    pub fn allow_empty(mut self) -> Self {
        self.allow_empty = true;
        self
    }

    /// Merge with the head that won instead of failing when another
    /// writer advanced it first.
    ///
    /// By default a commit that loses the race for the branch's head
    /// fails with [`VersionMismatch`](PublishError::VersionMismatch), and
    /// the caller decides what to do. With `merge`, the commit's revision
    /// is kept exactly as minted and a merge of it with the head that won
    /// is published instead, as a pull merges two peers' changes: both
    /// sides' facts survive, and a value both set is elected by version
    /// when read.
    ///
    /// A head moved by this commit's own writer, a pull it ran in the
    /// background say, is not a concurrent change: the commit is built
    /// on it rather than merged with it. A handle that raced its own
    /// writer some other way still fails, since the version it minted is
    /// taken.
    pub fn merge(mut self) -> Self {
        self.merge = true;
        self
    }
}

/// Whether induction would see this instruction's fact; see
/// [`induction_ignores`].
fn induces(instruction: &Instruction) -> bool {
    !induction_ignores(&instruction.fact().the.to_string())
}

impl Branch {
    /// Commit a stream of instructions to this branch as the machinery
    /// does: no induction runs and no succession is settled against
    /// derived candidates. A write goes through
    /// [`transaction`](Self::transaction), which is the one path that
    /// reads the line as the commit will leave it.
    ///
    /// A commit of reserved records alone (`dialog.*`, bar rules and
    /// concepts) carries the induction watermark to its head when the
    /// watermark stood at the head it built on: induction drops those
    /// records, so the commit is an inducing instant with an empty
    /// delta. Any other fact leaves the watermark where it is, and the
    /// next inducing instant catches up over the lag.
    pub(crate) fn commit<Changes>(&self, changes: Changes) -> Commit<'_, Changes> {
        Commit::new(self, changes)
    }
}

#[cfg(feature = "helpers")]
impl Branch {
    /// A commit of raw index `entries`, written as they are, past every
    /// check a write makes (an entity this dialog would not read back
    /// included). It exists to imitate a foreign writer in tests, such as
    /// another implementation storing bytes this release would refuse to
    /// write itself, and grants nothing a pull from such a peer does not.
    /// An embedder must not call it.
    #[doc(hidden)]
    pub fn commit_entries(
        &self,
        entries: Vec<(Key, State<Datum>)>,
    ) -> Commit<'_, Empty<Instruction>> {
        self.commit(empty()).with_entries(entries)
    }
}

impl<Changes> Commit<'_, Changes>
where
    Changes: Stream<Item = Instruction> + ConditionalSend,
{
    /// Execute the commit, returning the newly-published [`Revision`].
    ///
    /// Load the line's current search tree, apply every change in the
    /// stream to the three (entity / attribute / value) indexes, then
    /// adopt the new [`Revision`] with the updated logical clock: a
    /// branch publishes it to its revision cell, a snapshot advances its
    /// own head.
    pub async fn perform<Env>(self, env: &Env) -> Result<Revision, CommitError>
    where
        Env: Provider<BlobImport>
            + Provider<BlobRead>
            + Provider<Get>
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
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        match self.line {
            Live::Branch(branch) => self.perform_on_branch(branch, env).await,
            Live::Snapshot(snapshot) => {
                let (base, lineage) = snapshot.head();
                self.perform_on_snapshot_at(snapshot, base, lineage, env)
                    .await
            }
        }
    }

    /// The branch path: build on the checkpointed head and publish CAS'd
    /// against it. A plain commit that loses the race to another writer
    /// applies the same instructions again over the head that won, minted
    /// afresh against it (the rules it triggers run again there), and tries
    /// again; a merging commit merges with the winner instead.
    async fn perform_on_branch<Env>(
        self,
        branch: &Branch,
        env: &Env,
    ) -> Result<Revision, CommitError>
    where
        Env: Provider<BlobImport>
            + Provider<BlobRead>
            + Provider<Get>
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
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        // One writer moves the head at a time within an environment: its
        // commits and its pulls of this branch take turns, since both mint
        // under its origin and would otherwise take the same edition.
        let writer = branch.writer();
        let _writing = writer.lock().await;
        if self.merge || self.rebuild.is_some() {
            return self.attempt_on_branch(branch, env).await;
        }
        let Commit {
            line,
            changes,
            allow_empty,
            canonicalize,
            scope,
            entries,
            merge,
            rebuild,
            keeps_level,
        } = self;
        let instructions: Vec<Instruction> = changes.collect().await;
        let mut attempts = 0;
        loop {
            let attempt = Commit {
                line,
                changes: stream::iter(instructions.clone()),
                allow_empty,
                canonicalize,
                scope,
                entries: entries.clone(),
                merge,
                rebuild: rebuild.clone(),
                keeps_level,
            };
            match Box::pin(attempt.attempt_on_branch(branch, env)).await {
                Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
                    if attempts < RETRIES =>
                {
                    attempts += 1;
                    branch.catch_up(env).await?;
                }
                done => return done,
            }
        }
    }

    /// One attempt of the branch path, in the branch's writer lock: build
    /// on the checkpointed head, publish CAS'd against it.
    async fn attempt_on_branch<Env>(
        self,
        branch: &Branch,
        env: &Env,
    ) -> Result<Revision, CommitError>
    where
        Env: Provider<BlobImport>
            + Provider<BlobRead>
            + Provider<Get>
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
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        let writer = branch.writer();

        // A merging commit builds on a head its own writer moved since
        // this handle read it, a pull of its own say: that is not a
        // concurrent change to merge with, and minting on the older head
        // would take the edition the newer one holds. A head this writer
        // minted names it as issuer; one its pull adopted by fast-forward
        // names the remote writer, and is known by the writer's record of
        // it. A head another writer moved stays a race, merged as the
        // commit asked.
        if self.merge {
            let stored = branch.subject().branch(branch.name()).revision();
            stored.resolve().perform(env).await?;
            let issuer = Identify.perform(env).await?.did();
            if let Some(newer) = stored.content()
                && Some(&newer) != branch.revision().as_ref()
                && (newer.issuer == issuer || writer.adopted() == Some(newer.version()))
            {
                branch.catch_up(env).await?;
            }
        }

        // Checkpoint the head: capture the version we build this commit on top
        // of, so the publish below CAS's against it. A concurrent commit or
        // pull that advances the head while we apply changes then makes this
        // publish fail with `VersionMismatch` rather than silently overwriting
        // it — the caller refreshes and retries. See `Cell::checkpoint`. The
        // revision built on and the version CAS'd against are one read of
        // the cell, so they name the same head. A head this release
        // cannot read is not built on, however this handle came to hold it.
        super::readable(&branch.revision)?;
        let pinned = branch.revision.edition();
        let base_version = pinned.as_ref().map(|edition| edition.version.clone());
        let head = branch.revision.checkpoint_at(base_version.clone());
        let base_revision = pinned.map(|edition| edition.content);
        let merging = self.merge.then(|| base_revision.clone());
        let built_on = base_revision.clone();

        // Whether any fact of this commit is one induction would see.
        // A commit of reserved records alone is an inducing instant with
        // an empty delta, and carries the watermark below; the stream is
        // consumed by the mint, so it is watched as it passes.
        let inducible = Arc::new(AtomicBool::new(false));
        let changes = {
            let inducible = Arc::clone(&inducible);
            self.changes.inspect(move |instruction| {
                if induces(instruction) {
                    inducible.store(true, Ordering::Relaxed);
                }
            })
        };

        // Beside the mint: which head it builds on is known, and what is said
        // of that one holds whether or not this commit lands.
        let owed = branch.owed();
        let (minted, ()) = try_join(
            Mint {
                view: View::at(Live::Branch(branch), base_revision.as_ref()),
                changes,
                entries: self.entries,
                machinery: Vec::new(),
                scope: self.scope,
                allow_empty: self.allow_empty,
                canonicalize: self.canonicalize,
                amend: None,
                told: None,
                deferred: None,
                rebuild: self.rebuild,
                keeps_level: self.keeps_level,
                entry: None,
            }
            .perform(env, |profile, issuer| {
                branch.commit_identity(profile, issuer)
            }),
            owed.settle(branch.induction_cell(), built_on.as_ref(), env)
                .map_err(CommitError::from),
        )
        .await?;

        let Minted {
            revision,
            record,
            context,
            replaced: _,
        } = match minted {
            // A no-op verdict is only true of the head it was judged
            // against, and this early return never reaches the publish CAS
            // below — so re-read the head before reporting "nothing to do".
            // If another writer advanced it, the same instructions may not be
            // no-ops against the current head (a re-assertion of a value the
            // head has since retracted, for example): fail with the same
            // `VersionMismatch` any other stale write gets, so the caller
            // refreshes and retries against the fresh snapshot.
            Outcome::Unchanged(base) => {
                super::resolve_readable(&branch.revision, branch.shown(), env).await?;
                let actual = branch.revision.edition().map(|edition| edition.version);
                if actual != base_version {
                    return Err(PublishError::VersionMismatch {
                        expected: base_version,
                        current: Current::Unknown,
                    }
                    .into());
                }
                return Ok(base);
            }
            Outcome::Minted(minted) => *minted,
        };

        branch.save_dropped::<_, CommitError>(env).await?;
        let moved = |landed: &mut dyn FnMut()| branch.shown().moved(&revision, landed);
        if let Err(lost) = head.publish_as(revision.clone(), env, moved).await {
            return match (lost, merging) {
                (lost @ PublishError::VersionMismatch { .. }, Some(base)) => {
                    merge_with_winner(branch, base, revision, lost, env).await
                }
                (lost, _) => Err(lost.into()),
            };
        }
        owed.pass(&revision);

        // Seed the memos with what was just published: the next commit's
        // skip-table walk starts at this very record, and later pulls
        // through this handle answer the context from memory. Seeded only
        // once the head has actually advanced — a publish that lost its
        // CAS is re-minted under the same version with a different
        // parent, and a memo entry from the losing attempt would be wrong.
        let version = revision.version();
        branch.records().insert(version, Arc::new(record));
        if let Some(context) = context {
            branch.contexts().insert(version, context);
        }

        // No induction ran, and none was owed: every fact here is a
        // reserved record the lag drops. The commit is then an inducing
        // instant with an empty delta, and the watermark follows it when
        // it stood at the head this built on. A lag left by an earlier
        // pull or raw commit stays for the next inducing instant, which
        // catches up over this commit's records and drops them. Without
        // this, the next transaction would diff this commit against the
        // watermark to drop its records, reading the tree around a
        // buffered write on a replica that may by then be offline, or
        // without the grant the records retracted.
        if !inducible.load(Ordering::Relaxed) {
            Box::pin(carry_watermark(branch, built_on, &revision, env)).await?;
        }

        Ok(revision)
    }

    /// The snapshot path: build on `base`, the head the snapshot holds
    /// (or held when the transaction committing through here opened),
    /// mint on the snapshot's lineage `lineage`, and advance the head in
    /// place, refused when it no longer stands at `base`.
    pub(crate) async fn perform_on_snapshot_at<Env>(
        self,
        snapshot: &Snapshot,
        base: Revision,
        lineage: Option<Entity>,
        env: &Env,
    ) -> Result<Revision, CommitError>
    where
        Env: Provider<BlobImport>
            + Provider<BlobRead>
            + Provider<Get>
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
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        // The line this commit mints on is inherited from the snapshot's
        // earlier commits, or allocated now for its first: random rather
        // than derived, because two clones of one base must not share it.
        let lineage = match lineage {
            Some(lineage) => lineage,
            None => Entity::new()?,
        };

        let minted = Mint {
            view: View::at(Live::Snapshot(snapshot), Some(&base)),
            changes: self.changes,
            entries: self.entries,
            machinery: Vec::new(),
            scope: self.scope,
            allow_empty: self.allow_empty,
            canonicalize: self.canonicalize,
            amend: None,
            told: None,
            deferred: None,
            rebuild: self.rebuild,
            keeps_level: self.keeps_level,
            entry: None,
        }
        .perform(env, |_, issuer| {
            (lineage.clone(), origin_of(&lineage, issuer))
        })
        .await?;

        let Minted {
            revision,
            record,
            context,
            replaced: _,
        } = match minted {
            Outcome::Unchanged(base) => return Ok(base),
            Outcome::Minted(minted) => *minted,
        };

        // Adopt the revision: the in-memory CAS against the head this
        // commit built on, refused if a commit through this same handle
        // advanced it in the meantime.
        snapshot.advance(&base, revision.clone(), lineage)?;

        // Seed the memos once the head has moved, as the branch path
        // does: the next commit's skip-table walk starts at this record,
        // and the context memo answers the successor's context without
        // an ancestry walk.
        let version = revision.version();
        snapshot.caches().records.insert(version, Arc::new(record));
        if let Some(context) = context {
            snapshot.caches().contexts.insert(version, context);
        }

        Ok(revision)
    }
}

/// Move the induction watermark of `branch` from `built_on`, where it stands
/// there, to `revision`, a commit no rule had to run over, and what the
/// rules owe the durable layers with it: that is owed still.
async fn carry_watermark<Env>(
    branch: &Branch,
    built_on: Option<Revision>,
    revision: &Revision,
    env: &Env,
) -> Result<(), CommitError>
where
    Env: Provider<Resolve> + Provider<Publish> + ConditionalSync,
{
    let watermark = branch.induction_cell();
    let mark = branch.owed().beside(watermark, None, env).await?;
    let (Some((standing, owed)), Some(built_on)) = (mark, built_on) else {
        return Ok(());
    };
    if standing != built_on {
        return Ok(());
    }
    branch
        .owed()
        .record(Some(standing.edition), revision, owed, false, env)
        .await?;
    // The head is already published, so this commit stands whatever happens
    // here. A watermark another writer moved in the meantime is left where
    // it is: the lag is caught up by the next inducing instant. Its
    // `VersionMismatch` must not reach the caller, which takes it for a lost
    // head and applies the commit again.
    match watermark.publish(revision.clone()).perform(env).await {
        Ok(()) | Err(PublishError::VersionMismatch { .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Read what writing `changes` over the primary at `view` reads: the claims
/// they succeed and the nodes they are buffered into or carried to, by
/// writing them into a tree that is dropped. The commit then finds those
/// nodes held. It takes the round trips of a write, so it is run beside a
/// read the commit waits for before it may write.
///
/// What fails here is left to the commit to fail. The rules of the commit may
/// write more than `changes`, which it then reads for itself.
pub(crate) async fn read_where_it_writes(view: &View<'_>, changes: Changes, store: &dyn TreeEnv) {
    let Some(base) = view.revision() else {
        return;
    };
    let mut changes = changes;
    // Neither lands in the primary's tree.
    changes.take_assets();
    changes.take_shares();
    let tree = Index::at(view.subject(), NodeHash::from(*base.tree.hash()));
    // The version decides nothing that is read but where the history of the
    // write goes, which is past every version of the line.
    let version = Version::new(base.version().origin, base.edition.successor());
    let written = BufferedBatch::apply(
        &tree,
        &store,
        Some(version),
        changes.into_stream(),
        WriteScope::Machinery,
    );
    if let Ok(batch) = written.await {
        let _ = batch.seal(&store, &mut ArchiveDelta::zero(), false).await;
    }
}

/// A revision minted by [`Mint`] and persisted, but not yet adopted:
/// the branch adopts it through its head cell, a snapshot by value.
pub(crate) struct Minted {
    /// The signed head, naming the persisted tree root.
    pub(crate) revision: Revision,
    /// Its signed in-tree record, for the verified-record memo.
    pub(crate) record: RevisionRecord,
    /// Its causal context, for the context memo, when the commit had it
    /// at no read. `None` leaves the memo to the first reader that needs
    /// the whole map.
    pub(crate) context: Option<Arc<Context>>,
    /// What the commit replaced, for one that amends it.
    pub(crate) replaced: Replaced,
}

/// How a [`Mint`] came out.
pub(crate) enum Outcome {
    /// The batch left the indexes untouched and `allow_empty` was not
    /// asked for: nothing was minted or persisted, and the line keeps
    /// the revision it had. Only possible when there was a base
    /// revision to keep.
    Unchanged(Revision),
    /// A revision was minted and its blocks persisted.
    Minted(Box<Minted>),
}

/// The commit procedure shared by every line: apply a change batch to
/// the tree at `base`, mint the successor revision under the line's
/// identity, sign it, and persist its blocks. What it deliberately does
/// not do is adopt the result — a branch publishes it CAS'd against
/// its head cell, a snapshot takes it by value — so the caller owns the
/// step that makes the revision visible.
pub(crate) struct Mint<'a, Changes> {
    /// The line the commit builds on, at the revision the batch applies
    /// on top of, captured by the caller (a branch checkpoints it for
    /// its CAS): where its store, caches, and remote fallback come from.
    pub(crate) view: View<'a>,
    /// The instruction stream to apply.
    pub(crate) changes: Changes,
    /// Pre-built machinery entries riding the same batch. See
    /// [`Commit::with_entries`].
    pub(crate) entries: Vec<(Key, State<Datum>)>,
    /// Facts the commit derives itself, such as an asset's
    /// `dialog.asset/size`, applied under machinery scope after the
    /// change stream in the same batch (see
    /// [`store_assets`](crate::repository::branch::asset::store_assets)).
    pub(crate) machinery: Vec<Instruction>,
    /// Which attributes the stream may write. See [`Commit::machinery`].
    pub(crate) scope: WriteScope,
    /// Mint even when the batch changes nothing. See
    /// [`Commit::allow_empty`].
    pub(crate) allow_empty: bool,
    /// Flush buffers to the leaves first. See [`Commit::canonicalize`].
    pub(crate) canonicalize: bool,
    /// Fold the batch into `base` instead of minting its successor: `base`
    /// is a staged revision nobody has seen, and this is what it recorded.
    /// See [`TransactionCommit::amend`](crate::TransactionCommit::amend).
    pub(crate) amend: Option<Amended>,
    /// Where to put each fact the stream retracts, with whether the tree
    /// held it: what a transaction asked with
    /// [`Transaction::tell`](crate::Transaction::tell) is answered from.
    pub(crate) told: Option<&'a mut Vec<(Fact, bool)>>,
    /// The writes left to the tree, asked of those it did nothing for, and
    /// where the rules set aside in finding out go.
    pub(crate) deferred: Option<(&'a Deferred<'a>, &'a mut Vec<(Entity, String)>)>,
    /// The tree to build on in place of the base revision's. See
    /// [`Commit::rebuilding`].
    pub(crate) rebuild: Option<Index>,
    /// Mint at format level 0 where the line is not past it. See [`Commit::keeping_level`].
    pub(crate) keeps_level: bool,
    /// What says beside the induction watermark that the rules ran up to the
    /// revision this mints, written with its blocks.
    pub(crate) entry: Option<Before<'a>>,
}

/// What a staged revision recorded about itself, for a [`Mint`] amending
/// it: its signed in-tree record and its causal context. Amending leaves
/// both as they are; only the revision's tree changes.
pub(crate) struct Amended {
    /// The revision's signed in-tree record.
    pub(crate) record: RevisionRecord,
    /// The revision's causal context, when the commit that minted it
    /// had it.
    pub(crate) context: Option<Arc<Context>>,
    /// What the commits that minted it replaced.
    pub(crate) replaced: Replaced,
}

impl<Changes> Mint<'_, Changes>
where
    Changes: Stream<Item = Instruction> + ConditionalSend,
{
    /// Run the commit procedure. `line` names the entity and origin the
    /// revision is minted under, given the profile and issuer the
    /// environment identifies as — a branch's content-derived branch
    /// entity, a snapshot's own lineage.
    #[tracing::instrument(skip_all, name = "commit")]
    pub(crate) async fn perform<Env>(
        mut self,
        env: &Env,
        line: impl FnOnce(&Did, &Did) -> (Entity, Origin),
    ) -> Result<Outcome, CommitError>
    where
        Env: Provider<BlobImport>
            + Provider<BlobRead>
            + Provider<Get>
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
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        let source = self.view;
        let base_revision = source.revision();
        let changes = self.changes;

        // If the line tracks a remote upstream, commits must be able
        // to read remote-only blocks on demand (pull only merges the
        // tree metadata, not every block): a block missing locally
        // hydrates through the env from the routes the subject's branches
        // registered. A remote that failed to LOAD is not silently
        // dropped: on a partial replica it is the only place by-reference
        // blocks can hydrate from, so the failure surfaces — with its
        // cause — on the first read that needed it, while a commit every
        // block of which is local proceeds untouched.
        let subject = source.subject();
        let store = erased(env);

        // Discover who we are up front: the revision is attributed to the
        // profile / operator, and the commit's `Version` — the identifier
        // every datum and history record it writes is tagged with — derives
        // from the issuer and the line. The line comes from the caller,
        // not the identity chain.
        let authority = Identify.perform(env).await?;
        let issuer = authority.did();
        let profile = authority.profile().clone();

        let (line_entity, origin) = line(&profile, &issuer);
        // An amend writes more under the version it amends; anything else
        // mints the successor of its base.
        let version = match (&self.amend, base_revision) {
            (Some(_), Some(base)) => {
                let amended = base.version();
                // Only the actor that minted a staged revision may amend
                // it: its version names that actor's origin.
                if amended.origin != origin {
                    return Err(CommitError::Amend(format!(
                        "revision {amended} was minted by another issuer"
                    )));
                }
                amended
            }
            (Some(_), None) => {
                return Err(CommitError::Amend(
                    "there is no revision to amend".to_string(),
                ));
            }
            (None, base) => Version::new(
                origin,
                base.map(|base| base.edition.successor())
                    .unwrap_or(Edition::GENESIS),
            ),
        };

        // Walk forward from the base revision's tree root, or from the
        // empty tree if the line has no commits yet (and therefore no tree
        // at all).
        //
        // Read through the line's shared node cache: the commit's
        // supersession scans and history reads then hit blocks earlier
        // commits and queries already fetched (and blocks the persist below
        // seeds), instead of re-fetching everything into a cache that dies
        // with this commit.
        let mut tree = match (self.rebuild, base_revision) {
            (Some(rebuilt), _) => rebuilt,
            (None, Some(base)) => {
                let tree = Index::at(subject.clone(), NodeHash::from(*base.tree.hash()));
                // A tree written the way an earlier release laid values out
                // is read, never extended: it is rewritten first (see
                // `Branch::migrate_storage`), and every write after that
                // builds on the rewrite. A rewrite is the one commit that
                // builds on a tree of its own.
                let manifest = tree
                    .manifest(&store)
                    .await
                    .map_err(DialogCorpusError::from)?;
                if manifest.value_encoding != NUMBER_BAND {
                    return Err(CommitError::NeedsMigration(format!(
                        "its tree keys values under encoding {}, and this release writes {NUMBER_BAND}",
                        manifest.value_encoding
                    )));
                }
                tree
            }
            (None, None) => Index::empty_in(subject.clone()),
        };

        // Drain the change stream into the tree. EAV/AEV/VAE writes,
        // cardinality-one supersession, retraction — and, because the
        // writes are version-tagged, each instruction's history record,
        // whose cause lists the versions of the exact claims the write
        // superseded — all live in the shared instruction semantics so the
        // key layout stays uniform. Data and history land in the same tree:
        // one root covers both.
        // Writes go through the node buffers: a commit appends its ops instead
        // of rebuilding and re-hashing the leaves they belong in, and the
        // reshape happens later, amortized, when a buffer overflows. The
        // published root still identifies its content exactly (a node's hash
        // covers its buffers), so the head, pull, and push paths are unchanged.
        //
        // Nothing is persisted yet: the batch stays open so the revision
        // record minted below (which needs the batch's outcome and signs over
        // its content, so it cannot ride the instruction stream) is appended
        // to the SAME buffered tree, and one seal below covers data and
        // record together. A no-op batch is simply dropped, leaving the delta
        // untouched and the tree root unchanged.
        //
        // `canonicalize()` on the builder flushes to the leaves at seal time,
        // for callers that want the history-independent form (see
        // `Commit::canonicalize`).
        let mut delta = ArchiveDelta::zero();
        let at_level_0 = self.keeps_level
            && base_revision.is_none_or(|base| matches!(base.format.level(), Ok(0)));
        // A release that reads level 0 alone reads what is written there.
        let within = |scope| match scope {
            WriteScope::Machinery if at_level_0 => WriteScope::MachineryAtLevel0,
            scope => scope,
        };
        let scope = within(self.scope);
        let replaced = match &mut self.amend {
            Some(amended) => take(&mut amended.replaced),
            None => Replaced::default(),
        };
        let (mut unchanged, mut recorded) = (Vec::new(), Vec::new());
        // Whether the version stands in the tree already.
        let stamp = match &self.amend {
            Some(_) => Stamp::Amend(version),
            None => Stamp::Fresh(version),
        };
        let deferring = self.deferred.is_some();
        let mut batch = BufferedBatch::apply_telling(
            source.spine(),
            &tree,
            &store,
            stamp,
            replaced,
            changes,
            scope,
            dialog_corpus::tree::Told {
                retracted: self.told,
                unchanged: deferring.then_some(&mut unchanged),
                recorded: deferring.then_some(&mut recorded),
            },
        )
        .await?;
        // What the tree did nothing for is a change after all where a rule
        // concludes another value over the one stored: it lands in this
        // batch, under its version. The batch is large: it stays where it is
        // unless more is written to it.
        if let Some((deferred, aside)) = self.deferred
            && !unchanged.is_empty()
        {
            let (landing, without) = Box::pin(deferred.judge(unchanged)).await?;
            aside.extend(without);
            if !landing.is_empty() {
                batch = Box::pin(batch.then_apply_telling(
                    &store,
                    stamp,
                    stream::iter(landing),
                    scope,
                    dialog_corpus::tree::Told {
                        recorded: Some(&mut recorded),
                        ..Default::default()
                    },
                ))
                .await?;
            }
        }
        if !self.machinery.is_empty() {
            // Boxed: the second pass over the write path is a large future.
            // It writes under the version the first pass just used.
            let stamp = match &self.amend {
                Some(_) => Stamp::Amend(version),
                None => Stamp::Continue(version),
            };
            batch = Box::pin(batch.then_apply(
                &store,
                stamp,
                stream::iter(self.machinery),
                within(WriteScope::Machinery),
            ))
            .await?;
        }
        // Machinery entries count as changes: a commit carrying only a
        // blob-index tombstone still advances the head.
        let changed = batch.changed() || !self.entries.is_empty();

        // A batch that left the indexes untouched (e.g. a transaction
        // re-asserting metadata that is already in place) is a no-op:
        // keep the current revision rather than minting one that differs
        // only by edition (unless `allow_empty` asks for one). Only a
        // line with no revision at all still publishes, to establish
        // its genesis.
        //
        // An amend asked to canonicalize is the exception: it replaces
        // its tip's tree in place, and that tree may still be buffered by
        // the links before it, so the request is carried out on the tip
        // even when this link wrote nothing. Dropping it with the no-op
        // left a chain canonicalized at its last link buffered whenever
        // that link changed nothing, so two replicas holding the same
        // facts named different roots.
        let canonicalizes_tip = self.canonicalize && self.amend.is_some();
        if !changed
            && !self.allow_empty
            && !canonicalizes_tip
            && let Some(base) = base_revision
        {
            // The batch wrote nothing, so its spine still persists as the
            // base's root: hand it back for the next commit to append to.
            batch.release();
            return Ok(Outcome::Unchanged(base.clone()));
        }

        let replaced = batch.take_replaced();

        // An amend replaces its base in place: the revision keeps its
        // version, record, and causal context, since none of them depend
        // on the tree, and only the tree it names moves to include the
        // batch. The record is already in the tree; the batch folded its
        // history into what the base recorded.
        if let Some(Amended {
            record, context, ..
        }) = self.amend
        {
            let Some(mut revision) = base_revision.cloned() else {
                return Err(CommitError::Amend(
                    "there is no revision to amend".to_string(),
                ));
            };
            let batch = batch.record(&store, self.entries).await?;
            tree = batch.seal(&store, &mut delta, self.canonicalize).await?;
            // A no-op link that canonicalized a tip already in canonical
            // form moved nothing: the tip stands, and nothing is written.
            if !changed && *tree.root().as_bytes() == *revision.tree.hash() {
                return Ok(Outcome::Unchanged(revision));
            }
            persist(&subject, &mut delta, env).await?;
            revision.tree = TreeReference::from(*tree.root().as_bytes());
            revision.signature = Attest::new(revision.payload()).perform(env).await?;
            return Ok(Outcome::Minted(Box::new(Minted {
                revision,
                record,
                context,
                replaced,
            })));
        }

        // Mint the revision (the placeholder tree root is replaced below,
        // after its own records are in the tree) and record its DAG edge on
        // the line entity, its skip links, plus its attribute claims on the
        // revision entity, in the same batch delta. None of those records
        // depend on the final root — a root cannot appear inside itself.
        //
        // The skip table (logarithmic leaps through the revision DAG for
        // `common_ancestor` — see `dialog_corpus::history::extend_skips`)
        // is lifted from the parent's recorded table, read out of the base
        // tree through the line's shared node cache.
        let parent = base_revision.map(Revision::version);
        let skips = match base_revision {
            Some(base) => {
                let history = TreeHistory::from_root(subject.clone(), base.tree.hash(), store)
                    .with_record_cache(source.records());
                extend_skips(&history, &base.version()).await?
            }
            None => Vec::new(),
        };

        // The new head's causal context is the parent's plus this
        // commit's own version, and what the commit writes is the region
        // entries a reader would not derive: none on a head of its own
        // origin, two on another origin's head, and the whole map once,
        // atop a parent minted before the region existed. The head itself
        // carries none, only its own count. The parent's full context is
        // taken only when it is free (the memo holds it, or the parent
        // carries it); a commit never reads the parent's region whole to
        // learn the two entries a takeover changes (see `successor`).
        let Successor {
            count,
            carried,
            region,
            context,
        } = successor(
            base_revision,
            version,
            source.dropped(),
            &source.contexts(),
            &subject,
            &store,
            || {
                let base = base_revision.expect("only a commit with a parent walks its history");
                TreeHistory::from_root(subject.clone(), base.tree.hash(), store)
                    .with_record_cache(source.records())
            },
        )
        .await?;

        // The revision's tree root is set after the seal below (its own
        // record must enter the tree before the root is final); until then
        // it carries the tree the commit started from — the base revision's
        // root, or the derived empty tree for a genesis commit.
        let starting_tree = match base_revision {
            Some(base) => base.tree.clone(),
            None => TreeReference::from(
                *Index::empty_root(batch.manifest())
                    .map_err(DialogCorpusError::from)?
                    .as_bytes(),
            ),
        };
        let mut revision = match base_revision {
            Some(base) => base
                .advance(starting_tree, line_entity.clone(), issuer)
                .map_err(DialogCorpusError::from)?,
            None => Revision::new(starting_tree, line_entity.clone(), issuer),
        };
        if at_level_0 {
            revision.format = Fields::at_level(0);
        } else if source.migrates() {
            revision.format = revision
                .format
                .migrated()
                .map_err(DialogCorpusError::from)?;
        }
        debug_assert_eq!(revision.version(), version);
        // Sign the record before it enters the tree: the issuer's signature
        // covers everything the revision states about itself, and readers
        // (`TreeHistory::revision_record`) refuse records that don't verify
        // against the slot they were found at.
        let mut record =
            RevisionRecord::create(&revision, &profile, parent.into_iter().collect(), skips);
        record.signature = Attest::new(record.payload()?).perform(env).await?;
        debug_assert_eq!(record.version(), version);
        // The record's key carries its value through the tree's own
        // inline-vs-spill threshold, so build its entries under the manifest
        // the batch captured from the tree rather than assuming the default.
        // The entries are appended to the batch's still open buffered tree:
        // they ride the same buffered write as the data, so the record costs
        // a buffer append instead of a second canonical spine-to-leaf edit.
        #[cfg(not(test))]
        let mut entries = record.entries(batch.manifest())?;
        #[cfg(test)]
        let mut entries = if legacy::writing() {
            record.legacy_entries(batch.manifest())?
        } else {
            record.entries(batch.manifest())?
        };
        // The context region's changed entries ride with the record.
        entries.entries.extend(region);
        // The caller's machinery entries (blob-index tombstones) ride the same
        // batch as the revision record, so one seal covers data, record,
        // and entries together.
        let batch = batch.record(&store, self.entries).await?;
        let mut batch = batch.record(&store, entries).await?;
        for record in carried {
            let entries = record.entries(batch.manifest())?;
            // Boxed, since every commit holds room for it and few carry one.
            batch = Box::pin(batch.record(&store, entries)).await?;
        }

        // ONE seal covers the data writes and the record entries, into the
        // batch delta (flushing buffers to the leaves first when the caller
        // asked to canonicalize).
        tree = batch.seal(&store, &mut delta, self.canonicalize).await?;

        // Persist the tree's pending nodes before referencing the root in
        // a revision; a revision must only point at durable blocks. The
        // whole flush travels as one `Import` invocation; block buffers are
        // reference-counted, so nothing is copied on the way in, and
        // providers with native batching persist it in a single round trip
        // (one IndexedDB transaction). The entry that names the revision goes
        // beside them: it says nothing until a head is that revision, and the
        // head waits for both.
        revision.tree = TreeReference::from(*tree.root().as_bytes());
        revision.publish_region(count);
        // Sign the head last: only now are the tree root and context
        // final, and the head signature is what binds them to the issuer
        // (the in-tree record cannot contain the root of the tree it
        // lives in). A replica adopting this head verifies it first —
        // see `Pull`.
        let written = persist(&subject, &mut delta, env).map_err(CommitError::from);
        match self.entry {
            None => {
                written.await?;
                revision.signature = Attest::new(revision.payload()).perform(env).await?;
            }
            // Boxed, as most commits wake no rule.
            Some(entry) => {
                let named = Box::pin(async {
                    revision.signature = Attest::new(revision.payload()).perform(env).await?;
                    entry.write(revision.clone()).await
                });
                try_join(written, named).await?;
            }
        }

        Ok(Outcome::Minted(Box::new(Minted {
            revision,
            record,
            context,
            replaced,
        })))
    }
}

/// A test's way to commit as a release before the `revision:` scheme
/// did: with the revision's record under its older name.
#[cfg(test)]
pub(crate) mod legacy {
    use std::cell::Cell;

    thread_local! {
        static WRITING: Cell<bool> = const { Cell::new(false) };
    }

    /// Whether this thread's commits write a record under the older name.
    pub(crate) fn writing() -> bool {
        WRITING.with(Cell::get)
    }

    /// Commits on this thread write records under the older name until
    /// the guard is dropped.
    pub(crate) fn write() -> Writing {
        WRITING.with(|writing| writing.set(true));
        Writing
    }

    /// Ends [`write`] when dropped.
    pub(crate) struct Writing;

    impl Drop for Writing {
        fn drop(&mut self) {
            WRITING.with(|writing| writing.set(false));
        }
    }
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::TreeReference;
    use crate::helpers::test_repo;
    use anyhow::Result;
    use dialog_peer::helpers::test_session_with_peer;

    use dialog_corpus::{Fact, Instruction, Selector, Value};
    use futures_util::{StreamExt, stream};

    /// Two commits in sequence (no refresh between) with different entities on
    /// the same attribute: both facts must survive.
    ///
    /// Regression for the variable-key `Replace` supersede-scan bug: the
    /// scan's upper bound lost its entity (the max sentinel's `0xFF` filler
    /// made the bound unparseable after `set_entity`, so `set_attribute`'s
    /// rebuild fell back to max parts), widening the scan to every entity
    /// sorting after the new one — here the first-committed `alice`, whose
    /// fact was deleted as a "superseded prior".
    #[dialog_common::test]
    async fn it_keeps_both_facts_across_two_commits() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // alice sorts AFTER bob; alice is committed first, then bob.
        let alice = "did:key:z6MkQmQKzPsjyUz49pvaxYdiiZEuQXyNqeBkS88GTrvqnov";
        let bob = "did:key:z6MkDiL3ZaJ4V7VSdQruLenZLA4RNbu6cErR5m8K5Wj99wTF";

        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "person/name".parse()?,
                    of: alice.parse()?,
                    is: Value::String("Alice".to_string()),
                },
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await?;

        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "person/name".parse()?,
                    of: bob.parse()?,
                    is: Value::String("Bob".to_string()),
                },
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await?;

        let results: Vec<_> = branch
            .claims()
            .select(Selector::new().the("person/name".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .filter_map(|r| async { r.ok() })
            .collect()
            .await;

        assert_eq!(results.len(), 2, "both facts must survive two commits");
        Ok(())
    }

    #[dialog_common::test]
    async fn it_commits_and_selects() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let fact = Fact {
            the: "user/name".parse()?,
            of: "user:123".parse()?,
            is: Value::String("Alice".to_string()),
        };

        let instructions = stream::iter(vec![Instruction::Assert(
            fact.clone(),
            dialog_corpus::Cardinality::Many,
        )]);

        let revision = branch.commit(instructions).perform(&operator).await?;
        // The commit wrote data, so its tree is not the derived empty tree.
        let empty_tree = TreeReference::from(
            *crate::Index::empty_root(&dialog_search_tree::Manifest::default())?.as_bytes(),
        );
        assert_ne!(revision.tree, empty_tree);

        // Select should find the fact
        let selector = Selector::new().the("user/name".parse()?);
        let stream = branch
            .claims()
            .select(selector)
            .to_owned()
            .perform(&operator)
            .await?;
        tokio::pin!(stream);

        let results: Vec<_> = stream.filter_map(|r| async { r.ok() }).collect().await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].the, fact.the);
        assert_eq!(results[0].is, fact.is);

        Ok(())
    }

    /// A commit made through one handle, while another handle to the same
    /// branch commits from a stale snapshot, is not lost, and the stale one
    /// is not refused: it applies its instructions again over the head that
    /// won and publishes on top of it.
    ///
    /// `commit` checkpoints the head it builds on, then publishes CAS'd
    /// against that version. Two independent handles both snapshot the same
    /// head; one commits and advances storage, so the other's publish CAS
    /// fails, and the commit retries over the new head rather than
    /// overwriting the first commit with a tree built from the stale one.
    #[dialog_common::test]
    async fn it_applies_a_commit_racing_another_over_the_winner() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // Two independent handles to the same branch — both snapshot the same
        // (empty) head at open time.
        let writer_a = repo.branch("main").open().perform(&operator).await?;
        let writer_b = repo.branch("main").open().perform(&operator).await?;

        // A commits first, advancing the head in storage. B's cache is now
        // stale.
        let first = writer_a
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:a".parse()?,
                    is: Value::String("Alice".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        // B commits from its stale snapshot: it lands on top of A's commit.
        let second = writer_b
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: "user:b".parse()?,
                    is: Value::String("Bob".to_string()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        assert_ne!(
            second.version(),
            first.version(),
            "B minted its own revision"
        );

        // Both commits survive.
        let fresh = repo.branch("main").open().perform(&operator).await?;
        let results: Vec<_> = fresh
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(results.len(), 2, "both racing commits survive");

        Ok(())
    }

    /// A one-shot `.commit().publish()` that loses its branch's race fails
    /// as it always did, with nothing of it written; `Branch::transact` is
    /// what runs again.
    #[dialog_common::test]
    async fn it_refuses_a_one_shot_transaction_that_lost_its_race() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let writer_a = repo.branch("main").open().perform(&operator).await?;
        let writer_b = repo.branch("main").open().perform(&operator).await?;
        writer_a
            .transaction()
            .integrate(named("user:a", "Alice")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // B's handle still holds the head A built on.
        let refused = writer_b
            .transaction()
            .integrate(named("user:b", "Bob")?)
            .commit()
            .publish()
            .perform(&operator)
            .await;
        assert!(
            matches!(
                refused,
                Err(crate::CommitError::Publish(
                    crate::PublishError::VersionMismatch { .. }
                ))
            ),
            "got {refused:?}"
        );
        assert_eq!(names(&repo, &operator).await?, vec!["Alice".to_string()]);
        Ok(())
    }

    /// A transaction built by `transact` that loses its branch's race is
    /// built again over the head that won: what it read, it reads again,
    /// so a write computed from a read is computed over the winner.
    #[dialog_common::test]
    async fn it_builds_a_transaction_again_over_the_head_that_won() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let writer_a = repo.branch("main").open().perform(&operator).await?;
        let writer_b = repo.branch("main").open().perform(&operator).await?;
        let tries = AtomicUsize::new(0);
        writer_b
            .transact(|transaction| {
                let (tries, writer_a, operator) = (&tries, &writer_a, &operator);
                async move {
                    let seen = read_names(&transaction, operator).await?;
                    if tries.fetch_add(1, Ordering::SeqCst) == 0 {
                        // Another writer moves the head after this try read.
                        writer_a
                            .transact(|transaction| async move {
                                anyhow::Ok(transaction.integrate(named("user:a", "Alice")?))
                            })
                            .perform(operator)
                            .await?;
                    }
                    anyhow::Ok(transaction.integrate(named("user:b", &format!("Bob saw {seen}"))?))
                }
            })
            .perform(&operator)
            .await?;
        assert_eq!(tries.load(Ordering::SeqCst), 2, "built twice");
        assert_eq!(
            names(&repo, &operator).await?,
            vec!["Alice".to_string(), "Bob saw 1".to_string()],
            "the second build read what the winner wrote"
        );
        Ok(())
    }

    use dialog_query::attribute::Relation;
    use dialog_storage::provider::storage::VolatileSpace;

    type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

    fn named(entity: &str, name: &str) -> Result<dialog_corpus::Changes> {
        Ok(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: entity.parse()?,
                is: Value::String(name.to_string()),
            },
            dialog_corpus::Cardinality::Many,
        )]
        .into_iter()
        .collect())
    }

    /// How many names a transaction reads.
    async fn read_names(
        transaction: &crate::Transaction<&crate::Branch>,
        env: &Operator,
    ) -> Result<usize> {
        use dialog_query::query::Output as _;
        use dialog_query::{Term, the};
        Ok(transaction
            .query()
            .select(dialog_query::AttributeQuery::from(
                Term::<Relation>::from(the!("user/name"))
                    .of(Term::<dialog_corpus::Entity>::var("e"))
                    .is(Term::<String>::var("v")),
            ))
            .perform(env)
            .try_vec()
            .await?
            .len())
    }

    /// The names the branch holds, sorted.
    async fn names(repo: &crate::Repository, env: &Operator) -> Result<Vec<String>> {
        let fresh = repo.branch("main").open().perform(env).await?;
        let mut names: Vec<String> = fresh
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter_map(|fact| match fact.is {
                Value::String(name) => Some(name),
                _ => None,
            })
            .collect();
        names.sort();
        Ok(names)
    }
}

#[cfg(test)]
mod history_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::test_repo;
    use anyhow::Result;
    use dialog_peer::helpers::test_session_with_peer;

    use dialog_corpus::history::{
        Causality, History as _, HistorySelector, causality, common_ancestor,
    };
    use dialog_corpus::{Fact, Instruction, Value};
    use futures_util::{TryStreamExt as _, stream};

    fn title(of: &str, value: &str) -> Fact {
        Fact {
            the: "post/title".parse().unwrap(),
            of: of.parse().unwrap(),
            is: Value::String(value.to_string()),
        }
    }

    /// Commits record claim lineage into the history index: a replacement's
    /// record supersedes the claim it replaced, detectable via the tiered
    /// conflict detection, and every revision's DAG edge is recorded.
    #[dialog_common::test]
    async fn it_records_claim_lineage_across_commits() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let first = branch
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hej"),
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        // Refresh so the next commit builds on the published head.
        branch.refresh(&operator).await?;
        let second = branch
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hi"),
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await?;

        branch.refresh(&operator).await?;
        let history = branch.history(&operator);

        // Both claims are recorded, and the replacement's cause lists the
        // version of the claim it superseded.
        let records = history
            .select(HistorySelector::All)
            .try_collect::<Vec<_>>()
            .await?;
        let claims: Vec<_> = records
            .iter()
            .filter(|(_, record)| record.claim().the.to_string() == "post/title")
            .collect();
        assert_eq!(claims.len(), 2);
        let (first_version, first_record) = claims[0];
        let (second_version, second_record) = claims[1];
        assert_eq!(*first_version, first.version());
        assert_eq!(*second_version, second.version());
        assert!(first_record.claim().cause.is_genesis());
        assert!(second_record.claim().cause.contains(&first.version()));

        // Tier 1 conflict detection over the branch's durable history.
        assert_eq!(
            causality(
                (second_record.claim(), second_version),
                (first_record.claim(), first_version),
                &history
            )
            .await?,
            Causality::Supersedes
        );

        // Each revision's record is retrievable from the tree — parents,
        // attribution, and lineage as one atomic fact on the revision
        // entity.
        let record = history
            .revision_record(&second.version())
            .await?
            .expect("the revision record is retrievable");
        assert!(history.revision_record(&first.version()).await?.is_some());
        assert_eq!(record.branch, second.branch.clone());
        assert_eq!(record.parents, vec![first.version()]);
        assert_eq!(record.issuer, second.issuer.to_string());
        assert_eq!(record.authority, profile.did().to_string());
        assert_eq!(
            common_ancestor(&second.version(), &first.version(), &history).await?,
            Some(first.version())
        );

        // A third commit records its skip table: the level-1 link leaps two
        // first-parent steps back, from the third revision to the first.
        branch.refresh(&operator).await?;
        let third = branch
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hello"),
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let history = branch.history(&operator);
        let record = history
            .revision_record(&third.version())
            .await?
            .expect("the third revision's record is retrievable");
        assert_eq!(record.skips, vec![first.version()]);

        Ok(())
    }

    /// A commit signs what it publishes: the head revision verifies as
    /// issued by the session's operator key, and any tampering with a
    /// signed field — the tree root above all, since it is what a replica
    /// adopts on pull — breaks verification.
    #[dialog_common::test]
    async fn it_signs_the_published_head() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let revision = branch
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hej"),
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        assert_eq!(revision.issuer, operator.did());
        revision.verify()?;

        let mut swapped_root = revision.clone();
        swapped_root.tree = crate::TreeReference::from([9u8; 32]);
        assert!(
            swapped_root.verify().is_err(),
            "a head with a swapped tree root must not verify"
        );

        // Reattributing the head to another principal (here the profile,
        // a real key the operator does not hold) fails too: the signature
        // is not by the newly-named issuer.
        let mut reattributed = revision.clone();
        reattributed.issuer = profile.did();
        assert!(
            reattributed.verify().is_err(),
            "a reattributed head must not verify"
        );

        Ok(())
    }

    /// The `dialog.` namespace is reserved for version-control machinery:
    /// user instructions cannot assert, replace, or retract under it, so
    /// lineage cannot be corrupted through the ordinary write path.
    #[dialog_common::test]
    async fn it_rejects_writes_to_the_reserved_dialog_namespace() -> Result<()> {
        use dialog_corpus::DialogCorpusError;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let forged = Fact {
            the: "dialog.db/revision".parse()?,
            of: "forged:revision".parse()?,
            is: Value::String("lies".to_string()),
        };
        for instruction in [
            Instruction::Assert(forged.clone(), dialog_corpus::Cardinality::Many),
            Instruction::Assert(forged.clone(), dialog_corpus::Cardinality::One),
            Instruction::Retract(forged),
        ] {
            let result = branch
                .commit(stream::iter(vec![instruction]))
                .perform(&operator)
                .await;
            assert!(
                matches!(
                    result,
                    Err(crate::CommitError::Fact(
                        DialogCorpusError::ReservedRelation(_)
                    ))
                ),
                "writes to the reserved namespace must be refused: {result:?}"
            );
        }

        Ok(())
    }

    /// A commit whose instruction stream is empty (or entirely no-op)
    /// leaves the branch exactly where it was: same revision, same
    /// edition, no new history.
    #[dialog_common::test]
    async fn it_keeps_the_revision_for_an_empty_commit() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let first = branch
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hej"),
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let unchanged = branch
            .commit(stream::iter(Vec::<Instruction>::new()))
            .perform(&operator)
            .await?;
        assert_eq!(unchanged, first, "an empty commit mints no revision");
        assert_eq!(branch.revision(), Some(first.clone()));

        // `allow_empty` mints the revision anyway: the lineage advances —
        // DAG edge and all — even though the data did not.
        let empty = branch
            .commit(stream::iter(Vec::<Instruction>::new()))
            .allow_empty()
            .perform(&operator)
            .await?;
        assert_eq!(empty.edition, first.edition.successor());
        assert_eq!(branch.revision(), Some(empty.clone()));
        assert_ne!(
            empty.tree, first.tree,
            "the empty revision's own records still land in the tree"
        );

        branch.refresh(&operator).await?;
        let history = branch.history(&operator);
        let record = history
            .revision_record(&empty.version())
            .await?
            .expect("the empty revision's record is retrievable");
        assert!(record.parents.contains(&first.version()));

        Ok(())
    }

    /// A commit whose only instructions retract facts that were never
    /// asserted is a no-op end to end: retract-of-absent changes no index,
    /// so the branch keeps its revision and mints no new edition.
    #[dialog_common::test]
    async fn it_keeps_the_revision_when_a_commit_only_retracts_absent_facts() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let first = branch
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hej"),
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let unchanged = branch
            .commit(stream::iter(vec![Instruction::Retract(title(
                "post:9", "Never",
            ))]))
            .perform(&operator)
            .await?;
        assert_eq!(
            unchanged, first,
            "a commit that only retracts absent facts mints no revision"
        );
        assert_eq!(branch.revision(), Some(first.clone()));

        Ok(())
    }

    /// A no-op commit from a stale handle must not silently succeed: the
    /// instructions were judged no-op against a snapshot another writer
    /// has since superseded, so "nothing to do" may be wrong at the
    /// current head. Here the stale handle re-asserts a value the head
    /// has retracted in the meantime — succeeding silently would lose
    /// the re-assertion.
    ///
    /// The no-op verdict is reported only after re-reading the head: a
    /// resolve + compare rather than a same-value publish, so concurrent
    /// no-ops don't bump the cell version and fail each other spuriously,
    /// while a genuinely stale snapshot surfaces the usual
    /// `VersionMismatch` and the caller refreshes and retries.
    #[dialog_common::test]
    async fn it_does_not_treat_a_stale_snapshot_as_a_noop() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let seed = repo.branch("main").open().perform(&operator).await?;
        seed.commit(stream::iter(vec![Instruction::Assert(
            title("post:1", "Hej"),
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

        // Both handles snapshot the head with the title asserted.
        let retractor = repo.branch("main").open().perform(&operator).await?;
        let reasserter = repo.branch("main").open().perform(&operator).await?;

        // One handle retracts the title, advancing the head.
        retractor
            .commit(stream::iter(vec![Instruction::Retract(title(
                "post:1", "Hej",
            ))]))
            .perform(&operator)
            .await?;

        // The other re-asserts the same value from its stale snapshot,
        // where the write looks like a cardinality-one no-op. It must not
        // report success while leaving the title retracted at the head.
        let raced = reasserter
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hej"),
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await;

        use futures_util::StreamExt as _;
        let head = repo.branch("main").load().perform(&operator).await?;
        let reasserted = !head
            .claims()
            .select(
                dialog_corpus::Selector::new()
                    .the("post/title".parse()?)
                    .of("post:1".parse()?),
            )
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .is_empty();

        assert!(
            raced.is_err() || reasserted,
            "a stale no-op either fails loudly (so the caller refreshes \
             and retries) or lands the re-assertion; it silently did \
             neither: {raced:?}"
        );

        Ok(())
    }

    /// Data committed through a branch is tagged with the revision's
    /// version, so later commits can derive what they supersede.
    #[dialog_common::test]
    async fn it_tags_committed_data_with_the_revision_version() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let revision = branch
            .commit(stream::iter(vec![Instruction::Assert(
                title("post:1", "Hej"),
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;

        // Read the datum back through the corpus and check the tag.
        use crate::Index;
        use dialog_common::Blake3Hash as NodeHash;
        use dialog_corpus::tree::CorpusExt as _;

        let store = &operator;
        let tree = Index::at(branch.subject(), NodeHash::from(*revision.tree.hash()));
        let data = tree
            .select_data(store, &"post:1".parse()?, &"post/title".parse()?)
            .await?;
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].version, Some(revision.version()));

        Ok(())
    }
}
