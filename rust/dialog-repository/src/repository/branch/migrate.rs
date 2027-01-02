//! Moving what a branch stores to the shape this release writes.
//!
//! A release before this one keyed each number type in its own band of
//! the value index. This release keys every number in one band, in
//! dialog-number's encoding ([`NUMBER_BAND`]), and writes into no tree
//! laid out the earlier way: a commit on such a branch fails with
//! [`CommitError::NeedsMigration`]. The tree's manifest names the band
//! it is laid out in, and the field is critical, so a release before the
//! band refuses a migrated tree by name rather than misreading it.
//!
//! [`Branch::migrate_storage`] is the rewrite: every entry of the head's
//! tree, facts and history alike, re-keyed under the band (see
//! [`rekey_tree`]) into a tree created under the same manifest with the
//! band set, published as a revision that descends from the head. The
//! rewrite is deterministic, so two replicas that migrate the same head
//! produce the same tree, and nothing is lost: a datum carries its
//! versions and a history record its claim, and neither depends on the
//! band.
//!
//! # Once, from an earlier release
//!
//! A rule an earlier release stored is inert here: its body, or the entity it
//! is under, is not what this release gives it. [`Branch::migrate`] is the
//! whole move for a branch such a release wrote, and until it ran a commit on
//! the branch is refused with [`CommitError::NeedsMigration`], while reads and
//! pulls go on, and a push of it is refused as well
//! ([`PushError::NeedsMigration`](crate::PushError::NeedsMigration)). Whether
//! it has to run is said by this replica's own record of where its rules last
//! ran, and of a pull that brought what such a release wrote since: the
//! migration runs again then, over what came.
//!
//! An edit that this device made and had not sent may meet what the migration
//! of another wrote. The migration of this one, which merged the two, settles
//! them ([`carried`]).
//!
//! So ask [`Branch::needs_migration`] when a branch is opened and after every
//! pull, and never remember that a branch is migrated. It fetches one block at
//! most, which every read of the branch needs.
//!
//! Pull before migrating, where the branch has a remote. Another device may
//! have migrated already, and there is then nothing left to do, or have
//! withdrawn a rule or edited what this one holds: a migration after the pull
//! brings back no such rule and writes over no such edit. Where the remote does
//! not answer, wait with it, and go on reading. Where there is none, or it
//! refuses the device, migrate what the device holds. A device that holds a
//! part of the branch fetches the rest of its rules to migrate, and where it
//! cannot reach them it migrates nothing.
//!
//! An application that brings rules of its own begins it with
//! [`Branch::migration`] and adds its commits: it withdraws the rules it
//! stored on the earlier release and installs those that take their place. The
//! rules left are a person's, and are converted. Then every rule runs once,
//! over what had arrived since the earlier release last ran its rules, and all
//! of it is published as one move of the head. A rule fires for nothing that
//! was there before, one the application installs in the migration included, so
//! what a person wrote since stands. A rule that is to fire over what holds is
//! installed in a commit after it.
//!
//! # Two devices at once
//!
//! Two devices that migrate the same branch apart each write anew what an
//! earlier release stored, and the one that pushes second merges both: what a
//! person wrote on one can then be outvoted by what the other wrote anew. So a
//! branch that has a remote is migrated by one call that pulls, migrates and
//! pushes, and in which the branch goes forward only once the push is taken:
//!
//! ```no_run
//! # use dialog_repository::{Branch, Download, SyncEnv, SyncError};
//! # async fn example<Env: SyncEnv>(branch: Branch, env: &Env) -> Result<(), SyncError> {
//! branch.migrate().sync(Download::QueriedRanges).perform(env).await?;
//! # Ok(())
//! # }
//! ```
//!
//! Where another device came first the push is refused, the migration given up
//! as if it had not been, and the next one starts from what that device
//! pushed. An application that brings rules of its own does the same with
//! [`BeginMigration::to_push`] and [`EndMigration::push`].
//!
//! [`Migrate::perform`] on a branch with a remote is refused with
//! [`CommitError::MigratesWithRemote`] while a migration is due. Where no other
//! device has what the branch holds, as before the remote took anything of it,
//! say so with [`Migrate::alone`]. So it is with [`BeginMigration::perform`] and
//! [`BeginMigration::alone`].
//!
//! The call needs the remote, so a device that is offline does not migrate this way.
//! It stays in the earlier form until it has a connection: it reads and
//! answers, and a commit on it is refused with
//! [`CommitError::NeedsMigration`].
//!
//! # What had arrived
//!
//! What had arrived may have come with an edit of what a rule writes for it, or
//! have been run over by a device that migrated before. So a rule written with
//! no trigger, as an earlier release stores every one, replaces no value there
//! and takes none back: a match that would is left, whole, and
//! `dialog.rule/set-aside` says so. One written with a trigger says in an
//! `unless` what it leaves. After the migration both fire as any rule does. What
//! a person took back on a device that migrated before is not told from what
//! was never written, and is written again.
//!
//! What is stored in a durable layer is another tree, and stays as it is:
//! [`Migrated::layers`] reports the rules there that are inert.

use dialog_capability::{Fork, Provider};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::history::Version;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::tree::is_reserved;
use dialog_corpus::tree::rekey::rekey_tree;
use dialog_corpus::tree::{META_NAME, WRITTEN_AGAIN};
use dialog_corpus::{
    ArchiveDelta, Cardinality, Changes, DialogCorpusError, Entity, Fact, Instruction, NUMBER_BAND,
    Relation, Selector, Statement, Update, Value,
};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, OperatorExt as _};
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::blob::Size as BlobSize;
use dialog_effects::memory::{Publish, Resolve};
use dialog_query::attribute::The;
use dialog_query::attribute::declaration::{Declaration, identifier_attr};
use dialog_query::rule::statement::name_attr;
use dialog_search_tree::Manifest;
use dialog_search_tree::nodes;
use futures_util::future::{join, try_join, try_join_all, try_join3};
use futures_util::{TryStreamExt as _, stream};
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;
use tokio::sync::oneshot;

use crate::placement::{Declared, branch_tree_attr, declared, layer_type_attr};
use crate::repository::archive::persist;
use crate::repository::archive::{TreeEnv, erased};
use crate::repository::branch::commit::Commit;
use crate::repository::branch::context::begin_successor;
use crate::repository::branch::induction::MarkError;
use crate::repository::branch::push::Pushed;
use crate::repository::branch::registry::RegistryEnv;
use crate::repository::branch::transaction::{Replacing, awaits_migration};
use crate::repository::branch::upgrade::{Decoded, Read, convert, moved};
use crate::repository::snapshot::Snapshot;
use crate::rules::{is_body, is_rule_attribute, on_attr, source_attr};
use crate::stack::durable::{claims, facts_of, on_entity, standing, tree_named};
use crate::untyped::Untyped;
use crate::{
    Branch, CommitError, Download, Entry, Index, PublishError, PullError, PushError, REGISTRY,
    RemoteSite, Report, Revision, RulesUpgraded, SyncEnv, SyncError, TransactionBatch,
    TreeReference, origin_of,
};

mod carried;
mod met;
pub(super) use carried::{Came, Strays, Unsent, came_since, has_moved, strays, unsent};
use carried::{Held, Names, carried_from, carried_in, held, settle, wrote_before};
pub(super) use met::{Lines, met, migrates_on, weigh};
mod overruled;
pub(super) use overruled::Ages;
use overruled::{Age, Moves, ages_of, overrule, told};

/// What a migration runs with: every capability a commit needs.
pub trait MigrateEnv:
    Provider<BlobSize>
    + Provider<BlobImport>
    + Provider<BlobRead>
    + Provider<BlobLoad>
    + Provider<Get>
    + Provider<Put>
    + Provider<Import>
    + Provider<ArchiveLoad>
    + Provider<nodes::Read<CorpusNode>>
    + Provider<nodes::Preload<CorpusNode>>
    + Provider<nodes::Write<CorpusNode>>
    + Provider<Resolve>
    + Provider<Publish>
    + Provider<Identify>
    + Provider<Attest>
    + Provider<dialog_corpus::Preload>
    + Provider<dialog_corpus::Speculation>
    + Provider<Fork<RemoteSite, Resolve>>
    + Holds
    + ConditionalSync
    + 'static
{
}

impl<Env> MigrateEnv for Env where
    Env: Provider<BlobSize>
        + Provider<BlobImport>
        + Provider<BlobRead>
        + Provider<BlobLoad>
        + Provider<Get>
        + Provider<Put>
        + Provider<Import>
        + Provider<ArchiveLoad>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<nodes::Write<CorpusNode>>
        + Provider<Resolve>
        + Provider<Publish>
        + Provider<Identify>
        + Provider<Attest>
        + Provider<dialog_corpus::Preload>
        + Provider<dialog_corpus::Speculation>
        + Provider<Fork<RemoteSite, Resolve>>
        + Holds
        + ConditionalSync
        + 'static
{
}

/// What a migration did: [`Branch::migrate`] or
/// [`TransactionBatch::migrate`].
#[derive(Debug, Clone, Default)]
pub struct Migrated {
    /// What became of the rules, each by the entity it was stored under.
    pub rules: RulesUpgraded,
    /// The rules an earlier release stored on the branch, with their names:
    /// empty where the application began the migration itself, which
    /// [`Migration::rules`] told.
    pub stored: Vec<StoredRule>,
    /// The rules an earlier release stored in durable layers, which a
    /// migration of the branch does not move.
    pub layers: Vec<LayerRules>,
    /// What the rules did not do as they ran over what had arrived: a match
    /// left out, or a rule. Those the application installed in this migration
    /// come first, then by rule and reason. The branch says the same of each
    /// under `dialog.rule/set-aside`, until it is opened again.
    pub set_aside: Vec<RuleSetAside>,
    /// The head the migration published, or `None` where it wrote nothing.
    pub revision: Option<Revision>,
}

/// A rule that was set aside as a migration ran it, whole or for a match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleSetAside {
    /// The rule's entity.
    pub rule: Entity,
    /// Whether the application installed it in this migration. Its author has
    /// something to change then: an effect that says nothing to end it, most
    /// often. Any other rule was the branch's, and left what it would have
    /// undone.
    pub installed: bool,
    /// Why, as `dialog.rule/set-aside` says it.
    pub reason: String,
}

impl Migrated {
    /// Whether it wrote nothing.
    pub fn is_empty(&self) -> bool {
        self.revision.is_none()
    }
}

/// A migration that has begun: a chain of commits no one else sees, and what
/// the application may want to decide on before it is published.
///
/// The application adds its commits to [`batch`](Self::batch), withdrawing its
/// old library and installing the new one, say. No rule runs in them.
/// [`TransactionBatch::migrate`] then converts what is left, runs the rules
/// once over what had arrived before the migration, and publishes all of it as
/// one move of the head.
pub struct Migration {
    /// The chain, for the application to add to.
    pub batch: TransactionBatch,
    /// The rules an earlier release stored on the branch, which are inert
    /// here. One the application does not withdraw is converted.
    pub rules: Vec<StoredRule>,
    /// Those in the branch's durable layers, which stay as they are.
    pub layers: Vec<LayerRules>,
}

/// A rule an earlier release stored.
///
/// Retracting it in the migration withdraws it, with its indexes and its name:
/// the only way to, as an application can neither build the rule that release
/// stored nor write what a rule is stored as. One of a layer
/// ([`LayerRules`]) is not stored on the branch, and retracting it there takes
/// nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredRule {
    entity: Entity,
    names: Vec<Value>,
    concludes: Vec<The>,
    facts: Vec<Fact>,
}

impl StoredRule {
    /// The entity it is stored under.
    pub fn entity(&self) -> &Entity {
        &self.entity
    }

    /// What it was named, `dialog.rule/name` and `dialog.meta/name`.
    pub fn names(&self) -> &[Value] {
        &self.names
    }

    /// The relations it concludes, or none where its body does not read.
    pub fn concludes(&self) -> &[The] {
        &self.concludes
    }
}

impl Statement for StoredRule {
    fn assert(self, update: &mut impl Update) {
        for Fact { the, of, is } in self.facts {
            update.record(the, of, is, Cardinality::Many);
        }
    }

    fn retract(self, update: &mut impl Update) {
        for Fact { the, of, is } in self.facts {
            update.unrecord(the, of, is);
        }
    }
}

/// The rules an earlier release stored in a durable layer.
#[derive(Debug, Clone, PartialEq)]
pub struct LayerRules {
    /// The layer.
    pub layer: Entity,
    /// Its rules that are inert here, or why the layer does not read.
    pub rules: Result<Vec<StoredRule>, String>,
}

impl Branch {
    /// The value encoding the head's tree is laid out in: [`NUMBER_BAND`]
    /// for a tree this release wrote, `0` for one an earlier release
    /// wrote, and `None` for a branch with no revision.
    pub async fn storage_encoding<Env>(&self, env: &Env) -> Result<Option<u32>, CommitError>
    where
        Env: Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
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
        let Some(revision) = self.revision() else {
            return Ok(None);
        };
        let store = erased(env);
        let tree = Index::at(self.subject(), NodeHash::from(*revision.tree.hash()));
        let manifest = tree
            .manifest(&store)
            .await
            .map_err(DialogCorpusError::from)?;
        Ok(Some(manifest.value_encoding))
    }

    /// Whether a write fails with [`CommitError::NeedsMigration`] until
    /// [`migrate`](Self::migrate) or a [`migration`](Self::migration) runs:
    /// where this replica's rules last ran on the release before this one, or
    /// never ran and that release wrote the head, or where a pull brought a
    /// head that release wrote since they ran, or where the head's tree is laid
    /// out as a release before that wrote it.
    ///
    /// Of a space's registry of branches, [`REGISTRY`], only the first and the
    /// last are asked: this release leaves its head as the one before wrote
    /// it, so the head does not tell who did.
    ///
    /// So a device still on the earlier release that pushes after this one
    /// migrated brings the refusal back, and the same migration runs again over
    /// what it brought. Once a migrated head is pushed that release can neither
    /// pull nor push, and it is over.
    pub async fn needs_migration<Env>(&self, env: &Env) -> Result<bool, CommitError>
    where
        Env: Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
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
        let Some(head) = self.revision() else {
            return Ok(false);
        };
        if self.rules_await_migration(&head, env).await? {
            return Ok(true);
        }
        Ok(self
            .storage_encoding(env)
            .await?
            .is_some_and(|encoding| encoding != NUMBER_BAND))
    }

    /// Whether the rules an earlier release stored on this branch have yet to
    /// be migrated, by this replica's own record alone.
    pub(crate) async fn rules_await_migration<Env>(
        &self,
        head: &Revision,
        env: &Env,
    ) -> Result<bool, MarkError>
    where
        Env: Provider<Resolve> + ConditionalSync,
    {
        let mark = self.owed().beside(self.induction_cell(), Some(head), env);
        let mark = mark.await?.map(|(mark, _)| mark);
        Ok(awaits_migration(self, mark.as_ref(), head))
    }

    /// Rewrite the head's tree under `value_encoding` and publish the
    /// rewrite as a revision. [`NUMBER_BAND`] is the encoding this release
    /// writes, and [`migrate_storage`](Self::migrate_storage) is the
    /// rewrite to it; `0` lays the tree out the way the release before the
    /// band did, which is how a test produces a branch as that release
    /// left it.
    pub fn rekey_storage(&self, value_encoding: u32) -> RekeyStorage<'_> {
        RekeyStorage {
            branch: self,
            value_encoding,
        }
    }

    /// Rewrite the head's tree under the band this release writes. See
    /// the [module documentation](self).
    pub fn migrate_storage(&self) -> RekeyStorage<'_> {
        self.rekey_storage(NUMBER_BAND)
    }

    /// Move what an earlier release wrote on this branch to what this release
    /// reads and writes, in one publish: a migration to which the application
    /// adds nothing. See the [module documentation](self).
    ///
    /// This is for a branch that no other device shares. Where one does, use
    /// [`Migrate::sync`]: of two devices that each migrated alone, the one that
    /// syncs later can undo what a person changed on the other since, or changed
    /// before and had not pushed. So where the branch has a remote and
    /// [`needs_migration`](Self::needs_migration) says yes, this is refused with
    /// [`CommitError::MigratesWithRemote`] and writes nothing, unless the caller
    /// says that nobody else has the branch, with [`Migrate::alone`].
    ///
    /// Where another process (a second tab) moves the branch meanwhile, this
    /// goes on from the head that one left, and writes nothing if that one has
    /// migrated it. It gives up after eight heads, with
    /// [`PublishError::VersionMismatch`](crate::PublishError::VersionMismatch)
    /// under [`CommitError::Publish`], having moved nothing: call it again.
    ///
    /// A [`migration`](Self::migration) holds commits of the application's, so
    /// it is not run again by itself: it fails so the first time. Ask
    /// [`needs_migration`](Self::needs_migration), and begin another if it
    /// says so.
    pub fn migrate(&self) -> Migrate<'_> {
        Migrate { branch: self }
    }

    /// Begin a migration the application adds its own commits to: see
    /// [`Migration`].
    ///
    /// An effect installed in it needs what ends it, as in any commit: an
    /// `unless` on what it writes, say. An ordinary commit that installs one
    /// without is refused. A migration goes on, as no fact that happened to
    /// arrive is to keep a device from saving: what the effect wrote for the
    /// fact is left out, here and in every commit after, and
    /// [`Migrated::set_aside`] names it. So an application's test of its
    /// migration, over a store with a fact each effect fires for, asserts that
    /// none it installed is there:
    ///
    /// ```no_run
    /// # use dialog_query::InductiveRule;
    /// # use dialog_repository::{Branch, CommitError, MigrateEnv};
    /// # async fn example<Env: MigrateEnv>(
    /// #     branch: Branch,
    /// #     label: InductiveRule,
    /// #     env: &Env,
    /// # ) -> Result<(), CommitError> {
    /// if let Some(migration) = branch.migration().perform(env).await? {
    ///     let mut transaction = migration.batch.transaction();
    ///     for rule in migration.rules {
    ///         transaction = transaction.retract(rule);
    ///     }
    ///     // (rule (?user :user/name ?name)
    ///     //   (unless (?user :user/label _))
    ///     //   (assert (?user :user/label ?name)))
    ///     let batch = transaction.assert(label).commit().perform(env).await?;
    ///     let migrated = batch.migrate().perform(env).await?;
    ///     assert!(!migrated.set_aside.iter().any(|aside| aside.installed));
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn migration(&self) -> BeginMigration<'_> {
        BeginMigration {
            branch: self,
            ahead: false,
            alone: false,
        }
    }
}

/// Command created by [`Branch::rekey_storage`].
pub struct RekeyStorage<'a> {
    branch: &'a Branch,
    value_encoding: u32,
}

impl RekeyStorage<'_> {
    /// Rewrite the head's tree and publish the rewrite. `None` when the
    /// branch has no revision or its tree is already laid out under the
    /// encoding asked for.
    pub async fn perform<Env>(self, env: &Env) -> Result<Option<Revision>, CommitError>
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
        let branch = self.branch;
        let Some(revision) = branch.revision() else {
            return Ok(None);
        };
        let store = erased(env);
        let subject = branch.subject();
        let tree = Index::at(subject.clone(), NodeHash::from(*revision.tree.hash()));
        let manifest = tree
            .manifest(&store)
            .await
            .map_err(DialogCorpusError::from)?;
        if manifest.value_encoding == self.value_encoding {
            return Ok(None);
        }
        let target = Manifest {
            value_encoding: self.value_encoding,
            ..manifest
        };
        // The rewrite's nodes are persisted before the revision that
        // names them is minted: a revision points only at durable blocks.
        let mut delta = ArchiveDelta::zero();
        let rewritten = rekey_tree(&tree, &store, &mut delta, target).await?;
        persist(&subject, &mut delta, env).await?;
        let commit = branch
            .commit(stream::empty())
            .rebuilding(rewritten)
            .allow_empty();
        // The release before lays a tree out this way too, and reads its
        // registry on (see `registry::apply`).
        let commit = match branch.name() == REGISTRY {
            true => commit.keeping_level(),
            false => commit,
        };
        // Boxed: the commit is a large future, and this one runs once.
        let revision = Box::pin(commit.perform(env)).await?;
        Ok(Some(revision))
    }
}

/// How many heads [`Branch::migrate`] starts from before it gives up on a
/// branch that others keep moving.
const ATTEMPTS: usize = 8;

/// Command created by [`Branch::migrate`].
pub struct Migrate<'a> {
    branch: &'a Branch,
}

impl<'a> Migrate<'a> {
    /// Pull first, and push the migration before the branch goes forward to
    /// it: for a branch that has a remote. See [`SyncMigration::perform`].
    /// The pull brings local what `download` names, as [`Branch::pull`]'s does.
    pub fn sync(self, download: Download) -> SyncMigration<'a> {
        SyncMigration {
            branch: self.branch,
            download,
        }
    }

    /// Migrate a branch that has a remote without asking it: for one of which
    /// no other device holds anything that this one lacks, as where its remote
    /// has taken nothing of it yet. The next push sends what was migrated.
    ///
    /// Where that is not so, a later sync can undo what a person changed on
    /// another device: use [`sync`](Self::sync).
    pub fn alone(self) -> LoneMigration<'a> {
        LoneMigration {
            branch: self.branch,
        }
    }

    /// Migrate the branch and publish. Writes nothing where nothing is left to
    /// migrate.
    ///
    /// Refused with [`CommitError::MigratesWithRemote`] where a migration is due
    /// and the branch has a remote. Where another writer moved the head
    /// meanwhile it goes on from that head: see [`Branch::migrate`].
    pub async fn perform<Env: MigrateEnv>(self, env: &Env) -> Result<Migrated, CommitError> {
        let branch = self.branch;
        let due: Untyped<'_, _> = Box::pin(branch.needs_migration(env));
        if branch.has_remote() && due.await? {
            return Err(CommitError::MigratesWithRemote {
                branch: branch.name().to_string(),
            });
        }
        // Erased, so that a host has as much room above this as above the call
        // it makes (see `tests/spawned_depth.rs`).
        let step: Untyped<'_, _> = Box::pin(self.alone().perform(env));
        step.await
    }
}

/// Command created by [`Migrate::alone`].
pub struct LoneMigration<'a> {
    branch: &'a Branch,
}

impl LoneMigration<'_> {
    /// Migrate the branch and publish, whether or not it has a remote: see
    /// [`Migrate::perform`].
    pub async fn perform<Env: MigrateEnv>(self, env: &Env) -> Result<Migrated, CommitError> {
        for _ in 1..ATTEMPTS {
            match self.attempt(env).await {
                Err(CommitError::Publish(PublishError::VersionMismatch { .. })) => {
                    self.branch.catch_up(env).await?;
                }
                done => return done,
            }
        }
        self.attempt(env).await
    }

    async fn attempt<Env: MigrateEnv>(&self, env: &Env) -> Result<Migrated, CommitError> {
        let begun = Box::pin(self.branch.migration().alone().perform(env)).await?;
        let Some(Migration {
            batch,
            rules,
            layers,
        }) = begun
        else {
            return Ok(Migrated::default());
        };
        let migrated = Box::pin(batch.migrate().perform(env)).await?;
        Ok(Migrated {
            stored: rules,
            layers,
            ..migrated
        })
    }
}

/// Command created by [`Migrate::sync`].
pub struct SyncMigration<'a> {
    branch: &'a Branch,
    download: Download,
}

impl SyncMigration<'_> {
    /// Pull, migrate and push, as one step: every upstream the branch pushes to
    /// either gets the whole migration or the branch is not migrated.
    ///
    /// The branch goes forward once an upstream took the migration, and nothing
    /// is due after it: neither another migration nor a push. Until then it is
    /// as the pull left it, in the earlier form. So where this fails, or the
    /// process ends at any point of it, call it again:
    ///
    /// - Refused, as another device pushed meanwhile: what that one pushed is
    ///   pulled and it is tried again, eight times at most, and then this fails
    ///   with [`PushError::NonFastForward`] under [`SyncError::Push`].
    /// - The remote does not answer: the pull or the push fails, and the branch
    ///   stays in the earlier form until a call that reaches it.
    /// - This device may read the remote and not write to it: the push is
    ///   refused as [unauthorized](crate::UploadError), and nothing is written
    ///   there. Once a device that may write has migrated the branch, this call
    ///   takes that and has nothing to push.
    /// - The remote took the migration and its answer was lost, or the process
    ///   ended before the branch went forward: the pull of the next call brings
    ///   it.
    ///
    /// With several upstreams of which some took it, the branch goes forward,
    /// and the rest are reported as a push reports them, with
    /// [`PushError::Partial`].
    ///
    /// A commit another handle makes on the branch meanwhile is refused with
    /// [`CommitError::NeedsMigration`], as it is until any migration ran: make
    /// it again after.
    ///
    /// Where nothing is to be migrated this is a pull and a push.
    pub async fn perform<Env: SyncEnv>(self, env: &Env) -> Result<Migrated, SyncError> {
        for _ in 1..ATTEMPTS {
            match self.attempt(env).await {
                // An upstream that is a branch of this replica refuses in the
                // second way where it moved as it was written.
                Err(SyncError::Push(
                    PushError::NonFastForward { .. }
                    | PushError::Publish(PublishError::VersionMismatch { .. }),
                )) => {}
                Err(
                    SyncError::Commit(CommitError::Publish(PublishError::VersionMismatch {
                        ..
                    }))
                    | SyncError::Pull(PullError::Publish(PublishError::VersionMismatch { .. })),
                ) => {
                    let caught_up = self.branch.catch_up(env).await;
                    caught_up.map_err(CommitError::from)?;
                }
                done => return done,
            }
        }
        self.attempt(env).await
    }

    async fn attempt<Env: SyncEnv>(&self, env: &Env) -> Result<Migrated, SyncError> {
        let branch = self.branch;
        Box::pin(branch.pull(self.download.clone()).perform(env)).await?;
        let due = branch.needs_migration(env).await?;
        let begun = match due {
            true => Box::pin(branch.migration().to_push().perform(env)).await?,
            false => None,
        };
        let Some(Migration {
            batch,
            rules,
            layers,
        }) = begun
        else {
            Box::pin(branch.push().perform(env)).await?;
            return Ok(Migrated::default());
        };
        let migrated = Box::pin(batch.migrate().push(branch).perform(env)).await?;
        Ok(Migrated {
            stored: rules,
            layers,
            ..migrated
        })
    }
}

/// Command created by [`Branch::migration`].
pub struct BeginMigration<'a> {
    branch: &'a Branch,
    ahead: bool,
    alone: bool,
}

impl BeginMigration<'_> {
    /// Begin a migration that ends with [`EndMigration::push`]. Pull first.
    ///
    /// Its commits are minted on a line of their own and not as the branch's
    /// next ones: an upstream can hold them while the branch does not, and the
    /// branch must never mint another revision under the version of one that is
    /// out there.
    pub fn to_push(mut self) -> Self {
        self.ahead = true;
        self
    }

    /// Begin a migration of a branch that has a remote and end it with
    /// [`EndMigration::perform`], without asking the remote: where no other
    /// device has the branch, as with [`Migrate::alone`].
    pub fn alone(mut self) -> Self {
        self.alone = true;
        self
    }

    /// Read what there is to migrate, and stage a tree of an older layout
    /// anew. `None` where the branch has no head. Publishes nothing.
    ///
    /// Refused with [`CommitError::MigratesWithRemote`] where a migration is due
    /// and the branch has a remote, unless it is begun [`to_push`](Self::to_push)
    /// or [`alone`](Self::alone).
    pub async fn perform<Env: MigrateEnv>(
        self,
        env: &Env,
    ) -> Result<Option<Migration>, CommitError> {
        let step: Untyped<'_, _> = Box::pin(self.begin(env));
        step.await
    }

    async fn begin<Env: MigrateEnv>(self, env: &Env) -> Result<Option<Migration>, CommitError> {
        let branch = self.branch;
        let shared = !self.alone && branch.has_remote() && branch.needs_migration(env).await?;
        if shared && !self.ahead {
            return Err(CommitError::MigratesWithRemote {
                branch: branch.name().to_string(),
            });
        }
        let head = branch.revision();
        let operator = Identify.perform(env).await?;
        // Random, as a snapshot's is: no two that are given up may share one.
        let line = self.ahead.then(met::line).transpose()?;
        let origin = match &line {
            Some(line) => origin_of(line, &operator.did()),
            None => {
                branch
                    .commit_identity(operator.profile(), &operator.did())
                    .1
            }
        };
        let Some(mut batch) = Box::pin(TransactionBatch::migrating(branch, line, env)).await?
        else {
            return Ok(None);
        };
        if let Some(migrating) = &mut batch.migrating {
            migrating.shared = shared.then(|| branch.name().to_string());
        }
        let store = erased(env);
        let subject = branch.subject();
        let tree = Index::at(
            subject.clone(),
            NodeHash::from(*batch.revision().tree.hash()),
        );
        let manifest = tree
            .manifest(&store)
            .await
            .map_err(DialogCorpusError::from)?;
        if manifest.value_encoding != NUMBER_BAND {
            let target = Manifest {
                value_encoding: NUMBER_BAND,
                ..manifest
            };
            let mut delta = ArchiveDelta::zero();
            let rewritten = rekey_tree(&tree, &store, &mut delta, target).await?;
            persist(&subject, &mut delta, env).await?;
            let commit = Commit::new(batch.staged_view(), stream::empty())
                .rebuilding(rewritten)
                .allow_empty();
            // The registry stays where the release before reads it (see
            // `registry::apply`), unless rules of that release ran on it.
            let ran = batch.migrating.as_ref().is_some_and(|held| held.needed);
            let commit = match branch.name() == REGISTRY && !ran {
                true => commit.keeping_level(),
                false => commit,
            };
            Box::pin(commit.perform(env)).await?;
            batch.adopt();
        }
        let archive = ArchiveScope::new(subject);
        let root = batch.revision().tree;
        // What the first commit of the migration needs beside its rules, and
        // waits for nothing in them.
        let count = async {
            if let Some(head) = &head {
                begin_successor(head, &origin, &branch.contexts(), &branch.subject(), &store).await;
            }
        };
        let came = batch.migrating.iter().filter(|held| held.needed);
        let came = came.flat_map(|held| &held.arrived);
        let came: Vec<Instruction> = came
            .filter(|row| row.fact().the == source_attr())
            .cloned()
            .collect();
        let primary = async {
            let bodies = claims(&archive, &root, &source_attr(), None, store).await?;
            let bodies = bodies.into_iter().map(|(rule, body, _)| (rule, body));
            let bodies: Vec<_> = bodies.collect();
            let unrun = unrun(&bodies, &came);
            let rules = stored_rules(&archive, &root, bodies, store).await?;
            Ok::<_, CommitError>((rules, unrun))
        };
        let read = try_join(primary, layer_rules(&archive, &root, store));
        let (read, ()) = join(read, count).await;
        let ((rules, unrun), layers) = read?;
        if let Some(migrating) = &mut batch.migrating {
            migrating.unrun = unrun;
        }
        Ok(Some(Migration {
            batch,
            rules,
            layers,
        }))
    }
}

/// The rules, as this release names them, that never ran on this device: a body
/// of each is among what `came` since its rules last ran, and none that stood
/// then says the same rule. `bodies` are all the tree holds now, each by the
/// entity it is under.
///
/// Each has beside it the effects that went meanwhile, that no body says now and
/// that wrote a relation it writes. An application replaced its rules on another
/// device, and those ran here: what they wrote is not written again.
fn unrun(bodies: &[(Entity, Value)], came: &[Instruction]) -> Replacing {
    let (mut entered, mut left) = (Vec::new(), Vec::new());
    for row in came {
        let Fact { of, is, .. } = row.fact();
        if is_body(is) {
            match row {
                Instruction::Retract(_) => left.push(is),
                _ => entered.push((of, is)),
            }
        }
    }
    let rules = entered.iter().filter_map(|(_, body)| moved(body));
    let mut unrun: BTreeMap<Entity, Decoded> = rules.map(|rule| (rule.identity(), rule)).collect();
    if unrun.is_empty() {
        return Replacing::new();
    }
    let mut now: BTreeSet<Entity> = unrun.keys().cloned().collect();
    for (of, body) in bodies {
        if is_body(body)
            && !entered.contains(&(of, body))
            && let Some(ran) = moved(body)
        {
            unrun.remove(&ran.identity());
            now.insert(ran.identity());
        }
    }
    let mut went = BTreeMap::new();
    for ran in left.into_iter().filter_map(moved) {
        if now.contains(&ran.identity()) {
            unrun.remove(&ran.identity());
        } else if matches!(ran, Decoded::Inductive(_)) {
            went.insert(ran.identity(), ran);
        }
    }
    let replaced = |rule: Decoded| {
        let writes = rule.concludes();
        let went = went.values().filter_map(|ran| match ran {
            Decoded::Inductive(effect) => {
                let shares = ran.concludes().iter().any(|the| writes.contains(the));
                shares.then(|| effect.clone())
            }
            Decoded::Deductive(_) | Decoded::Syntax(_) => None,
        });
        went.collect()
    };
    let unrun = unrun.into_iter();
    unrun.map(|(of, rule)| (of, replaced(rule))).collect()
}

/// The rules among `bodies`, which the tree at `root` stores, that are inert
/// here: under an entity that is not the rule's, or in a body that does not
/// read.
async fn stored_rules(
    archive: &ArchiveScope,
    root: &TreeReference,
    bodies: Vec<(Entity, Value)>,
    store: &dyn TreeEnv,
) -> Result<Vec<StoredRule>, CommitError> {
    let mut rules: Vec<StoredRule> = Vec::new();
    // What a rule of this release keeps under an entity that holds an earlier
    // one's body as well: withdrawing that one leaves it.
    let mut kept: BTreeMap<Entity, Vec<(Relation, Value)>> = BTreeMap::new();
    for (entity, body) in bodies {
        if !is_body(&body) {
            continue;
        }
        let concludes = match Decoded::read(&body) {
            Read::Rule(rule) if rule.identity() == entity => {
                let kept = kept.entry(entity).or_default();
                kept.push((source_attr(), body.clone()));
                kept.extend(written_by(&rule));
                continue;
            }
            // No earlier release stored a definition: one that does not read
            // here is a peer's, or a later release's, and is not withdrawn
            // with what an earlier release left.
            _ if matches!(body, Value::Composite(_)) => continue,
            Read::Rule(rule) => rule.concludes(),
            Read::Unmapped(_) | Read::Undecodable(_) => Vec::new(),
        };
        match rules.iter_mut().find(|rule| rule.entity == entity) {
            Some(held) => held.concludes.extend(concludes),
            None => rules.push(StoredRule {
                entity,
                names: Vec::new(),
                concludes,
                facts: Vec::new(),
            }),
        }
    }
    let name: Relation = META_NAME.parse()?;
    let named = name_attr();
    try_join_all(rules.iter_mut().map(async |rule| {
        let mut facts = facts_of(archive, root, &rule.entity, store).await?;
        // Anything else said of it is a person's.
        facts.retain(|fact| fact.the == name || is_rule_attribute(&fact.the));
        if let Some(kept) = kept.get(&rule.entity) {
            facts.retain(|fact| {
                !kept
                    .iter()
                    .any(|(the, is)| *the == fact.the && *is == fact.is)
            });
        }
        let names = |the: &Relation| {
            let facts = facts.iter().filter(|fact| fact.the == *the);
            facts.map(|fact| fact.is.clone()).collect::<Vec<_>>()
        };
        rule.names = [names(&named), names(&name)].concat();
        rule.facts = facts;
        Ok::<_, CommitError>(())
    }))
    .await?;
    Ok(rules)
}

/// What installing `rule` writes under its identity.
fn written_by(rule: &Decoded) -> Vec<(Relation, Value)> {
    let mut changes = Changes::new();
    rule.assert_into(&mut changes);
    let instructions = changes.into_instructions().into_iter();
    instructions
        .map(|instruction| instruction.fact().clone())
        .map(|fact| (fact.the, fact.is))
        .collect()
}

/// The rules each durable layer the primary declares stores that are inert
/// here. A layer is another tree, a peer's it may be: one that does not read
/// is said to be so, and stops nothing.
async fn layer_rules(
    archive: &ArchiveScope,
    root: &TreeReference,
    store: &dyn TreeEnv,
) -> Result<Vec<LayerRules>, CommitError> {
    let declared_layers = claims(archive, root, &layer_type_attr(), None, store).await?;
    let mut layers: Vec<Entity> = declared_layers
        .into_iter()
        .filter(|(layer, kind, _)| matches!(declared(layer, kind), Declared::Layer(_)))
        .map(|(layer, _, _)| layer)
        .collect();
    layers.sort();
    layers.dedup();
    let pointer = branch_tree_attr();
    let read = layers.into_iter().map(async |layer| {
        let trees = on_entity(archive, root, &pointer, &layer, store).await?;
        let mut rules: Result<Vec<StoredRule>, String> = Ok(Vec::new());
        for tree in trees.iter().filter_map(tree_named) {
            let found = async {
                let bodies = claims(archive, &tree, &source_attr(), None, store).await?;
                let bodies = bodies.into_iter().map(|(rule, body, _)| (rule, body));
                stored_rules(archive, &tree, bodies.collect(), store).await
            };
            match (&mut rules, found.await) {
                (Ok(rules), Ok(found)) => {
                    for rule in found {
                        if !rules.contains(&rule) {
                            rules.push(rule);
                        }
                    }
                }
                (Ok(_), Err(error)) => rules = Err(error.to_string()),
                (Err(_), _) => {}
            }
        }
        Ok::<_, CommitError>(LayerRules { layer, rules })
    });
    let mut layers = try_join_all(read).await?;
    layers.retain(|found| !matches!(&found.rules, Ok(rules) if rules.is_empty()));
    Ok(layers)
}

impl TransactionBatch {
    /// Say that what an earlier release called `from`, a concept or an
    /// attribute, is `to` now: a fact whose value is `from` when this
    /// migration ends, a view a person wrote over it, say, names `to` instead.
    /// A chain that is no migration takes no notice of it.
    pub fn rename(mut self, from: Entity, to: Entity) -> Self {
        if let Some(migrating) = &mut self.migrating {
            migrating.renamed.push((from, to));
        }
        self
    }

    /// Say that this application writes what it finds under `from` as `to` by
    /// itself, a reference to it or what is said of it. This writes nothing. It
    /// tells the migration which facts are carried ones, so that an edit
    /// another device had not sent stands over them, as it does over what
    /// [`rename`](Self::rename) carries.
    ///
    /// For that an application
    ///
    /// - says it in every migration, on every device, also where it finds
    ///   nothing under `from`: what another device carried is there under `to`
    ///   alone;
    /// - takes the earlier fact back and writes the new one in one commit.
    ///
    /// One name may be carried to several. A chain that is no migration takes no
    /// notice of it.
    pub fn carries(mut self, from: Entity, to: Entity) -> Self {
        if let Some(migrating) = &mut self.migrating
            && from != to
        {
            migrating.carries.insert((from, to));
        }
        self
    }

    /// Say that this application withdraws the rule that an earlier release
    /// stored at `rule`, and installs `by` for it. This writes nothing. It tells
    /// the migration that `by` goes where a person had removed `rule` and the
    /// device that replaced it did not know of that, as a rule does which the
    /// migration converts by itself.
    ///
    /// For that an application
    ///
    /// - says it in every migration, on every device, also where it finds
    ///   nothing at `rule`: what another device installed is there at `by`
    ///   alone;
    /// - says the pairs that its other releases say too, where those put
    ///   another rule in the place of the same one;
    /// - withdraws the one and installs the other in one commit.
    ///
    /// One rule may be replaced by several, and several by one. A chain that is
    /// no migration takes no notice of it.
    pub fn replaces(mut self, rule: Entity, by: Entity) -> Self {
        if let Some(migrating) = &mut self.migrating
            && rule != by
        {
            migrating.replaces.insert((rule, by));
        }
        self
    }

    /// End a migration: see [`Migration`].
    pub fn migrate(self) -> EndMigration {
        EndMigration { batch: self }
    }
}

/// Command created by [`TransactionBatch::migrate`].
pub struct EndMigration {
    batch: TransactionBatch,
}

impl EndMigration {
    /// Push the migration to every branch `branch` pushes to, and have
    /// `branch`, the one it was begun on, go forward to it only once it is
    /// taken: see [`PushMigration::perform`].
    pub fn push(self, branch: &Branch) -> PushMigration<'_> {
        PushMigration {
            batch: self.batch,
            branch,
        }
    }

    /// Convert the rules that are left, run the rules once over what had
    /// arrived before the migration, and publish the chain.
    ///
    /// One begun with [`BeginMigration::to_push`] on a branch that has a remote
    /// is refused with [`CommitError::MigratesWithRemote`]: end it with
    /// [`push`](Self::push).
    pub async fn perform<Env: MigrateEnv>(self, env: &Env) -> Result<Migrated, CommitError> {
        let step: Untyped<'_, _> = Box::pin(self.end(env));
        step.await
    }

    async fn end<Env: MigrateEnv>(self, env: &Env) -> Result<Migrated, CommitError> {
        let shared = self.batch.migrating.as_ref();
        if let Some(branch) = shared.and_then(|held| held.shared.clone()) {
            return Err(CommitError::MigratesWithRemote { branch });
        }
        let (migrated, _) = Box::pin(Ended::of(self.batch, env))
            .await?
            .publish(None, env)
            .await?;
        Ok(migrated)
    }
}

/// A migration with everything in it, not published yet.
struct Ended {
    batch: TransactionBatch,
    migrated: Migrated,
    report: Report,
}

impl Ended {
    /// Convert the rules that are left in `batch`, and run the rules.
    async fn of<Env: MigrateEnv>(batch: TransactionBatch, env: &Env) -> Result<Self, CommitError> {
        if batch.migrating.is_none() {
            return Err(CommitError::NeedsMigration(
                "this chain is no migration: begin one with `Branch::migration`".to_string(),
            ));
        }
        // What the application's own commits installed, before the conversion
        // writes the rules that are left.
        let wrote = batch.migrating.iter().flat_map(|held| held.touched.iter());
        let own = wrote.filter(|(the, _)| *the == source_attr());
        let own: BTreeSet<Entity> = own.map(|(_, of)| of.clone()).collect();
        let (batch, rules, concepts) = Box::pin(convert(batch, env)).await?;
        let said = batch.migrating.iter().flat_map(|held| held.renamed.iter());
        // A rule whose entity held several names none of them by itself: what
        // names that entity is left as it is.
        let moved = rules.reinstalled.iter().filter(|(from, _)| {
            let same = rules.reinstalled.iter().filter(|(of, _)| of == from);
            same.count() == 1
        });
        let names = moved.chain(concepts.stored.iter()).chain(said);
        let mut renamed: BTreeMap<Entity, Entity> = names.cloned().collect();
        // What the rules that another device had moved were called.
        let mut elsewhere = BTreeSet::new();
        for (from, to) in &concepts.rules {
            if !renamed.contains_key(from) {
                renamed.insert(from.clone(), to.clone());
                elsewhere.insert(from.clone());
            }
        }
        let batch = Box::pin(carry_names(
            batch,
            (&renamed, &elsewhere),
            &concepts.moved,
            env,
        ))
        .await?;
        let (mut batch, needed, rows, replaced) = Box::pin(arrived(batch, &renamed, env)).await?;
        if let Some(migrating) = &mut batch.migrating {
            migrating.runs = Some((rows, replaced));
        }
        // A migration of a store that held nothing to convert still leaves a
        // head of this release for the mark to stand at. Where another device
        // left one already, the mark goes there: one that may only read could
        // not push another.
        let behind = batch.migrating.as_ref().is_some_and(|held| held.behind);
        let empty = needed && behind && batch.is_unchanged();
        let report = Report::default();
        let mut last = batch.transaction().restating().reporting(&report).commit();
        if empty {
            last = last.allow_empty();
        }
        let mut batch = Box::pin(last.perform(env)).await?;
        let aside = batch.migrating.take().unwrap_or_default().aside;
        let aside = aside.into_iter().map(|(rule, reason)| RuleSetAside {
            installed: own.contains(&rule),
            rule,
            reason,
        });
        let mut set_aside: Vec<RuleSetAside> = aside.collect();
        // Stable: by rule and reason within each kind.
        set_aside.sort_by_key(|aside| !aside.installed);
        Ok(Self {
            batch,
            migrated: Migrated {
                rules,
                set_aside,
                ..Migrated::default()
            },
            report,
        })
    }

    /// Move the branch's head to it, where `first` answers yes (see
    /// `BatchPublish::perform_if`). The answer says whether the head is there.
    async fn publish<Env: MigrateEnv>(
        self,
        first: Option<Untyped<'_, bool>>,
        env: &Env,
    ) -> Result<(Migrated, bool), CommitError> {
        let Self {
            batch,
            mut migrated,
            report,
        } = self;
        let unchanged = batch.is_unchanged();
        let (revision, there) = Box::pin(batch.publish().perform_if(first, env)).await?;
        migrated.revision = (!unchanged).then_some(revision);
        migrated.rules.revision = migrated.revision.clone();
        migrated.rules.unsettled = report
            .entries()
            .into_iter()
            .filter_map(|entry| match entry {
                Entry::Unsettled { rule } => Some(rule),
                _ => None,
            })
            .collect();
        Ok((migrated, there))
    }
}

/// Command created by [`EndMigration::push`].
pub struct PushMigration<'a> {
    batch: TransactionBatch,
    branch: &'a Branch,
}

impl PushMigration<'_> {
    /// End the migration as [`EndMigration::perform`] does, push it, and move
    /// the branch to it once an upstream took it. Nothing is left to push then.
    ///
    /// Where every upstream refused it the branch is as it was, and the
    /// migration is given up. [`PushError::NonFastForward`] says that another
    /// device pushed since the pull before it: pull, ask
    /// [`Branch::needs_migration`] again, and begin another if it says so. So
    /// it is with every other error: one may have been met after an upstream
    /// took the migration, and the pull then brings it.
    ///
    /// The migration is one begun with [`BeginMigration::to_push`] on `branch`:
    /// any other is refused with [`CommitError::NeedsMigration`], nothing sent.
    pub async fn perform<Env: SyncEnv>(self, env: &Env) -> Result<Migrated, SyncError> {
        let step: Untyped<'_, _> = Box::pin(self.end(env));
        step.await
    }

    async fn end<Env: SyncEnv>(self, env: &Env) -> Result<Migrated, SyncError> {
        let Self { batch, branch } = self;
        if !batch.migrating.as_ref().is_some_and(|held| held.ahead) || !batch.is_of(branch) {
            return Err(CommitError::NeedsMigration(
                "this chain is no migration to push: begin one on the branch with \
                 `Branch::migration` and `to_push`"
                    .to_string(),
            )
            .into());
        }
        let ended = Box::pin(Ended::of(batch, env)).await?;
        if ended.batch.is_unchanged() {
            let (migrated, _) = ended.publish(None, env).await?;
            Box::pin(branch.push().perform(env)).await?;
            return Ok(migrated);
        }
        let push = branch.push().ahead(ended.batch.revision());
        let mut answer = None;
        let first: Untyped<'_, bool> = Box::pin(async {
            let sent = Box::pin(push.send(env)).await;
            let landed = sent.as_ref().is_ok_and(Pushed::landed);
            answer = Some(sent);
            landed
        });
        let (migrated, _) = ended.publish(Some(first), env).await?;
        // Noted once the branch is there: a sync base is what a head holds.
        if let Some(sent) = answer {
            sent?.record(branch, env).await?;
        }
        Ok(migrated)
    }
}

/// Write each fact that names a concept or a rule by what an earlier release
/// called it under the name it has now, by `renamed`: those the application
/// says ([`rename`]), the concepts a rule concludes, and the rules converted. A
/// rule converted by an earlier run is among them: a device on that release may
/// have named its concept since.
///
/// A fact is carried where a read still gives it. One that a later edit of its
/// cell stands over is left as it is: written anew it would stand over the
/// edit, which may have come from another device. Where another device carried
/// one over an edit, that is put right ([`settle`]).
///
/// Those in `elsewhere` are what rules another device had moved were called. Of the
/// facts that hold one, only those an earlier release wrote are carried
/// ([`wrote_before`]).
///
/// Another device may have carried what a rule named that is stored no longer:
/// `moved` says how, to know such a fact by. By those names nothing is written.
///
/// [`rename`]: TransactionBatch::rename
async fn carry_names<Env: MigrateEnv>(
    batch: TransactionBatch,
    (renamed, elsewhere): (&BTreeMap<Entity, Entity>, &BTreeSet<Entity>),
    moved: &[(Entity, Entity)],
    env: &Env,
) -> Result<TransactionBatch, CommitError> {
    let view = batch.staged_view().clone();
    let (mark, arrived, records) = match &batch.migrating {
        Some(held) => (held.mark.as_ref(), &held.arrived[..], &held.records[..]),
        None => (None, &[][..], &[][..]),
    };
    let own = batch.migrating.as_ref().and_then(|held| held.merged);
    let unsent = batch.migrating.as_ref();
    let unsent = unsent.and_then(|held| held.unsent.as_deref());
    let mut known = Names::default();
    let moved = moved.iter().map(|(from, to)| (from, to));
    for (from, to) in renamed.iter().chain(moved) {
        known.refer(from.clone(), to.clone());
    }
    let carries = batch.migrating.iter().flat_map(|held| held.carries.iter());
    for (from, to) in carries.cloned() {
        known.carry(from, to);
    }
    let before = wrote_before(mark, arrived);
    let came = carried_in(records, &known, &BTreeSet::new());
    // How new each claim is that another device's migration wrote. Whatever asks
    // how new a value is asks this.
    let mut ages = Ages::default();
    for came in &came.dated {
        ages.stands(came);
    }
    let settled = Box::pin(settle(
        &view,
        (mark, own, unsent),
        (arrived, records, (&came, &ages)),
        &known,
        env,
    ));
    let named = renamed.iter().map(async |(from, to)| {
        let facts: Vec<Fact> = view
            .claims()
            .select(Selector::new().is(Value::Entity(from.clone())))
            .to_owned()
            .perform(env)
            .await?
            .try_collect()
            .await?;
        // What Dialog keeps under `dialog.` names a rule's concepts for
        // itself, and the conversion wrote it. What an application writes
        // there, a page's parameter say, is carried as anything else is.
        let facts = facts.into_iter();
        let facts = facts.filter(|fact| !is_reserved(fact.the.as_str()));
        let facts = facts.filter(|fact| !elsewhere.contains(from) || before(fact));
        Ok::<_, CommitError>(facts.map(|fact| (fact, to)).collect::<Vec<_>>())
    });
    // What a rule concludes from these is read ahead, while the cells are.
    let (tell, hear) = oneshot::channel();
    let touches = batch.migrating.iter().flat_map(|held| held.touched.iter());
    let touches: BTreeSet<Relation> = touches.map(|(the, _)| the.clone()).collect();
    let moves = Moves {
        came: &came.dated,
        unsent,
        records,
    };
    let beside = async {
        // The other side fails where nothing is told.
        let named = async { hear.await.unwrap_or_default() };
        moves.ahead(&view, named, env).await
    };
    let cells = async {
        let named: Vec<_> = try_join_all(named).await?.into_iter().flatten().collect();
        let relations = named.iter().map(|(fact, _)| fact.the.clone());
        let relations: BTreeSet<Relation> = relations.chain(touches).collect();
        let _ = tell.send(relations);
        // Which cells hold them is known only now, so these reads wait for
        // those.
        let cells = named.into_iter().map(async |(fact, to)| {
            let cell = (fact.the.clone(), fact.of.clone());
            let held = held(&view, &cell, env).await?;
            Ok::<_, CommitError>((fact, to, held))
        });
        try_join_all(cells).await
    };
    let (cells, settled, beside) = try_join3(cells, settled, Box::pin(beside)).await?;
    let standing = cells.into_iter().map(async |(fact, to, held)| {
        // What goes stands over nothing.
        let goes = |is: &Value| {
            let mut withdrawn = settled.withdrawn.iter();
            withdrawn.any(|gone| (&gone.the, &gone.of, &gone.is) == (&fact.the, &fact.of, is))
        };
        let held: Held = held.into_iter().filter(|(is, _)| !goes(is)).collect();
        // One that is to be read is read by the name it has now.
        let again = settled.again.iter().find(|(again, _)| *again == fact);
        let own = held.iter().find(|(is, _)| *is == fact.is);
        let own = own.and_then(|(_, versions)| ages.of(&fact, &ages_of(versions)));
        let since = again.map_or(own, |(_, since)| *since);
        let stands = again.is_some() || stands(&view, &fact, held, env).await?;
        Ok::<_, CommitError>(stands.then_some((fact, to, since)))
    });
    let touched = batch.migrating.iter().flat_map(|held| held.touched.iter());
    let dated = touched.map(|cell| dated(&view, cell, &known, env));
    let (standing, dated) = try_join(try_join_all(standing), try_join_all(dated)).await?;
    drop(before);
    // What an application carried, or this does, by the age it stands for.
    for (fact, age) in dated.into_iter().flatten() {
        ages.date(&fact, age);
    }
    let mut writes = Changes::new();
    let mut done = BTreeSet::new();
    let mut again = Vec::new();
    for fact in settled.withdrawn {
        done.insert(told(&fact));
        Said(fact).retract(&mut writes);
    }
    for (fact, since) in settled.again {
        let mut carried = standing.iter().flatten();
        if !carried.any(|(named, ..)| *named == fact) {
            if let Some(since) = since {
                ages.date(&fact, since);
            }
            again.push(fact);
        }
    }
    for (fact, to, since) in standing.into_iter().flatten() {
        let named = Fact {
            the: fact.the.clone(),
            of: fact.of.clone(),
            is: Value::Entity(to.clone()),
        };
        if let Some(since) = since {
            ages.date(&named, since);
        }
        done.extend([told(&fact), told(&named)]);
        Said(fact).retract(&mut writes);
        Said(named).assert(&mut writes);
    }
    let again = overrule(&view, &writes, again, ages, beside, done, env);
    let again = Box::pin(again).await?;
    let any = !again.is_empty();
    for fact in again {
        write_again(fact, &mut writes);
    }
    if any {
        let the = WRITTEN_AGAIN.parse()?;
        let of = "dialog:migration".parse()?;
        writes.record(the, of, Value::Boolean(true), Cardinality::Many);
    }
    let transaction = batch.transaction().assert(writes);
    Box::pin(transaction.commit().perform(env)).await
}

/// The facts in `cell` that an application carried there, by `names`, each with
/// the age of the claim it was carried from.
async fn dated<Env: MigrateEnv>(
    view: &Snapshot,
    cell: &(Relation, Entity),
    names: &Names,
    env: &Env,
) -> Result<Vec<(Fact, Age)>, CommitError> {
    if is_reserved(cell.0.as_str()) {
        return Ok(Vec::new());
    }
    let sources = names.sources(cell);
    let mut dated = Vec::new();
    for (is, versions) in held(view, cell, env).await? {
        let earlier = |source: &(Relation, Entity), was: &Value| {
            names.says(was, &is) || (source != cell && *was == is)
        };
        let from = carried_from(view, &sources, earlier, &versions, env).await?;
        if let Some(age) = from.and_then(|from| standing(&from)) {
            let (the, of) = cell.clone();
            dated.push((Fact { the, of, is }, age));
        }
    }
    Ok(dated)
}

/// Whether a read of its cell, which holds `held`, gives `fact`: no later
/// revision wrote another value there, or the attribute is declared to hold
/// many. Where it is not declared, a later value is taken for an edit.
async fn stands<Env: MigrateEnv>(
    view: &Snapshot,
    fact: &Fact,
    held: Held,
    env: &Env,
) -> Result<bool, CommitError> {
    let of = |(_, versions): &(Value, Vec<Version>)| standing(versions);
    let own = held.iter().find(|(is, _)| *is == fact.is).and_then(of);
    if own == held.iter().filter_map(of).max() {
        return Ok(true);
    }
    holds_many(view, &fact.the, env).await
}

/// Whether `the` is declared to hold many values.
async fn holds_many<Env: RegistryEnv>(
    view: &Snapshot,
    the: &Relation,
    env: &Env,
) -> Result<bool, CommitError> {
    let declared = Selector::new()
        .the(identifier_attr())
        .is(Value::String(the.to_string()));
    let declared = view.claims().select(declared).to_owned().perform(env);
    let declared: Vec<Fact> = declared.await?.try_collect().await?;
    for Fact { of, .. } in declared {
        let facts = view.claims().select(Selector::new().of(of.clone()));
        let facts: Vec<Fact> = facts.to_owned().perform(env).await?.try_collect().await?;
        let facts = facts.iter().map(|fact| (&fact.the, &fact.is));
        if let Ok(read) = Declaration::read(&of, facts)
            && read.attribute.cardinality() == Cardinality::Many
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A fact a person wrote, written beside what else its cell holds.
struct Said(Fact);

impl Statement for Said {
    fn assert(self, update: &mut impl Update) {
        update.associate(self.0.the, self.0.of, self.0.is, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        update.dissociate(self.0.the, self.0.of, self.0.is);
    }
}

/// Write a stored `fact` again. It is taken back first, so the record of it
/// names the claims it stands for. The commit says beside it that a migration
/// did ([`WRITTEN_AGAIN`]): a person may write the same.
fn write_again(fact: Fact, writes: &mut Changes) {
    Said(fact.clone()).retract(writes);
    Said(fact).assert(writes);
}

/// What the rules run over at the end of a migration, and whether the
/// replica needed one: what had arrived, as the migration leaves it.
///
/// A rule counts as one that was there at the mark, so no rule's own facts are
/// among them, but for an effect that never ran here ([`unrun`]). It came with
/// the last sync, say, before the device had this release. That is new here, as
/// any that arrives, and runs over all that holds. Where the replica needed no
/// migration, every rule that arrived is new as ever.
async fn arrived<Env: MigrateEnv>(
    mut batch: TransactionBatch,
    renamed: &BTreeMap<Entity, Entity>,
    env: &Env,
) -> Result<(TransactionBatch, bool, Vec<Instruction>, Replacing), CommitError> {
    let Some(migrating) = &mut batch.migrating else {
        return Ok((batch, false, Vec::new(), Replacing::new()));
    };
    let needed = migrating.needed;
    let touched = take(&mut migrating.touched);
    let unrun = take(&mut migrating.unrun);
    let mut rows = take(&mut migrating.arrived);
    rows.retain(|row| !needed || !is_rule_attribute(&row.fact().the));
    // A cell the migration wrote is read again: what a person's view named
    // there has another name now, and what the application withdrew is gone.
    // What else the cell holds was there before, and fires nothing.
    let mut again: BTreeMap<(Relation, Entity), (Cardinality, Vec<Value>)> = BTreeMap::new();
    rows.retain(|row| {
        let (Instruction::Assert(fact, _) | Instruction::AssertThrough(fact, _)) = row else {
            return true;
        };
        let cell = (fact.the.clone(), fact.of.clone());
        let wrote = touched.contains(&cell);
        if wrote {
            let held = match row {
                Instruction::Assert(_, held) => *held,
                _ => Cardinality::One,
            };
            let (_, came) = again.entry(cell).or_insert((held, Vec::new()));
            if let Value::Entity(from) = &fact.is
                && let Some(to) = renamed.get(from)
            {
                came.push(Value::Entity(to.clone()));
            }
            came.push(fact.is.clone());
        }
        !wrote
    });
    let view = batch.staged_view();
    let held = again
        .into_iter()
        .map(async |((the, of), (cardinality, came))| {
            let mut facts: Vec<Fact> = view
                .claims()
                .select(Selector::new().the(the).of(of))
                .to_owned()
                .perform(env)
                .await?
                .try_collect()
                .await?;
            facts.retain(|fact| came.contains(&fact.is));
            Ok::<_, CommitError>((facts, cardinality))
        });
    for (facts, cardinality) in try_join_all(held).await? {
        let facts = facts.into_iter();
        rows.extend(facts.map(|fact| Instruction::Assert(fact, cardinality)));
    }
    let on = on_attr();
    let installs = unrun.keys().map(|rule| {
        let on = Selector::new().the(on.clone()).of(rule.clone());
        let read = view.claims().select(on).to_owned();
        async { read.perform(env).await?.try_collect::<Vec<Fact>>().await }
    });
    for facts in try_join_all(installs).await? {
        let facts = facts.into_iter();
        rows.extend(facts.map(|fact| Instruction::Assert(fact, Cardinality::Many)));
    }
    Ok((batch, needed, rows, unrun))
}

/// `tree`, laid out in the band this release writes: the tree itself when
/// its manifest names the band, else its rewrite under the band, persisted
/// into the branch's archive and memoized by root in the caches the
/// environment holds for the repository.
///
/// A pull that merges aligns its sync base, the upstream head and the
/// local head before it diffs or grafts them, so a tree a release before
/// the band wrote (an old client's head, or the sync base left by one)
/// meets the others in one encoding: the diff of two trees in different
/// encodings finds every number changed. The rewrite is deterministic,
/// so the rewrite of a base and of the head a replica minted over the
/// same rewrite share their unchanged subtrees, and the graft adopts them
/// by hash as it would any other. A pull that adopts a head by root reads
/// nothing and adopts it as it is; the next read or write that opens the
/// branch migrates it.
pub(crate) async fn aligned<Env>(
    branch: &Branch,
    tree: Index,
    store: &dyn TreeEnv,
    env: &Env,
) -> Result<Index, DialogCorpusError>
where
    Env: Provider<Get>
        + Provider<Put>
        + Provider<Import>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<BlobImport>
        + Provider<BlobRead>
        + Provider<Resolve>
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
    aligned_in(&branch.rewrites(), tree, store, env).await
}

/// [`aligned`], memoized in `rewrites`: for a tree that is not a
/// branch's head, the tree of a durable layer, say.
pub(crate) async fn aligned_in<Env>(
    rewrites: &dialog_search_tree::Cache<NodeHash, NodeHash>,
    tree: Index,
    store: &dyn TreeEnv,
    env: &Env,
) -> Result<Index, DialogCorpusError>
where
    Env: Provider<Get>
        + Provider<Put>
        + Provider<Import>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<BlobImport>
        + Provider<BlobRead>
        + Provider<Resolve>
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
    let manifest = tree.manifest(&store).await?;
    if manifest.value_encoding == NUMBER_BAND {
        return Ok(tree);
    }
    let root = tree.root().clone();
    if let Some(rewritten) = rewrites.get_cached(&root) {
        return Ok(tree.with_root(rewritten));
    }
    let target = Manifest {
        value_encoding: NUMBER_BAND,
        ..manifest
    };
    let mut delta = ArchiveDelta::zero();
    let rewritten = rekey_tree(&tree, &store, &mut delta, target).await?;
    persist(tree.subject(), &mut delta, env).await?;
    rewrites.insert(root, rewritten.root().clone());
    Ok(rewritten)
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use anyhow::Result;
    use dialog_corpus::{Entity, NUMBER_BAND, Relation as CorpusRelation, Selector, Value};
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::attribute::Relation;
    use dialog_query::{AttributeStatement, Cardinality};
    use dialog_storage::provider::storage::VolatileSpace;
    use futures_util::TryStreamExt as _;

    use crate::helpers::test_repo;
    use crate::{Branch, CommitError};

    type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

    fn size() -> CorpusRelation {
        "item/size".parse().expect("a relation")
    }

    fn statement(of: &Entity, is: Value, cardinality: Cardinality) -> AttributeStatement {
        AttributeStatement {
            the: Relation::from(size()),
            of: of.clone(),
            is,
            cardinality: Some(cardinality),
        }
    }

    async fn commit(
        branch: &Branch,
        operator: &Operator,
        facts: Vec<AttributeStatement>,
    ) -> Result<()> {
        let mut transaction = branch.transaction();
        for fact in facts {
            transaction = transaction.assert(fact);
        }
        transaction.commit().publish().perform(operator).await?;
        branch.refresh(operator).await?;
        Ok(())
    }

    /// Every `item/size` the branch holds, sorted by its number.
    async fn sizes(branch: &Branch, operator: &Operator) -> Result<Vec<(Entity, Value)>> {
        let rows = branch
            .claims()
            .select(Selector::new().the(size()))
            .perform(operator)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let mut sizes: Vec<(Entity, Value)> = rows
            .into_iter()
            .map(|view| view.to_owned().map(|fact| (fact.of, fact.is)))
            .collect::<Result<_, _>>()?;
        sizes.sort_by_key(|(entity, _)| entity.to_string());
        Ok(sizes)
    }

    /// A branch as the release before the band left it: its head's tree
    /// keys each number type in its own band. Facts of every number type,
    /// a succession and a retraction give it history to carry across.
    async fn legacy_branch(operator: &Operator, branch: &Branch) -> Result<Vec<(Entity, Value)>> {
        let items: Vec<Entity> = (0..4).map(|_| Entity::new()).collect::<Result<_, _>>()?;
        commit(
            branch,
            operator,
            vec![
                statement(&items[0], Value::UnsignedInt(3), Cardinality::Many),
                statement(&items[1], Value::SignedInt(-2), Cardinality::Many),
                statement(&items[2], Value::Float(2.5), Cardinality::Many),
                statement(&items[3], Value::UnsignedInt(10), Cardinality::One),
            ],
        )
        .await?;
        // A succession and a retraction, so the history and
        // coverage regions hold records the rewrite must carry.
        commit(
            branch,
            operator,
            vec![statement(
                &items[3],
                Value::UnsignedInt(40),
                Cardinality::One,
            )],
        )
        .await?;
        branch
            .transaction()
            .retract(statement(&items[2], Value::Float(2.5), Cardinality::Many))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;
        let before = sizes(branch, operator).await?;

        let rewritten = branch.rekey_storage(0).perform(operator).await?;
        assert!(
            rewritten.is_some(),
            "the head is rewritten under the per-type bands"
        );
        branch.refresh(operator).await?;
        assert_eq!(branch.storage_encoding(operator).await?, Some(0));
        assert_eq!(
            sizes(branch, operator).await?,
            before,
            "the rewrite keeps every fact"
        );
        Ok(before)
    }

    /// A branch the release before the band wrote is refused a write
    /// until it is migrated, with nothing written by the refusal; the
    /// migration rewrites its head under the band, keeps every fact, and
    /// a second run finds nothing to do.
    #[dialog_common::test]
    async fn a_branch_an_earlier_release_wrote_is_migrated_once() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        assert_eq!(branch.storage_encoding(&operator).await?, None);
        let before = legacy_branch(&operator, &branch).await?;
        assert!(branch.needs_migration(&operator).await?);
        let head = branch.revision();

        let refused = commit(
            &branch,
            &operator,
            vec![statement(
                &Entity::new()?,
                Value::UnsignedInt(7),
                Cardinality::Many,
            )],
        )
        .await
        .expect_err("a write into a tree the earlier release laid out is refused");
        assert!(
            matches!(
                refused.downcast_ref::<CommitError>(),
                Some(CommitError::NeedsMigration(_))
            ),
            "{refused:?}"
        );
        branch.refresh(&operator).await?;
        assert_eq!(branch.revision(), head, "a refused write moves nothing");
        assert_eq!(sizes(&branch, &operator).await?, before);

        let migrated = branch.migrate().perform(&operator).await?;
        branch.refresh(&operator).await?;
        assert!(migrated.revision.is_some(), "the storage is rewritten");
        assert!(!branch.needs_migration(&operator).await?);
        assert_eq!(branch.storage_encoding(&operator).await?, Some(NUMBER_BAND));
        assert_eq!(
            sizes(&branch, &operator).await?,
            before,
            "every fact survives"
        );
        assert_eq!(
            branch.revision().map(|revision| revision.version()),
            migrated.revision.map(|revision| revision.version()),
            "the migration is the head"
        );

        let again = branch.migrate().perform(&operator).await?;
        assert!(again.is_empty(), "a second run finds nothing: {again:?}");

        commit(
            &branch,
            &operator,
            vec![statement(
                &Entity::new()?,
                Value::UnsignedInt(7),
                Cardinality::Many,
            )],
        )
        .await?;
        assert_eq!(sizes(&branch, &operator).await?.len(), before.len() + 1);
        Ok(())
    }

    /// A replica on this release pulls an upstream a replica on the
    /// release before the band wrote: first with nothing of its own, which
    /// adopts the head as it is (no block is read) and leaves the
    /// migration to the next read that opens the branch; then with novelty
    /// of its own while the upstream moved again the earlier way, which
    /// merges through the rewrite, so the earlier replica's later writes
    /// are not lost and the merged head is laid out in the band.
    #[dialog_common::test]
    async fn it_pulls_an_upstream_an_earlier_release_wrote() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // `main` is the earlier replica: its head is laid out the earlier
        // way, with facts of every number type and history.
        let main = repo.branch("main").open().perform(&operator).await?;
        let first = legacy_branch(&operator, &main).await?;

        // `feature` tracks it and has nothing of its own: a first contact.
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        feature.refresh(&operator).await?;
        assert_eq!(
            feature.storage_encoding(&operator).await?,
            Some(0),
            "a fast-forward adopts the head as it is, reading nothing"
        );
        assert!(feature.needs_migration(&operator).await?);
        assert_eq!(sizes(&feature, &operator).await?, first);
        feature.migrate().perform(&operator).await?;
        feature.refresh(&operator).await?;
        assert_eq!(
            feature.storage_encoding(&operator).await?,
            Some(NUMBER_BAND)
        );

        // The earlier replica writes more, still the earlier way: its
        // head moves through the band and back, as an old client's
        // commit leaves it.
        main.migrate_storage().perform(&operator).await?;
        main.refresh(&operator).await?;
        let late = Entity::new()?;
        commit(
            &main,
            &operator,
            vec![statement(&late, Value::UnsignedInt(99), Cardinality::Many)],
        )
        .await?;
        main.rekey_storage(0).perform(&operator).await?;
        main.refresh(&operator).await?;
        assert_eq!(main.storage_encoding(&operator).await?, Some(0));

        // This replica writes too, so the pull merges both sides.
        let own = Entity::new()?;
        commit(
            &feature,
            &operator,
            vec![statement(&own, Value::Float(0.5), Cardinality::Many)],
        )
        .await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        feature.refresh(&operator).await?;
        assert_eq!(
            feature.storage_encoding(&operator).await?,
            Some(NUMBER_BAND)
        );
        let merged = sizes(&feature, &operator).await?;
        assert_eq!(merged.len(), first.len() + 2, "{merged:?}");
        assert!(
            merged
                .iter()
                .any(|(of, is)| of == &late && is.same_number(&Value::UnsignedInt(99))),
            "the earlier replica's later write arrived: {merged:?}"
        );
        assert!(
            merged
                .iter()
                .any(|(of, is)| of == &own && is.same_number(&Value::Float(0.5))),
            "this replica's own write stands: {merged:?}"
        );
        for (of, is) in &first {
            assert!(
                merged.iter().any(|(o, i)| o == of && i.same_number(is)),
                "{of} {is:?} survives the merge"
            );
        }
        Ok(())
    }
}
