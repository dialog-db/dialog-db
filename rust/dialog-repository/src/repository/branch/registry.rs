//! The branch registry: where a branch's existence is recorded.
//!
//! A branch exists as a set of memory cells. The fact that it exists is
//! what makes it findable, and that fact lives in a branch of its own,
//! named [`REGISTRY`](crate::REGISTRY).
//!
//! # Why this lives here
//!
//! A branch records itself with `dialog.branch/*` facts, and the
//! `dialog.` namespace is reserved for machinery-written facts --
//! revision records, delegation records -- so that application writes
//! cannot forge them. Recording a branch is the same kind of write, so
//! it goes through the same [`machinery`](super::Commit::machinery)
//! scope, beside the delegation records that already use it.

use base58::FromBase58 as _;
use dialog_capability::{Capability, Fork, Provider, Subject};
use dialog_common::{Blake3Hash as NodeHash, ConditionalSync, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{
    Changes, DialogCorpusError, Entity, Index, Instruction, Statement, Value, history_claim_range,
    history_key_version, history_region_range,
};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, Operator, OperatorExt as _};
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::{Import as BlobImport, Read as BlobRead};
use dialog_effects::memory::{Publish, Resolve};
use dialog_query::{Output as _, Query, Term};
use dialog_search_tree::nodes;
use futures_util::{TryStreamExt as _, stream};
use std::sync::Arc;
use thiserror::Error;

use crate::schema::{ActiveBranch, Branch as BranchConcept, BranchPull, BranchPush, Replica};
use crate::{
    Branch, CommitError, PublishError, REGISTRY, RemoteSite, RepositoryMemoryExt as _, ResolveError,
};

/// The environment a registry write runs against.
pub trait RegistryEnv:
    Provider<Get>
    + Provider<BlobRead>
    + Provider<BlobImport>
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
    + 'static
{
}

impl<T> RegistryEnv for T where
    T: Provider<Get>
        + Provider<BlobRead>
        + Provider<BlobImport>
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
        + 'static
{
}

/// The registry branch of a repository, addressed before it is opened.
///
/// Built by [`RepositoryMemoryExt::registry`](crate::RepositoryMemoryExt::registry).
#[derive(Debug, Clone)]
pub struct RegistryReference {
    subject: Subject,
}

impl RegistryReference {
    /// Address the registry branch of `subject`.
    pub fn new(subject: Subject) -> Self {
        Self { subject }
    }

    /// Open the registry branch, reusing the one the environment holds.
    pub fn open(self) -> OpenRegistry {
        OpenRegistry {
            subject: self.subject,
        }
    }
}

/// Command to open a repository's registry branch.
///
/// The environment holds the opened branch, so every command that reads
/// or writes the registry through the same environment shares one warm
/// handle and its caches. A held handle has its head re-read before it
/// is returned, so writes through other handles are seen.
#[derive(Debug, Clone)]
pub struct OpenRegistry {
    subject: Subject,
}

impl OpenRegistry {
    /// Execute against `env`.
    pub async fn perform<Env: RegistryEnv>(self, env: &Env) -> Result<Branch, ResolveError> {
        let key = held(&self.subject);
        let held = env
            .held(&key)
            .and_then(|held| held.downcast_ref::<Branch>().cloned());
        if let Some(registry) = held {
            registry.refresh(env).await?;
            return Ok(registry);
        }
        let registry = self.subject.branch(REGISTRY).open().perform(env).await?;
        env.hold(key, Arc::new(registry.clone()));
        Ok(registry)
    }
}

/// The key the registry branch of `subject` is held under.
fn held(subject: &Subject) -> String {
    format!("dialog.registry:{}", subject.did())
}

/// Record `name` as a branch of the replica `operator` views.
///
/// Idempotent: the fact is derived from `(replica, name)`, so recording
/// the same branch twice converges on one record rather than
/// conflicting.
///
/// A machinery-scope write with no capability check of its own: it
/// commits under [`machinery`](super::Commit::machinery), which is what
/// lets it write the reserved `dialog.` namespace, and it takes the
/// caller's word that `name` is a branch name and that the caller may
/// record it. The check belongs to the `branch` capability providers
/// that call this; anything else calling it bypasses them.
pub async fn record<Env: RegistryEnv>(
    registry: &Branch,
    operator: &Capability<Operator>,
    name: &str,
    env: &Env,
) -> Result<(), CommitError> {
    write(registry, operator, name, env, Written::Asserted).await
}

/// Forget `name`, so it stops being listed, along with every branch it
/// pulls from and pushes to: a branch created again under the name is a
/// new branch, and starts with none. Every other branch's relation to
/// it goes too, since it would name a branch that is gone for good.
///
/// The caller retracts the branch's cells first: this half is what a
/// listing reads, so retracting it last means a failure part-way leaves
/// cells nothing points at rather than a branch that lists but cannot
/// be opened.
///
/// A machinery-scope write with no capability check of its own, as
/// [`record`] is: whether the caller may forget `name` is decided by
/// the `branch` capability providers that call this.
pub async fn forget<Env: RegistryEnv>(
    registry: &Branch,
    operator: &Capability<Operator>,
    name: &str,
    env: &Env,
) -> Result<(), CommitError> {
    write(registry, operator, name, env, Written::Retracted).await
}

/// Whether an earlier branch of this `name`, which is without a head now, may
/// have been deleted: the history of the registry holds more records of its
/// name than the one that lists it.
///
/// A release before 0.6 deletes a branch and leaves nothing else that says so.
/// Every key of the registry's history is looked at, and no value. The registry
/// is kept on this device alone, so nothing is fetched.
pub async fn once_deleted<Env: RegistryEnv>(
    registry: &Branch,
    operator: &Capability<Operator>,
    name: &str,
    env: &Env,
) -> Result<bool, dialog_query::EvaluationError> {
    let replica = Replica::new(operator.profile().clone(), registry.of().clone());
    let this = BranchConcept::new(&replica, name).this;
    let the = "dialog.branch/name".parse()?;
    let Some(head) = registry.revision() else {
        return Ok(false);
    };
    let tree = Index::at(
        registry.subject().clone(),
        NodeHash::from(*head.tree.hash()),
    );
    let (first, last) = history_region_range();
    let entries = tree.stream_range(first..=last, &env);
    futures_util::pin_mut!(entries);
    let mut records = 0;
    while let Some(entry) = entries.try_next().await.map_err(DialogCorpusError::from)? {
        let version = history_key_version(&entry.key)?;
        let (first, last) = history_claim_range(&version, &this, &the);
        records += usize::from((first..=last).contains(&entry.key));
    }
    let listed = list(registry, operator, env).await?;
    let listed = listed.iter().any(|branch| branch.this == this);
    Ok(records > usize::from(listed))
}

/// Which way the record goes.
#[derive(Clone, Copy)]
enum Written {
    Asserted,
    Retracted,
}

async fn write<Env: RegistryEnv>(
    registry: &Branch,
    operator: &Capability<Operator>,
    name: &str,
    env: &Env,
    written: Written,
) -> Result<(), CommitError> {
    let replica = Replica::new(operator.profile().clone(), registry.of().clone());
    let record = BranchConcept::new(&replica, name);

    let mut changes = Changes::new();
    match written {
        Written::Asserted => record.assert(&mut changes),
        Written::Retracted => {
            let (pulls, pushes) = relations(registry, &record, env).await?;
            for pull in pulls {
                pull.retract(&mut changes);
            }
            for push in pushes {
                push.retract(&mut changes);
            }
            record.retract(&mut changes);
        }
    }

    apply(registry, changes, env).await
}

/// Every pull and push relation recorded from `branch`, and every one
/// recorded to it from another branch: a relation naming a branch that
/// is gone would resolve as unreachable for good.
async fn relations<Env: RegistryEnv>(
    registry: &Branch,
    branch: &BranchConcept,
    env: &Env,
) -> Result<(Vec<BranchPull>, Vec<BranchPush>), CommitError> {
    let query = |error: dialog_query::EvaluationError| CommitError::Registry(error.to_string());
    let mut pulls: Vec<BranchPull> = Box::pin(
        registry
            .query()
            .select(Query::<BranchPull> {
                this: branch.this.clone().into(),
                pull: Term::var("pull"),
            })
            .perform(env)
            .try_vec(),
    )
    .await
    .map_err(query)?;
    pulls.extend(
        Box::pin(
            registry
                .query()
                .select(Query::<BranchPull> {
                    this: Term::var("this"),
                    pull: branch.this.clone().into(),
                })
                .perform(env)
                .try_vec(),
        )
        .await
        .map_err(query)?,
    );
    let mut pushes: Vec<BranchPush> = Box::pin(
        registry
            .query()
            .select(Query::<BranchPush> {
                this: branch.this.clone().into(),
                push: Term::var("push"),
            })
            .perform(env)
            .try_vec(),
    )
    .await
    .map_err(query)?;
    pushes.extend(
        Box::pin(
            registry
                .query()
                .select(Query::<BranchPush> {
                    this: Term::var("this"),
                    push: branch.this.clone().into(),
                })
                .perform(env)
                .try_vec(),
        )
        .await
        .map_err(query)?,
    );
    Ok((pulls, pushes))
}

/// Switch the replica `operator` views to the branch `branch`.
///
/// Records which branch is active as a cardinality-one fact on the
/// replica, so switching again supersedes the previous one. The branch
/// is named by its entity rather than a name because it need not be on
/// this replica: it is not looked up, only pointed at.
///
/// A machinery-scope write with no capability check of its own, as
/// [`record`] is: whether the caller may switch the replica is decided
/// by the `branch` capability providers that call this.
///
/// An entity that is no branch's identity is refused
/// ([`SwitchError::NotABranch`]) and nothing is written. Every branch's is a
/// key worked out from its replica and name. An earlier release reads another
/// kind of entity otherwise, a label such as `A:`, or not at all, and then
/// can neither tell the branch it is on nor switch (#2401).
pub async fn switch<Env: RegistryEnv>(
    registry: &Branch,
    operator: &Capability<Operator>,
    branch: &Entity,
    env: &Env,
) -> Result<(), SwitchError> {
    if !identifies_a_branch(branch) {
        return Err(SwitchError::NotABranch(branch.clone()));
    }
    let replica = Replica::new(operator.profile().clone(), registry.of().clone());
    let active = ActiveBranch {
        this: replica.this,
        branch: branch.clone().into(),
    };

    let mut changes = Changes::new();
    active.assert(&mut changes);

    Ok(apply(registry, changes, env).await?)
}

/// Whether `entity` has the form every branch's identity has: `did:key:z6Mk`
/// and the base58 of 32 bytes, the hash of what the branch is known by.
fn identifies_a_branch(entity: &Entity) -> bool {
    let hash = entity.as_str().strip_prefix("did:key:z6Mk");
    let hash = hash.and_then(|hash| hash.from_base58().ok());
    hash.is_some_and(|hash| hash.len() == 32)
}

/// Why the replica was not switched to a branch.
#[derive(Debug, Error)]
pub enum SwitchError {
    /// What was to be switched to is no branch's identity.
    #[error("{0} is not the identity of a branch")]
    NotABranch(Entity),

    /// The switch was not recorded.
    #[error(transparent)]
    Commit(#[from] CommitError),
}

pub(crate) fn pull(branch: &BranchConcept, upstream: &BranchConcept) -> BranchPull {
    BranchPull {
        this: branch.this.clone(),
        pull: upstream.this.clone().into(),
    }
}

pub(crate) fn push(branch: &BranchConcept, upstream: &BranchConcept) -> BranchPush {
    BranchPush {
        this: branch.this.clone(),
        push: upstream.this.clone().into(),
    }
}

/// How many times [`apply`] commits again after another writer moved the
/// branch head between its read and its publish.
const MOVED_HEAD_RETRIES: usize = 4;

/// Whether a release that reads format level 0 alone reads all of `changes`
/// as they are meant: every value is text, an entity or bytes, as it stores
/// them itself.
fn at_level_0(changes: &[Instruction]) -> bool {
    changes.iter().all(|instruction| {
        matches!(
            instruction.fact().is,
            Value::String(_) | Value::Entity(_) | Value::Bytes(_)
        )
    })
}

/// Commit `changes` to the registry under the machinery scope, which
/// is what lets them write the reserved `dialog.` namespace.
///
/// The registry records facts only: a batch that changes an asset is
/// refused before anything commits, rather than committed without it.
///
/// A commit that loses the head to another writer is applied again on
/// the head that won. The changes are statements, not edits derived from
/// what the head held, so they mean the same on either head.
///
/// A registry an earlier release laid out (see
/// [`Branch::migrate_storage`]) is moved to this release's layout and
/// the changes applied on the rewrite. A repository's own upgrade writes
/// here when it opens, before anybody could migrate the registry: without
/// this, an open of a repository an earlier release left fails on every
/// attempt. What this writes is facts, which no rule has to have run for. An
/// application that writes into a registry in transactions migrates it as it
/// does any branch (see [`Branch::needs_migration`]).
///
/// A [`REGISTRY`] at format level 0 stays there, and an empty one begins
/// there (#2401). It lists the branches of a space on this device, so a
/// release that reads level 0 alone could open no branch of the space once
/// the list were past it, not even one this release never wrote to. An empty
/// one does not tell a new space from one an earlier release wrote: a branch
/// that is opened and written, and never created, is not recorded. What the registry holds is read
/// alike by both: names and entities, under attributes of its own. A record
/// of what a commit replaced says which value that was, which the earlier
/// release passes over; it matters to a merge of commits that wrote several
/// values of one cell, and a registry is never merged. The other branches
/// written through here hold a peer's state and move on as any branch does.
pub(crate) async fn apply<Env: RegistryEnv>(
    registry: &Branch,
    changes: Changes,
    env: &Env,
) -> Result<(), CommitError> {
    if changes.has_assets() {
        return Err(DialogCorpusError::AssetsUnsupported("the replica registry".into()).into());
    }
    let mut instructions = changes.clone().into_instructions();
    if instructions.is_empty() {
        return Ok(());
    }

    let keeps_level = registry.name() == REGISTRY && at_level_0(&instructions);
    let mut attempt = 0;
    loop {
        let commit = registry
            .commit(stream::iter(instructions))
            .machinery()
            .allow_empty();
        let commit = match keeps_level {
            true => commit.keeping_level(),
            false => commit,
        };
        let committed = Box::pin(commit.perform(env)).await;
        match committed {
            Ok(_) => return Ok(()),
            Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
                if attempt < MOVED_HEAD_RETRIES =>
            {
                attempt += 1;
                registry.refresh(env).await?;
                instructions = changes.clone().into_instructions();
            }
            // Refused before anything was written. Another writer may
            // migrate the same head meanwhile; the rewrite is
            // deterministic, so losing that race leaves the same tree,
            // and the head that won is the one applied on.
            Err(CommitError::NeedsMigration(_)) if attempt < MOVED_HEAD_RETRIES => {
                attempt += 1;
                match Box::pin(registry.migrate_storage().perform(env)).await {
                    Ok(_) | Err(CommitError::Publish(PublishError::VersionMismatch { .. })) => {}
                    Err(error) => return Err(error),
                }
                registry.refresh(env).await?;
                instructions = changes.clone().into_instructions();
            }
            Err(error) => return Err(error),
        }
    }
}

/// The branch the replica `operator` views has switched to, if any.
pub async fn active<Env: RegistryEnv>(
    registry: &Branch,
    operator: &Capability<Operator>,
    env: &Env,
) -> Result<Option<Entity>, dialog_query::EvaluationError> {
    let replica = Replica::new(operator.profile().clone(), registry.of().clone());
    let rows: Vec<ActiveBranch> = Box::pin(
        registry
            .query()
            .select(Query::<ActiveBranch> {
                this: replica.this.into(),
                branch: Term::var("branch"),
            })
            .perform(env)
            .try_vec(),
    )
    .await?;
    Ok(rows.into_iter().next().map(|row| row.branch.0))
}

/// Every branch recorded on the replica `operator` views.
///
/// The registry itself comes back among them without ever having been
/// recorded: its fact is synthesized into the query's overlay, which is
/// what keeps a registry from having to exist before it can be created.
pub async fn list<Env: RegistryEnv>(
    registry: &Branch,
    operator: &Capability<Operator>,
    env: &Env,
) -> Result<Vec<BranchConcept>, dialog_query::EvaluationError> {
    let replica = Replica::new(operator.profile().clone(), registry.of().clone());

    Box::pin(
        registry
            .query()
            .select(Query::<BranchConcept> {
                this: Term::var("this"),
                name: Term::var("name"),
                replica: replica.this.clone().into(),
            })
            .perform(env)
            .try_vec(),
    )
    .await
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::CommitError;
    use crate::helpers::test_repo;
    use crate::schema::{Branch as BranchConcept, Replica};
    use crate::{REGISTRY, RepositoryExt as _, RepositoryMemoryExt};
    use dialog_capability::Subject;
    use dialog_common::Holds as _;
    use dialog_corpus::{Asset, DialogCorpusError, Entity, Selector, Statement as _, Value};
    use dialog_effects::authority::Identify;
    use dialog_effects::authority::OperatorExt as _;
    use dialog_peer::helpers::{test_session_with_peer, unique_name};
    use futures_util::StreamExt as _;

    /// Opening or loading a repository leaves its registry held open, so
    /// listing branches and resolving upstreams start from a warm branch.
    /// Creating one does not: a new repository's registry is empty.
    #[dialog_common::test]
    async fn it_is_held_once_its_repository_is_opened() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;

        let name = unique_name("opened");
        let created = profile
            .space(name.clone())
            .create()
            .perform(&operator)
            .await?;
        assert!(operator.held(&super::held(&created.subject())).is_none());
        let opened = profile.space(name).open().perform(&operator).await?;
        assert!(operator.held(&super::held(&opened.subject())).is_some());

        let name = unique_name("loaded");
        profile
            .space(name.clone())
            .create()
            .perform(&operator)
            .await?;
        let loaded = profile.space(name).load().perform(&operator).await?;
        assert!(operator.held(&super::held(&loaded.subject())).is_some());
        Ok(())
    }

    /// A recorded branch is listed; the registry lists itself without
    /// ever having been recorded.
    #[dialog_common::test]
    async fn it_records_and_lists() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let identity = Identify.perform(&operator).await?;

        let registry = Subject::from(repo.did())
            .branch(REGISTRY)
            .open()
            .perform(&operator)
            .await?;

        super::record(&registry, &identity, "feature", &operator).await?;

        let registry = Subject::from(repo.did())
            .branch(REGISTRY)
            .open()
            .perform(&operator)
            .await?;
        let names: Vec<String> = super::list(&registry, &identity, &operator)
            .await?
            .into_iter()
            .map(|branch| branch.name.0)
            .collect();

        assert!(
            names.contains(&"feature".to_string()),
            "a recorded branch is listed: {names:?}"
        );
        assert!(
            names.contains(&REGISTRY.to_string()),
            "the registry lists itself: {names:?}"
        );

        Ok(())
    }

    /// A write through a handle that has not seen the latest head lands on
    /// top of it rather than failing.
    ///
    /// Every registry write, and every sealed message, vault and kept
    /// secret a peer records, commits through [`super::apply`]. Another
    /// handle on the same branch committing between this one's read of the
    /// head and its publish used to fail the write with a version mismatch,
    /// which a caller had no way to tell from a real failure.
    #[dialog_common::test]
    async fn it_records_through_a_handle_another_writer_moved_past() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let identity = Identify.perform(&operator).await?;

        let stale = Subject::from(repo.did())
            .branch(REGISTRY)
            .open()
            .perform(&operator)
            .await?;
        let mover = Subject::from(repo.did())
            .branch(REGISTRY)
            .open()
            .perform(&operator)
            .await?;
        super::record(&mover, &identity, "moved", &operator).await?;

        super::record(&stale, &identity, "stale", &operator).await?;

        let registry = Subject::from(repo.did())
            .branch(REGISTRY)
            .open()
            .perform(&operator)
            .await?;
        let names: Vec<String> = super::list(&registry, &identity, &operator)
            .await?
            .into_iter()
            .map(|branch| branch.name.0)
            .collect();
        assert!(
            names.contains(&"moved".to_string()),
            "the write that moved the head is kept: {names:?}"
        );
        assert!(
            names.contains(&"stale".to_string()),
            "the write through the stale handle lands: {names:?}"
        );
        Ok(())
    }

    /// Forgetting a branch forgets what other branches pulled from and
    /// pushed to it, too: a relation naming a branch that is gone would
    /// resolve as unreachable for good, with nothing to remove it.
    #[dialog_common::test]
    async fn it_forgets_relations_naming_a_forgotten_branch() -> anyhow::Result<()> {
        use crate::repository::branch::resolve::resolve;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let identity = Identify.perform(&operator).await?;
        let main = repo.branch("main").open().perform(&operator).await?;
        let feature = repo.branch("feature").open().perform(&operator).await?;
        feature.set_upstream(&main).perform(&operator).await?;
        assert_eq!(feature.pulls().iter().count(), 1);

        let registry = Subject::from(repo.did())
            .registry()
            .open()
            .perform(&operator)
            .await?;
        super::forget(&registry, &identity, "main", &operator).await?;

        resolve(&feature, &operator).await?;
        assert_eq!(
            feature.pulls().iter().count() + feature.pushes().iter().count(),
            0,
            "feature no longer pulls from or pushes to main: {:?}",
            feature.tracked().resolved
        );
        Ok(())
    }

    /// The active branch is written under the name tonk reads it by,
    /// `dialog.replica/active-branch`, on the replica's entity. The
    /// name is the contract, so it is checked against the stored claim
    /// rather than through the concept that also defines it.
    #[dialog_common::test]
    async fn it_records_the_active_branch_by_name() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let identity = Identify.perform(&operator).await?;
        let replica = Replica::new(profile.did(), repo.did());
        let feature = BranchConcept::new(&replica, "feature").this;

        let registry = Subject::from(repo.did())
            .branch(REGISTRY)
            .open()
            .perform(&operator)
            .await?;
        super::switch(&registry, &identity, &feature, &operator).await?;

        let registry = Subject::from(repo.did())
            .branch(REGISTRY)
            .load()
            .perform(&operator)
            .await?;
        let select = registry.claims().select(
            Selector::new()
                .the("dialog.replica/active-branch".parse()?)
                .of(replica.this.clone()),
        );
        let store = &operator;
        let rows: Vec<_> = select.execute(store).await?.collect::<Vec<_>>().await;

        assert_eq!(rows.len(), 1, "one active branch recorded: {}", rows.len());
        let fact = rows.into_iter().next().expect("one row")?;
        assert_eq!(fact.to_owned()?.is, Value::Entity(feature));
        Ok(())
    }

    /// The registry records facts only: a batch that changes an asset is
    /// refused before anything commits, facts and all.
    #[dialog_common::test]
    async fn it_refuses_a_batch_that_changes_an_asset() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let identity = Identify.perform(&operator).await?;
        let registry = Subject::from(repo.did())
            .branch(REGISTRY)
            .open()
            .perform(&operator)
            .await?;
        let head = registry.revision();

        let replica = Replica::new(identity.profile().clone(), registry.of().clone());
        let mut changes = dialog_corpus::Changes::new();
        super::ActiveBranch {
            this: replica.this,
            branch: Entity::new()?.into(),
        }
        .assert(&mut changes);
        Asset::from(b"not a registry fact".to_vec()).assert(&mut changes);

        let refused = super::apply(&registry, changes, &operator).await;
        assert!(
            matches!(
                refused,
                Err(CommitError::Fact(DialogCorpusError::AssetsUnsupported(_)))
            ),
            "got {refused:?}"
        );
        assert_eq!(registry.revision(), head, "nothing committed");
        Ok(())
    }
}
