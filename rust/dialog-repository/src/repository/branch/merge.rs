//! Merging a commit that lost the race for its branch's head.
//!
//! A commit builds on the head it read (the base) and publishes against
//! it. When another writer advanced the head first, the commit's revision
//! is already durable, just not the head. Merging keeps that revision
//! exactly as minted, editions and records included, and publishes a
//! merge of it with the head that won: the same merge a pull performs
//! between peers, with the roles fixed by the race. The base is known
//! exactly, the losing side is one commit, and both sides are local, so
//! nothing is fetched and no merge direction is chosen.
//!
//! Only a revision the winning head has not seen can be kept. A writer
//! racing itself on one branch mints the same edition twice, and the
//! loser's version is already taken; that race is refused instead.

use dialog_corpus::tree::CorpusNode;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_search_tree::nodes;
use futures_util::{TryFutureExt as _, try_join};
use std::collections::BTreeSet;
use std::mem;
use std::sync::{Arc, Mutex};

use dialog_capability::Provider;
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::ConditionalSync;
use dialog_corpus::history::{Context, RevisionRecord, region_writes};
use dialog_corpus::merge;
use dialog_corpus::tree::CorpusExt as _;
use dialog_corpus::{ArchiveDelta, DialogCorpusError};
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify, OperatorExt as _};
use dialog_effects::memory::{Publish, Resolve};

use super::context::{Known, Whose, held, own_count, published_context, recalled};
use super::repair::repaired;
use crate::repository::archive::erased;
use crate::repository::archive::persist;
use crate::{Branch, CommitError, Index, PublishError, Revision, TreeReference};

/// How many times merging tries to publish its merge before giving
/// up: the merge itself can lose to yet another writer.
const RETRY_LIMIT: usize = 3;

/// Publish a merge of `mine`, a revision minted on `base` whose publish
/// lost, with whatever head `branch` holds now.
pub(crate) async fn merge_with_winner<Env>(
    branch: &Branch,
    base: Option<Revision>,
    mine: Revision,
    lost: PublishError,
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
        + dialog_common::Holds
        + ConditionalSync
        + 'static,
{
    let mut lost = lost;
    for _ in 0..RETRY_LIMIT {
        super::resolve_readable(&branch.revision, branch.shown(), env).await?;
        let head = branch.revision.checkpoint();
        let Some(theirs) = branch.revision() else {
            // The head was emptied under the commit; there is nothing to
            // merge with, and adopting over a deletion is not ours to do.
            return Err(lost.into());
        };
        let store = erased(env);
        let subject = branch.subject();
        // The writer of a head that drops a merge saves the merge's record
        // before the head, so the bases cell is read after the head, and
        // beside the context, which has reads of its own to wait for.
        let contexts = branch.contexts();
        let (context, (), ()) = try_join!(
            published_context(&theirs, Whose::Ours, &contexts, &subject, &store)
                .map_err(CommitError::from),
            branch
                .bases
                .resolve()
                .perform(env)
                .map_err(CommitError::from),
            branch
                .owed()
                .settle(branch.induction_cell(), Some(&theirs), env)
                .map_err(CommitError::from),
        )?;
        branch.load_dropped();
        let Some(known) = context else {
            // A head minted before heads carried their context: its
            // ancestry is not known without a walk, so it is not merged.
            return Err(lost.into());
        };
        let Known { context, sound, .. } = recalled(known, &theirs, &subject, store).await?;
        if context.observes(&mine.version()) {
            // The winner already holds this version: the same writer raced
            // itself, and the edition this commit minted is taken.
            return Err(lost.into());
        }

        let (merged, merged_context) =
            merged(branch, base.as_ref(), &mine, (&theirs, sound), context, env).await?;
        let moved = |landed: &mut dyn FnMut()| branch.shown().moved(&merged, landed);
        match head.publish_as(merged.clone(), env, moved).await {
            Ok(()) => {
                branch.owed().pass(&merged);
                branch.contexts().insert(merged.version(), merged_context);
                return Ok(merged);
            }
            Err(error @ PublishError::VersionMismatch { .. }) => lost = error,
            Err(error) => return Err(error.into()),
        }
    }
    Err(lost.into())
}

/// Mint a revision whose tree is `theirs` with what `mine` changed since
/// `base` integrated onto it, and whose parents are both, with its
/// context.
async fn merged<Env>(
    branch: &Branch,
    base: Option<&Revision>,
    mine: &Revision,
    (theirs, sound): (&Revision, bool),
    context: Arc<Context>,
    env: &Env,
) -> Result<(Revision, Context), CommitError>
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
        + dialog_common::Holds
        + ConditionalSync
        + 'static,
{
    let store = erased(env);
    let subject = branch.subject();
    let tree =
        |reference: &TreeReference| Index::at(subject.clone(), NodeHash::from(*reference.hash()));
    // No base means the commit's ancestry and the head's share nothing:
    // everything the commit holds is its change.
    let base_tree = match base {
        Some(base) => tree(&base.tree),
        None => Index::empty_in(subject.clone()),
    };
    let mine_tree = tree(&mine.tree);
    let mut merged = tree(&theirs.tree);
    if !sound {
        merged = Box::pin(repaired(
            &branch.subject(),
            merged,
            theirs,
            &context,
            store,
            env,
        ))
        .await?;
    }

    // What this commit changed since its base, history first so its
    // supersession records retire the claims they cover before its data
    // lands, screened against the winner as a pull screens an upstream.
    let tree_store = store;
    let screen_store = store;
    let history_scope = merge::history_scope();
    let data_scope = merge::data_scope();
    let history = merge::screen_history(
        base_tree.differentiate_within_with(
            &mine_tree,
            &history_scope,
            &tree_store,
            &tree_store,
            dialog_search_tree::Prefetch::Eager,
        ),
        tree(&theirs.tree),
        screen_store,
    );
    let observed = Arc::new(Mutex::new(BTreeSet::new()));
    let data = merge::screen_data(
        merge::observe_revisions(
            base_tree.differentiate_within_with(
                &mine_tree,
                &data_scope,
                &tree_store,
                &tree_store,
                dialog_search_tree::Prefetch::Eager,
            ),
            observed.clone(),
            store,
            branch.archive(),
        ),
        context.clone(),
    );
    let mut delta = ArchiveDelta::zero();
    merged = Box::pin(merged.edit().integrate_in_turn(history, data, &tree_store))
        .await?
        .persist(delta.nodes())?;

    // The merged tree started as theirs, so its context region is what
    // theirs held.
    let theirs_full = Arc::clone(&context);
    // The writer of a merge this commit is built on may have settled on a
    // rival of it. The commit names the merge, so its record comes along,
    // and with it those the merge carried (see `dropped`).
    let carried = match base.map(Revision::version) {
        Some(base) if !context.observes(&base) => branch.dropped().behind(&base, &context),
        _ => Vec::new(),
    };
    let mut merged_context = Arc::unwrap_or_clone(context);
    let mut observed = mem::take(
        &mut *observed
            .lock()
            .expect("the revision observer mutex is never poisoned"),
    );
    observed.extend(carried.iter().map(RevisionRecord::version));
    merged_context.absorb(observed);

    // The merge revision, minted as pull mints one: no skip table, the
    // record signed before it enters the tree, the head once its root is
    // final.
    let authority = Identify.perform(env).await?;
    let branch_entity = crate::branch_of(branch.of(), authority.profile(), branch.name());
    // The tree is the head's for now; it is replaced once the merged
    // root is final, below.
    let mut revision = theirs
        .merge(mine, theirs.tree.clone(), branch_entity, authority.did())
        .map_err(DialogCorpusError::from)?;
    let mut record = RevisionRecord::create(
        &revision,
        authority.profile(),
        vec![theirs.version(), mine.version()],
        Vec::new(),
    );
    record.signature = Attest::new(record.payload()?).perform(env).await?;
    let manifest = merged.format_manifest(store, &delta).await?;
    merged_context.record(revision.version());
    let mut entries = record.entries(&manifest)?;
    entries.entries.extend(region_writes(
        revision.version(),
        &merged_context,
        &[held(theirs, &theirs_full)],
    ));
    merged.record(&store, &mut delta, entries).await?;
    for record in &carried {
        let entries = record.entries(&manifest)?;
        merged.record(&store, &mut delta, entries).await?;
    }
    revision.tree = TreeReference::from(*merged.root().as_bytes());
    revision.publish_region(own_count(&revision, &merged_context));
    revision.signature = Attest::new(revision.payload()).perform(env).await?;

    persist(&subject, &mut delta, env).await?;
    Ok((revision, merged_context))
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::test_repo;
    use crate::registry::RegistryEnv;
    use crate::{Branch, PublishError, PullError};
    use anyhow::Result;
    use dialog_corpus::history::History as _;
    use dialog_corpus::{Fact, Instruction, Selector, Value};
    use dialog_peer::helpers::test_session_with_peer;
    use futures_util::{StreamExt, stream};

    fn name(of: &str, is: &str) -> Result<Instruction> {
        Ok(Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: of.parse()?,
                is: Value::String(is.to_string()),
            },
            dialog_corpus::Cardinality::Many,
        ))
    }

    async fn names<Env>(branch: &Branch, env: &Env) -> Result<Vec<Value>>
    where
        Env: RegistryEnv,
    {
        let mut values: Vec<Value> = branch
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|fact| fact.map(|fact| fact.is))
            .collect::<Result<_, _>>()?;
        values.sort_by_key(|value| format!("{value:?}"));
        Ok(values)
    }

    /// A commit that loses the race to another writer, asked to merge,
    /// is kept as it was minted and merged with the head that won: both
    /// writes survive and the head's parents are both revisions.
    #[dialog_common::test]
    async fn it_merges_a_commit_that_lost_to_another_writer() -> Result<()> {
        let (worker, peer) = test_session_with_peer().await;
        let repo = test_repo(&worker, &peer).await;
        let first = repo.branch("main").open().perform(&worker).await?;
        let second = repo.branch("main").open().perform(&peer).await?;

        let won = first
            .commit(stream::iter(vec![name("user:a", "Alice")?]))
            .perform(&worker)
            .await?;
        let merged = second
            .commit(stream::iter(vec![name("user:b", "Bob")?]))
            .merge()
            .perform(&peer)
            .await?;

        assert_ne!(merged.version(), won.version());
        assert_eq!(second.revision(), Some(merged.clone()));
        let fresh = repo.branch("main").open().perform(&peer).await?;
        assert_eq!(fresh.revision(), Some(merged));
        assert_eq!(
            names(&fresh, &peer).await?,
            vec![Value::String("Alice".into()), Value::String("Bob".into())]
        );
        Ok(())
    }

    /// A commit that lost the race to a head at a higher format level (the test
    /// level) is merged into a head at that level.
    #[dialog_common::test]
    async fn it_takes_the_winner_level_at_a_race_merge() -> Result<()> {
        use dialog_capability::identity::{Fields, READS_UP_TO};
        use dialog_effects::authority::Attest;

        let (worker, peer) = test_session_with_peer().await;
        let repo = test_repo(&worker, &peer).await;
        let first = repo.branch("main").open().perform(&worker).await?;
        let second = repo.branch("main").open().perform(&peer).await?;

        let mut won = first
            .commit(stream::iter(vec![name("user:a", "Alice")?]))
            .perform(&worker)
            .await?;
        won.format = Fields::at_level(READS_UP_TO);
        won.signature = Attest::new(won.payload()).perform(&worker).await?;
        first.reset(won).perform_unchecked(&worker).await?;

        let merged = second
            .commit(stream::iter(vec![name("user:b", "Bob")?]))
            .merge()
            .perform(&peer)
            .await?;
        assert_eq!(merged.format.level().ok(), Some(READS_UP_TO));
        Ok(())
    }

    /// Without `merge`, the same race is not refused: the commit that lost
    /// applies its instructions again over the head that won, and both
    /// stand.
    #[dialog_common::test]
    async fn it_applies_a_lost_race_again_unless_asked_to_merge() -> Result<()> {
        let (worker, peer) = test_session_with_peer().await;
        let repo = test_repo(&worker, &peer).await;
        let first = repo.branch("main").open().perform(&worker).await?;
        let second = repo.branch("main").open().perform(&peer).await?;

        let won = first
            .commit(stream::iter(vec![name("user:a", "Alice")?]))
            .perform(&worker)
            .await?;
        let applied = second
            .commit(stream::iter(vec![name("user:b", "Bob")?]))
            .perform(&peer)
            .await?;
        assert_ne!(applied.version(), won.version());
        let fresh = repo.branch("main").open().perform(&peer).await?;
        assert_eq!(fresh.revision(), Some(applied));
        assert_eq!(
            names(&fresh, &peer).await?,
            vec![Value::String("Alice".into()), Value::String("Bob".into())]
        );
        Ok(())
    }

    /// A second handle of the same writer that lost the race builds on
    /// the head its writer moved rather than merging with it: its
    /// writer's own commit is not a concurrent change, and both writes
    /// land.
    #[dialog_common::test]
    async fn it_builds_on_a_head_its_own_writer_moved() -> Result<()> {
        let (worker, peer) = test_session_with_peer().await;
        let repo = test_repo(&worker, &peer).await;
        let first = repo.branch("main").open().perform(&worker).await?;
        let second = repo.branch("main").open().perform(&worker).await?;

        let won = first
            .commit(stream::iter(vec![name("user:a", "Alice")?]))
            .perform(&worker)
            .await?;
        let landed = second
            .commit(stream::iter(vec![name("user:b", "Bob")?]))
            .merge()
            .perform(&worker)
            .await?;

        assert_ne!(landed.version(), won.version());
        let record = second
            .history(&worker)
            .revision_record(&landed.version())
            .await?
            .expect("the landed revision's record is retrievable");
        assert_eq!(
            record.parents,
            vec![won.version()],
            "the commit built on the head its writer moved rather than merging with it"
        );
        let fresh = repo.branch("main").open().perform(&worker).await?;
        assert_eq!(fresh.revision(), Some(landed));
        assert_eq!(
            names(&fresh, &worker).await?,
            vec![Value::String("Alice".into()), Value::String("Bob".into())]
        );
        Ok(())
    }

    /// A merging commit builds on a head a pull of its own writer
    /// fast-forwarded to, although another writer issued that head: the
    /// pull was this writer's doing, not a concurrent change, so the
    /// commit lands with one parent rather than minting a merge.
    #[dialog_common::test]
    async fn it_builds_on_a_head_its_own_pull_adopted() -> Result<()> {
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let main = repo.branch("main").open().perform(&peer).await?;
        let theirs = main
            .commit(stream::iter(vec![name("user:a", "Alice")?]))
            .perform(&peer)
            .await?;

        let syncing = repo.branch("feature").open().perform(&session).await?;
        let writing = repo.branch("feature").open().perform(&session).await?;
        syncing.pull_from(&main).perform(&session).await?;
        let adopted = syncing
            .pull(crate::Download::MinimalRanges)
            .perform(&session)
            .await?
            .expect("the pull adopts main's head");
        assert_eq!(adopted, theirs, "a fast-forward adopts the head as issued");

        let landed = writing
            .commit(stream::iter(vec![name("user:b", "Bob")?]))
            .merge()
            .perform(&session)
            .await?;

        let record = writing
            .history(&session)
            .revision_record(&landed.version())
            .await?
            .expect("the landed revision's record is retrievable");
        assert_eq!(
            record.parents,
            vec![adopted.version()],
            "the commit built on the head its own pull adopted rather than merging with it"
        );
        let fresh = repo.branch("feature").open().perform(&session).await?;
        assert_eq!(fresh.revision(), Some(landed));
        assert_eq!(
            names(&fresh, &session).await?,
            vec![Value::String("Alice".into()), Value::String("Bob".into())]
        );
        Ok(())
    }

    /// A session pulling a branch in the background while it commits to
    /// the same branch writes under one origin both times. The two take
    /// turns rather than minting the same edition twice, so both land.
    #[dialog_common::test]
    async fn it_lands_a_commit_and_a_pull_of_one_session_together() -> Result<()> {
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let main = repo.branch("main").open().perform(&session).await?;
        main.commit(stream::iter(vec![name("user:a", "Alice")?]))
            .perform(&session)
            .await?;

        let syncing = repo.branch("feature").open().perform(&session).await?;
        syncing.pull_from(&main).perform(&session).await?;
        syncing
            .pull(crate::Download::MinimalRanges)
            .perform(&session)
            .await?;
        let writing = repo.branch("feature").open().perform(&session).await?;

        main.commit(stream::iter(vec![name("user:b", "Bob")?]))
            .perform(&session)
            .await?;
        let (pulled, committed) = futures_util::join!(
            syncing
                .pull(crate::Download::MinimalRanges)
                .perform(&session),
            writing
                .commit(stream::iter(vec![name("user:c", "Carol")?]))
                .merge()
                .perform(&session),
        );
        committed?;
        // A pull whose head moved under it is refused, as it always is, and
        // pulled again from the head it missed.
        if let Err(error) = pulled {
            assert!(
                matches!(
                    error,
                    PullError::Publish(PublishError::VersionMismatch { .. })
                ),
                "{error:?}"
            );
            syncing.refresh(&session).await?;
            syncing
                .pull(crate::Download::MinimalRanges)
                .perform(&session)
                .await?;
        }

        let fresh = repo.branch("feature").open().perform(&session).await?;
        assert_eq!(
            names(&fresh, &session).await?,
            vec![
                Value::String("Alice".into()),
                Value::String("Bob".into()),
                Value::String("Carol".into())
            ]
        );
        Ok(())
    }
}
