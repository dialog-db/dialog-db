//! A commit into a layer that lands while a sync merges the layer's two
//! sides is kept: the sync merges again at the head the commit left (#2016).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result, anyhow};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Statement};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Claim, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Interposing, Order, Under, connect, test_repo};
use crate::stack::durable::merge;
use crate::{
    CommitError, Download, LayerDeclaration, LayerType, MAX_RERUNS, PublishError, PullError,
    RepositoryExt as _, SiteAddress, Stack, SyncError,
};

pub(crate) fn notes() -> Entity {
    "memory:notes".parse().expect("an entity")
}

pub(crate) fn note(text: &str) -> impl Statement + use<> {
    dialog_query::the!("doc/note")
        .of("doc:1".parse::<Entity>().expect("an entity"))
        .is(text.to_string())
        .at(notes())
}

/// The notes the layer holds, sorted.
pub(crate) async fn held<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let the = Term::<Relation>::from(Relation::from(
        "doc/note".parse::<dialog_corpus::Relation>()?,
    ));
    let query = AttributeQuery::from(
        the.of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(dialog_corpus::Value::Entity(notes())));
    let claims: Vec<Claim> = stack.query().select(query).perform(env).try_vec().await?;
    let mut rows: Vec<String> = claims
        .iter()
        .map(|claim| format!("{:?}", claim.is))
        .collect();
    rows.sort();
    Ok(rows)
}

/// What the layer holds of the notes every replica wrote.
pub(crate) fn all() -> [&'static str; 3] {
    [
        "String(\"between\")",
        "String(\"ours\")",
        "String(\"theirs\")",
    ]
}

/// A stack whose replica and a peer each wrote a note into the layer, the
/// peer's at the upstream and not pulled yet; and the peer's stack.
pub(crate) async fn written_by_two<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(Stack, Stack)> {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut stacks = Vec::new();
    for name in ["theirs", "ours"] {
        let branch = repo.branch(name).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(notes(), LayerType::Branch))
            .commit()
            .publish()
            .perform(env)
            .await?;
        branch.refresh(env).await?;
        let stack = branch.stack().perform(env).await?;
        stack.assert(note(name)).perform(env).await?;
        if name == "theirs" {
            branch.push().perform(env).await?;
        }
        stacks.push(stack);
    }
    let ours = stacks.pop().expect("two stacks");
    Ok((ours, stacks.pop().expect("two stacks")))
}

/// The pointer a merge names lands on the head whose claims were merged, or
/// nowhere.
#[dialog_common::test]
async fn it_refuses_a_merge_of_an_earlier_head() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let env = &operator;
    let (ours, _) = written_by_two(env, &peer).await?;
    ours.primary()
        .pull(Download::MinimalRanges)
        .perform(env)
        .await?;

    let durables = ours.durables();
    let head = ours.primary().revision();
    let stands = durables.resolve(head.as_ref(), env).await?;
    assert_eq!(stands.contested[0].len(), 2, "the layer has two sides");
    let merged = merge(&durables, &notes(), &stands.contested[0], &[], None, env).await?;

    ours.assert(note("between")).perform(env).await?;
    assert_eq!(held(&ours, env).await?, all());
    let after = ours.primary().revision();
    let stale = ours.pointing(merged, head).perform(env).await;
    assert!(
        matches!(
            stale,
            Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
        ),
        "{:?}",
        stale.err()
    );
    assert_eq!(ours.primary().revision(), after, "nothing is written");
    assert_eq!(held(&ours, env).await?, all());
    Ok(())
}

/// A commit into the layer, landing under each block the sync reads in turn.
async fn it_keeps_it_wherever_it_lands<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()>
where
    Peer<S, Session>: Clone,
{
    let mut lost = Vec::new();
    for at in 1.. {
        let (ours, theirs) = written_by_two(env, peer).await?;
        let interposing = Interposing::new(env.clone());
        let stack = ours.clone();
        interposing.under(Under::NodeRead, at, move |env| {
            Box::pin(async move {
                stack
                    .assert(note("between"))
                    .perform(env)
                    .await
                    .expect("the commit lands");
            })
        });
        let synced = ours
            .sync(Download::MinimalRanges)
            .perform(&interposing)
            .await;
        match synced {
            Ok(()) => {}
            // It landed while the pull merged the heads, which says so and
            // moves nothing: the next sync takes both.
            Err(SyncError::Pull(PullError::Publish(PublishError::VersionMismatch { .. }))) => {
                ours.sync(Download::MinimalRanges).perform(env).await?;
            }
            Err(error) => return Err(error.into()),
        }
        if !interposing.fired() {
            assert!(at > 1, "a sync reads a block");
            break;
        }
        let here = held(&ours, env).await?;
        // Read by a stack opened anew too, which reads where the primary
        // points the layer, and by the peer once it syncs.
        let anew = ours.primary().stack().perform(env).await?;
        let anew = held(&anew, env).await?;
        ours.sync(Download::MinimalRanges).perform(env).await?;
        theirs.sync(Download::MinimalRanges).perform(env).await?;
        let theirs = theirs.primary().stack().perform(env).await?;
        let there = held(&theirs, env).await?;
        if here != all() || anew != all() || there != all() {
            lost.push(format!(
                "block {at}: here {here:?}, opened anew {anew:?}, at the peer {there:?}"
            ));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_commit_that_lands_during_a_sync() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    it_keeps_it_wherever_it_lands(&session, &peer).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_commit_that_lands_during_a_sync_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    it_keeps_it_wherever_it_lands(&session, &peer).await
}

/// `ours` and `theirs` on one upstream, neither holding a note yet.
async fn two_replicas<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(Stack, Stack)> {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut stacks = Vec::new();
    for name in ["theirs", "ours"] {
        let branch = repo.branch(name).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(notes(), LayerType::Branch))
            .commit()
            .publish()
            .perform(env)
            .await?;
        branch.refresh(env).await?;
        stacks.push(branch.stack().perform(env).await?);
    }
    let ours = stacks.pop().expect("two stacks");
    ours.primary().push().perform(env).await?;
    Ok((ours, stacks.pop().expect("two stacks")))
}

/// Which of the notes `texts` a read of `stack` opened anew does not find.
pub(crate) async fn missing<S: PeerSpace>(
    stack: &Stack,
    texts: &[&str],
    env: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let anew = stack.primary().stack().perform(env).await?;
    let held = held(&anew, env).await?;
    Ok(texts
        .iter()
        .map(|text| format!("String({text:?})"))
        .filter(|text| !held.contains(text))
        .collect())
}

/// How many blocks apart a sync is overtaken in
/// [`it_keeps_the_notes_of_a_replica_ahead`]. 0.5 lost a note at about two
/// blocks of five, so the twenty or so this leaves are plenty.
const APART: usize = 7;

/// A sync overtaken under one block it reads or another, by the replica that
/// syncs, which wrote two notes since it last did where the other wrote one.
async fn it_keeps_the_notes_of_a_replica_ahead<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()>
where
    Peer<S, Session>: Clone,
{
    let texts = ["first", "second", "theirs", "between"];
    let mut lost = Vec::new();
    for at in (1..).step_by(APART) {
        let (ours, theirs) = two_replicas(env, peer).await?;
        ours.assert(note("first")).perform(env).await?;
        theirs.sync(Download::MinimalRanges).perform(env).await?;
        ours.assert(note("second")).perform(env).await?;
        theirs.assert(note("theirs")).perform(env).await?;
        theirs.sync(Download::MinimalRanges).perform(env).await?;

        let interposing = Interposing::new(env.clone());
        let stack = ours.clone();
        interposing.under(Under::NodeRead, at, move |env| {
            Box::pin(async move {
                stack
                    .assert(note("between"))
                    .perform(env)
                    .await
                    .expect("the commit lands");
            })
        });
        let synced = ours
            .sync(Download::MinimalRanges)
            .perform(&interposing)
            .await;
        match synced {
            Ok(())
            | Err(SyncError::Pull(PullError::Publish(PublishError::VersionMismatch { .. }))) => {}
            Err(error) => return Err(error.into()),
        }
        if !interposing.fired() {
            assert!(at > 1, "a sync reads a block");
            break;
        }
        for _ in 0..3 {
            ours.sync(Download::MinimalRanges).perform(env).await?;
            theirs.sync(Download::MinimalRanges).perform(env).await?;
        }
        for (name, stack) in [("ours", &ours), ("theirs", &theirs)] {
            let missing = missing(stack, &texts, env).await?;
            if !missing.is_empty() {
                lost.push(format!("block {at}: {name} misses {missing:?}"));
            }
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
    Ok(())
}

/// 0.5 lost notes here in about four runs of ten: the merge of the overtaken
/// sync was numbered after the other replica's writes, a number this one had
/// used for a write of its own, and the next merge took that write as seen
/// (#2284).
#[dialog_common::test]
async fn it_keeps_the_notes_of_a_replica_that_wrote_more_often() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    it_keeps_the_notes_of_a_replica_ahead(&session, &peer).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_notes_of_a_replica_that_wrote_more_often_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    it_keeps_the_notes_of_a_replica_ahead(&session, &peer).await
}

/// How often the steps of #2207 run: each run draws its own keys, and 0.5
/// lost a note in two to four of ten.
const PULLED_RUNS: usize = 30;

/// Two replicas write a note each, one takes the other's by a plain pull, and
/// both write again.
async fn it_keeps_a_note_beside_a_pull<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let texts = ["b1", "a1", "a2", "b2"];
    let mut lost = Vec::new();
    for run in 0..PULLED_RUNS {
        let (a, b) = two_replicas(env, peer).await?;
        a.primary().pull_from(b.primary()).perform(env).await?;
        b.primary().pull_from(a.primary()).perform(env).await?;
        b.assert(note("b1")).perform(env).await?;
        a.assert(note("a1")).perform(env).await?;
        b.primary()
            .pull(Download::MinimalRanges)
            .perform(env)
            .await?;
        b.refresh(env).await?;
        a.assert(note("a2")).perform(env).await?;
        b.assert(note("b2")).perform(env).await?;
        for round in 0..3 {
            a.primary()
                .pull(Download::MinimalRanges)
                .perform(env)
                .await?;
            a.refresh(env).await?;
            b.sync(Download::MinimalRanges).perform(env).await?;
            a.assert(
                dialog_query::the!("doc/label")
                    .of("doc:1".parse::<Entity>()?)
                    .is(round.to_string()),
            )
            .perform(env)
            .await?;
        }
        for (name, stack) in [("a", &a), ("b", &b)] {
            let missing = missing(stack, &texts, env).await?;
            if !missing.is_empty() {
                lost.push(format!("run {run}: {name} misses {missing:?}"));
            }
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
    Ok(())
}

/// 0.5 lost `b2`: a write into a layer whose two sides a plain pull had left
/// apart did not bring them together (#2207).
#[dialog_common::test]
async fn it_keeps_a_note_written_after_a_plain_pull() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    it_keeps_a_note_beside_a_pull(&session, &peer).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_note_written_after_a_plain_pull_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    it_keeps_a_note_beside_a_pull(&session, &peer).await
}

/// Commit a label beside the layer under each block `env` reads once the
/// primary of `stack` moved from `pulled`, which leaves the layer's two sides
/// to merge.
pub(crate) fn overtaking<S: PeerSpace>(
    env: &Interposing<Peer<S, Session>>,
    stack: &Stack,
    head: &Option<crate::Revision>,
    commits: &Arc<AtomicUsize>,
) where
    Peer<S, Session>: Clone,
{
    let (again, stack, head) = (env.clone(), stack.clone(), head.clone());
    let commits = commits.clone();
    env.under(Under::NodeRead, 1, move |inner| {
        Box::pin(async move {
            if stack.primary().revision() != head {
                let at = commits.fetch_add(1, Ordering::SeqCst);
                stack
                    .primary()
                    .transaction()
                    .assert(
                        dialog_query::the!("doc/label")
                            .of(format!("doc:{at}").parse::<Entity>().expect("an entity"))
                            .is(at.to_string()),
                    )
                    .commit()
                    .publish()
                    .perform(inner)
                    .await
                    .expect("the commit lands");
            }
            overtaking(&again, &stack, &head, &commits);
        })
    });
}

/// A sync overtaken each time it merges gives up after [`MAX_RERUNS`] and
/// says so. What it pulled stays, and so does every commit that overtook it,
/// and the next sync merges the layer.
async fn it_gives_up_when_always_overtaken<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()>
where
    Peer<S, Session>: Clone,
{
    let (ours, _) = written_by_two(env, peer).await?;
    let head = ours.primary().revision();
    let interposing = Interposing::new(env.clone());
    let commits = Arc::new(AtomicUsize::new(0));
    overtaking(&interposing, &ours, &head, &commits);
    let synced = ours
        .sync(Download::MinimalRanges)
        .perform(&interposing)
        .await;
    interposing.disarm();
    assert!(
        matches!(
            synced,
            Err(SyncError::Commit(CommitError::Publish(
                PublishError::VersionMismatch { .. }
            )))
        ),
        "{synced:?}"
    );
    let commits = commits.load(Ordering::SeqCst);
    assert!(commits > MAX_RERUNS as usize, "{commits}");

    // The layer still has both sides, the one the pull brought among them.
    let durables = ours.durables();
    let at = ours.primary().revision();
    let stands = durables.resolve(at.as_ref(), env).await?;
    assert_eq!(stands.contested[0].len(), 2);
    ours.sync(Download::MinimalRanges).perform(env).await?;
    assert_eq!(held(&ours, env).await?, [all()[1], all()[2]]);
    let labels: BTreeSet<String> = ours
        .query()
        .select(AttributeQuery::from(
            Term::<Relation>::from(Relation::from(
                "doc/label".parse::<dialog_corpus::Relation>()?,
            ))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
        ))
        .perform(env)
        .try_vec()
        .await?
        .into_iter()
        .map(|claim: Claim| claim.of.to_string())
        .collect();
    let expected = (0..commits).map(|at| format!("doc:{at}")).collect();
    assert_eq!(labels, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_what_it_pulled_when_always_overtaken() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    it_gives_up_when_always_overtaken(&session, &peer).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_what_it_pulled_when_always_overtaken_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    it_gives_up_when_always_overtaken(&session, &peer).await
}

/// What overtakes a sync in [`cold`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Overtaken {
    Never,
    /// By a commit into the layer that is merged.
    InTheLayer,
    /// By a commit beside it, which leaves its two sides.
    BesideIt,
}

/// A replica that reads its upstream over a simulated remote, and has read
/// none of the durable layers another peer wrote but what its own row in each
/// took.
pub(crate) struct Cold {
    /// The replica's stack, one row of its own in each layer, not synced.
    pub(crate) ours: Stack,
    /// What it reads through, counting the round trips it waits for.
    pub(crate) env: Counting<Peer<VolatileSpace, Session>>,
    /// The layers.
    pub(crate) layers: Vec<Entity>,
}

/// A row of `layer`.
pub(crate) fn row(layer: &Entity, of: &str, is: &str) -> impl Statement + use<> {
    dialog_query::the!("doc/note")
        .of(of.parse::<Entity>().expect("an entity"))
        .is(is.to_string())
        .at(layer.clone())
}

/// `count` layers of `size` rows, to each of which this replica and the peer
/// that wrote it added a row since the replica pulled.
pub(crate) async fn apart(size: usize, count: usize) -> Result<Cold> {
    let seed = Seed::new(2016);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("overtaken"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("overtaken"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let main = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    main.set_upstream(served).perform(&operator).await?;
    let layers: Vec<Entity> = (0..count)
        .map(|layer| format!("memory:notes{layer}").parse())
        .collect::<Result<_, _>>()?;
    let mut declared = dialog_corpus::Changes::new();
    for layer in &layers {
        LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut declared);
    }
    main.transaction()
        .assert(declared)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    main.refresh(&operator).await?;
    let theirs = main.stack().perform(&operator).await?;
    let mut rows = dialog_corpus::Changes::new();
    for layer in &layers {
        for index in 0..size {
            row(layer, &format!("doc:{index}"), &"held".repeat(50)).assert(&mut rows);
        }
    }
    theirs.assert(rows).perform(&operator).await?;
    theirs
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;

    let (session, peer) = test_session_with_peer().await;
    let granted = repository.access().claim(&repository);
    let granted = granted.delegate(peer.did()).perform(&operator).await?;
    peer.access().save(granted).perform(&session).await?;
    let replica = peer.space(unique_name("replica")).open();
    let replica = replica.perform(&session).await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let counting = Counting::new(session);
    branch
        .pull(Download::MinimalRanges)
        .perform(&counting)
        .await?
        .context("the replica adopts the head")?;
    let ours = branch.stack().perform(&counting).await?;
    let each = |of: &str, is: &str| {
        let mut rows = dialog_corpus::Changes::new();
        for layer in &layers {
            row(layer, of, is).assert(&mut rows);
        }
        rows
    };
    ours.assert(each("doc:101", "ours"))
        .perform(&counting)
        .await?;
    theirs
        .assert(each(&format!("doc:{}", size.max(1) - 1), "theirs"))
        .perform(&operator)
        .await?;
    theirs
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;

    counting.reset();
    Ok(Cold {
        ours,
        env: counting,
        layers,
    })
}

/// The round trips a sync waited for, and apart from them those the commit
/// that overtook it did, on a replica that read none of a layer of `size` rows another
/// peer wrote. Each wrote a row since, and the commit lands under the
/// `at`-th block the sync reads once its pull landed. `None` where it reads
/// fewer.
async fn cold(size: usize, overtaken: Overtaken, at: u64) -> Result<Option<(usize, usize)>> {
    let Cold { ours, env, layers } = apart(size, 1).await?;
    let env = Interposing::new(env);
    let spent = Arc::new(AtomicUsize::new(0));
    let landed = Arc::new(AtomicUsize::new(0));
    if overtaken != Overtaken::Never {
        after_the_pull(
            &env,
            &ours,
            &ours.primary().revision(),
            (at, overtaken, layers[0].clone()),
            &spent,
            &landed,
        );
    }
    let sync = ours.sync(Download::MinimalRanges).perform(&env);
    let (synced, rounds) = env.inner().rounds(Order::Together, sync).await;
    synced?;
    env.disarm();
    if overtaken != Overtaken::Never && landed.load(Ordering::SeqCst) == 0 {
        return Ok(None);
    }
    let took = rounds.len();
    let spent = spent.load(Ordering::SeqCst);
    Ok(Some((took - spent, spent)))
}

/// Commit under the `at`-th block `env` reads once the primary of `stack`
/// moved from `head`, noting the round trips of the commit in `spent`.
fn after_the_pull(
    env: &Interposing<Counting<Peer<VolatileSpace, Session>>>,
    stack: &Stack,
    head: &Option<crate::Revision>,
    (at, overtaken, layer): (u64, Overtaken, Entity),
    spent: &Arc<AtomicUsize>,
    landed: &Arc<AtomicUsize>,
) {
    let (again, stack, head) = (env.clone(), stack.clone(), head.clone());
    let (spent, landed) = (spent.clone(), landed.clone());
    env.under(Under::NodeRead, 1, move |inner| {
        Box::pin(async move {
            let left = match stack.primary().revision() == head {
                true => at,
                false => at - 1,
            };
            if left > 0 {
                let place = (left, overtaken, layer);
                after_the_pull(&again, &stack, &head, place, &spent, &landed);
                return;
            }
            let before = inner.rounds_so_far();
            let between = dialog_query::the!("doc/note")
                .of("doc:900".parse::<Entity>().expect("an entity"))
                .is("between".to_string());
            let committed = match overtaken {
                Overtaken::InTheLayer => stack.assert(between.at(layer)).perform(inner).await,
                _ => stack.assert(between).perform(inner).await,
            };
            committed.expect("the commit lands");
            spent.store(inner.rounds_so_far() - before, Ordering::SeqCst);
            landed.store(1, Ordering::SeqCst);
        })
    });
}

/// A sync overtaken once waits for no more round trips than one that is not,
/// on a replica that holds a part of the layer alone.
#[dialog_common::test]
async fn it_waits_for_no_more_round_trips_when_overtaken() -> Result<()> {
    let size = 3_000;
    let (alone, _) = cold(size, Overtaken::Never, 0)
        .await?
        .ok_or_else(|| anyhow!("a sync nobody overtakes"))?;
    let mut longer = Vec::new();
    for overtaken in [Overtaken::InTheLayer, Overtaken::BesideIt] {
        let mut at = 1;
        while let Some((took, _)) = cold(size, overtaken, at).await? {
            if took > alone {
                longer.push((overtaken, at, took));
            }
            at *= 2;
        }
        assert!(at > 1, "{overtaken:?}: a sync reads a block after its pull");
    }
    assert!(longer.is_empty(), "{alone} alone: {longer:?}");
    Ok(())
}
