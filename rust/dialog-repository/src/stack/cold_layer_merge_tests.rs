//! What a sync fetches to merge a durable layer that both sides moved goes
//! by what they wrote, whatever the layer holds.

use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash;
use dialog_common::helpers::entropy;
use dialog_corpus::history::{Context, ContextCache};
use dialog_corpus::tree::CorpusExt as _;
use dialog_corpus::{ArchiveDelta, Index};
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Claim, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::FutureExt as _;

use super::merge_history_tests::notes;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Interposing, Order, Under, connect};
use crate::stack::durable::context_of;
use crate::{
    Branch, CommitError, ConnectedReplica, Download, LayerDeclaration, LayerType, PushError,
    Repository, RepositoryExt as _, SiteAddress, Stack, SyncError, erased, integrate,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Write the note `id` into the layer, long enough that few share a node.
fn note(changes: &mut Changes, id: &str) {
    AttributeStatement {
        the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
        of: format!("doc:{id}").parse().unwrap(),
        is: Value::String(format!("{id:0>400}")),
        cardinality: Some(Cardinality::One),
    }
    .at(notes())
    .assert(changes);
}

/// The notes `ids`.
fn noted(ids: impl IntoIterator<Item = String>) -> Changes {
    let mut changes = Changes::new();
    for id in ids {
        note(&mut changes, &id);
    }
    changes
}

/// The notes numbered `ids` of those the layer holds before the sides part.
fn many(ids: Range<usize>) -> Changes {
    noted(ids.map(|id| format!("held-{id}")))
}

/// The notes numbered `ids`, in the primary.
fn plain(ids: Range<usize>) -> Changes {
    saying(ids, "")
}

/// The notes numbered `ids`, in the primary, each a text that ends so.
fn saying(ids: impl IntoIterator<Item = usize>, end: &str) -> Changes {
    let mut changes = Changes::new();
    for id in ids {
        AttributeStatement {
            the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
            of: format!("doc:held-{id}").parse().unwrap(),
            is: Value::String(format!("{id:0>400}{end}")),
            cardinality: Some(Cardinality::One),
        }
        .assert(&mut changes);
    }
    changes
}

/// Commit `changes` to `branch` and push it.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    changes: Changes,
    operator: &Peer<S, Session>,
) -> Result<()> {
    branch
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    branch.push().perform(operator).await?.context("push")?;
    Ok(())
}

/// Write `changes` to the stack of `branch` and push it.
async fn write<S: PeerSpace>(
    branch: &Branch,
    changes: Changes,
    operator: &Peer<S, Session>,
) -> Result<()> {
    let stack = branch.stack().perform(operator).await?;
    stack
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    branch.push().perform(operator).await?.context("push")?;
    Ok(())
}

/// A repository served by one remote, with the session that writes it.
struct Served {
    repository: Repository<SignerCredential>,
    operator: Peer<VolatileSpace, Session>,
    address: SiteAddress,
    remote: ConnectedReplica,
}

impl Served {
    async fn new(seed: &Seed) -> Result<Self> {
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile
            .space(seed.name("cold-layer"))
            .create()
            .with_credential(seed.signer("space").await?)
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("cold-layer"));
        let site = FileSystem::open(&location).await?;
        repository
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(repository.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        Ok(Self {
            repository,
            operator,
            address,
            remote,
        })
    }

    /// A branch of the repository, pushing to the remote's of its name.
    async fn branch(&self, name: &str) -> Result<Branch> {
        let branch = self
            .repository
            .branch(name)
            .open()
            .perform(&self.operator)
            .await?;
        let served = self
            .remote
            .branch(name)
            .open()
            .perform(&self.operator)
            .await?;
        branch.set_upstream(served).perform(&self.operator).await?;
        Ok(branch)
    }

    /// Let `peer` reach the repository, and answer its `main` branch, which
    /// tracks the remote's and holds nothing. The replica's name and key are
    /// `seed`'s: its key stands in every revision it writes.
    async fn joined<S: PeerSpace>(
        &self,
        seed: &Seed,
        (session, peer): (&Peer<S, Session>, &Peer<S>),
    ) -> Result<Branch> {
        peer.access()
            .save(
                self.repository
                    .access()
                    .claim(&self.repository)
                    .delegate(peer.did())
                    .perform(&self.operator)
                    .await?,
            )
            .perform(session)
            .await?;
        let replica = peer
            .space(seed.name("replica"))
            .create()
            .with_credential(seed.signer("replica").await?)
            .perform(session)
            .await?;
        let did = self.repository.did();
        let origin = connect("origin", self.address.clone(), did, session).await?;
        let branch = replica.branch("main").open().perform(session).await?;
        let tracked = origin.branch("main").open().perform(session).await?;
        branch.set_upstream(tracked).perform(session).await?;
        Ok(branch)
    }
}

/// Sync a cold replica that wrote one note into a layer of `size` notes
/// with an upstream that wrote another since, and answer the blocks fetched
/// and the round trips that took.
async fn sync_over<S: PeerSpace>(
    size: usize,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<(u64, usize)> {
    let seed = Seed::new(1578);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    upstream
        .transaction()
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    upstream.refresh(operator).await?;
    write(&upstream, many(0..size), operator).await?;

    // Its own for each size: they may share a filesystem.
    let replica = Seed::new(size as u64);
    let branch = served.joined(&replica, (&session, &peer)).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    stack
        .transaction()
        .integrate(noted(["ours".into()]))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    write(&upstream, noted(["theirs".into()]), operator).await?;

    env.reset();
    let sync = stack.sync(Download::MinimalRanges).perform(&env);
    let (synced, rounds) = env.rounds(Order::Together, sync).await;
    synced?;
    let (blocks, _) = env.fetched_blocks();
    let took = (blocks, rounds.len());
    assert_eq!(read(&stack, &env).await?, size + 2, "{size} notes");
    Ok(took)
}

/// How many notes a read of the layer finds.
async fn read<S: PeerSpace>(stack: &Stack, env: &Counting<Peer<S, Session>>) -> Result<usize> {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>()?))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(notes())));
    let claims: Vec<Claim> = stack.query().select(query).perform(env).try_vec().await?;
    Ok(claims.len())
}

/// The sizes a layer is merged at: about 1, 3 and 20 blocks an ordering.
const SIZES: [usize; 3] = [60, 200, 2_000];

/// A sync whose layer both sides moved fetches the blocks where theirs
/// differs from ours, a path or two, however much the layer holds: one that
/// reads the whole of theirs fetches 73 blocks of the largest, in 7 trips.
/// Where the paths part goes by the keys the replica was given, which gives
/// a block to or fro.
async fn cost_of_syncs<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let mut took = Vec::new();
    for size in SIZES {
        took.push(sync_over(size, peers().await?).await?);
    }
    assert!(
        took.iter()
            .all(|(blocks, trips)| *blocks <= 5 && *trips <= 4),
        "blocks and round trips at {SIZES:?} notes: {took:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_layer_by_the_blocks_that_differ() -> Result<()> {
    cost_of_syncs(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_merges_a_layer_by_the_blocks_that_differ` pins the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_a_layer_by_the_blocks_that_differ_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    cost_of_syncs(|| filesystem_session_with_peer(root.path())).await
}

/// The round trips of a cold replica's first four syncs over `count` layers
/// of 60 notes, where both sides wrote over another held note of each layer
/// before every one.
///
/// Every key and name is seeded, so the trees are the same in every run: how
/// often a sync waits goes by which leaves their keys fall in. With this
/// reader what it wrote and the upstream's context lie in leaves apart, in
/// the last sync over ten layers.
async fn trips_over(count: usize) -> Result<Vec<usize>> {
    let seed = Seed::new(1655);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    let layers = (0..count)
        .map(|at| Ok(format!("memory:notes-{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let mut declared = upstream.transaction();
    for layer in &layers {
        declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    declared.commit().publish().perform(operator).await?;
    upstream.refresh(operator).await?;
    let each = |ids: Range<usize>, end: &str| {
        let mut changes = Changes::new();
        for layer in &layers {
            for id in ids.clone() {
                AttributeStatement {
                    the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
                    of: format!("doc:held-{id}").parse().unwrap(),
                    is: Value::String(format!("{id:0>400}{end}")),
                    cardinality: Some(Cardinality::One),
                }
                .at(layer.clone())
                .assert(&mut changes);
            }
        }
        changes
    };
    write(&upstream, each(0..60, ""), operator).await?;

    let reader = Seed::new(10_183);
    let (session, peer) = reader.session_with_peer().await;
    let branch = served.joined(&reader, (&session, &peer)).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    let mut took = Vec::new();
    for round in 0..4 {
        let (ours, theirs) = ((round * 17 + 5) % 60, (round * 23 + 41) % 60);
        stack
            .transaction()
            .integrate(each(ours..ours + 1, "ours"))
            .commit()
            .publish()
            .perform(&env)
            .await?;
        upstream
            .pull(Download::Everything)
            .perform(operator)
            .await?;
        let other = upstream.stack().perform(operator).await?;
        other.sync(Download::Everything).perform(operator).await?;
        write(&upstream, each(theirs..theirs + 1, "theirs"), operator).await?;
        env.reset();
        let sync = stack.sync(Download::MinimalRanges).perform(&env);
        let (synced, rounds) = env.rounds(Order::Together, sync).await;
        synced?;
        took.push(rounds.len());
    }
    Ok(took)
}

async fn zz_over(count: usize, reader: Option<u64>, order: Order, serving: u64) -> Result<Vec<Vec<usize>>> {
    let seed = Seed::new(serving);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    let layers = (0..count)
        .map(|at| Ok(format!("memory:notes-{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let mut declared = upstream.transaction();
    for layer in &layers {
        declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    declared.commit().publish().perform(operator).await?;
    upstream.refresh(operator).await?;
    let each = |ids: Range<usize>, end: &str| {
        let mut changes = Changes::new();
        for layer in &layers {
            for id in ids.clone() {
                AttributeStatement {
                    the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
                    of: format!("doc:held-{id}").parse().unwrap(),
                    is: Value::String(format!("{id:0>400}{end}")),
                    cardinality: Some(Cardinality::One),
                }
                .at(layer.clone())
                .assert(&mut changes);
            }
        }
        changes
    };
    write(&upstream, each(0..60, ""), operator).await?;

    let (session, peer) = match reader { Some(seed) => Seed::new(10_000 + seed).session_with_peer().await, None => test_session_with_peer().await };
    let branch = served.joined(&Seed::new(10_000 + reader.unwrap_or(0)), (&session, &peer)).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    let mut took = Vec::new();
    for round in 0..4 {
        let (ours, theirs) = ((round * 17 + 5) % 60, (round * 23 + 41) % 60);
        stack
            .transaction()
            .integrate(each(ours..ours + 1, "ours"))
            .commit()
            .publish()
            .perform(&env)
            .await?;
        upstream
            .pull(Download::Everything)
            .perform(operator)
            .await?;
        let other = upstream.stack().perform(operator).await?;
        other.sync(Download::Everything).perform(operator).await?;
        write(&upstream, each(theirs..theirs + 1, "theirs"), operator).await?;
        env.reset();
        let roots = [&upstream, &branch].map(|it| it.revision().map(|it| Blake3Hash::from(*it.tree.hash()).to_string()).unwrap_or_default());
        let sync = stack.sync(Download::MinimalRanges).perform(&env);
        let (synced, rounds) = env.rounds(order, sync).await;
        synced?;
        let mut blocks = env.fetched().into_iter().map(|it| (Blake3Hash::hash(&it).to_string(), it.len())).collect::<Vec<_>>().into_iter();
        let named: Vec<Vec<String>> = rounds.iter().map(|n| blocks.by_ref().take(*n).map(|(hash, len)| format!("{}:{len}", &hash[..8])).collect()).collect();
        let mut kinds = Vec::new();
        for (at, block) in env.fetched().into_iter().enumerate().take(6) {
            use dialog_search_tree::NodeBody;
            let hash = Blake3Hash::hash(&block);
            let read = dialog_search_tree::nodes::Read::<dialog_corpus::tree::CorpusNode>::new(branch.subject(), hash.clone());
            let node: Option<dialog_corpus::tree::CorpusNode> = read.perform(&env).await.ok().flatten();
            kinds.push(match node {
                Some(node) => match node.body() {
                    NodeBody::Index(index) => format!("{at}:{} index {} links {}", &hash.to_string()[7..13], index.links()?.len(), block.len()),
                    _ => format!("{at}:{} leaf {}", &hash.to_string()[7..13], block.len()),
                },
                None => format!("{at}: other {}", block.len()),
            });
        }
        let heights = [crate::helpers::levels(&upstream, operator).await.unwrap_or(0), crate::helpers::levels(&branch, &env).await.unwrap_or(0)];
        println!("ZK|{round}|{heights:?}|{:?}|{kinds:?}", rounds);
        println!("ZN|{round}|{roots:?}|{named:?}");
        took.push(rounds);
    }
    Ok(took)
}


#[tokio::test]
async fn zz_layers() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let order = Order::ALL[get("ZO", 0) as usize];
    let count = get("ZC", 10) as usize;
    for seed in get("ZF", 0)..get("ZT", 10) {
        for again in 0..get("ZR", 1) {
            let reader = (get("ZFREE", 0) == 0).then_some(seed);
            let took = zz_over(count, reader, order, get("ZS", 1655)).await?;
            println!("ZL|{order:?}|{count}|{seed}|{again}|{:?}|{took:?}", took.iter().map(Vec::len).collect::<Vec<_>>());
        }
    }
    Ok(())
}

/// Layers that each lack a block their merge reads are waited for together: a
/// sync takes 3 round trips at first and 2 later, 4 where its blocks part so,
/// with one layer as with ten. Merged one after another, ten layers took 12 at
/// the first. With what the reader wrote asked for only once the upstream's
/// context is known, the last sync over ten takes 5.
#[dialog_common::test]
async fn it_waits_for_the_merges_of_all_layers_at_once() -> Result<()> {
    let mut took = Vec::new();
    for count in [1, 3, 10] {
        took.push(trips_over(count).await?);
    }
    assert!(
        took.iter().flatten().all(|trips| *trips <= 4),
        "round trips of each sync over 1, 3 and 10 layers: {took:?}"
    );
    Ok(())
}

/// The two revisions of a merge, each by the root of its tree and its
/// context.
type Sides = [(Blake3Hash, Arc<Context>); 2];

/// What merging `theirs` into `ours` fetches on a replica that holds
/// neither, or the root of `ours` alone (`rooted`): the root it leaves, the
/// blocks and the round trips. `whole` merges as from the empty tree.
async fn merge_cold(
    served: &Served,
    [(ours, own), (theirs, _)]: &Sides,
    whole: bool,
    rooted: bool,
) -> Result<(Blake3Hash, (u64, usize))> {
    let (session, peer) = test_session_with_peer().await;
    let seed = Seed::new(1655);
    let replica = served.joined(&seed, (&session, &peer)).await?;
    let env = Counting::new(session);
    let subject = replica.subject();
    let [ours, theirs] = [ours, theirs].map(|root| Index::at(subject.clone(), root.clone()));
    let nothing = whole.then(|| Index::empty_in(subject.clone()));
    if rooted {
        let store = erased(&env);
        ours.format_manifest(&store, &ArchiveDelta::zero()).await?;
        env.reset();
    }
    let merging = integrate::<CommitError>(
        (nothing.as_ref(), &theirs, ours),
        own.clone(),
        false,
        None,
        ArchiveScope::new(subject),
        erased(&env),
    );
    let (merged, rounds) = env.rounds(Order::Together, merging).await;
    let merged = merged?;
    let took = (env.fetched_blocks().0, rounds.len());
    Ok((merged.merged.root().clone(), took))
}

/// The two sides of a merge as [`merge_cold`] takes them.
async fn sides_of(served: &Served, branches: [&Branch; 2]) -> Result<Sides> {
    let subject = Subject::from(served.repository.did());
    let mut sides = Vec::new();
    for branch in branches {
        let revision = branch.revision().context("a head")?;
        let contexts = ContextCache::default();
        sides.push((
            Blake3Hash::from(*revision.tree.hash()),
            context_of(&revision, &contexts, &subject, erased(&served.operator))
                .await?
                .context,
        ));
    }
    sides.try_into().ok().context("two sides")
}

/// Where both sides wrote over notes that lie apart, the nodes their writes
/// reach are asked for together: the merge takes no more trips than one that
/// reads theirs whole. A small commit stays in buffers near the root, so the
/// nodes it reaches are the same in both trees, and each side that reads one
/// has to ask for it: ours, which this replica holds in part, looks for it
/// here alone, and theirs is fetched.
#[dialog_common::test]
async fn it_waits_no_longer_where_the_sides_wrote_apart() -> Result<()> {
    let mut took = Vec::new();
    for size in SIZES {
        for writes in [1, 5, 20] {
            let seed = Seed::new(1578);
            let _entropy: entropy::Seeded = seed.entropy();
            let served = Served::new(&seed).await?;
            let operator = &served.operator;
            let (one, other) = (served.branch("main").await?, served.branch("other").await?);
            commit(&one, plain(0..size), operator).await?;
            other
                .pull(Download::MinimalRanges)
                .from(&one)
                .perform(operator)
                .await?;
            other.refresh(operator).await?;
            let apart = |from: usize| (0..writes).map(move |at| (from + at * 97) % size);
            commit(&one, saying(apart(3), "one"), operator).await?;
            commit(&other, saying(apart(41), "other"), operator).await?;

            let sides = sides_of(&served, [&one, &other]).await?;
            let (before, whole) = merge_cold(&served, &sides, true, true).await?;
            let (after, differing) = merge_cold(&served, &sides, false, true).await?;
            assert_eq!(before, after, "{size} notes, {writes} written: the tree");
            took.push((size, writes, whole, differing));
        }
    }
    assert!(
        took.iter()
            .all(|(_, _, whole, differing)| differing.0 <= whole.0 && differing.1 <= whole.1),
        "notes, written, whole and differing (blocks, trips): {took:?}"
    );
    Ok(())
}

/// Where our side holds much that theirs lacks and this replica never
/// fetched it, none of that is fetched to compare the sides: the merge
/// takes no more blocks and no more trips than one that reads theirs whole,
/// and leaves the same tree. The other way round it takes no more either.
#[dialog_common::test]
async fn it_fetches_nothing_more_where_one_side_holds_much_more() -> Result<()> {
    let mut dearer = Vec::new();
    for few in [1, 20, 200] {
        for size in SIZES {
            let seed = Seed::new(1578);
            let _entropy: entropy::Seeded = seed.entropy();
            let served = Served::new(&seed).await?;
            let operator = &served.operator;
            let (small, large) = (served.branch("main").await?, served.branch("large").await?);
            commit(&small, plain(0..few), operator).await?;
            large
                .pull(Download::MinimalRanges)
                .from(&small)
                .perform(operator)
                .await?;
            large.refresh(operator).await?;
            commit(&large, plain(few..few + size), operator).await?;
            commit(&small, plain(few + size..few + size + 1), operator).await?;

            let sides = sides_of(&served, [&large, &small]).await?;
            for held in ["ours", "theirs"] {
                let sides: Sides = match held {
                    "ours" => [sides[0].clone(), sides[1].clone()],
                    _ => [sides[1].clone(), sides[0].clone()],
                };
                let (before, whole) = merge_cold(&served, &sides, true, false).await?;
                let (after, took) = merge_cold(&served, &sides, false, false).await?;
                assert_eq!(
                    before, after,
                    "{few} notes, {size} more on {held}: the tree"
                );
                if took.0 > whole.0 || took.1 > whole.1 {
                    dearer.push((few, size, held, whole, took));
                }
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:?}");
    Ok(())
}

/// Another replica publishes while this one syncs, wherever in the sync it
/// does so: the sync brings what it published, or fails with
/// [`PushError::NonFastForward`] and leaves the remote at what the other
/// published. The next sync lands, and neither write is lost. The push asks
/// nobody where the remote stands, since the pull just did, so it is the
/// remote that refuses it.
#[dialog_common::test]
async fn it_loses_no_write_that_lands_upstream_during_a_sync() -> Result<()> {
    let (mut refused, mut landed) = (0, 0);
    for at in (1..).step_by(4) {
        let seed = Seed::new(1578);
        let _entropy: entropy::Seeded = seed.entropy();
        let served = Served::new(&seed).await?;
        let (upstream, operator) = (served.branch("main").await?, &served.operator);
        upstream
            .transaction()
            .assert(LayerDeclaration::new(notes(), LayerType::Branch))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        upstream.refresh(operator).await?;
        write(&upstream, many(0..60), operator).await?;

        let (session, peer) = test_session_with_peer().await;
        let branch = served.joined(&seed, (&session, &peer)).await?;
        branch
            .pull(Download::MinimalRanges)
            .perform(&session)
            .await?;
        let stack = branch.stack().perform(&session).await?;
        stack
            .transaction()
            .integrate(noted(["ours".into()]))
            .commit()
            .publish()
            .perform(&session)
            .await?;
        write(&upstream, noted(["theirs".into()]), operator).await?;

        let env = Interposing::new(session.clone());
        let (racing, writer) = (upstream.clone(), operator.clone());
        let racing = async move {
            let wrote = write(&racing, noted(["racing".into()]), &writer).await;
            let Err(refused) = wrote else { return };
            // The sync landed while this was on its way to the remote.
            assert!(
                matches!(
                    refused.downcast_ref(),
                    Some(PushError::NonFastForward { .. })
                ),
                "{refused:?}"
            );
            let stack = racing.stack().perform(&writer).await.expect("the layers");
            stack
                .sync(Download::MinimalRanges)
                .perform(&writer)
                .await
                .expect("the other replica publishes");
        }
        .shared();
        let under = racing.clone();
        env.under(Under::NodeRead, at, move |_| Box::pin(under));
        let synced = stack.sync(Download::MinimalRanges).perform(&env).await;
        if !env.fired() {
            break;
        }
        // The sync may give up the read this began under, a read ahead of a
        // merge that has ended. The other replica's write goes on.
        println!("ZR|{at}|written by the end of the sync: {}|{synced:?}", racing.peek().is_some());
        racing.await;
        match synced {
            Ok(()) => landed += 1,
            Err(SyncError::Push(PushError::NonFastForward { .. })) => {
                refused += 1;
                let tracked = served
                    .remote
                    .branch("main")
                    .open()
                    .perform(operator)
                    .await?;
                tracked.fetch().perform(operator).await?;
                assert_eq!(
                    tracked.revision(),
                    upstream.revision(),
                    "read {at}: the remote stands where the other replica left it"
                );
            }
            Err(error) => panic!("read {at}: {error:?}"),
        }
        stack
            .sync(Download::MinimalRanges)
            .perform(&session)
            .await?;
        let env = Counting::new(session);
        assert_eq!(read(&stack, &env).await?, 63, "read {at}: every note");
    }
    assert!(
        refused > 0 && landed > 0,
        "the write lands before the pull asks and after: {refused} refused, {landed} landed"
    );
    Ok(())
}

/// An upstream that got our head by another way: what is asked for ahead is
/// not used, since its tree is adopted by root.
#[tokio::test]
async fn zz_unused() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    for at in get("ZF", 0)..get("ZT", 10) {
        for wrote in [1usize, 10, 50] {
            let seed = Seed::new(1655);
            let _entropy: entropy::Seeded = seed.entropy();
            let served = Served::new(&seed).await?;
            let operator = &served.operator;
            let main = served.branch("main").await?;
            commit(&main, plain(0..2_000), operator).await?;
            let other = served.branch("other").await?;
            other.pull(Download::Everything).from(&main).perform(operator).await?;
            other.push().perform(operator).await?;

            let reader = Seed::new(10_000 + at);
            let (session, peer) = reader.session_with_peer().await;
            let branch = served.joined(&reader, (&session, &peer)).await?;
            let did = served.repository.did();
            let origin = connect("second", served.address.clone(), did, &session).await?;
            let tracked = origin.branch("other").open().perform(&session).await?;
            let env = Counting::new(session);
            branch.pull(Download::MinimalRanges).perform(&env).await?;
            branch.pull(Download::MinimalRanges).from(&tracked).perform(&env).await?;
            for id in 0..wrote {
                branch.transaction().integrate(saying([(id * 37) % 2_000], "ours")).commit().publish().perform(&env).await?;
            }
            branch.push().perform(&env).await?;
            main.pull(Download::Everything).perform(operator).await?;
            other.pull(Download::Everything).from(&main).perform(operator).await?;
            commit(&other, saying([1_999], "theirs"), operator).await?;
            env.reset();
            let pull = branch.pull(Download::MinimalRanges).from(&tracked).perform(&env);
            let (pulled, rounds) = env.rounds(Order::Together, pull).await;
            pulled?;
            let adopted = branch.revision().map(|it| it.version()) == other.revision().map(|it| it.version());
            let bytes: usize = env.fetched().iter().map(|it| it.len()).sum();
            println!("ZU|{at}|{wrote}|adopted {adopted}|{rounds:?}|{bytes}");
        }
    }
    Ok(())
}
/// What a pull takes whose upstream holds our one commit already (`taken`),
/// another replica having taken it from elsewhere and written on.
async fn zt_pull(size: usize, ours: usize, theirs: usize, commits: usize, key: u64, taken: bool) -> Result<(Vec<usize>, u64, String)> {
    let seed = Seed::new(2238);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    commit(&upstream, plain(0..size), operator).await?;
    let keys = Seed::new(key);
    let (session, peer) = keys.session_with_peer().await;
    let branch = served.joined(&session, &peer, &keys).await?;
    let origin = connect("again", served.address.clone(), served.repository.did(), &session).await?;
    let side = origin.branch("side").open().perform(&session).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    branch.refresh(&env).await?;
    branch.transaction().integrate(saying((0..ours).map(|at| (at * 97) % size), "ours")).commit().publish().perform(&env).await?;
    branch.refresh(&env).await?;
    if taken {
        branch.push().to(&side).perform(&env).await?.context("push")?;
        let there = served.branch("side").await?;
        there.pull(Download::Everything).perform(operator).await?;
        there.refresh(operator).await?;
        upstream.pull(Download::Everything).from(&there).perform(operator).await?;
        upstream.refresh(operator).await?;
    }
    for at in 0..commits { commit(&upstream, saying((0..theirs).map(|it| (it * 97 + at) % size), "theirs"), operator).await?; }
    env.reset();
    let pull = branch.pull(Download::MinimalRanges).perform(&env);
    let (pulled, rounds) = env.rounds(Order::Together, pull).await;
    pulled?;
    branch.refresh(&env).await?;
    let head = branch.revision().context("a head")?;
    Ok((rounds, env.fetched_blocks().0, format!("{} {}", head.tree, head.version() == upstream.revision().context("a head")?.version())))
}

fn zt_copy(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let there = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() { zt_copy(&entry.path(), &there) } else { std::fs::copy(entry.path(), there).unwrap(); }
    }
}

/// The upstream put back to before the sync base (a backup restored), and
/// written on from there.
async fn zt_back(size: usize, ours: usize, theirs: usize, commits: usize, key: u64) -> Result<(Vec<usize>, u64, String)> {
    let seed = Seed::new(2238);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let dir = std::fs::read_dir(std::env::temp_dir())?.filter_map(Result::ok).filter(|it| it.file_name().to_string_lossy().starts_with("cold-layer"))
        .max_by_key(|it| it.metadata().unwrap().created().unwrap()).context("the served directory")?.path();
    let kept = std::env::temp_dir().join("zt-kept");
    let _ = std::fs::remove_dir_all(&kept);
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    commit(&upstream, plain(0..size / 2), operator).await?;
    let old = upstream.revision().context("old")?;
    zt_copy(&dir, &kept);
    commit(&upstream, plain(size / 2..size), operator).await?;
    let keys = Seed::new(key);
    let (session, peer) = keys.session_with_peer().await;
    let branch = served.joined(&session, &peer, &keys).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    branch.refresh(&env).await?;
    branch.transaction().integrate(saying((0..ours).map(|at| (at * 97) % size), "ours")).commit().publish().perform(&env).await?;
    branch.refresh(&env).await?;
    zt_copy(&kept, &dir);
    let late = served.repository.branch("late").open().perform(operator).await?;
    let main = served.remote.branch("main").open().perform(operator).await?;
    late.set_upstream(main).perform(operator).await?;
    late.pull(Download::Everything).perform(operator).await?;
    late.refresh(operator).await?;
    anyhow::ensure!(late.revision().context("late")?.version() == old.version(), "the upstream went back");
    for at in 0..commits { commit(&late, saying((0..theirs).map(|it| (it * 97 + at) % size), "theirs"), operator).await?; }
    env.reset();
    let pull = branch.pull(Download::MinimalRanges).perform(&env);
    let (pulled, rounds) = env.rounds(Order::Together, pull).await;
    let said = match pulled { Ok(it) => it.is_some().to_string(), Err(e) => format!("ERR {e}") };
    branch.refresh(&env).await?;
    Ok((rounds, env.fetched_blocks().0, format!("{} {said}", branch.revision().context("a head")?.tree)))
}

#[dialog_common::test]
async fn zt_taken() -> Result<()> {
    for size in [600, 6_000] { for ours in [1, 20, 300] { for theirs in [1, 20, 300] { for commits in [0, 1, 5, 40] { for key in [7, 8] {
        let (rounds, blocks, head) = zt_back(size, ours, theirs, commits, key).await?;
        println!("ZT back {size} {ours} {theirs} {commits} {key} | {} {blocks} {rounds:?} | {head}", rounds.len());
    } } } } }
    for taken in [true, false] { for size in [600, 6_000] { for ours in [1, 20, 300] { for theirs in [1, 20, 300] { for commits in [1, 5, 40] { for key in [7, 8] {
        let (rounds, blocks, head) = zt_pull(size, ours, theirs, commits, key, taken).await?;
        println!("ZT {taken} {size} {ours} {theirs} {commits} {key} | {} {blocks} {rounds:?} | {head}", rounds.len());
    } } } } } }
    Ok(())
}
