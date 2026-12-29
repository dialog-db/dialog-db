//! What a sync fetches to merge a durable layer that both sides moved goes
//! by what they wrote, whatever the layer holds.

use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash;
use dialog_common::helpers::entropy;
use dialog_corpus::history::{Context, ContextCache, Edition, Origin, Watermark};
use dialog_corpus::tree::CorpusExt as _;
use dialog_corpus::{ArchiveDelta, Index, context_entry};
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::authority::Attest;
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

use super::merge_history_tests::notes;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Interposing, Order, Under, connect};
use crate::stack::durable::context_of;
use crate::{
    Branch, CommitError, ConnectedReplica, Download, LayerDeclaration, LayerType, PushError,
    Repository, RepositoryExt as _, SiteAddress, Stack, SyncError, TreeReference, erased,
    integrate, persist,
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
    /// tracks the remote's and holds nothing. Its space has the key `seed`
    /// gives it: opened by a new name alone it would draw one, and what it
    /// commits would fall into other blocks from run to run.
    async fn joined<S: PeerSpace>(
        &self,
        session: &Peer<S, Session>,
        peer: &Peer<S>,
        seed: &Seed,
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

    // A key for each size, as the replicas may share a directory.
    let keys = Seed::new(size as u64);
    let branch = served.joined(&session, &peer, &keys).await?;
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
/// before every one. The blocks each trip asked for, by the keys `keys` gives
/// the replica, which say how its tree falls into blocks.
async fn trips_over(count: usize, keys: u64) -> Result<Vec<Vec<usize>>> {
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

    let keys = Seed::new(keys);
    let (session, peer) = keys.session_with_peer().await;
    let branch = served.joined(&session, &peer, &keys).await?;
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
        took.push(rounds);
    }
    Ok(took)
}

/// Layers that each lack a block their merge reads are waited for together: a
/// sync takes 3 round trips at first, and 2 or 3 later, with one layer as with
/// ten. Merged one after another, ten layers took 12 at the first.
///
/// The primary is merged first, and where its tree falls into several blocks
/// that asks for two of them one after another, the root and then the rest.
/// With the keys of 12 and 15 it does, and asked for three, one alone each
/// time, while the leaf the merge writes to waited for the other side's
/// context (#2238).
#[dialog_common::test]
async fn it_waits_for_the_merges_of_all_layers_at_once() -> Result<()> {
    let mut parted = 0;
    for count in [1, 3, 10] {
        for keys in [1, 12, 15] {
            let took = trips_over(count, keys).await?;
            assert!(
                took.iter().all(|trips| trips.len() <= 3),
                "blocks each trip of each sync asked for, {count} layers, keys {keys}: {took:?}"
            );
            parted += took.iter().filter(|trips| trips[1..] == [2, count]).count();
        }
    }
    assert!(parted > 0, "some primary falls into several blocks");
    Ok(())
}

/// The blocks each trip asked for of a pull that merges: a replica that holds
/// nothing pulls `size` notes, commits `ours` times and pulls again, after the
/// upstream committed once more.
async fn trips_of_a_merge(size: usize, ours: usize) -> Result<Vec<usize>> {
    let seed = Seed::new(2238);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    commit(&upstream, plain(0..size), operator).await?;

    let keys = Seed::new(7);
    let (session, peer) = keys.session_with_peer().await;
    let branch = served.joined(&session, &peer, &keys).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    for at in 0..ours {
        branch
            .transaction()
            .integrate(saying([5 + 7 * at], "ours"))
            .commit()
            .publish()
            .perform(&env)
            .await?;
        branch.refresh(&env).await?;
    }
    commit(&upstream, saying([size / 2], "theirs"), operator).await?;
    env.reset();
    let pull = branch.pull(Download::MinimalRanges).perform(&env);
    let (pulled, rounds) = env.rounds(Order::Together, pull).await;
    pulled?;
    Ok(rounds)
}

/// A pull of one branch waits no longer for what it reads ahead of its merge.
/// The upstream's context comes with the root here, so there is no trip to
/// save, and what is read ahead has to be asked for as the merge asks: the
/// two parts of the change beside each other. One after the other, 600 notes
/// took four trips and 4,000 took three (#2238).
#[dialog_common::test]
async fn it_waits_no_longer_for_what_it_reads_ahead_of_a_merge() -> Result<()> {
    for (size, ours, expected) in [
        (60, 1, vec![1]),
        (600, 1, vec![1, 2, 2]),
        (4_000, 1, vec![1, 2]),
        (600, 3, vec![1, 4]),
    ] {
        let took = trips_of_a_merge(size, ours).await?;
        assert_eq!(took, expected, "{size} notes, {ours} commits of ours");
    }
    Ok(())
}

/// The two revisions of a merge, each by the root of its tree and its
/// context.
type Sides = [(Blake3Hash, Arc<Context>); 2];

/// The blocks each trip asked for of a pull by a replica of 6,000 notes that
/// wrote over 20 of them in one commit, after the upstream wrote over 300 in
/// each of five. With `taken` the upstream holds the replica's commit as well,
/// which the replica does not know: another took it from a second branch.
async fn trips_beside_a_commit(taken: bool) -> Result<Vec<usize>> {
    let seed = Seed::new(2238);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    commit(&upstream, plain(0..6_000), operator).await?;

    let keys = Seed::new(7);
    let (session, peer) = keys.session_with_peer().await;
    let branch = served.joined(&session, &peer, &keys).await?;
    let did = served.repository.did();
    let origin = connect("again", served.address.clone(), did, &session).await?;
    let side = origin.branch("side").open().perform(&session).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    branch.refresh(&env).await?;
    branch
        .transaction()
        .integrate(saying((0..20).map(|at| at * 97), "ours"))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    branch.refresh(&env).await?;
    if taken {
        let pushed = branch.push().to(&side).perform(&env).await?;
        pushed.context("the side branch takes the commit")?;
        let there = served.branch("side").await?;
        there.pull(Download::Everything).perform(operator).await?;
        there.refresh(operator).await?;
        let pull = upstream.pull(Download::Everything).from(&there);
        pull.perform(operator).await?;
        upstream.refresh(operator).await?;
    }
    for at in 0..5 {
        let theirs = (0..300).map(|it| (it * 97 + at) % 6_000);
        commit(&upstream, saying(theirs, "theirs"), operator).await?;
    }
    env.reset();
    let pull = branch.pull(Download::MinimalRanges).perform(&env);
    let (pulled, rounds) = env.rounds(Order::Together, pull).await;
    pulled?;
    Ok(rounds)
}

/// A pull reads what its one commit lands in beside the upstream's context,
/// also where the upstream holds that commit already and the merge does not
/// replay it. Both take a trip less than the six they took. The second asks
/// for five blocks more than the 66 it did (#2238).
#[dialog_common::test]
async fn it_waits_no_longer_where_the_upstream_holds_the_commit() -> Result<()> {
    for taken in [false, true] {
        let took = trips_beside_a_commit(taken).await?;
        assert_eq!(took.len(), 5, "taken {taken}: {took:?}");
        assert!(took.iter().sum::<usize>() <= 71, "taken {taken}: {took:?}");
    }
    Ok(())
}

/// The blocks each trip asked for of a pull by a replica of 6,000 notes that
/// wrote over one of them, after the upstream was put back to its first 3,000
/// and one more was written over there.
async fn trips_from_an_upstream_put_back(keys: u64) -> Result<Vec<usize>> {
    let seed = Seed::new(2238);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    commit(&upstream, plain(0..3_000), operator).await?;
    let first = upstream.revision().context("a head")?;
    commit(&upstream, plain(3_000..6_000), operator).await?;

    let keys = Seed::new(keys);
    let (session, peer) = keys.session_with_peer().await;
    let branch = served.joined(&session, &peer, &keys).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    branch.refresh(&env).await?;
    branch
        .transaction()
        .integrate(saying([0], "ours"))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    branch.refresh(&env).await?;

    let main = served.remote.branch("main").open().perform(operator);
    let main = main.await?;
    main.fetch().perform(operator).await?;
    main.publish(first.clone()).perform(operator).await?;
    let late = served.repository.branch("late").open();
    let late = late.perform(operator).await?;
    let main = served.remote.branch("main").open().perform(operator);
    late.set_upstream(main.await?).perform(operator).await?;
    late.pull(Download::Everything).perform(operator).await?;
    late.refresh(operator).await?;
    let back = late.revision().context("a head")?;
    assert_eq!(back.version(), first.version(), "the upstream went back");
    commit(&late, saying([0], "theirs"), operator).await?;

    env.reset();
    let pull = branch.pull(Download::MinimalRanges).perform(&env);
    let (pulled, rounds) = env.rounds(Order::Together, pull).await;
    pulled?;
    Ok(rounds)
}

/// An upstream put back to before the sync base does not hold the base, so
/// nothing is replayed onto it, and a pull that waited for what it read ahead
/// took up to two trips more than the five it takes without (#2238).
#[dialog_common::test]
async fn it_waits_no_longer_for_an_upstream_that_was_put_back() -> Result<()> {
    for keys in [7, 8] {
        let took = trips_from_an_upstream_put_back(keys).await?;
        assert!(took.len() <= 5, "keys {keys}: {took:?}");
    }
    Ok(())
}

/// Commit `changes` to `branch` and push a head of it whose context no head
/// writes, as a peer can: an entry of it says more revisions than its edition
/// leaves room for.
async fn commit_malformed<S: PeerSpace>(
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
    let store = erased(operator);
    let mut head = branch.revision().context("a head")?;
    let tree = Index::at(branch.subject(), Blake3Hash::from(*head.tree.hash()));
    let watermark = Watermark {
        edition: Edition::new(3),
        count: 9,
    };
    let (key, entry) = context_entry(&Origin::from([0xEE; 32]), &watermark);
    let mut edited = tree.edit().insert(key, entry, &store).await?;
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    persist(&branch.subject(), &mut delta, operator).await?;
    head.tree = TreeReference::from(*edited.root().as_bytes());
    head.signature = Attest::new(head.payload()).perform(operator).await?;
    let reset = branch.reset(head);
    reset.perform_unchecked(operator).await?;
    branch.refresh(operator).await?;
    branch.push().perform(operator).await?.context("push")?;
    Ok(())
}

/// The blocks each round trip of a pull brings, of a replica that wrote over
/// one of 3,000 notes, while the upstream wrote `commits` times. Its head is
/// malformed: before the replica took it and wrote on (`adopted`), or after.
async fn trips_from_a_malformed_upstream(commits: usize, adopted: bool) -> Result<Vec<usize>> {
    let seed = Seed::new(2238);
    let _entropy: entropy::Seeded = seed.entropy();
    let served = Served::new(&seed).await?;
    let (upstream, operator) = (served.branch("main").await?, &served.operator);
    match adopted {
        true => commit_malformed(&upstream, plain(0..3_000), operator).await?,
        false => commit(&upstream, plain(0..3_000), operator).await?,
    }
    let keys = Seed::new(7);
    let (session, peer) = keys.session_with_peer().await;
    let branch = served.joined(&session, &peer, &keys).await?;
    let env = Counting::new(session);
    branch.pull(Download::MinimalRanges).perform(&env).await?;
    branch.refresh(&env).await?;
    branch
        .transaction()
        .integrate(saying([0], "ours"))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    branch.refresh(&env).await?;
    for at in 1..=commits {
        let theirs = saying([at], "theirs");
        match at == commits && !adopted {
            true => commit_malformed(&upstream, theirs, operator).await?,
            false => commit(&upstream, theirs, operator).await?,
        }
    }

    env.reset();
    let pull = branch.pull(Download::MinimalRanges).perform(&env);
    let (pulled, rounds) = env.rounds(Order::Together, pull).await;
    pulled?.context("the pull merges")?;
    assert_eq!(branch.heads_set_aside(), vec![], "it could be told");
    Ok(rounds)
}

/// A head whose context no head writes is mended before it is merged, so what
/// a pull reads ahead is of the tree before, and it does not wait for that.
/// Without reading ahead it takes 4 trips and 8, and 3 and 8 where the
/// replica is there already (#2238, #1864).
#[dialog_common::test]
async fn it_waits_no_longer_for_a_head_it_mends() -> Result<()> {
    for (commits, adopted, most) in [(1, false, 3), (40, false, 4), (1, true, 3), (40, true, 4)] {
        let took = trips_from_a_malformed_upstream(commits, adopted).await?;
        let case = format!("{commits} commits, adopted: {adopted}");
        assert!(took.len() <= most, "{case}: {took:?}");
    }
    Ok(())
}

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
    let replica = served.joined(&session, &peer, &Seed::new(7)).await?;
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
        let branch = served.joined(&session, &peer, &Seed::new(7)).await?;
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
        env.under(Under::NodeRead, at, move |_| {
            Box::pin(async move {
                write(&racing, noted(["racing".into()]), &writer)
                    .await
                    .expect("the other replica publishes");
            })
        });
        let synced = stack.sync(Download::MinimalRanges).perform(&env).await;
        if !env.fired() {
            break;
        }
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
