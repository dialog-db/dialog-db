//! Durable layers across replicas that keep separate stores.
//!
//! The replicas of `merge_history_tests` are branches of one repository:
//! every tree any of them mints is in the store all of them read, so a
//! claim one of them cannot read has to be forged. Here each replica is
//! a peer of its own, with a store of its own, and they meet only at a
//! remote: a claim a replica pulled and whose tree it has not fetched is
//! one it really cannot read while the remote is out of reach.
//!
//! Native only: the remote is a directory, which the filesystem remote
//! serves, and no remote a browser reaches is provisioned for these
//! tests. Nothing here runs on wasm. What the browser runs instead is
//! `merge_history_tests`, on the volatile provider alone, where the
//! replicas are branches of one store and a claim that does not read is
//! forged or its read failed by the env; it covers, of what is pinned
//! here:
//!
//! - a claim whose tree nothing holds, kept through the replica's own
//!   writes, a pull that follows its download past it, and a layer that
//!   stands at it when it is the newest
//!   (`it_keeps_a_claim_it_cannot_read_through_its_own_writes`,
//!   `it_follows_its_download_from_a_peer_whose_pointer_names_a_tree_no_replica_holds`,
//!   `it_stands_at_an_unreadable_claim_elected_over_a_readable_one`);
//! - a stack that opens with a claim it cannot fetch
//!   (`it_opens_offline_with_a_claim_it_cannot_fetch`);
//! - a failure of the replica's own store under a claim, which fails
//!   the open
//!   (`it_fails_to_open_when_its_own_storage_fails_under_a_claim`).
//!
//! No test covers these on wasm: a tree whose root a remote serves and
//! whose blocks under it no remote holds; a push carrying the trees its
//! head points at, and forwarded from the remote that holds them; a
//! layer whose only claim does not read; a pull in each download mode
//! of a head pointing at a tree no store holds; a newest claim not
//! fetched beside an older one that is; a sync that pulled some
//! upstreams and not others; a block held that
//! does not verify; a rule reading a range of a tree that does not read
//! through; a retraction from a tree that does not read through; a
//! delta pushed after a plain push; a write merging a claim that reads
//! again; and the wide property over separate stores. Each needs a remote apart from
//! the replica's store, or reads the remote's own holdings.

use std::collections::{BTreeSet, HashSet};
use std::env;
use std::fs::{self, create_dir_all};
use std::iter::once;
use std::ops::Range;
use std::path::Path;
use std::process;
use std::slice::from_ref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context as _, Result, anyhow};
use base58::ToBase58 as _;
use dialog_capability::Provider;
use dialog_capability::Subject;
use dialog_common::Blake3Hash;
use dialog_corpus::history::ContextCache;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{
    Cardinality, Changes, DialogCorpusError, Entity, Relation, Selector, Statement as _,
    Update as _, Value,
};
use dialog_effects::archive::prelude::*;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_network::Route as HydrationRoute;
use dialog_peer::helpers::Seed;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeQuery, InductiveRule, Term};
use dialog_remote_fs::FsAddress;
use dialog_search_tree::{DialogSearchTreeError, nodes};
use dialog_storage::DialogStorageError;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{NativeSpace, VolatileSpace};
use dialog_storage::resource::Resource as _;
use dialog_varsig::Did;
use futures_util::{StreamExt as _, stream};

use super::merge_history_tests::{
    Choices, noted, notes, nowhere, pointer_at_nothing, read, seeded_on_the_filesystem,
    stands_unread, titled, titles, unread_layer, unread_layer_at, unwritable_layer,
    unwritable_layer_at,
};
use crate::RemoteFallback;
use crate::helpers::{Failing, Fault, arrive, connect, reachable_blocks};
use crate::placement::{branch_revision_attr, branch_tree_attr, tree_value};
use crate::registry::{apply, pull};
use crate::schema::Replica;
use crate::stack::durable::{Pointed, context_of, elected, pointed};
use crate::{
    CommitError, ConnectedReplica, Download, LayerDeclaration, LayerType, PublishError, PullError,
    PushError, Repository, RepositoryExt as _, RepositoryMemoryExt as _, Resolved, Route,
    SiteAddress, Stack, SyncError, Tracking, TreeReference,
};

mod layer_rules_trips;
mod nested_value_tests;
#[cfg(not(target_arch = "wasm32"))]
mod power_cut_tests;
mod rewritten_fact_tests;
mod ring_tests;

/// One replica: a peer with a store of its own, its repository, and the
/// stack on the branch it syncs with the remote.
struct Apart<S: PeerSpace> {
    name: String,
    operator: Peer<S, Session>,
    /// The profile the replica's repository is opened under.
    profile: Did,
    repository: Repository,
    /// The remote every replica tracks.
    origin: ConnectedReplica,
    stack: Stack,
}

/// A peer nothing says how to reach: an upstream at it cannot be pulled.
const UNREACHABLE: &str = "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK";

impl<S: PeerSpace> Apart<S> {
    /// Pull the primary with the trees it points at, merge, and push.
    async fn sync(&self, download: Download) -> Result<()> {
        self.stack
            .sync(download)
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} syncs: {error}", self.name))
    }

    /// Pull the primary alone, fetching none of the trees it points at:
    /// the claims the pull brings name trees this replica does not hold.
    async fn pull(&self) -> Result<()> {
        self.stack
            .primary()
            .pull(Download::MinimalRanges)
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} pulls: {error}", self.name))?;
        self.stack.repoint(&self.operator).await?;
        Ok(())
    }

    /// Pull the primary alone, all of it, leaving the stack where it
    /// stood: the primary's own tree is held whole, so the claims read,
    /// and nothing reads what they name, so no block of the trees they
    /// point at is fetched. For a replica that loses the remote next.
    async fn pull_unfetched(&self) -> Result<()> {
        self.stack
            .primary()
            .pull(Download::Everything)
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} pulls: {error}", self.name))?;
        Ok(())
    }

    /// Fetch every block of the trees this replica stands at, the
    /// primary's and the one the layer reads, as a replica does that
    /// means to work with no remote. A replica that fetched only the
    /// ranges it queried cannot read the others once the remote is gone,
    /// whichever claims its primary holds.
    async fn whole(&self) -> Result<()> {
        let primary = self.stack.primary();
        if !matches!(primary.fallback(), RemoteFallback::Remote(_)) {
            return Err(anyhow!(
                "{} has no remote to download from: {:?}",
                self.name,
                primary.fallback()
            ));
        }
        primary
            .download(Download::Everything)
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} downloads its primary: {error}", self.name))?;
        if let Some(revision) = self.stack.pointed(&notes()) {
            primary
                .download(Download::Everything)
                .tree(notes(), revision.tree, None)
                .perform(&self.operator)
                .await
                .map_err(|error| anyhow!("{} downloads its layer: {error}", self.name))?;
        }
        Ok(())
    }

    /// Push the primary alone, with no sync of the stack: the push
    /// carries the trees its head newly points the layer at.
    async fn push(&self) -> Result<()> {
        self.stack
            .primary()
            .push()
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} pushes: {error}", self.name))?;
        Ok(())
    }

    /// [`push`](Self::push), where a push refused because the upstream
    /// moved since this replica pulled is not a failure.
    async fn push_unless_behind(&self, bare: bool) -> Result<()> {
        let push = self.stack.primary().push();
        let push = if bare { push.bare() } else { push };
        match push.perform(&self.operator).await {
            Ok(_) | Err(PushError::NonFastForward { .. }) => Ok(()),
            Err(error) => Err(anyhow!("{} pushes: {error}", self.name)),
        }
    }

    /// Publish the primary's head without the trees it points the layer
    /// at, as a peer of a release that did not carry them: the claims
    /// the head holds name trees the remote does not.
    async fn bare_push(&self) -> Result<()> {
        self.stack
            .primary()
            .push()
            .bare()
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} pushes its head alone: {error}", self.name))?;
        Ok(())
    }

    /// Whether the remote holds the tree block `block`.
    async fn upstream_holds(&self, block: &Blake3Hash) -> Result<bool> {
        Ok(self
            .origin
            .archive()
            .index()
            .get(*block.as_bytes())
            .perform(&self.operator)
            .await?
            .is_some())
    }

    /// Upload every block of the tree this replica's layer stands at,
    /// the root last: what a peer that published a head without its
    /// tree does when it uploads the tree at last.
    async fn upload_layer(&self) -> Result<()> {
        let Some(revision) = self.stack.pointed(&notes()) else {
            return Ok(());
        };
        if !self.upload_tree(&revision.tree).await? {
            return Err(anyhow!("{} does not hold its own layer", self.name));
        }
        Ok(())
    }

    /// Upload every block of `tree`, the root last, when this replica
    /// holds all of them: answers whether it did.
    async fn upload_tree(&self, tree: &TreeReference) -> Result<bool> {
        let root = Blake3Hash::from(*tree.hash());
        let Ok(blocks) = reachable_blocks(
            &self.operator,
            self.stack.primary().of(),
            once(root.clone()),
        )
        .await
        else {
            return Ok(false);
        };
        let under = blocks.iter().filter(|block| **block != root);
        let mut held = Vec::new();
        for block in under.chain(once(&root)) {
            let read = Provider::<nodes::Read<CorpusNode>>::execute(
                &self.operator,
                nodes::Read::new(self.stack.primary().subject(), block.clone()),
            )
            .await;
            match read {
                Ok(Some(node)) => held.push(node),
                _ => return Ok(false),
            }
        }
        for node in held {
            self.origin
                .archive()
                .index()
                .upload(stream::iter(once(Ok(node))))
                .perform(&self.operator)
                .await
                .map_err(|error| anyhow!("{} uploads a tree: {error}", self.name))?;
        }
        Ok(true)
    }

    /// Publish the primary's head as a replica of an earlier release
    /// pushed one after writing into the layer again: the head alone,
    /// and of the tree the layer stands at, the blocks the tree `over`
    /// does not hold, the root last, whether or not the remote holds
    /// `over`. When it does not, the remote holds the root of the tree
    /// the head points at and not every block under it.
    async fn delta_push(&self, over: &TreeReference) -> Result<()> {
        self.bare_push().await?;
        let Some(revision) = self.stack.pointed(&notes()) else {
            return Ok(());
        };
        let root = Blake3Hash::from(*revision.tree.hash());
        let subject = self.stack.primary().of();
        let shared = reachable_blocks(
            &self.operator,
            subject,
            once(Blake3Hash::from(*over.hash())),
        )
        .await?;
        let blocks = reachable_blocks(&self.operator, subject, once(root.clone())).await?;
        let under = blocks
            .iter()
            .filter(|block| **block != root && !shared.contains(*block));
        for block in under.chain(once(&root)) {
            let node = Provider::<nodes::Read<CorpusNode>>::execute(
                &self.operator,
                nodes::Read::new(self.stack.primary().subject(), block.clone()),
            )
            .await?
            .ok_or_else(|| anyhow!("{} does not hold {block} of its own layer", self.name))?;
            self.origin
                .archive()
                .index()
                .upload(stream::iter(once(Ok(node))))
                .perform(&self.operator)
                .await
                .map_err(|error| anyhow!("{} uploads its layer: {error}", self.name))?;
        }
        Ok(())
    }

    /// The pull edge from this replica's branch to the same branch at a
    /// peer nothing says how to reach, and the facts of that peer.
    fn unreachable_upstream(&self) -> Result<Changes> {
        let nowhere = Replica::new(UNREACHABLE.parse()?, self.repository.did());
        let target = nowhere.branch("main");
        let this = Replica::new(self.profile.clone(), self.repository.did()).branch("main");
        let mut changes = Changes::new();
        nowhere.assert(&mut changes);
        target.clone().assert(&mut changes);
        pull(&this, &target).assert(&mut changes);
        Ok(changes)
    }

    /// Track a second upstream, at a peer that cannot be reached: every
    /// pull from now lands what the first brings and reports this one.
    async fn lose_an_upstream(&self) -> Result<()> {
        let registry = self
            .repository
            .subject()
            .registry()
            .open()
            .perform(&self.operator)
            .await?;
        apply(&registry, self.unreachable_upstream()?, &self.operator).await?;
        Ok(())
    }

    /// Stop tracking the upstream that cannot be reached.
    async fn regain_the_upstream(&self) -> Result<()> {
        let nowhere = Replica::new(UNREACHABLE.parse()?, self.repository.did());
        let target = nowhere.branch("main");
        let this = Replica::new(self.profile.clone(), self.repository.did()).branch("main");
        let mut changes = Changes::new();
        pull(&this, &target).retract(&mut changes);
        let registry = self
            .repository
            .subject()
            .registry()
            .open()
            .perform(&self.operator)
            .await?;
        apply(&registry, changes, &self.operator).await?;
        Ok(())
    }

    /// The `doc/tag`s the primary holds, sorted: a read of the primary
    /// alone, which a durable layer standing at a claim this replica
    /// cannot read does not take.
    async fn tags(&self) -> Result<Vec<String>> {
        let query = AttributeQuery::from(
            Term::<QueryRelation>::from(QueryRelation::from(
                "doc/tag".parse::<Relation>().unwrap(),
            ))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
        )
        .with_layer(Term::Constant(Value::Entity(
            dialog_corpus::MEMORY.parse::<Entity>()?,
        )));
        let claims: Vec<dialog_query::Claim> = self
            .stack
            .query()
            .select(query)
            .perform(&self.operator)
            .try_vec()
            .await?;
        let mut tags: Vec<String> = claims
            .iter()
            .filter_map(|claim| match &claim.is {
                Value::String(text) => text.strip_prefix("tag ").map(str::to_string),
                _ => None,
            })
            .collect();
        tags.sort();
        Ok(tags)
    }

    /// [`sync`](Self::sync), answering the sync's own error.
    async fn synced(&self, download: Download) -> Result<(), SyncError> {
        self.stack.sync(download).perform(&self.operator).await
    }

    /// [`commit`](Self::commit), answering the commit's own error.
    async fn attempt(&self, changes: Changes) -> Result<(), CommitError> {
        self.stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&self.operator)
            .await
            .map(|_| ())
    }

    async fn commit(&self, changes: Changes) -> Result<()> {
        self.stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} writes: {error}", self.name))?;
        Ok(())
    }

    async fn write(&self, id: &str) -> Result<()> {
        self.commit(noted(id, true)).await
    }

    async fn retract(&self, id: &str) -> Result<()> {
        self.commit(noted(id, false)).await
    }

    async fn read(&self) -> Result<Vec<String>> {
        read(&self.stack, &self.operator)
            .await
            .with_context(|| format!("{} reads", self.name))
    }

    /// Open the branch and its stack afresh, as a replica starting up.
    async fn reopen(&mut self) -> Result<()> {
        let branch = self
            .repository
            .branch("main")
            .open()
            .perform(&self.operator)
            .await?;
        self.stack = branch
            .stack()
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} opens its stack: {error}", self.name))?;
        Ok(())
    }

    /// Lose the remote: the route a block this replica does not hold is
    /// fetched over is unreachable from now, until the replica next
    /// syncs, which resolves its routes again. The stack is opened
    /// afresh, so nothing it read while online is held. The routes it
    /// synced over go too: a block is also fetched from a peer the
    /// branch synced with once.
    async fn offline(&mut self) -> Result<()> {
        let tracking = self.stack.primary().tracking();
        let lost = Tracking {
            resolved: Some(Resolved {
                at: None,
                pulls: vec![Route::Unreachable {
                    target: Entity::new()?,
                    reason: "offline".into(),
                }],
                pushes: vec![],
            }),
            synced: vec![],
        };
        tracking.checkpoint().publish(lost, &self.operator).await?;
        self.reopen().await
    }

    /// The claims the primary holds of the layer's pointer.
    async fn claims(&self) -> Result<Vec<Pointed>> {
        let head = self.stack.primary().revision().expect("a head");
        Ok(pointed(
            &self.stack.primary().archive(),
            &head.tree,
            &notes(),
            crate::erased(&self.operator),
        )
        .await?)
    }

    /// Where this replica stands, for a trace of a failing seed
    /// (`DIALOG_APART_TRACE`).
    async fn trace(&self, when: &str) {
        if env::var("DIALOG_APART_TRACE").is_err() {
            return;
        }
        let short = |text: String| text.chars().take(10).collect::<String>();
        let primary = self
            .stack
            .primary()
            .revision()
            .map(|revision| format!("{:?}", revision.version()));
        let layer = self.stack.pointed(&notes()).map(|revision| {
            format!(
                "{:?} {}",
                revision.version(),
                short(format!("{:?}", revision.tree))
            )
        });
        let claims: Vec<String> = match self.claims().await {
            Ok(claims) => claims
                .iter()
                .map(|claim| {
                    format!(
                        "{}@{}",
                        short(claim.revision.to_string()),
                        short(format!("{:?}", claim.tree))
                    )
                })
                .collect(),
            Err(error) => vec![format!("unread: {error}")],
        };
        eprintln!(
            "TRACE {when}: {} primary {primary:?} layer {layer:?} claims {claims:?} reports {:?}",
            self.name,
            self.reports()
        );
    }

    /// What the stack reports of the layer.
    fn reports(&self) -> Vec<String> {
        self.stack
            .set_aside()
            .into_iter()
            .filter(|aside| aside.layer == notes())
            .map(|aside| aside.reason)
            .collect()
    }
}

/// A peer in memory for each of `count` replicas, their keys derived
/// from `seed`.
async fn volatile_peers(
    seed: &Seed,
    count: usize,
) -> Vec<(Peer<VolatileSpace, Session>, Peer<VolatileSpace>)> {
    let mut peers = Vec::new();
    for index in 0..count {
        let own = Seed::new(seed.value().wrapping_mul(64).wrapping_add(index as u64 + 1));
        peers.push(own.session_with_peer().await);
    }
    peers
}

/// A peer on the filesystem under `root` for each of `count` replicas,
/// their keys derived from `seed`.
async fn filesystem_peers(
    seed: &Seed,
    count: usize,
    root: &Path,
) -> Result<Vec<(Peer<NativeSpace, Session>, Peer<NativeSpace>)>> {
    let mut peers = Vec::new();
    for index in 0..count {
        let own = Seed::new(seed.value().wrapping_mul(64).wrapping_add(index as u64 + 1));
        let home = root.join(format!("replica-{index}"));
        create_dir_all(&home)?;
        peers.push(seeded_on_the_filesystem(&own, &home).await?);
    }
    Ok(peers)
}

/// One replica a peer of `peers`, each with a repository in its own
/// store whose `main` branch tracks one remote, a directory. The first
/// declares `memory:notes` and every replica has synced the declaration.
async fn apart<S: PeerSpace>(
    seed: &Seed,
    peers: Vec<(Peer<S, Session>, Peer<S>)>,
) -> Result<Vec<Apart<S>>> {
    Ok(apart_mirrored(seed, peers, 0).await?.0)
}

/// [`apart`], with `mirrors` more remotes serving the same repository,
/// which no replica tracks: answers the replicas and the address of each
/// mirror.
async fn apart_mirrored<S: PeerSpace>(
    seed: &Seed,
    peers: Vec<(Peer<S, Session>, Peer<S>)>,
    mirrors: usize,
) -> Result<(Vec<Apart<S>>, Vec<SiteAddress>)> {
    let (owner, owner_profile) = &peers[0];
    let source = owner_profile
        .space(seed.name("apart-source"))
        .create()
        .perform(owner)
        .await?;
    // A directory no other run serves: a seed names the same remote in
    // every run of it, and the temporary directory outlives a run.
    static RUNS: AtomicU64 = AtomicU64::new(0);
    let mut sites = Vec::new();
    for _ in 0..=mirrors {
        let location = Location::new(
            Directory::Temp,
            format!(
                "{}-{}-{}-{}",
                seed.name("apart-remote"),
                process::id(),
                RUNS.fetch_add(1, Ordering::Relaxed),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_nanos())
            ),
        );
        let site = FileSystem::open(&location).await?;
        source
            .did()
            .credential()
            .key("self")
            .save(dialog_credentials::Credential::Signer(
                source.credential().clone(),
            ))
            .perform(&site)
            .await?;
        sites.push(SiteAddress::Fs(FsAddress::new(location)));
    }
    let address = sites.remove(0);
    let mut grants = Vec::new();
    for (_, profile) in &peers {
        grants.push(
            source
                .access()
                .claim(&source)
                .delegate(profile.did())
                .perform(owner)
                .await?,
        );
    }
    let mut replicas = Vec::new();
    for (index, ((operator, profile), grant)) in peers.into_iter().zip(grants).enumerate() {
        let name = char::from(b'a' + index as u8).to_string();
        let held_by = profile.did();
        profile.access().save(grant).perform(&operator).await?;
        let repository = profile
            .space(seed.name("apart-replica"))
            .open()
            .perform(&operator)
            .await?;
        let origin = connect("origin", address.clone(), source.did(), &operator).await?;
        let branch = repository.branch("main").open().perform(&operator).await?;
        branch
            .set_upstream(origin.branch("main").open().perform(&operator).await?)
            .perform(&operator)
            .await?;
        if index == 0 {
            branch
                .transaction()
                .assert(LayerDeclaration::new(notes(), LayerType::Branch))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        } else {
            branch
                .pull(Download::QueriedRanges)
                .perform(&operator)
                .await?;
        }
        let stack = branch.stack().perform(&operator).await?;
        let replica = Apart {
            name,
            operator,
            profile: held_by,
            repository,
            origin,
            stack,
        };
        replica.sync(Download::QueriedRanges).await?;
        replicas.push(replica);
    }
    Ok((replicas, sites))
}

/// Sync the replicas in turn until a round moves no layer and no
/// primary, after at least two: what the last replica of a round pushes,
/// which moves nothing of its own, the others pull in the next.
async fn quiesce<S: PeerSpace>(replicas: &[Apart<S>]) -> Result<()> {
    for round in 0..replicas.len() + 4 {
        let state = |replicas: &[Apart<S>]| -> Vec<_> {
            replicas
                .iter()
                .map(|replica| {
                    (
                        replica.stack.pointed(&notes()),
                        replica.stack.primary().revision(),
                    )
                })
                .collect()
        };
        let before = state(replicas);
        for replica in replicas {
            replica.sync(Download::QueriedRanges).await?;
            replica.trace(&format!("quiesce {round}")).await;
        }
        if round > 0 && before == state(replicas) {
            break;
        }
    }
    Ok(())
}

/// What is wrong with replicas that have quiesced: one that does not
/// read `expected`, live or opened afresh; one whose layer stands at
/// another revision or tree than the first's (R26); one whose primary
/// holds more than one claim of the layer's pointer; one that reports
/// anything of the layer.
async fn unsettled<S: PeerSpace>(
    replicas: &mut [Apart<S>],
    expected: &[String],
) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    let head = |replica: &Apart<S>| {
        replica
            .stack
            .pointed(&notes())
            .map(|revision| (revision.version(), revision.tree.clone()))
    };
    let first = head(&replicas[0]);
    for replica in replicas.iter_mut() {
        let name = replica.name.clone();
        let reads = replica.read().await?;
        if reads != expected {
            failures.push(format!("{name} reads {reads:?}, expected {expected:?}"));
        }
        if head(replica) != first {
            failures.push(format!(
                "{name} points the layer at {:?}, a at {first:?}",
                head(replica)
            ));
        }
        let claims = replica.claims().await?;
        if claims.len() != 1 {
            failures.push(format!("{name} holds {} claims", claims.len()));
        }
        if !replica.reports().is_empty() {
            failures.push(format!("{name} reports {:?}", replica.reports()));
        }
        replica.reopen().await?;
        let cold = replica.read().await?;
        if cold != reads {
            failures.push(format!("{name} opened afresh reads {cold:?}"));
        }
        if !replica.reports().is_empty() {
            failures.push(format!(
                "{name} opened afresh reports {:?}",
                replica.reports()
            ));
        }
    }
    Ok(failures)
}

fn ids(ids: &[&str]) -> Vec<String> {
    let mut ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    ids.sort();
    ids
}

/// `a` holds a claim of `b`'s at a tree it has not fetched, beside its
/// own, older one, and loses the remote. Its stack opens, and the layer
/// stands at `b`'s claim, the newest: the claim is reported, a read of
/// the layer fails with `UnreadLayer` naming the layer, the tree and the
/// block, and a write into it is refused with `LayerUnread`, writing
/// nothing, live and across a reopen, while a commit into the primary
/// alone lands. Back online, `a` syncs and merges it: both replicas read
/// every note of both, at one revision, with one claim and nothing
/// reported.
///
/// Before the maintainer's ruling of 2026-12-16, the claim was passed
/// over: the layer read `a`'s own, older claim, and `a`'s writes landed
/// beside `b`'s claim.
async fn offline_writes<S: PeerSpace>(mut replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = {
        let mut drain = replicas.drain(..);
        (drain.next().unwrap(), drain.next().unwrap())
    };
    let mut a = a;
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    for id in ["b1", "b2", "b3", "b4"] {
        b.write(id).await?;
    }
    b.sync(Download::QueriedRanges).await?;
    a.write("a2").await?;
    a.pull_unfetched().await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");

    a.offline().await?;
    let claims = a.claims().await?;
    assert_eq!(claims.len(), 2, "a holds its claim and b's");
    assert_eq!(
        elected(&claims).map(|claim| &claim.tree),
        Some(&theirs.tree),
        "b's claim is the newest"
    );
    let head = a.stack.primary().revision();
    for turn in ["live", "opened afresh"] {
        assert!(
            stands_unread(&a.reports(), &theirs.tree),
            "{turn}: {:?}",
            a.reports()
        );
        let read = read(&a.stack, &a.operator).await;
        assert!(unread_layer(&read, &theirs.tree), "{turn}: {read:?}");
        let written = a.attempt(noted("off", true)).await;
        assert!(
            unwritable_layer(&written, &theirs.tree),
            "{turn}: {written:?}"
        );
        assert_eq!(
            a.stack.primary().revision(),
            head,
            "{turn}: nothing written"
        );
        assert_eq!(a.claims().await?, claims, "{turn}");
        a.reopen().await?;
    }
    a.attempt(tagged("plain")).await?;
    assert_eq!(a.tags().await?, ids(&["plain"]));

    a.sync(Download::QueriedRanges).await?;
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    let expected = ids(&["a1", "a2", "b1", "b2", "b3", "b4"]);
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_offline_a_layer_whose_newest_claim_it_has_not_fetched() -> Result<()> {
    let seed = Seed::new(71);
    let _entropy = seed.entropy();
    offline_writes(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_offline_a_layer_whose_newest_claim_it_has_not_fetched_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(72);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    offline_writes(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// The download modes a sync pulls the pointed trees with.
fn modes() -> Vec<Download> {
    vec![
        Download::QueriedRanges,
        Download::Operational,
        Download::Ranges(vec![vec![0u8]..=vec![255u8; 4]]),
        Download::Everything,
    ]
}

/// `b` points the layer at a tree no replica and no remote holds. Its
/// push of that primary is refused with `Uncarried`, naming the layer
/// and the tree, and leaves the remote's head where it was; `b` then
/// publishes the head alone, as a peer of an earlier release would. `a`,
/// which reads notes of its own, syncs with `mode`. Under every mode but
/// [`Download::MinimalRanges`] (where `a` writes one more note first)
/// the sync's pull cannot bring the tree, and
/// the sync fails with `Unbrought` naming the layer and the tree:
/// nothing moves, `a`'s head, claims and notes are as they were, and a
/// second sync fails alike. Under `MinimalRanges` the pull brings no
/// tree and adopts the head by reference: the sync lands, the claim is
/// in `a`'s primary, the layer stands at it, reported, and a read of the
/// layer fails with `UnreadLayer` and a write into it with
/// `LayerUnread`.
///
/// Each mode runs on replicas of its own, because only the sync that
/// pulls `b`'s primary downloads the tree it points at.
///
/// Before the maintainer's ruling of 2026-12-16, every mode's sync
/// landed: the pull let the tree no store held go, and the stack passed
/// the claim over and read `a`'s notes.
async fn unheld_tree_in_a_mode<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    mode: Download,
) -> Result<()> {
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    let described = format!("{mode:?}");
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    arrive(
        b.stack.primary(),
        &b.operator,
        pointer_at_nothing(&nowhere()),
    )
    .await?;
    b.stack.repoint(&b.operator).await?;
    let upstream = b.origin.branch("main").open().perform(&b.operator).await?;
    let published = upstream.fetch().perform(&b.operator).await?;
    let pushed = b.stack.primary().push().perform(&b.operator).await;
    assert!(
        matches!(
            &pushed,
            Err(PushError::Uncarried { layer, tree, .. }) if *layer == notes() && *tree == nowhere()
        ),
        "{described}: {pushed:?}"
    );
    assert_eq!(
        upstream.fetch().perform(&b.operator).await?,
        published,
        "{described}: the refused push left the remote's head"
    );
    b.bare_push().await?;
    if mode != Download::MinimalRanges {
        a.write("a2").await?;
        let head = a.stack.primary().revision();
        let claims = a.claims().await?;
        for turn in ["pulling the claim", "pulling it again"] {
            let synced = a.synced(mode.clone()).await;
            assert!(
                matches!(
                    &synced,
                    Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                        if *layer == notes() && *tree == nowhere()
                ),
                "{described}, {turn}: {synced:?}"
            );
            assert_eq!(a.stack.primary().revision(), head, "{described}, {turn}");
            assert_eq!(a.claims().await?, claims, "{described}, {turn}");
            assert_eq!(a.read().await?, ids(&["a1", "a2"]), "{described}, {turn}");
            assert_eq!(a.reports(), Vec::<String>::new(), "{described}, {turn}");
        }
        return Ok(());
    }
    a.synced(mode.clone())
        .await
        .map_err(|error| anyhow!("{described}: a syncs: {error}"))?;
    assert!(
        a.claims()
            .await?
            .iter()
            .any(|claim| claim.tree == nowhere()),
        "{described}: the claim is in a's primary"
    );
    assert!(
        stands_unread(&a.reports(), &nowhere()),
        "{described}: {:?}",
        a.reports()
    );
    let read = read(&a.stack, &a.operator).await;
    assert!(unread_layer(&read, &nowhere()), "{described}: {read:?}");
    let head = a.stack.primary().revision();
    let written = a.attempt(noted("a3", true)).await;
    assert!(
        unwritable_layer(&written, &nowhere()),
        "{described}: {written:?}"
    );
    assert_eq!(a.stack.primary().revision(), head, "{described}");
    Ok(())
}

#[dialog_common::test]
async fn it_follows_its_download_past_a_tree_no_remote_holds_in_every_download_mode() -> Result<()>
{
    for (index, mode) in every_mode().into_iter().enumerate() {
        let seed = Seed::new(730 + index as u64);
        let _entropy = seed.entropy();
        unheld_tree_in_a_mode(apart(&seed, volatile_peers(&seed, 2).await).await?, mode).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_its_download_past_a_tree_no_remote_holds_in_every_download_mode_on_the_filesystem()
-> Result<()> {
    for (index, mode) in every_mode().into_iter().enumerate() {
        let seed = Seed::new(740 + index as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        unheld_tree_in_a_mode(
            apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
            mode,
        )
        .await?;
    }
    Ok(())
}

/// How many notes `b` writes in one commit, so its layer's tree has
/// blocks under its root.
const MANY: usize = 600;

/// `a` holds a claim of `b`'s whose root it holds and whose blocks under
/// the root it has not fetched, beside its own, which `last` elects, and
/// has lost the remote. The revision `b`'s claim names reads, from the
/// root; the tree does not read through.
///
/// The layer stands at `a`'s own claim and is reported as waiting on a
/// merge. A write into it cannot merge `b`'s side: it lands on `a`'s own
/// claim, `b`'s claim is left in `a`'s primary, and the report stays,
/// across a reopen. Back online, `a` merges the claim and both replicas
/// read every note.
///
/// Before a side a merge cannot read through was left out of it, the
/// merge failed with the block it could not fetch, and so did every
/// write of `a` into the layer.
async fn partial_tree<S: PeerSpace>(mut replicas: Vec<Apart<S>>) -> Result<()> {
    use dialog_capability::Provider;
    use dialog_common::Blake3Hash;
    use dialog_corpus::tree::CorpusNode;
    use dialog_search_tree::nodes;

    use crate::stack::durable::read_claim;

    let (a, b) = {
        let mut drain = replicas.drain(..);
        (drain.next().unwrap(), drain.next().unwrap())
    };
    let mut a = a;
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let mut expected = vec!["a1".to_string(), "b-last".to_string(), "off".to_string()];
    let mut many = Changes::new();
    for index in 0..MANY {
        let id = format!("b{index:04}");
        many.merge(noted(&id, true));
        expected.push(id);
    }
    b.commit(many).await?;
    b.write("b-last").await?;
    b.sync(Download::QueriedRanges).await?;
    // `a` commits more often than `b` did, so the commit of its primary
    // that wrote its claim has the greater edition, and `last` elects it.
    let mut own = vec!["a1".to_string()];
    for index in 2..10 {
        let id = format!("a{index}");
        a.write(&id).await?;
        own.push(id.clone());
        expected.push(id);
    }
    expected.sort();
    a.pull_unfetched().await?;
    a.offline().await?;

    // `a` holds the root of the tree `b`'s claim names, and no other
    // block of it.
    let pointed_by_b = b.stack.pointed(&notes()).expect("b points the layer");
    let root = Blake3Hash::from(*pointed_by_b.tree.hash());
    let reachable =
        reachable_blocks(&b.operator, b.stack.primary().of(), once(root.clone())).await?;
    assert!(
        reachable.len() > 1,
        "b's tree has blocks under its root: {}",
        reachable.len()
    );
    let node = Provider::<nodes::Read<CorpusNode>>::execute(
        &b.operator,
        nodes::Read::new(b.stack.primary().subject(), root.clone()),
    )
    .await?
    .expect("b holds the root of its own tree");
    nodes::Write::new(a.stack.primary().subject(), vec![node])
        .perform(&a.operator)
        .await?;
    a.reopen().await?;
    let claims = a.claims().await?;
    assert_eq!(claims.len(), 2, "a holds its claim and b's");
    let theirs = claims
        .iter()
        .find(|claim| claim.tree == pointed_by_b.tree)
        .expect("b's claim")
        .clone();
    assert_eq!(
        elected(&claims).map(|claim| claim.tree == theirs.tree),
        Some(false),
        "`last` elects a's own claim"
    );
    let archive = a.stack.primary().archive();
    assert!(
        matches!(
            read_claim(&archive, &theirs, crate::erased(&a.operator)).await?,
            Ok(revision) if revision.tree == theirs.tree
        ),
        "the revision b's claim names reads from the root a holds"
    );

    let waiting = |a: &Apart<S>| {
        let reports = a.reports();
        assert!(
            matches!(&reports[..], [reason] if reason.contains("waiting on a merge")),
            "{reports:?}"
        );
    };
    waiting(&a);
    assert_eq!(a.read().await?, own);

    a.write("off").await?;
    own.push("off".into());
    own.sort();
    assert!(
        a.claims()
            .await?
            .iter()
            .any(|claim| claim.tree == theirs.tree),
        "a's write kept the claim it could not merge"
    );
    waiting(&a);
    assert_eq!(a.read().await?, own);
    a.reopen().await?;
    waiting(&a);
    assert_eq!(a.read().await?, own);

    a.sync(Download::QueriedRanges).await?;
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_writes_beside_a_claim_whose_tree_it_holds_only_the_root_of() -> Result<()> {
    let seed = Seed::new(75);
    let _entropy = seed.entropy();
    partial_tree(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_writes_beside_a_claim_whose_tree_it_holds_only_the_root_of_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(76);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    partial_tree(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// `a` never wrote the layer: the one claim its primary holds of it is
/// `b`'s, at a tree `a` has not fetched, and `a` has lost the remote.
/// The stack opens, and the layer stands at the claim: it is reported, a
/// read of the layer fails with `UnreadLayer` and a write into it with
/// `LayerUnread`, each naming the layer, the tree and the block, live
/// and across a reopen, and the refused write writes nothing. Back
/// online, `a` syncs, reads `b`'s note with nothing reported, and its
/// write lands; both replicas read both notes.
///
/// A layer whose only claim names content that does not read is refused
/// the same way
/// (`it_refuses_a_layer_whose_only_claim_names_content_it_cannot_read`).
///
/// Before the maintainer's ruling of 2026-12-16, the claim was passed
/// over: the layer read as empty and `a`'s write landed beside it.
async fn offline_sole_claim<S: PeerSpace>(mut replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = {
        let mut drain = replicas.drain(..);
        (drain.next().unwrap(), drain.next().unwrap())
    };
    let mut a = a;
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;
    a.pull_unfetched().await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");

    a.offline().await?;
    let held = a.claims().await?;
    assert!(
        matches!(&held[..], [claim] if claim.tree == theirs.tree),
        "a holds b's claim alone: {held:?}"
    );
    let head = a.stack.primary().revision();
    for turn in ["live", "opened afresh"] {
        assert!(
            stands_unread(&a.reports(), &theirs.tree),
            "{turn}: {:?}",
            a.reports()
        );
        let read = read(&a.stack, &a.operator).await;
        assert!(unread_layer(&read, &theirs.tree), "{turn}: {read:?}");
        let written = a.attempt(noted("off", true)).await;
        assert!(
            unwritable_layer(&written, &theirs.tree),
            "{turn}: {written:?}"
        );
        assert_eq!(
            a.stack.primary().revision(),
            head,
            "{turn}: nothing written"
        );
        assert_eq!(a.claims().await?, held, "{turn}");
        a.reopen().await?;
    }

    a.sync(Download::QueriedRanges).await?;
    assert_eq!(a.reports(), Vec::<String>::new());
    assert_eq!(a.read().await?, ids(&["b1"]));
    a.write("on").await?;
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    let failures = unsettled(&mut replicas, &ids(&["b1", "on"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_offline_a_layer_whose_only_claim_it_has_not_fetched() -> Result<()> {
    let seed = Seed::new(79);
    let _entropy = seed.entropy();
    offline_sole_claim(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_offline_a_layer_whose_only_claim_it_has_not_fetched_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(80);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    offline_sole_claim(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// `a` holds `b`'s claim alone, at a tree it has not fetched, and has
/// lost the remote: the layer stands at the claim, which is reported,
/// and a read of it fails with `UnreadLayer`. The remote returns and `a` syncs, with nothing to pull,
/// since its primary is the one upstream: the sync reads the claim, the
/// layer reads `b`'s note, live and opened afresh, and nothing is
/// reported.
///
/// Before a sync held the claims it reads again as it begins, the stack
/// went on holding the layer as it read it offline, empty and reported,
/// until its primary moved or it was opened again. Before the
/// maintainer's ruling of 2026-12-16, the claim was passed over offline
/// and the layer read as empty.
async fn back_online<S: PeerSpace>(mut replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = {
        let mut drain = replicas.drain(..);
        (drain.next().unwrap(), drain.next().unwrap())
    };
    let mut a = a;
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;
    a.pull_unfetched().await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    a.offline().await?;
    let reports = a.reports();
    assert!(
        stands_unread(&reports, &theirs.tree) && reports[0].contains("could not be fetched now"),
        "{reports:?}"
    );
    let read = read(&a.stack, &a.operator).await;
    assert!(unread_layer(&read, &theirs.tree), "{read:?}");
    let head = a.stack.primary().revision();

    a.sync(Download::QueriedRanges).await?;
    assert_eq!(
        a.stack.primary().revision(),
        head,
        "the sync pulled nothing"
    );
    assert_eq!(a.reports(), Vec::<String>::new());
    assert_eq!(a.read().await?, ids(&["b1"]));
    assert_eq!(
        a.stack.pointed(&notes()),
        b.stack.pointed(&notes()),
        "a stands where b's claim names"
    );
    a.reopen().await?;
    assert_eq!(a.reports(), Vec::<String>::new());
    assert_eq!(a.read().await?, ids(&["b1"]));
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_claim_it_could_not_fetch_once_a_sync_reaches_the_remote() -> Result<()> {
    let seed = Seed::new(81);
    let _entropy = seed.entropy();
    back_online(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_reads_a_claim_it_could_not_fetch_once_a_sync_reaches_the_remote_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(82);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    back_online(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A stack of ten layers a peer declared, one between the others at a tree
/// `a` cannot read, offline, and the others at trees `a` holds whole. With
/// `rooted`, `a` holds the root of the tree and nothing under it, so the
/// revision reads and the tree's declarations do not. Without, `a` never
/// fetched a block of it.
///
/// The layers are read together as the stack opens, and what each read
/// found is applied to its own layer: the stack opens, the one layer alone
/// is reported, and a read of it fails naming its tree and the block that is
/// missing. The layers before it and after it read what `b` wrote. A commit
/// into all ten is refused with [`CommitError::LayerUnread`] of the one and
/// moves nothing, and a commit into the others lands.
async fn one_of_ten_unread<S: PeerSpace>(replicas: Vec<Apart<S>>, rooted: bool) -> Result<()> {
    use dialog_capability::Provider;
    use dialog_common::Blake3Hash;
    use dialog_corpus::tree::CorpusNode;

    let (mut a, mut b) = pair(replicas);
    let beside = (0..4)
        .map(|index| format!("memory:before{index}"))
        .chain((0..5).map(|index| format!("memory:over{index}")))
        .map(|name| Ok(name.parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let mut declared = b.stack.primary().transaction();
    for layer in &beside {
        declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    declared.commit().publish().perform(&b.operator).await?;
    b.reopen().await?;
    b.commit(many("b").0).await?;
    for layer in &beside {
        let mut changes = Changes::new();
        AttributeStatement {
            the: QueryRelation::from("doc/note".parse::<Relation>()?),
            of: "doc:beside".parse()?,
            is: Value::String(format!("in {layer}")),
            cardinality: Some(Cardinality::Many),
        }
        .at(layer.clone())
        .assert(&mut changes);
        b.commit(changes).await?;
    }
    b.sync(Download::QueriedRanges).await?;
    a.pull_unfetched().await?;
    a.offline().await?;

    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    let root = Blake3Hash::from(*theirs.tree.hash());
    let subject = b.stack.primary().of();
    let under = reachable_blocks(&b.operator, subject, once(root.clone())).await?;
    assert!(under.len() > 1, "the tree has blocks under its root");
    let mut given: Vec<_> = rooted.then(|| root.clone()).into_iter().collect();
    for layer in &beside {
        let pointed = b.stack.pointed(layer).expect("b points the layer");
        let root = Blake3Hash::from(*pointed.tree.hash());
        given.extend(reachable_blocks(&b.operator, subject, once(root)).await?);
    }
    let mut nodes = Vec::new();
    for block in given {
        let read = nodes::Read::new(b.stack.primary().subject(), block);
        let node = Provider::<nodes::Read<CorpusNode>>::execute(&b.operator, read).await?;
        nodes.push(node.expect("b holds its own trees"));
    }
    nodes::Write::new(a.stack.primary().subject(), nodes)
        .perform(&a.operator)
        .await?;

    a.reopen().await?;
    let durables = a.stack.durables();
    let place = durables.layers().iter().position(|layer| *layer == notes());
    assert_eq!(place, Some(4), "{:?}", durables.layers());
    let aside: Vec<Entity> = a
        .stack
        .set_aside()
        .into_iter()
        .map(|aside| aside.layer)
        .collect();
    assert_eq!(aside, vec![notes()], "only the unread layer is reported");
    let refused = read(&a.stack, &a.operator).await;
    let missing = |block: &Blake3Hash| (*block != root) == rooted;
    assert!(
        under
            .iter()
            .filter(|block| missing(block))
            .any(|block| unread_layer_at(&refused, &theirs.tree, block.as_bytes())),
        "{refused:?}"
    );
    for layer in &beside {
        assert_eq!(
            a.stack.pointed(layer),
            b.stack.pointed(layer),
            "{layer} stands where b's claim names"
        );
        let query = AttributeQuery::from(
            Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>()?))
                .of(Term::<Entity>::var("e"))
                .is(Term::<String>::var("v")),
        )
        .with_layer(Term::Constant(Value::Entity(layer.clone())));
        let found: Vec<dialog_query::Claim> = a
            .stack
            .query()
            .select(query)
            .perform(&a.operator)
            .try_vec()
            .await?;
        let found: Vec<Value> = found.into_iter().map(|claim| claim.is).collect();
        assert_eq!(found, vec![Value::String(format!("in {layer}"))]);
    }

    // The layers are written together, and all or none: a commit into all
    // ten is refused for the one, which is the fifth, and moves no other.
    let into = |layers: &[Entity]| -> Result<Changes> {
        let mut changes = Changes::new();
        for layer in layers {
            AttributeStatement {
                the: QueryRelation::from("doc/note".parse::<Relation>()?),
                of: "doc:beside".parse()?,
                is: Value::String(format!("more in {layer}")),
                cardinality: Some(Cardinality::Many),
            }
            .at(layer.clone())
            .assert(&mut changes);
        }
        Ok(changes)
    };
    let every = [&beside[..4], &[notes()], &beside[4..]].concat();
    let head = a.stack.primary().revision();
    let refused = a.attempt(into(&every)?).await;
    assert!(
        matches!(&refused, Err(CommitError::LayerUnread { layer, tree, .. })
            if *layer == notes() && *tree == theirs.tree),
        "{refused:?}"
    );
    for open in [false, true] {
        if open {
            a.reopen().await?;
        }
        assert_eq!(a.stack.primary().revision(), head);
        for layer in &beside {
            assert_eq!(a.stack.pointed(layer), b.stack.pointed(layer), "{layer}");
        }
    }

    // Without the one it lands, in every layer it names.
    a.commit(into(&beside)?).await?;
    a.reopen().await?;
    for layer in &beside {
        assert_ne!(a.stack.pointed(layer), b.stack.pointed(layer), "{layer}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_opens_the_layers_beside_one_that_does_not_read_through() -> Result<()> {
    let seed = Seed::new(87_001);
    let _entropy = seed.entropy();
    one_of_ten_unread(apart(&seed, volatile_peers(&seed, 2).await).await?, true).await
}

#[dialog_common::test]
async fn it_opens_the_layers_beside_one_that_does_not_read_through_on_the_filesystem() -> Result<()>
{
    let seed = Seed::new(87_002);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    one_of_ten_unread(
        apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
        true,
    )
    .await
}

#[dialog_common::test]
async fn it_opens_the_layers_beside_one_it_never_fetched() -> Result<()> {
    let seed = Seed::new(87_003);
    let _entropy = seed.entropy();
    one_of_ten_unread(apart(&seed, volatile_peers(&seed, 2).await).await?, false).await
}

#[dialog_common::test]
async fn it_opens_the_layers_beside_one_it_never_fetched_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(87_004);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    one_of_ten_unread(
        apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
        false,
    )
    .await
}

/// A stack of ten layers, two of which lose blocks that nothing reads before
/// a commit writes there. The commit into all ten is refused for the first of
/// the two, and neither is set aside: once their blocks are back, the same open
/// stack reads both and writes into them.
async fn two_of_ten_lost<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    const HELD: usize = 200;
    let (a, _b) = pair(replicas);
    let ten = (0..10)
        .map(|index| Ok(format!("memory:ten{index}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let mut declared = a.stack.primary().transaction();
    for layer in &ten {
        declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    declared.commit().publish().perform(&a.operator).await?;

    let the = "doc/note".parse::<Relation>()?;
    let into = |layers: &[Entity], text: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        for layer in layers {
            for id in 0..HELD {
                AttributeStatement {
                    the: QueryRelation::from(the.clone()),
                    of: format!("doc:{id}").parse()?,
                    is: Value::String(format!("{text} in {layer} {}", "y".repeat(300))),
                    cardinality: Some(Cardinality::One),
                }
                .at(layer.clone())
                .assert(&mut changes);
            }
        }
        Ok(changes)
    };
    let open = async |env: &Failing<_>| -> Result<_> {
        let branch = a.repository.branch("main").open().perform(env).await?;
        Ok(branch.stack().perform(env).await?)
    };
    let whole = Failing::new(a.operator.clone());
    let stack = open(&whole).await?;
    stack
        .transaction()
        .assert(into(&ten, "first")?)
        .commit()
        .publish()
        .perform(&whole)
        .await?;

    // What a write into one layer reads, and one into another does not.
    let asked = async |layer: &Entity| -> Result<HashSet<Blake3Hash>> {
        let recording = Failing::new(a.operator.clone());
        let stack = open(&recording).await?;
        let _ = stack
            .transaction()
            .assert(into(from_ref(layer), "probe")?)
            .commit()
            .perform(&recording)
            .await?;
        Ok(recording.asked())
    };
    let common = asked(&ten[0]).await?;
    let failing = Failing::new(a.operator.clone());
    for lost in [&ten[2], &ten[6]] {
        let own: Vec<Blake3Hash> = asked(lost).await?.difference(&common).cloned().collect();
        assert!(!own.is_empty(), "a write into {lost} reads blocks of it");
        for block in own {
            failing.fault(block, Fault::Absent);
        }
    }

    let stack = open(&failing).await?;
    let aside = || -> Vec<Entity> {
        let aside = stack.set_aside().into_iter();
        aside.map(|aside| aside.layer).collect()
    };
    let known = aside();
    assert!(!known.contains(&ten[2]) && !known.contains(&ten[6]));
    let head = stack.primary().revision();
    let refused = stack
        .transaction()
        .assert(into(&ten, "second")?)
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map(|_| ());
    assert!(
        matches!(&refused, Err(CommitError::LayerUnread { layer, .. }) if *layer == ten[2]),
        "{refused:?}"
    );
    assert_eq!(stack.primary().revision(), head, "nothing moved");
    assert_eq!(aside(), known, "the refusal sets nothing aside");

    failing.heal();
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from(the.clone()))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(ten[6].clone())));
    let found: Vec<dialog_query::Claim> = stack
        .query()
        .select(query)
        .perform(&failing)
        .try_vec()
        .await?;
    assert_eq!(found.len(), HELD, "the layer behind reads as before");
    let stood = stack.pointed(&ten[6]);
    stack
        .transaction()
        .assert(into(&ten[6..7], "third")?)
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    assert_ne!(stack.pointed(&ten[6]), stood, "and is written into");
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_the_refused_layer_alone() -> Result<()> {
    let seed = Seed::new(162_001);
    let _entropy = seed.entropy();
    two_of_ten_lost(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_sets_aside_the_refused_layer_alone_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(162_002);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    two_of_ten_lost(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A cardinality-one write of the number a durable layer answers with leaves
/// the layer where it is, also with a `4.3` beside it that reads as 4 too
/// (#1426).
#[dialog_common::test]
async fn it_leaves_the_elected_number_of_a_durable_layer() -> Result<()> {
    let seed = Seed::new(142_601);
    let _entropy = seed.entropy();
    let (a, _b) = pair(apart(&seed, volatile_peers(&seed, 2).await).await?);
    let write = |is: Value, cardinality| -> Result<Changes> {
        let mut changes = Changes::new();
        AttributeStatement {
            the: QueryRelation::from("doc/size".parse::<Relation>()?),
            of: "doc:sized".parse()?,
            is,
            cardinality: Some(cardinality),
        }
        .at(notes())
        .assert(&mut changes);
        Ok(changes)
    };
    for number in [Value::Float(4.3), Value::UnsignedInt(4)] {
        a.commit(write(number, Cardinality::Many)?).await?;
    }
    let before = a.stack.pointed(&notes());
    a.commit(write(Value::UnsignedInt(4), Cardinality::One)?)
        .await?;
    assert_eq!(a.stack.pointed(&notes()), before, "the write does nothing");
    a.commit(write(Value::UnsignedInt(5), Cardinality::One)?)
        .await?;
    assert_ne!(a.stack.pointed(&notes()), before, "another number moves it");
    Ok(())
}

/// `doc/tag` of `doc:<id>` as `tag <id>`, in the primary.
fn tagged(id: &str) -> Changes {
    let statement = AttributeStatement {
        the: QueryRelation::from("doc/tag".parse::<Relation>().unwrap()),
        of: format!("doc:{id}").parse().unwrap(),
        is: Value::String(format!("tag {id}")),
        cardinality: Some(Cardinality::Many),
    };
    let mut changes = Changes::new();
    statement.assert(&mut changes);
    changes
}

/// The retraction of [`pointer_at_nothing`]: its author takes the claim
/// back.
fn pointer_withdrawn(tree: &TreeReference) -> Changes {
    let mut changes = Changes::new();
    changes.dissociate(
        branch_revision_attr(),
        notes(),
        Value::Entity("revision:nowhere".parse().unwrap()),
    );
    changes.dissociate(branch_tree_attr(), notes(), tree_value(tree));
    changes
}

/// The first two replicas of `replicas`.
fn pair<S: PeerSpace>(mut replicas: Vec<Apart<S>>) -> (Apart<S>, Apart<S>) {
    let mut drain = replicas.drain(..);
    (drain.next().unwrap(), drain.next().unwrap())
}

/// Whether `error` is a block this replica holds that does not verify:
/// the one failure of a claim's tree that is never a claim passed over.
fn unverified(error: &CommitError) -> bool {
    matches!(
        error,
        CommitError::Tree(DialogSearchTreeError::Storage(
            DialogStorageError::Verification(_)
        ))
    ) || matches!(
        error,
        CommitError::Fact(DialogCorpusError::Tree(reason))
            if reason.contains("did not match the provided hash")
    )
}

/// Many notes in one commit, with their ids: enough that the layer's
/// tree has blocks under its root.
fn many(prefix: &str) -> (Changes, Vec<String>) {
    let mut changes = Changes::new();
    let mut written = Vec::new();
    for index in 0..MANY {
        let id = format!("{prefix}{index:04}");
        changes.merge(noted(&id, true));
        written.push(id);
    }
    (changes, written)
}

/// `b` publishes a head whose pointer names a tree with blocks under
/// its root, without the tree, as a peer of a release that did not carry
/// it; then writes once more and pushes as that release did, uploading
/// what the new tree adds over the one the remote is taken to hold. The
/// remote now serves the root of the tree `b`'s claim names and not
/// every block under it. (A push of this release carries the new tree
/// whole: see [`delta_against_a_tree_not_upstream`].)
///
/// `a` syncs, twice: the pull cannot bring `b`'s tree as its download
/// asks, and each sync fails with `Unbrought`, naming the layer and the
/// tree, before anything moves: `a`'s head and claims are as they were,
/// it reads the note it wrote before, and nothing is reported. A commit
/// into the primary lands, a write into the layer lands, and a commit of
/// both lands, across a reopen, each on `a`'s own claim. Once `b`
/// uploads the blocks, every replica reads every note at one revision,
/// with one claim and nothing reported.
///
/// Before the maintainer's ruling of 2026-12-16, both syncs landed: the
/// pull let the tree go, `b`'s claim was passed over and reported, and
/// `a` wrote beside it. Before that, the claim read at resolve (its root
/// is upstream), so the stack stood on the tree, and the dispatch's
/// probe of its rule ranges failed every sync and every commit of `a`,
/// into the layer or not, with "Commit-time induction failed: committed
/// probe: ... Block not found in storage".
async fn unread_through<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let (notes_of_b, mut expected) = many("b");
    b.commit(notes_of_b).await?;
    let bare = b.stack.pointed(&notes()).expect("b points the layer");
    b.bare_push().await?;
    // The note sorts after every other in each index, so the blocks the
    // push uploads are the last of each, and the ones the stack reads on
    // its own account, at the front, are not among them.
    b.write("z-last").await?;
    b.delta_push(&bare.tree).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    let root = Blake3Hash::from(*theirs.tree.hash());
    assert!(a.upstream_holds(&root).await?, "the root is upstream");
    let mut absent = 0;
    for block in reachable_blocks(&b.operator, b.stack.primary().of(), once(root)).await? {
        if !a.upstream_holds(&block).await? {
            absent += 1;
        }
    }
    assert!(absent > 0, "blocks under the root are on no remote");

    let head = a.stack.primary().revision();
    let claims = a.claims().await?;
    for turn in ["pulling the claim", "pulling it again"] {
        let synced = a.synced(Download::QueriedRanges).await;
        assert!(
            matches!(
                &synced,
                Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                    if *layer == notes() && *tree == theirs.tree
            ),
            "{turn}: {synced:?}"
        );
        assert_eq!(a.stack.primary().revision(), head, "{turn}: nothing moved");
        assert_eq!(a.claims().await?, claims, "{turn}");
        assert_eq!(a.read().await?, ids(&["a1"]), "{turn}");
        assert_eq!(a.reports(), Vec::<String>::new(), "{turn}");
    }

    a.commit(tagged("plain")).await?;
    a.write("a2").await?;
    let mut both = tagged("both");
    both.merge(noted("a3", true));
    a.commit(both).await?;
    for turn in ["live", "opened afresh"] {
        assert_eq!(a.read().await?, ids(&["a1", "a2", "a3"]), "{turn}");
        assert_eq!(a.tags().await?, ids(&["both", "plain"]), "{turn}");
        assert!(
            !a.claims()
                .await?
                .iter()
                .any(|claim| claim.tree == theirs.tree),
            "{turn}: b's claim never reached a"
        );
        a.reopen().await?;
    }

    b.upload_layer().await?;
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    let mut replicas = replicas;
    expected.extend(ids(&["a1", "a2", "a3", "z-last"]));
    expected.sort();
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_sync_of_a_tree_whose_blocks_no_remote_holds() -> Result<()> {
    let seed = Seed::new(83);
    let _entropy = seed.entropy();
    unread_through(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_sync_of_a_tree_whose_blocks_no_remote_holds_on_the_filesystem() -> Result<()>
{
    let seed = Seed::new(84);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    unread_through(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A push of the primary alone carries the trees its head newly points
/// the layer at. `b` commits many notes and pushes its primary, with no
/// sync, then writes one more and pushes again: every block of the tree
/// its pointer names is upstream each time, and `a`, which syncs, reads
/// every note with nothing reported and downloads the tree whole.
///
/// Before, only a stack's sync uploaded the pointed trees: a plain push
/// published a head naming a tree no remote held, and the sync after it
/// uploaded what the next tree added over that one, which left the
/// remote with a root and not the blocks under it.
async fn plain_push_carries<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let (notes_of_b, mut expected) = many("b");
    b.commit(notes_of_b).await?;
    for turn in ["the first push", "the push after one more write"] {
        b.push().await?;
        let pointed = b.stack.pointed(&notes()).expect("b points the layer");
        let root = Blake3Hash::from(*pointed.tree.hash());
        let blocks = reachable_blocks(&b.operator, b.stack.primary().of(), once(root)).await?;
        assert!(
            blocks.len() > 1,
            "{turn}: the tree has blocks under its root"
        );
        for block in blocks {
            assert!(
                b.upstream_holds(&block).await?,
                "{turn}: the block {block} of the pointed tree is upstream"
            );
        }
        b.write("z-last").await?;
    }
    b.push().await?;
    a.sync(Download::QueriedRanges).await?;
    assert_eq!(a.reports(), Vec::<String>::new());
    expected.extend(ids(&["a1", "z-last"]));
    expected.sort();
    assert_eq!(a.read().await?, expected);
    a.whole().await?;
    Ok(())
}

#[dialog_common::test]
async fn it_pushes_its_primary_alone_with_the_trees_it_points_at() -> Result<()> {
    let seed = Seed::new(85);
    let _entropy = seed.entropy();
    plain_push_carries(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_pushes_its_primary_alone_with_the_trees_it_points_at_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(86);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    plain_push_carries(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// The one claim `a`'s primary holds of the layer after a sync is a
/// peer's, at a tree no replica and no remote holds. With `superseding`,
/// `a` had written the layer and the peer's claim replaced `a`'s own.
///
/// `b`'s push of the claim is refused with `Uncarried`, and leaves the
/// remote's head where it was; `b` publishes the head alone, as a peer of
/// an earlier release would. `a` syncs with [`Download::QueriedRanges`].
/// With `superseding`, `a` holds a tree of the layer, which the download
/// walks the claim's in step with: the pull cannot bring the tree and
/// fails with `Unbrought`, moving nothing, and `a` then syncs with
/// [`Download::MinimalRanges`], which adopts the head by reference.
/// Without, `a` holds no tree of the layer, and the download brings
/// nothing of it, as for a branch with no head: the sync lands. Either
/// way the layer stands at the claim, which is reported. A read of the layer
/// fails with `UnreadLayer`; a write into it, and a commit of a primary
/// fact with a layer fact, are refused whole with `LayerUnread` and
/// write nothing; a commit into the primary alone lands; across a
/// reopen. `b`'s own write into the layer is refused the same way. Once
/// `b` withdraws the claim, the layer stands nowhere: a write lands,
/// and every replica reads it alone, at one claim, with nothing
/// reported. What `a` wrote under the claim `b`'s replaced is in no
/// claim any more, and is read by neither.
///
/// Before the maintainer's ruling of 2026-12-16, the sync landed, the
/// claim was passed over, the layer read what `a` wrote before (pointed
/// at again beside the claim), and every write landed beside it.
async fn sole_unreadable_claim<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    superseding: bool,
) -> Result<()> {
    let (mut a, b) = pair(replicas);
    if superseding {
        a.write("a1").await?;
        a.sync(Download::QueriedRanges).await?;
        b.sync(Download::QueriedRanges).await?;
    }
    arrive(
        b.stack.primary(),
        &b.operator,
        pointer_at_nothing(&nowhere()),
    )
    .await?;
    b.stack.repoint(&b.operator).await?;
    let upstream = b.origin.branch("main").open().perform(&b.operator).await?;
    let published = upstream.fetch().perform(&b.operator).await?;
    let pushed = b.stack.primary().push().perform(&b.operator).await;
    assert!(
        matches!(
            &pushed,
            Err(PushError::Uncarried { layer, tree, .. }) if *layer == notes() && *tree == nowhere()
        ),
        "superseding {superseding}: {pushed:?}"
    );
    assert_eq!(upstream.fetch().perform(&b.operator).await?, published);
    b.bare_push().await?;

    let head = a.stack.primary().revision();
    let synced = a.synced(Download::QueriedRanges).await;
    if superseding {
        assert!(
            matches!(
                &synced,
                Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                    if *layer == notes() && *tree == nowhere()
            ),
            "{synced:?}"
        );
        assert_eq!(a.stack.primary().revision(), head, "nothing moved");
        a.synced(Download::MinimalRanges)
            .await
            .map_err(|error| anyhow!("a syncs by reference: {error}"))?;
    } else {
        // Holding no tree of the layer, the download walks nothing of
        // it, as for a branch with no head.
        synced.map_err(|error| anyhow!("a syncs: {error}"))?;
    }
    assert!(
        a.claims()
            .await?
            .iter()
            .any(|claim| claim.tree == nowhere())
    );

    a.commit(tagged("plain")).await?;
    for turn in ["live", "opened afresh"] {
        assert!(
            stands_unread(&a.reports(), &nowhere()),
            "superseding {superseding}, {turn}: {:?}",
            a.reports()
        );
        let read = read(&a.stack, &a.operator).await;
        assert!(unread_layer(&read, &nowhere()), "{turn}: {read:?}");
        let head = a.stack.primary().revision();
        let written = a.attempt(noted("a2", true)).await;
        assert!(
            unwritable_layer(&written, &nowhere()),
            "{turn}: {written:?}"
        );
        let mut both = tagged("both");
        both.merge(noted("a3", true));
        let written = a.attempt(both).await;
        assert!(
            unwritable_layer(&written, &nowhere()),
            "{turn}: {written:?}"
        );
        assert_eq!(
            a.stack.primary().revision(),
            head,
            "{turn}: nothing written"
        );
        assert_eq!(a.tags().await?, ids(&["plain"]), "{turn}");
        a.reopen().await?;
    }

    let written = b.attempt(noted("b1", true)).await;
    assert!(
        unwritable_layer(&written, &nowhere()),
        "b writes: {written:?}"
    );

    arrive(
        b.stack.primary(),
        &b.operator,
        pointer_withdrawn(&nowhere()),
    )
    .await?;
    b.stack.repoint(&b.operator).await?;
    b.sync(Download::QueriedRanges).await?;
    a.sync(Download::QueriedRanges).await?;
    a.write("a4").await?;
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    let mut replicas = replicas;
    let failures = unsettled(&mut replicas, &ids(&["a4"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_layer_whose_only_claim_names_content_it_cannot_read() -> Result<()> {
    for (value, superseding) in [(87, false), (88, true)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
        sole_unreadable_claim(replicas, superseding).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_layer_whose_only_claim_names_content_it_cannot_read_on_the_filesystem()
-> Result<()> {
    for (value, superseding) in [(89, false), (90, true)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let replicas = apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?;
        sole_unreadable_claim(replicas, superseding).await?;
    }
    Ok(())
}

/// The recoverable shape of the same: the peer's claim is a real write
/// whose tree is on no remote yet. `a` wrote the layer, `b` merged that,
/// wrote, and published its head without the tree. `a` syncs: its pull
/// follows [`Download::QueriedRanges`], cannot bring the tree the
/// claim names, and fails with `Unbrought`, naming the layer and the
/// tree; nothing moves, nothing is reported, `a` reads its own note and
/// its write lands on its own claim, across a reopen. Once `b` uploads
/// the tree, both read every note at one revision, with one claim and
/// nothing reported.
///
/// Before the maintainer's ruling of 2026-12-16, the sync landed, `b`'s
/// claim replaced `a`'s own and was passed over, and `a` wrote beside
/// it. Before that, `a` read nothing of the layer and its writes were
/// refused with `UnboundLayer` until the peer uploaded.
async fn tree_not_uploaded<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.write("b1").await?;
    b.bare_push().await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");

    let head = a.stack.primary().revision();
    let synced = a.synced(Download::QueriedRanges).await;
    assert!(
        matches!(
            &synced,
            Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                if *layer == notes() && *tree == theirs.tree
        ),
        "{synced:?}"
    );
    assert_eq!(a.stack.primary().revision(), head, "nothing moved");
    assert!(a.reports().is_empty(), "{:?}", a.reports());
    assert_eq!(a.read().await?, ids(&["a1"]));
    a.write("a2").await?;
    for turn in ["live", "opened afresh"] {
        assert_eq!(a.read().await?, ids(&["a1", "a2"]), "{turn}");
        assert!(
            !a.claims()
                .await?
                .iter()
                .any(|claim| claim.tree == theirs.tree),
            "{turn}: b's claim did not land"
        );
        assert!(a.reports().is_empty(), "{turn}: {:?}", a.reports());
        a.reopen().await?;
    }

    b.upload_layer().await?;
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    let mut replicas = replicas;
    let failures = unsettled(&mut replicas, &ids(&["a1", "a2", "b1"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_sync_of_a_claim_whose_tree_is_on_no_remote_yet() -> Result<()> {
    let seed = Seed::new(91);
    let _entropy = seed.entropy();
    tree_not_uploaded(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_sync_of_a_claim_whose_tree_is_on_no_remote_yet_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(92);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    tree_not_uploaded(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// `a` pulls from two upstreams, and one cannot be reached. Its sync
/// lands what the other brings, here a head that points the layer at
/// `b`'s revision, and fails with `PullError::Partial` naming the one
/// upstream. The next commit through the stack lands, and `a` reads
/// every note. With the upstream gone from what it tracks, both replicas
/// settle.
///
/// Before, the sync returned the failure without reading the layers
/// where the head the pull left points them, so the stack went on
/// holding them as the head before pointed them, and the next commit
/// was refused once with "Version mismatch ... found an unknown state".
async fn partial_pull<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;

    a.lose_an_upstream().await?;
    let head = a.stack.primary().revision();
    let synced = a
        .stack
        .sync(Download::QueriedRanges)
        .perform(&a.operator)
        .await;
    assert!(
        matches!(
            &synced,
            Err(SyncError::Pull(PullError::Partial { unreached, .. })) if unreached.len() == 1
        ),
        "{synced:?}"
    );
    assert_ne!(
        a.stack.primary().revision(),
        head,
        "what the reachable upstream brought landed"
    );
    a.write("a2").await?;
    assert_eq!(a.read().await?, ids(&["a1", "a2", "b1"]));

    a.regain_the_upstream().await?;
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    let mut replicas = replicas;
    let failures = unsettled(&mut replicas, &ids(&["a1", "a2", "b1"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_commits_after_a_sync_that_could_not_pull_every_upstream() -> Result<()> {
    let seed = Seed::new(93);
    let _entropy = seed.entropy();
    partial_pull(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_commits_after_a_sync_that_could_not_pull_every_upstream_on_the_filesystem() -> Result<()>
{
    let seed = Seed::new(94);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    partial_pull(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A block this replica holds that does not verify fails loudly,
/// whoever wrote the claim that names it; a block it does not hold is a
/// claim it cannot read, whatever a remote answers for it.
///
/// `a` holds its own claim, whose tree it wrote and holds, and `b`'s,
/// whose tree it has fetched no block of. Read through a store that
/// answers the root of `a`'s own tree with bytes that are not it, the
/// stack does not open, with the verification failure, nothing reported
/// in its place and nothing written; the same for the root of `b`'s
/// tree, were `a` to hold it so. Read through a store that does not
/// hold the root of `b`'s tree while the remote answers bytes that are
/// not it, the stack opens: the claim, the newest, is reported and the
/// layer stands at it. A read of the layer fails with `UnreadLayer` and
/// a write into it is refused with `LayerUnread`, each naming the layer
/// and the tree whose root did not verify, and the write writes nothing.
///
/// Before the maintainer's ruling of 2026-12-16, the claim was passed
/// over: `a` read its own notes and its write landed beside the claim.
///
/// Before, a verification failure was content this replica cannot read
/// wherever the bytes came from: a replica whose own block had rotted
/// opened with the claim passed over, or with the layer set aside when
/// the claim was its only one, read nothing of what it had written and
/// said only that a claim could not be read.
async fn corruption_held_or_not<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    for id in ["b1", "b2", "b3", "b4"] {
        b.write(id).await?;
    }
    b.sync(Download::QueriedRanges).await?;
    a.write("a2").await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    a.pull_unfetched().await?;
    assert_eq!(a.claims().await?.len(), 2, "a holds its claim and b's");
    let own_root = Blake3Hash::from(*own.tree.hash());
    let their_root = Blake3Hash::from(*theirs.tree.hash());

    for (whose, root) in [("its own", &own_root), ("the peer's", &their_root)] {
        let failing = Failing::new(a.operator.clone());
        failing.fault(root.clone(), Fault::Corrupt);
        let branch = a.repository.branch("main").open().perform(&failing).await?;
        let head = branch.revision();
        let opened = branch.stack().perform(&failing).await;
        assert!(
            matches!(&opened, Err(error) if unverified(error)),
            "{whose} tree, held and not verifying: {:?}",
            opened
                .as_ref()
                .map(|_| "opened")
                .map_err(|error| format!("{error:?}"))
        );
        assert!(
            failing.failed() >= 2,
            "{whose}: the read was asked again locally"
        );
        branch.refresh(&failing).await?;
        assert_eq!(
            branch.revision(),
            head,
            "{whose}: a failed open writes nothing"
        );
    }

    let failing = Failing::new(a.operator.clone());
    failing.fault(their_root, Fault::Tampered);
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let head = branch.revision();
    let stack = branch.stack().perform(&failing).await?;
    assert!(
        stands_unread(&a_reports(&stack), &theirs.tree),
        "{:?}",
        a_reports(&stack)
    );
    assert_eq!(branch.revision(), head, "opening writes nothing");
    let read = read(&stack, &failing).await;
    assert!(
        matches!(
            read.as_ref().map_err(|error| error.downcast_ref::<dialog_query::EvaluationError>()),
            Err(Some(dialog_query::EvaluationError::UnreadLayer { layer, tree, reason }))
                if *layer == notes() && *tree == theirs.tree.to_string()
                    && reason.contains("did not match")
        ),
        "{read:?}"
    );
    let written = stack
        .transaction()
        .assert(noted("a3", true))
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map(|_| ());
    assert!(
        matches!(
            &written,
            Err(CommitError::LayerUnread { layer, tree, reason })
                if *layer == notes() && *tree == theirs.tree && reason.contains("did not match")
        ),
        "{written:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "the refused write wrote nothing");
    let claims = pointed(
        &branch.archive(),
        &branch.revision().expect("a head").tree,
        &notes(),
        crate::erased(&a.operator),
    )
    .await?;
    assert!(
        claims.iter().any(|claim| claim.tree == theirs.tree),
        "the claim it could not read stands"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_fails_on_a_block_it_holds_that_does_not_verify_and_refuses_one_it_does_not_hold()
-> Result<()> {
    let seed = Seed::new(95);
    let _entropy = seed.entropy();
    corruption_held_or_not(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_fails_on_a_block_it_holds_that_does_not_verify_and_refuses_one_it_does_not_hold_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(96);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    corruption_held_or_not(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?)
        .await
}

/// The one claim `a`'s primary holds of the layer is `a`'s own, and it
/// is the only claim: no peer wrote the layer.
///
/// Read through a store that answers the root of its tree with bytes
/// that are not it, the stack does not open, with the verification
/// failure, and nothing is written: the layer is not set aside in place
/// of the failure. The same for a block under the root.
///
/// Read through a store in which no block under the root is held, and
/// no remote holds one, the stack opens: the claim is the newest, and
/// the layer stands at it and is reported. A read of the layer fails
/// with `UnreadLayer`, naming the layer, the tree and a block under its
/// root, in a reason that says what the read met and names no commit,
/// and a write into the layer is refused with `LayerUnread`,
/// writing nothing. Once the blocks read again, `a` reads every note,
/// with one claim and nothing reported.
///
/// Before the layers re-review of round 5, the read's reason began
/// "Fact decode failed during commit". Before the maintainer's ruling of
/// 2026-12-16, the claim was passed over and a write into the layer
/// landed beside it. Before that, the layer was set aside, read as
/// nothing and refused every write with `UnboundLayer`; and where the
/// root read and a block under it was absent, the layer read and a write
/// into it failed with "Tree operation failed: ... Block not found in
/// storage".
async fn own_sole_claim<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, b) = pair(replicas);
    let (notes_of_a, expected) = many("a");
    a.commit(notes_of_a).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    assert_eq!(a.claims().await?.len(), 1);
    let root = Blake3Hash::from(*own.tree.hash());
    let under: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root)
            .collect();
    assert!(!under.is_empty(), "a's tree has blocks under its root");

    for (which, blocks) in [
        ("the root", vec![root.clone()]),
        ("a block under it", under.clone()),
    ] {
        let failing = Failing::new(a.operator.clone());
        for block in blocks {
            failing.fault(block, Fault::Corrupt);
        }
        let branch = a.repository.branch("main").open().perform(&failing).await?;
        let head = branch.revision();
        let opened = branch.stack().perform(&failing).await;
        assert!(
            matches!(&opened, Err(error) if unverified(error)),
            "{which}, held and not verifying: {:?}",
            opened
                .as_ref()
                .map(|stack| format!("opened, reporting {:?}", stack.set_aside()))
                .map_err(|error| format!("{error:?}"))
        );
        branch.refresh(&failing).await?;
        assert_eq!(
            branch.revision(),
            head,
            "{which}: a failed open writes nothing"
        );
    }

    let failing = Failing::new(a.operator.clone());
    for block in &under {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let head = branch.revision();
    let stack = branch.stack().perform(&failing).await?;
    let reports = |stack: &Stack| -> Vec<String> {
        stack
            .set_aside()
            .into_iter()
            .filter(|aside| aside.layer == notes())
            .map(|aside| aside.reason)
            .collect()
    };
    assert!(
        stands_unread(&reports(&stack), &own.tree),
        "{:?}",
        reports(&stack)
    );
    assert_eq!(branch.revision(), head, "opening writes nothing");
    let read = read(&stack, &failing).await;
    assert!(
        under
            .iter()
            .any(|block| unread_layer_at(&read, &own.tree, block.as_bytes())),
        "{read:?}"
    );
    assert!(
        matches!(
            read.as_ref()
                .map_err(|error| error.downcast_ref::<dialog_query::EvaluationError>()),
            Err(Some(dialog_query::EvaluationError::UnreadLayer { reason, .. }))
                if !reason.to_lowercase().contains("commit")
        ),
        "the reason speaks of the read: {read:?}"
    );
    let written = stack
        .transaction()
        .assert(noted("z-beside", true))
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map(|_| ());
    assert!(
        under
            .iter()
            .any(|block| unwritable_layer_at(&written, &own.tree, block.as_bytes())),
        "{written:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "a refused write writes nothing");
    assert!(
        stands_unread(&reports(&stack), &own.tree),
        "{:?}",
        reports(&stack)
    );

    // The blocks read again: the layer reads every note.
    a.reopen().await?;
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    let mut replicas = replicas;
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_fails_on_its_own_claim_that_does_not_verify_and_refuses_one_it_cannot_reach()
-> Result<()> {
    let seed = Seed::new(97);
    let _entropy = seed.entropy();
    own_sole_claim(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_fails_on_its_own_claim_that_does_not_verify_and_refuses_one_it_cannot_reach_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(98);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    own_sole_claim(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A write merges a claim this replica could not read before and can
/// read now, as a sync does. `a` holds its own claim and `b`'s, whose
/// tree it has not fetched, and loses the remote: `b`'s claim, the
/// newest, is reported and the layer stands at it, so a read of the
/// layer fails with `UnreadLayer` and a write into it is refused with
/// `LayerUnread`, writing nothing. The remote returns, and `a` writes,
/// with no sync and no reopen: the write reads `b`'s claim, merges it
/// and lands on the merged revision. `a` reads every note of both,
/// holds one claim and reports nothing.
///
/// Before the maintainer's ruling of 2026-12-16, `b`'s claim was passed
/// over offline, and `a` read its own side.
///
/// Before, a write left a claim the stack had read as unreadable where
/// it was, however the remote stood: the claim was merged by the next
/// sync or reopen alone, and until then `a` read its own side.
async fn write_merges<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    for id in ["b1", "b2", "b3", "b4"] {
        b.write(id).await?;
    }
    b.sync(Download::QueriedRanges).await?;
    a.write("a2").await?;
    a.pull_unfetched().await?;
    let routes = a
        .stack
        .primary()
        .tracking()
        .content()
        .expect("a tracks the remote");
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    a.offline().await?;
    assert!(
        stands_unread(&a.reports(), &theirs.tree),
        "{:?}",
        a.reports()
    );
    let read = read(&a.stack, &a.operator).await;
    assert!(unread_layer(&read, &theirs.tree), "{read:?}");
    let head = a.stack.primary().revision();
    let written = a.attempt(noted("offline", true)).await;
    assert!(unwritable_layer(&written, &theirs.tree), "{written:?}");
    assert_eq!(a.stack.primary().revision(), head, "nothing written");

    a.stack
        .primary()
        .tracking()
        .checkpoint()
        .publish(routes, &a.operator)
        .await?;
    a.write("a3").await?;
    let every = ids(&["a1", "a2", "a3", "b1", "b2", "b3", "b4"]);
    assert_eq!(a.read().await?, every);
    assert_eq!(a.claims().await?.len(), 1, "the write merged b's claim");
    assert_eq!(a.reports(), Vec::<String>::new());
    a.reopen().await?;
    assert_eq!(a.read().await?, every);
    assert_eq!(a.reports(), Vec::<String>::new());
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_claim_it_can_read_again_in_its_next_write() -> Result<()> {
    let seed = Seed::new(99);
    let _entropy = seed.entropy();
    write_merges(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_merges_a_claim_it_can_read_again_in_its_next_write_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(100);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    write_merges(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A rule that reads, in `memory:notes`, the `doc/note` of the document
/// a `cmd.ping/target` names, and writes it as the command's `log/seen`
/// in the primary.
fn seen_note() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
        "when": [
            {
                "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "target": { "?": { "name": "doc" } }
                }
            },
            {
                "assert": { "with": { "note": {
                    "the": "doc/note", "as": "text:", "in": "memory:notes"
                } } },
                "where": {
                    "this": { "?": { "name": "doc" } },
                    "note": { "?": { "name": "seen" } }
                }
            }
        ]
    }))?)
}

/// `cmd.ping/target` of `cmd:<id>`, the document `doc:<id>`, in the
/// primary.
fn ping(id: &str) -> Changes {
    let mut changes = Changes::new();
    changes.associate(
        "cmd.ping/target".parse().unwrap(),
        format!("cmd:{id}").parse().unwrap(),
        Value::Entity(format!("doc:{id}").parse().unwrap()),
        Cardinality::Many,
    );
    changes
}

/// A commit whose rule reads a range of a layer's tree that the stack
/// reads nowhere on its own account, where a block is on no store. The
/// tree reads wherever the stack reads it, so the stack opens with
/// nothing reported and a commit firing no rule lands. A commit firing
/// the rule meets the block: it lands without that firing, and the claim
/// naming the tree, the layer's newest and only one, is reported: the
/// layer stands at it. So does one after it, and one through an
/// invocation. The rule fires once on each when the blocks read. A commit
/// that writes the rule's trigger into the session, which no later one
/// finds, is refused with `UnreadLayer`, naming the layer, the tree and the
/// block, on its first run and the run after it, and writes nothing.
///
/// Until #1598 every one of them was refused so.
///
/// Before the layers re-review of round 5, the first run was refused as
/// one whose layers moved under it (`VersionMismatch`), and only the run
/// after it with `UnreadLayer`, though no run could land. Before the
/// maintainer's ruling of 2026-12-16, the claim was passed over, and the
/// commit run again, or through an invocation, landed reading nothing
/// of the layer. Before that, the commit failed with
/// "Commit-time induction failed: ... Block not found in storage"
/// however often it was run.
async fn rule_body_reads<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, _) = pair(replicas);
    let (notes_of_a, written) = many("a");
    a.commit(notes_of_a).await?;
    let mut rule = Changes::new();
    seen_note()?.assert(&mut rule);
    arrive(a.stack.primary(), &a.operator, rule).await?;
    a.stack.repoint(&a.operator).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*own.tree.hash());
    let reports = |stack: &Stack| -> Vec<String> {
        stack
            .set_aside()
            .into_iter()
            .filter(|aside| aside.layer == notes())
            .map(|aside| aside.reason)
            .collect()
    };

    // What the stack reads of the tree on its own account: as it opens,
    // and in a commit that fires no rule.
    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    let stack = branch.stack().perform(&recording).await?;
    stack
        .transaction()
        .assert(tagged("plain"))
        .commit()
        .publish()
        .perform(&recording)
        .await?;
    let own_reads = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !own_reads.contains(block))
            .collect();
    assert!(
        !beyond.is_empty(),
        "the tree has blocks the stack reads nowhere on its own account"
    );

    let mut pings = Changes::new();
    for id in [&written[0], &written[MANY / 2], &written[MANY - 1]] {
        pings.merge(ping(id));
    }
    let absent = || {
        let failing = Failing::new(a.operator.clone());
        for block in &beyond {
            failing.fault(block.clone(), Fault::Absent);
        }
        failing
    };

    let failing = absent();
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    assert_eq!(
        reports(&stack),
        Vec::<String>::new(),
        "the tree reads where the stack reads it"
    );
    stack
        .transaction()
        .assert(tagged("quiet"))
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    branch.refresh(&failing).await?;
    let head = branch.revision();
    let unread = |refused: &Result<(), CommitError>| {
        beyond.iter().any(|block| {
            let block = block.as_bytes().to_base58();
            matches!(
                refused,
                Err(CommitError::Fact(DialogCorpusError::UnreadLayer { layer, tree, reason }))
                    if *layer == notes() && *tree == own.tree.to_string() && reason.contains(&block)
            )
        })
    };
    for run in ["first", "second"] {
        let refused = stack
            .transaction()
            .assert(ping(&written[1]).into_layer("session:".parse()?))
            .commit()
            .publish()
            .perform(&failing)
            .await
            .map(|_| ());
        assert!(unread(&refused), "the {run} run: {refused:?}");
        branch.refresh(&failing).await?;
        assert_eq!(branch.revision(), head, "the {run} run wrote nothing");
        assert_eq!(
            reports(&stack),
            Vec::<String>::new(),
            "the {run} run: the layer reads as before"
        );
    }

    // A stack that has not met the block yet.
    let failing = absent();
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    assert_eq!(reports(&stack), Vec::<String>::new());
    let before = branch.revision();
    stack
        .transaction()
        .assert(pings)
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    branch.refresh(&failing).await?;
    assert_ne!(branch.revision(), before, "the commit landed");
    assert!(
        stands_unread(&reports(&stack), &own.tree),
        "{:?}",
        reports(&stack)
    );
    stack
        .assert(ping(&written[MANY / 2 + 1]))
        .perform(&failing)
        .await?;
    branch.refresh(&failing).await?;
    assert_eq!(seen_notes(&a).await?, 0, "none fired");

    // With the rule waiting already, what no later commit finds is refused
    // all the same.
    for stack in [stack, branch.stack().perform(&failing).await?] {
        let refused = stack
            .transaction()
            .assert(ping(&written[1]).into_layer("session:".parse()?))
            .commit()
            .publish()
            .perform(&failing)
            .await
            .map(|_| ());
        assert!(unread(&refused), "{refused:?}");
    }

    // The blocks read again.
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&a.operator)
        .await?;
    for id in ["back", "after"] {
        let stack = branch.stack().perform(&a.operator).await?;
        stack
            .transaction()
            .assert(tagged(id))
            .commit()
            .publish()
            .perform(&a.operator)
            .await?;
        branch.refresh(&a.operator).await?;
        assert_eq!(seen_notes(&a).await?, 4, "{id}");
    }
    Ok(())
}

/// How many `log/seen` rows the primary of `a` holds.
async fn seen_notes<S: PeerSpace>(a: &Apart<S>) -> Result<usize> {
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&a.operator)
        .await?;
    branch.refresh(&a.operator).await?;
    let selector = Selector::new().the("log/seen".parse()?);
    let rows = branch.claims().select(selector).perform(&a.operator);
    Ok(rows.await?.collect::<Vec<_>>().await.len())
}

#[dialog_common::test]
async fn it_lands_a_commit_whose_rule_cannot_read_through_a_claims_tree() -> Result<()> {
    let seed = Seed::new(101);
    let _entropy = seed.entropy();
    rule_body_reads(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_lands_a_commit_whose_rule_cannot_read_through_a_claims_tree_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(102);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    rule_body_reads(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A retraction from a layer's tree that does not read through where
/// the retraction reads it: a block of the replica's own claim, the
/// layer's newest, is on no store, under a range the stack reads nowhere
/// on its own account, so the stack opens with nothing reported. The
/// retraction meets the block and is refused as any write into a layer
/// standing at a tree that does not read: with `LayerUnread`, naming the
/// layer, the tree and the block, on its first run and every run after
/// it, writing nothing. The stack reads the layer as before, with nothing
/// reported. An assertion into the layer is then refused alike. Once the blocks read again, the
/// note is still there, at one claim, and nothing is reported.
///
/// Before the layers re-review of round 5, the retraction failed with
/// `RetractionUnread` and held the tree as nothing, so an assertion run
/// first was refused with `LayerUnread` and a retraction run first with
/// `RetractionUnread`: one cause, two errors, by order. Before the
/// maintainer's ruling of 2026-12-16, the assertion landed beside the
/// claim, which was passed over.
///
/// Landed beside the claim, the retraction was dropped without a word
/// and the note was back at the next merge; refused as a commit whose
/// layers moved under it (`VersionMismatch`), with the tree passed over,
/// the retraction run again landed beside it to the same end.
async fn retraction_through<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _) = pair(replicas);
    let (notes_of_a, expected) = many("a");
    a.commit(notes_of_a).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*own.tree.hash());
    let reports = |stack: &Stack| -> Vec<String> {
        stack
            .set_aside()
            .into_iter()
            .filter(|aside| aside.layer == notes())
            .map(|aside| aside.reason)
            .collect()
    };

    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    let stack = branch.stack().perform(&recording).await?;
    stack
        .transaction()
        .assert(tagged("plain"))
        .commit()
        .publish()
        .perform(&recording)
        .await?;
    let own_reads = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !own_reads.contains(block))
            .collect();
    assert!(
        !beyond.is_empty(),
        "the tree has blocks the stack reads nowhere on its own account"
    );

    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    assert_eq!(reports(&stack), Vec::<String>::new());
    let head = branch.revision();
    for run in ["first", "second"] {
        let refused = stack
            .transaction()
            .assert(noted(&expected[MANY / 2], false))
            .commit()
            .publish()
            .perform(&failing)
            .await;
        let refused = refused.map(|_| ());
        assert!(
            beyond
                .iter()
                .any(|block| unwritable_layer_at(&refused, &own.tree, block.as_bytes())),
            "{run}: {refused:?}"
        );
        branch.refresh(&failing).await?;
        assert_eq!(
            branch.revision(),
            head,
            "{run}: the refused retraction wrote nothing"
        );
        assert_eq!(
            reports(&stack),
            Vec::<String>::new(),
            "{run}: the layer reads as before"
        );
    }
    let written = stack
        .transaction()
        .assert(noted("z-beside", true))
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map(|_| ());
    assert!(
        beyond
            .iter()
            .any(|block| unwritable_layer_at(&written, &own.tree, block.as_bytes())),
        "{written:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(
        branch.revision(),
        head,
        "the refused assertion wrote nothing"
    );

    // The blocks read again.
    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    assert_eq!(a.read().await?, expected);
    assert_eq!(a.reports(), Vec::<String>::new());
    assert_eq!(a.claims().await?.len(), 1);
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_retraction_from_a_tree_it_cannot_read_through() -> Result<()> {
    let seed = Seed::new(103);
    let _entropy = seed.entropy();
    retraction_through(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_retraction_from_a_tree_it_cannot_read_through_on_the_filesystem() -> Result<()>
{
    let seed = Seed::new(104);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    retraction_through(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A replica holds the blocks of its layer that a read of every note needs,
/// and not all a write reads, and no store answers for the rest: the remote is
/// away. A new note, one more of a document that has one, and a retraction are
/// each refused with `LayerUnread`, naming a block that is missing, and write
/// nothing. After each the open stack reads every note as before, and reports
/// nothing. Once the blocks are to be had, with no sync and no new open, it
/// reads them still, and the same write lands.
///
/// Until #2343 the first refusal held the layer's tree as one that does not
/// read, and every read of the layer failed until the next sync or open.
async fn refused_writes_leave_reads<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _) = pair(replicas);
    let (notes_of_a, mut expected) = many("a");
    a.commit(notes_of_a).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*own.tree.hash());
    let open = async |env: &Failing<Peer<S, Session>>| {
        let branch = a.repository.branch("main").open().perform(env).await?;
        let stack = branch.stack().perform(env).await?;
        anyhow::Ok((branch, stack))
    };

    let recording = Failing::new(a.operator.clone());
    let (_, stack) = open(&recording).await?;
    assert_eq!(read(&stack, &recording).await?, expected);
    let read_blocks = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !read_blocks.contains(block))
            .collect();
    assert!(!beyond.is_empty(), "a read of the notes leaves blocks out");

    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let (branch, stack) = open(&failing).await?;
    let head = branch.revision();
    let held = &expected[MANY / 2];
    let mut again = Changes::new();
    AttributeStatement {
        the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
        of: format!("doc:{held}").parse().unwrap(),
        is: Value::String(format!("again {held}")),
        cardinality: Some(Cardinality::Many),
    }
    .at(notes())
    .assert(&mut again);
    let write = async |changes: Changes| {
        let transaction = stack.transaction().assert(changes);
        let landed = transaction.commit().publish().perform(&failing).await;
        landed.map(|_| ())
    };
    assert_eq!(read(&stack, &failing).await?, expected, "before");
    for (what, changes) in [
        ("a new note", noted("z-new", true)),
        ("a second note", again),
        ("a retraction", noted(held, false)),
        ("a new note again", noted("z-new", true)),
    ] {
        let refused = write(changes).await;
        assert!(
            beyond
                .iter()
                .any(|block| unwritable_layer_at(&refused, &own.tree, block.as_bytes())),
            "{what}: {refused:?}"
        );
        assert_eq!(read(&stack, &failing).await?, expected, "after {what}");
        assert_eq!(stack.set_aside(), Vec::new(), "after {what}");
        branch.refresh(&failing).await?;
        assert_eq!(branch.revision(), head, "{what} wrote nothing");
    }

    failing.heal();
    assert_eq!(read(&stack, &failing).await?, expected, "within reach");
    write(noted("z-new", true)).await?;
    expected.push("z-new".into());
    assert_eq!(read(&stack, &failing).await?, expected, "it lands");
    a.reopen().await?;
    assert_eq!(a.read().await?, expected);
    assert_eq!(a.claims().await?.len(), 1);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_layer_as_before_after_a_refused_write() -> Result<()> {
    let seed = Seed::new(2343);
    let _entropy = seed.entropy();
    refused_writes_leave_reads(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_reads_a_layer_as_before_after_a_refused_write_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(2344);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    refused_writes_leave_reads(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?)
        .await
}

/// A commit into the primary fires an effect that reads the layer, and the
/// block it asks for is on no store within reach. The commit lands, the effect
/// waits and the layer is reported. A read of every note, which needs no such
/// block, answers as before, a subscription to them holds what it held, and the
/// read still answers once the block is to be had, with
/// no sync and no new open. After a sync the effect fires.
async fn waiting_effects_leave_reads<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _) = pair(replicas);
    let (notes_of_a, expected) = many("a");
    a.commit(notes_of_a).await?;
    let mut rule = Changes::new();
    seen_note()?.assert(&mut rule);
    arrive(a.stack.primary(), &a.operator, rule).await?;
    a.stack.repoint(&a.operator).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*own.tree.hash());
    let open = async |env: &Failing<Peer<S, Session>>| {
        let branch = a.repository.branch("main").open().perform(env).await?;
        anyhow::Ok(branch.stack().perform(env).await?)
    };

    let every = || {
        let the = Term::from(QueryRelation::from("doc/note".parse::<Relation>().unwrap()));
        let query = the
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v"));
        AttributeQuery::from(query).with_layer(Term::Constant(Value::Entity(notes())))
    };

    let recording = Failing::new(a.operator.clone());
    let stack = open(&recording).await?;
    assert_eq!(read(&stack, &recording).await?, expected);
    let _every = stack.subscribe(every());
    stack.settle(&recording).await?;
    let read_blocks = recording.asked();
    let failing = Failing::new(a.operator.clone());
    let blocks = reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone())).await?;
    for block in blocks {
        if block != root && !read_blocks.contains(&block) {
            failing.fault(block, Fault::Absent);
        }
    }
    let stack = open(&failing).await?;
    let mut live = stack.subscribe(every());
    stack.settle(&failing).await?;
    let first: usize = live.poll().iter().map(|delta| delta.asserted.len()).sum();
    assert_eq!(first, MANY, "the subscription holds every note");
    for id in [&expected[3], &expected[MANY / 2]] {
        let transaction = stack.transaction().assert(ping(id));
        transaction.commit().publish().perform(&failing).await?;
        assert_eq!(read(&stack, &failing).await?, expected, "after {id}");
        stack.settle(&failing).await?;
        let mut changes = live.poll().into_iter();
        assert!(
            changes.all(|delta| delta.asserted.is_empty() && delta.retracted.is_empty()),
            "the subscription holds them after {id}"
        );
        let aside: Vec<Entity> = stack.set_aside().into_iter().map(|it| it.layer).collect();
        assert_eq!(aside, [notes()], "the layer is reported after {id}");
    }
    assert_eq!(seen_notes(&a).await?, 0, "both wait");

    failing.heal();
    assert_eq!(read(&stack, &failing).await?, expected, "within reach");
    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    a.commit(tagged("after")).await?;
    assert_eq!(seen_notes(&a).await?, 2, "both fired");
    assert_eq!(a.read().await?, expected);
    assert_eq!(a.reports(), Vec::<String>::new());
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_layer_as_before_while_an_effect_waits_for_it() -> Result<()> {
    let seed = Seed::new(2345);
    let _entropy = seed.entropy();
    waiting_effects_leave_reads(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_reads_a_layer_as_before_while_an_effect_waits_for_it_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(2346);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    waiting_effects_leave_reads(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?)
        .await
}

/// The blocks of a replica's own claim, the layer's newest, are on no
/// store but for the ones the stack reads on its own account, so it opens
/// with nothing reported. An assertion into the layer, a retraction from
/// it and a rule reading it each read one that is missing. The assertion
/// and the retraction are refused with `LayerUnread`, naming the layer, the
/// tree and a missing block, whatever order they run in, on the first run of
/// each and the run after it, and write nothing. The commit whose rule reads
/// the layer, writing nothing into it, lands, and its rule waits: from then on
/// the layer stands at the tree and is reported, which neither refused write
/// brings about. The assertion writes the attribute the rule reads, so it
/// fires the rule, whose read may meet a block before the write does: the
/// write is refused as a write all the same.
///
/// Before the layers re-review of round 5, one cause had up to four
/// outcomes, by what ran before: a write gave `LayerUnread`, or
/// `VersionMismatch` on its first run when it fired the rule; a rule read
/// gave `VersionMismatch` on its first run and `Fact(UnreadLayer)` after it,
/// which it gave on both until #1598; a retraction gave
/// `RetractionUnread`, which did not hold the tree as unread, so what
/// ran after it saw nothing.
async fn missing_blocks<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    #[derive(Debug, Clone, Copy)]
    enum Write {
        Assertion,
        Retraction,
        RuleRead,
    }
    use Write::{Assertion, Retraction, RuleRead};

    let (a, _) = pair(replicas);
    let (notes_of_a, written) = many("a");
    a.commit(notes_of_a).await?;
    let mut rule = Changes::new();
    seen_note()?.assert(&mut rule);
    arrive(a.stack.primary(), &a.operator, rule).await?;
    a.stack.repoint(&a.operator).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*own.tree.hash());
    let reports = |stack: &Stack| -> Vec<String> {
        stack
            .set_aside()
            .into_iter()
            .filter(|aside| aside.layer == notes())
            .map(|aside| aside.reason)
            .collect()
    };

    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    let stack = branch.stack().perform(&recording).await?;
    stack
        .transaction()
        .assert(tagged("plain"))
        .commit()
        .publish()
        .perform(&recording)
        .await?;
    let own_reads = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !own_reads.contains(block))
            .collect();

    // The three touch one document's note.
    let document = &written[MANY / 2];
    let changes = |write: Write| match write {
        Assertion => {
            let mut changes = Changes::new();
            AttributeStatement {
                the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
                of: format!("doc:{document}").parse().unwrap(),
                is: Value::String(format!("again {document}")),
                cardinality: Some(Cardinality::Many),
            }
            .at(notes())
            .assert(&mut changes);
            changes
        }
        Retraction => noted(document, false),
        RuleRead => ping(document),
    };
    let run = |stack: Stack, failing: Failing<Peer<S, Session>>, write: Write| async move {
        stack
            .transaction()
            .assert(changes(write))
            .commit()
            .publish()
            .perform(&failing)
            .await
            .map(|_| ())
    };
    let open = |faulted: Vec<Blake3Hash>| {
        let a = &a;
        async move {
            let failing = Failing::new(a.operator.clone());
            for block in faulted {
                failing.fault(block, Fault::Absent);
            }
            let branch = a.repository.branch("main").open().perform(&failing).await?;
            let stack = branch.stack().perform(&failing).await?;
            anyhow::Ok((failing, branch, stack))
        }
    };

    // The blocks each of the three meets: every one the stack does not read
    // on its own account is missing, and each write is refused at one. They
    // need not meet the same one: a retraction and a rule's read share none.
    let missing = |shown: &str| {
        beyond
            .iter()
            .filter(|block| shown.contains(&block.as_bytes().to_base58()))
            .count()
            == 1
    };
    for write in [Assertion, Retraction] {
        let (failing, _, stack) = open(beyond.clone()).await?;
        let refused = run(stack, failing, write).await;
        assert!(
            missing(&shown(&refused)),
            "{write:?} names one block: {refused:?}"
        );
    }

    let answered_as = |write: Write, outcome: &Result<(), CommitError>| match write {
        Assertion | Retraction => beyond
            .iter()
            .any(|block| unwritable_layer_at(outcome, &own.tree, block.as_bytes())),
        RuleRead => outcome.is_ok(),
    };
    let variant = |outcome: &Result<(), CommitError>| match outcome {
        Ok(()) => "landed".to_string(),
        Err(CommitError::LayerUnread { .. }) => "LayerUnread".to_string(),
        Err(CommitError::RetractionUnread { .. }) => "RetractionUnread".to_string(),
        Err(CommitError::Fact(DialogCorpusError::UnreadLayer { .. })) => {
            "Fact(UnreadLayer)".to_string()
        }
        Err(error) => format!("{error:?}"),
    };
    let mut wrong = Vec::new();
    for order in [
        [Assertion, Retraction, RuleRead],
        [Assertion, RuleRead, Retraction],
        [Retraction, Assertion, RuleRead],
        [Retraction, RuleRead, Assertion],
        [RuleRead, Assertion, Retraction],
        [RuleRead, Retraction, Assertion],
    ] {
        let (failing, branch, stack) = open(beyond.clone()).await?;
        assert_eq!(reports(&stack), Vec::<String>::new(), "{order:?}: opens");
        let mut head = branch.revision();
        let mut waits = false;
        for write in order {
            waits |= matches!(write, RuleRead);
            for attempt in ["first", "second"] {
                let refused = run(stack.clone(), failing.clone(), write).await;
                if !answered_as(write, &refused) {
                    wrong.push(format!(
                        "{order:?}, {write:?}, {attempt} run: {}",
                        variant(&refused)
                    ));
                }
                branch.refresh(&failing).await?;
                match write {
                    RuleRead => head = branch.revision(),
                    Assertion | Retraction => assert_eq!(
                        branch.revision(),
                        head,
                        "{order:?}, {write:?}, {attempt} run: nothing written"
                    ),
                }
                let reported = reports(&stack);
                assert!(
                    match waits {
                        true => stands_unread(&reported, &own.tree),
                        false => reported.is_empty(),
                    },
                    "{order:?}, {write:?}, {attempt} run: {reported:?}"
                );
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_answers_each_write_through_a_missing_block_alike_in_any_order() -> Result<()> {
    let seed = Seed::new(4171);
    let _entropy = seed.entropy();
    missing_blocks(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_answers_each_write_through_a_missing_block_alike_in_any_order_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(4172);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    missing_blocks(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// [`quiesce`], for replicas of which one published a head without the
/// tree it points the layer at: each replica uploads the tree it stands
/// at after each of its syncs, as a peer that carries its trees at last.
/// A push uploads what a tree adds over one the remote is taken to
/// hold, so a tree that never reached the remote leaves every tree
/// built on it short of the same blocks until one is uploaded whole.
async fn quiesce_uploading<S: PeerSpace>(replicas: &[Apart<S>]) -> Result<()> {
    let mut refused = Vec::new();
    for round in 0..replicas.len() + 6 {
        let state = |replicas: &[Apart<S>]| -> Vec<_> {
            replicas
                .iter()
                .map(|replica| {
                    (
                        replica.stack.pointed(&notes()),
                        replica.stack.primary().revision(),
                        replica.reports(),
                    )
                })
                .collect()
        };
        // Every tree a replica's primary claims is uploaded by a replica
        // that holds it: the author of a head published without it.
        let mut claimed: Vec<TreeReference> = Vec::new();
        for replica in replicas {
            for claim in replica.claims().await? {
                if !claimed.contains(&claim.tree) {
                    claimed.push(claim.tree);
                }
            }
        }
        for replica in replicas {
            for tree in &claimed {
                replica.upload_tree(tree).await?;
            }
        }
        let before = state(replicas);
        refused.clear();
        for replica in replicas {
            // A pull adopting a head whose tree its author has not
            // uploaded yet cannot bring it, and a push of a claim of
            // one cannot carry it: the author uploads it this round.
            match replica.synced(Download::QueriedRanges).await {
                Ok(()) => {}
                Err(
                    error @ (SyncError::Pull(PullError::Unbrought { .. })
                    | SyncError::Push(PushError::Uncarried { .. })),
                ) => refused.push(format!("{}: {error}", replica.name)),
                Err(error) => return Err(anyhow!("{} syncs: {error}", replica.name)),
            }
            replica.upload_layer().await?;
            replica.trace(&format!("quiesce {round}")).await;
        }
        if round > 0 && refused.is_empty() && before == state(replicas) {
            break;
        }
    }
    if !refused.is_empty() {
        return Err(anyhow!("syncs still refused: {}", refused.join("; ")));
    }
    Ok(())
}

/// Whether `error` is a commit that could not read what entered the
/// primary since the rules last ran over it, for a block of the primary's
/// own tree that this replica does not hold and cannot fetch now.
fn unfetched_primary(error: &anyhow::Error) -> bool {
    let text = error.to_string();
    text.contains("watermark diff") && text.contains("is not in the local archive")
}

/// A commit of a step of [`wide_apart`]: whether it landed, or was
/// refused as one into a layer standing at a claim the replica cannot
/// read (`LayerUnread`), which a replica that may hold such a claim
/// (`blocking`) answers; any other refusal is the error.
fn landed(name: &str, outcome: Result<(), CommitError>, blocking: bool) -> Result<bool> {
    match outcome {
        Ok(()) => Ok(true),
        Err(CommitError::LayerUnread { .. }) if blocking => Ok(false),
        Err(error) => Err(anyhow!("{name} writes: {error}")),
    }
}

/// Whether `error` is a read refused as one that takes a layer standing
/// at a claim the replica cannot read.
fn unread(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<dialog_query::EvaluationError>(),
        Some(dialog_query::EvaluationError::UnreadLayer { .. })
    )
}

/// One run of the wide property over separate stores: two to four
/// replicas write notes, retract them, write them again, set the one
/// title, sync, pull their primary alone (leaving claims at trees they
/// have not fetched), push their primary alone, publish their head
/// without the tree it points the layer at (a peer that never uploads
/// it), track a second upstream that cannot be reached and stop
/// tracking it, lose the remote, some straight after such a pull (and
/// then only read, write and reopen, with claims they cannot read
/// standing), come back by syncing, and reopen their stacks, in an
/// order `seed` chooses.
///
/// A replica loses the remote in one of three ways: having fetched the
/// whole of the trees it stands at, so that what it cannot read
/// afterwards is the claims it has not fetched; having fetched them and
/// then pulled a primary whose claims it fetched nothing of; or as it
/// is, holding of its layer's tree what it happened to read. The last
/// may not read a range of its own layer until it is back: its reads
/// may fail, and a write that meets a block it does not hold, an
/// assertion or a retraction, is refused with `LayerUnread`, writing
/// nothing, and the layer stands at a claim it cannot read until it
/// syncs. A retraction beside an older claim it cannot read through
/// fails with `RetractionUnread`, writing nothing, and the note stays.
/// Having pulled its primary and not
/// fetched the whole of that tree, it may not hold what a commit reads
/// of the primary itself: such a commit fails, naming the block, and
/// writes nothing.
///
/// A head published without its tree holds a claim no store but its
/// author's can bring. A sync whose pull would adopt such a head follows
/// its download, cannot bring the tree, and fails with `Unbrought`,
/// moving nothing; one whose push would carry such a claim to where it
/// is new fails with `Uncarried`, publishing nothing. A replica whose
/// layer stands at a claim it cannot read (one it pulled by reference,
/// or one it has not fetched and cannot fetch offline) refuses a write
/// into the layer with `LayerUnread`, writing nothing, and fails a read
/// of it with `UnreadLayer`.
///
/// A sync of a replica tracking the upstream that cannot be reached
/// fails in its pull, with `PullError::Partial` when the other upstream
/// brought something, and every write after it lands as any other. Such
/// a replica reads what it holds: a branch fetches a block it does not
/// hold through the first remote its tracking names, which may be the
/// one that cannot be reached, so until it tracks the one remote again
/// and syncs, its reads of what it has not fetched may fail, as a
/// replica's that lost the remote do.
///
/// Once the replicas track the one remote again, and the trees a head
/// was published without are uploaded by the replicas that hold them,
/// they quiesce: every replica
/// reads every surviving note, at one revision and tree, with one claim
/// of the pointer and nothing reported.
async fn wide_apart<S: PeerSpace>(
    seed: &Seed,
    mut replicas: Vec<Apart<S>>,
    steps_count: usize,
) -> Result<Vec<String>> {
    let mut choices = Choices(seed.value() ^ 0xa9a7);
    let count = replicas.len();
    let mut offline = vec![false; count];
    // Offline holding of its layer's tree only what it read.
    let mut partial = vec![false; count];
    // Holding a route to the upstream that cannot be reached: from
    // tracking it until the first sync after it is dropped.
    let mut lost = vec![false; count];
    // Whether that upstream is dropped, and the route to it not yet.
    let mut dropped = vec![false; count];
    // Whether a head was published without the tree it points at.
    let mut bare = false;
    let mut written = BTreeSet::new();
    let mut retracted = BTreeSet::new();
    let mut again = BTreeSet::new();
    let mut steps = Vec::new();
    let failed = |steps: &[String], what: String| {
        Ok(vec![format!(
            "seed {} ({}): {what}",
            seed.value(),
            steps.join("; ")
        )])
    };
    for step in 0..steps_count {
        let at = choices.below(count);
        let name = replicas[at].name.clone();
        let choice = choices.below(22);
        let online = !offline[at];
        // What the step notes as written or retracted, taken back when
        // its commit is refused.
        let mut noted_as: Option<(bool, String)> = None;
        // Whether the step's commit was refused as one into a layer
        // standing at a claim the replica cannot read.
        let mut refused = false;
        // Whether the replica may hold such a claim: one pulled by
        // reference from a head published without its tree, or one it
        // has not fetched, offline.
        let blocking = bare || offline[at] || partial[at];
        let head = replicas[at].stack.primary().revision();
        let outcome = match choice {
            0..=3 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: +{id}"));
                written.insert(id.clone());
                noted_as = Some((true, id.clone()));
                landed(
                    &name,
                    replicas[at].attempt(noted(&id, true)).await,
                    blocking,
                )
                .map(|landed| refused = !landed)
            }
            4 => {
                let held = match replicas[at].read().await {
                    Ok(held) => held,
                    // A range of its own layer it never fetched, or one
                    // it would fetch through the upstream it lost.
                    Err(_) if partial[at] || lost[at] => continue,
                    // A layer standing at a claim it cannot read.
                    Err(error) if blocking && unread(&error) => continue,
                    Err(error) => return failed(&steps, format!("{error:#}")),
                };
                if held.is_empty() {
                    continue;
                }
                let id = held[choices.below(held.len())].clone();
                steps.push(format!("{name}: -{id}"));
                let fresh = retracted.insert(id.clone());
                if fresh {
                    noted_as = Some((false, id.clone()));
                }
                let retracting = replicas[at]
                    .stack
                    .transaction()
                    .assert(noted(&id, false))
                    .commit()
                    .publish()
                    .perform(&replicas[at].operator)
                    .await;
                match retracting {
                    // A retraction beside an older claim that has to
                    // read a block of that claim's tree the replica does
                    // not hold, offline holding of it only what it read,
                    // fails, naming the block, and writes nothing: the
                    // note is not retracted. One that meets the tree the
                    // layer stands at is refused with `LayerUnread`
                    // ([`landed`]).
                    Err(CommitError::RetractionUnread { .. }) if partial[at] => {
                        steps.push(format!("{name}: (refused, the tree does not read)"));
                        if replicas[at].stack.primary().revision() != head {
                            return failed(
                                &steps,
                                format!("{name}'s refused retraction moved its head"),
                            );
                        }
                        if fresh {
                            retracted.remove(&id);
                        }
                        Ok(())
                    }
                    outcome => {
                        landed(&name, outcome.map(|_| ()), blocking).map(|landed| refused = !landed)
                    }
                }
            }
            5 => {
                let gone: Vec<String> = retracted.iter().cloned().collect();
                if gone.is_empty() {
                    continue;
                }
                let id = gone[choices.below(gone.len())].clone();
                steps.push(format!("{name}: +{id} (again)"));
                again.insert(id.clone());
                landed(
                    &name,
                    replicas[at].attempt(noted(&id, true)).await,
                    blocking,
                )
                .map(|landed| refused = !landed)
            }
            6 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: title={id}"));
                landed(&name, replicas[at].attempt(titled(&id)).await, blocking)
                    .map(|landed| refused = !landed)
            }
            7 => {
                steps.push(format!("{name}: reopen"));
                replicas[at].reopen().await
            }
            8 | 9 if online && !lost[at] => {
                steps.push(format!("{name}: pull"));
                replicas[at].pull().await
            }
            10 if online && !lost[at] => {
                steps.push(format!("{name}: offline"));
                offline[at] = true;
                match replicas[at].whole().await {
                    Ok(()) => replicas[at].offline().await,
                    Err(error) => Err(error),
                }
            }
            11 if online && !lost[at] => {
                // The claims the pull brings are at trees this replica
                // has fetched no block of when it loses the remote.
                steps.push(format!("{name}: pull, offline"));
                offline[at] = true;
                let pulled = match replicas[at].whole().await {
                    Ok(()) => replicas[at].pull_unfetched().await,
                    Err(error) => Err(error),
                };
                match pulled {
                    Ok(()) => replicas[at].offline().await,
                    Err(error) => Err(error),
                }
            }
            12 if online => {
                // Nothing downloaded first: of its layer's tree it holds
                // what it read.
                steps.push(format!("{name}: offline as it is"));
                offline[at] = true;
                partial[at] = true;
                replicas[at].offline().await
            }
            13 if online && !lost[at] => {
                steps.push(format!("{name}: push"));
                replicas[at].push_unless_behind(false).await
            }
            14 if online && !lost[at] => {
                steps.push(format!("{name}: push without the tree"));
                bare = true;
                replicas[at].push_unless_behind(true).await
            }
            15 if online && !lost[at] => {
                steps.push(format!("{name}: an upstream is lost"));
                lost[at] = true;
                replicas[at].lose_an_upstream().await
            }
            15 if lost[at] && !dropped[at] => {
                steps.push(format!("{name}: the upstream is dropped"));
                dropped[at] = true;
                replicas[at].regain_the_upstream().await
            }
            8..=15 => continue,
            _ => {
                steps.push(format!("{name}: sync"));
                let synced = replicas[at]
                    .stack
                    .sync(Download::QueriedRanges)
                    .perform(&replicas[at].operator)
                    .await;
                match synced {
                    Ok(()) => {
                        offline[at] = false;
                        partial[at] = false;
                        if dropped[at] {
                            lost[at] = false;
                            dropped[at] = false;
                        }
                        Ok(())
                    }
                    Err(SyncError::Pull(PullError::Partial { unreached, .. }))
                        if lost[at] && unreached.len() == 1 =>
                    {
                        steps.push(format!("{name}: (one upstream was not pulled)"));
                        Ok(())
                    }
                    // A head published without its tree: the pull
                    // cannot bring it, and nothing moves.
                    Err(SyncError::Pull(PullError::Unbrought { .. })) if bare => {
                        steps.push(format!("{name}: (the pull could not bring a tree)"));
                        if replicas[at].stack.primary().revision() != head {
                            return failed(&steps, format!("{name}'s refused pull moved its head"));
                        }
                        Ok(())
                    }
                    // A claim of such a head, carried to where it is
                    // new: the push publishes nothing.
                    Err(SyncError::Push(PushError::Uncarried { .. })) if bare => {
                        steps.push(format!("{name}: (the push could not carry a tree)"));
                        Ok(())
                    }
                    Err(SyncError::Pull(error)) if lost[at] && !dropped[at] => {
                        let why: String = error.to_string().chars().take(60).collect();
                        steps.push(format!("{name}: (the pull failed: {why})"));
                        Ok(())
                    }
                    Err(error) => Err(anyhow!("{name} syncs: {error} ({error:?})")),
                }
            }
        };
        if refused {
            steps.push(format!(
                "{name}: (refused: the layer stands at a claim it cannot read)"
            ));
            if replicas[at].stack.primary().revision() != head {
                return failed(&steps, format!("{name}'s refused commit moved its head"));
            }
            match noted_as.take() {
                Some((true, id)) => {
                    written.remove(&id);
                }
                Some((false, id)) => {
                    retracted.remove(&id);
                }
                None => {}
            }
        }
        if let Some(last) = steps.last() {
            replicas[at].trace(last).await;
        }
        let outcome = match outcome {
            // A commit reads what entered the primary since the rules
            // last ran over it, and a replica that lost the remote
            // holding less than the whole of its primary's own tree may
            // not hold that: the commit fails, saying which block, and
            // writes nothing. That is the primary's tree, which no claim
            // names, and not a durable layer's.
            Err(error) if partial[at] && unfetched_primary(&error) => {
                steps.push(format!(
                    "{name}: (refused: the primary's tree is not all held)"
                ));
                if replicas[at].stack.primary().revision() != head {
                    return failed(&steps, format!("{name}'s refused commit moved its head"));
                }
                match noted_as {
                    Some((true, id)) => {
                        written.remove(&id);
                    }
                    Some((false, id)) => {
                        retracted.remove(&id);
                    }
                    None => {}
                }
                Ok(())
            }
            outcome => outcome,
        };
        if let Err(error) = outcome {
            return failed(&steps, format!("{error:#}"));
        }
    }
    for (at, replica) in replicas.iter().enumerate() {
        if lost[at]
            && !dropped[at]
            && let Err(error) = replica.regain_the_upstream().await
        {
            return failed(&steps, format!("dropping the upstream: {error}"));
        }
    }
    let quiesced = if bare {
        quiesce_uploading(&replicas).await
    } else {
        quiesce(&replicas).await
    };
    if let Err(error) = quiesced {
        return failed(&steps, format!("quiescing: {error:#}"));
    }
    let mut failures = Vec::new();
    let reads = replicas[0].read().await?;
    let expected: Vec<String> = written
        .difference(&retracted)
        .filter(|id| !again.contains(*id))
        .cloned()
        .collect();
    let settled: Vec<String> = reads
        .iter()
        .filter(|id| !again.contains(*id))
        .cloned()
        .collect();
    if settled != expected {
        failures.push(format!(
            "a reads {settled:?} of the notes never written again, expected {expected:?}"
        ));
    }
    let first_titles = titles(&replicas[0].stack, &replicas[0].operator).await?;
    for replica in &replicas {
        let held = titles(&replica.stack, &replica.operator).await?;
        if held != first_titles || held.len() > 1 {
            failures.push(format!(
                "{} reads the title {held:?}, a {first_titles:?}",
                replica.name
            ));
        }
    }
    failures.extend(unsettled(&mut replicas, &reads).await?);
    Ok(failures
        .into_iter()
        .map(|failure| format!("seed {} ({}): {failure}", seed.value(), steps.join("; ")))
        .collect())
}

/// The seeds of the wide property over separate stores.
const APART_SEEDS: Range<u64> = 3000..3048;

/// How many steps a run of it makes.
const APART_STEPS: usize = 48;

/// How many replicas the run of `seed` has.
fn replicas_of(seed: &Seed) -> usize {
    2 + (seed.value() % 3) as usize
}

/// The seeds and the steps a run of the wide property makes: the
/// constants above, or what the environment names instead
/// (`DIALOG_APART_FIRST`, `DIALOG_APART_SEEDS`, `DIALOG_APART_STEPS`),
/// for a wider run by hand. With none of them set, a run is the
/// constants.
fn apart_runs() -> (Range<u64>, usize) {
    let knob = |name: &str, fallback: u64| {
        env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(fallback)
    };
    let first = knob("DIALOG_APART_FIRST", APART_SEEDS.start);
    let count = knob("DIALOG_APART_SEEDS", APART_SEEDS.end - APART_SEEDS.start);
    let steps = knob("DIALOG_APART_STEPS", APART_STEPS as u64) as usize;
    (first..first + count, steps)
}

#[dialog_common::test]
async fn it_converges_across_separate_stores_that_go_offline() -> Result<()> {
    let (seeds, steps) = apart_runs();
    let mut failures = Vec::new();
    for value in seeds {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let peers = volatile_peers(&seed, replicas_of(&seed)).await;
        failures.extend(wide_apart(&seed, apart(&seed, peers).await?, steps).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_converges_across_separate_stores_that_go_offline_on_the_filesystem() -> Result<()> {
    let (seeds, steps) = apart_runs();
    let mut failures = Vec::new();
    for value in seeds {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, replicas_of(&seed), root.path()).await?;
        failures.extend(wide_apart(&seed, apart(&seed, peers).await?, steps).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// `a` holds its own claim, a tree of [`MANY`] notes, and `failing` is
/// an env over `a`'s operator under which every block of that tree the
/// stack does not read on its own account (opening, a plain commit) is on
/// no store. Answers `a`, `b`, the env, the notes and the branch and
/// stack opened through `failing`.
async fn own_tree_beyond<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
) -> Result<(
    Apart<S>,
    Apart<S>,
    Failing<Peer<S, Session>>,
    Vec<String>,
    crate::Branch,
    Stack,
)> {
    let (a, b) = pair(replicas);
    let (notes_of_a, expected) = many("a");
    a.commit(notes_of_a).await?;
    a.sync(Download::QueriedRanges).await?;
    let own = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*own.tree.hash());

    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    let stack = branch.stack().perform(&recording).await?;
    stack
        .transaction()
        .assert(tagged("plain"))
        .commit()
        .publish()
        .perform(&recording)
        .await?;
    let own_reads = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !own_reads.contains(block))
            .collect();
    assert!(!beyond.is_empty(), "the tree has blocks no own read makes");

    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    Ok((a, b, failing, expected, branch, stack))
}

/// Whether `outcome` is a refused retraction: an error that is not the
/// signal to run the commit again, and that names the block that does
/// not read.
fn refused_naming_the_block<T>(outcome: &Result<T, CommitError>) -> bool {
    matches!(
        outcome,
        Err(error) if !matches!(error, CommitError::Publish(PublishError::VersionMismatch { .. }))
            && error.to_string().contains("blake3#")
    )
}

/// Whether `outcome` is the refusal of a write into the layer standing
/// at `tree`, which does not read through: `LayerUnread`, naming the
/// layer, the tree and the block that does not read. An assertion and a
/// retraction are refused alike.
fn layer_unread<T>(outcome: &Result<T, CommitError>, tree: &TreeReference) -> bool {
    matches!(
        outcome,
        Err(CommitError::LayerUnread { layer, tree: unread, reason })
            if *layer == notes() && unread == tree && reason.contains("blake3#")
    )
}

/// `outcome`, for an assertion's message.
fn shown<T>(outcome: &Result<T, CommitError>) -> String {
    match outcome {
        Ok(_) => "landed".into(),
        Err(error) => format!("{error:?}"),
    }
}

/// A retraction from the replica's own layer tree, where the block the
/// retraction reads is on no store, through a `StackTransaction`, run
/// twice: both runs fail with an error naming the block, which is not
/// the signal to run again, and neither writes. Once the blocks read,
/// the note is there: no retraction landed.
///
/// Before, the first run was refused as a commit whose layers moved
/// under it (`VersionMismatch`) and passed the tree over, and the second
/// landed beside the claim, a retraction from a tree that holds nothing:
/// the note came back at the next merge.
async fn retraction_rerun<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _, failing, expected, branch, stack) = own_tree_beyond(replicas).await?;
    let own = stack.pointed(&notes()).expect("a points the layer").tree;
    let target = expected[MANY / 2].clone();
    let head = branch.revision();
    let mut outcomes = Vec::new();
    for run in ["first", "second"] {
        let outcome = stack
            .transaction()
            .assert(noted(&target, false))
            .commit()
            .publish()
            .perform(&failing)
            .await;
        branch.refresh(&failing).await?;
        assert!(layer_unread(&outcome, &own), "{run}: {}", shown(&outcome));
        outcomes.push((run, refused_naming_the_block(&outcome), shown(&outcome)));
        assert_eq!(
            branch.revision(),
            head,
            "{run}: a refused retraction writes nothing"
        );
    }
    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    let read = a.read().await?;
    for (run, refused, shown) in outcomes {
        assert!(refused, "{run} run: {shown}");
    }
    assert_eq!(read, expected, "no retraction landed");
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_retraction_it_cannot_read_through_on_every_run() -> Result<()> {
    let seed = Seed::new(3103);
    let _entropy = seed.entropy();
    retraction_rerun(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_retraction_it_cannot_read_through_on_every_run_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3104);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    retraction_rerun(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// The retraction of [`retraction_rerun`] through an `Invocation`
/// (`Stack::assert`), which runs a commit again by itself when its
/// layers moved under it: it fails, naming the block, and writes
/// nothing. Once the blocks read, the note is there.
///
/// Before, the invocation ran the commit again by itself and the second
/// run landed the retraction beside the claim, where it had no effect.
async fn invocation_retraction<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _, failing, expected, branch, stack) = own_tree_beyond(replicas).await?;
    let own = stack.pointed(&notes()).expect("a points the layer").tree;
    let target = expected[MANY / 2].clone();
    let head = branch.revision();
    let outcome = stack.assert(noted(&target, false)).perform(&failing).await;
    branch.refresh(&failing).await?;
    assert!(layer_unread(&outcome, &own), "{}", shown(&outcome));
    let moved = branch.revision() != head;
    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    let healed = a.read().await?;
    assert!(refused_naming_the_block(&outcome), "{}", shown(&outcome));
    assert!(!moved, "a refused retraction writes nothing");
    assert_eq!(healed, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_retraction_it_cannot_read_through_in_an_invocation() -> Result<()> {
    let seed = Seed::new(3105);
    let _entropy = seed.entropy();
    invocation_retraction(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_retraction_it_cannot_read_through_in_an_invocation_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3106);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    invocation_retraction(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A commit that asserts one note and retracts another, from the tree
/// of [`retraction_rerun`], run twice: it fails every time, naming the
/// block, and writes nothing. No run lands the assertion without its
/// retraction.
///
/// Before, the second run landed both beside the claim: the assertion
/// took effect and the retraction did not.
async fn mixed_rerun<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _, failing, expected, branch, stack) = own_tree_beyond(replicas).await?;
    let own = stack.pointed(&notes()).expect("a points the layer").tree;
    let target = expected[MANY / 2].clone();
    let head = branch.revision();
    let mut outcomes = Vec::new();
    for run in ["first", "second"] {
        let mut changes = noted("z-mixed", true);
        changes.merge(noted(&target, false));
        let outcome = stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&failing)
            .await;
        branch.refresh(&failing).await?;
        assert!(layer_unread(&outcome, &own), "{run}: {}", shown(&outcome));
        outcomes.push((
            run,
            refused_naming_the_block(&outcome),
            shown(&outcome),
            branch.revision() != head,
        ));
    }
    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    let healed = a.read().await?;
    for (run, refused, shown, moved) in outcomes {
        assert!(refused, "{run} run: {shown}");
        assert!(!moved, "{run} run wrote");
    }
    assert_eq!(healed, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_never_lands_a_mixed_commit_without_its_retraction() -> Result<()> {
    let seed = Seed::new(3107);
    let _entropy = seed.entropy();
    mixed_rerun(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_never_lands_a_mixed_commit_without_its_retraction_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(3108);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    mixed_rerun(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// `b` publishes a head whose layer tree's root is upstream and some
/// blocks under it are on no remote (as in [`unread_through`]); `a`
/// syncs with each download mode but [`Download::MinimalRanges`], on
/// replicas of its own per mode, twice. Each pull follows its download,
/// cannot bring the blocks under the root, and fails with `Unbrought`,
/// naming the layer and the tree: nothing moves, nothing is reported,
/// and `a` reads its own note. Its commits into the primary and into
/// the layer land.
///
/// Before the maintainer's ruling of 2026-12-16, every sync landed and
/// `b`'s claim was passed over and reported.
async fn hole_in_a_mode<S: PeerSpace>(replicas: Vec<Apart<S>>, mode: Download) -> Result<()> {
    let (a, b) = pair(replicas);
    let described = format!("{mode:?}");
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let (notes_of_b, _) = many("b");
    b.commit(notes_of_b).await?;
    let bare = b.stack.pointed(&notes()).expect("b points the layer");
    b.bare_push().await?;
    b.write("z-last").await?;
    b.delta_push(&bare.tree).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    let root = Blake3Hash::from(*theirs.tree.hash());
    let mut absent = 0;
    for block in reachable_blocks(&b.operator, b.stack.primary().of(), once(root)).await? {
        if !a.upstream_holds(&block).await? {
            absent += 1;
        }
    }
    assert!(absent > 0, "blocks under the root are on no remote");
    for turn in ["first", "again"] {
        let head = a.stack.primary().revision();
        let synced = a.synced(mode.clone()).await;
        assert!(
            matches!(
                &synced,
                Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                    if *layer == notes() && *tree == theirs.tree
            ),
            "{described}, {turn}: {synced:?}"
        );
        assert_eq!(
            a.stack.primary().revision(),
            head,
            "{described}, {turn}: nothing moved"
        );
        assert_eq!(a.read().await?, ids(&["a1"]), "{described}, {turn}");
        assert!(
            a.reports().is_empty(),
            "{described}, {turn}: {:?}",
            a.reports()
        );
    }
    a.commit(tagged("plain"))
        .await
        .map_err(|error| anyhow!("{described}: {error}"))?;
    a.write("a2")
        .await
        .map_err(|error| anyhow!("{described}: {error}"))?;
    assert_eq!(a.read().await?, ids(&["a1", "a2"]), "{described}");
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_sync_past_an_interior_hole_in_every_download_mode() -> Result<()> {
    for (index, mode) in modes().into_iter().enumerate() {
        let seed = Seed::new(3110 + index as u64);
        let _entropy = seed.entropy();
        hole_in_a_mode(apart(&seed, volatile_peers(&seed, 2).await).await?, mode).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_sync_past_an_interior_hole_in_every_download_mode_on_the_filesystem()
-> Result<()> {
    for (index, mode) in modes().into_iter().enumerate() {
        let seed = Seed::new(3120 + index as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        hole_in_a_mode(
            apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
            mode,
        )
        .await?;
    }
    Ok(())
}

/// `b` commits many notes and pushes its primary alone (a plain push),
/// then writes once more and syncs, whose push uploads the new layer
/// tree as a delta against the tree the plain push published. Every
/// block of the tree `b` now points at is upstream, and `a` syncs to
/// every note with nothing reported.
///
/// Before, the plain push did not carry the layer tree, and the delta
/// skipped the subtrees the two trees share, which the remote never got:
/// blocks under the root were on no remote (seed 62079 of the wide
/// property).
async fn plain_push_then_delta<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let (notes_of_b, mut expected) = many("b");
    b.commit(notes_of_b).await?;
    b.push().await?;
    b.write("z-last").await?;
    b.sync(Download::QueriedRanges).await?;
    let pointed = b.stack.pointed(&notes()).expect("b points the layer");
    let root = Blake3Hash::from(*pointed.tree.hash());
    let blocks = reachable_blocks(&b.operator, b.stack.primary().of(), once(root)).await?;
    let mut absent = Vec::new();
    for block in &blocks {
        if !b.upstream_holds(block).await? {
            absent.push(block.clone());
        }
    }
    assert!(absent.is_empty(), "{absent:?}");
    a.sync(Download::QueriedRanges).await?;
    assert_eq!(a.reports(), Vec::<String>::new());
    expected.extend(ids(&["a1", "z-last"]));
    expected.sort();
    assert_eq!(a.read().await?, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_no_hole_for_the_next_delta_after_a_plain_push() -> Result<()> {
    let seed = Seed::new(3130);
    let _entropy = seed.entropy();
    plain_push_then_delta(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_leaves_no_hole_for_the_next_delta_after_a_plain_push_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(3131);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    plain_push_then_delta(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// The blocks of the tree `replica`'s layer stands at that the remote
/// does not hold, when it holds the root.
async fn layer_holes<S: PeerSpace>(replica: &Apart<S>) -> Result<Vec<Blake3Hash>> {
    let pointed = replica
        .stack
        .pointed(&notes())
        .expect("the replica points the layer");
    let root = Blake3Hash::from(*pointed.tree.hash());
    if !replica.upstream_holds(&root).await? {
        return Ok(Vec::new());
    }
    let mut absent = Vec::new();
    for block in
        reachable_blocks(&replica.operator, replica.stack.primary().of(), once(root)).await?
    {
        if !replica.upstream_holds(&block).await? {
            absent.push(block);
        }
    }
    Ok(absent)
}

/// A delta's base is a tree the remote holds whole. `b` commits many
/// notes and publishes its head without the tree its pointer names, as
/// a peer of a release that did not carry it: the remote holds the
/// claim and nothing of its tree. `b` writes once more and syncs, so the
/// push carries the new tree, which shares all but a path with the one
/// the claim it replaces names, and that claim is the only one of the
/// layer the push's walk removes. The remote does not hold that tree,
/// so the push must not upload the new one as a delta against it: every
/// block of the tree `b` points at is upstream, and `a` reads every
/// note with nothing reported.
///
/// Before, the push uploaded what the new tree adds over the tree the
/// replaced claim names, and the remote held the new root and none of
/// the blocks the two trees share.
async fn delta_against_a_tree_not_upstream<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    let (notes_of_b, mut expected) = many("b");
    b.commit(notes_of_b).await?;
    let bare = b.stack.pointed(&notes()).expect("b points the layer");
    b.bare_push().await?;
    assert!(
        !b.upstream_holds(&Blake3Hash::from(*bare.tree.hash()))
            .await?,
        "the bare push carried no block of the tree"
    );
    b.write("z-last").await?;
    b.sync(Download::QueriedRanges).await?;
    let pointed = b.stack.pointed(&notes()).expect("b points the layer");
    assert_ne!(pointed.tree, bare.tree);
    assert!(
        b.upstream_holds(&Blake3Hash::from(*pointed.tree.hash()))
            .await?,
        "the sync carried the tree b points at"
    );
    let holes = layer_holes(&b).await?;
    assert!(
        holes.is_empty(),
        "{} blocks missing: {holes:?}",
        holes.len()
    );
    a.sync(Download::QueriedRanges).await?;
    assert_eq!(a.reports(), Vec::<String>::new());
    expected.extend(ids(&["a1", "z-last"]));
    expected.sort();
    assert_eq!(a.read().await?, expected);
    a.whole().await?;
    Ok(())
}

#[dialog_common::test]
async fn it_pushes_no_delta_against_a_tree_the_remote_does_not_hold() -> Result<()> {
    let seed = Seed::new(4121);
    let _entropy = seed.entropy();
    delta_against_a_tree_not_upstream(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_pushes_no_delta_against_a_tree_the_remote_does_not_hold_on_the_filesystem() -> Result<()>
{
    let seed = Seed::new(4122);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    delta_against_a_tree_not_upstream(
        apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
    )
    .await
}

/// A push to a second remote fails, publishing nothing there, when a
/// tree its head newly points the layer at has content no store holds.
/// `a` writes [`MANY`] notes into the layer and publishes its head to the
/// origin without the tree, as a peer of a release that did not carry
/// it. `b` syncs, which brings the claim and none of its tree, and
/// pushes its primary to a mirror of the repository it has never pushed
/// to, where the claim is new: the push cannot carry the tree, which no
/// store it can ask holds, and fails with `Uncarried` naming the layer
/// and the tree; the mirror holds no head and no block of the tree. The
/// layer of `b` stands at the claim, its only one, so `b`'s write into
/// the layer is refused with `LayerUnread`, naming the layer, the tree
/// and its root block, and writes nothing; a commit into the primary
/// lands, and so does the push to the origin, where the claim is not
/// new.
///
/// Before the maintainer's ruling of 2026-12-16, the claim was passed
/// over and `b`'s write into the layer landed beside it. Before, the push to the mirror took a tree it found on no store for
/// one it need not carry, published the head naming it, and the next
/// push to the mirror uploaded a tree as a delta against it.
async fn uncarried_to_a_mirror<S: PeerSpace>(
    seed: &Seed,
    peers: Vec<(Peer<S, Session>, Peer<S>)>,
) -> Result<()> {
    let (replicas, mirrors) = apart_mirrored(seed, peers, 1).await?;
    let (a, b) = pair(replicas);
    let (notes_of_a, _) = many("a");
    a.commit(notes_of_a).await?;
    let bare = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*bare.tree.hash());
    a.bare_push().await?;
    assert!(!a.upstream_holds(&root).await?);
    b.sync(Download::QueriedRanges).await?;
    assert!(
        b.claims()
            .await?
            .iter()
            .any(|claim| claim.tree == bare.tree),
        "b holds a's claim"
    );
    let mirror = connect("mirror", mirrors[0].clone(), b.origin.did(), &b.operator).await?;
    let target = mirror.branch("main").open().perform(&b.operator).await?;
    let pushed = b
        .stack
        .primary()
        .push()
        .to(&target)
        .perform(&b.operator)
        .await;
    assert!(
        matches!(
            &pushed,
            Err(PushError::Uncarried { layer, tree, .. })
                if *layer == notes() && *tree == bare.tree
        ),
        "{pushed:?}"
    );
    assert_eq!(
        target.fetch().perform(&b.operator).await?,
        None,
        "the mirror holds no head"
    );
    let on_mirror = mirror
        .archive()
        .index()
        .get(*root.as_bytes())
        .perform(&b.operator)
        .await?;
    assert!(on_mirror.is_none(), "the mirror holds no block of the tree");
    let head = b.stack.primary().revision();
    let written = b.attempt(noted("b1", true)).await;
    assert!(
        unwritable_layer(&written, &bare.tree),
        "b writes: {written:?}"
    );
    assert_eq!(b.stack.primary().revision(), head, "nothing written");
    b.commit(tagged("plain")).await?;
    b.push().await?;
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_to_push_a_claim_no_store_holds_the_tree_of_to_a_second_remote() -> Result<()> {
    let seed = Seed::new(4123);
    let _entropy = seed.entropy();
    uncarried_to_a_mirror(&seed, volatile_peers(&seed, 2).await).await
}

#[dialog_common::test]
async fn it_refuses_to_push_a_claim_no_store_holds_the_tree_of_to_a_second_remote_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(4124);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    uncarried_to_a_mirror(&seed, filesystem_peers(&seed, 2, root.path()).await?).await
}

/// A push to the sole remote fails, publishing nothing above the hole,
/// from a replica that lost a block it minted inside the tree its head
/// newly points the layer at. `a` writes a note and pushes, so the
/// remote holds a head and a tree of the layer; it writes [`MANY`] notes
/// more, loses a block of the new tree under its root that no other
/// store ever held (a disk that dropped a file), and restarts, so that
/// nothing it kept in memory answers for its store. The push of its
/// primary carries the new tree, finds the block in no store it can ask,
/// and fails with `Uncarried` naming the layer, the tree and the block:
/// the remote keeps its head and holds no block of the tree above the
/// hole.
///
/// Before the push closure fix, a push to a sole remote took a block it
/// did not hold for one the remote held, uploaded the blocks above it
/// and published a head naming a tree no replica could read through.
async fn lost_in_a_carried_tree<S: PeerSpace>(
    seed: &Seed,
    peers: Vec<(Peer<S, Session>, Peer<S>)>,
    lose: impl FnOnce(&Did, &str),
) -> Result<()> {
    let mut a = apart(seed, peers).await?.remove(0);
    a.write("a0").await?;
    a.push().await?;
    let pushed = a.stack.pointed(&notes()).expect("a points the layer").tree;
    let origin = a.origin.branch("main").open().perform(&a.operator).await?;
    let head = origin.fetch().perform(&a.operator).await?;
    assert!(head.is_some(), "the remote holds a head");

    let (notes_of_a, _) = many("a");
    a.commit(notes_of_a).await?;
    let ours = a.stack.pointed(&notes()).expect("a points the layer").tree;
    let root = Blake3Hash::from(*ours.hash());
    let subject = a.stack.primary().of().clone();
    let held = reachable_blocks(&a.operator, &subject, once(root.clone())).await?;
    let shared = reachable_blocks(
        &a.operator,
        &subject,
        once(Blake3Hash::from(*pushed.hash())),
    )
    .await?;
    let mut minted: Vec<Blake3Hash> = held
        .iter()
        .filter(|block| **block != root && !shared.contains(*block))
        .cloned()
        .collect();
    minted.sort();
    let hole = minted
        .first()
        .cloned()
        .ok_or_else(|| anyhow!("the write minted a block under the root"))?;
    // The blocks of the tree above the hole: each one that reaches it.
    let mut above = Vec::new();
    for block in &held {
        if *block != hole
            && reachable_blocks(&a.operator, &subject, once(block.clone()))
                .await?
                .contains(&hole)
        {
            above.push(block.clone());
        }
    }
    assert!(above.contains(&root), "the root is above the hole");
    for block in above.iter().chain(once(&hole)) {
        assert!(
            !a.upstream_holds(block).await?,
            "the remote holds no block a minted before the push"
        );
    }

    let digest = hole.as_bytes().as_slice().to_base58();
    lose(&subject, &digest);
    crate::HeldCaches::of(&a.operator).clear();
    a.reopen().await?;

    let pushed = a.stack.primary().push().perform(&a.operator).await;
    assert!(
        matches!(
            &pushed,
            Err(PushError::Uncarried { layer, tree, reason })
                if *layer == notes() && *tree == ours && reason.contains(&digest)
        ),
        "{pushed:?}"
    );
    assert_eq!(
        origin.fetch().perform(&a.operator).await?,
        head,
        "the remote keeps its head"
    );
    for block in &above {
        assert!(
            !a.upstream_holds(block).await?,
            "the remote holds {block}, above the hole"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_to_push_a_layer_tree_above_a_block_it_lost() -> Result<()> {
    let seed = Seed::new(4125);
    let _entropy = seed.entropy();
    let peers = volatile_peers(&seed, 1).await;
    let storage = peers[0].1.storage().clone();
    lost_in_a_carried_tree(&seed, peers, |subject, digest| {
        let archive = storage
            .volatile_archive(subject)
            .expect("a's repository is mounted");
        let (lost, _) = archive.retain_blocks(subject, "index", |held| held != digest);
        assert_eq!(lost, 1, "a held the block it loses");
    })
    .await
}

#[dialog_common::test]
async fn it_refuses_to_push_a_layer_tree_above_a_block_it_lost_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(4126);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let peers = filesystem_peers(&seed, 1, root.path()).await?;
    let home = root.path().join("replica-0");
    lost_in_a_carried_tree(&seed, peers, |_, digest| {
        // A block is the file `index/<digest>` of the space that holds it.
        let mut lost = 0;
        let mut pending = vec![home];
        while let Some(directory) = pending.pop() {
            for entry in fs::read_dir(&directory).expect("a's store is listed") {
                let path = entry.expect("a's store is listed").path();
                if path.is_dir() {
                    pending.push(path);
                } else if directory.file_name().and_then(|name| name.to_str()) == Some("index")
                    && path.file_name().and_then(|name| name.to_str()) == Some(digest)
                {
                    fs::remove_file(&path).expect("the block's file is removed");
                    lost += 1;
                }
            }
        }
        assert_eq!(lost, 1, "a held the block it loses");
    })
    .await
}

/// The retraction of [`retraction_rerun`], refused while the block does
/// not read, made once it does: it lands, and the note stays gone
/// through a merge with a claim `b` wrote meanwhile on the same tree, on
/// both replicas, read live and opened afresh.
async fn retraction_once_read<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, b, failing, mut expected, branch, stack) = own_tree_beyond(replicas).await?;
    let own = stack.pointed(&notes()).expect("a points the layer").tree;
    let target = expected[MANY / 2].clone();
    let head = branch.revision();
    let refused = stack
        .transaction()
        .assert(noted(&target, false))
        .commit()
        .publish()
        .perform(&failing)
        .await;
    assert!(layer_unread(&refused, &own), "{}", shown(&refused));
    branch.refresh(&failing).await?;
    assert_eq!(
        branch.revision(),
        head,
        "the refused retraction wrote nothing"
    );

    b.sync(Download::QueriedRanges).await?;
    b.write("z-b").await?;
    b.sync(Download::QueriedRanges).await?;
    a.reopen().await?;
    a.retract(&target).await?;
    assert!(!a.read().await?.contains(&target), "the retraction landed");
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    expected.retain(|id| *id != target);
    expected.push("z-b".into());
    expected.sort();
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_from_a_tree_once_it_reads_through() -> Result<()> {
    let seed = Seed::new(3141);
    let _entropy = seed.entropy();
    retraction_once_read(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_retracts_from_a_tree_once_it_reads_through_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(3142);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    retraction_once_read(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// The tree of [`retraction_rerun`], met first by an assertion beside
/// the note to retract: the layer's newest claim does not read, so the
/// assertion is refused with `LayerUnread`, naming the layer, the tree
/// and the block, and writes nothing. The replica now knows the newest
/// claim does not read through, so a retraction of the note is refused
/// the same way, with `LayerUnread` naming the layer, the tree and the
/// block, on every run, through a transaction and through an
/// invocation, and writes nothing. Once the blocks read, the note is
/// there and the assertion is not.
///
/// Before the maintainer's ruling of 2026-12-16, the assertion landed
/// beside the claim, which was passed over, and the retraction then
/// failed with `RetractionUnread`, naming the tree and the block. Before that, the
/// retraction landed beside the claim and took nothing out: the note was
/// back once the claim read.
async fn retraction_beside_a_fault<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, _, failing, expected, branch, stack) = own_tree_beyond(replicas).await?;
    let own = stack.pointed(&notes()).expect("a points the layer").tree;
    let target = expected[MANY / 2].clone();
    let beside = format!("{target}-beside");
    branch.refresh(&failing).await?;
    let head = branch.revision();
    let written = stack
        .transaction()
        .assert(noted(&beside, true))
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map(|_| ());
    assert!(
        matches!(
            &written,
            Err(CommitError::LayerUnread { layer, tree, reason })
                if *layer == notes() && *tree == own && reason.contains("blake3#")
        ),
        "the write met the block: {written:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(
        branch.revision(),
        head,
        "the refused assertion wrote nothing"
    );
    for run in ["first", "second"] {
        let outcome = stack
            .transaction()
            .assert(noted(&target, false))
            .commit()
            .publish()
            .perform(&failing)
            .await;
        assert!(
            matches!(
                &outcome,
                Err(CommitError::LayerUnread { layer, tree, reason })
                    if *layer == notes() && *tree == own && reason.contains("blake3#")
            ),
            "{run}: {}",
            shown(&outcome)
        );
        branch.refresh(&failing).await?;
        assert_eq!(branch.revision(), head, "{run}: nothing written");
    }
    let outcome = stack.assert(noted(&target, false)).perform(&failing).await;
    assert!(
        matches!(
            &outcome,
            Err(CommitError::LayerUnread { layer, tree, reason })
                if *layer == notes() && *tree == own && reason.contains("blake3#")
        ),
        "{}",
        shown(&outcome)
    );
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "the invocation wrote nothing");

    a.reopen().await?;
    a.sync(Download::QueriedRanges).await?;
    assert_eq!(a.read().await?, expected);
    assert_eq!(a.reports(), Vec::<String>::new());
    Ok(())
}

/// What `stack` reports of the layer.
fn a_reports(stack: &Stack) -> Vec<String> {
    stack
        .set_aside()
        .into_iter()
        .filter(|aside| aside.layer == notes())
        .map(|aside| aside.reason)
        .collect()
}

#[dialog_common::test]
async fn it_refuses_an_assertion_and_a_retraction_into_a_tree_it_cannot_read_through() -> Result<()>
{
    let seed = Seed::new(3143);
    let _entropy = seed.entropy();
    retraction_beside_a_fault(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_an_assertion_and_a_retraction_into_a_tree_it_cannot_read_through_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3144);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    retraction_beside_a_fault(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?)
        .await
}

/// `a` pulls from two upstreams, and one cannot be reached; the head
/// the other brings points the layer at a tree whose root fails to read
/// in `a`'s own store, so reading the layers where that head points them
/// fails too. The sync fails with the pull's failure,
/// `PullError::Partial`, and not with the read's. The store answers
/// again, and the next dispatch reads the layers where the head points
/// them and lands.
///
/// Before, the failure of that read replaced the pull's, and the sync
/// failed with `SyncError::Commit`.
async fn partial_pull_unread<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");

    a.lose_an_upstream().await?;
    let failing = Failing::new(a.operator.clone());
    failing.fail(Blake3Hash::from(*theirs.tree.hash()));
    let head = a.stack.primary().revision();
    let synced = a
        .stack
        .sync(Download::MinimalRanges)
        .perform(&failing)
        .await;
    assert!(failing.failed() > 0, "the read of the layers failed");
    assert!(
        matches!(
            &synced,
            Err(SyncError::Pull(PullError::Partial { unreached, .. })) if unreached.len() == 1
        ),
        "{synced:?}"
    );
    assert_ne!(
        a.stack.primary().revision(),
        head,
        "what the reachable upstream brought landed"
    );

    a.stack
        .assert(noted("a2", true))
        .perform(&a.operator)
        .await?;
    assert_eq!(a.read().await?, ids(&["a1", "a2", "b1"]));
    a.regain_the_upstream().await?;
    let replicas = vec![a, b];
    quiesce(&replicas).await?;
    let mut replicas = replicas;
    let failures = unsettled(&mut replicas, &ids(&["a1", "a2", "b1"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_reports_the_pull_when_a_partial_sync_cannot_read_the_layers() -> Result<()> {
    let seed = Seed::new(3145);
    let _entropy = seed.entropy();
    partial_pull_unread(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_reports_the_pull_when_a_partial_sync_cannot_read_the_layers_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3146);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    partial_pull_unread(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// The revision a replica's layer stood at before a pull, `ours`, does
/// not read through, and the pull would retire it through a claim the
/// replica cannot bring, beside two readable rivals: the pull follows
/// its download, cannot bring the claim's tree, and fails, and nothing
/// moves.
///
/// `c` and `d` each write into the layer, offline. `b` writes [`MANY`]
/// notes and syncs, and `a` syncs and stands at `b`'s tree; with `own`,
/// `a` then writes into the layer and syncs, and `b` syncs, so `ours` is
/// `a`'s own tree built on `b`'s. `b` writes again and publishes its
/// head without the tree, which retires `ours` through a claim no
/// remote serves; `c` and `d` pull their primary alone and push it,
/// their own claims, the rivals, beside it. `a` syncs through a store
/// under which every block of `ours` it does not read as it opens is on
/// no store (with `leaves`, only those the read of its history does not
/// read either): its pull, following [`Download::QueriedRanges`], fails
/// with `Unbrought`, naming the layer and `b`'s tree, and `a`'s head,
/// claims, reads, reports and tracking are where they were. Once
/// `b` uploads its tree, every replica reads every note, at one claim,
/// with nothing reported.
///
/// Before the maintainer's ruling of 2026-12-16, the pull left the tree
/// no store held out of its download and landed: `ours` was set aside
/// and the two rivals merged into one claim beside `b`'s. Before that,
/// with `ours` a peer's tree, the sync failed with the error of the read
/// of its history, or, with `leaves`, with "the revision the layer stood
/// at does not read".
async fn ours_unread<S: PeerSpace>(replicas: Vec<Apart<S>>, own: bool, leaves: bool) -> Result<()> {
    let mut drain = replicas.into_iter();
    let (mut a, b, c, d) = (
        drain.next().unwrap(),
        drain.next().unwrap(),
        drain.next().unwrap(),
        drain.next().unwrap(),
    );
    c.write("c1").await?;
    d.write("d1").await?;
    let (notes_of_b, mut expected) = many("b");
    b.commit(notes_of_b).await?;
    b.sync(Download::QueriedRanges).await?;
    a.sync(Download::QueriedRanges).await?;
    if own {
        a.write("a1").await?;
        a.sync(Download::QueriedRanges).await?;
        b.sync(Download::QueriedRanges).await?;
        expected.push("a1".into());
    }
    let ours = a.stack.pointed(&notes()).expect("a points the layer");
    b.write("b-more").await?;
    let retiring = b.stack.pointed(&notes()).expect("b points the layer").tree;
    b.bare_push().await?;
    let rivals: Vec<TreeReference> = [&c, &d]
        .iter()
        .map(|rival| rival.stack.pointed(&notes()).expect("a rival").tree)
        .collect();
    assert_eq!(rivals.len(), 2);
    assert!(
        rivals[0] != rivals[1] && !rivals.contains(&retiring),
        "two rivals beside the retiring claim"
    );
    for rival in [&c, &d] {
        rival.pull().await?;
        rival.push().await?;
    }

    let root = Blake3Hash::from(*ours.tree.hash());
    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    branch.stack().perform(&recording).await?;
    let own_reads = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !own_reads.contains(block))
            .collect();
    // With `leaves`, what the read of the history of `ours` reads stays.
    let beyond = if leaves {
        let history = Failing::new(a.operator.clone());
        context_of(
            &ours,
            &ContextCache::with_capacity(64),
            &Subject::from(a.stack.primary().of().clone()),
            crate::erased(&history),
        )
        .await?;
        let read = history.asked();
        beyond
            .into_iter()
            .filter(|block| !read.contains(block))
            .collect()
    } else {
        beyond
    };
    assert!(
        !beyond.is_empty(),
        "the tree has blocks the open does not read"
    );
    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    // What `a` stands at: its head, the claims of the layer it holds,
    // the notes it reads, what it reports, and the tracking cell.
    let stands = |branch: &crate::Branch| {
        let head = branch.revision();
        let tracking = (
            format!("{:?}", branch.tracked()),
            format!("{:?}", branch.based()),
        );
        (head, tracking)
    };
    let before = stands(&branch);
    let claims = a.claims().await?;
    let reads = a.read().await?;
    let reports = a.reports();
    let synced = stack.sync(Download::QueriedRanges).perform(&failing).await;
    // The head `a` would adopt points the layer at `retiring` and at the
    // two rivals. The rivals' trees are on the remote, and `retiring`,
    // published without its tree, is the one the pull cannot bring,
    // whichever order it brings them in.
    assert!(
        matches!(
            &synced,
            Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                if *layer == notes() && *tree == retiring
        ),
        "{synced:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(stands(&branch), before, "nothing moved");
    a.reopen().await?;
    assert_eq!(a.claims().await?, claims, "the claims did not move");
    assert_eq!(a.read().await?, reads, "the reads did not move");
    assert_eq!(a.reports(), reports, "nothing more is reported");

    b.upload_layer().await?;
    a.reopen().await?;
    let mut replicas = vec![a, b, c, d];
    quiesce(&replicas).await?;
    expected.extend(ids(&["b-more", "c1", "d1"]));
    expected.sort();
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_pull_retiring_a_peer_revision_it_stood_at_that_does_not_read_through()
-> Result<()> {
    let seed = Seed::new(3147);
    let _entropy = seed.entropy();
    ours_unread(
        apart(&seed, volatile_peers(&seed, 4).await).await?,
        false,
        false,
    )
    .await
}

#[dialog_common::test]
async fn it_refuses_a_pull_retiring_a_peer_revision_it_stood_at_that_does_not_read_through_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3148);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    ours_unread(
        apart(&seed, filesystem_peers(&seed, 4, root.path()).await?).await?,
        false,
        false,
    )
    .await
}

#[dialog_common::test]
async fn it_refuses_a_pull_retiring_a_peer_revision_it_stood_at_whose_merge_does_not_read_through()
-> Result<()> {
    let seed = Seed::new(3155);
    let _entropy = seed.entropy();
    ours_unread(
        apart(&seed, volatile_peers(&seed, 4).await).await?,
        false,
        true,
    )
    .await
}

#[dialog_common::test]
async fn it_refuses_a_pull_retiring_a_peer_revision_it_stood_at_whose_merge_does_not_read_through_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3156);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    ours_unread(
        apart(&seed, filesystem_peers(&seed, 4, root.path()).await?).await?,
        false,
        true,
    )
    .await
}

#[dialog_common::test]
async fn it_refuses_a_pull_retiring_its_own_revision_that_does_not_read_through() -> Result<()> {
    let seed = Seed::new(3149);
    let _entropy = seed.entropy();
    ours_unread(
        apart(&seed, volatile_peers(&seed, 4).await).await?,
        true,
        true,
    )
    .await
}

#[dialog_common::test]
async fn it_refuses_a_pull_retiring_its_own_revision_that_does_not_read_through_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3150);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    ours_unread(
        apart(&seed, filesystem_peers(&seed, 4, root.path()).await?).await?,
        true,
        true,
    )
    .await
}

/// How many rules [`many_rules`] writes: enough that the layer's tree
/// holds its rule triggers in blocks of their own.
const RULES: usize = 300;

/// `count` deductive rules written into the layer, each deriving
/// `doc/label<n>` from `doc/title<n>`: each indexes a trigger of its own
/// under `dialog.rule/reads`.
fn many_rules(count: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    for index in 0..count {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "label": {
                "the": format!("doc/label{index:03}"), "as": "text:", "cardinality": "one"
            } } },
            "when": [{
                "assert": { "with": { "title": {
                    "the": format!("doc/title{index:03}"), "as": "text:"
                } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "label" } }
                }
            }]
        }))?;
        descriptor.compile()?.at(notes()).assert(&mut changes);
    }
    Ok(changes)
}

/// The blocks of `tree`, a tree `replica` holds, that a commit into the
/// primary reads and opening the stack does not: under a tree of
/// [`many_rules`], the rule triggers, which the commit-time probe reads
/// and nothing else a replica does on its own account before the
/// commit's dispatch.
async fn trigger_blocks<S: PeerSpace>(
    replica: &Apart<S>,
    tree: &TreeReference,
) -> Result<Vec<Blake3Hash>> {
    let root = Blake3Hash::from(*tree.hash());
    let blocks = reachable_blocks(
        &replica.operator,
        replica.stack.primary().of(),
        once(root.clone()),
    )
    .await?;
    let opening = Failing::new(replica.operator.clone());
    let branch = replica
        .repository
        .branch("main")
        .open()
        .perform(&opening)
        .await?;
    let stack = branch.stack().perform(&opening).await?;
    let opened = opening.asked();
    let committing = Failing::new(replica.operator.clone());
    stack
        .transaction()
        .assert(tagged("plain"))
        .commit()
        .publish()
        .perform(&committing)
        .await?;
    Ok(committing
        .asked()
        .into_iter()
        .filter(|block| *block != root && blocks.contains(block) && !opened.contains(block))
        .collect())
}

/// `b`'s claim, which retires `a`'s, names a tree of [`many_rules`]
/// whose rule triggers (`dialog.rule/reads`) are in blocks on no store
/// `a` reaches, and every other block of which reads. `a` pulls its
/// primary alone, with no sync: the stack stands at `b`'s tree with
/// nothing reported, since nothing it reads as it resolves the claim is
/// missing. A commit into the primary through a `StackTransaction` lands
/// the first time: the commit-time probe reads the triggers before the
/// layers are read, and the commits go on without the layer. The
/// claim naming the tree is the newest, so the layer stands at it and it is
/// reported. A read of the notes needs no trigger, so it answers as before the
/// commit, and so does a subscription, and neither asks a remote. A write
/// into the layer is refused with `LayerUnread`, naming the layer, the
/// tree and a block of the triggers, and writes nothing.
///
/// Then the blocks arrive in `a`'s own archive, by no sync and with the remote
/// still away: at its next read the same open stack reports nothing, and the
/// write lands.
///
/// Until #2343 the commit held the tree as one that does not read through, and
/// every read of the layer failed until the next sync or open, whether the
/// blocks arrived or not (#1935).
///
/// Before the maintainer's ruling of 2026-12-16, the claim was passed
/// over for `a`'s older one. Without the probe, the commit's dispatch
/// met the block, and the commit was refused with `VersionMismatch`.
async fn triggers_unread<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.commit(many_rules(4 * RULES)?).await?;
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    let triggers = trigger_blocks(&b, &theirs.tree).await?;
    assert!(
        !triggers.is_empty(),
        "the triggers are in blocks of their own"
    );
    let failing = Failing::new(a.operator.clone());
    for block in &triggers {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    stack
        .primary()
        .pull(Download::MinimalRanges)
        .perform(&failing)
        .await?;
    stack.repoint(&failing).await?;
    assert_eq!(
        stack.pointed(&notes()).map(|revision| revision.tree),
        Some(theirs.tree.clone()),
        "the stack stands at b's tree"
    );
    assert_eq!(a_reports(&stack), Vec::<String>::new());
    let both = ids(&["a1", "b1"]);
    assert_eq!(read(&stack, &failing).await?, both, "before the commit");
    let the = Term::from(QueryRelation::from("doc/note".parse::<Relation>().unwrap()));
    let every = the
        .of(Term::<Entity>::var("e"))
        .is(Term::<String>::var("v"));
    let every = AttributeQuery::from(every).with_layer(Term::Constant(Value::Entity(notes())));
    let mut live = stack.subscribe(every);
    stack.settle(&failing).await?;
    let first: usize = live.poll().iter().map(|delta| delta.asserted.len()).sum();
    assert_eq!(first, 2, "the subscription holds both notes");
    branch.refresh(&failing).await?;
    let head = branch.revision();
    let landed = stack
        .transaction()
        .assert(tagged("quiet"))
        .commit()
        .publish()
        .perform(&failing)
        .await;
    assert!(landed.is_ok(), "{}", shown(&landed));
    assert!(failing.failed() > 0, "the commit read the triggers");
    branch.refresh(&failing).await?;
    assert_ne!(branch.revision(), head, "the commit landed");
    assert!(
        stands_unread(&a_reports(&stack), &theirs.tree),
        "{:?}",
        a_reports(&stack)
    );
    let asked = failing.fetched();
    for _ in 0..2 {
        assert_eq!(read(&stack, &failing).await?, both, "after the commit");
        stack.settle(&failing).await?;
        assert!(
            live.poll()
                .iter()
                .all(|delta| delta.asserted.is_empty() && delta.retracted.is_empty()),
            "the subscription holds them after the commit"
        );
    }
    assert_eq!(failing.fetched(), asked, "no read asks a remote");
    let head = branch.revision();
    let written = stack
        .transaction()
        .assert(noted("a2", true))
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map(|_| ());
    assert!(
        triggers
            .iter()
            .any(|block| unwritable_layer_at(&written, &theirs.tree, block.as_bytes())),
        "{written:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "the refused write wrote nothing");

    for block in &triggers {
        let bytes = ArchiveScope::new(Subject::from(b.stack.primary().of().clone()))
            .index()
            .get(block.clone())
            .perform(&b.operator)
            .await?
            .expect("b holds its triggers");
        ArchiveScope::new(Subject::from(a.stack.primary().of().clone()))
            .index()
            .put(bytes)
            .perform(&a.operator)
            .await?;
    }
    // All but one of them here, whichever that is: the read that finds it
    // missing reads up to it, and the one after asks for it alone.
    assert!(triggers.len() > 1, "the triggers are in several blocks");
    for last in &triggers {
        for found in [false, true] {
            let waiting = Failing::new(a.operator.clone());
            waiting.fault(last.clone(), Fault::Absent);
            assert_eq!(
                read(&stack, &waiting).await?,
                both,
                "beside a missing block"
            );
            assert!(stands_unread(&a_reports(&stack), &theirs.tree));
            let asked = waiting.asked();
            let asked: Vec<_> = triggers
                .iter()
                .filter(|block| asked.contains(block))
                .collect();
            assert!(asked.contains(&last), "it is looked for");
            assert!(!found || asked == [last], "and it alone: {asked:?}");
            assert_eq!(waiting.fetched(), 0, "no read asks a remote");
        }
    }
    failing.heal();
    assert_eq!(read(&stack, &failing).await?, both, "once they arrived");
    assert_eq!(a_reports(&stack), Vec::<String>::new());
    stack
        .transaction()
        .assert(noted("a2", true))
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    assert_eq!(read(&stack, &failing).await?, ids(&["a1", "a2", "b1"]));
    Ok(())
}

#[dialog_common::test]
async fn it_commits_into_the_primary_past_a_tree_whose_rule_triggers_do_not_read() -> Result<()> {
    let seed = Seed::new(3151);
    let _entropy = seed.entropy();
    triggers_unread(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_commits_into_the_primary_past_a_tree_whose_rule_triggers_do_not_read_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3152);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    triggers_unread(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// `b`'s claim, which retires `a`'s, names a tree of [`many_rules`]
/// whose rule triggers are in blocks on no store `a` reaches, and every
/// other block of which reads. `a` syncs: its pull follows
/// [`Download::QueriedRanges`], cannot bring the blocks of the triggers,
/// and fails with `Unbrought`, naming the layer and the tree. Nothing
/// moves: `a` reads its own note, with nothing reported.
///
/// Before the maintainer's ruling of 2026-12-16, the pull left the tree
/// out of its download and landed, and the sync's probe of the triggers
/// passed the claim over and pointed the layer again at the revision
/// `a` stood at. Without that probe, `a` read nothing.
async fn triggers_unread_at_sync<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.commit(many_rules(RULES)?).await?;
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    let triggers = trigger_blocks(&b, &theirs.tree).await?;
    assert!(
        !triggers.is_empty(),
        "the triggers are in blocks of their own"
    );
    let failing = Failing::new(a.operator.clone());
    for block in &triggers {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    let head = branch.revision();
    let synced = stack.sync(Download::QueriedRanges).perform(&failing).await;
    assert!(
        matches!(
            &synced,
            Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                if *layer == notes() && *tree == theirs.tree
        ),
        "{synced:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "nothing moved");
    assert_eq!(read(&stack, &a.operator).await?, ids(&["a1"]));
    assert_eq!(a_reports(&stack), Vec::<String>::new());
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_sync_of_a_claim_whose_rule_triggers_do_not_read() -> Result<()> {
    let seed = Seed::new(3153);
    let _entropy = seed.entropy();
    triggers_unread_at_sync(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_sync_of_a_claim_whose_rule_triggers_do_not_read_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3154);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    triggers_unread_at_sync(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?)
        .await
}
/// The merge a sync builds on a replica's own revision, `ours`, does not
/// read through `ours`, and the rival it merges in names no block of
/// it: the sync sets `ours` aside and lands the rival, where it laid the
/// missing block to the rival.
///
/// `c` writes into the layer and syncs, and `d` writes and syncs, so
/// `d`'s claim, merged with `c`'s, is the one rival. `a`, which never
/// synced, writes [`MANY`] notes into the layer. `a` syncs through a
/// store under which every block of its tree is on no store except the
/// ones it reads as it opens and as it reads the history of its tree:
/// the merge is built on `ours`, the side holding `a`'s own latest
/// revision, and reads into it. The pull lands, the layer points at the
/// rival, `ours` stands beside it, and the layer reads `c`'s and `d`'s
/// notes. The push of the head then cannot carry `ours`, whose blocks
/// no store `a` reaches holds, and fails with `Uncarried`, naming the
/// layer and `ours`: the sync returns the push's error, and the
/// remote's head is where it was. Once `a` reads its blocks again, every
/// replica reads every note, at one claim.
///
/// Before the maintainer's ruling of 2026-12-16, the expectation was a
/// sync that landed whole. Before that, the merge laid the block to the
/// rival, set the rival aside and kept `ours`.
async fn own_merge_unread<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let mut drain = replicas.into_iter();
    let (mut a, c, d) = (
        drain.next().unwrap(),
        drain.next().unwrap(),
        drain.next().unwrap(),
    );
    c.write("c1").await?;
    c.sync(Download::QueriedRanges).await?;
    d.write("d1").await?;
    d.sync(Download::QueriedRanges).await?;
    let (notes_of_a, mut expected) = many("a");
    a.commit(notes_of_a).await?;
    let ours = a.stack.pointed(&notes()).expect("a points the layer");

    let root = Blake3Hash::from(*ours.tree.hash());
    let recording = Failing::new(a.operator.clone());
    let branch = a
        .repository
        .branch("main")
        .open()
        .perform(&recording)
        .await?;
    branch.stack().perform(&recording).await?;
    context_of(
        &ours,
        &ContextCache::with_capacity(64),
        &Subject::from(a.stack.primary().of().clone()),
        crate::erased(&recording),
    )
    .await?;
    let read_here = recording.asked();
    let beyond: Vec<Blake3Hash> =
        reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone()))
            .await?
            .into_iter()
            .filter(|block| *block != root && !read_here.contains(block))
            .collect();
    assert!(
        !beyond.is_empty(),
        "the tree has blocks the open does not read"
    );
    let failing = Failing::new(a.operator.clone());
    for block in &beyond {
        failing.fault(block.clone(), Fault::Absent);
    }
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    let upstream = a.origin.branch("main").open().perform(&a.operator).await?;
    let published = upstream.fetch().perform(&a.operator).await?;
    let synced = stack.sync(Download::QueriedRanges).perform(&failing).await;
    assert!(
        matches!(
            &synced,
            Err(SyncError::Push(PushError::Uncarried { layer, tree, .. }))
                if *layer == notes() && *tree == ours.tree
        ),
        "{synced:?}"
    );
    assert_eq!(
        upstream.fetch().perform(&a.operator).await?,
        published,
        "the refused push published nothing"
    );
    assert!(failing.failed() > 0, "the merge read into `ours`");
    branch.refresh(&failing).await?;
    let head = branch.revision().expect("a head");
    let claims = pointed(
        &branch.archive(),
        &head.tree,
        &notes(),
        crate::erased(&failing),
    )
    .await?;
    assert!(
        claims.iter().any(|claim| claim.tree == ours.tree),
        "`ours` stands beside the rival: {claims:?}"
    );
    assert_ne!(
        stack.pointed(&notes()).map(|revision| revision.tree),
        Some(ours.tree.clone()),
        "the layer points at the rival, not at `ours`"
    );
    let read = read(&stack, &a.operator).await?;
    assert!(
        read.contains(&"c1".to_string()) && read.contains(&"d1".to_string()),
        "{read:?}"
    );

    a.reopen().await?;
    let mut replicas = vec![a, c, d];
    quiesce(&replicas).await?;
    expected.extend(ids(&["c1", "d1"]));
    expected.sort();
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_its_own_revision_whose_merge_does_not_read_through_and_pushes_none()
-> Result<()> {
    let seed = Seed::new(3157);
    let _entropy = seed.entropy();
    own_merge_unread(apart(&seed, volatile_peers(&seed, 3).await).await?).await
}

#[dialog_common::test]
async fn it_sets_aside_its_own_revision_whose_merge_does_not_read_through_and_pushes_none_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3158);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    own_merge_unread(apart(&seed, filesystem_peers(&seed, 3, root.path()).await?).await?).await
}

/// The download modes, [`Download::MinimalRanges`] among them.
fn every_mode() -> Vec<Download> {
    let mut modes = modes();
    modes.insert(0, Download::MinimalRanges);
    modes
}

/// `b` publishes a primary whose pointer names a tree no replica and no
/// remote holds, with its head alone, and `a` pulls it with `mode`,
/// bringing the trees it points the layer at. Under every mode but
/// [`Download::MinimalRanges`] the pull cannot bring the tree, and fails
/// with `Unbrought` naming the layer and the tree: `a`'s head, its head
/// cell, its tracking cell, its claims and where its layer stands are
/// as they were, and the layer reads `a`'s note. Under
/// `MinimalRanges` the pull brings no tree and adopts the head by
/// reference: the claim is in `a`'s primary, the layer stands at it, and
/// a read of the layer fails naming the layer, the tree and the block.
async fn pull_in_a_mode<S: PeerSpace>(replicas: Vec<Apart<S>>, mode: Download) -> Result<()> {
    let (a, b) = pair(replicas);
    let described = format!("{mode:?}");
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    arrive(
        b.stack.primary(),
        &b.operator,
        pointer_at_nothing(&nowhere()),
    )
    .await?;
    b.stack.repoint(&b.operator).await?;
    b.bare_push().await?;

    let primary = a.stack.primary();
    let head = primary.revision();
    let tracked = primary.tracked();
    let claims = a.claims().await?;
    let stands = a.stack.pointed(&notes());
    let pulled = primary
        .pull(mode.clone())
        .pointing(vec![notes()])
        .perform(&a.operator)
        .await;
    if mode == Download::MinimalRanges {
        assert!(pulled.is_ok(), "{described}: {pulled:?}");
        assert_ne!(primary.revision(), head, "{described}: the head moved");
        a.stack.repoint(&a.operator).await?;
        assert!(
            a.claims()
                .await?
                .iter()
                .any(|claim| claim.tree == nowhere()),
            "{described}: the claim is in a's primary"
        );
        assert_eq!(a.stack.pointed(&notes()), None, "{described}");
        let read = read(&a.stack, &a.operator).await;
        assert!(unread_layer(&read, &nowhere()), "{described}: {read:?}");
        return Ok(());
    }
    assert!(
        matches!(
            &pulled,
            Err(PullError::Unbrought { layer, tree, .. }) if *layer == notes() && *tree == nowhere()
        ),
        "{described}: {pulled:?}"
    );
    assert_eq!(primary.revision(), head, "{described}: the head");
    assert_eq!(primary.tracked(), tracked, "{described}: the tracking cell");
    let reopened = a
        .repository
        .branch("main")
        .open()
        .perform(&a.operator)
        .await?;
    assert_eq!(reopened.revision(), head, "{described}: the head cell");
    assert_eq!(reopened.tracked(), tracked, "{described}");
    a.stack.repoint(&a.operator).await?;
    assert_eq!(a.claims().await?, claims, "{described}: the claims");
    assert_eq!(a.stack.pointed(&notes()), stands, "{described}");
    assert_eq!(a.read().await?, ids(&["a1"]), "{described}");
    Ok(())
}

#[dialog_common::test]
async fn it_pulls_a_head_pointing_at_a_tree_no_store_holds_as_its_download_asks() -> Result<()> {
    for (index, mode) in every_mode().into_iter().enumerate() {
        let seed = Seed::new(4131 + 2 * index as u64);
        let _entropy = seed.entropy();
        pull_in_a_mode(apart(&seed, volatile_peers(&seed, 2).await).await?, mode).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_pulls_a_head_pointing_at_a_tree_no_store_holds_as_its_download_asks_on_the_filesystem()
-> Result<()> {
    for (index, mode) in every_mode().into_iter().enumerate() {
        let seed = Seed::new(4132 + 2 * index as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        pull_in_a_mode(
            apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
            mode,
        )
        .await?;
    }
    Ok(())
}

/// `a`'s primary holds two claims of the layer: its own, at a tree it
/// holds whole, and `b`'s, newer, at a tree it has not fetched. `a` loses
/// the remote. The layer stands at `b`'s claim and at no older one: it
/// points nowhere `a` can read, a read of it fails naming the layer,
/// `b`'s tree and the block, a write into it is refused with
/// `LayerUnread` naming the same and writes nothing, and the stack
/// reports the claim. A commit into the primary alone lands. Back online,
/// `a` syncs and reads every note of both.
async fn newest_unfetched<S: PeerSpace>(mut replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = {
        let mut drain = replicas.drain(..);
        (drain.next().unwrap(), drain.next().unwrap())
    };
    let mut a = a;
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    for id in ["b1", "b2", "b3", "b4"] {
        b.write(id).await?;
    }
    b.sync(Download::QueriedRanges).await?;
    a.write("a2").await?;
    let ours = a.stack.pointed(&notes()).expect("a points the layer");
    a.whole().await?;
    a.pull_unfetched().await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");

    a.offline().await?;
    let claims = a.claims().await?;
    assert_eq!(claims.len(), 2, "a holds its claim and b's: {claims:?}");
    assert_eq!(
        elected(&claims).map(|claim| &claim.tree),
        Some(&theirs.tree),
        "b's claim is the newest"
    );
    assert!(claims.iter().any(|claim| claim.tree == ours.tree));
    assert_eq!(
        a.stack.pointed(&notes()),
        None,
        "the layer does not stand at a's own, older claim"
    );
    let reports = a.reports();
    assert!(
        matches!(&reports[..], [reason] if reason.contains("newest claim")
            && reason.contains(&format!("{:?}", theirs.tree))),
        "{reports:?}"
    );
    let read = read(&a.stack, &a.operator).await;
    assert!(unread_layer(&read, &theirs.tree), "{read:?}");
    let head = a.stack.primary().revision();
    let written = a.attempt(noted("off", true)).await;
    assert!(unwritable_layer(&written, &theirs.tree), "{written:?}");
    assert_eq!(a.stack.primary().revision(), head, "nothing was written");
    assert_eq!(a.claims().await?, claims);
    a.attempt(tagged("plain")).await?;
    assert_eq!(a.tags().await?, ids(&["plain"]));

    a.sync(Download::QueriedRanges).await?;
    assert_eq!(a.reports(), Vec::<String>::new());
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    let failures = unsettled(&mut replicas, &ids(&["a1", "a2", "b1", "b2", "b3", "b4"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_stands_at_the_newest_claim_it_cannot_fetch_and_not_at_an_older_one() -> Result<()> {
    let seed = Seed::new(4151);
    let _entropy = seed.entropy();
    newest_unfetched(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_stands_at_the_newest_claim_it_cannot_fetch_and_not_at_an_older_one_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(4152);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    newest_unfetched(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A push to a mirror forwards a carried layer tree from the remote
/// that holds it. `a` writes [`MANY`] notes into the layer and pushes to
/// the origin, which then holds the tree whole. `b` pulls the head with
/// none of the trees it points at, so it holds blocks of the tree by
/// reference alone, and pushes its primary to a mirror of the
/// repository it has never pushed to, where the claim is new: the push
/// fetches the tree from the origin and lands it on the mirror, every
/// block of it, before the head it publishes there.
async fn forwarded_to_a_mirror<S: PeerSpace>(
    seed: &Seed,
    peers: Vec<(Peer<S, Session>, Peer<S>)>,
) -> Result<()> {
    let (replicas, mirrors) = apart_mirrored(seed, peers, 1).await?;
    let (a, b) = pair(replicas);
    let (notes_of_a, _) = many("a");
    a.commit(notes_of_a).await?;
    a.push().await?;
    let carried = a.stack.pointed(&notes()).expect("a points the layer");
    let root = Blake3Hash::from(*carried.tree.hash());
    let blocks = reachable_blocks(&a.operator, a.stack.primary().of(), once(root.clone())).await?;
    assert!(blocks.len() > 1, "the tree has blocks under its root");
    for block in &blocks {
        assert!(a.upstream_holds(block).await?, "the origin holds {block}");
    }
    b.pull().await?;
    assert!(
        b.claims()
            .await?
            .iter()
            .any(|claim| claim.tree == carried.tree),
        "b holds a's claim"
    );
    let mut unheld = 0;
    for block in &blocks {
        let held_here = b
            .stack
            .primary()
            .archive()
            .index()
            .get(*block.as_bytes())
            .perform(&b.operator)
            .await?;
        unheld += usize::from(held_here.is_none());
    }
    assert!(unheld > 0, "b holds blocks of the tree by reference alone");

    let mirror = connect("mirror", mirrors[0].clone(), b.origin.did(), &b.operator).await?;
    let target = mirror.branch("main").open().perform(&b.operator).await?;
    b.stack
        .primary()
        .push()
        .to(&target)
        .perform(&b.operator)
        .await
        .map_err(|error| anyhow!("b pushes to the mirror: {error}"))?;
    assert_eq!(
        target.fetch().perform(&b.operator).await?,
        b.stack.primary().revision(),
        "the mirror holds b's head"
    );
    for block in &blocks {
        let on_mirror = mirror
            .archive()
            .index()
            .get(*block.as_bytes())
            .perform(&b.operator)
            .await?;
        assert!(on_mirror.is_some(), "the mirror holds {block}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_forwards_a_carried_layer_tree_from_the_remote_that_holds_it() -> Result<()> {
    let seed = Seed::new(4161);
    let _entropy = seed.entropy();
    forwarded_to_a_mirror(&seed, volatile_peers(&seed, 2).await).await
}

#[dialog_common::test]
async fn it_forwards_a_carried_layer_tree_from_the_remote_that_holds_it_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(4162);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    forwarded_to_a_mirror(&seed, filesystem_peers(&seed, 2, root.path()).await?).await
}

/// Two remotes, the root of a layer's tree served by one and the push going
/// to the other. `b` publishes a head to the origin without the tree its
/// claim names, and a mirror holds that tree whole. `a`, which wrote the
/// layer too, syncs with the origin and reads `b`'s tree from the mirror,
/// merges the two and pushes to the origin.
///
/// The mirror having served the root says nothing of the origin: the push
/// uploads the merged tree whole, not as a delta against a tree the origin
/// does not hold, so every block of it is on the origin.
async fn served_by_another_remote<S: PeerSpace>(
    seed: &Seed,
    peers: Vec<(Peer<S, Session>, Peer<S>)>,
) -> Result<()> {
    let (replicas, mirrors) = apart_mirrored(seed, peers, 1).await?;
    let (a, b) = pair(replicas);
    a.write("a1").await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.commit(many("b").0).await?;
    let theirs = b.stack.pointed(&notes()).expect("b points the layer");
    let root = Blake3Hash::from(*theirs.tree.hash());
    let mirror = connect("mirror", mirrors[0].clone(), b.origin.did(), &b.operator).await?;
    let target = mirror.branch("main").open().perform(&b.operator).await?;
    b.stack
        .primary()
        .push()
        .to(&target)
        .perform(&b.operator)
        .await
        .map_err(|error| anyhow!("b pushes to the mirror: {error}"))?;
    b.bare_push().await?;
    assert!(!b.upstream_holds(&root).await?, "the origin lacks b's tree");

    a.write("a2").await?;
    let mirror = connect("mirror", mirrors[0].clone(), a.origin.did(), &a.operator).await?;
    let routes = a.stack.primary().routes();
    let at = mirror.address();
    let _loan = routes.lend(
        a.stack.primary().of(),
        Some(HydrationRoute::Remote {
            address: at.address,
            subject: at.subject,
        }),
    );
    let served = routes.note();
    a.sync(Download::Everything).await?;
    let from = |remote: &ConnectedReplica| {
        let at = remote.address();
        served.by(&at.address, &at.subject, &root)
    };
    assert!(from(&mirror), "the mirror served the root of b's tree");
    assert!(!from(&a.origin), "the origin did not");

    let merged = a.stack.pointed(&notes()).expect("a points the layer");
    assert_ne!(merged.tree, theirs.tree, "a merged the layer");
    let merged_root = Blake3Hash::from(*merged.tree.hash());
    assert!(a.upstream_holds(&merged_root).await?, "a pushed the layer");
    let holes = layer_holes(&a).await?;
    assert!(holes.is_empty(), "{} blocks missing", holes.len());
    Ok(())
}

#[dialog_common::test]
async fn it_asks_a_remote_for_a_tree_another_remote_served() -> Result<()> {
    let seed = Seed::new(4163);
    let _entropy = seed.entropy();
    served_by_another_remote(&seed, volatile_peers(&seed, 2).await).await
}

#[dialog_common::test]
async fn it_asks_a_remote_for_a_tree_another_remote_served_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(4164);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    served_by_another_remote(&seed, filesystem_peers(&seed, 2, root.path()).await?).await
}

mod review_probes;

mod layers_5_probes;
