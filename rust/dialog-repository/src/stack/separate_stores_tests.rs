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
//! serves. In the browser the same paths are pinned over one store by
//! the forged claims of `merge_history_tests`
//! (`it_keeps_a_claim_it_cannot_read_through_its_own_writes`,
//! `it_opens_offline_passing_over_a_claim_it_cannot_fetch`).

use std::collections::BTreeSet;
use std::env;
use std::fs::create_dir_all;
use std::iter::once;
use std::ops::Range;
use std::path::Path;
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow};
use dialog_corpus::{Changes, Entity};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::Seed;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{NativeSpace, VolatileSpace};
use dialog_storage::resource::Resource as _;

use super::merge_history_tests::{
    Choices, noted, notes, nowhere, pointer_at_nothing, read, seeded_on_the_filesystem, titled,
    titles,
};
use crate::RemoteFallback;
use crate::helpers::{arrive, connect, reachable_blocks};
use crate::stack::durable::{Pointed, pointed};
use crate::{
    Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, Resolved, Route,
    SiteAddress, Stack, Tracking,
};

/// One replica: a peer with a store of its own, its repository, and the
/// stack on the branch it syncs with the remote.
struct Apart<S: PeerSpace> {
    name: String,
    operator: Peer<S, Session>,
    repository: Repository,
    stack: Stack,
}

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
                .tree(revision.tree, None)
                .perform(&self.operator)
                .await
                .map_err(|error| anyhow!("{} downloads its layer: {error}", self.name))?;
        }
        Ok(())
    }

    /// Push the primary alone, uploading none of the trees it points at.
    async fn push(&self) -> Result<()> {
        self.stack
            .primary()
            .push()
            .perform(&self.operator)
            .await
            .map_err(|error| anyhow!("{} pushes: {error}", self.name))?;
        Ok(())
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
            .map_err(|error| anyhow!("{} reads: {error}", self.name))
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
    let (owner, owner_profile) = &peers[0];
    let source = owner_profile
        .space(seed.name("apart-source"))
        .create()
        .perform(owner)
        .await?;
    // A directory no other run serves: a seed names the same remote in
    // every run of it, and the temporary directory outlives a run.
    static RUNS: AtomicU64 = AtomicU64::new(0);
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
    let address = SiteAddress::Fs(FsAddress::new(location));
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
            repository,
            stack,
        };
        replica.sync(Download::QueriedRanges).await?;
        replicas.push(replica);
    }
    Ok(replicas)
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
/// own, and loses the remote. Its stack opens; the claim is passed over
/// and reported; the layer reads `a`'s own notes; a write into it lands,
/// twice, across a reopen, and `b`'s claim is still in `a`'s primary and
/// still reported each time. Back online, `a` merges it: both replicas
/// read every note of both, at one revision, with one claim and nothing
/// reported.
///
/// Before a replica left a claim it cannot read alone, the stack failed
/// to open offline ("the tracked remote ... is unavailable"), and where
/// the claim's content did not read, `a`'s write superseded it under
/// `last` and the report of it disappeared.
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
    let held = |claims: &[Pointed]| claims.iter().any(|claim| claim.tree == theirs.tree);

    a.offline().await?;
    assert_eq!(a.claims().await?.len(), 2, "a holds its claim and b's");
    let reports = a.reports();
    assert!(
        matches!(&reports[..], [reason] if reason.contains("passed over")
            && reason.contains("could not be fetched now")),
        "{reports:?}"
    );
    assert_eq!(a.read().await?, ids(&["a1", "a2"]));
    let head = a.stack.primary().revision();
    assert_eq!(
        a.stack.primary().revision(),
        head,
        "passing a claim over writes nothing"
    );

    a.write("off1").await?;
    assert!(held(&a.claims().await?), "a's write kept b's claim");
    assert!(
        matches!(&a.reports()[..], [reason] if reason.contains("passed over")),
        "{:?}",
        a.reports()
    );
    a.reopen().await?;
    assert!(
        matches!(&a.reports()[..], [reason] if reason.contains("passed over")),
        "{:?}",
        a.reports()
    );
    a.write("off2").await?;
    assert!(held(&a.claims().await?), "a's second write kept b's claim");
    assert_eq!(a.read().await?, ids(&["a1", "a2", "off1", "off2"]));

    a.sync(Download::QueriedRanges).await?;
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    let expected = ids(&["a1", "a2", "b1", "b2", "b3", "b4", "off1", "off2"]);
    let failures = unsettled(&mut replicas, &expected).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_writes_offline_beside_a_claim_it_has_not_fetched() -> Result<()> {
    let seed = Seed::new(71);
    let _entropy = seed.entropy();
    offline_writes(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_writes_offline_beside_a_claim_it_has_not_fetched_on_the_filesystem() -> Result<()> {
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

/// `b` pushes a primary whose pointer names a tree no replica and no
/// remote holds, and `a`, which reads notes of its own, pulls that
/// primary in a sync with `mode`. The sync lands: `b`'s claim is passed
/// over and reported, `a` reads its notes, and the claim is still in
/// `a`'s primary. A second sync, which pulls nothing, lands too.
///
/// Each mode runs on replicas of its own, because only the sync that
/// pulls `b`'s primary downloads the tree it points at.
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
    b.push().await?;
    a.write("a2").await?;
    for turn in ["pulling the claim", "pulling nothing"] {
        a.stack
            .sync(mode.clone())
            .perform(&a.operator)
            .await
            .map_err(|error| anyhow!("a syncs with {described}, {turn}: {error}"))?;
        assert_eq!(a.read().await?, ids(&["a1", "a2"]), "{described}, {turn}");
        assert!(
            a.claims()
                .await?
                .iter()
                .any(|claim| claim.tree == nowhere()),
            "{described}, {turn}: the claim a cannot read is still in its primary"
        );
        assert!(
            a.reports()
                .iter()
                .any(|reason| reason.contains("passed over")),
            "{described}, {turn}: {:?}",
            a.reports()
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_syncs_past_a_tree_no_remote_holds_in_every_download_mode() -> Result<()> {
    for (index, mode) in modes().into_iter().enumerate() {
        let seed = Seed::new(730 + index as u64);
        let _entropy = seed.entropy();
        unheld_tree_in_a_mode(apart(&seed, volatile_peers(&seed, 2).await).await?, mode).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_syncs_past_a_tree_no_remote_holds_in_every_download_mode_on_the_filesystem()
-> Result<()> {
    for (index, mode) in modes().into_iter().enumerate() {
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

    use crate::stack::durable::{elected, read_claim};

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
/// The stack opens; the claim is passed over and reported; the layer
/// reads as empty, since no claim of it reads here yet; and a write into
/// it lands beside `b`'s claim, which is still in `a`'s primary. Back
/// online, `a` merges it and both replicas read both notes.
///
/// A layer whose only claim names content that does not read is another
/// case, and stays set aside and refused a write
/// (`it_opens_a_stack_whose_pointer_names_a_tree_it_cannot_read` in
/// `derived_errors_tests`): what `a` holds here is only out of reach.
///
/// Before, the read that could not be made failed the resolve, and the
/// stack did not open.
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
    let passed = |a: &Apart<S>| {
        let reports = a.reports();
        assert!(
            matches!(&reports[..], [reason] if reason.contains("passed over")
                && reason.contains("could not be fetched now")),
            "{reports:?}"
        );
    };
    passed(&a);
    assert_eq!(a.read().await?, Vec::<String>::new());

    a.write("off").await?;
    let held = a.claims().await?;
    assert_eq!(held.len(), 2, "a's claim stands beside b's: {held:?}");
    assert!(held.iter().any(|claim| claim.tree == theirs.tree));
    passed(&a);
    assert_eq!(a.read().await?, ids(&["off"]));
    a.reopen().await?;
    passed(&a);
    assert_eq!(a.read().await?, ids(&["off"]));

    a.sync(Download::QueriedRanges).await?;
    let mut replicas = vec![a, b];
    quiesce(&replicas).await?;
    let failures = unsettled(&mut replicas, &ids(&["b1", "off"])).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_writes_offline_into_a_layer_whose_only_claim_it_has_not_fetched() -> Result<()> {
    let seed = Seed::new(79);
    let _entropy = seed.entropy();
    offline_sole_claim(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_writes_offline_into_a_layer_whose_only_claim_it_has_not_fetched_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(80);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    offline_sole_claim(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// `a` holds `b`'s claim alone, at a tree it has not fetched, and has
/// lost the remote: the claim is passed over and reported and the layer
/// reads empty. The remote returns and `a` syncs, with nothing to pull,
/// since its primary is the one upstream: the sync reads the claim, the
/// layer reads `b`'s note, live and opened afresh, and nothing is
/// reported.
///
/// Before a sync held the claims it reads again as it begins, the stack
/// went on holding the layer as it read it offline, empty and reported,
/// until its primary moved or it was opened again.
async fn back_online<S: PeerSpace>(mut replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = {
        let mut drain = replicas.drain(..);
        (drain.next().unwrap(), drain.next().unwrap())
    };
    let mut a = a;
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;
    a.pull_unfetched().await?;
    a.offline().await?;
    let reports = a.reports();
    assert!(
        matches!(&reports[..], [reason] if reason.contains("passed over")
            && reason.contains("could not be fetched now")),
        "{reports:?}"
    );
    assert_eq!(a.read().await?, Vec::<String>::new());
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

/// One run of the wide property over separate stores: two to four
/// replicas write notes, retract them, write them again, set the one
/// title, sync, pull their primary alone (leaving claims at trees they
/// have not fetched), lose the remote, some straight after such a pull
/// (and then only read, write and reopen, with claims they cannot read
/// standing), come back by syncing,
/// and reopen their stacks, in an order `seed` chooses. A replica that
/// loses the remote first fetches the whole of the trees it stands at:
/// what it cannot read afterwards is the claims it has not fetched, not
/// a range of its own layer it never queried. Once they
/// quiesce, every replica reads every surviving note, at one revision
/// and tree, with one claim of the pointer and nothing reported.
async fn wide_apart<S: PeerSpace>(
    seed: &Seed,
    mut replicas: Vec<Apart<S>>,
    steps_count: usize,
) -> Result<Vec<String>> {
    let mut choices = Choices(seed.value() ^ 0xa9a7);
    let count = replicas.len();
    let mut offline = vec![false; count];
    let mut written = BTreeSet::new();
    let mut retracted = BTreeSet::new();
    let mut again = BTreeSet::new();
    let mut steps = Vec::new();
    for step in 0..steps_count {
        let at = choices.below(count);
        let name = replicas[at].name.clone();
        let choice = choices.below(16);
        let outcome = match choice {
            0..=3 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: +{id}"));
                written.insert(id.clone());
                replicas[at].write(&id).await
            }
            4 => {
                let held = replicas[at].read().await?;
                if held.is_empty() {
                    continue;
                }
                let id = held[choices.below(held.len())].clone();
                steps.push(format!("{name}: -{id}"));
                retracted.insert(id.clone());
                replicas[at].retract(&id).await
            }
            5 => {
                let gone: Vec<String> = retracted.iter().cloned().collect();
                if gone.is_empty() {
                    continue;
                }
                let id = gone[choices.below(gone.len())].clone();
                steps.push(format!("{name}: +{id} (again)"));
                again.insert(id.clone());
                replicas[at].write(&id).await
            }
            6 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: title={id}"));
                replicas[at].commit(titled(&id)).await
            }
            7 => {
                steps.push(format!("{name}: reopen"));
                replicas[at].reopen().await
            }
            8 | 9 if !offline[at] => {
                steps.push(format!("{name}: pull"));
                replicas[at].pull().await
            }
            10 if !offline[at] => {
                steps.push(format!("{name}: offline"));
                offline[at] = true;
                match replicas[at].whole().await {
                    Ok(()) => replicas[at].offline().await,
                    Err(error) => Err(error),
                }
            }
            11 if !offline[at] => {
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
            8..=11 => continue,
            _ => {
                steps.push(format!("{name}: sync"));
                offline[at] = false;
                replicas[at].sync(Download::QueriedRanges).await
            }
        };
        if let Some(last) = steps.last() {
            replicas[at].trace(last).await;
        }
        if let Err(error) = outcome {
            return Ok(vec![format!(
                "seed {} ({}): {error}",
                seed.value(),
                steps.join("; ")
            )]);
        }
    }
    if let Err(error) = quiesce(&replicas).await {
        return Ok(vec![format!(
            "seed {} ({}): quiescing: {error}",
            seed.value(),
            steps.join("; ")
        )]);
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
/// for a wider run by hand.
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
