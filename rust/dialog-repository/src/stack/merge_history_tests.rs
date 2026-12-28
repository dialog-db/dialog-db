//! A durable layer's merge never loses a write: whatever order replicas
//! write, retract, deliver and sync in, once they stop and sync in turn
//! every replica reads every note written and not retracted, no sync
//! fails, and each replica opened afresh reads the same.
//!
//! A merge is minted on the merging replica's own line, and its causal
//! context then claims every revision of that line up to its edition
//! (one origin's revisions form a chain, so a context keeps a watermark
//! per origin). A merge whose tree does not hold the replica's own
//! latest revision would claim a history it does not hold, and the next
//! merge would screen that revision's claims out as seen and removed.
//!
//! Every run derives its keys, names and line identifiers from a
//! [`Seed`], so a seed replays one run exactly.
//!
//! The replicas are branches of one repository, each with a mailbox, as
//! in `convergence_tests`: a replica pulls from every other replica's
//! mailbox, and a mailbox catches up with its replica only when it is
//! delivered.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::iter::once;
use std::ops::Range;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;

use anyhow::{Result, anyhow};
use base58::ToBase58 as _;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{Edition, History as _, Origin, TreeHistory, Watermark, region_in};
use dialog_corpus::tree::CorpusExt as _;
use dialog_corpus::{
    ArchiveDelta, Cardinality, Changes, Entity, Relation, Statement as _, Update as _, Value,
    context_entry,
};
use dialog_peer::helpers::Seed;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Term};
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace;

use crate::helpers::arrive;
use crate::placement::{Pointer, branch_revision_attr, branch_tree_attr, tree_value};
use crate::stack::durable::{Pointed, elected, pointed};
use crate::{
    Branch, CommitError, Download, Index, LayerDeclaration, LayerType, PullError, Repository,
    RepositoryExt as _, Stack, StackEnv, SyncError, TreeReference,
};

pub(super) fn notes() -> Entity {
    "memory:notes".parse().unwrap()
}

/// `doc/note` of `doc:<id>` as `from <id>`, in `memory:notes`, asserted
/// or retracted.
pub(super) fn noted(id: &str, asserted: bool) -> Changes {
    let statement = AttributeStatement {
        the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
        of: format!("doc:{id}").parse().unwrap(),
        is: Value::String(format!("from {id}")),
        cardinality: Some(Cardinality::Many),
    }
    .at(notes());
    let mut changes = Changes::new();
    if asserted {
        statement.assert(&mut changes);
    } else {
        statement.retract(&mut changes);
    }
    changes
}

/// The notes a read of `memory:notes` through `stack` finds, by id,
/// sorted.
pub(super) async fn read<Env: StackEnv + 'static>(
    stack: &Stack,
    operator: &Env,
) -> Result<Vec<String>> {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>().unwrap()))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(notes())));
    let claims: Vec<dialog_query::Claim> = stack
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    let mut ids: Vec<String> = claims
        .iter()
        .filter_map(|claim| match &claim.is {
            Value::String(text) => text.strip_prefix("from ").map(str::to_string),
            _ => None,
        })
        .collect();
    ids.sort();
    Ok(ids)
}

/// Whether `reports`, what a stack reports of the layer, are the one
/// report of a layer standing at its newest claim, at `tree`, which the
/// replica cannot read.
pub(super) fn stands_unread(reports: &[String], tree: &TreeReference) -> bool {
    matches!(reports, [reason] if reason.contains("newest claim")
        && reason.contains("cannot read")
        && reason.contains(&tree.to_string()))
}

/// Whether `read`, a read of the layer, failed as one that takes a layer
/// standing at `tree`, which the replica cannot read: the error names
/// the layer and the tree, and its reason the tree's root block.
pub(super) fn unread_layer<T>(read: &Result<T>, tree: &TreeReference) -> bool {
    unread_layer_at(read, tree, tree.hash())
}

/// [`unread_layer`], the reason naming `block`, the block of the tree
/// the read could not find.
pub(super) fn unread_layer_at<T>(read: &Result<T>, tree: &TreeReference, block: &[u8]) -> bool {
    let block = block.to_base58();
    match read {
        Ok(_) => false,
        Err(error) => matches!(
            error.downcast_ref::<dialog_query::EvaluationError>(),
            Some(dialog_query::EvaluationError::UnreadLayer { layer, tree: at, reason })
                if *layer == notes() && *at == tree.to_string() && reason.contains(&block)
        ),
    }
}

/// Whether `written`, a commit writing into the layer, was refused as
/// one into a layer standing at `tree`, which the replica cannot read:
/// the error names the layer and the tree, and its reason the tree's
/// root block.
pub(super) fn unwritable_layer(written: &Result<(), CommitError>, tree: &TreeReference) -> bool {
    unwritable_layer_at(written, tree, tree.hash())
}

/// [`unwritable_layer`], the reason naming `block`, the block of the
/// tree the write could not find.
pub(super) fn unwritable_layer_at(
    written: &Result<(), CommitError>,
    tree: &TreeReference,
    block: &[u8],
) -> bool {
    let block = block.to_base58();
    matches!(
        written,
        Err(CommitError::LayerUnread { layer, tree: at, reason })
            if *layer == notes() && at == tree && reason.contains(&block)
    )
}

/// One replica: its branch, the stack on it, and its mailbox.
struct Replica {
    name: String,
    stack: Stack,
    mail: Branch,
}

impl Replica {
    async fn sync<S: PeerSpace>(&self, operator: &Peer<S, Session>) -> Result<()> {
        self.stack
            .sync(Download::QueriedRanges)
            .perform(operator)
            .await
            .map_err(|error| anyhow!("{} syncs: {error}", self.name))
    }

    /// [`sync`](Self::sync), answering the sync's own error.
    async fn synced<S: PeerSpace>(
        &self,
        operator: &Peer<S, Session>,
        download: Download,
    ) -> Result<(), SyncError> {
        self.stack.sync(download).perform(operator).await
    }

    /// [`commit`](Self::commit), answering the commit's own error.
    async fn attempt<S: PeerSpace>(
        &self,
        operator: &Peer<S, Session>,
        changes: Changes,
    ) -> Result<(), CommitError> {
        self.stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(operator)
            .await
            .map(|_| ())
    }

    async fn deliver<S: PeerSpace>(&self, operator: &Peer<S, Session>) -> Result<()> {
        self.mail
            .pull(Download::QueriedRanges)
            .perform(operator)
            .await?;
        Ok(())
    }

    async fn commit<S: PeerSpace>(
        &self,
        operator: &Peer<S, Session>,
        changes: Changes,
    ) -> Result<()> {
        self.stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    }

    /// Write the note `id`.
    async fn write<S: PeerSpace>(&self, operator: &Peer<S, Session>, id: &str) -> Result<()> {
        self.commit(operator, noted(id, true)).await
    }

    /// Retract the note `id`.
    async fn retract<S: PeerSpace>(&self, operator: &Peer<S, Session>, id: &str) -> Result<()> {
        self.commit(operator, noted(id, false)).await
    }

    async fn read<S: PeerSpace>(&self, operator: &Peer<S, Session>) -> Result<Vec<String>> {
        read(&self.stack, operator).await
    }
}

/// A repository whose key and name `seed` derives, opened under
/// `profile`.
async fn repository<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<Repository<dialog_credentials::SignerCredential>> {
    Ok(profile
        .space(seed.name("layer-merge"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(operator)
        .await?)
}

/// `count` replicas of `repository`, each having declared `memory:notes`
/// apart and committed, every declaration delivered to every replica.
async fn replicas<S: PeerSpace>(
    operator: &Peer<S, Session>,
    repository: &Repository<dialog_credentials::SignerCredential>,
    count: usize,
) -> Result<Vec<Replica>> {
    let names: Vec<String> = (0..count)
        .map(|index| char::from(b'a' + index as u8).to_string())
        .collect();
    let mut opened = Vec::new();
    for name in &names {
        let branch = repository
            .branch(name.as_str())
            .open()
            .perform(operator)
            .await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(notes(), LayerType::Branch))
            .commit()
            .publish()
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;
        let mail = repository
            .branch(format!("{name}-mail"))
            .open()
            .perform(operator)
            .await?;
        mail.pull_from(&branch).perform(operator).await?;
        opened.push((name.clone(), branch, mail));
    }
    for (index, (_, branch, _)) in opened.iter().enumerate() {
        for (other, (_, _, mail)) in opened.iter().enumerate() {
            if other != index {
                branch.pull_from(mail).perform(operator).await?;
            }
        }
    }
    let mut replicas = Vec::new();
    for (name, branch, mail) in opened {
        let stack = branch.stack().perform(operator).await?;
        replicas.push(Replica { name, stack, mail });
    }
    for replica in &replicas {
        replica.deliver(operator).await?;
    }
    for replica in &replicas {
        replica.sync(operator).await?;
    }
    for replica in &replicas {
        replica.deliver(operator).await?;
    }
    Ok(replicas)
}

/// Deliver every replica, then sync the replicas in turn, each
/// delivering after it syncs, until a round moves no layer: every
/// mailbox is then current when a round begins, so a round that moves
/// nobody leaves each replica holding what every other holds.
async fn quiesce<S: PeerSpace>(replicas: &[Replica], operator: &Peer<S, Session>) -> Result<()> {
    for replica in replicas {
        replica.deliver(operator).await?;
    }
    for _ in 0..replicas.len() + 2 {
        let before: Vec<_> = replicas
            .iter()
            .map(|replica| replica.stack.pointed(&notes()))
            .collect();
        for replica in replicas {
            replica.sync(operator).await?;
            replica.deliver(operator).await?;
        }
        let after: Vec<_> = replicas
            .iter()
            .map(|replica| replica.stack.pointed(&notes()))
            .collect();
        if before == after {
            break;
        }
    }
    Ok(())
}

/// What each replica reads, and reads opened afresh from its branch,
/// that is not `expected`.
async fn misreads<S: PeerSpace>(
    replicas: &[Replica],
    repository: &Repository<dialog_credentials::SignerCredential>,
    operator: &Peer<S, Session>,
    expected: &[String],
) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    for replica in replicas {
        let reads = replica.read(operator).await?;
        if reads != expected {
            failures.push(format!("{} reads {reads:?}", replica.name));
        }
        let branch = repository
            .branch(replica.name.as_str())
            .open()
            .perform(operator)
            .await?;
        let cold = branch.stack().perform(operator).await?;
        let reads = read(&cold, operator).await?;
        if reads != expected {
            failures.push(format!("{} reopened reads {reads:?}", replica.name));
        }
    }
    Ok(failures)
}

/// The schedule a review found to drop `a`'s own note: four replicas
/// each write one note, `b` merges them all, `c` and `d` write again on
/// what they held, and `a` then syncs. `b`'s merge has seen `a`'s
/// revision, so `a`'s own pointer is not among the sides `a` merges;
/// before the fix `a` merged from whichever side sorted first, minting a
/// merge on its own line over a tree that never held its revision.
async fn dropped_own_write<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<Vec<String>> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 4).await?;
    let [a, b, c, d] = &replicas[..] else {
        unreachable!("four replicas");
    };
    for replica in &replicas {
        replica
            .write(operator, &format!("init{}", replica.name))
            .await?;
    }
    for replica in &replicas {
        replica.deliver(operator).await?;
    }
    b.sync(operator).await?;
    b.deliver(operator).await?;
    c.write(operator, "c1").await?;
    d.write(operator, "d1").await?;
    c.deliver(operator).await?;
    d.deliver(operator).await?;
    a.sync(operator).await?;

    let expected: Vec<String> = ["c1", "d1", "inita", "initb", "initc", "initd"]
        .iter()
        .map(|id| id.to_string())
        .collect();
    let mut failures = Vec::new();
    let reads = a.read(operator).await?;
    if reads != expected {
        failures.push(format!(
            "seed {}: a reads {reads:?} after it syncs",
            seed.value()
        ));
    }
    quiesce(&replicas, operator).await?;
    for failure in misreads(&replicas, &repository, operator, &expected).await? {
        failures.push(format!("seed {}, synced in turn: {failure}", seed.value()));
    }
    Ok(failures)
}

/// The seeds [`dropped_own_write`] runs: before the fix, seed 0 lost
/// `inita` on every replica, on both providers, and 1 to 7 did not. All
/// are held to every write.
const SCHEDULE_SEEDS: [u64; 8] = [0, 1, 2, 3, 4, 5, 6, 7];

/// The review's schedule keeps every replica's own write, on every seed.
#[dialog_common::test]
async fn it_keeps_a_replicas_own_write_its_merge_did_not_see() -> Result<()> {
    let mut failures = Vec::new();
    for value in SCHEDULE_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        failures.extend(dropped_own_write(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// A session on a peer kept on the filesystem under `root`, whose key
/// `seed` derives.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn seeded_on_the_filesystem(
    seed: &Seed,
    root: &Path,
) -> Result<(Peer<NativeSpace, Session>, Peer<NativeSpace>)> {
    use dialog_capability::Subject;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::{open_peer_as, test_owned};
    use dialog_storage::provider::storage::Storage;
    let profile = open_peer_as(
        test_owned(Storage::<NativeSpace>::default()).await,
        Location::new(
            Directory::At(root.to_string_lossy().into_owned()),
            seed.name("profile"),
        ),
        seed.credential("profile").await?,
    )
    .await?;
    let operator = profile
        .session(b"test")
        .space(profile.state())
        .allow(Subject::any())
        .await?;
    Ok((operator, profile))
}

/// [`it_keeps_a_replicas_own_write_its_merge_did_not_see`] on the
/// filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_replicas_own_write_its_merge_did_not_see_on_the_filesystem() -> Result<()> {
    let mut failures = Vec::new();
    for value in SCHEDULE_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        failures.extend(dropped_own_write(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Pull `replica`'s primary alone, as `Branch::pull` does: the claims
/// of a durable layer's pointer the pull brings are left as they land,
/// none merged. A sync whose pull landed and whose merge then failed
/// leaves the same state. The stack then reads where the pull left the
/// primary, as it does before a dispatch (a dispatch opened on the
/// layers it held before is refused as stale).
async fn pull_primary<S: PeerSpace>(replica: &Replica, operator: &Peer<S, Session>) -> Result<()> {
    replica
        .stack
        .primary()
        .pull(Download::QueriedRanges)
        .perform(operator)
        .await?;
    replica.stack.repoint(operator).await?;
    Ok(())
}

/// The schedule a review found to drop `a`'s own note when `a`'s primary
/// holds two claims before it syncs: `a` writes `a1`, `b` writes three
/// notes, both deliver, `a` pulls its primary alone (claims of `a` and
/// `b`, `b`'s elected), `c` writes and delivers, `a` syncs. The pointer
/// `a` elected before the sync is `b`'s; a merge built on the side
/// holding it, not on the side holding `a`'s own latest revision, mints
/// on `a`'s line above `a1` and screens it out. With `write_first`, `a`
/// writes `a2` into the layer before it syncs, minting on the elected
/// claim.
async fn held_two_claims<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    write_first: bool,
) -> Result<Vec<String>> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 3).await?;
    let [a, b, c] = &replicas[..] else {
        unreachable!("three replicas");
    };
    a.write(operator, "a1").await?;
    for id in ["b1", "b2", "b3"] {
        b.write(operator, id).await?;
    }
    a.deliver(operator).await?;
    b.deliver(operator).await?;
    pull_primary(a, operator).await?;
    let mut expected = vec!["a1", "b1", "b2", "b3", "c1"];
    if write_first {
        a.write(operator, "a2").await?;
        expected.insert(1, "a2");
    }
    c.write(operator, "c1").await?;
    c.deliver(operator).await?;
    a.sync(operator).await?;
    let expected: Vec<String> = expected.iter().map(|id| id.to_string()).collect();
    let mut failures = Vec::new();
    let reads = a.read(operator).await?;
    if reads != expected {
        failures.push(format!(
            "seed {}: a reads {reads:?} after it syncs",
            seed.value()
        ));
    }
    quiesce(&replicas, operator).await?;
    for failure in misreads(&replicas, &repository, operator, &expected).await? {
        failures.push(format!("seed {}, synced in turn: {failure}", seed.value()));
    }
    failures.extend(
        heads_differ(&replicas)
            .into_iter()
            .map(|failure| format!("seed {}, synced in turn: {failure}", seed.value())),
    );
    Ok(failures)
}

/// The seeds [`held_two_claims`] runs. Before the merge built on the
/// side holding the replica's own latest revision, seeds 3, 6, 8, 9, 10,
/// 11 and 13 lost `a1` on every replica.
const TWO_CLAIM_SEEDS: Range<u64> = 0..16;

/// A replica whose primary holds two claims of a layer before it syncs
/// (a plain pull, or a sync that failed after its pull) keeps its own
/// write through the sync.
#[dialog_common::test]
async fn it_keeps_a_replicas_own_write_when_its_primary_held_two_claims() -> Result<()> {
    let mut failures = Vec::new();
    for value in TWO_CLAIM_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        failures.extend(held_two_claims(&seed, &operator, &profile, false).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// [`it_keeps_a_replicas_own_write_when_its_primary_held_two_claims`] on
/// the filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_replicas_own_write_when_its_primary_held_two_claims_on_the_filesystem()
-> Result<()> {
    let mut failures = Vec::new();
    for value in TWO_CLAIM_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        failures.extend(held_two_claims(&seed, &operator, &profile, false).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// A replica that writes into a layer while its primary holds two claims
/// of it keeps the write it made before, and the one it makes.
#[dialog_common::test]
async fn it_keeps_a_replicas_own_writes_when_it_writes_over_two_claims() -> Result<()> {
    let mut failures = Vec::new();
    for value in TWO_CLAIM_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        failures.extend(held_two_claims(&seed, &operator, &profile, true).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// [`it_keeps_a_replicas_own_writes_when_it_writes_over_two_claims`] on
/// the filesystem provider. Native only, as above.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_replicas_own_writes_when_it_writes_over_two_claims_on_the_filesystem()
-> Result<()> {
    let mut failures = Vec::new();
    for value in TWO_CLAIM_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        failures.extend(held_two_claims(&seed, &operator, &profile, true).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// A pointer of `memory:notes` at `tree`, naming a revision no tree
/// holds: what a peer on another release, or a broken one, may sync.
pub(super) fn pointer_at_nothing(tree: &TreeReference) -> Changes {
    let mut changes = Changes::new();
    changes.associate(
        branch_revision_attr(),
        notes(),
        Value::Entity("revision:nowhere".parse().unwrap()),
        Cardinality::One,
    );
    changes.associate(
        branch_tree_attr(),
        notes(),
        tree_value(tree),
        Cardinality::One,
    );
    changes
}

/// The tree no replica holds a block of.
pub(super) fn nowhere() -> TreeReference {
    TreeReference::from([7u8; 32])
}

/// Peer `b` points the layer at a tree no replica holds, through its
/// own primary, and delivers; `a`, which reads a note of its own, syncs.
/// The pull follows its [`Download`]: under [`Download::QueriedRanges`]
/// it brings every tree a claim of the pulled primary points the layer
/// at, cannot bring `b`'s, and fails with `Unbrought`, naming the layer
/// and the tree; nothing moves, `a` reads its note and its write lands.
/// Under [`Download::MinimalRanges`] the pull brings nothing and adopts
/// the head by reference: `b`'s claim lands in `a`'s primary beside
/// `a`'s own, newer one, and is reported as left as it is, while the
/// layer reads `a`'s notes. ([`garbage_elected_over_readable`] pins the
/// layer standing at such a claim when it is the newest.)
///
/// Before the maintainer's ruling of 2026-12-16, a tree no store held
/// was left out of the download, the sync landed, and `b`'s claim was
/// passed over: `a` read its note and wrote beside the claim.
async fn unreadable_peer_pointer<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!("two replicas");
    };
    a.write(operator, "a1").await?;
    arrive(b.stack.primary(), operator, pointer_at_nothing(&nowhere())).await?;
    b.stack.repoint(operator).await?;
    b.deliver(operator).await?;

    let before = a.stack.primary().revision();
    let synced = a.synced(operator, Download::QueriedRanges).await;
    assert!(
        matches!(
            &synced,
            Err(SyncError::Pull(PullError::Unbrought { layer, tree, .. }))
                if *layer == notes() && *tree == nowhere()
        ),
        "{synced:?}"
    );
    assert_eq!(a.stack.primary().revision(), before, "nothing moved");
    assert!(a.stack.set_aside().is_empty(), "{:?}", a.stack.set_aside());
    assert_eq!(a.read(operator).await?, vec!["a1".to_string()]);
    a.write(operator, "a2").await?;
    assert_eq!(
        a.read(operator).await?,
        vec!["a1".to_string(), "a2".to_string()]
    );

    a.synced(operator, Download::MinimalRanges)
        .await
        .map_err(|error| anyhow!("a syncs by reference: {error}"))?;
    let head = a.stack.primary().revision().expect("a head");
    let claims = pointed(
        &a.stack.primary().archive(),
        &head.tree,
        &notes(),
        crate::erased(operator),
    )
    .await?;
    assert!(
        claims.iter().any(|claim| claim.tree == nowhere()),
        "the peer's claim landed: {claims:?}"
    );
    assert!(
        left_unread(&reports(&a.stack), &nowhere()),
        "{:?}",
        reports(&a.stack)
    );
    assert_eq!(
        a.read(operator).await?,
        vec!["a1".to_string(), "a2".to_string()]
    );
    Ok(())
}

/// A sync from a peer whose pointer names a tree no replica holds
/// follows its download: it fails and moves nothing when the download
/// asks for the tree, and adopts the claim by reference, which the layer
/// then stands at, when it does not ([`unreadable_peer_pointer`]).
#[dialog_common::test]
async fn it_follows_its_download_from_a_peer_whose_pointer_names_a_tree_no_replica_holds()
-> Result<()> {
    let seed = Seed::new(41);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    unreadable_peer_pointer(&seed, &operator, &profile).await
}

/// [`it_follows_its_download_from_a_peer_whose_pointer_names_a_tree_no_replica_holds`]
/// on the filesystem provider. Native only: in the browser the volatile
/// run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_its_download_from_a_peer_whose_pointer_names_a_tree_no_replica_holds_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(41);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
    unreadable_peer_pointer(&seed, &operator, &profile).await
}

/// Peer `b` commits more than `a` does, then points the layer at a tree
/// no replica holds; `a`, which holds a note of its own, pulls its
/// primary alone, so the primary holds both claims and `b`'s, written at
/// the greater edition, is the one `last` elects. The newest claim
/// stands, with no fallback to an older one: the layer stands at `b`'s
/// claim, which is reported; a read of the layer fails with
/// `UnreadLayer`, naming the layer, the tree and the block, rather than
/// answer `a`'s older claim, and a write into it is refused with
/// `LayerUnread`, writing nothing. Both claims stay in the primary.
///
/// Before the maintainer's ruling of 2026-12-16, `b`'s claim was passed
/// over for `a`'s: `a` read its note, and its write landed.
async fn garbage_elected_over_readable<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!("two replicas");
    };
    a.write(operator, "a1").await?;
    for id in ["b1", "b2", "b3", "b4"] {
        b.write(operator, id).await?;
    }
    arrive(b.stack.primary(), operator, pointer_at_nothing(&nowhere())).await?;
    b.stack.repoint(operator).await?;
    b.deliver(operator).await?;
    pull_primary(a, operator).await?;

    let head = a.stack.primary().revision().expect("a head");
    let claims = pointed(
        &a.stack.primary().archive(),
        &head.tree,
        &notes(),
        crate::erased(operator),
    )
    .await?;
    assert_eq!(claims.len(), 2, "{claims:?}");
    assert_eq!(
        elected(&claims).map(|claim| claim.tree.clone()),
        Some(nowhere()),
        "the claim no replica can read is the one `last` elects"
    );
    assert!(
        stands_unread(&reports(&a.stack), &nowhere()),
        "{:?}",
        reports(&a.stack)
    );
    let read = a.read(operator).await;
    assert!(unread_layer(&read, &nowhere()), "{read:?}");
    let written = a.attempt(operator, noted("a2", true)).await;
    assert!(unwritable_layer(&written, &nowhere()), "{written:?}");
    assert_eq!(a.stack.primary().revision(), Some(head), "nothing written");
    Ok(())
}

/// A claim no replica can read, elected over one this replica can,
/// stands: it is reported, and a read or a write of the layer fails
/// naming it, with no fallback to the readable one
/// ([`garbage_elected_over_readable`]).
#[dialog_common::test]
async fn it_stands_at_an_unreadable_claim_elected_over_a_readable_one() -> Result<()> {
    let seed = Seed::new(42);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    garbage_elected_over_readable(&seed, &operator, &profile).await
}

/// [`it_stands_at_an_unreadable_claim_elected_over_a_readable_one`] on
/// the filesystem provider. Native only, as above.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stands_at_an_unreadable_claim_elected_over_a_readable_one_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(42);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
    garbage_elected_over_readable(&seed, &operator, &profile).await
}

/// Every replica whose layer stands elsewhere than the first replica's:
/// once they quiesce, layers converge on one revision and one tree
/// (R26).
fn heads_differ(replicas: &[Replica]) -> Vec<String> {
    let head = |replica: &Replica| {
        replica
            .stack
            .pointed(&notes())
            .map(|revision| (revision.version(), revision.tree.clone()))
    };
    let first = head(&replicas[0]);
    replicas
        .iter()
        .skip(1)
        .filter(|replica| head(replica) != first)
        .map(|replica| {
            format!(
                "{} points the layer at {:?}, {} at {first:?}",
                replica.name,
                head(replica),
                replicas[0].name
            )
        })
        .collect()
}

/// The revisions the history of each replica's branch, and of its layer,
/// names and holds no record of (#1507).
async fn holes<S: PeerSpace>(
    replicas: &[Replica],
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let mut holes = Vec::new();
    for replica in replicas {
        let primary = replica.stack.primary();
        let heads = [
            ("branch", primary.revision()),
            ("layer", replica.stack.pointed(&notes())),
        ];
        for (line, head) in heads {
            let Some(head) = head else { continue };
            let history = TreeHistory::from_root(primary.subject(), head.tree.hash(), operator);
            let mut seen = BTreeSet::from([head.version()]);
            let mut next = vec![head.version()];
            while let Some(version) = next.pop() {
                match history.revision_record(&version).await? {
                    Some(record) => {
                        next.extend(record.parents.into_iter().filter(|at| seen.insert(*at)));
                    }
                    None => holes.push(format!(
                        "the history of {}'s {line} names {version:?}, and holds no record of it",
                        replica.name
                    )),
                }
            }
        }
    }
    Ok(holes)
}

/// A small generator of the choices a property run makes: splitmix64,
/// so a seed replays the same steps on every target.
pub(crate) struct Choices(pub(crate) u64);

impl Choices {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    pub(crate) fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

/// How many steps a property run takes before the replicas quiesce.
const STEPS: usize = 30;

/// One property run: four or five replicas, as `seed` chooses, take
/// [`STEPS`] random steps (write a new note, retract a note the replica
/// reads, deliver, sync), then sync in turn until they stop moving. Every
/// replica then reads the notes written and not retracted, and so does
/// each opened afresh. A sync that fails is a failure of the run.
async fn property<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<Vec<String>> {
    let mut choices = Choices(seed.value());
    let count = 4 + choices.below(2);
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, count).await?;
    let mut written = BTreeSet::new();
    let mut retracted = BTreeSet::new();
    let mut steps = Vec::new();
    for step in 0..STEPS {
        let at = choices.below(count);
        let replica = &replicas[at];
        // A write and a sync three times in ten each, a delivery three
        // times, a retraction once.
        let outcome = match choices.below(10) {
            0..=2 => {
                let id = format!("{}{step}", replica.name);
                steps.push(format!("{}: +{id}", replica.name));
                written.insert(id.clone());
                replica.write(operator, &id).await
            }
            3 => {
                let held = replica.read(operator).await?;
                if held.is_empty() {
                    continue;
                }
                let id = held[choices.below(held.len())].clone();
                steps.push(format!("{}: -{id}", replica.name));
                retracted.insert(id.clone());
                replica.retract(operator, &id).await
            }
            4..=6 => {
                steps.push(format!("{}: deliver", replica.name));
                replica.deliver(operator).await
            }
            _ => {
                steps.push(format!("{}: sync", replica.name));
                replica.sync(operator).await
            }
        };
        if let Err(error) = outcome {
            return Ok(vec![format!(
                "seed {} ({}): {error}",
                seed.value(),
                steps.join("; ")
            )]);
        }
    }
    if let Err(error) = quiesce(&replicas, operator).await {
        return Ok(vec![format!(
            "seed {} ({}): quiescing: {error}",
            seed.value(),
            steps.join("; ")
        )]);
    }
    let expected: Vec<String> = written.difference(&retracted).cloned().collect();
    let mut failures = misreads(&replicas, &repository, operator, &expected).await?;
    failures.extend(holes(&replicas, operator).await?);
    Ok(failures
        .into_iter()
        .map(|failure| {
            format!(
                "seed {} ({}): {failure}, written and not retracted {expected:?}",
                seed.value(),
                steps.join("; ")
            )
        })
        .collect())
}

/// `doc/title` of `doc:shared`, a single-valued cell, as `title <id>`,
/// in `memory:notes`.
pub(super) fn titled(id: &str) -> Changes {
    let statement = AttributeStatement {
        the: QueryRelation::from("doc/title".parse::<Relation>().unwrap()),
        of: "doc:shared".parse().unwrap(),
        is: Value::String(format!("title {id}")),
        cardinality: Some(Cardinality::One),
    }
    .at(notes());
    let mut changes = Changes::new();
    statement.assert(&mut changes);
    changes
}

/// The titles a read of `doc:shared`'s single-valued `doc/title` in
/// `memory:notes` through `stack` finds, sorted: one at most.
pub(super) async fn titles<S: PeerSpace>(
    stack: &Stack,
    operator: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(
            "doc/title".parse::<Relation>().unwrap(),
        )),
        Term::from("doc:shared".parse::<Entity>().unwrap()),
        Term::var("v"),
        Term::blank(),
        Some(Cardinality::One),
    )
    .with_layer(Term::Constant(Value::Entity(notes())));
    let claims: Vec<dialog_query::Claim> = stack
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    let mut titles: Vec<String> = claims
        .iter()
        .filter_map(|claim| match &claim.is {
            Value::String(text) => Some(text.clone()),
            _ => None,
        })
        .collect();
    titles.sort();
    Ok(titles)
}

/// What a wide property run may do besides what [`property`] does.
#[derive(Clone, Copy)]
struct Wide {
    /// How many steps the run takes before the replicas quiesce.
    steps: usize,
    /// Whether a step may pull a replica's primary alone, leaving its
    /// primary holding more than one claim of the layer until it syncs.
    pulls: bool,
}

/// One wide property run: three to six replicas, as `seed` chooses, take
/// `wide.steps` random steps: write a new note, retract a note the
/// replica reads, write again a note retracted before, set the
/// single-valued title, deliver, sync, and with `wide.pulls` pull the
/// primary alone. Once they quiesce, every replica reads what the first
/// does; the notes never written again after a retraction are read when
/// written and not retracted (a note written again by one replica and
/// retracted by another may stand either way, as long as every replica
/// agrees); the title is one value, the same everywhere; every replica
/// points the layer at one revision and one tree (R26); and each opened
/// afresh reads as it does.
async fn wide_property<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    wide: Wide,
) -> Result<Vec<String>> {
    let mut choices = Choices(seed.value() ^ 0x5eed);
    let count = 3 + choices.below(4);
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, count).await?;
    let mut written = BTreeSet::new();
    let mut retracted = BTreeSet::new();
    let mut again = BTreeSet::new();
    let mut steps = Vec::new();
    let kinds = if wide.pulls { 13 } else { 12 };
    for step in 0..wide.steps {
        let at = choices.below(count);
        let replica = &replicas[at];
        let outcome = match choices.below(kinds) {
            0..=2 => {
                let id = format!("{}{step}", replica.name);
                steps.push(format!("{}: +{id}", replica.name));
                written.insert(id.clone());
                replica.write(operator, &id).await
            }
            3 => {
                let held = replica.read(operator).await?;
                if held.is_empty() {
                    continue;
                }
                let id = held[choices.below(held.len())].clone();
                steps.push(format!("{}: -{id}", replica.name));
                retracted.insert(id.clone());
                replica.retract(operator, &id).await
            }
            4 => {
                let gone: Vec<String> = retracted.iter().cloned().collect();
                if gone.is_empty() {
                    continue;
                }
                let id = gone[choices.below(gone.len())].clone();
                steps.push(format!("{}: +{id} (again)", replica.name));
                again.insert(id.clone());
                replica.write(operator, &id).await
            }
            5 => {
                let id = format!("{}{step}", replica.name);
                steps.push(format!("{}: title={id}", replica.name));
                replica.commit(operator, titled(&id)).await
            }
            6..=8 => {
                steps.push(format!("{}: deliver", replica.name));
                replica.deliver(operator).await
            }
            12 => {
                steps.push(format!("{}: pull", replica.name));
                pull_primary(replica, operator).await
            }
            _ => {
                steps.push(format!("{}: sync", replica.name));
                replica.sync(operator).await
            }
        };
        if let Err(error) = outcome {
            return Ok(vec![format!(
                "seed {} ({}): {error}",
                seed.value(),
                steps.join("; ")
            )]);
        }
    }
    if let Err(error) = quiesce(&replicas, operator).await {
        return Ok(vec![format!(
            "seed {} ({}): quiescing: {error}",
            seed.value(),
            steps.join("; ")
        )]);
    }
    let mut failures = Vec::new();
    let first = replicas[0].read(operator).await?;
    let first_titles = titles(&replicas[0].stack, operator).await?;
    let expected: Vec<String> = written
        .difference(&retracted)
        .filter(|id| !again.contains(*id))
        .cloned()
        .collect();
    for replica in &replicas {
        let reads = replica.read(operator).await?;
        if reads != first {
            failures.push(format!(
                "{} reads {reads:?}, {} reads {first:?}",
                replica.name, replicas[0].name
            ));
        }
        let settled: Vec<String> = reads
            .iter()
            .filter(|id| !again.contains(*id))
            .cloned()
            .collect();
        if settled != expected {
            failures.push(format!(
                "{} reads {settled:?} of the notes never written again, expected {expected:?}",
                replica.name
            ));
        }
        let held = titles(&replica.stack, operator).await?;
        if held != first_titles {
            failures.push(format!(
                "{} reads the title {held:?}, {} {first_titles:?}",
                replica.name, replicas[0].name
            ));
        }
        if held.len() > 1 {
            failures.push(format!(
                "{} reads more than one title {held:?}",
                replica.name
            ));
        }
        let branch = repository
            .branch(replica.name.as_str())
            .open()
            .perform(operator)
            .await?;
        let cold = branch.stack().perform(operator).await?;
        let cold_reads = read(&cold, operator).await?;
        if cold_reads != reads {
            failures.push(format!(
                "{} opened afresh reads {cold_reads:?}",
                replica.name
            ));
        }
        let cold_titles = titles(&cold, operator).await?;
        if cold_titles != held {
            failures.push(format!(
                "{} opened afresh reads the title {cold_titles:?}",
                replica.name
            ));
        }
        // Once quiesced, one claim of the pointer stands and nothing is
        // reported of the layer, live or opened afresh.
        let claims = claims_of(replica, operator).await?;
        if claims.len() != 1 {
            failures.push(format!(
                "{} holds {} claims of the pointer",
                replica.name,
                claims.len()
            ));
        }
        for (stack, how) in [(&replica.stack, ""), (&cold, " opened afresh")] {
            if !stack.set_aside().is_empty() {
                failures.push(format!(
                    "{}{how} reports {:?}",
                    replica.name,
                    reports(stack)
                ));
            }
        }
    }
    failures.extend(heads_differ(&replicas));
    failures.extend(holes(&replicas, operator).await?);
    Ok(failures
        .into_iter()
        .map(|failure| format!("seed {} ({}): {failure}", seed.value(), steps.join("; ")))
        .collect())
}

/// The run a review found to drop `d65`, `d84` and `d101` on every
/// replica (four replicas, 120 steps). A merge whose sides were rival
/// merges picked one already among the claims, and the pointer change
/// retracted that claim and asserted it again in one commit: the claim
/// stood at its old key under a new version, the old entry below the
/// new one's buffered op in the primary's tree. A pull that merged that
/// primary by grafting read the slot with a scan of its edit blind to
/// buffered ops, met the old entry, and retired the live claim as one
/// the commit's own record covers (fixed in `TransientTree::stream_range`).
const REVIEW_SEED: u64 = 10627;

/// The seeds the wide property runs, at [`WIDE`]'s size.
const WIDE_SEEDS: Range<u64> = 2000..2040;

/// The size of a wide run in the suite.
const WIDE: Wide = Wide {
    steps: 60,
    pulls: true,
};

/// The runs the wide property makes: [`REVIEW_SEED`] at the review's
/// size and generator, then [`WIDE_SEEDS`] with plain pulls among the
/// steps.
fn wide_runs() -> impl Iterator<Item = (Seed, Wide)> {
    let review = Wide {
        steps: 120,
        pulls: false,
    };
    once((REVIEW_SEED, review))
        .chain(WIDE_SEEDS.map(|value| (value, WIDE)))
        .map(|(value, wide)| (Seed::new(value), wide))
}

/// Replicas writing, retracting, writing again, setting a single-valued
/// cell, pulling their primaries alone, delivering and syncing in any
/// order converge: one revision, one tree, the same reads, every write
/// not retracted kept ([`wide_property`]).
#[dialog_common::test]
async fn it_converges_on_every_surviving_write_in_a_wide_schedule() -> Result<()> {
    let mut failures = Vec::new();
    for (seed, wide) in wide_runs() {
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        failures.extend(wide_property(&seed, &operator, &profile, wide).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// [`it_converges_on_every_surviving_write_in_a_wide_schedule`] on the
/// filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run holds the same seeds.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_converges_on_every_surviving_write_in_a_wide_schedule_on_the_filesystem() -> Result<()>
{
    let mut failures = Vec::new();
    for (seed, wide) in wide_runs() {
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        failures.extend(wide_property(&seed, &operator, &profile, wide).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// The seeds [`it_keeps_every_surviving_write_in_any_schedule`] runs.
/// Before the merge built on the side holding the replica's own
/// revision, seeds 1115 and 1158 lost writes on every replica, on both
/// providers.
const PROPERTY_SEEDS: Range<u64> = 1000..1200;

/// Replicas writing, retracting, delivering and syncing a durable layer
/// in any order end, once they sync in turn, reading every write not
/// retracted: [`property`], over 200 fixed seeds.
#[dialog_common::test]
async fn it_keeps_every_surviving_write_in_any_schedule() -> Result<()> {
    let mut failures = Vec::new();
    for value in PROPERTY_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        failures.extend(property(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// [`it_keeps_every_surviving_write_in_any_schedule`] on the filesystem
/// provider. Native only: the filesystem provider is the native one; in
/// the browser the volatile run holds the same seeds.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_every_surviving_write_in_any_schedule_on_the_filesystem() -> Result<()> {
    let mut failures = Vec::new();
    for value in PROPERTY_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        failures.extend(property(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// The claims `replica`'s primary holds of the layer's pointer.
async fn claims_of<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
) -> Result<Vec<Pointed>> {
    let head = replica.stack.primary().revision().expect("a head");
    Ok(pointed(
        &replica.stack.primary().archive(),
        &head.tree,
        &notes(),
        crate::erased(operator),
    )
    .await?)
}

/// What `stack` reports of the layer.
fn reports(stack: &Stack) -> Vec<String> {
    stack
        .set_aside()
        .into_iter()
        .filter(|aside| aside.layer == notes())
        .map(|aside| aside.reason)
        .collect()
}

/// Whether `claims` hold the claim at the tree no replica holds.
fn holds_the_unreadable(claims: &[Pointed]) -> bool {
    claims.iter().any(|claim| claim.tree == nowhere())
}

/// `a`'s primary holding its own claim of the layer beside one of `b`'s
/// at a tree no replica holds, which `a` cannot read: `b`'s elected by
/// `last` when `peer_elected`, `a`'s own otherwise. Answers the replicas
/// and the notes `a` reads.
async fn beside_an_unreadable_claim<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    peer_elected: bool,
) -> Result<(
    Repository<dialog_credentials::SignerCredential>,
    Vec<Replica>,
    Vec<String>,
)> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    let own: &[&str] = if peer_elected {
        a.write(operator, "a1").await?;
        for id in ["b1", "b2", "b3", "b4"] {
            b.write(operator, id).await?;
        }
        &["a1"]
    } else {
        &["a1", "a2", "a3", "a4", "a5", "a6"]
    };
    if !peer_elected {
        for id in own {
            a.write(operator, id).await?;
        }
    }
    arrive(b.stack.primary(), operator, pointer_at_nothing(&nowhere())).await?;
    b.stack.repoint(operator).await?;
    b.deliver(operator).await?;
    pull_primary(a, operator).await?;
    let held = claims_of(a, operator).await?;
    assert_eq!(held.len(), 2, "a holds its claim and b's: {held:?}");
    assert_eq!(
        elected(&held).map(|claim| claim.tree == nowhere()),
        Some(peer_elected),
        "which claim `last` elects"
    );
    let own = own.iter().map(|id| id.to_string()).collect();
    Ok((repository, replicas, own))
}

/// Whether `reports`, what a stack reports of the layer, are the one
/// report of an older claim at `tree`, which the replica cannot read,
/// left as it is while the layer reads its newest claim.
fn left_unread(reports: &[String], tree: &TreeReference) -> bool {
    matches!(reports, [reason] if reason.contains("cannot read")
        && reason.contains("reads and takes writes at its newest claim")
        && reason.contains(&tree.to_string()))
}

/// A replica never retracts or supersedes a claim whose tree it has not
/// read.
///
/// When `a`'s own claim is the newest (`peer_elected` false), `a` writes
/// into the layer twice, its stack opened afresh between: each write
/// lands on `a`'s own claim, `b`'s claim is still in `a`'s primary and
/// still reported as left as it is, after each write and after the
/// reopen.
///
/// When `b`'s claim is the newest (`peer_elected`), the layer stands at
/// it, with no fallback to `a`'s: the claim is reported, a read of the
/// layer fails with `UnreadLayer` and a write into it is refused with
/// `LayerUnread`, writing nothing, live and after the reopen.
///
/// Either way, a sync that pulls nothing new leaves the claim, and a
/// peer that takes `a`'s primary by reference
/// ([`Download::MinimalRanges`]) still finds it, and reads the layer as
/// `a` does.
///
/// Before the maintainer's ruling of 2026-12-16, `b`'s claim was passed
/// over when it was the newest, and `a`'s writes landed beside it.
/// Before that, the pointer of `a`'s write was asserted under `last`,
/// which superseded `b`'s claim.
async fn unreadable_claim_kept<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    peer_elected: bool,
) -> Result<()> {
    let (repository, mut replicas, mut expected) =
        beside_an_unreadable_claim(seed, operator, profile, peer_elected).await?;
    let reported = |stack: &Stack| {
        let reports = reports(stack);
        if peer_elected {
            assert!(stands_unread(&reports, &nowhere()), "{reports:?}");
        } else {
            assert!(left_unread(&reports, &nowhere()), "{reports:?}");
        }
    };
    for turn in ["live", "opened afresh"] {
        reported(&replicas[0].stack);
        let read = replicas[0].read(operator).await;
        if peer_elected {
            assert!(unread_layer(&read, &nowhere()), "{turn}: {read:?}");
        } else {
            assert_eq!(read?, expected, "{turn}");
        }
        let id = if turn == "live" { "w1" } else { "w2" };
        let before = replicas[0].stack.primary().revision();
        let written = replicas[0].attempt(operator, noted(id, true)).await;
        let held = claims_of(&replicas[0], operator).await?;
        assert!(
            holds_the_unreadable(&held),
            "elected {peer_elected}, {turn}: a write retracted the claim it could not read: {held:?}"
        );
        assert_eq!(
            held.len(),
            2,
            "{turn}: a's earlier claim is retracted: {held:?}"
        );
        if peer_elected {
            assert!(
                unwritable_layer(&written, &nowhere()),
                "{turn}: {written:?}"
            );
            assert_eq!(
                replicas[0].stack.primary().revision(),
                before,
                "{turn}: nothing written"
            );
        } else {
            written.map_err(|error| anyhow!("{turn}: a writes: {error}"))?;
            expected.push(id.into());
            assert_eq!(replicas[0].read(operator).await?, expected, "{turn}");
        }
        reported(&replicas[0].stack);
        let branch = repository.branch("a").open().perform(operator).await?;
        replicas[0].stack = branch.stack().perform(operator).await?;
    }

    // A sync that pulls nothing new and can merge nothing leaves the
    // claim too.
    replicas[0].sync(operator).await?;
    assert!(holds_the_unreadable(
        &claims_of(&replicas[0], operator).await?
    ));
    reported(&replicas[0].stack);
    let read = replicas[0].read(operator).await;
    if peer_elected {
        assert!(unread_layer(&read, &nowhere()), "after the sync: {read:?}");
    } else {
        assert_eq!(read?, expected, "after the sync");
    }

    // The peer that takes `a`'s primary by reference still holds the
    // claim.
    replicas[0]
        .mail
        .pull(Download::MinimalRanges)
        .perform(operator)
        .await?;
    replicas[1]
        .synced(operator, Download::MinimalRanges)
        .await
        .map_err(|error| anyhow!("elected {peer_elected}: b syncs by reference: {error}"))?;
    assert!(holds_the_unreadable(
        &claims_of(&replicas[1], operator).await?
    ));
    // `b` stands where `a` does: at the claim it cannot read when that
    // is the newest, else at `a`'s, reading every note `a` wrote.
    let read = replicas[1].read(operator).await;
    if peer_elected {
        assert!(unread_layer(&read, &nowhere()), "b reads: {read:?}");
    } else {
        assert_eq!(read?, expected, "b reads");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_claim_it_cannot_read_through_its_own_writes() -> Result<()> {
    for (value, peer_elected) in [(42, true), (43, false)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        unreadable_claim_kept(&seed, &operator, &profile, peer_elected).await?;
    }
    Ok(())
}

/// [`it_keeps_a_claim_it_cannot_read_through_its_own_writes`] on the
/// filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_claim_it_cannot_read_through_its_own_writes_on_the_filesystem() -> Result<()> {
    for (value, peer_elected) in [(42, true), (43, false)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        unreadable_claim_kept(&seed, &operator, &profile, peer_elected).await?;
    }
    Ok(())
}

/// Make the remote `replica` would fetch a block it does not hold from
/// unreachable, as for a replica that is offline.
async fn lose_the_remote<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
) -> Result<()> {
    use crate::{Resolved, Route, Tracking};
    let tracking = replica.stack.primary().tracking();
    let mut lost: Tracking = tracking.content().unwrap_or_default();
    lost.resolved = Some(Resolved {
        at: None,
        pulls: vec![Route::Unreachable {
            target: Entity::new()?,
            reason: "offline".into(),
        }],
        pushes: vec![],
    });
    tracking.checkpoint().publish(lost, operator).await?;
    Ok(())
}

/// An offline replica holding a peer's claim at a tree it does not hold
/// opens its stack. The remote a missing block would be fetched from is
/// unreachable, so the read of the claim cannot be made; asked of the
/// local archive alone it answers that the tree is not held, so the
/// claim is reported for this resolve, and opening writes nothing.
///
/// When `a`'s own claim is the newest (`peer_elected` false), the claim
/// is left as it is, the layer reads `a`'s own notes, and a write lands
/// beside the claim. When the peer's claim is the newest, the layer
/// stands at it, with no fallback to `a`'s older claim: a read of the
/// layer fails with `UnreadLayer`, naming the layer, the tree and the
/// block, and a write into it is refused with `LayerUnread`, writing
/// nothing.
///
/// Before the maintainer's ruling of 2026-12-16, the peer's claim was
/// passed over when it was the newest: the layer read `a`'s own notes
/// and `a`'s write landed. Before that, the read that could not be made
/// failed the resolve, and the stack did not open.
async fn offline_open<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    peer_elected: bool,
) -> Result<()> {
    let (repository, replicas, mut expected) =
        beside_an_unreadable_claim(seed, operator, profile, peer_elected).await?;
    lose_the_remote(&replicas[0], operator).await?;
    let branch = repository.branch("a").open().perform(operator).await?;
    let head = branch.revision();
    let stack = branch
        .stack()
        .perform(operator)
        .await
        .map_err(|error| anyhow!("elected {peer_elected}: the stack opens offline: {error}"))?;
    let reported = reports(&stack);
    let fetched = reported
        .iter()
        .all(|reason| reason.contains("could not be fetched now"));
    if peer_elected {
        assert!(
            stands_unread(&reported, &nowhere()) && fetched,
            "{reported:?}"
        );
    } else {
        assert!(
            left_unread(&reported, &nowhere()) && fetched,
            "{reported:?}"
        );
    }
    assert_eq!(branch.revision(), head, "opening writes nothing");
    let before = read(&stack, operator).await;
    let written = stack
        .transaction()
        .assert(noted("offline", true))
        .commit()
        .publish()
        .perform(operator)
        .await
        .map(|_| ());
    if peer_elected {
        assert!(unread_layer(&before, &nowhere()), "{before:?}");
        assert!(unwritable_layer(&written, &nowhere()), "{written:?}");
        assert_eq!(stack.primary().revision(), head, "nothing written");
    } else {
        assert_eq!(before?, expected);
        written.map_err(|error| anyhow!("an offline write: {error}"))?;
        expected.push("offline".into());
        expected.sort();
        assert_eq!(read(&stack, operator).await?, expected);
    }
    let head = stack.primary().revision().expect("a head");
    let held = pointed(
        &stack.primary().archive(),
        &head.tree,
        &notes(),
        crate::erased(operator),
    )
    .await?;
    assert!(holds_the_unreadable(&held), "{held:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_opens_offline_with_a_claim_it_cannot_fetch() -> Result<()> {
    for (value, peer_elected) in [(45, true), (46, false)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        offline_open(&seed, &operator, &profile, peer_elected).await?;
    }
    Ok(())
}

/// [`it_opens_offline_with_a_claim_it_cannot_fetch`] on the
/// filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_opens_offline_with_a_claim_it_cannot_fetch_on_the_filesystem() -> Result<()> {
    for (value, peer_elected) in [(45, true), (46, false)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        offline_open(&seed, &operator, &profile, peer_elected).await?;
    }
    Ok(())
}

/// A failure of this replica's own storage is not a claim it cannot
/// read. The same replica, holding the same two claims, reads through a
/// store that fails to answer the read of the root the peer's claim
/// names, asked through the remote or of the local archive alone: the
/// stack does not open, with the storage's own error, nothing is set
/// aside in place of the failure, and nothing is written. The stack
/// `a` already holds refuses nothing it did before, and once the store
/// answers again the stack opens and reports the claim: the layer
/// stands at it when it is the newest, and a read of the layer fails
/// with `UnreadLayer`; otherwise the layer reads `a`'s own notes.
///
/// Before the maintainer's ruling of 2026-12-16, the healed stack passed
/// the claim over whichever was the newest, and read `a`'s own notes.
async fn local_failure_fails<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    peer_elected: bool,
) -> Result<()> {
    use crate::CommitError;
    use crate::helpers::Failing;
    use dialog_common::Blake3Hash;
    use dialog_corpus::DialogCorpusError;
    let (repository, _replicas, expected) =
        beside_an_unreadable_claim(seed, operator, profile, peer_elected).await?;
    let failing = Failing::new(operator.clone());
    failing.fail(Blake3Hash::from(*nowhere().hash()));
    let branch = repository.branch("a").open().perform(&failing).await?;
    let head = branch.revision();
    let opened = branch.stack().perform(&failing).await;
    assert!(
        matches!(
            &opened,
            Err(CommitError::Fact(DialogCorpusError::Storage(reason)))
                if reason.contains("the disk failed")
        ),
        "elected {peer_elected}: {:?}",
        opened
            .as_ref()
            .map(|_| "opened")
            .map_err(|error| format!("{error:?}"))
    );
    assert!(failing.failed() >= 2, "the read was asked again locally");
    assert_eq!(branch.revision(), head, "a failed open writes nothing");

    failing.heal();
    let stack = branch.stack().perform(&failing).await?;
    let reported = reports(&stack);
    if peer_elected {
        assert!(stands_unread(&reported, &nowhere()), "{reported:?}");
        let read = read(&stack, operator).await;
        assert!(unread_layer(&read, &nowhere()), "{read:?}");
    } else {
        assert!(left_unread(&reported, &nowhere()), "{reported:?}");
        assert_eq!(read(&stack, operator).await?, expected);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_fails_to_open_when_its_own_storage_fails_under_a_claim() -> Result<()> {
    for (value, peer_elected) in [(48, true), (49, false)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        local_failure_fails(&seed, &operator, &profile, peer_elected).await?;
    }
    Ok(())
}

/// [`it_fails_to_open_when_its_own_storage_fails_under_a_claim`] on the
/// filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fails_to_open_when_its_own_storage_fails_under_a_claim_on_the_filesystem() -> Result<()>
{
    for (value, peer_elected) in [(48, true), (49, false)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        local_failure_fails(&seed, &operator, &profile, peer_elected).await?;
    }
    Ok(())
}

/// A layer a plain pull left contested is reported, and merged by the
/// next sync whether or not that sync pulls anything. `a` and `b` each
/// write; `a` pulls its primary alone, which leaves two readable claims:
/// the layer answers from the elected one and the stack reports that the
/// other waits on a merge. `a` then syncs, with nothing new to pull: the
/// claims are merged, `a` reads every note, one claim stands and nothing
/// is reported.
///
/// Before, a sync merged only when its pull moved the primary, so the
/// two claims stood until some peer wrote again, `a` read one side
/// alone, and nothing said so.
async fn contested_layer_merged<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    a.write(operator, "a1").await?;
    for id in ["b1", "b2", "b3"] {
        b.write(operator, id).await?;
    }
    b.deliver(operator).await?;
    pull_primary(a, operator).await?;
    assert_eq!(claims_of(a, operator).await?.len(), 2);
    let reported = reports(&a.stack);
    assert!(
        matches!(&reported[..], [reason] if reason.contains("waiting on a merge")),
        "seed {}: {reported:?}",
        seed.value()
    );
    let branch = repository.branch("a").open().perform(operator).await?;
    let cold = branch.stack().perform(operator).await?;
    assert!(
        matches!(&reports(&cold)[..], [reason] if reason.contains("waiting on a merge")),
        "seed {}: opened afresh: {:?}",
        seed.value(),
        reports(&cold)
    );

    a.sync(operator).await?;
    assert_eq!(
        a.read(operator).await?,
        vec!["a1", "b1", "b2", "b3"],
        "seed {}",
        seed.value()
    );
    assert_eq!(claims_of(a, operator).await?.len(), 1);
    assert!(reports(&a.stack).is_empty(), "{:?}", reports(&a.stack));
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_contested_layer_in_a_sync_that_pulls_nothing() -> Result<()> {
    for value in 0..8 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        contested_layer_merged(&seed, &operator, &profile).await?;
    }
    Ok(())
}

/// [`it_merges_a_contested_layer_in_a_sync_that_pulls_nothing`] on the
/// filesystem provider. Native only: the filesystem provider is the
/// native one; in the browser the volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_a_contested_layer_in_a_sync_that_pulls_nothing_on_the_filesystem() -> Result<()>
{
    for value in 0..8 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        contested_layer_merged(&seed, &operator, &profile).await?;
    }
    Ok(())
}

/// Put an entry no head writes in the context `replica`'s layer keeps, and
/// point its primary there, as a peer can. With `hidden` the entry is that
/// writer's, and the records between the layer's revision and the writer's own
/// are gone, so nothing in the tree says that the layer has seen the writer.
async fn malform_layer<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
    hidden: Option<Origin>,
) -> Result<()> {
    let stood = replica.stack.pointed(&notes()).expect("the layer stands");
    let store = crate::erased(operator);
    let subject = replica.stack.primary().subject();
    let tree = Index::at(subject.clone(), NodeHash::from(*stood.tree.hash()));
    let watermark = Watermark {
        edition: Edition::new(3),
        count: 9,
    };
    let origin = hidden.unwrap_or(Origin::from([0xEE; 32]));
    let (key, entry) = context_entry(&origin, &watermark);
    let mut edited = tree.edit().insert(key, entry, &store).await?;
    if let Some(hidden) = hidden {
        let manifest = tree.format_manifest(&store, &ArchiveDelta::zero()).await?;
        let history = TreeHistory::new(tree.clone(), store);
        let own = history.revision_record(&stood.version()).await?;
        let mut next = own.expect("the revision has its record").parents;
        while let Some(version) = next.pop() {
            let record = match version.origin == hidden {
                true => None,
                false => history.revision_record(&version).await?,
            };
            let Some(record) = record else { continue };
            for (key, _) in record.entries(&manifest)?.entries {
                edited = edited.delete(&key, &store).await?;
            }
            next.extend(record.parents);
        }
    }
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    crate::persist(&subject, &mut delta, operator).await?;
    let mut malformed = stood.clone();
    malformed.tree = TreeReference::from(*edited.root().as_bytes());
    let mut changes = Changes::new();
    let layer = &notes();
    let [before, after] = [&stood, &malformed].map(|revision| Pointer { layer, revision });
    // The two name one revision, so what the second says of it stands.
    before.retract(&mut changes);
    after.assert(&mut changes);
    let head = replica.stack.primary().revision();
    let pointed = replica.stack.pointing(changes, head);
    pointed.perform(operator).await?;
    let stands = replica.stack.pointed(&notes()).expect("the layer stands");
    assert_eq!(
        stands.tree, malformed.tree,
        "it stands at the malformed tree"
    );
    Ok(())
}

/// A layer whose context no head writes is merged by what its records say,
/// whichever side holds it: no write is lost, what was retracted stays so,
/// and the context the merge leaves is sound (#1864).
async fn malformed_layer_merged<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    let case = format!("seed {}", seed.value());
    b.write(operator, "gone").await?;
    b.deliver(operator).await?;
    a.sync(operator).await?;
    a.retract(operator, "gone").await?;
    a.write(operator, "a1").await?;
    b.write(operator, "b1").await?;
    malform_layer(b, operator, None).await?;
    a.deliver(operator).await?;
    b.deliver(operator).await?;
    for replica in [a, b, a] {
        replica.sync(operator).await?;
        replica.deliver(operator).await?;
    }
    for replica in [a, b] {
        assert_eq!(replica.read(operator).await?, vec!["a1", "b1"], "{case}");
        assert!(reports(&replica.stack).is_empty(), "{case}");
        let stands = replica.stack.pointed(&notes()).expect("the layer stands");
        let subject = replica.stack.primary().subject();
        let tree = Index::at(subject, NodeHash::from(*stands.tree.hash()));
        let region = region_in(&tree, &crate::erased(operator)).await?;
        assert!(
            region.malformed.is_empty(),
            "{case}: {:?}",
            region.malformed
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_layer_whose_context_no_head_writes() -> Result<()> {
    for value in 0..8 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        malformed_layer_merged(&seed, &operator, &profile).await?;
    }
    Ok(())
}

/// [`it_merges_a_layer_whose_context_no_head_writes`] on the filesystem
/// provider. Native only: the filesystem provider is the native one; in the
/// browser the volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_a_layer_whose_context_no_head_writes_on_the_filesystem() -> Result<()> {
    for value in 0..8 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        malformed_layer_merged(&seed, &operator, &profile).await?;
    }
    Ok(())
}

/// Both sides of a merge may hold what a writer wrote, with neither context
/// nor records that say so. Comparing the two trees finds nothing of that
/// writer. Read whole, the records of the other side do: the merge has seen
/// the writer, and what was retracted of it stays so when the writer goes on
/// (#1864).
async fn hidden_writer_merged<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let repository = repository(seed, operator, profile).await?;
    let mut replicas = replicas(operator, &repository, 3).await?;
    let c = &replicas[2];
    let case = format!("seed {}", seed.value());
    c.write(operator, "gone").await?;
    let writer = c.stack.pointed(&notes()).expect("the layer stands");
    // Seen by both, so that the two are no strangers to one another.
    replicas[0].write(operator, "a0").await?;
    quiesce(&replicas, operator).await?;
    for replica in &replicas[..2] {
        replica.retract(operator, "gone").await?;
        replica
            .write(operator, &format!("{}1", replica.name))
            .await?;
        malform_layer(replica, operator, Some(writer.origin())).await?;
    }
    c.write(operator, "c1").await?;
    // Opened again, neither remembers what its layer has seen.
    for replica in &mut replicas[..2] {
        let branch = repository.branch(replica.name.as_str()).open();
        let branch = branch.perform(operator).await?;
        replica.stack = branch.stack().perform(operator).await?;
        replica.deliver(operator).await?;
    }
    let [a, b, c] = &replicas[..] else {
        unreachable!()
    };
    for replica in [a, b, a] {
        replica.sync(operator).await?;
        replica.deliver(operator).await?;
    }
    c.deliver(operator).await?;
    a.stack
        .primary()
        .pull_from(&c.mail)
        .perform(operator)
        .await?;
    a.sync(operator).await?;
    let held = a.read(operator).await?;
    assert_eq!(
        held,
        vec!["a0", "a1", "b1", "c1"],
        "{case}, after the writer"
    );
    quiesce(&replicas, operator).await?;
    for replica in &replicas {
        let held = replica.read(operator).await?;
        assert_eq!(
            held,
            vec!["a0", "a1", "b1", "c1"],
            "{case}, {}",
            replica.name
        );
        assert!(reports(&replica.stack).is_empty(), "{case}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_merges_layers_that_both_hide_a_writer() -> Result<()> {
    for value in 0..8 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        hidden_writer_merged(&seed, &operator, &profile).await?;
    }
    Ok(())
}

/// [`it_merges_layers_that_both_hide_a_writer`] on the filesystem provider.
/// Native only: the filesystem provider is the native one; in the browser the
/// volatile run pins the same schedule.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_layers_that_both_hide_a_writer_on_the_filesystem() -> Result<()> {
    for value in 0..8 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        hidden_writer_merged(&seed, &operator, &profile).await?;
    }
    Ok(())
}

/// Two replicas merge each other's layer at the same moment, a third takes
/// the lesser merge before its writer settles on the greater, and both
/// write on what they hold. Every history that comes of it holds the
/// record of the lesser merge, which the third replica's names (#1507).
async fn dropped_merge<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<Vec<String>> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 3).await?;
    let [a, b, third] = &replicas[..] else {
        unreachable!("three replicas");
    };
    for replica in [a, b] {
        replica
            .write(operator, &format!("{}1", replica.name))
            .await?;
    }
    for replica in [a, b] {
        replica.deliver(operator).await?;
    }
    for replica in [a, b] {
        replica.sync(operator).await?;
    }
    let merge = |replica: &Replica| replica.stack.pointed(&notes()).map(|at| at.version());
    let (lesser, greater) = match merge(a) < merge(b) {
        true => (a, b),
        false => (b, a),
    };
    let dropped = merge(lesser);
    lesser.deliver(operator).await?;
    third.sync(operator).await?;
    let mut failures = Vec::new();
    if merge(third) != dropped {
        failures.push("the third replica did not take the lesser merge".to_string());
    }
    greater.deliver(operator).await?;
    lesser.sync(operator).await?;
    if merge(lesser) != merge(greater) {
        failures.push("the lesser did not settle on the greater".to_string());
    }
    third.write(operator, "third").await?;
    lesser.write(operator, "lesser").await?;
    quiesce(&replicas, operator).await?;
    failures.extend(holes(&replicas, operator).await?);
    let mut expected = vec!["a1", "b1", "lesser", "third"];
    expected.sort();
    let expected: Vec<String> = expected.into_iter().map(str::to_string).collect();
    failures.extend(misreads(&replicas, &repository, operator, &expected).await?);
    Ok(failures
        .into_iter()
        .map(|failure| format!("seed {}: {failure}", seed.value()))
        .collect())
}

#[dialog_common::test]
async fn it_keeps_the_record_of_a_merge_its_writer_dropped() -> Result<()> {
    let mut failures = Vec::new();
    for value in SCHEDULE_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        failures.extend(dropped_merge(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// [`it_keeps_the_record_of_a_merge_its_writer_dropped`] on the filesystem
/// provider. Native only: the filesystem provider is the native one; the
/// browser runs the other.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_record_of_a_merge_its_writer_dropped_on_the_filesystem() -> Result<()> {
    let mut failures = Vec::new();
    for value in SCHEDULE_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        failures.extend(dropped_merge(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// `a` pulls its primary alone, which puts `b`'s claim of the layer beside
/// its own, and writes the layer through a stack that has seen neither the
/// pull nor the claim. The layer stands at `a`'s own claim, so the write lands
/// at once. It takes the place of that claim and not of `b`'s, and a sync
/// merges the two.
async fn written_beside_an_unseen_claim<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<Vec<String>> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        return Err(anyhow!("two replicas"));
    };
    b.write(operator, "b0").await?;
    b.deliver(operator).await?;
    // The longer line stays the elected one.
    for id in ["a0", "a1", "a2"] {
        a.write(operator, id).await?;
    }
    let own = claims_of(a, operator).await?;
    // Not `pull_primary`, which shows the stack what it pulled.
    a.stack
        .primary()
        .pull(Download::QueriedRanges)
        .perform(operator)
        .await?;
    let mut failures = Vec::new();
    let beside = |claim: &Pointed| own.iter().all(|own| own.revision != claim.revision);
    let theirs: Vec<Entity> = claims_of(a, operator)
        .await?
        .into_iter()
        .filter(beside)
        .map(|claim| claim.revision)
        .collect();
    if own.len() != 1 || theirs.len() != 1 {
        failures.push(format!("{} claims beside its own", theirs.len()));
    }
    if let Err(error) = a.attempt(operator, noted("new", true)).await {
        failures.push(format!("the write was refused: {error}"));
    }
    let claims = claims_of(a, operator).await?;
    if claims.len() != 2 || !claims.iter().any(|claim| theirs.contains(&claim.revision)) {
        failures.push("the write took the place of the peer's claim".to_string());
    }
    quiesce(&replicas, operator).await?;
    let expected = ["a0", "a1", "a2", "b0", "new"].map(str::to_string);
    failures.extend(misreads(&replicas, &repository, operator, &expected).await?);
    Ok(failures
        .into_iter()
        .map(|failure| format!("seed {}: {failure}", seed.value()))
        .collect())
}

#[dialog_common::test]
async fn it_writes_a_layer_beside_a_claim_its_stack_did_not_see() -> Result<()> {
    let mut failures = Vec::new();
    for value in SCHEDULE_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        failures.extend(written_beside_an_unseen_claim(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// [`it_writes_a_layer_beside_a_claim_its_stack_did_not_see`] on the
/// filesystem provider. Native only: the filesystem provider is the native
/// one; the browser runs the other.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_a_layer_beside_a_claim_its_stack_did_not_see_on_the_filesystem() -> Result<()> {
    let mut failures = Vec::new();
    for value in SCHEDULE_SEEDS {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        failures.extend(written_beside_an_unseen_claim(&seed, &operator, &profile).await?);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Claims of `replica`'s layer that its context has not seen, and whether
/// the context is one the head publishes.
async fn zz_unseen<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
) -> Result<(usize, bool)> {
    use dialog_corpus::State;
    use dialog_corpus::merge;
    use dialog_search_tree::{Change, Prefetch, Wanted};
    use futures_util::TryStreamExt as _;
    let Some(stands) = replica.stack.pointed(&notes()) else {
        return Ok((0, true));
    };
    let subject = replica.stack.primary().subject();
    let store = crate::erased(operator);
    let known = crate::stack::durable::context_of(
        &stands,
        &dialog_corpus::history::ContextCache::default(),
        &subject,
        store,
    )
    .await?;
    let tree = Index::at(subject.clone(), NodeHash::from(*stands.tree.hash()));
    let empty = Index::empty_in(subject);
    let scope = merge::data_scope();
    let changes = empty.compare_within(
        &tree,
        &scope,
        &store,
        &store,
        Prefetch::Eager,
        Wanted::Difference,
    );
    futures_util::pin_mut!(changes);
    let mut unseen = BTreeSet::new();
    while let Some(change) = changes.try_next().await? {
        if let Change::Add(entry) = change
            && let State::Added(datum) = &entry.value
        {
            unseen.extend(
                datum
                    .versions()
                    .filter(|version| !known.context.observes(version))
                    .copied(),
            );
        }
    }
    Ok((unseen.len(), known.sound))
}

/// One random schedule; `kind` 0 damages nothing, 1 puts an entry no head
/// writes in a layer's context, 2 also hides a writer there.
async fn zz_schedule<S: PeerSpace>(
    seed: &Seed,
    kind: usize,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<(Vec<String>, usize, bool)> {
    let mut choices = Choices(seed.value());
    let repository = repository(seed, operator, profile).await?;
    let mut replicas = replicas(operator, &repository, 3).await?;
    let (mut written, mut retracted) = (BTreeSet::new(), BTreeSet::new());
    let mut steps: Vec<String> = Vec::new();
    let mut damages = 0;
    for step in 0..30 {
        let at = choices.below(3);
        let name = replicas[at].name.clone();
        let roll = choices.below(14);
        let other = (at + 1 + choices.below(2)) % 3;
        let outcome = match roll {
            0..=2 => {
                let id = format!("{name}{step}");
                steps.push(format!("+{id}"));
                written.insert(id.clone());
                replicas[at].write(operator, &id).await
            }
            3 | 4 => {
                let held = replicas[at].read(operator).await?;
                if held.is_empty() {
                    continue;
                }
                let id = held[choices.below(held.len())].clone();
                steps.push(format!("{name}-{id}"));
                retracted.insert(id.clone());
                replicas[at].retract(operator, &id).await
            }
            5..=7 => {
                steps.push(format!("{name} deliver"));
                replicas[at].deliver(operator).await
            }
            8..=10 => {
                steps.push(format!("{name} sync"));
                replicas[at].sync(operator).await
            }
            11 | 12 if kind > 0 && damages < 3 => {
                let Some(_) = replicas[at].stack.pointed(&notes()) else {
                    continue;
                };
                let hidden = match (kind, replicas[other].stack.pointed(&notes())) {
                    (2, Some(stands)) => Some(stands.origin()),
                    (2, None) => continue,
                    _ => None,
                };
                damages += 1;
                steps.push(format!(
                    "{name} DAMAGED {}",
                    if hidden.is_some() {
                        replicas[other].name.as_str()
                    } else {
                        ""
                    }
                ));
                malform_layer(&replicas[at], operator, hidden).await
            }
            11..=13 => {
                steps.push(format!("{name} reopen"));
                let branch = repository
                    .branch(name.as_str())
                    .open()
                    .perform(operator)
                    .await?;
                replicas[at].stack = branch.stack().perform(operator).await?;
                Ok(())
            }
            _ => Ok(()),
        };
        if let Err(error) = outcome {
            return Ok((
                vec![format!("{}: FAILS {error:#}", steps.join("; "))],
                damages,
                false,
            ));
        }
        if std::env::var("ZTRACE").is_ok() {
            if let Some(stands) = replicas[at].stack.pointed(&notes()) {
                let store = crate::erased(operator);
                let subject = replicas[at].stack.primary().subject();
                let known = crate::stack::durable::context_of(
                    &stands,
                    &dialog_corpus::history::ContextCache::default(),
                    &subject,
                    store,
                )
                .await?;
                let short = |origin: &Origin| {
                    format!("{origin:?}")
                        .chars()
                        .filter(|c| c.is_ascii_alphanumeric())
                        .skip(6)
                        .take(4)
                        .collect::<String>()
                };
                let mut all: Vec<String> = known
                    .context
                    .iter()
                    .map(|(o, w)| format!("{}@{:?}", short(o), w.edition))
                    .collect();
                all.sort();
                println!(
                    "ZS {} | {}{:?} sound {} {{{}}} reads {:?}",
                    steps.last().unwrap(),
                    short(&stands.origin()),
                    stands.version().edition,
                    known.sound,
                    all.join(" "),
                    replicas[at].read(operator).await?
                );
            }
        }
    }
    for replica in &mut replicas {
        let branch = repository
            .branch(replica.name.as_str())
            .open()
            .perform(operator)
            .await?;
        replica.stack = branch.stack().perform(operator).await?;
    }
    if let Err(error) = quiesce(&replicas, operator).await {
        return Ok((
            vec![format!("{}: QUIESCE {error:#}", steps.join("; "))],
            damages,
            false,
        ));
    }
    let expected: Vec<String> = written.difference(&retracted).cloned().collect();
    let mut wrong = misreads(&replicas, &repository, operator, &expected).await?;
    let mut hides = false;
    for replica in &replicas {
        let (unseen, sound) = zz_unseen(replica, operator).await?;
        if unseen > 0 && sound {
            hides = true;
        }
    }
    wrong.truncate(2);
    Ok((
        wrong
            .into_iter()
            .map(|w| format!("{w} expected {expected:?} ({})", steps.join("; ")))
            .collect(),
        damages,
        hides,
    ))
}

/// A writer's notes, seen by all; each of the others then retracts some of
/// them, writes, and may hide the writer; then random steps of them alone,
/// the writer's own, and random steps of all.
async fn zz_hidden<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<(Vec<String>, usize, bool)> {
    let mut choices = Choices(seed.value());
    let repository = repository(seed, operator, profile).await?;
    let mut replicas = replicas(operator, &repository, 3).await?;
    let (mut written, mut retracted) = (BTreeSet::new(), BTreeSet::new());
    let mut steps: Vec<String> = Vec::new();
    for at in 0..2 + choices.below(2) {
        let id = format!("c-{at}");
        written.insert(id.clone());
        replicas[2].write(operator, &id).await?;
    }
    let writer = replicas[2]
        .stack
        .pointed(&notes())
        .expect("the layer stands")
        .origin();
    for at in 0..2 {
        if choices.below(3) > 0 {
            let id = format!("{}0", replicas[at].name);
            steps.push(format!("+{id}"));
            written.insert(id.clone());
            replicas[at].write(operator, &id).await?;
        }
    }
    quiesce(&replicas, operator).await?;
    let mut damages = 0;
    let common: Vec<String> = replicas[0]
        .read(operator)
        .await?
        .into_iter()
        .filter(|id| id.starts_with("c-"))
        .collect();
    for at in 0..2 {
        for id in &common {
            if choices.below(2) == 0 {
                steps.push(format!("{}-{id}", replicas[at].name));
                retracted.insert(id.clone());
                replicas[at].retract(operator, id).await?;
            }
        }
        let id = format!("{}1", replicas[at].name);
        steps.push(format!("+{id}"));
        written.insert(id.clone());
        replicas[at].write(operator, &id).await?;
        if choices.below(5) > 0 {
            steps.push(format!("{} HIDES c", replicas[at].name));
            damages += 1;
            malform_layer(&replicas[at], operator, Some(writer)).await?;
        }
        let branch = repository
            .branch(replicas[at].name.as_str())
            .open()
            .perform(operator)
            .await?;
        replicas[at].stack = branch.stack().perform(operator).await?;
    }
    if std::env::var("ZTRACE").is_ok() {
        println!("ZR start {}", steps.join("; "));
    }
    let mut hides = false;
    for (phase, count, moves) in [(0, 2, 8), (1, 3, 14)] {
        if phase == 1 {
            steps.push("+c1".into());
            written.insert("c1".into());
            replicas[2].write(operator, "c1").await?;
        }
        for step in 0..moves {
            let at = choices.below(count);
            let name = replicas[at].name.clone();
            match choices.below(8) {
                0 => {
                    let id = format!("{name}{phase}x{step}");
                    steps.push(format!("+{id}"));
                    written.insert(id.clone());
                    replicas[at].write(operator, &id).await?;
                }
                1..=3 => {
                    steps.push(format!("{name} deliver"));
                    replicas[at].deliver(operator).await?;
                }
                4..=6 => {
                    steps.push(format!("{name} sync"));
                    if let Err(error) = replicas[at].sync(operator).await {
                        return Ok((
                            vec![format!("{}: FAILS {error:#}", steps.join("; "))],
                            damages,
                            hides,
                        ));
                    }
                    if std::env::var("ZTRACE").is_ok() {
                        println!("ZR {name} synced: {:?}", replicas[at].read(operator).await?);
                    }
                    let (unseen, sound) = zz_unseen(&replicas[at], operator).await?;
                    if unseen > 0 && sound && !hides {
                        hides = true;
                        steps.push(format!("({name} SOUND, {unseen} UNSEEN)"));
                    }
                }
                _ => {
                    let branch = repository
                        .branch(name.as_str())
                        .open()
                        .perform(operator)
                        .await?;
                    replicas[at].stack = branch.stack().perform(operator).await?;
                }
            }
        }
    }
    quiesce(&replicas, operator).await?;
    let expected: Vec<String> = written.difference(&retracted).cloned().collect();
    let mut wrong = misreads(&replicas, &repository, operator, &expected).await?;
    wrong.truncate(1);
    Ok((
        wrong
            .into_iter()
            .map(|w| format!("{w} expected {expected:?} ({})", steps.join("; ")))
            .collect(),
        damages,
        hides,
    ))
}

#[tokio::test]
async fn zz_damaged_schedules() -> Result<()> {
    let turns: u64 = std::env::var("ZTURNS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(150);
    let from: u64 = std::env::var("ZSEED")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(70_000);
    let way = std::env::var("ZWAY").unwrap_or_default();
    for kind in std::env::var("ZKIND")
        .ok()
        .and_then(|k| k.parse().ok())
        .map_or(0..4, |k: usize| k..k + 1)
    {
        let (mut bad, mut damaged, mut hiding) = (Vec::new(), 0, 0);
        for value in from..from + turns {
            let seed = Seed::new(value);
            let _entropy = seed.entropy();
            let (operator, profile) = seed.session_with_peer().await;
            let (wrong, damages, hides) = match kind {
                3 => zz_hidden(&seed, &operator, &profile).await?,
                _ => zz_schedule(&seed, kind, &operator, &profile).await?,
            };
            damaged += usize::from(damages > 0);
            hiding += usize::from(hides);
            if !wrong.is_empty() {
                bad.push(value);
                if bad.len() <= 3 {
                    println!("ZM {way} kind {kind} seed {value}: {}", wrong[0]);
                }
            }
        }
        println!(
            "ZT way {way:?} kind {kind}: {turns} schedules, {damaged} damaged, {} wrong {bad:?}, {hiding} sound with a claim unseen",
            bad.len()
        );
    }
    Ok(())
}
