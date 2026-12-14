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
use std::ops::Range;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;

use anyhow::{Result, anyhow};
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Term};
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace;

use crate::{Branch, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, Stack};

fn notes() -> Entity {
    "memory:notes".parse().unwrap()
}

/// `doc/note` of `doc:<id>` as `from <id>`, in `memory:notes`, asserted
/// or retracted.
fn noted(id: &str, asserted: bool) -> Changes {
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
async fn read<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<Vec<String>> {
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
async fn seeded_on_the_filesystem(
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

/// A small generator of the choices a property run makes: splitmix64,
/// so a seed replays the same steps on every target.
struct Choices(u64);

impl Choices {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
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
    Ok(misreads(&replicas, &repository, operator, &expected)
        .await?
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
