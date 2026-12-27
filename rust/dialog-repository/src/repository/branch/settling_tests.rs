//! Programs for two faults met while #1989 was reviewed: replicas whose heads
//! never settle, and a head whose revision record is a spilled value nobody
//! holds. They print what they find and assert nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::fs;
use std::path::Path;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{History as _, Origin, TreeHistory, Version};
use dialog_corpus::{ArchiveDelta, Cardinality, Fact, Instruction, Key, Selector, Value};
use dialog_effects::authority::Attest;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, onboard, test_grant, test_state, test_storage, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::{FileSystem, Storage, storage::VolatileSpace};
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use futures_util::{TryStreamExt as _, stream};

use crate::helpers::{Counting, connect};
use crate::repository::archive::{erased, persist};
use crate::{
    Branch, ConnectedBranch, Download, Index, PullError, PushError, RepositoryExt as _, Revision,
    SiteAddress, TreeReference,
};

/// A replica of one repository, on storage of its own.
pub(super) struct Replica<S: PeerSpace> {
    pub(super) session: Peer<S, Session>,
    pub(super) branch: Branch,
    /// The branch at each remote, in the order of [`World::remotes`].
    pub(super) remotes: Vec<ConnectedBranch>,
}

/// One repository, the remotes it is synced through, and the keys its
/// replicas write under.
pub(super) struct World {
    seed: Seed,
    remotes: Vec<SiteAddress>,
}

impl World {
    pub(super) async fn new(remotes: usize) -> Result<Self> {
        let seed = Seed::new(1832);
        let space = seed.credential("space").await?;
        let mut addresses = Vec::new();
        for _ in 0..remotes {
            let location = Location::new(Directory::Temp, unique_name("twin"));
            let site = FileSystem::open(&location).await?;
            let credential = dialog_credentials::Credential::Signer(space.clone());
            space
                .did()
                .credential()
                .key("self")
                .save(credential)
                .perform(&site)
                .await?;
            addresses.push(SiteAddress::Fs(FsAddress::new(location)));
        }
        Ok(Self {
            seed,
            remotes: addresses,
        })
    }

    /// A replica with nothing local, that writes as `writer`: two of one
    /// writer mint under one origin, as a backup and its original do.
    pub(super) async fn replica<S: PeerSpace>(
        &self,
        writer: &str,
        disk: Disk<S>,
    ) -> Result<Replica<S>> {
        let credential = self.seed.credential(writer).await?;
        let peer = Peer::new(credential.clone())
            .at(Location::new(disk.base.clone(), "home"))
            .space(test_state(&credential.did()))
            .with(disk.storage)
            .grant(test_grant().await)
            .base(disk.base)
            .await?;
        onboard(&peer).await?;
        let session = peer
            .session(b"worker")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        let repository = peer
            .space("notes".to_string())
            .create()
            .with_credential(self.seed.signer("space").await?)
            .perform(&session)
            .await?;
        let branch = repository.branch("main").open().perform(&session).await?;
        let mut remotes = Vec::new();
        for (at, address) in self.remotes.iter().enumerate() {
            let name = format!("origin{at}");
            let remote = connect(&name, address.clone(), repository.did(), &session).await?;
            remotes.push(remote.branch("main").open().perform(&session).await?);
        }
        Ok(Replica {
            session,
            branch,
            remotes,
        })
    }
}

fn note(of: &str) -> Result<Instruction> {
    let fact = Fact {
        the: "note/body".parse()?,
        of: format!("note:{of}").parse()?,
        is: Value::String(of.into()),
    };
    Ok(Instruction::Assert(fact, Cardinality::Many))
}

/// Where a replica keeps what it holds.
pub(super) struct Disk<S: Clone> {
    storage: Storage<S>,
    base: Directory,
}

pub(super) async fn volatile() -> Result<Disk<VolatileSpace>> {
    Ok(Disk {
        storage: test_storage().await,
        base: Directory::Temp,
    })
}

impl<S: PeerSpace> Replica<S> {
    pub(super) async fn write(&self, of: &str) -> Result<()> {
        self.branch
            .commit(stream::iter(vec![note(of)?]))
            .perform(&self.session)
            .await?;
        Ok(())
    }

    #[allow(dead_code)]
    pub(super) async fn write_all(&self, who: &str, many: usize) -> Result<Vec<String>> {
        let mut written = Vec::new();
        for at in 0..many {
            let of = format!("{who}{at}");
            self.write(&of).await?;
            written.push(of);
        }
        Ok(written)
    }

    pub(super) async fn pull(&self, remote: usize) -> Result<Option<Revision>, PullError> {
        self.branch
            .pull(Download::MinimalRanges)
            .from(&self.remotes[remote])
            .perform(&self.session)
            .await
    }

    pub(super) async fn push(&self, remote: usize) -> Result<Option<Revision>, PushError> {
        self.branch
            .push()
            .to(&self.remotes[remote])
            .perform(&self.session)
            .await
    }

    /// What this replica reads.
    pub(super) async fn notes(&self) -> Result<Vec<String>> {
        let mut notes: Vec<String> = self
            .branch
            .claims()
            .select(Selector::new().the("note/body".parse()?))
            .to_owned()
            .perform(&self.session)
            .await?
            .map_ok(|fact| fact.of.to_string().replace("note:", ""))
            .try_collect()
            .await?;
        notes.sort();
        Ok(notes)
    }
}

type R = Replica<VolatileSpace>;

fn short<T, E: Display>(r: &std::result::Result<T, E>) -> String {
    match r {
        Ok(_) => "ok".into(),
        Err(e) => e.to_string().chars().take(230).collect(),
    }
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Write(usize),
    Pull(usize, usize),
    Push(usize, usize),
}

/// How the replicas sync once nothing is written any more.
#[derive(Clone, Copy, Debug)]
enum Syncs {
    /// Each replica pulls and pushes one remote after the other.
    ByRemote,
    /// Each replica pulls every remote, then pushes every one.
    PullsFirst,
}

struct End {
    /// Whether every replica stands at one tree.
    one: bool,
    /// The editions of the heads after each round.
    editions: Vec<Vec<String>>,
    /// The effects that cross to a remote, and heads that moved, in each round.
    crossed: Vec<String>,
    /// Whether all read the same notes.
    reads_same: bool,
}

async fn run(
    program: &[Op],
    writers: usize,
    remotes: usize,
    syncs: Syncs,
    rounds: usize,
) -> Result<End> {
    let world = World::new(remotes).await?;
    let mut rs: Vec<R> = vec![];
    for at in 0..writers {
        rs.push(world.replica(&format!("w{at}"), volatile().await?).await?);
    }
    rs[0].write("base").await?;
    for at in 0..remotes {
        rs[0].push(at).await?;
    }
    for r in &rs[1..] {
        r.pull(0).await?;
    }
    for (step, op) in program.iter().enumerate() {
        match *op {
            Op::Write(who) => rs[who].write(&format!("n{who}.{step}")).await?,
            Op::Pull(who, at) => drop(rs[who].pull(at).await?),
            Op::Push(who, at) => drop(rs[who].push(at).await),
        }
    }
    let (mut editions, mut crossed) = (vec![], vec![]);
    let mut one = false;
    for _ in 0..rounds {
        let mut tally: BTreeMap<String, u64> = BTreeMap::new();
        let mut moved = 0;
        for r in &rs {
            let env = Counting::new(r.session.clone());
            let before = r.branch.revision();
            let pull = async |at: usize| {
                let pull = r.branch.pull(Download::MinimalRanges).from(&r.remotes[at]);
                pull.perform(&env).await
            };
            let push = async |at: usize| {
                let push = r.branch.push().to(&r.remotes[at]);
                push.perform(&env).await
            };
            match syncs {
                Syncs::ByRemote => {
                    for at in 0..remotes {
                        pull(at).await?;
                        push(at).await?;
                    }
                }
                Syncs::PullsFirst => {
                    for at in 0..remotes {
                        pull(at).await?;
                    }
                    for at in 0..remotes {
                        push(at).await?;
                    }
                }
            }
            moved += usize::from(before != r.branch.revision());
            for (name, count) in env.snapshot() {
                if name.contains("fork::Fork") {
                    let name = name
                        .trim_end_matches('>')
                        .rsplit("::")
                        .next()
                        .unwrap_or(name);
                    *tally.entry(name.to_string()).or_default() += count;
                }
            }
        }
        crossed.push(format!("{moved} moved {tally:?}"));
        let heads: Vec<Revision> = rs.iter().filter_map(|r| r.branch.revision()).collect();
        editions.push(heads.iter().map(|head| head.edition.to_string()).collect());
        let trees: BTreeSet<String> = heads.iter().map(|h| format!("{:?}", h.tree)).collect();
        one = trees.len() == 1;
        if one {
            break;
        }
    }
    let mut reads = BTreeSet::new();
    for r in &rs {
        reads.insert(r.notes().await?);
    }
    Ok(End {
        one,
        editions,
        crossed,
        reads_same: reads.len() == 1,
    })
}

/// How many random programs never settle, and the shortest one each shape of
/// world has.
#[tokio::test]
async fn zz_settle() -> Result<()> {
    let many: u64 = std::env::var("MANY")
        .ok()
        .map_or(200, |v| v.parse().unwrap());
    let long: usize = std::env::var("ROUNDS")
        .ok()
        .map_or(40, |v| v.parse().unwrap());
    for syncs in [Syncs::ByRemote, Syncs::PullsFirst] {
        for (writers, remotes) in [(2, 1), (3, 1), (4, 1), (2, 2), (3, 2), (2, 3), (3, 3)] {
            let mut shortest: Option<Vec<Op>> = None;
            let mut never = 0;
            for seed in 0..many {
                let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
                for _ in 0..4 {
                    rng.below(2);
                }
                let program: Vec<Op> = (0..14)
                    .map(|_| {
                        let (who, at) = (rng.below(writers), rng.below(remotes));
                        match rng.below(3) {
                            0 => Op::Write(who),
                            1 => Op::Pull(who, at),
                            _ => Op::Push(who, at),
                        }
                    })
                    .collect();
                if run(&program, writers, remotes, syncs, 12).await?.one {
                    continue;
                }
                never += 1;
                if never > 4 {
                    continue;
                }
                // Drop one step at a time while it still does not settle.
                let mut program = program;
                let mut at = 0;
                while at < program.len() {
                    let mut less = program.clone();
                    less.remove(at);
                    if run(&less, writers, remotes, syncs, 12).await?.one {
                        at += 1;
                    } else {
                        program = less;
                        at = 0;
                    }
                }
                if shortest.as_ref().is_none_or(|s| program.len() < s.len()) {
                    shortest = Some(program);
                }
            }
            println!(
                "ZS {syncs:?} {writers} writers {remotes} remotes: {never} of {many} do not settle in 12 rounds"
            );
            if let Some(program) = shortest {
                let end = run(&program, writers, remotes, syncs, long).await?;
                println!(
                    "ZS   shortest {program:?}: one head {} after {} rounds, reads the same {}",
                    end.one,
                    end.editions.len(),
                    end.reads_same
                );
                for at in [0, 1, 2, 3, 4, long - 2, long - 1] {
                    if let (Some(e), Some(c)) = (end.editions.get(at), end.crossed.get(at)) {
                        println!("ZS     round {at}: editions {e:?}, {c}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// Remove `raw` from the files of every remote.
fn lose(raw: &[u8]) -> usize {
    fn walk(d: &Path, raw: &[u8], gone: &mut usize) {
        for e in fs::read_dir(d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, raw, gone)
            } else if fs::read(&p).is_ok_and(|b| b == raw) {
                fs::remove_file(&p).unwrap();
                *gone += 1;
            }
        }
    }
    let mut gone = 0;
    for e in fs::read_dir(std::env::temp_dir()).unwrap().flatten() {
        if e.file_name().to_string_lossy().starts_with("twin-") {
            walk(&e.path(), raw, &mut gone);
        }
    }
    gone
}

/// Give `r`'s head a signed record of its own that names so many parents that
/// it is kept as a spilled value, and answer that value.
async fn spill(r: &R) -> Result<Vec<u8>> {
    let store = erased(&r.session);
    let mut head = r.branch.revision().context("a head")?;
    let tree = Index::at(r.branch.subject(), NodeHash::from(*head.tree.hash()));
    let manifest = tree.manifest(&store).await?;
    let history = TreeHistory::new(tree.clone(), store);
    let record = history.revision_record(&head.version()).await?;
    let mut record = record.context("a record")?;
    let gone: Vec<Key> = (record.entries(&manifest)?.entries.into_iter())
        .map(|(key, _)| key)
        .collect();
    let first = record.parents[0];
    for n in 0..400u32 {
        let mut origin = [0u8; 32];
        origin[..4].copy_from_slice(&n.to_be_bytes());
        record
            .parents
            .push(Version::new(Origin::from(origin), first.edition));
    }
    record.signature = Attest::new(record.payload()?).perform(&r.session).await?;
    let entries = record.entries(&manifest)?;
    let (_, raw) = entries.spill.context("the record spills")?;
    let store = erased(&r.session);
    let mut edited = tree.edit();
    for key in gone {
        edited = edited.delete(&key, &store).await?;
    }
    for (key, entry) in entries.entries {
        edited = edited.insert(key, entry, &store).await?;
    }
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    delta.stage_blob(raw.clone().into());
    persist(&r.branch.subject(), &mut delta, &r.session).await?;
    head.tree = TreeReference::from(*edited.root().as_bytes());
    head.signature = Attest::new(head.payload()).perform(&r.session).await?;
    r.branch.reset(head).perform_unchecked(&r.session).await?;
    Ok(raw)
}

/// What each call says at a replica that adopted a head whose own record is a
/// spilled value nobody holds, and at one that merges it.
#[tokio::test]
async fn zz_spilled() -> Result<()> {
    for lost in [false, true] {
        for adopts in [true, false] {
            let world = World::new(1).await?;
            let peer = world.replica("peer", volatile().await?).await?;
            let us = world.replica("us", volatile().await?).await?;
            let other = world.replica("other", volatile().await?).await?;
            peer.write("base").await?;
            peer.push(0).await?;
            other.pull(0).await?;
            if !adopts {
                us.pull(0).await?;
                us.write("ours").await?;
            }
            peer.write("theirs").await?;
            let raw = spill(&peer).await?;
            println!(
                "ZP lost {lost}, adopts {adopts}: the peer pushes {}",
                short(&peer.push(0).await)
            );
            if lost {
                println!("ZP   {} file of the record removed", lose(&raw));
            }
            println!("ZP   pull {}", short(&us.pull(0).await));
            println!("ZP   commit {}", short(&us.write("one").await));
            println!("ZP   commit again {}", short(&us.write("two").await));
            println!("ZP   push {}", short(&us.push(0).await));
            other.write("other").await?;
            println!(
                "ZP   another replica merges it: pull {}, push {}",
                short(&other.pull(0).await),
                short(&other.push(0).await)
            );
            println!("ZP   pull {}", short(&us.pull(0).await));
            println!("ZP   commit {}", short(&us.write("three").await));
            println!("ZP   push {}", short(&us.push(0).await));
            println!(
                "ZP   reads {:?}",
                us.notes().await.map_err(|e| e.to_string())
            );
        }
    }
    Ok(())
}
