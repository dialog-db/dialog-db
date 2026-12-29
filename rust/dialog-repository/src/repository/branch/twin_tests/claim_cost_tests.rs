//! What holding a head's claims against its tree costs (#1890): the same
//! programs with the check and without it, block for block over equal trees.
//!
//! Run it alone, since it turns the check off for the whole process:
//! `cargo test -p dialog-repository --lib claim_cost -- --ignored --nocapture`

use std::collections::BTreeMap;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Instant;

use dialog_corpus::DialogCorpusError;
use dialog_corpus::history::{
    History as _, RECORD_SIGNING_DOMAIN, RevisionRecord, verify_issuer_signature,
};

use super::*;
use crate::repository::branch::twin::{ASKED, UNCHECKED};

/// Round trips, blocks, bytes, microseconds, records asked for.
type Took = [u64; 5];

struct Costs {
    took: BTreeMap<String, Took>,
    order: Order,
    /// Measure the time, and not the round trips.
    timed: bool,
}

impl Costs {
    async fn pull(&mut self, name: &str, who: &Replica<VolatileSpace>) -> Result<()> {
        let pull = |env| {
            who.branch
                .pull(Download::MinimalRanges)
                .from(&who.remotes[0])
                .perform(env)
        };
        ASKED.store(0, SeqCst);
        if self.timed {
            let started = Instant::now();
            who.pull(0).await?;
            let took = started.elapsed().as_micros() as u64;
            self.took.insert(name.into(), [0, 0, 0, took, 0]);
            return Ok(());
        }
        let env = Counting::new(who.session.clone());
        let (pulled, trips) = env.rounds(self.order, pull(&env)).await;
        pulled?;
        self.note(name, trips.len(), env.fetched_blocks());
        Ok(())
    }

    async fn push(&mut self, name: &str, who: &Replica<VolatileSpace>) -> Result<()> {
        ASKED.store(0, SeqCst);
        let env = Counting::new(who.session.clone());
        let push = who.branch.push().to(&who.remotes[0]).perform(&env);
        let (pushed, trips) = env.rounds(self.order, push).await;
        pushed?;
        self.note(name, trips.len(), env.fetched_blocks());
        Ok(())
    }

    fn note(&mut self, name: &str, trips: usize, (blocks, bytes): (u64, u64)) {
        let asked = ASKED.load(SeqCst) as u64;
        self.took
            .insert(name.into(), [trips as u64, blocks, bytes, 0, asked]);
    }
}

/// The pulls of one replica in a space of `facts` facts, `writers` writers
/// and `commits` commits of each.
async fn course(
    seed: u64,
    (facts, writers, commits): (usize, usize, usize),
    timed: bool,
) -> Result<Costs> {
    let _entropy: entropy::Seeded = Seed::new(seed).entropy();
    let mut costs = Costs {
        took: BTreeMap::new(),
        order: Order::ALL[seed as usize % 4],
        timed,
    };
    let world = World::seeded(seed, 1).await?;
    let first = world.replica("first", volatile().await?).await?;
    write_many(&first, "base", facts).await?;
    first.push(0).await?;
    let ann = world.replica("ann", volatile().await?).await?;
    ann.pull(0).await?;
    // Every other writer writes; ann follows one half of it.
    let mut others = vec![first];
    for at in 0..writers - 2 {
        others.push(world.replica(&format!("w{at}"), volatile().await?).await?);
    }
    for other in &others {
        other.pull(0).await?;
        for _ in 0..commits {
            other.write_all(&format!("a{seed}"), 1).await?;
        }
        other.push(0).await?;
    }
    costs.pull("0 follow", &ann).await?;
    ann.write("ann1").await?;
    costs.push("1 push after following", &ann).await?;

    // A merge after following, one note on each side.
    ann.write("ann2").await?;
    let bob = &others[0];
    bob.pull(0).await?;
    bob.write("bob1").await?;
    bob.push(0).await?;
    costs
        .pull("2 merge after following, one note a side", &ann)
        .await?;
    costs.push("3 push after that merge", &ann).await?;

    // The next one, where one writer's claim moved.
    ann.write("ann3").await?;
    bob.pull(0).await?;
    bob.write("bob2").await?;
    bob.push(0).await?;
    costs
        .pull("4 merge after a merge, one note a side", &ann)
        .await?;
    ann.push(0).await?;

    // Every writer has written since.
    for other in &others {
        other.pull(0).await?;
        other.write("again").await?;
        other.push(0).await?;
    }
    ann.write("ann4").await?;
    costs
        .pull("5 merge after a merge, every writer wrote", &ann)
        .await?;
    ann.push(0).await?;

    // A larger one.
    bob.pull(0).await?;
    write_many(bob, "large-b", 200).await?;
    bob.push(0).await?;
    write_many(&ann, "large-a", 200).await?;
    costs.pull("6 merge, 200 notes a side", &ann).await?;
    ann.push(0).await?;

    // Several commits on both sides, enough for the merge by subtrees.
    bob.pull(0).await?;
    bob.write_all("many-b", 20).await?;
    bob.push(0).await?;
    ann.write_all("many-a", 20).await?;
    costs.pull("7 merge, 20 commits a side", &ann).await?;
    ann.push(0).await?;

    // A new device.
    let new = world.replica("new", volatile().await?).await?;
    costs.pull("8 first load", &new).await?;
    new.write("new1").await?;
    bob.pull(0).await?;
    bob.write("bob3").await?;
    bob.push(0).await?;
    costs.pull("9 first merge of a new device", &new).await?;
    new.push(0).await?;

    // One that wrote before it ever pulled.
    let apart = world.replica("apart", volatile().await?).await?;
    apart.write("apart").await?;
    costs
        .pull("A first pull with notes of its own", &apart)
        .await?;
    Ok(costs)
}

/// `CLAIM_COST=facts,writers,commits,seeds` says which course.
#[dialog_common::test]
#[ignore = "it measures, and turns the check off for the whole process"]
async fn it_costs() -> Result<()> {
    let asked = std::env::var("CLAIM_COST").unwrap_or("1200,2,1,2".into());
    let asked: Vec<usize> = asked
        .split(',')
        .map(|n| n.parse())
        .collect::<Result<_, _>>()?;
    let [facts, writers, commits, seeds] = asked[..] else {
        anyhow::bail!("facts,writers,commits,seeds");
    };
    let timed = std::env::var("CLAIM_TIME").is_ok();
    for seed in 0..seeds as u64 {
        let started = Instant::now();
        UNCHECKED.store(true, SeqCst);
        let size = (facts, writers, commits);
        let without = course(seed, size, timed).await?.took;
        UNCHECKED.store(false, SeqCst);
        let with = course(seed, size, timed).await?.took;
        for (name, a) in &without {
            let b = with[name];
            println!(
                "ROW\t{facts}\t{writers}\t{commits}\t{seed}\t{name}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                a[0], b[0], a[1], b[1], a[2], b[2], a[3], b[3], b[4]
            );
        }
        eprintln!("seed {seed} took {:?}", started.elapsed());
    }
    Ok(())
}

/// What a false claim costs the replica that finds it out, once: it walks the
/// history of the head that made it, `commits` revisions long.
#[dialog_common::test]
#[ignore = "it measures, and turns the check off for the whole process"]
async fn it_costs_to_give_a_claim_up() -> Result<()> {
    for commits in [10, 100, 1_000] {
        for seed in 0..4 {
            for unchecked in [true, false] {
                let _entropy: entropy::Seeded = Seed::new(seed).entropy();
                let world = World::seeded(seed, 1).await?;
                let bob = world.replica("bob", volatile().await?).await?;
                let mallory = world.replica("mallory", volatile().await?).await?;
                let ann = world.replica("ann", volatile().await?).await?;
                write_many(&bob, "base", 1_200).await?;
                bob.write_all("before", commits).await?;
                bob.push(0).await?;
                mallory.pull(0).await?;
                let origin = bob.branch.revision().context("a head")?.origin();
                mallory.write_all("mallory", 6).await?;
                let lie = Lie {
                    claims: commits as u64 + 3,
                    records: 0,
                };
                mallory.tell(lie, origin).await?;
                mallory.push(0).await?;
                ann.pull(0).await?;
                ann.write("ann").await?;
                bob.write("eggs").await?;
                bob.sync(0).await?;
                let mut costs = Costs {
                    took: BTreeMap::new(),
                    order: Order::Together,
                    timed: false,
                };
                UNCHECKED.store(unchecked, SeqCst);
                costs.pull("a", &ann).await?;
                let eggs = ann.notes().await?.contains(&"eggs".to_string());
                ann.push(0).await?;
                bob.pull(0).await?;
                bob.write("more").await?;
                bob.push(0).await?;
                ann.write("ann-more").await?;
                costs.pull("b", &ann).await?;
                UNCHECKED.store(false, SeqCst);
                println!(
                    "GIVE\t{commits} commits\tseed {seed}\tcheck {}\teggs read: {eggs}\t{:?}",
                    !unchecked, costs.took
                );
            }
        }
    }
    Ok(())
}

/// A record as a release that keeps what it does not know would read it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Tolerant {
    #[serde(with = "serde_bytes")]
    signature: Vec<u8>,
    #[serde(flatten)]
    rest: BTreeMap<String, ipld_core::ipld::Ipld>,
}

impl Tolerant {
    fn read(bytes: &[u8]) -> Result<Self> {
        Ok(serde_ipld_dagcbor::from_slice(bytes)?)
    }

    fn payload(&self) -> Result<Vec<u8>> {
        let mut unsigned = self.clone();
        unsigned.signature = Vec::new();
        let mut payload = RECORD_SIGNING_DOMAIN.to_vec();
        payload.extend(serde_ipld_dagcbor::to_vec(&unsigned)?);
        Ok(payload)
    }

    fn verifies(&self, issuer: &str) -> Result<bool> {
        Ok(verify_issuer_signature(issuer, &self.payload()?, &self.signature).is_ok())
    }
}

/// A record that a later release signs with a field more: today's reader
/// takes its signature for a forgery. One that signs over what it read, and
/// not over what it knows, reads it, and reads and writes today's records as
/// they are, byte for byte.
#[dialog_common::test]
async fn it_shows_what_a_field_added_later_does_to_a_reader() -> Result<()> {
    let world = World::new(1).await?;
    let bob = world.replica("bob", volatile().await?).await?;
    bob.write("one").await?;
    bob.write("two").await?;
    let head = bob.branch.revision().context("a head")?;
    let record = bob
        .branch
        .history(&bob.session)
        .revision_record(&head.version())
        .await?
        .context("its record")?;
    let bytes = record.to_bytes()?;
    let tolerant = Tolerant::read(&bytes)?;
    assert_eq!(serde_ipld_dagcbor::to_vec(&tolerant)?, bytes);
    assert_eq!(tolerant.payload()?, record.payload()?);
    assert!(tolerant.verifies(&record.issuer)?);

    let mut later = tolerant.clone();
    let digest = ipld_core::ipld::Ipld::Bytes(vec![7; 32]);
    later.rest.insert("digest".into(), digest);
    later.signature = Attest::new(later.payload()?).perform(&bob.session).await?;
    let later = serde_ipld_dagcbor::to_vec(&later)?;

    let today = RevisionRecord::try_from_bytes(&later)?;
    let refused = today.verify(&head.version());
    assert!(
        matches!(refused, Err(DialogCorpusError::InvalidSignature(_))),
        "{refused:?}"
    );
    assert!(Tolerant::read(&later)?.verifies(&record.issuer)?);
    let mut forged = Tolerant::read(&later)?;
    let other = ipld_core::ipld::Ipld::Bytes(vec![8; 32]);
    forged.rest.insert("digest".into(), other);
    assert!(!forged.verifies(&record.issuer)?);

    println!(
        "a record: {} bytes, {} with a digest",
        bytes.len(),
        later.len()
    );
    Ok(())
}

/// What a digest of the claims a commit writes costs beside the commit.
#[dialog_common::test]
#[ignore = "it measures"]
async fn it_times_a_digest() -> Result<()> {
    let world = World::new(1).await?;
    let bob = world.replica("bob", volatile().await?).await?;
    write_many(&bob, "base", 1_000).await?;
    let head = bob.branch.revision().context("a head")?;
    let tree = Index::at(bob.branch.subject(), NodeHash::from(*head.tree.hash()));
    let manifest = tree.manifest(&erased(&bob.session)).await?;
    println!("a value stays in its key up to {} bytes", manifest.inline_n);
    let record = bob
        .branch
        .history(&bob.session)
        .revision_record(&head.version())
        .await?
        .context("its record")?;
    let started = Instant::now();
    for _ in 0..200 {
        record.verify(&head.version())?;
    }
    println!("one signature checked: {:?}", started.elapsed() / 200);
    for many in [1, 100, 10_000] {
        let keys: Vec<_> = (0..many)
            .map(|at| {
                let value = Value::String(format!("{at:0>100}"));
                let of = format!("note:{at}").parse()?;
                let the = "note/body".parse()?;
                Ok(history_key(&head.version(), &of, &the, &value, &manifest))
            })
            .collect::<Result<_>>()?;
        let runs = 20_000 / many + 1;
        let started = Instant::now();
        for _ in 0..runs {
            let mut bytes = Vec::new();
            for key in &keys {
                bytes.extend_from_slice(key.as_ref());
            }
            std::hint::black_box(NodeHash::hash(&bytes));
        }
        let digest = started.elapsed() / runs as u32;
        let started = Instant::now();
        write_many(&bob, &format!("timed{many}"), many).await?;
        println!(
            "{many} claims: digest {digest:?}, the commit {:?}",
            started.elapsed()
        );
    }
    // What a replica keeps, on its own disk, of what it has checked.
    for writers in [2_u8, 5, 51] {
        let kept: Vec<(Origin, Watermark)> = (0..writers)
            .map(|at| {
                let edition = Edition::new(1_000);
                (
                    Origin::from([at; 32]),
                    Watermark {
                        edition,
                        count: 900,
                    },
                )
            })
            .collect();
        let bytes = serde_ipld_dagcbor::to_vec(&kept)?.len();
        println!("kept locally for {writers} writers: {bytes} bytes");
    }
    Ok(())
}

/// A replica with the check beside one of a release without it. It turns the
/// check off by turns, so it is run alone.
#[dialog_common::test]
#[ignore = "it turns the check off for the whole process"]
async fn it_syncs_with_a_release_that_does_not_check() -> Result<()> {
    for old in ["none", "ann", "bob", "carol", "ann bob carol"] {
        let world = World::new(1).await?;
        let mut replicas = BTreeMap::new();
        for name in ["bob", "ann", "carol", "mallory"] {
            replicas.insert(name, world.replica(name, volatile().await?).await?);
        }
        let sync = async |name: &str| -> Result<()> {
            UNCHECKED.store(old.contains(name), SeqCst);
            let synced = replicas[name].sync(0).await;
            UNCHECKED.store(false, SeqCst);
            synced
        };
        let (bob, mallory) = (&replicas["bob"], &replicas["mallory"]);
        bob.write("base").await?;
        bob.push(0).await?;
        let origin = bob.branch.revision().context("a head")?.origin();
        for name in ["ann", "carol", "mallory"] {
            replicas[name].pull(0).await?;
        }
        mallory.write_all("mallory", 6).await?;
        let lie = Lie {
            claims: 50,
            records: 0,
        };
        mallory.tell(lie, origin).await?;
        mallory.push(0).await?;
        replicas["ann"].pull(0).await?;
        replicas["carol"].pull(0).await?;
        bob.write_all("bob", 2).await?;
        replicas["ann"].write("ann").await?;
        replicas["carol"].write("carol").await?;
        for name in ["bob", "ann", "carol", "bob", "ann", "carol", "bob"] {
            sync(name).await?;
        }
        let new = world.replica("new", volatile().await?).await?;
        new.pull(0).await?;
        let mut read = Vec::new();
        for (name, replica) in [
            ("bob", bob),
            ("ann", &replicas["ann"]),
            ("carol", &replicas["carol"]),
            ("a new device", &new),
        ] {
            let notes = replica.notes().await?;
            let of_bob = notes.iter().filter(|note| note.starts_with("bob")).count();
            read.push(format!("{name} {of_bob}/2 of {}", notes.len()));
        }
        println!("without the check: {old}: {}", read.join(", "));
    }
    Ok(())
}
