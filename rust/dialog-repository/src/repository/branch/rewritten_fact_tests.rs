//! A fact stands on every replica that has seen it until a retraction
//! that saw all its writes reaches that replica (#1384).
//!
//! A fact written again unchanged is one entry that holds both writes, so
//! what a merge takes over is a set of writes, not a value. The replicas
//! here pull each other in any order, and each is held against a model: the
//! writes it has seen, less those a retraction it has seen covers. What is
//! compared is the version of every write, not only whether the fact stands:
//! a fact that lost one write still answers, until the next merge.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::ops::RangeInclusive;

use anyhow::{Result, ensure};
use dialog_corpus::history::Version;
use dialog_corpus::{
    Changes, Entity, Fact, Instruction, Pick, Selector, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::ConceptDescriptor;
use dialog_query::rule::DeductiveRuleDescriptor;
use futures_util::{TryStreamExt as _, stream};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Download};

/// How many facts a program writes and retracts, over and over.
const FACTS: usize = 6;

/// The entity a fact is about. Three facts share one, so that a commit of
/// several often writes several values of one cell.
fn cell(fact: usize) -> String {
    format!("id:{}", fact / 3)
}

/// One step of a program over several replicas, each a branch.
#[derive(Clone, Debug)]
pub(crate) enum Step {
    /// A replica asserts these facts in one commit.
    Put(usize, Vec<usize>),
    /// A replica writes a value to a cell of cardinality one.
    Set(usize, usize, usize),
    /// A replica retracts a fact, when it holds it.
    Retract(usize, usize),
    /// A replica makes this many commits, each writing one fact again
    /// beside one of its own: enough of them, and a merge takes another way.
    Burst(usize, usize),
    /// The first replica pulls the second.
    Pull(usize, usize),
}
use Step::*;

/// What a replica has seen: every write of a fact, by a number of its own,
/// and the writes that a retraction covers.
#[derive(Clone, Debug, Default)]
pub(crate) struct Seen {
    writes: BTreeSet<(usize, usize)>,
    /// The writes to cells of cardinality one: the cell, the value and the
    /// write's number.
    cells: BTreeSet<(usize, usize, usize)>,
    covered: BTreeSet<usize>,
}

impl Seen {
    /// The facts of a write no retraction covers.
    pub(crate) fn standing(&self) -> BTreeSet<usize> {
        self.live().map(|(fact, _)| *fact).collect()
    }

    /// The writes no retraction covers, each with its fact.
    fn live(&self) -> impl Iterator<Item = &(usize, usize)> {
        let live = |(_, write): &&(usize, usize)| !self.covered.contains(write);
        self.writes.iter().filter(live)
    }

    /// The values that stand in each cell of cardinality one, rivals and all.
    fn cells(&self) -> BTreeSet<(usize, usize)> {
        self.cells
            .iter()
            .filter(|(_, _, write)| !self.covered.contains(write))
            .map(|(cell, value, _)| (*cell, *value))
            .collect()
    }

    /// See the write numbered `write` of `fact`.
    pub(crate) fn put(&mut self, fact: usize, write: usize) {
        self.writes.insert((fact, write));
    }

    /// Cover every write of `fact` seen so far.
    pub(crate) fn retract(&mut self, fact: usize) {
        let writes = self.writes.iter().filter(|(of, _)| *of == fact);
        self.covered.extend(writes.map(|(_, write)| *write));
    }

    /// See all that `other` has.
    pub(crate) fn see(&mut self, other: &Self) {
        self.writes.extend(&other.writes);
        self.cells.extend(&other.cells);
        self.covered.extend(&other.covered);
    }
}

/// The numbers a program is drawn from.
pub(crate) struct Draw(pub(crate) u64);

impl Draw {
    pub(crate) fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % bound as u64) as usize
    }

    /// One to three facts.
    fn facts(&mut self) -> Vec<usize> {
        let count = 1 + self.below(3);
        let facts: BTreeSet<usize> = (0..count).map(|_| self.below(FACTS)).collect();
        facts.into_iter().collect()
    }

    /// `length` steps over `replicas` replicas.
    fn program(&mut self, replicas: usize, length: usize, bursts: bool, cells: bool) -> Vec<Step> {
        (0..length)
            .map(|_| {
                let at = self.below(replicas);
                match self.below(10) {
                    0..=4 => Pull(at, (at + 1 + self.below(replicas - 1)) % replicas),
                    5 | 6 => Retract(at, self.below(FACTS)),
                    7 if bursts => Burst(at, 12),
                    8 | 9 if cells => Set(at, self.below(3), self.below(3)),
                    _ => Put(at, self.facts()),
                }
            })
            .collect()
    }
}

/// The replicas of one run, and what each has seen.
struct Replicas<'a, S: PeerSpace> {
    session: &'a Peer<S, Session>,
    branches: Vec<Branch>,
    seen: Vec<Seen>,
    /// How many writes there were, which numbers the next.
    writes: usize,
    /// The version of each write, by its number.
    versions: Vec<Version>,
}

impl<'a, S: PeerSpace> Replicas<'a, S> {
    async fn open(session: &'a Peer<S, Session>, peer: &Peer<S>, count: usize) -> Result<Self> {
        let repository = test_repo(session, peer).await;
        let mut branches = Vec::new();
        for index in 0..count {
            let name = format!("replica-{index}");
            branches.push(repository.branch(name).open().perform(session).await?);
        }
        Ok(Self {
            session,
            branches,
            seen: vec![Seen::default(); count],
            writes: 0,
            versions: Vec::new(),
        })
    }

    async fn commit(&mut self, at: usize, changes: Changes) -> Result<()> {
        self.branches[at]
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(self.session)
            .await?;
        self.tag(at);
        Ok(())
    }

    /// Give the writes that have no version yet the one of the head of the
    /// replica `at`, which has just committed them.
    fn tag(&mut self, at: usize) {
        if let Some(head) = self.branches[at].revision() {
            self.versions.resize(self.writes, head.version());
        }
    }

    /// Assert `fact` in `changes`, as a write of the replica `at`.
    fn put(&mut self, at: usize, fact: usize, changes: &mut Changes) -> Result<()> {
        changes.associate(
            "test/fact".parse()?,
            cell(fact).parse()?,
            Value::String(fact.to_string()),
            Pick::All,
        );
        self.seen[at].put(fact, self.writes);
        self.writes += 1;
        Ok(())
    }

    /// Take `step`, and hold the replica it moved against the model.
    async fn step(&mut self, step: &Step) -> Result<()> {
        let at = match step {
            Put(at, facts) => {
                let mut changes = Changes::new();
                for fact in facts {
                    self.put(*at, *fact, &mut changes)?;
                }
                self.commit(*at, changes).await?;
                *at
            }
            Set(at, cell, value) => {
                self.set(*at, *cell, *value).await?;
                *at
            }
            Burst(at, count) => {
                for index in 0..*count {
                    let mut changes = Changes::new();
                    changes.associate(
                        "test/pad".parse()?,
                        format!("pad:{}", self.writes).parse()?,
                        Value::String("pad".repeat(60)),
                        Pick::All,
                    );
                    self.put(*at, index % FACTS, &mut changes)?;
                    self.commit(*at, changes).await?;
                }
                *at
            }
            Retract(at, fact) => {
                if self.seen[*at].standing().contains(fact) {
                    let mut changes = Changes::new();
                    changes.dissociate(
                        "test/fact".parse()?,
                        cell(*fact).parse()?,
                        Value::String(fact.to_string()),
                    );
                    self.commit(*at, changes).await?;
                    self.seen[*at].retract(*fact);
                }
                *at
            }
            Pull(at, from) => {
                if self.branches[*from].revision().is_some() {
                    self.branches[*at]
                        .pull(Download::MinimalRanges)
                        .from(&self.branches[*from])
                        .perform(self.session)
                        .await?;
                    let theirs = self.seen[*from].clone();
                    self.seen[*at].see(&theirs);
                }
                *at
            }
        };
        let held = self.held(at).await?;
        let standing: BTreeSet<_> = self.seen[at]
            .live()
            .map(|(fact, write)| (*fact, self.versions[*write]))
            .collect();
        let (cells, expected) = (self.cells(at).await?, self.seen[at].cells());
        ensure!(
            cells == expected,
            "{step:?}: replica {at} holds the cells {cells:?} and should hold {expected:?}"
        );
        ensure!(
            held == standing,
            "{step:?}: replica {at} holds {held:?} and should hold {standing:?}"
        );
        Ok(())
    }

    /// Write `value` to `cell`, of cardinality one, on the replica `at`. The
    /// write succeeds the one value a read elects, and writes nothing when
    /// that is `value`: which one it is, the model takes from the replica.
    async fn set(&mut self, at: usize, cell: usize, value: usize) -> Result<()> {
        let (head, before) = (self.branches[at].revision(), self.cells(at).await?);
        let mut changes = Changes::new();
        changes.associate(
            "test/cell".parse()?,
            format!("id:{cell}").parse()?,
            Value::String(value.to_string()),
            Pick::Last,
        );
        self.commit(at, changes).await?;
        if self.branches[at].revision() == head {
            return Ok(());
        }
        let after = self.cells(at).await?;
        let gone: Vec<_> = before.difference(&after).copied().collect();
        ensure!(gone.len() <= 1, "one write withdrew {gone:?}");
        let seen = &mut self.seen[at];
        let covered = seen
            .cells
            .iter()
            .filter(|(cell, value, _)| gone.contains(&(*cell, *value)));
        seen.covered.extend(covered.map(|(_, _, write)| *write));
        seen.cells.insert((cell, value, self.writes));
        self.writes += 1;
        self.tag(at);
        Ok(())
    }

    /// Every value the replica `at` holds in the cells of cardinality one.
    async fn cells(&self, at: usize) -> Result<BTreeSet<(usize, usize)>> {
        let mut cells = BTreeSet::new();
        for (of, is) in self.claims(at, "test/cell").await? {
            cells.insert((of.trim_start_matches("id:").parse()?, is.parse()?));
        }
        Ok(cells)
    }

    /// The entity and value of every claim of `the` on the replica `at`.
    async fn claims(&self, at: usize, the: &str) -> Result<Vec<(String, String)>> {
        let claims = self.branches[at]
            .claims()
            .select(Selector::new().the(the.parse()?))
            .to_owned()
            .perform(self.session)
            .await?;
        let facts: Vec<_> = claims.try_collect().await?;
        facts
            .into_iter()
            .map(|fact| match fact.is {
                Value::String(is) => Ok((fact.of.to_string(), is)),
                other => Err(anyhow::anyhow!("a claim of {other:?}")),
            })
            .collect()
    }

    /// The facts the replica `at` answers, once for each write it holds.
    async fn held(&self, at: usize) -> Result<BTreeSet<(usize, Version)>> {
        let claims = self.branches[at]
            .claims()
            .select(Selector::new().the("test/fact".parse()?))
            .perform(self.session)
            .await?;
        let rows: Vec<_> = claims.try_collect().await?;
        let mut held = BTreeSet::new();
        for row in rows {
            let versions: Vec<Version> = row.versions().copied().collect();
            let Value::String(fact) = row.to_owned()?.is else {
                anyhow::bail!("a fact is a text");
            };
            let fact = fact.parse()?;
            held.extend(versions.into_iter().map(|version| (fact, version)));
        }
        Ok(held)
    }

    /// Every replica pulls every other until none moves: then all stand at
    /// one tree.
    async fn close(&mut self) -> Result<()> {
        let count = self.branches.len();
        for _ in 0..8 {
            let heads: Vec<_> = self.branches.iter().map(Branch::revision).collect();
            for at in 0..count {
                for from in (0..count).filter(|from| *from != at) {
                    self.step(&Pull(at, from)).await?;
                }
            }
            if heads.iter().eq(self
                .branches
                .iter()
                .map(Branch::revision)
                .collect::<Vec<_>>()
                .iter())
            {
                let trees = heads.iter().flatten().map(|head| head.tree.clone());
                let trees: Vec<_> = trees.collect();
                ensure!(
                    trees.windows(2).all(|pair| pair[0] == pair[1]),
                    "the replicas settled on different trees"
                );
                return Ok(());
            }
        }
        anyhow::bail!("the replicas still move after eight rounds")
    }
}

/// Run `steps` over `count` replicas, then close them.
async fn run<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    count: usize,
    steps: &[Step],
) -> Result<()> {
    let mut replicas = Replicas::open(session, peer, count).await?;
    for (index, step) in steps.iter().enumerate() {
        let taken = replicas.step(step).await;
        taken.map_err(|error| anyhow::anyhow!("step {index}, {error}\n{steps:?}"))?;
    }
    let closed = replicas.close().await;
    closed.map_err(|error| anyhow::anyhow!("closing, {error}\n{steps:?}"))
}

/// The nine steps of #1384: replica 1 writes a fact replica 2 gave it, again
/// and unchanged, and the fact was lost from every replica for good.
fn nine() -> Vec<Step> {
    vec![
        Put(0, vec![4]),
        Put(2, vec![3]),
        Put(1, vec![5]),
        Pull(1, 2),
        Put(2, vec![3]),
        Pull(0, 1),
        Pull(1, 2),
        Pull(2, 0),
        Pull(1, 2),
    ]
}

/// Replica 2 holds two writes of a fact as one entry, and one pull brings
/// it two retractions, each of a writer that saw its own write alone.
/// Replica 2 did more meanwhile than the replica it pulls, so the pull
/// screens the retractions against replica 2's own tree.
fn retracted_apart() -> Vec<Step> {
    let mut steps = vec![Put(0, vec![3]), Put(1, vec![3]), Pull(2, 0), Pull(2, 1)];
    steps.extend(vec![Put(2, vec![5]); 8]);
    steps.extend([Retract(0, 3), Retract(1, 3), Pull(0, 1), Pull(2, 0)]);
    steps
}

#[dialog_common::test]
async fn it_keeps_a_fact_written_again_unchanged() -> Result<()> {
    run(&test_session_with_peer().await, 3, &nine()).await
}

#[dialog_common::test]
async fn it_retires_a_fact_two_retractions_of_one_pull_cover() -> Result<()> {
    run(&test_session_with_peer().await, 3, &retracted_apart()).await
}

/// Any writes, retractions and pulls over three and four replicas: after
/// every step the replica holds what it has seen, and closed they are equal.
#[dialog_common::test]
async fn it_holds_what_it_has_seen_after_any_pulls() -> Result<()> {
    let peer = test_session_with_peer().await;
    // The programs found to fail before, by the seed they are drawn from.
    for (seed, count, length) in [(112, 3, 12), (126, 3, 12), (20913, 4, 30), (20959, 4, 30)] {
        let steps = Draw(seed).program(count, length, false, false);
        run(&peer, count, &steps).await?;
    }
    for seed in 0..60 {
        let steps = Draw(seed).program(3 + seed as usize % 2, 24, false, seed % 4 > 1);
        run(&peer, 3 + seed as usize % 2, &steps).await?;
    }
    for seed in 0..6 {
        run(&peer, 3, &Draw(1000 + seed).program(3, 16, true, true)).await?;
    }
    Ok(())
}

/// Two programs that lost a write before, found with rules installed again on
/// several branches: in the first, a fact went back to an older write of its
/// own in a pull between two replicas that both held the newer.
#[dialog_common::test]
async fn it_keeps_every_write_of_a_fact() -> Result<()> {
    let peer = test_session_with_peer().await;
    let older = [
        Put(1, vec![5, 7]),
        Pull(2, 0),
        Put(0, vec![4, 7]),
        Put(2, vec![2, 3, 5]),
        Put(1, vec![0, 5]),
        Put(1, vec![2, 4, 5]),
        Pull(1, 2),
        Put(2, vec![1, 3]),
        Pull(0, 1),
        Pull(0, 1),
        Pull(1, 2),
        Pull(2, 0),
        Pull(0, 1),
        Pull(1, 2),
    ];
    let lost = [
        Put(2, vec![0]),
        Put(2, vec![0]),
        Put(1, vec![5]),
        Pull(1, 0),
        Pull(1, 2),
        Pull(0, 1),
        Put(0, vec![1]),
        Pull(0, 2),
        Put(2, vec![0]),
        Pull(0, 1),
        Pull(1, 2),
        Pull(2, 0),
        Pull(0, 1),
        Pull(1, 2),
    ];
    run(&peer, 3, &older).await?;
    run(&peer, 3, &lost).await
}

/// One commit writes two values of a cell, and one is retracted: the other
/// stands on every replica, whichever way the pulls merge (#1419).
#[dialog_common::test]
async fn it_keeps_the_other_value_of_a_commit_when_one_is_retracted() -> Result<()> {
    let peer = test_session_with_peer().await;
    for (ours, theirs) in [(1, 0), (3, 0), (0, 3), (12, 12), (14, 10), (10, 14)] {
        let mut steps = vec![Put(0, vec![0, 1]), Pull(1, 0), Retract(0, 1)];
        // Facts of the other cell, a commit each: how many there are on
        // either side decides how the pull merges.
        steps.extend(vec![Put(0, vec![4]); theirs]);
        steps.extend(vec![Put(1, vec![5]); ours]);
        steps.extend([Pull(1, 0), Pull(0, 1)]);
        run(&peer, 2, &steps).await?;
    }
    Ok(())
}

const RED: usize = 0;
const BLUE: usize = 1;
const GREEN: usize = 2;

/// Whether a write succeeds the newest claim or stands beside the others.
#[derive(Clone, Copy, Debug)]
enum Cardinality {
    One,
    Many,
}

impl From<Cardinality> for Pick {
    fn from(cardinality: Cardinality) -> Self {
        match cardinality {
            Cardinality::One => Pick::Last,
            Cardinality::Many => Pick::All,
        }
    }
}

/// A value of one cell and how it is written, or none when it is retracted.
type Told = (usize, Option<Cardinality>);

/// The instruction that does as `told`.
fn instruction((is, cardinality): Told) -> Result<Instruction> {
    let fact = Fact {
        the: "test/cell".parse()?,
        of: "id:0".parse()?,
        is: Value::String(is.to_string()),
        cause: None,
    };
    Ok(match cardinality {
        Some(cardinality) => Instruction::Assert(fact, cardinality.into()),
        None => Instruction::Retract(fact),
    })
}

/// The changes that do as `told`.
fn changes((is, cardinality): Told) -> Result<Changes> {
    let (the, of) = ("test/cell".parse()?, "id:0".parse()?);
    let is = Value::String(is.to_string());
    let mut changes = Changes::new();
    match cardinality {
        Some(cardinality) => changes.associate(the, of, is, cardinality.into()),
        None => changes.dissociate(the, of, is),
    };
    Ok(changes)
}

/// A commit takes values out of a cell by a replacement that does not last:
/// it retracts the value it put there, or replaces that too. Each value it
/// took out stays out on every replica, and each it left stands, though one
/// commit wrote them all, and though the other replica writes or retracts
/// one of them (#1419). A commit made in passes does the same.
#[dialog_common::test]
async fn it_takes_out_a_value_whose_replacement_did_not_last() -> Result<()> {
    let provisioned = test_session_with_peer().await;
    let one = |is| (is, Some(Cardinality::One));
    let many = |is| (is, Some(Cardinality::Many));
    let out = |is| (is, None);
    let batches = [
        vec![one(RED), out(RED)],
        vec![one(BLUE), out(BLUE)],
        vec![one(RED), out(RED), one(BLUE), out(BLUE)],
        vec![one(RED), one(GREEN)],
        vec![one(RED), one(GREEN), out(GREEN)],
        vec![one(RED), one(BLUE), out(BLUE)],
    ];
    let others = [
        None,
        Some(many(RED)),
        Some(out(RED)),
        Some(many(BLUE)),
        Some(out(BLUE)),
    ];
    let mut wrong = Vec::new();
    for stood in [vec![BLUE], vec![RED, BLUE], vec![RED, BLUE, GREEN]] {
        for batch in &batches {
            for amended in [false, true] {
                for other in others {
                    for (beside, first) in [(0, 0), (0, 1), (12, 0), (12, 1)] {
                        let stood: Vec<Told> = stood.iter().map(|is| many(*is)).collect();
                        let sync = (beside, first);
                        let found = did_not_last(&provisioned, &stood, batch, amended, other, sync);
                        if let Err(error) = found.await {
                            wrong.push(error.to_string());
                        }
                    }
                }
            }
        }
    }
    ensure!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Replica 0 writes `stood`, replica 1 pulls it, 0 commits `batch` and 1
/// commits `other`, each with `beside` commits more, and they pull each
/// other, the replica `first` before the other, as the two ways merge
/// differently: both hold what 0 left, with what `other` did.
async fn did_not_last<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    stood: &[Told],
    batch: &[Told],
    amended: bool,
    other: Option<Told>,
    (beside, first): (usize, usize),
) -> Result<()> {
    let replicas = Replicas::open(session, peer, 2).await?;
    let [ours, theirs] = &replicas.branches[..] else {
        anyhow::bail!("two replicas");
    };
    let pad = |pad: String| -> Result<Instruction> {
        let fact = Fact {
            the: "test/pad".parse()?,
            of: format!("pad:{pad}").parse()?,
            is: Value::String("pad".repeat(60)),
            cause: None,
        };
        Ok(Instruction::Assert(fact, Pick::All))
    };
    let pull = async |to: &Branch, from: &Branch| -> Result<()> {
        let pull = to.pull(Download::MinimalRanges).from(from);
        pull.perform(session).await?;
        Ok(())
    };
    let wrote: Vec<_> = stood
        .iter()
        .copied()
        .map(instruction)
        .collect::<Result<_>>()?;
    ours.commit(stream::iter(wrote)).perform(session).await?;
    pull(theirs, ours).await?;

    if amended {
        // The first pass writes something else, so that there is a commit to
        // amend whether or not the cell changes in the next.
        let mut opening = Changes::new();
        opening.associate(
            "test/pad".parse()?,
            "pad:first".parse()?,
            Value::String("pad".to_string()),
            Pick::All,
        );
        let commit = ours.transaction().assert(opening).commit();
        let mut passes = commit.perform(session).await?;
        for told in batch {
            let commit = passes.transaction().assert(changes(*told)?).commit();
            passes = commit.amend().perform(session).await?;
        }
        passes.publish().perform(session).await?;
    } else {
        let batch: Vec<_> = batch
            .iter()
            .copied()
            .map(instruction)
            .collect::<Result<_>>()?;
        ours.commit(stream::iter(batch)).perform(session).await?;
    }
    let mut left = replicas.cells(0).await?;
    if let Some(other) = other {
        let commit = theirs.commit(stream::iter([instruction(other)?]));
        commit.perform(session).await?;
        match other {
            (is, Some(_)) => left.insert((0, is)),
            (is, None) => left.remove(&(0, is)),
        };
    }
    for index in 0..beside {
        for (name, branch) in [("ours", ours), ("theirs", theirs)] {
            let pad = pad(format!("{name}-{index}"))?;
            branch.commit(stream::iter([pad])).perform(session).await?;
        }
    }
    for _ in 0..2 {
        for to in [first, 1 - first] {
            pull(&replicas.branches[to], &replicas.branches[1 - to]).await?;
        }
    }
    let held = [replicas.cells(0).await?, replicas.cells(1).await?];
    ensure!(
        held.iter().all(|held| *held == left),
        "{held:?}, not {left:?}: {stood:?}, {batch:?}, amended: {amended}, other: {other:?}, {beside} beside, \
         {first} first"
    );
    Ok(())
}

/// Two replicas write one value to a cell of cardinality one, each by itself,
/// and sync through replica 2: the cell held one write of both, and emptied.
fn one_value_written_apart() -> Vec<Step> {
    let mut steps = vec![
        Set(0, 0, 1),
        Pull(2, 0),
        Set(1, 0, 1),
        Pull(1, 2),
        Pull(2, 1),
    ];
    steps.extend(vec![Put(0, vec![4]); 3]);
    steps.extend([Pull(0, 2), Pull(2, 0)]);
    steps.extend(vec![Put(1, vec![5]); 9]);
    steps.push(Pull(1, 2));
    steps
}

/// Pick one is no protection: a cell keeps the value two replicas
/// wrote, and the rivals beside it.
#[dialog_common::test]
async fn it_keeps_a_value_of_cardinality_one_two_replicas_wrote() -> Result<()> {
    let peer = test_session_with_peer().await;
    run(&peer, 3, &one_value_written_apart()).await?;
    // Programs found to lose a rival value before, by their seeds.
    for seed in [625, 1021, 1116, 1142, 1764] {
        let steps = Draw(seed).program(3, 30, false, true);
        run(&peer, 3, &steps).await?;
    }
    Ok(())
}

/// Every fact `branch` holds of `entity`.
async fn facts_of<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: Entity,
) -> Result<BTreeSet<String>> {
    let claims = branch
        .claims()
        .select(Selector::new().of(entity))
        .to_owned()
        .perform(session)
        .await?;
    let facts: Vec<_> = claims.try_collect().await?;
    Ok(facts
        .into_iter()
        .map(|fact| format!("{} = {:?}", fact.the, fact.is))
        .collect())
}

/// A record and a rule saved twice, one field changed: a replica that saves
/// writes every many-valued fact again. All of both stands on every replica.
#[dialog_common::test]
async fn it_keeps_a_record_and_a_rule_saved_again() -> Result<()> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "name": { "the": "person/label", "as": "Text" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "person/name", "as": "Text" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } }
            }
        }]
    }))?;
    let rule = rule.compile()?;
    let person: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": {
            "name": { "the": "person/name", "as": "Text" },
            "tag": { "the": "person/tag", "as": "Text", "cardinality": "many" }
        }
    }))?;
    let save = |name: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        rule.clone().assert(&mut changes);
        person
            .edit("id:person".parse()?)
            .with("name", name.to_string())
            .with("tag", "friend".to_string())
            .build()?
            .assert(&mut changes);
        Ok(changes)
    };
    let (session, peer) = test_session_with_peer().await;
    // Replica 2 stands for the remote the other two sync with.
    let mut replicas = Replicas::open(&session, &peer, 3).await?;
    let steps = [
        vec![Pull(2, 0), Pull(1, 2)],
        vec![
            Pull(2, 0),
            Put(1, vec![0]),
            Put(1, vec![1]),
            Put(1, vec![2]),
        ],
        vec![Pull(1, 2), Pull(2, 1)],
    ];
    replicas.commit(0, save("Ann")?).await?;
    let installed = facts_of(&replicas.branches[0], &session, rule.this()).await?;
    assert!(!installed.is_empty(), "the rule is stored");
    for step in &steps[0] {
        replicas.step(step).await?;
    }
    replicas.commit(0, save("Anna")?).await?;
    for step in steps[1..].iter().flatten() {
        replicas.step(step).await?;
    }
    for fact in [3, 4, 5, 3, 4, 5, 3, 4, 5] {
        replicas.step(&Put(0, vec![fact])).await?;
    }
    replicas.step(&Pull(0, 2)).await?;
    replicas.close().await?;
    let saved = BTreeSet::from([
        "person/name = String(\"Anna\")".to_string(),
        "person/tag = String(\"friend\")".to_string(),
    ]);
    for branch in &replicas.branches {
        let rule = facts_of(branch, &session, rule.this()).await?;
        assert_eq!(
            rule,
            installed,
            "every fact of the rule on {}",
            branch.name()
        );
        let person = facts_of(branch, &session, "id:person".parse()?).await?;
        assert_eq!(
            person,
            saved,
            "every fact of the record on {}",
            branch.name()
        );
    }
    Ok(())
}

/// The programs above on the filesystem provider. A wasm build has no
/// filesystem: there the tests above run them on the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_holds_what_it_has_seen_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peer = filesystem_session_with_peer(root.path()).await?;
    run(&peer, 3, &nine()).await?;
    run(&peer, 3, &retracted_apart()).await?;
    for seed in 0..12 {
        run(&peer, 4, &Draw(seed).program(4, 24, false, true)).await?;
    }
    Ok(())
}

/// A fact one replica wrote once and another retracted, after a merge
/// between the two and with a dozen commits on either side of the
/// retraction: it stays gone from the replica that wrote it, by its
/// attribute, by its entity and by its value. The merge looks for what the
/// retraction covers in a tree it is still editing, where the write of the
/// fact waits in a buffer.
#[dialog_common::test]
async fn it_keeps_a_fact_gone_that_another_replica_retracted() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    for [writer, retractor] in [["a", "b"], ["b", "a"]] {
        let mut branches = Vec::new();
        for name in [writer, retractor] {
            let name = format!("{name}-{writer}-writes");
            branches.push(repository.branch(name).open().perform(&session).await?);
        }
        let name = |fact: &str| Value::String(format!("{fact:0>40}"));
        let tag = |fact: &str, changes: &mut Changes| -> Result<()> {
            let of = format!("id:{fact}").parse()?;
            changes.associate("test/fact".parse()?, of, name(fact), Pick::All);
            Ok(())
        };
        let commit = async |at: usize, changes: Changes| -> Result<()> {
            let edit = branches[at].transaction().assert(changes);
            edit.commit().publish().perform(&session).await?;
            Ok(())
        };
        // One fact a commit, with every fifth a cell of the writer's own.
        let write = async |at: usize, facts: RangeInclusive<usize>| -> Result<()> {
            for index in facts {
                let mut changes = Changes::new();
                if [5, 10, 17, 23, 28, 33, 38, 43, 48].contains(&index) {
                    changes.associate(
                        "test/cell".parse()?,
                        format!("cell:{at}").parse()?,
                        Value::String(format!("n{index}")),
                        Pick::Last,
                    );
                } else {
                    tag(&format!("n{index}"), &mut changes)?;
                }
                commit(at, changes).await?;
            }
            Ok(())
        };
        let retract = async |at: usize, fact: &str| -> Result<()> {
            let mut changes = Changes::new();
            let of = format!("id:{fact}").parse()?;
            changes.dissociate("test/fact".parse()?, of, name(fact));
            commit(at, changes).await
        };
        let pull = async |at: usize| -> Result<()> {
            let pull = branches[at].pull(Download::MinimalRanges);
            pull.from(&branches[1 - at]).perform(&session).await?;
            Ok(())
        };

        let mut first = Changes::new();
        for fact in ["first0000", "first0001", "first0002"] {
            tag(fact, &mut first)?;
        }
        commit(1, first).await?;
        pull(0).await?;
        pull(1).await?;
        write(0, 1..=12).await?;
        write(1, 13..=18).await?;
        write(0, 19..=38).await?;
        retract(1, "first0000").await?;
        pull(1).await?;
        retract(1, "n35").await?;
        write(0, 39..=50).await?;
        pull(0).await?;

        for branch in &branches {
            for selector in [
                Selector::new().the("test/fact".parse()?),
                Selector::new().of("id:n35".parse()?),
                Selector::new().is(name("n35")),
            ] {
                let claims = branch.claims().select(selector).to_owned();
                let rows: Vec<_> = claims.perform(&session).await?.try_collect().await?;
                let back = rows.iter().any(|fact| fact.of.to_string() == "id:n35");
                assert!(!back, "{writer} wrote it, and it is back");
            }
        }
    }
    Ok(())
}
