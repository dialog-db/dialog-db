//! A fact stands on every replica that has seen it until a retraction
//! that saw all its writes reaches that replica (#1384).
//!
//! A fact written again unchanged is one entry that holds both writes, so
//! what a merge takes over is a set of writes, not a value. The replicas
//! here pull each other in any order, and each is held against a model: the
//! writes it has seen, less those a retraction it has seen covers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Result, ensure};
use dialog_corpus::{Cardinality, Changes, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Download};

/// How many facts a program writes and retracts, over and over.
const FACTS: usize = 6;

/// One step of a program over several replicas, each a branch.
#[derive(Clone, Debug)]
pub(crate) enum Step {
    /// A replica asserts these facts in one commit.
    Put(usize, Vec<usize>),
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
    covered: BTreeSet<usize>,
}

impl Seen {
    /// The facts of a write no retraction covers.
    pub(crate) fn standing(&self) -> BTreeSet<usize> {
        self.writes
            .iter()
            .filter(|(_, write)| !self.covered.contains(write))
            .map(|(fact, _)| *fact)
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
    fn program(&mut self, replicas: usize, length: usize, bursts: bool) -> Vec<Step> {
        (0..length)
            .map(|_| {
                let at = self.below(replicas);
                match self.below(10) {
                    0..=4 => Pull(at, (at + 1 + self.below(replicas - 1)) % replicas),
                    5 | 6 => Retract(at, self.below(FACTS)),
                    7 if bursts => Burst(at, 12),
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
        })
    }

    async fn commit(&self, at: usize, changes: Changes) -> Result<()> {
        self.branches[at]
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(self.session)
            .await?;
        Ok(())
    }

    /// Assert `fact` in `changes`, as a write of the replica `at`.
    fn put(&mut self, at: usize, fact: usize, changes: &mut Changes) -> Result<()> {
        changes.associate(
            "test/fact".parse()?,
            format!("id:{fact}").parse()?,
            Value::String(fact.to_string()),
            Cardinality::Many,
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
            Burst(at, count) => {
                for index in 0..*count {
                    let mut changes = Changes::new();
                    changes.associate(
                        "test/pad".parse()?,
                        format!("pad:{}", self.writes).parse()?,
                        Value::String("pad".repeat(60)),
                        Cardinality::Many,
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
                        format!("id:{fact}").parse()?,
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
        let (held, standing) = (self.held(at).await?, self.seen[at].standing());
        ensure!(
            held == standing,
            "{step:?}: replica {at} holds {held:?} and should hold {standing:?}"
        );
        Ok(())
    }

    /// The facts the replica `at` answers.
    async fn held(&self, at: usize) -> Result<BTreeSet<usize>> {
        let claims = self.branches[at]
            .claims()
            .select(Selector::new().the("test/fact".parse()?))
            .to_owned()
            .perform(self.session)
            .await?;
        let facts: Vec<_> = claims.try_collect().await?;
        facts
            .into_iter()
            .map(|fact| match fact.is {
                Value::String(fact) => Ok(fact.parse()?),
                other => Err(anyhow::anyhow!("a fact of {other:?}")),
            })
            .collect()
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
        let steps = Draw(seed).program(count, length, false);
        run(&peer, count, &steps).await?;
    }
    for seed in 0..60 {
        let steps = Draw(seed).program(3 + seed as usize % 2, 24, false);
        run(&peer, 3 + seed as usize % 2, &steps).await?;
    }
    for seed in 0..6 {
        run(&peer, 3, &Draw(1000 + seed).program(3, 16, true)).await?;
    }
    Ok(())
}

/// The programs above on the filesystem provider. A wasm build has no
/// filesystem: there the three tests above run them on the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_holds_what_it_has_seen_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peer = filesystem_session_with_peer(root.path()).await?;
    run(&peer, 3, &nine()).await?;
    run(&peer, 3, &retracted_apart()).await?;
    for seed in 0..12 {
        run(&peer, 4, &Draw(seed).program(4, 24, false)).await?;
    }
    Ok(())
}
