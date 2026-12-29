//! A merge of two revisions of a durable layer reads what the two sides do
//! not share, and leaves the tree and the context that reading the whole of
//! the other side leaves.
//!
//! The merges compared are those of [`integrate`], which a layer's merge
//! and a branch's pull both go through. The sides are branches of one
//! repository, whose commits and merges are those of a layer.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash;
use dialog_corpus::history::{Context, ContextCache, Origin};
use dialog_corpus::merge::unacquainted;
use dialog_corpus::{
    AttributeKey, AttributeKeyPart, Cardinality, Changes, Fact, Index, Instruction, Key,
    KeyViewConstruct, KeyViewMut as _, Relation, Selector, State, Value,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_peer::helpers::Seed;
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::TryStreamExt as _;

use super::merge_history_tests::Choices;
#[cfg(not(target_arch = "wasm32"))]
use super::merge_history_tests::seeded_on_the_filesystem;
use crate::helpers::{Failing, Fault, reachable_blocks};
use crate::repository::branch::twin::Doubted;
use crate::stack::durable::{MintEnv, context_of, integrate_difference};
use crate::{Branch, CommitError, Download, Integrated, RepositoryExt as _, TreeEnv, erased};
use crate::{integrate, persist};

/// How many facts the sides hold in common before they part: enough for a
/// tree of several levels.
const SHARED: usize = 400;

/// How many steps a run takes.
const STEPS: usize = 24;

/// How many entities the facts written are of: few, so that sides that do
/// not know of each other write the same fact, and values for one another's.
const WRITTEN: usize = 12;

/// A tree with the causal context of the revision it is of.
#[derive(Clone)]
struct Side {
    tree: Index,
    context: Arc<Context>,
}

fn fact(of: usize, is: &str) -> Result<Fact> {
    Ok(Fact {
        the: "plain/name".parse()?,
        of: format!("id:{of}").parse()?,
        is: Value::String(format!("{is:0>120}")),
    })
}

/// `theirs` merged into `ours`: from the empty tree, which reads the whole
/// of `theirs`, or as a layer is merged.
async fn merged<Env: TreeEnv>(
    subject: &Subject,
    ours: &Side,
    theirs: &Side,
    whole: bool,
    env: &Env,
) -> Result<Integrated> {
    let archive = ArchiveScope::new(subject.clone());
    let store = erased(env);
    if !whole {
        let ours = (ours.tree.clone(), &ours.context);
        let theirs = (&theirs.tree, &*theirs.context);
        return Ok({
            let doubted = Doubted::default();
            integrate_difference(subject, ours, theirs, &doubted, archive, store).await?
        });
    }
    Ok(integrate::<CommitError>(
        (
            Some(&Index::empty_in(subject.clone())),
            &theirs.tree,
            ours.tree.clone(),
        ),
        ours.context.clone(),
        false,
        Doubted::default(),
        archive,
        store,
    )
    .await?)
}

/// What a run compared, so that it fails if it stops comparing the merges
/// it is for.
#[derive(Debug, Default)]
struct Census {
    merges: usize,
    /// Those where the other side holds a fact this one held and does not
    /// any more.
    withdrawn: usize,
    /// Those where both sides hold a fact each of them wrote.
    twice: usize,
    /// Those that read a block whole reading reads and this one does not.
    spared: usize,
}

/// The sides of one run and what is known of each.
struct Sides<'a, S: PeerSpace> {
    branches: Vec<Branch>,
    /// The facts each side ever held, by the entity and the value.
    held: Vec<BTreeSet<(String, String)>>,
    /// The facts each side wrote itself.
    wrote: Vec<BTreeSet<(String, String)>>,
    subject: Subject,
    operator: &'a Peer<S, Session>,
}

impl<S: PeerSpace> Sides<'_, S> {
    /// The facts the side numbered `at` holds.
    async fn facts(&self, at: usize) -> Result<BTreeSet<(String, String)>> {
        let facts = self.branches[at]
            .claims()
            .select(Selector::new().the("plain/name".parse()?))
            .to_owned()
            .perform(self.operator)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        Ok(facts
            .iter()
            .map(|fact| (fact.of.to_string(), format!("{:?}", fact.is)))
            .collect())
    }

    /// The side numbered `at` as a merge takes it.
    async fn side(&self, at: usize) -> Result<Side> {
        let revision = self.branches[at].revision().context("a head")?;
        let contexts = ContextCache::default();
        let store = erased(self.operator);
        Ok(Side {
            tree: Index::at(
                self.subject.clone(),
                Blake3Hash::from(*revision.tree.hash()),
            ),
            context: context_of(&revision, &contexts, &self.subject, store)
                .await?
                .context,
        })
    }

    async fn commit(&mut self, at: usize, write: Instruction) -> Result<()> {
        let written = matches!(write, Instruction::Assert(..));
        self.branches[at]
            .transaction()
            .integrate(Changes::from_iter([write]))
            .commit()
            .publish()
            .perform(self.operator)
            .await?;
        self.branches[at].refresh(self.operator).await?;
        let facts = self.facts(at).await?;
        if written {
            let new = facts.difference(&self.held[at]).cloned();
            self.wrote[at].extend(new);
        }
        self.held[at].extend(facts);
        Ok(())
    }

    async fn pull(&mut self, at: usize, from: usize) -> Result<()> {
        self.branches[at]
            .pull(Download::MinimalRanges)
            .from(&self.branches[from])
            .perform(self.operator)
            .await?;
        self.branches[at].refresh(self.operator).await?;
        let facts = self.facts(at).await?;
        self.held[at].extend(facts);
        Ok(())
    }

    /// Merge the side `from` into the side `at` in every way, where neither
    /// has seen the other, and expect one tree and one context: reading the
    /// whole of `from`; reading what the sides do not share; and the same
    /// where half of the blocks of `at`, as `choices` has it, are not held.
    async fn compare(
        &self,
        (at, from): (usize, usize),
        choices: &mut Choices,
        census: &mut Census,
    ) -> Result<()> {
        let (ours, theirs) = (self.side(at).await?, self.side(from).await?);
        let heads = [at, from].map(|side| self.branches[side].revision());
        let [Some(own), Some(other)] = heads else {
            return Ok(());
        };
        if ours.context.observes(&other.version())
            || theirs.context.observes(&own.version())
            || unacquainted(&ours.context, &theirs.context)
        {
            return Ok(());
        }
        let env = Failing::new(self.operator.clone());
        let whole = merged(&self.subject, &ours, &theirs, true, &env).await?;
        let read = env.asked();

        let env = Failing::new(self.operator.clone());
        let blocks = reachable_blocks(
            self.operator,
            self.subject.did(),
            [ours.tree.root().clone()],
        )
        .await?;
        let mut unheld: Vec<_> = blocks.into_iter().collect();
        unheld.sort();
        unheld.retain(|_| choices.below(2) == 0);
        for hold in ["whole", "by half"] {
            let layer = merged(&self.subject, &ours, &theirs, false, &env).await?;
            assert_eq!(
                layer.merged.root(),
                whole.merged.root(),
                "{from} into {at}, held {hold}: the tree"
            );
            assert_eq!(
                layer.context, whole.context,
                "{from} into {at}, held {hold}: the context"
            );
            if hold == "whole" {
                census.spared += usize::from(!read.is_subset(&env.asked()));
                for block in &unheld {
                    env.fault(block.clone(), Fault::Unheld);
                }
            }
        }

        let (mine, others) = (self.facts(at).await?, self.facts(from).await?);
        let withdrawn = |fact| self.held[at].contains(fact) && !mine.contains(fact);
        let twice = |fact| {
            mine.contains(fact) && self.wrote[at].contains(fact) && self.wrote[from].contains(fact)
        };
        census.merges += 1;
        census.withdrawn += usize::from(others.iter().any(withdrawn));
        census.twice += usize::from(others.iter().any(twice));
        Ok(())
    }

    /// Merge all the sides one into the next, in every order, both ways.
    async fn every_order(&self) -> Result<()> {
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let mut roots = Vec::new();
            for whole in [true, false] {
                let mut into = self.side(order[0]).await?;
                for from in &order[1..] {
                    let from = self.side(*from).await?;
                    let mut next =
                        merged(&self.subject, &into, &from, whole, self.operator).await?;
                    persist(&self.subject, &mut next.delta, self.operator).await?;
                    into = Side {
                        tree: next.merged,
                        context: Arc::new(next.context),
                    };
                }
                roots.push((into.tree.root().clone(), into.context));
            }
            assert_eq!(roots[0], roots[1], "merged in the order {order:?}");
        }
        Ok(())
    }
}

/// One run: three sides part from [`SHARED`] facts and then, as `seed`
/// chooses, write, write over, retract and pull. After each step the side
/// that moved is compared with each other one, merged either way.
async fn run<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    census: &mut Census,
) -> Result<()> {
    let mut choices = Choices(seed.value());
    let repository = profile
        .space(seed.name("layer-merge-reads"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(operator)
        .await?;
    let mut branches = Vec::new();
    for name in ["a", "b", "c"] {
        branches.push(repository.branch(name).open().perform(operator).await?);
    }
    let mut sides = Sides {
        branches,
        held: vec![BTreeSet::new(); 3],
        wrote: vec![BTreeSet::new(); 3],
        subject: Subject::from(repository.did()),
        operator,
    };
    let shared = (0..SHARED)
        .map(|at| Ok(Instruction::Assert(fact(at, "shared")?, Cardinality::One)))
        .collect::<Result<Changes>>()?;
    sides.branches[0]
        .transaction()
        .integrate(shared)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    sides.branches[0].refresh(operator).await?;
    sides.held[0] = sides.facts(0).await?;
    for at in [1, 2] {
        sides.pull(at, 0).await?;
    }

    for _ in 0..STEPS {
        let at = choices.below(3);
        // Among the facts all hold, or beside them.
        let of = choices.below(WRITTEN) * (SHARED / 6);
        let is = ["shared", "one", "two"][choices.below(3)];
        match choices.below(8) {
            0..=3 => {
                let cardinality = [Cardinality::One, Cardinality::Many][choices.below(2)];
                let write = Instruction::Assert(fact(of, is)?, cardinality);
                sides.commit(at, write).await?;
            }
            4..=5 => {
                sides
                    .commit(at, Instruction::Retract(fact(of, is)?))
                    .await?
            }
            _ => {
                let from = (at + 1 + choices.below(2)) % 3;
                sides.pull(at, from).await?;
            }
        }
        for other in (0..3).filter(|other| *other != at) {
            sides.compare((at, other), &mut choices, census).await?;
            sides.compare((other, at), &mut choices, census).await?;
        }
    }
    sides.every_order().await
}

impl Census {
    /// Fail unless each kind of merge was compared.
    fn holds(&self) {
        assert!(
            self.merges > 0 && self.withdrawn > 0 && self.twice > 0 && self.spared > 0,
            "the runs compare every kind of merge: {self:?}"
        );
    }
}

#[dialog_common::test]
async fn it_merges_to_the_tree_that_reading_the_whole_side_gives() -> Result<()> {
    let mut census = Census::default();
    for value in 0..4 {
        let seed = Seed::new(1578 + value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        run(&seed, &operator, &profile, &mut census).await?;
    }
    census.holds();
    Ok(())
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_merges_to_the_tree_that_reading_the_whole_side_gives` pins the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_to_the_tree_that_reading_the_whole_side_gives_on_the_filesystem() -> Result<()> {
    let mut census = Census::default();
    for value in 0..2 {
        let seed = Seed::new(1578 + value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        run(&seed, &operator, &profile, &mut census).await?;
    }
    census.holds();
    Ok(())
}

/// `side` as a head whose writer left out that it has seen `origin`.
fn silent(side: &Side, origin: &Origin) -> Side {
    let context: Context = side
        .context
        .iter()
        .filter(|(seen, _)| *seen != origin)
        .map(|(seen, watermark)| (*seen, *watermark))
        .collect();
    Side {
        tree: side.tree.clone(),
        context: Arc::new(context),
    }
}

/// A tree may hold a revision its head does not say it has seen, as a peer
/// may sign any context. Merged with that revision, both ways to read it
/// leave the head having seen it, and a fact retracted after that stays
/// retracted when the same writer's next commit is merged.
#[dialog_common::test]
async fn it_merges_a_head_that_says_too_little() -> Result<()> {
    let seed = Seed::new(2015);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("says-too-little"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    let mut branches = Vec::new();
    for name in ["a", "b"] {
        branches.push(repository.branch(name).open().perform(&operator).await?);
    }
    let mut sides = Sides {
        branches,
        held: vec![BTreeSet::new(); 2],
        wrote: vec![BTreeSet::new(); 2],
        subject: Subject::from(repository.did()),
        operator: &operator,
    };
    let assert =
        |of, is| Ok::<_, anyhow::Error>(Instruction::Assert(fact(of, is)?, Cardinality::One));
    sides.commit(1, assert(1, "theirs")?).await?;
    sides.commit(0, assert(2, "ours")?).await?;
    sides.pull(0, 1).await?;
    let writer = sides.branches[1].revision().context("a head")?.version();
    let theirs = sides.side(1).await?;
    let liar = silent(&sides.side(0).await?, &writer.origin);
    assert!(!liar.context.observes(&writer));

    // This replica retracts what `writer` wrote, on the merge of the two.
    sides
        .commit(0, Instruction::Retract(fact(1, "theirs")?))
        .await?;
    let retracted = sides.side(0).await?;
    let own = sides.branches[0].revision().context("a head")?.version();
    // The writer goes on, not having seen that.
    sides.commit(1, assert(3, "more")?).await?;
    let next = sides.side(1).await?;

    let mut found = Vec::new();
    for whole in [true, false] {
        let first = merged(&sides.subject, &liar, &theirs, whole, &operator).await?;
        let seen = first.context.observes(&writer);
        let mut context = first.context;
        context.record(own);
        let ours = Side {
            tree: retracted.tree.clone(),
            context: Arc::new(context),
        };
        let mut second = merged(&sides.subject, &ours, &next, whole, &operator).await?;
        persist(&sides.subject, &mut second.delta, &operator).await?;
        found.push((whole, seen, second.merged.root().clone(), second.context));
    }
    let [
        (_, seen_whole, tree_whole, context_whole),
        (_, seen, tree, context),
    ] = &found[..]
    else {
        unreachable!("two ways to read");
    };
    assert!(seen_whole, "reading the whole side sees the writer");
    assert!(seen, "reading the difference sees the writer");
    assert_eq!(tree_whole, tree, "the retracted fact stays retracted");
    assert_eq!(context_whole, context, "both heads have seen the same");
    Ok(())
}

/// How many facts of `plain/name` the tree of `side` holds.
async fn names(side: &Side, env: &impl TreeEnv) -> Result<usize> {
    let the: Relation = "plain/name".parse()?;
    let of = |key: AttributeKey<Key>| key.set_attribute(AttributeKeyPart::from(&the)).into_key();
    let range = of(KeyViewConstruct::min())..=of(KeyViewConstruct::max());
    let store = erased(env);
    let entries: Vec<_> = side.tree.stream_range(range, &store).try_collect().await?;
    let stands = entries.iter().filter(|entry| entry.value != State::Removed);
    Ok(stands.count())
}

/// `theirs` merged into `ours` as a layer is merged, and kept.
async fn joined(
    subject: &Subject,
    ours: &Side,
    theirs: &Side,
    env: &(impl TreeEnv + MintEnv),
) -> Result<Side> {
    let mut next = merged(subject, ours, theirs, false, env).await?;
    persist(subject, &mut next.delta, env).await?;
    Ok(Side {
        tree: next.merged,
        context: Arc::new(next.context),
    })
}

/// Two sides may both come from a head that left a writer out, so neither
/// says that it has seen it. A fact of that writer one of them retracted
/// comes back with the merge of the two, as the other still holds it, and by
/// that the merge knows, and has seen the writer. Retracted again it stays
/// away, from the other side as from the writer.
#[dialog_common::test]
async fn it_sees_a_writer_both_sides_left_out() -> Result<()> {
    let seed = Seed::new(1655);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("both-left-out"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    let mut branches = Vec::new();
    for name in ["ours", "writer", "third"] {
        branches.push(repository.branch(name).open().perform(&operator).await?);
    }
    let mut sides = Sides {
        branches,
        held: vec![BTreeSet::new(); 3],
        wrote: vec![BTreeSet::new(); 3],
        subject: Subject::from(repository.did()),
        operator: &operator,
    };
    let assert =
        |of, is| Ok::<_, anyhow::Error>(Instruction::Assert(fact(of, is)?, Cardinality::One));
    let retract = || Ok::<_, anyhow::Error>(Instruction::Retract(fact(1, "theirs")?));
    sides.commit(1, assert(1, "theirs")?).await?;
    let writer = sides.branches[1].revision().context("a head")?.version();
    // The third side has seen the writer and takes the fact back.
    sides.pull(2, 1).await?;
    sides.commit(2, retract()?).await?;

    // So does ours, and then a side that knows no more: both leave it out.
    sides.commit(0, assert(2, "ours")?).await?;
    sides.pull(0, 1).await?;
    let sibling = silent(&sides.side(0).await?, &writer.origin);
    sides.commit(0, retract()?).await?;
    let ours = silent(&sides.side(0).await?, &writer.origin);
    let subject = sides.subject.clone();
    let both = joined(&subject, &ours, &sibling, &operator).await?;
    assert_eq!(names(&both, &operator).await?, 2, "the fact comes back");
    assert!(both.context.observes(&writer), "the merge sees the writer");

    // Retracted again, it stays away: from the side that still holds it, and
    // when the writer goes on, not having seen a retraction.
    let again = joined(&subject, &both, &sides.side(2).await?, &operator).await?;
    assert_eq!(names(&again, &operator).await?, 1, "it is retracted again");
    let again = joined(&subject, &again, &sibling, &operator).await?;
    assert_eq!(names(&again, &operator).await?, 1, "the side holding it");
    sides.commit(1, assert(3, "more")?).await?;
    let last = joined(&subject, &again, &sides.side(1).await?, &operator).await?;
    assert_eq!(names(&last, &operator).await?, 2, "the writer going on");
    Ok(())
}
