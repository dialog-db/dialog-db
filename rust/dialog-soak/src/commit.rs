//! The commit scenario: a replica that holds only the root of a space
//! writes to facts all over it, in one commit.
//!
//! A write reads the cell it goes to first, to find what it replaces. The
//! facts of one commit do not wait for one another there, so what they need
//! is asked for together, and the round trips of a commit follow the height
//! of the tree and not the number of its facts (#1603). The number of facts
//! runs over [`WRITES`], and each does one of three things to the entities it
//! falls on: **new** asserts a fact of another attribute, **replaced** gives
//! the held fact another value, and **retracted** takes it out.
//!
//! What a cold commit reads depends on where the seams of the tree fall, so
//! each runs over [`TREES`] trees, held on their own as the merges are
//! ([`crate::merge`]):
//!
//! - **commit-new-n** adds the commits of `n` facts up: what they fetched,
//!   and their round trips;
//! - **commit-new-n#t** is the round trips over tree `t` alone.
//!
//! The commit of one fact is there to stay as it is: it has nothing to be
//! read beside.
// Measures the one-shot `.commit().publish().perform(..)` as the other
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value};
use dialog_peer::helpers::Seed;
use dialog_repository::{Branch, Download};

use crate::report::PhaseReport;
use crate::scenario::{Operator, Scenario, Site, Space, link, measured, unlink};

/// The facts the space holds, one an entity.
pub const HELD: usize = 5_000;

/// How many facts a commit writes.
pub const WRITES: [usize; 4] = [1, 10, 100, 1_000];

/// How many trees each commit is made over, each of a seed of its own.
pub const TREES: u64 = 4;

/// What the commit does to each entity it falls on.
#[derive(Debug, Clone, Copy)]
enum Change {
    New,
    Replaced,
    Retracted,
}

impl Change {
    const ALL: [Change; 3] = [Change::New, Change::Replaced, Change::Retracted];

    fn label(self) -> &'static str {
        match self {
            Change::New => "new",
            Change::Replaced => "replaced",
            Change::Retracted => "retracted",
        }
    }

    /// The commit that does this to `writes` entities, spread evenly over
    /// the held ones.
    fn over(self, writes: usize) -> Result<Changes> {
        (0..writes)
            .map(|nth| {
                let index = nth * (HELD / writes);
                Ok(match self {
                    Change::New => Instruction::Assert(
                        fact("plain/note", index, format!("{index:0>200}"))?,
                        Cardinality::Many,
                    ),
                    Change::Replaced => Instruction::Assert(
                        fact("plain/name", index, format!("new {index:0>200}"))?,
                        Cardinality::One,
                    ),
                    Change::Retracted => Instruction::Retract(held(index)?),
                })
            })
            .collect()
    }
}

fn fact(the: &str, index: usize, is: String) -> Result<Fact> {
    Ok(Fact {
        the: the.parse()?,
        of: format!("id:{index}").parse()?,
        is: Value::String(is),
    })
}

/// The held fact `index`.
fn held(index: usize) -> Result<Fact> {
    fact("plain/name", index, format!("{index:0>200}"))
}

async fn commit(branch: &Branch, operator: &Operator, changes: Changes) -> Result<()> {
    branch
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// The commit of `writes` facts that does `change`, on a cold replica over
/// the tree `tree`.
async fn commit_over(
    scenario: &Scenario,
    change: Change,
    writes: usize,
    tree: u64,
) -> Result<(PhaseReport, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    // Every tree's identities are its own seed's, whatever ran before it.
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = commit_on(&site, scenario, change, writes).await;
    site.remove();
    outcome
}

async fn commit_on(
    site: &Site,
    scenario: &Scenario,
    change: Change,
    writes: usize,
) -> Result<(PhaseReport, Space)> {
    let facts = (0..HELD)
        .map(|index| Ok(Instruction::Assert(held(index)?, Cardinality::One)))
        .collect::<Result<Changes>>()?;
    commit(&site.branch, &site.operator, facts).await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("the push should publish")?;
    let mut space = site.space()?;
    (space.entities, space.facts, space.commits) = (HELD, HELD, 1);

    link(scenario);
    let (replica, operator) = site.mount("soak-commit").await?;
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let changes = change.over(writes)?;

    let mut phases = Vec::new();
    measured("commit", &mut phases, commit(&replica, &operator, changes)).await?;
    Ok((phases.pop().context("the commit reports")?, space))
}

/// The commits, each over sites of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    for change in Change::ALL {
        for writes in WRITES {
            let mut commits = Vec::new();
            for tree in 0..TREES {
                let (commit, space) = commit_over(scenario, change, writes, tree)
                    .await
                    .with_context(|| format!("{change:?} of {writes} facts over tree {tree}"))?;
                commits.push(commit);
                spaces = spaces.and(space);
            }
            let name = format!("commit-{}-{writes}", change.label());
            phases.push(PhaseReport::sum(&name, &commits));
            for (tree, commit) in commits.iter().enumerate() {
                phases.push(commit.chain(&format!("{name}#{tree}")));
            }
        }
    }
    Ok(spaces)
}
