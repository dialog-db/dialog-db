//! The merge scenario: a replica that holds only the root merges a change
//! of its own with one from upstream, and pushes the result.
//!
//! What a cold merge reads one block after another depends on where the
//! tree's seams and the changed facts fall, so one change to the merge can
//! save round trips over one tree and cost them over another. #1323 did:
//! over 2,000 facts it took some trees from 8 to 4 and others from 8 to
//! 13, and the sum over all of them hardly moved. So each size runs over
//! [`TREES`] trees and every tree is held on its own:
//!
//! - **merge-n** adds the merges up: what they fetched, and their round
//!   trips;
//! - **merge-n#t** is the round trips of the merge over tree `t` alone;
//! - **push-n** adds up the pushes that follow the merges.
//!
//! The sizes are [`SIZES`], with one held fact overwritten on each side.
//! Two facts of new entities named alike would land beside each other, and
//! a merge of those does not show what #1323 cost. Two merges change the
//! tree otherwise, one fact a side: **new-1000** adds facts of new entities
//! anywhere in the tree, and **deleted-2000** retracts held ones. Two merges
//! of more facts follow: **theirs-many** has upstream overwrite 100 of 5,000 facts
//! in one commit, and **both-many** has each side overwrite 200 of 2,000,
//! so that many paths are read at once and the comparison of the two trees
//! itself is held.
//!
//! A replica gets its state as an application's does: it adopts the head
//! by reference, commits (which reads the path to what it writes), and
//! only then does upstream move. The pull that merges is the measured
//! phase.
// Measures the one-shot `.commit().publish().perform(..)` as the other
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value};
use dialog_peer::helpers::Seed;
use dialog_repository::{Branch, Download};

use crate::report::PhaseReport;
use crate::scenario::{Operator, Scenario, Site, Space, link, measured, unlink};

/// The facts both sides hold before they part.
pub const SIZES: [usize; 4] = [300, 1_000, 2_000, 5_000];

/// How many trees each size is merged over, each of a seed of its own.
pub const TREES: u64 = 8;

/// What a side does with each fact it changes.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// Gives a held fact another value.
    Overwrite,
    /// Asserts a fact of a new entity, whose name sorts beside a held one.
    Insert,
    /// Retracts a held fact.
    Delete,
}

/// One merge: what both sides hold, and how many facts each changes.
#[derive(Debug, Clone)]
struct Case {
    name: String,
    change: Change,
    held: usize,
    ours: usize,
    theirs: usize,
}

impl Case {
    /// Every merge of the scenario, in the order of its phases.
    fn all() -> Vec<Case> {
        let case = |name: &str, held, ours, theirs| Case {
            name: name.into(),
            change: Change::Overwrite,
            held,
            ours,
            theirs,
        };
        SIZES
            .iter()
            .map(|held| case(&held.to_string(), *held, 1, 1))
            .chain([
                Case {
                    change: Change::Insert,
                    ..case("new-1000", 1_000, 1, 1)
                },
                Case {
                    change: Change::Delete,
                    ..case("deleted-2000", 2_000, 1, 1)
                },
                case("theirs-many", 5_000, 1, 100),
                case("both-many", 2_000, 200, 200),
            ])
            .collect()
    }
}

/// `plain/name` of the entity `of`.
fn name(of: String, is: String) -> Result<Fact> {
    Ok(Fact {
        the: "plain/name".parse()?,
        of: of.parse()?,
        is: Value::String(is),
    })
}

/// The held fact `index`.
fn held(index: usize) -> Result<Fact> {
    name(format!("id:{index}"), format!("{index:0>400}"))
}

/// Which of `size` held facts the write `whose` falls on: anywhere in
/// the tree, and always there under one seed.
fn place(seed: &Seed, whose: &str, size: usize) -> usize {
    let bytes = seed.bytes(whose);
    let drawn = u64::from_le_bytes(*bytes.first_chunk().expect("a seed derives 32 bytes"));
    (drawn % size as u64) as usize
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

/// Merge `case` on a cold replica over the tree `tree`, and push. Reports
/// the merge and the push.
async fn merge_over(
    scenario: &Scenario,
    case: &Case,
    tree: u64,
) -> Result<(PhaseReport, PhaseReport, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    // Every tree's identities are its own seed's, whatever ran before it.
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = merge_on(&site, scenario, case).await;
    site.remove();
    outcome
}

/// The commit in which `whose` side changes `count` facts of `case`.
fn change(seed: &Seed, whose: &str, count: usize, case: &Case) -> Result<Changes> {
    (0..count)
        .map(|nth| {
            let write = format!("{whose}-{nth}");
            let at = place(seed, &write, case.held);
            let one = Cardinality::One;
            Ok(match case.change {
                Change::Overwrite => Instruction::Assert(name(format!("id:{at}"), write)?, one),
                Change::Insert => {
                    Instruction::Assert(name(format!("id:{at}-{write}"), write)?, one)
                }
                Change::Delete => Instruction::Retract(held(at)?),
            })
        })
        .collect()
}

async fn merge_on(
    site: &Site,
    scenario: &Scenario,
    case: &Case,
) -> Result<(PhaseReport, PhaseReport, Space)> {
    let held = (0..case.held)
        .map(|index| Ok(Instruction::Assert(held(index)?, Cardinality::One)))
        .collect::<Result<Changes>>()?;
    commit(&site.branch, &site.operator, held).await?;
    push(&site.branch, &site.operator).await?;
    let mut space = site.space()?;
    (space.entities, space.facts, space.commits) = (case.held, case.held, 1);

    link(scenario);
    let (replica, operator) = site.mount("soak-merge").await?;
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let ours = change(&site.seed, "ours", case.ours, case)?;
    commit(&replica, &operator, ours).await?;
    let theirs = change(&site.seed, "theirs", case.theirs, case)?;
    commit(&site.branch, &site.operator, theirs).await?;
    push(&site.branch, &site.operator).await?;

    let mut phases = Vec::new();
    let merged = measured("merge", &mut phases, async {
        replica
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?
            .context("the pull merges")
    })
    .await?;
    anyhow::ensure!(
        Some(merged) != site.branch.revision(),
        "the pull should merge, not adopt the upstream head"
    );
    measured("push", &mut phases, push(&replica, &operator)).await?;
    let push = phases.pop().context("the push reports")?;
    let merge = phases.pop().context("the merge reports")?;
    Ok((merge, push, space))
}

async fn push(branch: &Branch, operator: &Operator) -> Result<()> {
    branch
        .push()
        .perform(operator)
        .await?
        .context("the push should publish")?;
    Ok(())
}

/// The merge's phases, each over sites of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    for case in Case::all() {
        let (mut merges, mut pushes) = (Vec::new(), Vec::new());
        for tree in 0..TREES {
            let (merge, push, space) = merge_over(scenario, &case, tree)
                .await
                .with_context(|| format!("{case:?} over tree {tree}"))?;
            merges.push(merge);
            pushes.push(push);
            spaces = spaces.and(space);
        }
        let name = &case.name;
        phases.push(PhaseReport::sum(&format!("merge-{name}"), &merges));
        for (tree, merge) in merges.iter().enumerate() {
            phases.push(merge.chain(&format!("merge-{name}#{tree}")));
        }
        phases.push(PhaseReport::sum(&format!("push-{name}"), &pushes));
    }
    Ok(spaces)
}
