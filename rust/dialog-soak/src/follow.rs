//! The follow scenario: the second thing a cold replica does, after a first
//! that fetched some of what the second needs.
//!
//! A replica reads and then writes. What a read leaves behind decides what
//! the write after it waits for, so a change can make a cold read cheaper and
//! the write after it dearer, in sum too: #1315 as first reviewed took a read
//! and a commit over three layers of 400 rules from 4 and 4 round trips to 1
//! and 10, and no scenario that measures one operation alone saw it.
//!
//! Each pair runs on a fresh replica that adopted the head by reference and
//! opened its stack:
//!
//! - **read-fact** reads a stored relation and commits a fact;
//! - **poll-fact** settles a live query of it for the first time and commits
//!   a fact;
//! - **read-rule** reads it and commits a rule;
//! - **fact-fact** commits a fact and then another, with no read.
//!
//! `read-fact-l-r` runs over `l` durable layers ([`DEPTHS`]), where the
//! primary and each layer hold `r` rules nothing reads ([`UNUSED`]), once
//! fetching on demand and once ahead (`-ahead`). The phase is the two
//! operations together. `read-fact-l-r:second` is the round trips of the
//! second alone, and what the first took is the difference.
//!
//! Each phase adds up [`TREES`] trees, and `#t` after its name is the round
//! trips over tree `t` alone, as in [`layers`](crate::layers).

use anyhow::{Context as _, Result};
use dialog_corpus::{Changes, Statement as _};
use dialog_peer::helpers::Seed;
use dialog_query::{ConceptQuery, Parameters, Term};
use dialog_repository::{Download, Stack};

use crate::layers::{ENTITIES, commit, concept, copy, fill, read, text};
use crate::report::PhaseReport;
use crate::scenario::{Operator, Scenario, Site, Space, link, measured, unlink};

/// How many durable layers the stacks have.
pub const DEPTHS: [usize; 3] = [0, 1, 3];

/// The rules nothing reads that the primary and each layer hold.
pub const UNUSED: [usize; 3] = [0, 30, 400];

/// How many trees each pair runs over, each of a seed of its own.
pub const TREES: u64 = 4;

/// The stored relation the reads read and the commits write.
const STORED: &str = "plain/name";

/// One of the two things a replica does.
#[derive(Debug, Clone, Copy)]
enum Operation {
    Read,
    Poll,
    /// A fact about the entity of this name.
    Fact(&'static str),
    Rule,
}

impl Operation {
    async fn perform(self, stack: &Stack, operator: &Operator) -> Result<()> {
        match self {
            Self::Read => read(stack, operator, STORED).await,
            Self::Poll => poll(stack, operator).await,
            Self::Fact(of) => {
                let fact = text(STORED, of, "new")?;
                commit(stack, operator, [fact].into_iter().collect()).await
            }
            Self::Rule => {
                let mut rule = Changes::new();
                copy(STORED, "fresh/name")?.assert(&mut rule);
                commit(stack, operator, rule).await
            }
        }
    }
}

/// The pairs, by the names of their phases.
const PAIRS: [(&str, [Operation; 2]); 4] = [
    ("read-fact", [Operation::Read, Operation::Fact("id:new")]),
    ("poll-fact", [Operation::Poll, Operation::Fact("id:new")]),
    ("read-rule", [Operation::Read, Operation::Rule]),
    (
        "fact-fact",
        [Operation::Fact("id:new"), Operation::Fact("id:other")],
    ),
];

/// Settle a live query of the stored relation for the first time.
async fn poll(stack: &Stack, operator: &Operator) -> Result<()> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let mut reader = stack.subscribe(ConceptQuery {
        predicate: serde_json::from_value(concept(STORED))?,
        terms,
    });
    stack.settle(operator).await?;
    let rows: usize = (reader.poll().iter())
        .map(|delta| delta.asserted.len())
        .sum();
    anyhow::ensure!(
        rows == ENTITIES,
        "the first poll should see a row an entity, saw {rows}"
    );
    Ok(())
}

/// Run `pair` on a fresh replica of `site`, and report the two together and
/// the second alone.
async fn cold(site: &Site, pair: [Operation; 2], ahead: bool) -> Result<[PhaseReport; 2]> {
    let (replica, operator) = match ahead {
        true => site.mount_ahead("soak-follow").await?,
        false => site.mount("soak-follow").await?,
    };
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let stack = replica.stack().perform(&operator).await?;
    let mut runs = Vec::new();
    for operation in pair {
        measured("operation", &mut runs, operation.perform(&stack, &operator))
            .await
            .with_context(|| format!("{operation:?}"))?;
    }
    let both = PhaseReport::sum("both", &runs);
    let second = runs.pop().context("the second operation reports")?;
    Ok([both, second])
}

/// Every pair over one tree, in the order of the phases.
async fn pairs(
    scenario: &Scenario,
    (depth, unused): (usize, usize),
    tree: u64,
) -> Result<(Vec<(String, [PhaseReport; 2])>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = async {
        let space = fill(&site, depth, unused, unused).await?;
        link(scenario);
        let mut reports = Vec::new();
        for (label, pair) in PAIRS {
            for (ahead, suffix) in [(false, ""), (true, "-ahead")] {
                let name = format!("{label}-{depth}-{unused}{suffix}");
                let runs = cold(&site, pair, ahead)
                    .await
                    .with_context(|| format!("{name}, tree {tree}"))?;
                reports.push((name, runs));
            }
        }
        Ok((reports, space))
    }
    .await;
    site.remove();
    outcome
}

/// The scenario's phases, over sites of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    for shape in DEPTHS
        .into_iter()
        .flat_map(|depth| UNUSED.map(|unused| (depth, unused)))
    {
        let mut trees = Vec::new();
        for tree in 0..TREES {
            let (reports, space) = pairs(scenario, shape, tree).await?;
            trees.push(reports);
            spaces = spaces.and(space);
        }
        for at in 0..trees[0].len() {
            let name = &trees[0][at].0;
            let [both, second] = [0, 1].map(|which| {
                let runs = trees.iter().map(|tree| tree[at].1[which].clone());
                runs.collect::<Vec<PhaseReport>>()
            });
            phases.push(PhaseReport::sum(name, &both));
            // What the second fetched is in the sum of both.
            let alone = format!("{name}:second");
            phases.push(PhaseReport::sum(&alone, &second).chain(&alone));
            for (name, runs) in [(name, &both), (&alone, &second)] {
                for (tree, run) in runs.iter().enumerate() {
                    phases.push(run.chain(&format!("{name}#{tree}")));
                }
            }
        }
    }
    Ok(spaces)
}
