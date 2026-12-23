//! The layers scenario: the first operation of a cold replica over a stack
//! whose durable layers hold rules it does not use.
//!
//! The space's primary holds the facts and [`UNUSED_PRIMARY`] rules nothing
//! here reads, as a real space's does: with none, a commit of a fact takes
//! 3 or 4 round trips over one layer instead of 7. Each durable layer holds
//! [`UNUSED`] such rules, so its tree is more than its root, and the first
//! layer also holds a chain of [`CHAIN`] rules over the facts. Every
//! operation runs on a fresh replica that adopted the head by reference and
//! opened its stack, over a stack of one layer and one of three, so what the
//! layers add to it is the difference between the two:
//!
//! - **open-n** opens the stack;
//! - **stored-n**, **derived-n** and **chained-n** read a relation that is
//!   stored, one a rule away and one three rules away;
//! - **fact-n** and **rule-n** commit one fact and one rule;
//! - **sync-n** syncs a stack with an upstream, where each committed a
//!   fact to the primary and a rule to the first layer, so the sync merges
//!   both trees and pushes both.
//!
//! Each runs once fetching on demand only, as the unshaped profile does
//! elsewhere, and once fetching ahead (`stored-n-ahead`), as a replica
//! outside this harness does. The two are gated apart because a change can
//! lengthen one and shorten the other: #1315 took a stored relation over
//! three layers from 8 round trips to 5 on demand, and from 4 to 5
//! fetching ahead.
//!
//! The three reads also run where the primary holds no rules
//! (`derived-n-lean`). The rules it holds elsewhere take round trips of
//! their own, which hid one that #1315 added to a relation a rule away.
//!
//! **fact-0** commits one fact to a branch that has no layers and no stack.
//! **stored-0**, **derived-0** and **chained-0** are the three reads over the
//! same space: a primary with rules nothing reads, and no layer.
//!
//! One more read runs over no layer: **few-n** reads a relation one rule
//! away in a space of one small relation, a chain of [`FEW_CHAIN`] rules
//! over it and `n` rules nothing reads, all in the primary. Its whole tree
//! is a root and a few leaves, so where the lookup of a rule and the rule's
//! body lie in it decides whether they arrive together.
//!
//! Each phase runs over [`TREES`] trees, as where the seams of one tree fall
//! decides what it takes. `stored-n` adds them up, and `stored-n#t` is the
//! round trips over tree `t` alone, so that no tree makes up for another.
// Measures the one-shot `.commit().publish().perform(..)` as the other
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Output as _, Parameters, Term};
use dialog_repository::{Download, LayerDeclaration, LayerType, Stack};
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{Operator, Scenario, Site, Space, link, measured, unlink};

/// The durable layers a stack is made of, as many as it has. The scenario's
/// stacks have up to three; a test opens one of ten.
const LAYERS: [&str; 10] = [
    "memory:one",
    "memory:two",
    "memory:three",
    "memory:four",
    "memory:five",
    "memory:six",
    "memory:seven",
    "memory:eight",
    "memory:nine",
    "memory:ten",
];

/// How many layers the stacks have.
pub const DEPTHS: [usize; 2] = [1, 3];

/// The rules each layer holds that nothing reads.
pub const UNUSED: usize = 300;

/// The rules the primary holds that nothing reads.
pub const UNUSED_PRIMARY: usize = 200;

/// The rules of the chain, each a copy of the one before and the first of
/// the stored relation.
pub const CHAIN: usize = 3;

/// The rules nothing reads in each space with no layer.
pub const FEW: [usize; 2] = [60, 100];

/// The rules of the chain in the spaces with no layer.
pub const FEW_CHAIN: usize = 30;

/// Entities with a fact in each stored relation.
const ENTITIES: usize = 40;

/// How many trees each operation runs over, each of a seed of its own.
pub const TREES: u64 = 4;

fn concept(the: &str) -> Json {
    json!({ "with": { "name": { "the": the, "as": "text:" } } })
}

/// The rule that `to` is `from`.
fn copy(from: &str, to: &str) -> Result<DeductiveRule> {
    let variable = |name: &str| json!({ "?": { "name": name } });
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": concept(to),
        "when": [{
            "assert": concept(from),
            "where": { "this": variable("this"), "name": variable("name") }
        }]
    }))?;
    descriptor
        .compile()
        .map_err(|error| anyhow::anyhow!("the rule for {to} should compile: {error}"))
}

/// The relation `links` rules away from the stored one.
fn link_of(links: usize) -> String {
    match links {
        0 => "stuff/name".into(),
        links => format!("link-{links}/name"),
    }
}

fn text(the: &str, of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::One,
    ))
}

/// Fill `site` with a space with no layer: one relation, a chain of
/// [`FEW_CHAIN`] rules over it and `unused` rules nothing reads.
async fn fill_few(site: &Site, unused: usize) -> Result<Space> {
    let (operator, branch) = (&site.operator, &site.branch);
    let mut written = (0..ENTITIES)
        .map(|index| text("stuff/name", &format!("id:{index}"), &index.to_string()))
        .collect::<Result<Changes>>()?;
    for links in 1..=FEW_CHAIN {
        copy(&link_of(links - 1), &link_of(links))?.assert(&mut written);
    }
    for index in 0..unused {
        copy(
            &format!("source-{index}/name"),
            &format!("unrelated-{index}/name"),
        )?
        .assert(&mut written);
    }
    let stack = branch.stack().perform(operator).await?;
    commit(&stack, operator, written).await?;
    branch
        .push()
        .perform(operator)
        .await?
        .context("the push ships the branch")?;
    let mut space = site.space()?;
    (space.entities, space.facts, space.commits) = (ENTITIES, ENTITIES, 1);
    Ok(space)
}

/// Fill `site` with a space whose primary declares `depth` layers and holds
/// `unused` rules nothing reads. With no layer, the primary holds the chain.
async fn fill(site: &Site, depth: usize, unused: usize) -> Result<Space> {
    let (operator, branch) = (&site.operator, &site.branch);
    let layers = &LAYERS[..depth];
    if !layers.is_empty() {
        let mut transaction = branch.transaction();
        for layer in layers {
            transaction =
                transaction.assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch));
        }
        transaction.commit().publish().perform(operator).await?;
    }

    let mut facts = Vec::new();
    for index in 0..ENTITIES {
        for the in ["plain/name", "stuff/name"] {
            facts.push(text(the, &format!("id:{index}"), &index.to_string())?);
        }
    }
    let mut written: Changes = facts.into_iter().collect();
    for index in 0..unused {
        let name = format!("primary-{index}/name");
        copy(&format!("source-{name}"), &format!("unrelated-{name}"))?.assert(&mut written);
    }
    if layers.is_empty() {
        for links in 1..=CHAIN {
            copy(&link_of(links - 1), &link_of(links))?.assert(&mut written);
        }
    }
    for (at, layer) in layers.iter().enumerate() {
        let layer: Entity = layer.parse()?;
        for index in 0..UNUSED {
            let name = format!("{at}-{index}/name");
            copy(&format!("source-{name}"), &format!("unrelated-{name}"))?
                .at(layer.clone())
                .assert(&mut written);
        }
        if at == 0 {
            for links in 1..=CHAIN {
                copy(&link_of(links - 1), &link_of(links))?
                    .at(layer.clone())
                    .assert(&mut written);
            }
        }
    }
    let stack = branch.stack().perform(operator).await?;
    commit(&stack, operator, written).await?;
    branch
        .push()
        .perform(operator)
        .await?
        .context("the push ships the branch and its layers")?;
    let mut space = site.space()?;
    let commits = 1 + usize::from(depth > 0);
    (space.entities, space.facts, space.commits) = (ENTITIES, ENTITIES * 2, commits);
    Ok(space)
}

async fn commit(stack: &Stack, operator: &Operator, changes: Changes) -> Result<()> {
    stack
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// A fact of the primary and a rule of the first layer, both named `to`:
/// a commit that moves the layer as well as the primary.
fn moved(to: &str) -> Result<Changes> {
    let mut changes: Changes = [text(to, "id:new", "new")?].into_iter().collect();
    copy("plain/name", &format!("from-{to}"))?
        .at(LAYERS[0].parse::<Entity>()?)
        .assert(&mut changes);
    Ok(changes)
}

async fn read(stack: &Stack, operator: &Operator, the: &str) -> Result<()> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let rows = stack
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(concept(the))?,
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    anyhow::ensure!(
        rows.len() == ENTITIES,
        "{the} should answer a row an entity, saw {}",
        rows.len()
    );
    Ok(())
}

/// What a replica does once, cold, on a stack it opened.
#[derive(Debug, Clone, Copy)]
enum Operation {
    Open,
    Stored,
    Derived,
    Chained,
    Fact,
    Rule,
    Exchange,
    Few,
    /// A fact committed to the branch itself, with no stack open.
    Plain,
}

impl Operation {
    /// Every operation over layers, the one that moves the upstream last.
    const ALL: [Self; 7] = [
        Self::Open,
        Self::Stored,
        Self::Derived,
        Self::Chained,
        Self::Fact,
        Self::Rule,
        Self::Exchange,
    ];

    /// The operations that read.
    const READS: [Self; 3] = [Self::Stored, Self::Derived, Self::Chained];

    /// The operations over no layer.
    const BARE: [Self; 4] = [Self::Plain, Self::Stored, Self::Derived, Self::Chained];

    fn label(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Stored => "stored",
            Self::Derived => "derived",
            Self::Chained => "chained",
            Self::Fact | Self::Plain => "fact",
            Self::Rule => "rule",
            Self::Exchange => "sync",
            Self::Few => "few",
        }
    }

    async fn perform(self, stack: &Stack, operator: &Operator) -> Result<()> {
        match self {
            // Neither runs over an open stack: `cold` measures both.
            Self::Open | Self::Plain => Ok(()),
            Self::Stored => read(stack, operator, "plain/name").await,
            Self::Derived | Self::Few => read(stack, operator, &link_of(1)).await,
            Self::Chained => read(stack, operator, &link_of(CHAIN)).await,
            Self::Fact => {
                let fact = text("plain/name", "id:new", "new")?;
                commit(stack, operator, [fact].into_iter().collect()).await
            }
            Self::Rule => {
                let mut rule = Changes::new();
                copy("plain/name", "fresh/name")?.assert(&mut rule);
                commit(stack, operator, rule).await
            }
            Self::Exchange => {
                stack
                    .sync(Download::MinimalRanges)
                    .perform(operator)
                    .await?;
                Ok(())
            }
        }
    }
}

/// Run `operation` on a fresh replica of `site` and report it.
async fn cold(site: &Site, operation: Operation, ahead: bool) -> Result<PhaseReport> {
    let (replica, operator) = match ahead {
        true => site.mount_ahead("soak-layers").await?,
        false => site.mount("soak-layers").await?,
    };
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let mut phases = Vec::new();
    let label = operation.label();
    if let Operation::Open = operation {
        measured(label, &mut phases, async {
            replica.stack().perform(&operator).await?;
            Ok(())
        })
        .await?;
        return phases.pop().context("the phase reports");
    }
    if let Operation::Plain = operation {
        let fact: Changes = [text("plain/name", "id:new", "new")?].into_iter().collect();
        measured(label, &mut phases, async {
            replica
                .transaction()
                .integrate(fact)
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            Ok(())
        })
        .await?;
        return phases.pop().context("the phase reports");
    }
    let stack = replica.stack().perform(&operator).await?;
    if let Operation::Exchange = operation {
        // Of its own in each sync, so that none finds its change made.
        let side = |whose: &str| moved(&format!("{whose}-{ahead}/name"));
        commit(&stack, &operator, side("ours")?).await?;
        // The upstream takes in what an earlier sync pushed, so each sync
        // here meets one commit it has not seen.
        let upstream = site.branch.stack().perform(&site.operator).await?;
        upstream
            .sync(Download::MinimalRanges)
            .perform(&site.operator)
            .await?;
        commit(&upstream, &site.operator, side("theirs")?).await?;
        upstream
            .sync(Download::MinimalRanges)
            .perform(&site.operator)
            .await?;
    }
    measured(label, &mut phases, operation.perform(&stack, &operator)).await?;
    phases.pop().context("the phase reports")
}

/// What a space holds, and so which operations run over it.
#[derive(Debug, Clone, Copy)]
enum Shape {
    /// As many durable layers, over which every operation runs.
    Layers(usize),
    /// As many durable layers under a primary with no rules, over which the
    /// reads run.
    Lean(usize),
    /// What the layers' primary holds and no layer, over which the reads and
    /// one commit run.
    Bare,
    /// No layer and as many rules nothing reads, over which one read runs.
    Few(usize),
}

/// Every operation over a space of `shape` in the tree `tree`, in the order
/// of the phases.
async fn operations(
    scenario: &Scenario,
    shape: Shape,
    tree: u64,
) -> Result<(Vec<PhaseReport>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = async {
        let (space, operations, name) = match shape {
            Shape::Layers(depth) => (
                fill(&site, depth, UNUSED_PRIMARY).await?,
                Operation::ALL.as_slice(),
                depth.to_string(),
            ),
            Shape::Lean(depth) => (
                fill(&site, depth, 0).await?,
                Operation::READS.as_slice(),
                format!("{depth}-lean"),
            ),
            Shape::Bare => (
                fill(&site, 0, UNUSED_PRIMARY).await?,
                Operation::BARE.as_slice(),
                "0".to_string(),
            ),
            Shape::Few(unused) => (
                fill_few(&site, unused).await?,
                [Operation::Few].as_slice(),
                unused.to_string(),
            ),
        };
        link(scenario);
        let mut reports = Vec::new();
        for &operation in operations {
            for ahead in [false, true] {
                let mut report = cold(&site, operation, ahead)
                    .await
                    .with_context(|| format!("{operation:?} over {shape:?}, tree {tree}"))?;
                let ahead = if ahead { "-ahead" } else { "" };
                report.name = format!("{}-{name}{ahead}", report.name);
                reports.push(report);
            }
        }
        Ok((reports, space))
    }
    .await;
    site.remove();
    outcome
}

/// The layers' phases, each over sites of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    let layers = DEPTHS.into_iter().map(Shape::Layers);
    let few = FEW.into_iter().map(Shape::Few);
    let lean = DEPTHS.into_iter().map(Shape::Lean);
    for shape in layers.chain([Shape::Bare]).chain(few).chain(lean) {
        let mut trees = Vec::new();
        for tree in 0..TREES {
            let (reports, space) = operations(scenario, shape, tree).await?;
            trees.push(reports);
            spaces = spaces.and(space);
        }
        for at in 0..trees[0].len() {
            let runs: Vec<PhaseReport> = trees.iter().map(|tree| tree[at].clone()).collect();
            let name = &runs[0].name;
            phases.push(PhaseReport::sum(name, &runs));
            for (tree, run) in runs.iter().enumerate() {
                phases.push(run.chain(&format!("{name}#{tree}")));
            }
        }
    }
    Ok(spaces)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenario::{DEFAULT_SEED, Kind};

    /// Opening a stack reads its layers together (#1349): the primary's root
    /// and the leaf of its pointers, then every layer's root, then the block
    /// under each. So it takes four round trips however many layers there
    /// are, and fetches two blocks a layer beside the primary's two.
    #[tokio::test(start_paused = true)]
    async fn it_opens_a_stack_in_the_same_round_trips_whatever_its_layers() -> Result<()> {
        let scenario = Scenario {
            kind: Kind::Layers,
            entities: 0,
            commits: 0,
            members: 0,
            network: None,
            network_label: "none".into(),
            vault_dir: std::env::temp_dir().join("dialog-soak-open-layers"),
            seed: DEFAULT_SEED,
        };
        for depth in [1, 3, 10] {
            let seed = Seed::new(scenario.seed);
            let _entropy = seed.entropy();
            unlink();
            let site = Site::create(&scenario, seed).await?;
            fill(&site, depth, UNUSED_PRIMARY).await?;
            link(&scenario);
            for ahead in [false, true] {
                let opened = cold(&site, Operation::Open, ahead).await?;
                assert_eq!(
                    (opened.round_trips, opened.traffic.requests),
                    (Some(4), 2 + 2 * depth as u64),
                    "{depth} layers, fetching ahead: {ahead}"
                );
            }
            unlink();
            site.remove();
        }
        Ok(())
    }
}
