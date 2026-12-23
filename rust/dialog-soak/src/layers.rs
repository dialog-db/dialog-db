//! The layers scenario: the first operation of a cold replica over a stack
//! whose durable layers hold rules it does not use.
//!
//! The space's primary holds the facts. Each durable layer holds
//! [`UNUSED`] rules nothing here reads, so its tree is more than its root,
//! and the first layer also holds a chain of [`CHAIN`] rules over the
//! facts. Every operation runs on a fresh replica that adopted the head by
//! reference and opened its stack, over a stack of one layer and one of
//! three, so what the layers add to it is the difference between the two:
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
//! three layers from 6 round trips to 4 on demand, and from 3 to 4
//! fetching ahead.
//!
//! Each phase adds up [`TREES`] trees, so that where the seams of one tree
//! fall does not decide what is measured.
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

/// The durable layers of the larger stack.
const LAYERS: [&str; 3] = ["memory:one", "memory:two", "memory:three"];

/// How many layers the stacks have.
pub const DEPTHS: [usize; 2] = [1, 3];

/// The rules each layer holds that nothing reads.
pub const UNUSED: usize = 300;

/// The rules of the chain, each a copy of the one before and the first of
/// the stored relation.
pub const CHAIN: usize = 3;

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

/// Fill `site` with a space whose primary declares `depth` layers.
async fn fill(site: &Site, depth: usize) -> Result<Space> {
    let (operator, branch) = (&site.operator, &site.branch);
    let layers = &LAYERS[..depth];
    let mut transaction = branch.transaction();
    for layer in layers {
        transaction = transaction.assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch));
    }
    transaction.commit().publish().perform(operator).await?;

    let mut facts = Vec::new();
    for index in 0..ENTITIES {
        for the in ["plain/name", "stuff/name"] {
            facts.push(text(the, &format!("id:{index}"), &index.to_string())?);
        }
    }
    let mut written: Changes = facts.into_iter().collect();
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
    (space.entities, space.facts, space.commits) = (ENTITIES, ENTITIES * 2, 2);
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
    Sync,
}

impl Operation {
    /// Every operation, the one that moves the upstream last.
    const ALL: [Self; 7] = [
        Self::Open,
        Self::Stored,
        Self::Derived,
        Self::Chained,
        Self::Fact,
        Self::Rule,
        Self::Sync,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Stored => "stored",
            Self::Derived => "derived",
            Self::Chained => "chained",
            Self::Fact => "fact",
            Self::Rule => "rule",
            Self::Sync => "sync",
        }
    }

    async fn perform(self, stack: &Stack, operator: &Operator) -> Result<()> {
        match self {
            Self::Open => Ok(()),
            Self::Stored => read(stack, operator, "plain/name").await,
            Self::Derived => read(stack, operator, &link_of(1)).await,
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
            Self::Sync => {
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
    let stack = replica.stack().perform(&operator).await?;
    if let Operation::Sync = operation {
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

/// Every operation over a stack of `depth` layers in the tree `tree`, in
/// the order of the phases.
async fn operations(
    scenario: &Scenario,
    depth: usize,
    tree: u64,
) -> Result<(Vec<PhaseReport>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = async {
        let space = fill(&site, depth).await?;
        link(scenario);
        let mut reports = Vec::new();
        for operation in Operation::ALL {
            for ahead in [false, true] {
                let mut report = cold(&site, operation, ahead)
                    .await
                    .with_context(|| format!("{operation:?} over {depth} layers, tree {tree}"))?;
                let ahead = if ahead { "-ahead" } else { "" };
                report.name = format!("{}-{depth}{ahead}", report.name);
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
    for depth in DEPTHS {
        let mut trees = Vec::new();
        for tree in 0..TREES {
            let (reports, space) = operations(scenario, depth, tree).await?;
            trees.push(reports);
            spaces = spaces.and(space);
        }
        for at in 0..trees[0].len() {
            let runs: Vec<PhaseReport> = trees.iter().map(|tree| tree[at].clone()).collect();
            phases.push(PhaseReport::sum(&runs[0].name, &runs));
        }
    }
    Ok(spaces)
}
