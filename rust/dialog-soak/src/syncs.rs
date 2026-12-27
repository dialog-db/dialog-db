//! The syncs scenario: a replica that holds part of a stack syncs it several
//! times in a row, where others wrote into its layers and where it did too.
//!
//! The space's primary holds a title for each of [`NOTES`] documents, and each
//! of two durable layers a note of 200 bytes for each. A cold replica adopts
//! the head by reference, opens its stack and reads one note, so that it holds
//! the top of each tree and little below. Before each sync the upstream
//! writes and pushes. The sync is counted whole, what it pushes included:
//!
//! - **theirs-k** is the `k`th sync of a replica that writes nothing, where
//!   the upstream wrote one note into the first layer;
//! - **both-k** where the upstream wrote one note into each layer and the
//!   replica one into the second. So the first layer moves as it does in
//!   `theirs`, and the second is merged;
//! - **both-20-k** the same with [`MANY`] notes for each one.
//!
//! The layers scenario ([`crate::layers`]) counts one sync of small trees and
//! no second one. A merge of a layer the replica holds in part reads what the
//! two sides do not share, and the next sync goes on from what that left held.
//!
//! Each runs on demand and once fetching ahead (`both-1-ahead`), and over
//! [`TREES`] trees, held on their own as in the layers scenario: `both-1#t` is
//! the round trips over tree `t`.
// Measures the one-shot `.commit().publish().perform(..)` as the other
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::{ConceptQuery, Output as _, Parameters, Term};
use dialog_repository::{Download, LayerDeclaration, LayerType, Stack};
use serde_json::json;

use crate::report::PhaseReport;
use crate::scenario::{Operator, Scenario, Site, Space, link, measured, unlink};

/// The documents, each with a title in the primary and a note in each layer.
pub const NOTES: usize = 2_000;

/// The layer that only others write into, and the one both sides do.
const LAYERS: [&str; 2] = ["memory:theirs", "memory:both"];

/// How many syncs are counted in a row.
pub const ROUNDS: usize = 3;

/// How many notes the larger writes are.
pub const MANY: usize = 20;

/// How many trees each case runs over, each of a seed of its own.
pub const TREES: u64 = 4;

/// What is written before each sync.
#[derive(Debug, Clone, Copy)]
struct Case {
    name: &'static str,
    /// How many notes each write is.
    notes: usize,
    /// Whether the second layer is written into, by both sides.
    both: bool,
}

const CASES: [Case; 3] = [
    Case::new("theirs", 1, false),
    Case::new("both", 1, true),
    Case::new("both-20", MANY, true),
];

impl Case {
    const fn new(name: &'static str, notes: usize, both: bool) -> Self {
        Self { name, notes, both }
    }
}

/// Write the note of document `at` into `layer`, `whose` it is said in it.
fn note(changes: &mut Changes, layer: &str, at: usize, whose: &str) -> Result<()> {
    changes.associate_in(
        layer.parse()?,
        "doc/note".parse()?,
        document(at)?,
        Value::String(format!("{whose:0>200}")),
        Cardinality::One,
    );
    Ok(())
}

fn document(at: usize) -> Result<Entity> {
    Ok(format!("doc:{:05}", at % NOTES).parse()?)
}

/// The notes one side writes into `layer` before the sync `turn` of a site,
/// spread over the documents. Each side has a stride of its own.
fn written(layer: &str, notes: usize, turn: usize, ours: bool) -> Result<Changes> {
    let (stride, first, whose) = match ours {
        true => (97, 11 + turn * 701, "ours"),
        false => (89, 503 + turn * 911, "theirs"),
    };
    let mut changes = Changes::new();
    for at in 0..notes {
        let at = at * stride + first;
        note(&mut changes, layer, at, &format!("{whose} {turn} {at}"))?;
    }
    Ok(changes)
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

async fn sync(stack: &Stack, operator: &Operator) -> Result<()> {
    stack
        .sync(Download::MinimalRanges)
        .perform(operator)
        .await?;
    Ok(())
}

/// Fill `site` with the documents, their titles and their notes.
async fn fill(site: &Site) -> Result<Space> {
    let (operator, branch) = (&site.operator, &site.branch);
    let mut transaction = branch.transaction();
    for layer in LAYERS {
        let declared = LayerDeclaration::new(layer.parse()?, LayerType::Branch);
        transaction = transaction.assert(declared);
    }
    transaction.commit().publish().perform(operator).await?;
    let mut changes = Changes::new();
    for at in 0..NOTES {
        changes.associate(
            "doc/title".parse()?,
            document(at)?,
            Value::String(format!("{at:0>200}")),
            Cardinality::One,
        );
        for layer in LAYERS {
            note(&mut changes, layer, at, &format!("first {at}"))?;
        }
    }
    let stack = branch.stack().perform(operator).await?;
    commit(&stack, operator, changes).await?;
    branch
        .push()
        .perform(operator)
        .await?
        .context("the push ships the branch and its layers")?;
    let mut space = site.space()?;
    (space.entities, space.facts, space.commits) = (NOTES, NOTES * 3, 2);
    Ok(space)
}

/// How many notes `stack` reads of document `at`, over its layers.
async fn notes(stack: &Stack, operator: &Operator, at: usize) -> Result<usize> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::Constant(Value::Entity(document(at)?)));
    terms.insert("note".into(), Term::var("note"));
    let predicate = serde_json::from_value(json!({ "with": {
        "note": { "the": "doc/note", "as": "text:", "cardinality": "many" }
    } }))?;
    let query = ConceptQuery { predicate, terms };
    let source = stack.query();
    let rows = source.select(query).perform(operator);
    Ok(rows.try_vec().await?.len())
}

/// The syncs of `case` on a fresh replica of `site`, in a row. `turn` counts
/// those of every case, so that none writes what an earlier one did.
async fn cold(site: &Site, case: Case, ahead: bool, turn: &mut usize) -> Result<Vec<PhaseReport>> {
    let (replica, operator) = match ahead {
        true => site.mount_ahead("soak-syncs").await?,
        false => site.mount("soak-syncs").await?,
    };
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let stack = replica.stack().perform(&operator).await?;
    let held = notes(&stack, &operator, NOTES / 2).await?;
    ensure!(held > 0, "the replica reads a note");
    let upstream = site.branch.stack().perform(&site.operator).await?;
    let suffix = if ahead { "-ahead" } else { "" };
    let mut phases = Vec::new();
    for round in 1..=ROUNDS {
        // The upstream takes in what the sync before pushed, so each meets
        // what one commit wrote.
        sync(&upstream, &site.operator).await?;
        let [theirs, both] = LAYERS;
        let mut changes = written(theirs, case.notes, *turn, false)?;
        if case.both {
            changes.merge(written(both, case.notes, *turn, false)?);
            let ours = written(both, case.notes, *turn, true)?;
            commit(&stack, &operator, ours).await?;
        }
        commit(&upstream, &site.operator, changes).await?;
        sync(&upstream, &site.operator).await?;
        let name = format!("{}-{round}{suffix}", case.name);
        measured(&name, &mut phases, sync(&stack, &operator)).await?;
        *turn += 1;
    }
    Ok(phases)
}

/// Every case over the tree `tree`, in the order of the phases.
async fn cases(scenario: &Scenario, tree: u64) -> Result<(Vec<PhaseReport>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    // Every tree's identities are its own seed's, whatever ran before it.
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = async {
        let space = fill(&site).await?;
        link(scenario);
        let (mut reports, mut turn) = (Vec::new(), 0);
        for case in CASES {
            for ahead in [false, true] {
                let syncs = cold(&site, case, ahead, &mut turn)
                    .await
                    .with_context(|| format!("{case:?}, tree {tree}"))?;
                reports.extend(syncs);
            }
        }
        Ok((reports, space))
    }
    .await;
    site.remove();
    outcome
}

/// The syncs, each tree a site of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    let mut trees = Vec::new();
    for tree in 0..TREES {
        let (reports, space) = cases(scenario, tree).await?;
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
    Ok(spaces)
}
