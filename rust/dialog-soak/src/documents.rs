//! The documents scenario: a cold replica reads three relations of each
//! document in one query, over a stack.
//!
//! Each document has a title and the layer it is shared with, both in the
//! primary, and a note in that layer. The query joins `doc/title`,
//! `doc/shared` and `doc/note` over the document, the note read in the layer
//! `doc/shared` names.
//!
//! The layers scenario ([`crate::layers`]) reads one relation at a time, and
//! what it reads did not move when a join of several took a round trip more:
//! the planner estimates each premise of a join, and a relation read alone
//! needs no estimate (#1607). Every read runs on a fresh replica that adopted
//! the head by reference and opened its stack:
//!
//! - **all-n** reads every document, each shared with one of `n` layers;
//! - **open-n** reads the fifth of them that is open, which one scan drives;
//! - **all-3-every** and **open-3-every** are the same where each document is
//!   shared with all three layers;
//! - **whole-n** joins `n` relations of [`ENTITIES`] entities, each read
//!   whole, on a branch with no layers and no stack: what a merge of stored
//!   ranges costs with nothing around it.
//!
//! Each runs fetching on demand only and once fetching ahead (`all-n-ahead`),
//! and over [`TREES`] trees, held on their own as in the layers scenario:
//! `all-n` adds them up, and `all-n#t` is the round trips over tree `t`.

// Measures the one-shot `.commit().publish().perform(..)` as the other
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeStatement, Cardinality, Premise, Proposition, Relation};
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{Scenario, Site, Space, link, measured, unlink};

/// The documents the space holds: a smaller tree arrives whole with the
/// pull, and says nothing of what the read costs.
pub const DOCUMENTS: usize = 1_000;

/// The entities of the space with no layers.
pub const ENTITIES: usize = 1_500;

/// The relations each of those entities has one fact of.
const RELATIONS: [&str; 3] = ["entry/first", "entry/second", "entry/third"];

/// How many of them a query joins.
pub const JOINED: [usize; 2] = [2, 3];

/// One document in this many is open.
const OPEN: usize = 5;

/// How many trees each read runs over, each of a seed of its own.
pub const TREES: u64 = 4;

/// How many layers there are, and whether each document is shared with every
/// one of them and not with one alone.
pub const SHAPES: [(usize, bool); 3] = [(1, false), (3, false), (3, true)];

/// Which documents a query reads.
#[derive(Debug, Clone, Copy)]
enum Which {
    All,
    Open,
}

impl Which {
    fn label(self) -> &'static str {
        match self {
            Which::All => "all",
            Which::Open => "open",
        }
    }

    fn query(self) -> Result<PremiseQuery> {
        let mut note = premise("doc/note", "one", var("n"));
        note["where"]["in"] = var("l");
        let mut premises = vec![
            premise("doc/title", "one", var("t")),
            premise("doc/shared", "many", var("l")),
            note,
        ];
        if let Which::Open = self {
            premises.push(premise("doc/open", "one", json!(true)));
        }
        join(premises, &["d", "t", "l", "n"])
    }

    /// How many rows the query answers over a shape: a document holds a note
    /// in a layer it is shared with where [`noted`] says so.
    fn rows(self, layers: usize, every: bool) -> usize {
        (0..DOCUMENTS)
            .filter(|at| matches!(self, Which::All) || at % OPEN == 0)
            .map(|at| {
                (0..layers)
                    .filter(|layer| (every || at % layers == *layer) && noted(at, *layer, layers))
                    .count()
            })
            .sum()
    }
}

/// Whether document `at` holds a note in the layer `layer` of `layers`: every
/// other one in a layer of its own, and each in the layer after it, where
/// there is one.
fn noted(at: usize, layer: usize, layers: usize) -> bool {
    (at.is_multiple_of(2) && at % layers == layer) || (layers > 1 && (at + 1) % layers == layer)
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The query that joins `premises` and answers `names`.
fn join(premises: Vec<Json>, names: &[&str]) -> Result<PremiseQuery> {
    let premises = premises
        .into_iter()
        .map(|premise| {
            Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(PremiseQuery::new(premises, names.iter().copied())?)
}

fn premise(the: &str, cardinality: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": var("d"), "is": is }
    })
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// The documents, in a pushed space of `layers` layers.
async fn fill(site: &Site, layers: usize, every: bool) -> Result<Space> {
    let names = (0..layers)
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    site.branch
        .transact(async |mut declared| {
            for name in &names {
                declared = declared.assert(LayerDeclaration::new(name.clone(), LayerType::Branch));
            }
            Ok::<_, CommitError>(declared)
        })
        .perform(&site.operator)
        .await?;
    let stack = site.branch.stack().perform(&site.operator).await?;
    let mut transaction = stack.transaction();
    let mut facts = 0;
    for at in 0..DOCUMENTS {
        let document = format!("doc:{at:05}");
        let title = Value::String(format!("{at:0>200}"));
        let open = Value::Boolean(at.is_multiple_of(OPEN));
        transaction = transaction
            .assert(fact("doc/title", &document, title)?)
            .assert(fact("doc/open", &document, open)?);
        facts += 2;
        for (index, layer) in names.iter().enumerate() {
            if every || at % layers == index {
                let shared = Value::Entity(layer.clone());
                transaction = transaction.assert(fact("doc/shared", &document, shared)?);
                facts += 1;
            }
            if noted(at, index, layers) {
                let note = Value::String(format!("{at:x>200}"));
                transaction =
                    transaction.assert(fact("doc/note", &document, note)?.at(layer.clone()));
                facts += 1;
            }
        }
    }
    transaction
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("the documents are pushed")?;
    let mut space = site.space()?;
    (space.entities, space.facts, space.commits) = (DOCUMENTS, facts, 2);
    Ok(space)
}

/// Read `which` documents on a fresh replica of `site`, and check that the
/// query answers `rows`.
async fn cold(site: &Site, which: Which, ahead: bool, rows: usize) -> Result<PhaseReport> {
    let (replica, operator) = match ahead {
        true => site.mount_ahead("soak-documents").await?,
        false => site.mount("soak-documents").await?,
    };
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let stack = replica.stack().perform(&operator).await?;
    let query = which.query()?;
    let mut phases = Vec::new();
    let read: Vec<PremiseRow> = measured(which.label(), &mut phases, async {
        Ok(stack
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?)
    })
    .await?;
    ensure!(read.len() == rows, "{rows} rows, saw {}", read.len());
    phases.pop().context("the read reports")
}

/// Every read over the tree `tree` of a space of `layers` layers, in the
/// order of the phases.
async fn reads(
    scenario: &Scenario,
    (layers, every): (usize, bool),
    tree: u64,
) -> Result<(Vec<PhaseReport>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    // Every tree's identities are its own seed's, whatever ran before it.
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = async {
        let space = fill(&site, layers, every).await?;
        link(scenario);
        let mut reports = Vec::new();
        for which in [Which::All, Which::Open] {
            for ahead in [false, true] {
                let rows = which.rows(layers, every);
                let mut report = cold(&site, which, ahead, rows)
                    .await
                    .with_context(|| format!("{which:?} over {layers} layers, tree {tree}"))?;
                let every = if every { "-every" } else { "" };
                let ahead = if ahead { "-ahead" } else { "" };
                report.name = format!("{}-{layers}{every}{ahead}", report.name);
                reports.push(report);
            }
        }
        Ok((reports, space))
    }
    .await;
    site.remove();
    outcome
}

/// The first `joined` of [`RELATIONS`], each read whole, joined on a cold
/// replica of a branch with no layers.
async fn whole(site: &Site, joined: usize, ahead: bool) -> Result<PhaseReport> {
    let (replica, operator) = match ahead {
        true => site.mount_ahead("soak-documents").await?,
        false => site.mount("soak-documents").await?,
    };
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let names = ["d", "a", "b", "c"];
    let premises = RELATIONS[..joined]
        .iter()
        .zip(&names[1..])
        .map(|(the, is)| premise(the, "one", var(is)))
        .collect();
    let query = join(premises, &names[..=joined])?;
    let mut phases = Vec::new();
    let read: Vec<PremiseRow> = measured("whole", &mut phases, async {
        Ok(replica
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?)
    })
    .await?;
    ensure!(
        read.len() == ENTITIES,
        "{ENTITIES} rows, saw {}",
        read.len()
    );
    phases.pop().context("the read reports")
}

/// The joins of whole relations over the tree `tree` of a space with no
/// layers, in the order of the phases.
async fn wholes(scenario: &Scenario, tree: u64) -> Result<(Vec<PhaseReport>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    // Every tree's identities are its own seed's, whatever ran before it.
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = async {
        let mut transaction = site.branch.transaction();
        for at in 0..ENTITIES {
            for the in RELATIONS {
                let is = Value::String(format!("{at:0>60}"));
                transaction = transaction.assert(fact(the, &format!("entry:{at:05}"), is)?);
            }
        }
        transaction
            .commit()
            .publish()
            .perform(&site.operator)
            .await?;
        site.branch
            .push()
            .perform(&site.operator)
            .await?
            .context("the entries are pushed")?;
        let mut space = site.space()?;
        (space.entities, space.facts, space.commits) = (ENTITIES, ENTITIES * RELATIONS.len(), 1);
        link(scenario);
        let mut reports = Vec::new();
        for joined in JOINED {
            for ahead in [false, true] {
                let mut report = whole(&site, joined, ahead)
                    .await
                    .with_context(|| format!("{joined} relations joined, tree {tree}"))?;
                let ahead = if ahead { "-ahead" } else { "" };
                report.name = format!("{}-{joined}{ahead}", report.name);
                reports.push(report);
            }
        }
        Ok((reports, space))
    }
    .await;
    site.remove();
    outcome
}

/// The reads, each over sites of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    for shape in SHAPES.into_iter().map(Some).chain([None]) {
        let mut trees = Vec::new();
        for tree in 0..TREES {
            let (reports, space) = match shape {
                Some(shape) => reads(scenario, shape, tree).await?,
                None => wholes(scenario, tree).await?,
            };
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
