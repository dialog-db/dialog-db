//! The numbers scenario: a cold replica asks for the entities that hold one
//! number, with another field of each.
//!
//! The query is a concept of two fields, the number given and the text
//! wanted, over [`ENTITIES`] entities of which one in [`SHARE`] holds
//! the number. The engine can merge the range of the number with that of the
//! text, or find the entities by number and look the text of each up, and
//! over a network the two are far apart: a look-up an entity takes a round
//! trip after another. No other scenario gives a query a constant (#1120).
//!
//! - **many-16** and **one-16** read all of them, where the fields are of
//!   cardinality many or one, and **many-16-rule** the same through a rule
//!   that concludes both fields. Each fetches on demand and once ahead
//!   (`-ahead`).
//!
//! Each runs over [`TREES`] trees, held on their own as in the layers
//! scenario: `many-16#t` is the round trips over tree `t`.
//!
//! A first page of the rows is not among them: since #1120 what one fetches
//! differs by a round trip between runs of one seed.
// Measures the one-shot `.commit().publish().perform(..)` as the other
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term};
use dialog_repository::Download;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{Scenario, Site, Space, link, measured, unlink};

/// The entities the space holds, each with a number and a text.
pub const ENTITIES: usize = 16_000;

/// How many trees each read runs over, each of a seed of its own.
pub const TREES: u64 = 2;

/// One entity in this many holds the number.
pub const SHARE: usize = 16;

/// One read, by what it asks for.
#[derive(Debug, Clone, Copy)]
struct Case {
    /// The cardinality the query declares of both fields.
    cardinality: &'static str,
    /// Whether it asks for what a rule concludes, and not for the stored
    /// fields.
    rule: bool,
}

/// The reads, few on purpose: each is answered by a plan of its own.
const CASES: [Case; 3] = [
    Case::new("many", false),
    Case::new("one", false),
    Case::new("many", true),
];

impl Case {
    const fn new(cardinality: &'static str, rule: bool) -> Self {
        Self { cardinality, rule }
    }
}

/// The two fields, the number and the text: stored, or as the rule concludes
/// them.
fn fields(cardinality: &str, rule: bool) -> Json {
    let of = if rule { "seen" } else { "cell" };
    json!({ "with": {
        "value": { "the": format!("{of}/number"), "as": "natural:", "cardinality": cardinality },
        "text": { "the": format!("{of}/text"), "as": "text:", "cardinality": cardinality }
    } })
}

/// The rule that concludes the two fields, of many values, from the stored
/// ones.
fn rule() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": fields("many", true),
        "when": [{
            "assert": fields("many", false),
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } },
                "text": { "?": { "name": "text" } }
            }
        }]
    }))?;
    descriptor
        .compile()
        .map_err(|error| anyhow::anyhow!("the rule should compile: {error}"))
}

fn asserted(the: &str, of: &str, is: Value) -> Result<Instruction> {
    let fact = Fact {
        the: the.parse()?,
        of: of.parse()?,
        is,
    };
    Ok(Instruction::Assert(fact, Cardinality::Many))
}

async fn fill(site: &Site) -> Result<Space> {
    let mut facts = Vec::new();
    for at in 0..ENTITIES {
        // Spread, so those of one number stand among the others'.
        let of = format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761));
        let number = Value::UnsignedInt((at % SHARE) as u128);
        facts.push(asserted("cell/number", &of, number)?);
        let text = Value::String(format!("{at:0>60}"));
        facts.push(asserted("cell/text", &of, text)?);
    }
    let count = facts.len();
    let mut written: Changes = facts.into_iter().collect();
    rule()?.assert(&mut written);
    site.branch
        .transaction()
        .integrate(written)
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("the entities are pushed")?;
    let mut space = site.space()?;
    (space.entities, space.facts, space.commits) = (ENTITIES, count, 1);
    Ok(space)
}

/// Read `case` on a fresh replica of `site`.
async fn cold(site: &Site, case: Case, ahead: bool) -> Result<Vec<PhaseReport>> {
    let (replica, operator) = match ahead {
        true => site.mount_ahead("soak-numbers").await?,
        false => site.mount("soak-numbers").await?,
    };
    replica
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the replica adopts the head")?;
    let Case { cardinality, rule } = case;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::Constant(Value::UnsignedInt(1)));
    terms.insert("text".into(), Term::var("text"));
    let query = ConceptQuery {
        predicate: serde_json::from_value(fields(cardinality, rule))?,
        terms,
    };
    let name = format!(
        "{cardinality}-{SHARE}{}{}",
        if rule { "-rule" } else { "" },
        if ahead { "-ahead" } else { "" }
    );
    let mut phases = Vec::new();
    let rows = measured(&name, &mut phases, async {
        let session = replica.query();
        let rows = session.select(query).perform(&operator);
        Ok(rows.try_collect::<Vec<_>>().await?.len())
    })
    .await?;
    let held = ENTITIES / SHARE;
    ensure!(rows == held, "{held} rows, saw {rows}");
    Ok(phases)
}

/// Every read over the tree `tree`, in the order of the phases.
async fn reads(scenario: &Scenario, tree: u64) -> Result<(Vec<PhaseReport>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    // Every tree's identities are its own seed's, whatever ran before it.
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = async {
        let space = fill(&site).await?;
        link(scenario);
        let mut reports = Vec::new();
        for case in CASES {
            for ahead in [false, true] {
                let read = cold(&site, case, ahead)
                    .await
                    .with_context(|| format!("{case:?}, tree {tree}"))?;
                reports.extend(read);
            }
        }
        Ok((reports, space))
    }
    .await;
    site.remove();
    outcome
}

/// The reads, each tree a site of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    let mut trees = Vec::new();
    for tree in 0..TREES {
        let (reports, space) = reads(scenario, tree).await?;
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
