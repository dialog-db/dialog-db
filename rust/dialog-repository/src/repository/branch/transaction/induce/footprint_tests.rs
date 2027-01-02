//! What a commit carries of the trigger footprint, held against the tree.
//!
//! A commit records at the head it mints which keys the rules held there are
//! filed under, from the ones at the head it builds on and those it files.
//! Were a key missing, a rule would never fire and nothing would say so. So
//! after each step of a random program every footprint the cache holds at the
//! branch's head must be what a scan of the tree finds there.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::helpers::{arrive, test_repo};
use crate::repository::branch::transaction::quarantine::quarantined;
use crate::rules::{TriggerFootprint, on_attr, reads_attr};
use crate::{Branch, CommitError, Download, PublishError, RuleError};
use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::{StreamExt as _, pin_mut};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

type Operator = Peer<VolatileSpace, Session>;

/// A small generator, so a program is its seed.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % bound as u64) as usize
    }
}

/// The keys the tree at the branch's head files rules under.
async fn scanned(branch: &Branch, operator: &Operator) -> Result<TriggerFootprint> {
    let mut found = TriggerFootprint::default();
    for (the, keys) in [(on_attr(), &mut found.on), (reads_attr(), &mut found.reads)] {
        *keys = keys_under(the, branch, operator).await?;
    }
    Ok(found)
}

async fn keys_under(
    the: Relation,
    branch: &Branch,
    operator: &Operator,
) -> Result<BTreeSet<Entity>> {
    let mut keys = BTreeSet::new();
    let rows = branch.claims().select(Selector::new().the(the));
    let rows = rows.perform(operator).await?;
    pin_mut!(rows);
    while let Some(row) = rows.next().await {
        if let Value::Entity(key) = row?.to_owned()?.is {
            keys.insert(key);
        }
    }
    Ok(keys)
}

/// `the` of `?this` as `?is`, a text.
fn read(the: &str) -> Json {
    json!({
        "assert": { "with": { "is": { "the": the, "as": "text:" } } },
        "where": { "this": { "?": { "name": "this" } }, "is": { "?": { "name": "is" } } }
    })
}

/// One of the rules a program installs and withdraws. Several are filed under
/// one key, and the last two go round a cycle, one of them by denying what the
/// other concludes. A commit that brings the second of them is refused, so it
/// arrives as a peer's ([`lands`]), and a rule is set aside where both are.
#[allow(clippy::large_enum_variant)]
enum Rule {
    Deduces(DeductiveRule),
    Induces(InductiveRule),
}

const RULES: usize = 10;

fn rule(at: usize) -> Result<Rule> {
    let head = |the: &str| json!({ "with": { "is": { "the": the, "as": "text:" } } });
    let premise = format!("raw/r{}", at % 2);
    let concludes = format!("view/v{at}");
    Ok(match at {
        0..=3 => Rule::Deduces(serde_json::from_value(json!({
            "deduce": head(&concludes), "when": [read(&premise)]
        }))?),
        8 => Rule::Deduces(serde_json::from_value(json!({
            "deduce": head(&concludes), "when": [read("raw/r0")], "unless": [read("view/v9")]
        }))?),
        9 => Rule::Deduces(serde_json::from_value(json!({
            "deduce": head(&concludes), "when": [read("view/v8")]
        }))?),
        _ => Rule::Induces(serde_json::from_value(json!({
            "assert!": head(&format!("log/l{at}")), "when": [read(&premise)],
            "unless": [read(&format!("log/l{at}"))]
        }))?),
    })
}

/// A write or two: a fact, a rule that comes, or one that goes.
fn step(random: &mut Random) -> Result<Changes> {
    let mut changes = Changes::new();
    for _ in 0..=random.below(2) {
        let kind = random.below(5);
        if kind < 2 {
            let the = format!("raw/r{}", random.below(2)).parse()?;
            let of = format!("doc:{}", random.below(4)).parse()?;
            let is = Value::String(format!("t{}", random.below(4)));
            changes.associate(the, of, is, Cardinality::One);
            continue;
        }
        let found = rule(random.below(RULES))?;
        match (kind, found) {
            (4, Rule::Deduces(rule)) => dialog_corpus::Statement::retract(rule, &mut changes),
            (4, Rule::Induces(rule)) => dialog_corpus::Statement::retract(rule, &mut changes),
            (_, Rule::Deduces(rule)) => dialog_corpus::Statement::assert(rule, &mut changes),
            (_, Rule::Induces(rule)) => dialog_corpus::Statement::assert(rule, &mut changes),
        }
    }
    Ok(changes)
}

/// Whether a commit was `refused` for a cycle its rules close.
fn closes(refused: &CommitError) -> bool {
    matches!(
        refused,
        CommitError::InvalidRule {
            reason: RuleError::Closes { .. },
            ..
        }
    )
}

/// Commits `write` on `branch`. One refused for the cycle it closes arrives
/// there as a peer's.
async fn lands(write: Changes, branch: &Branch, operator: &Operator) -> Result<()> {
    let commit = branch.transaction().assert(write.clone()).commit();
    match commit.publish().perform(operator).await {
        Err(refused) if closes(&refused) => {
            arrive(branch, operator, write).await?;
        }
        landed => {
            landed?;
        }
    }
    Ok(())
}

/// What the programs came across, so that none passes for want of it.
#[derive(Default)]
struct Counts {
    /// Heads that held a footprint.
    held: usize,
    /// Commits that lost the head to another.
    lost: usize,
    /// Heads where a rule was set aside.
    aside: usize,
}

/// Commits, pulls that merge, and commits that lose the head to another and
/// are made again: whatever installs and withdraws a rule, the footprint held
/// at the head is the tree's.
#[dialog_common::test]
async fn it_carries_what_a_scan_of_the_tree_finds() -> Result<()> {
    let mut counts = Counts::default();
    for seed in 0..12 {
        let ran = program(seed, &mut counts).await;
        ran.with_context(|| format!("seed {seed}"))?;
    }
    let Counts { held, lost, aside } = counts;
    assert!(held > 100, "a footprint was held at {held} heads alone");
    assert!(aside > 10, "a rule was set aside at {aside} heads alone");
    assert!(lost > 10, "a commit lost its race {lost} times alone");
    Ok(())
}

async fn program(seed: u64, counts: &mut Counts) -> Result<()> {
    let mut random = Random(1953 + seed);
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let here = repo.branch("main").open().perform(&operator).await?;
    let there = repo.branch("other").open().perform(&operator).await?;
    let both = [here, there];
    // A branch with no head is none to pull from.
    for branch in &both {
        let mut first = Changes::new();
        let is = Value::String("first".into());
        first.associate("raw/r0".parse()?, "doc:0".parse()?, is, Cardinality::One);
        let first = branch.transaction().assert(first);
        first.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
    }
    for turn in 0..40 {
        let on = random.below(2);
        let branch = &both[on];
        match random.below(6) {
            0 => {
                let pull = branch.pull(Download::MinimalRanges);
                pull.from(&both[1 - on]).perform(&operator).await?;
            }
            1 => {
                // Staged on the head another commit then moves.
                let write = step(&mut random)?;
                let staged = branch.transaction().assert(write.clone());
                let staged = match staged.commit().perform(&operator).await {
                    Err(refused) if closes(&refused) => {
                        arrive(branch, &operator, write).await?;
                        branch.refresh(&operator).await?;
                        continue;
                    }
                    staged => staged?,
                };
                lands(step(&mut random)?, branch, &operator).await?;
                match staged.publish().perform(&operator).await {
                    Ok(_) => {}
                    Err(CommitError::Publish(PublishError::VersionMismatch { .. })) => {
                        counts.lost += 1;
                        branch.refresh(&operator).await?;
                        lands(write, branch, &operator).await?;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            _ => {
                lands(step(&mut random)?, branch, &operator).await?;
            }
        }
        branch.refresh(&operator).await?;
        let Some(head) = branch.revision() else {
            continue;
        };
        let Some(carried) = branch.rule_cache().footprint(&head) else {
            continue;
        };
        counts.held += 1;
        let tree = scanned(branch, &operator).await?;
        counts.aside += usize::from(!quarantined(branch, &operator).await?.is_empty());
        assert_eq!(carried.on, tree.on, "seed {seed}, turn {turn}: watched");
        assert_eq!(carried.reads, tree.reads, "seed {seed}, turn {turn}: read");
    }
    Ok(())
}
