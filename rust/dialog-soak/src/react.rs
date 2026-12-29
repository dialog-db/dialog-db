//! The react scenario: a replica that holds little of a space makes the
//! first commit after a pull, and an effect reacts to what the pull brought.
//!
//! The effect fires on `doc/label`, which no fact states: a rule derives it
//! from the titles. What a commit fetches to find the rows of it that moved
//! should follow what changed and not how many labels there are (#1398), and
//! no other scenario has an effect in it. The label is one of [`Shape`]:
//!
//! - **own**: the document's own title;
//! - **linked**: the title of the document it links to;
//! - **counted**: how many titles that document has. The two that change
//!   have none before, as a title in place of another leaves the count;
//! - **hub**: as linked, where [`HUB`] documents link to the one that
//!   changed. Those are more than a commit looks up one by one, so it reads
//!   the relation whole after all.
//!
//! The replica adopts the head, commits once, and pulls one title. Then two
//! commits are measured, each on its own:
//!
//! - **pulled-own-l**: the commit of a fact that fires nothing itself, so
//!   what fires is the pulled title;
//! - **written-own-l**: the commit after it, which writes a title.
//!
//! `l` is how many durable layers the titles are in, each of which holds one
//! of every document and is pulled one; with none they are in the primary.
//! Each runs fetching on demand and once ahead (`-ahead`), and adds up
//! [`TREES`] trees; `#t` after its name is the round trips over tree `t`.

// Measures the one-shot `.commit().publish().perform(..)` as the other
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result, ensure};
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Update as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_repository::{Branch, Download, LayerDeclaration, LayerType};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{Operator, Scenario, Site, Space, link, measured, unlink};

/// The documents the space holds.
pub const DOCUMENTS: usize = 2_000;

/// How many documents link to the one that changes, as a hub.
pub const HUB: usize = 100;

/// How many durable layers the titles are in; none is the primary.
pub const DEPTHS: [usize; 2] = [0, 3];

/// How many trees each commit is made over, each of a seed of its own.
pub const TREES: u64 = 4;

/// The document whose title the pull brings.
const PULLED: usize = 8;

/// The document whose title the replica writes itself.
const WRITTEN: usize = DOCUMENTS / 2;

/// What `doc/label` is derived from.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Shape {
    Own,
    Linked,
    Counted,
    Hub,
}

impl Shape {
    const ALL: [Shape; 4] = [Shape::Own, Shape::Linked, Shape::Counted, Shape::Hub];

    fn label(self) -> &'static str {
        match self {
            Shape::Own => "own",
            Shape::Linked => "linked",
            Shape::Counted => "counted",
            Shape::Hub => "hub",
        }
    }

    /// The document that `at` links to: the second after it, or the one that
    /// changes for those of the hub.
    fn target(self, at: usize) -> Option<usize> {
        match self {
            Shape::Own => None,
            Shape::Hub if (100..100 + HUB).contains(&at) => Some(PULLED),
            _ => Some((at + 2) % DOCUMENTS),
        }
    }

    /// A document whose label moves with the title of `at`.
    fn reader(self, at: usize) -> usize {
        match self {
            Shape::Own => at,
            _ => at - 2,
        }
    }

    fn rule(self) -> Result<DeductiveRule> {
        let mut head = json!({
            "attribute": { "the": "doc/label", "as": "text:", "cardinality": "one" },
            "of": var("this"),
            "is": var("is")
        });
        if self == Shape::Counted {
            head["attribute"] = json!({ "the": "doc/label", "cardinality": "one" });
            head["fold"] = json!({ "apply": "count" });
        }
        let when = match self {
            Shape::Own => json!([read("doc/title", "text:", "this", "is")]),
            _ => json!([
                read("doc/link", "entity:", "this", "to"),
                read("doc/title", "text:", "to", "is")
            ]),
        };
        let rule: DeduceDescriptor =
            serde_json::from_value(json!({ "deduce": [head], "when": when }))?;
        Ok(rule.compile()?)
    }

    /// On `doc/label`, copies the document's kind, unless it is copied: what
    /// it writes ends its match.
    fn effect(self) -> Result<InductiveRule> {
        let mut on = read("doc/label", "text:", "this", "on");
        if self == Shape::Counted {
            on["assert"]["with"]["value"] = json!({ "the": "doc/label" });
        }
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
            "when": [on, read("doc/kind", "text:", "this", "seen")],
            "unless": [read("log/seen", "text:", "this", "seen")]
        }))?;
        Ok(rule.labeled(Label {
            trigger: Some("doc/label".into()),
        })?)
    }
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `of`, bound to `is`, both variables.
fn read(the: &str, kind: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind } } },
        "where": { "this": var(of), "value": var(is) }
    })
}

fn document(at: usize) -> Result<Entity> {
    Ok(format!("doc:{at:05}").parse()?)
}

/// `the` of the document `at`.
fn note(changes: &mut Changes, the: &str, at: usize, is: &str) -> Result<()> {
    let is = Value::String(is.into());
    changes.associate(the.parse()?, document(at)?, is, Cardinality::One);
    Ok(())
}

/// The title of the document `at`, in each of `layers`, or in the primary
/// where there are none. No two layers give it the same one.
fn title(changes: &mut Changes, layers: &[Entity], at: usize, is: &str) -> Result<()> {
    if layers.is_empty() {
        return note(changes, "doc/title", at, is);
    }
    for (nth, layer) in layers.iter().enumerate() {
        let (the, is) = ("doc/title".parse()?, Value::String(format!("{is} {nth}")));
        changes.associate_in(layer.clone(), the, document(at)?, is, Cardinality::One);
    }
    Ok(())
}

async fn commit(branch: &Branch, operator: &Operator, changes: Changes) -> Result<()> {
    let stack = branch.stack().perform(operator).await?;
    stack
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// Publish what the server's stack holds.
async fn push(site: &Site) -> Result<()> {
    let stack = site.branch.stack().perform(&site.operator).await?;
    stack
        .sync(Download::MinimalRanges)
        .perform(&site.operator)
        .await?;
    site.branch.refresh(&site.operator).await?;
    Ok(())
}

/// The documents, in a pushed space whose titles are in `layers`. The rules
/// come last, so that loading the documents fires nothing.
async fn fill(site: &Site, shape: Shape, layers: &[Entity]) -> Result<Space> {
    let mut declared = site.branch.transaction();
    for layer in layers {
        declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
    }
    declared.commit().publish().perform(&site.operator).await?;
    site.branch.refresh(&site.operator).await?;
    let mut documents = Changes::new();
    for at in 0..DOCUMENTS {
        note(&mut documents, "doc/kind", at, "kind")?;
        if shape != Shape::Counted || ![PULLED, WRITTEN].contains(&at) {
            title(&mut documents, layers, at, &format!("{at:0>60}"))?;
        }
        if let Some(to) = shape.target(at) {
            let (the, to) = ("doc/link".parse()?, Value::Entity(document(to)?));
            documents.associate(the, document(at)?, to, Cardinality::Many);
        }
    }
    commit(&site.branch, &site.operator, documents).await?;
    site.branch
        .transaction()
        .assert(shape.rule()?)
        .assert(shape.effect()?)
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch.refresh(&site.operator).await?;
    push(site).await?;
    let mut space = site.space()?;
    let links = shape.target(0).map_or(0, |_| DOCUMENTS);
    let facts = DOCUMENTS * (1 + layers.len().max(1)) + links;
    (space.entities, space.facts, space.commits) = (DOCUMENTS, facts, 3);
    Ok(space)
}

/// Commit `changes` and a new kind of the document whose label moves with the
/// title of `at`, and check that the effect has copied that kind: it fired,
/// since the kind alone fires nothing.
async fn react(
    (branch, operator): &(Branch, Operator),
    (shape, at): (Shape, usize),
    mut changes: Changes,
    name: String,
) -> Result<PhaseReport> {
    let reader = shape.reader(at);
    note(&mut changes, "doc/kind", reader, "new")?;
    let mut phases = Vec::new();
    measured("commit", &mut phases, commit(branch, operator, changes)).await?;
    let selector = Selector::new()
        .the("log/seen".parse()?)
        .of(document(reader)?);
    let seen: Vec<_> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(operator)
        .await?
        .try_collect()
        .await?;
    ensure!(
        matches!(&seen[..], [fact] if fact.is == Value::String("new".into())),
        "{name}: the effect should fire once at document {reader}, saw {seen:?}"
    );
    let mut report = phases.pop().context("the commit reports")?;
    report.name = name;
    Ok(report)
}

/// Both commits, on demand and ahead, over one tree.
async fn commits(
    scenario: &Scenario,
    (shape, depth): (Shape, usize),
    tree: u64,
) -> Result<(Vec<PhaseReport>, Space)> {
    let seed = Seed::new(scenario.seed.wrapping_add(tree));
    // Every tree's identities are its own seed's, whatever ran before it.
    let _entropy = seed.entropy();
    unlink();
    let site = Site::create(scenario, seed).await?;
    let outcome = commits_on(&site, scenario, shape, depth).await;
    site.remove();
    outcome
}

async fn commits_on(
    site: &Site,
    scenario: &Scenario,
    shape: Shape,
    depth: usize,
) -> Result<(Vec<PhaseReport>, Space)> {
    let layers = (0..depth)
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let space = fill(site, shape, &layers).await?;
    let mut replicas = Vec::new();
    for ahead in [false, true] {
        let replica = match ahead {
            true => site.mount_ahead("soak-react").await?,
            false => site.mount("soak-react").await?,
        };
        let (branch, operator) = &replica;
        branch
            .pull(Download::MinimalRanges)
            .perform(operator)
            .await?
            .context("the replica adopts the head")?;
        let mut first = Changes::new();
        note(&mut first, "doc/body", 0, "body")?;
        commit(branch, operator, first).await?;
        replicas.push((replica, if ahead { "-ahead" } else { "" }));
    }

    let mut changed = Changes::new();
    title(&mut changed, &layers, PULLED, "pulled")?;
    commit(&site.branch, &site.operator, changed).await?;
    push(site).await?;

    link(scenario);
    let mut reports = Vec::new();
    for (replica, ahead) in &replicas {
        let (branch, operator) = replica;
        branch
            .pull(Download::MinimalRanges)
            .perform(operator)
            .await?
            .context("the replica pulls the title")?;
        branch.refresh(operator).await?;
        let name = |what: &str| format!("{what}-{}-{depth}{ahead}", shape.label());
        let pulled = (shape, PULLED);
        reports.push(react(replica, pulled, Changes::new(), name("pulled")).await?);
        let mut own = Changes::new();
        title(&mut own, &layers, WRITTEN, "written")?;
        reports.push(react(replica, (shape, WRITTEN), own, name("written")).await?);
    }
    Ok((reports, space))
}

/// The commits, each over sites of its own.
pub(crate) async fn phases(scenario: &Scenario, phases: &mut Vec<PhaseReport>) -> Result<Space> {
    let mut spaces = Space::default();
    for shape in Shape::ALL {
        for depth in DEPTHS {
            let mut trees = Vec::new();
            for tree in 0..TREES {
                let (reports, space) = commits(scenario, (shape, depth), tree)
                    .await
                    .with_context(|| format!("{shape:?} over {depth} layers, tree {tree}"))?;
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
    }
    Ok(spaces)
}
