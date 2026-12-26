//! What a cold read that joins relations of a stack waits for: the planner
//! weighs its scans together, and each scan sets out while the read asks
//! whether a rule derives its relation (#1607).
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};
use tokio::runtime::Builder;

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, cardinality: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": variable("d"), "is": variable(is) }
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

/// A rule that concerns no relation the read joins.
fn unrelated(at: usize) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": format!("other/r{at}"), "cardinality": "one" },
            "of": variable("d"),
            "is": variable("rank")
        }],
        "when": [read("bug/rank", "one", "rank")]
    }))?;
    Ok(descriptor.compile()?)
}

/// What a cold read asks for.
#[derive(Debug, Clone, Copy)]
enum Asked {
    /// The title, the layer and the note there of every document.
    Notes,
    /// The title and the status of every document.
    Titles,
    /// The document of one title and of the status all have.
    Title,
}

impl Asked {
    /// The query, and how many of `documents` documents it answers.
    fn query(self, documents: usize) -> Result<(PremiseQuery, usize)> {
        let mut note = read("doc/note", "one", "n");
        note["where"]["in"] = variable("l");
        let mut title = read("doc/title", "one", "t");
        let mut status = read("doc/status", "one", "s");
        let (premises, names, rows) = match self {
            Asked::Notes => (
                vec![title, read("doc/shared", "many", "l"), note],
                vec!["d", "t", "l", "n"],
                documents,
            ),
            Asked::Titles => (vec![title, status], vec!["d", "t", "s"], documents),
            Asked::Title => {
                title["where"]["is"] = json!(text('t', documents / 2));
                status["where"]["is"] = json!("open");
                (vec![title, status], vec!["d"], 1)
            }
        };
        let premises = premises
            .into_iter()
            .map(|premise| {
                Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                    premise,
                )?))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((PremiseQuery::new(premises, names)?, rows))
    }
}

/// A text of its own for the document `at`.
fn text(fill: char, at: usize) -> String {
    format!("{fill}{at:0>200}")
}

/// The round trips and the requests of a cold read of what is `asked` of
/// `documents` documents, spread over `layers` durable layers, beside `rules`
/// rules that concern none of it.
async fn read_cold(
    asked: Asked,
    documents: usize,
    layers: usize,
    rules: usize,
    ahead: bool,
) -> Result<(u64, u64)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-joined-reads"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    let names = (0..layers)
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let unrelated = (0..rules).map(unrelated).collect::<Result<Vec<_>>>()?;
    site.branch
        .transact(async |mut declared| {
            for name in &names {
                declared = declared.assert(LayerDeclaration::new(name.clone(), LayerType::Branch));
            }
            for rule in &unrelated {
                declared = declared.assert(rule);
            }
            Ok::<_, CommitError>(declared)
        })
        .perform(&site.operator)
        .await?;
    let stack = site.branch.stack().perform(&site.operator).await?;
    let mut transaction = stack.transaction();
    for at in 0..documents {
        let document = format!("doc:{at:05}");
        let layer = &names[at % layers];
        let text = |fill: char| Value::String(text(fill, at));
        transaction = transaction
            .assert(fact("doc/title", &document, text('t'))?)
            .assert(fact("doc/status", &document, Value::String("open".into()))?)
            .assert(fact("doc/shared", &document, Value::Entity(layer.clone()))?)
            .assert(fact("doc/note", &document, text('n'))?.at(layer.clone()));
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

    let (query, found) = asked.query(documents)?;

    // The reader fetches ahead of what it asks for, or nothing.
    site.unshaped = !ahead;
    simulation::lockstep(true);
    simulation::reset_tally();
    let (client, operator) = site.mount("joined-reads").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    let mut phases = Vec::new();
    let rows = measured("read", &mut phases, async {
        Ok(stack
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?
            .len())
    })
    .await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    assert_eq!(rows, found);
    let phase = phases.pop().context("the read is measured")?;
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((trips, phase.traffic.requests))
}

/// The most each shape takes, one trip fewer than where its scans wait to
/// learn whether a rule derives what they read, and two fewer for the last on
/// three layers: on demand and reading ahead, at two sizes of
/// the data, over one layer and three, and beside rules it does not concern:
/// as many as fill part of a leaf of the index, some more than fit in one, and
/// many leaves of them.
#[test]
fn it_joins_relations_of_a_stack_in_the_trips_of_its_longest_path() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    let mut dearer = Vec::new();
    for (asked, documents, layers, rules, ahead, most) in [
        (Asked::Notes, 1000, 1, 0, false, (5, 17)),
        (Asked::Notes, 4000, 3, 0, false, (7, 65)),
        (Asked::Notes, 1000, 1, 300, false, (5, 18)),
        (Asked::Notes, 1000, 1, 3000, false, (5, 18)),
        (Asked::Notes, 1000, 1, 300, true, (2, 18)),
        (Asked::Titles, 1000, 1, 0, false, (4, 11)),
        (Asked::Titles, 4000, 3, 0, false, (4, 39)),
        (Asked::Titles, 1000, 1, 300, false, (4, 11)),
        (Asked::Titles, 1000, 1, 3000, false, (4, 11)),
        (Asked::Titles, 1000, 1, 300, true, (2, 11)),
        (Asked::Title, 1000, 1, 0, false, (3, 7)),
        (Asked::Title, 4000, 3, 0, false, (3, 14)),
        (Asked::Title, 1000, 1, 300, false, (3, 7)),
        (Asked::Title, 1000, 1, 3000, false, (3, 7)),
        (Asked::Title, 1000, 1, 300, true, (3, 7)),
        (Asked::Title, 4000, 3, 0, true, (3, 14)),
    ] {
        let took = Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(read_cold(asked, documents, layers, rules, ahead))?;
        if took.0 > most.0 || took.1 > most.1 {
            dearer.push((asked, documents, layers, rules, ahead, took, most));
        }
    }
    assert!(
        dearer.is_empty(),
        "asked, documents, layers, rules, reading ahead, round trips and requests, the most allowed: {dearer:#?}"
    );
    Ok(())
}
