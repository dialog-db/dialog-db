//! A cold read of a relation whose rule names an elector takes no more
//! round trips, and asks for nothing more, than the same read of the same
//! rule without one: the elector arrives with the rule, and what it ranks
//! are the candidates the read derives anyway.
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Composite, Relation as CorpusRelation, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation::{self, NetworkShape};
use dialog_repository::Download;
use serde_json::{Value as Json, json};

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

/// The relation one rule derives, one candidate for each subject.
const SOLE: &str = "sole/latest";
/// The entry of a keyed collection one rule derives, beside another entry
/// that names no elector.
const KEYED: &str = "keyed/latest";
/// The relation one rule derives, two candidates stored beside it.
const SINGLE: &str = "single/latest";
/// The relation two rules derive, the second naming no elector.
const DOUBLE: &str = "double/latest";

/// How a read asks.
#[derive(Debug, Clone, Copy)]
enum Asked {
    /// Every subject, once.
    Every,
    /// One subject, once.
    Subject,
    /// Every subject, as a standing query's first poll.
    Live,
    /// The open subjects with their titles, once: a value-pinned join,
    /// which has entity leaves to read ahead.
    Joined,
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The derived relation `the` as `layout` names it.
fn named(the: &str, layout: usize) -> String {
    the.replace('/', &format!("{layout}/"))
}

/// The collection and the key of the entry `the` names, where it is one of
/// a keyed collection, as [`KEYED`] is.
fn keyed(the: &str) -> Option<(Json, Json)> {
    let (domain, key) = the.split_once('/')?;
    domain.starts_with("keyed").then(|| {
        (
            json!({ "domain": domain, "keyed": "dictionary" }),
            json!({ "text:": key }),
        )
    })
}

/// `(?p the {:at ?t})` for each `(?p from ?t)`, ranked by `:at` where
/// `elects`.
fn latest(the: &str, from: &str, elects: bool) -> Result<DeductiveRule> {
    let mut write = json!({
        "attribute": { "the": the, "cardinality": "one" },
        "of": variable("p"),
        "is": { "match": { "map": [[{ "text:": "at" }, variable("t")]] } }
    });
    if let Some((collection, key)) = keyed(the) {
        write["attribute"]["the"] = collection;
        write["key"] = key;
    }
    if elects {
        write["elect"] = json!({ "apply": "max", "member": "at" });
    }
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [write],
        "when": [{
            "assert": { "the": { "symbol:": from }, "cardinality": "many" },
            "where": { "of": variable("p"), "is": variable("t") }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

fn read(the: &str, asked: Asked) -> Result<PremiseQuery> {
    let subject = match asked {
        Asked::Subject => json!({ "entity:": "bug:0" }),
        Asked::Every | Asked::Live | Asked::Joined => variable("p"),
    };
    if let Some((collection, key)) = keyed(the) {
        return entry(collection, key, subject, asked);
    }
    let mut with = json!({ "value": { "the": the, "cardinality": "one" } });
    let mut terms = json!({ "this": subject, "value": variable("value") });
    if matches!(asked, Asked::Joined) {
        with["title"] = json!({ "the": "bug/title", "as": "text:" });
        with["status"] = json!({ "the": "bug/status", "as": "text:" });
        terms["title"] = variable("title");
        terms["status"] = json!("open");
    }
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(
        json!({ "assert": { "with": with }, "where": terms }),
    )?);
    query(vec![premise], asked)
}

/// [`read`] of the entry of `collection` at `key`, whose relation no concept's member
/// names.
fn entry(collection: Json, key: Json, subject: Json, asked: Asked) -> Result<PremiseQuery> {
    let mut premises = vec![json!({
        "assert": { "the": collection, "cardinality": "one" },
        "where": { "of": subject, "is": variable("value"), "key": key }
    })];
    if matches!(asked, Asked::Joined) {
        for (the, is) in [
            ("bug/title", variable("title")),
            ("bug/status", json!({ "text:": "open" })),
        ] {
            premises.push(json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "one" },
                "where": { "of": variable("p"), "is": is }
            }));
        }
    }
    let premises = premises
        .into_iter()
        .map(|premise| {
            Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?))
        })
        .collect::<Result<_>>()?;
    query(premises, asked)
}

fn query(premises: Vec<Premise>, asked: Asked) -> Result<PremiseQuery> {
    Ok(match asked {
        Asked::Subject => PremiseQuery::new(premises, ["value"])?,
        Asked::Every | Asked::Live => PremiseQuery::new(premises, ["p", "value"])?.this("p")?,
        Asked::Joined => PremiseQuery::new(premises, ["p", "value", "title"])?.this("p")?,
    })
}

/// What one read cost.
#[derive(Debug)]
struct Cost {
    read: String,
    trips: u64,
    requests: u64,
}

/// The cost of every read, each on a fresh replica, over a space of
/// `entities` subjects whose first rules name an elector where `elects`.
/// `ahead` runs over a link with speculation on, and otherwise a read asks
/// for a block only when it needs it. `layout` is part of every derived
/// relation's name: what a stored rule holds decides where the tree's nodes
/// end.
async fn costs(entities: usize, ahead: bool, elects: bool, layout: usize) -> Result<Vec<Cost>> {
    let scenario = Scenario {
        kind: Kind::Join,
        entities,
        commits: 4,
        members: 5,
        network: ahead.then_some(NetworkShape {
            latency: Duration::from_micros(400),
            auth_latency: Duration::from_micros(400),
            bandwidth: Some(125_000_000),
            connections: None,
        }),
        network_label: "elector".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-elector"),
        seed: DEFAULT_SEED,
    };
    let _entropy = entropy::seed(scenario.seed);
    let site = Site::seed(&scenario).await?;
    for (the, from, elects) in [
        (SOLE, "bug/rank", elects),
        (KEYED, "bug/rank", elects),
        ("keyed/other", "bug/created", false),
        (SINGLE, "bug/rank", elects),
        (DOUBLE, "bug/rank", elects),
        (DOUBLE, "bug/created", false),
    ] {
        site.branch
            .transaction()
            .assert(latest(&named(the, layout), from, elects)?)
            .commit()
            .publish()
            .perform(&site.operator)
            .await?;
    }
    // Every subject has two records stored in the relation beside the
    // derived ones, neither replacing the other, as two replicas leave
    // them: a relation that elects reads both, and any other the one that
    // stands.
    let mut transaction = site.branch.transaction();
    for subject in 0..entities {
        for at in [1i128, 2] {
            transaction = transaction.assert(AttributeStatement {
                the: Relation::from(named(SINGLE, layout).parse::<CorpusRelation>()?),
                of: format!("bug:{subject}").parse()?,
                is: Value::Composite(Composite::map([(
                    Value::String("at".into()),
                    Value::SignedInt(at),
                )])?),
                cardinality: Some(Cardinality::Many),
            });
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
        .context("the rules should be pushed")?;

    simulation::configure(scenario.network);
    simulation::lockstep(!ahead);
    simulation::reset_tally();
    let outcome = reads(&site, entities, layout).await;
    simulation::configure(None);
    simulation::lockstep(false);
    let _ = std::fs::remove_dir_all(&site.run_dir);
    outcome
}

async fn reads(site: &Site, entities: usize, layout: usize) -> Result<Vec<Cost>> {
    let mut phases = Vec::new();
    for the in [SOLE, KEYED, SINGLE, DOUBLE] {
        for asked in [Asked::Every, Asked::Subject, Asked::Live, Asked::Joined] {
            let name = format!("{the} {asked:?}");
            let (client, operator) = site.mount(&name.replace(['/', ' '], "-")).await?;
            client
                .pull(Download::MinimalRanges)
                .perform(&operator)
                .await?;
            let query = read(&named(the, layout), asked)?;
            let found = measured(&name, &mut phases, async {
                Ok(match asked {
                    Asked::Live => client
                        .subscribe(query)
                        .poll(&operator)
                        .await
                        .map_err(|error| anyhow::anyhow!("the first poll failed: {error}"))?
                        .map_or(0, |delta| delta.asserted.len()),
                    Asked::Every | Asked::Subject | Asked::Joined => client
                        .query()
                        .select(query)
                        .perform(&operator)
                        .try_vec()
                        .await?
                        .len(),
                })
            })
            .await?;
            let expected = match asked {
                Asked::Subject => entities.min(1),
                Asked::Every | Asked::Live => entities,
                Asked::Joined => entities.div_ceil(3),
            };
            anyhow::ensure!(found == expected, "{name}: {found} of {expected} rows");
        }
    }
    phases
        .into_iter()
        .map(|phase| {
            Ok(Cost {
                trips: phase.round_trips.context("the phase counts its chain")?,
                requests: phase.traffic.requests,
                read: phase.name,
            })
        })
        .collect()
}

/// The most layouts a read is counted over.
const LAYOUTS: usize = 4;

/// A read of an electing relation costs no more than the plain one in some
/// layout. One that asked for anything more would ask for it in every one;
/// a rule whose bytes end a tree node costs every read of that tree a
/// request, a read of a relation with no elector too, and says nothing of
/// electors.
///
/// This is no retry. A layout is counted the same however often it is run,
/// since the link is simulated and the entropy seeded. The next layout is
/// another tree, of the same facts under other relation names, and is
/// counted only while some read cost more in every layout before it. A read
/// that costs more in all of them fails.
///
/// One test, since the simulated link is the process's.
#[tokio::test(start_paused = true)]
async fn it_reads_an_electing_relation_in_no_more_round_trips() -> Result<()> {
    for entities in [0, 1000, 3000] {
        for ahead in [false, true] {
            // The reads that cost more in every layout so far, each with
            // what it cost.
            let mut dearer: Option<BTreeMap<String, Vec<(Cost, Cost)>>> = None;
            for layout in 0..LAYOUTS {
                let plain = costs(entities, ahead, false, layout).await?;
                let electing = costs(entities, ahead, true, layout).await?;
                assert_eq!(plain.len(), electing.len());
                let mut before = dearer.take();
                let mut still = BTreeMap::new();
                for (plain, electing) in plain.into_iter().zip(electing) {
                    println!(
                        "{entities} rows, ahead {ahead}, layout {layout}, {}: \
                         {}/{} plain, {}/{} electing",
                        plain.read, plain.trips, plain.requests, electing.trips, electing.requests
                    );
                    if electing.trips <= plain.trips && electing.requests <= plain.requests {
                        continue;
                    }
                    let counted = match &mut before {
                        Some(before) => before.remove(&plain.read),
                        None => Some(Vec::new()),
                    };
                    if let Some(mut counted) = counted {
                        let read = plain.read.clone();
                        counted.push((plain, electing));
                        still.insert(read, counted);
                    }
                }
                let settled = still.is_empty();
                dearer = Some(still);
                if settled {
                    break;
                }
            }
            let dearer = dearer.unwrap_or_default();
            assert!(
                dearer.is_empty(),
                "{entities} rows, ahead {ahead}, plain and electing: {dearer:?}"
            );
        }
    }
    Ok(())
}
