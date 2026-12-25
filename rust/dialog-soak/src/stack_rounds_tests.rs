//! What each operation of a stack waits for on a replica that holds none of
//! the tree but its root, beside rules none of them concerns (#1305): one
//! layer, three and ten, and no rule, some and many.
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::canonical::Label;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};
use tokio::runtime::Builder;

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, is: &str) -> Json {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" }, "where": { "of": variable("d"), "is": variable(is) } })
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::One),
    })
}

/// A rule none of the operations concerns.
fn unrelated(at: usize) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{ "attribute": { "the": format!("other/r{at}"), "cardinality": "one" }, "of": variable("d"), "is": variable("rank") }],
        "when": [read(&format!("far/s{at}"), "rank")]
    }))?;
    Ok(descriptor.compile()?)
}

/// An effect on a relation nothing writes.
fn effect(at: usize) -> Result<InductiveRule> {
    let trigger = format!("far/s{at}");
    let field = |name: &str, the: &str, is: &str| {
        json!({
            "assert": { "with": { name: { "the": the, "as": "text:" } } },
            "where": { "this": variable("this"), name: variable(is) }
        })
    };
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": format!("log/seen-{at}"), "as": "text:" } } },
        "when": [field("on", &trigger, "on"), field("kind", "doc/kind", "seen")]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(trigger),
    })?)
}

fn note(at: usize, fill: &str) -> Value {
    Value::String(format!("{fill}{at:0>200}"))
}

/// The round trips of a session over `layers` durable layers, beside `rules`
/// rules spread over them and the branch: a pull, the read of a note, a commit
/// and its push; then a sync that brings what another wrote, and one after
/// both wrote. With `at_once` the first commit comes before any read.
async fn session(
    layers: usize,
    rules: usize,
    ahead: bool,
    at_once: bool,
) -> Result<Vec<(String, u64)>> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-stack-rounds"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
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
    let theirs = site.branch.stack().perform(&site.operator).await?;
    let mut seeded = theirs.transaction();
    for at in 0..2000 {
        let doc = format!("doc:{at:05}");
        seeded = seeded
            .assert(fact("doc/title", &doc, note(at, "t"))?)
            .assert(fact("doc/note", &doc, note(at, "n"))?.at(names[at % layers].clone()));
    }
    for at in 0..rules {
        let rule = unrelated(at)?;
        seeded = match at % (layers + 1) {
            0 => seeded.assert(rule),
            line => seeded.assert(rule.at(names[line - 1].clone())),
        };
    }
    seeded.commit().publish().perform(&site.operator).await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("pushed")?;

    site.unshaped = !ahead;
    simulation::lockstep(true);
    simulation::reset_tally();
    let mut phases = Vec::new();
    let (client, operator) = site.mount("stack-rounds").await?;
    measured("pull", &mut phases, async {
        client
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        Ok(())
    })
    .await?;
    let stack = if at_once {
        client.stack().perform(&operator).await?
    } else {
        let mut asked = read("doc/note", "n");
        asked["where"]["of"] = json!("doc:00007");
        asked["where"]["in"] = variable("l");
        let query = PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                asked,
            )?)],
            ["n", "l"],
        )?;
        measured("open and read one note", &mut phases, async {
            let stack = client.stack().perform(&operator).await?;
            let rows = stack
                .query()
                .select(query)
                .perform(&operator)
                .try_vec()
                .await?
                .len();
            assert_eq!(rows, 1);
            Ok(stack)
        })
        .await?
    };
    measured(
        if at_once { "first commit" } else { "commit" },
        &mut phases,
        async {
            stack
                .transaction()
                .assert(fact("doc/note", "doc:00011", note(1, "mine"))?.at(names[0].clone()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            Ok(())
        },
    )
    .await?;
    measured("push", &mut phases, async {
        client.push().perform(&operator).await?;
        Ok(())
    })
    .await?;
    // Another writes, and this one pulls it.
    site.branch
        .pull(Download::Everything)
        .perform(&site.operator)
        .await?;
    let theirs = site.branch.stack().perform(&site.operator).await?;
    theirs
        .transaction()
        .assert(fact("doc/note", "doc:00500", note(2, "theirs"))?.at(names[0].clone()))
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch.push().perform(&site.operator).await?;
    measured("sync of another's", &mut phases, async {
        stack
            .sync(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        Ok(())
    })
    .await?;
    stack
        .transaction()
        .assert(fact("doc/note", "doc:00012", note(3, "mine"))?.at(names[0].clone()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    theirs
        .transaction()
        .assert(fact("doc/note", "doc:00501", note(4, "theirs"))?.at(names[0].clone()))
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch.push().perform(&site.operator).await?;
    measured("sync where both wrote", &mut phases, async {
        stack
            .sync(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        Ok(())
    })
    .await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    phases
        .into_iter()
        .map(|phase| {
            let trips = phase.round_trips.context("a phase counts its chain")?;
            Ok((phase.name, trips))
        })
        .collect()
}

/// The most round trips each operation takes. A commit takes as many whatever
/// it stands beside. A sync of what another wrote takes no more than the head,
/// the root of the tree and the root of the layer, one after another, unless
/// the rules of a layer that moved lie deeper than its root: the read after
/// the pull is asked for while the pull waits.
#[test]
fn it_waits_no_longer_beside_rules_an_operation_does_not_concern() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    let mut dearer = Vec::new();
    for (layers, rules, first, theirs, both, both_at_once) in [
        (1, 0, 5, 3, 10, 11),
        (1, 10, 5, 3, 10, 10),
        (1, 300, 5, 4, 11, 11),
        (3, 0, 5, 3, 9, 10),
        (3, 10, 5, 3, 9, 9),
        (3, 300, 5, 4, 10, 10),
        (10, 0, 4, 3, 9, 10),
        (10, 10, 4, 3, 9, 10),
        (10, 300, 5, 3, 10, 10),
    ] {
        for (ahead, at_once) in [(false, false), (true, true)] {
            let took = Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()?
                .block_on(session(layers, rules, ahead, at_once))?;
            for (operation, trips) in took {
                let most = match operation.as_str() {
                    "pull" => 1,
                    "open and read one note" | "push" => 5,
                    "commit" => 3,
                    "first commit" => first,
                    "sync of another's" => theirs,
                    _ if at_once => both_at_once,
                    _ => both,
                };
                if trips > most {
                    dearer.push((operation, layers, rules, ahead, trips, most));
                }
            }
        }
    }
    assert!(
        dearer.is_empty(),
        "operation, layers, rules, reading ahead, round trips, the most allowed: {dearer:#?}"
    );
    Ok(())
}

/// The round trips of five syncs in a row over `layers` layers, each after
/// another replica replaced twenty notes and this one wrote nothing, beside
/// `effects` effects none of them wakes.
async fn syncs(notes: usize, layers: usize, effects: usize) -> Result<Vec<u64>> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-stack-syncs"),
        seed: DEFAULT_SEED,
    };
    let site = Site::seed(&scenario).await?;
    let names = (0..layers)
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let place = |at: usize| names[at % layers].clone();
    site.branch
        .transact(async |mut declared| {
            for name in &names {
                declared = declared.assert(LayerDeclaration::new(name.clone(), LayerType::Branch));
            }
            Ok::<_, CommitError>(declared)
        })
        .perform(&site.operator)
        .await?;
    let theirs = site.branch.stack().perform(&site.operator).await?;
    let mut seeded = theirs.transaction();
    for at in 0..notes {
        let doc = format!("doc:{at:05}");
        seeded = seeded
            .assert(fact("doc/title", &doc, note(at, "t"))?)
            .assert(fact("doc/note", &doc, note(at, "n"))?.at(place(at)));
    }
    for at in 0..effects {
        let rule = effect(at)?;
        seeded = match at % (layers + 1) {
            0 => seeded.assert(rule),
            line => seeded.assert(rule.at(names[line - 1].clone())),
        };
    }
    seeded.commit().publish().perform(&site.operator).await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("pushed")?;

    simulation::lockstep(true);
    simulation::reset_tally();
    let mut phases = Vec::new();
    let (client, operator) = site.mount("stack-syncs").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    for round in 0..5 {
        site.branch
            .pull(Download::Everything)
            .perform(&site.operator)
            .await?;
        let theirs = site.branch.stack().perform(&site.operator).await?;
        theirs
            .sync(Download::Everything)
            .perform(&site.operator)
            .await?;
        let mut written = theirs.transaction();
        for at in 0..20 {
            let doc = format!("doc:{:05}", (at * 89 + 503 + round * 911) % notes);
            written = written.assert(fact("doc/note", &doc, note(round, "theirs"))?.at(place(at)));
        }
        written.commit().publish().perform(&site.operator).await?;
        site.branch.push().perform(&site.operator).await?;
        measured("sync", &mut phases, async {
            stack
                .sync(Download::MinimalRanges)
                .perform(&operator)
                .await?;
            Ok(())
        })
        .await?;
    }
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    phases
        .into_iter()
        .map(|phase| phase.round_trips.context("a sync counts its chain"))
        .collect()
}

/// A sync that brings what another replica wrote looks the rules up that
/// watch what it writes at its end, and waits for no block to do so where the
/// replica holds another that answers: the index by attribute, which files
/// the same rows, or the answer that no effect is stored at all. The most each
/// takes is what it took when every commit read those rows whole.
#[test]
fn it_waits_for_no_index_of_rules_where_it_holds_the_other() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    let mut dearer = Vec::new();
    for (notes, layers, effects, most) in [
        (200, 1, 0, [3, 5, 3, 4, 3]),
        (200, 1, 3, [3, 5, 3, 5, 3]),
        (200, 1, 300, [4, 5, 5, 3, 4]),
        (200, 3, 0, [3, 4, 3, 4, 4]),
        (200, 3, 3, [3, 4, 3, 5, 4]),
        (500, 3, 3, [3, 4, 3, 5, 4]),
    ] {
        let took = Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(syncs(notes, layers, effects))?;
        if took.iter().zip(most).any(|(took, most)| *took > most) {
            dearer.push((notes, layers, effects, took, most));
        }
    }
    assert!(
        dearer.is_empty(),
        "notes, layers, effects, round trips, the most allowed: {dearer:#?}"
    );
    Ok(())
}
