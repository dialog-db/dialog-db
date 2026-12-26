//! What an `unless` costs a cold replica where it is asked of many rows and
//! names numbers of another type than theirs (#1437): one read decides the
//! rows. Two kinds of row it leaves to a read of their own, one with a value
//! absent and one with a number written out, and those are counted too.

// One writer commits here, so no commit loses its branch's race.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Relation as CorpusRelation, Value};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeStatement, Cardinality, Negation, Premise, Proposition, Relation};
use dialog_remote_fs::simulation;
use dialog_repository::Download;
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

/// The things asked, each with one number under `k/size` and one under
/// `k/limit`.
const THINGS: usize = 1_500;

fn fact(the: &str, at: usize, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: format!("item:{at:05}").parse()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

fn read(the: &str, is: Json) -> Result<Proposition> {
    Ok(serde_json::from_value(json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var("e"), "is": is }
    }))?)
}

/// What the `unless` names the limit by.
#[derive(Clone, Copy, Debug)]
enum Named {
    /// The thing's size, where its limit is the size and this much.
    Size(f64),
    /// A value every other thing has, its size, and the rest have absent;
    /// or that all have absent.
    Optional { half: bool },
    /// The number seven written out, the size and the limit of each.
    Seven,
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// What the things without the limit `named` cost a fresh client.
async fn read_cold(named: Named, ahead: bool) -> Result<(Vec<PremiseRow>, PhaseReport)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-negated"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    let mut transaction = site.branch.transaction();
    for at in 0..THINGS {
        let (size, limit) = match named {
            Named::Size(above) => (at, Value::Float(at as f64 + above)),
            Named::Optional { .. } => (at, Value::UnsignedInt(at as u128)),
            Named::Seven => (7, Value::UnsignedInt(7)),
        };
        let size = Value::UnsignedInt(size as u128);
        transaction = transaction
            .assert(fact("k/body", at, Value::String(format!("{at:0>200}")))?)
            .assert(fact("k/size", at, size.clone())?)
            .assert(fact("k/limit", at, limit)?);
        if matches!(named, Named::Optional { half: true }) && at % 2 == 0 {
            transaction = transaction.assert(fact("k/own", at, size)?);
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
        .context("the values are pushed")?;

    let (size, limit) = match named {
        Named::Size(_) => (var("v"), var("v")),
        Named::Optional { .. } => (var("v"), var("o")),
        Named::Seven => (json!(7), json!(7)),
    };
    let mut premises = vec![Premise::Assert(read("k/size", size)?)];
    if let Named::Optional { .. } = named {
        premises.push(Premise::Assert(serde_json::from_value(json!({
            "assert": { "the": { "symbol:": "k/own" }, "cardinality": "one", "optional": true },
            "where": { "of": var("e"), "is": var("o") }
        }))?));
    }
    premises.push(Premise::Unless(Negation(read("k/limit", limit)?)));
    let query = PremiseQuery::new(premises, ["e"])?;

    site.unshaped = !ahead;
    simulation::lockstep(true);
    simulation::reset_tally();
    let (client, operator) = site.mount("negated").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let mut phases = Vec::new();
    let rows: Result<Vec<PremiseRow>> = measured("read", &mut phases, async {
        Ok(client
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?)
    })
    .await;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    let phase = phases.pop();
    Ok((rows?, phase.context("the read is measured")?))
}

/// One test, since the requests are counted for the whole process.
#[test]
fn it_asks_an_unless_of_many_rows_in_few_round_trips() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    let optional = |half| Named::Optional { half };
    let mut wrong = Vec::new();
    for (named, kept, most) in [
        // Whole floats are the sizes' own numbers, and 4.3 is no 4: the one
        // read decides both.
        (Named::Size(0.0), 0, 5),
        (Named::Size(0.3), THINGS, 5),
        // These are asked thing by thing, beside the read of the optional
        // value before the `unless`.
        (optional(false), THINGS, 23),
        (optional(true), THINGS / 2, 24),
        (Named::Seven, 0, 6),
    ] {
        for ahead in [false, true] {
            let (rows, phase) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()?
                .block_on(read_cold(named, ahead))?;
            let trips = phase.round_trips.context("the read counts its chain")?;
            let rows = rows.len();
            println!("COST {named:?} ahead={ahead}: {trips} trips, {rows} rows");
            if rows != kept || trips > most {
                wrong.push(format!(
                    "{named:?}, reading ahead {ahead}: {rows} rows of {kept}, {trips} trips of {most}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}
