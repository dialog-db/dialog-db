//! A read looks for the rules of its relation and of the keyed collection
//! the relation is an entry of at once: where the two keys lie in two
//! leaves of the index, a cold read asks for one block more and waits no
//! longer, and where they lie in one, it asks for no block twice.
//!
//! The stored facts of the relation are read beside the lookups, as they
//! are read whatever those find. Here none are stored, so the leaf they
//! would lie on is one request beside the path of the rest.
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{DeductiveRule, Premise, Proposition};
use dialog_remote_fs::simulation;
use dialog_repository::Download;
use serde_json::{Value as Json, json};

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

/// The rules deriving a relation of the domain `wide`, enough for its part
/// of the index to span leaves.
const WIDE: usize = 1000;

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn premise(the: &str, value: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "one" },
        "where": { "of": variable("p"), "is": variable(value) }
    })
}

/// `the` for each `bug/rank`.
fn rule(the: &str) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("rank")
        }],
        "when": [premise("bug/rank", "rank")]
    }))?;
    Ok(descriptor.compile()?)
}

/// The round trips and the requests of a cold read of each relation, over
/// one space, each on a replica of its own that fetches only what it asks.
#[tokio::test(start_paused = true)]
async fn it_looks_two_keys_in_two_leaves_up_in_the_trips_of_one() -> Result<()> {
    let _counting = crate::COUNTING.lock().await;
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1000,
        commits: 4,
        members: 5,
        network: None,
        network_label: "rule-lookup".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-rule-lookup"),
        seed: DEFAULT_SEED,
    };
    let _entropy = entropy::seed(scenario.seed);
    let site = Site::seed(&scenario).await?;
    let mut transaction = site.branch.transaction().assert(rule("narrow/only")?);
    for name in 0..WIDE {
        transaction = transaction.assert(rule(&format!("wide/r{name}"))?);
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

    simulation::lockstep(true);
    simulation::reset_tally();
    let mut phases = Vec::new();
    for the in ["narrow/only", "wide/r500"] {
        let (client, operator) = site.mount(&the.replace('/', "-")).await?;
        client
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        let read = Premise::Assert(serde_json::from_value::<Proposition>(premise(
            the, "value",
        ))?);
        let query = PremiseQuery::new(vec![read], ["p", "value"])?.this("p")?;
        let rows = measured(the, &mut phases, async {
            Ok(client
                .query()
                .select(query)
                .perform(&operator)
                .try_vec()
                .await?
                .len())
        })
        .await?;
        assert_eq!(rows, scenario.entities);
    }
    simulation::lockstep(false);
    let _ = std::fs::remove_dir_all(&site.run_dir);

    let mut costs = Vec::new();
    for phase in phases {
        let trips = phase.round_trips.context("the phase counts its chain")?;
        assert_eq!(phase.duplicate_requests, 0, "no block is asked for twice");
        costs.push((trips, phase.traffic.requests));
    }
    let [one_leaf, two_leaves] = costs[..] else {
        anyhow::bail!("two reads, two costs: {costs:?}");
    };
    assert_eq!(
        one_leaf.1,
        one_leaf.0 + 2,
        "both lookups walk one path, the stored facts are one leaf beside it, and a range that \
         goes on into a second leaf has both in one trip: {costs:?}"
    );
    assert_eq!(
        two_leaves.1,
        one_leaf.1 + 1,
        "the second leaf is a request of its own: {costs:?}"
    );
    assert_eq!(two_leaves.0, one_leaf.0, "and no trip: {costs:?}");
    Ok(())
}
