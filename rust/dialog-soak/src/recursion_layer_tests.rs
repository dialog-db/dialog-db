//! What reading a relation a cycle of rules derives costs a cold replica,
//! by the layer each premise of the rules reads (#1261).

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

/// The links of a chain.
const DEPTH: usize = 12;

/// The chains.
const CHAINS: usize = 100;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `the` from `of` to `is`, `layer` an entity, or none for every
/// layer.
fn read(the: &str, of: &str, is: &str, layer: Option<&str>) -> Json {
    let mut read = json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": var(is) }
    });
    if let Some(layer) = layer {
        read["where"]["in"] = json!({ "entity:": layer });
    }
    read
}

/// `reach` of `next`: each hop read in `hop`, and what it derives in `own`.
fn rules(hop: Option<&str>, own: Option<&str>) -> Result<Vec<DeductiveRule>> {
    let deduced = json!({ "with": {
        "reach": { "the": "graph/reach", "as": "entity:", "cardinality": "many" }
    }});
    [
        json!([read("graph/next", "this", "reach", hop)]),
        json!([
            read("graph/reach", "this", "by", own),
            read("graph/next", "by", "reach", hop)
        ]),
    ]
    .into_iter()
    .map(|when| {
        let rule: DeductiveRuleDescriptor =
            serde_json::from_value(json!({ "deduce": deduced, "when": when }))?;
        Ok(rule.compile()?)
    })
    .collect()
}

fn link(from: String, to: String) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from("graph/next".parse::<CorpusRelation>()?),
        of: from.parse()?,
        is: Value::Entity(to.parse()?),
        cardinality: Some(Cardinality::Many),
    })
}

/// What reading every pair costs a fresh client, the premises reading as
/// `hop` and `own` say and the read as `asked` does. `split` keeps every
/// other link in a durable layer.
async fn read_cold(
    hop: Option<&str>,
    own: Option<&str>,
    asked: Option<&str>,
    split: bool,
) -> Result<(usize, PhaseReport)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-recursion-layer"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    let durable: Entity = "memory:far".parse()?;
    let declared = LayerDeclaration::new(durable.clone(), LayerType::Branch);
    let rules = rules(hop, own)?;
    site.branch
        .transact(async |transaction| {
            let mut transaction = transaction.assert(declared.clone());
            for rule in &rules {
                transaction = transaction.assert(rule);
            }
            Ok::<_, CommitError>(transaction)
        })
        .perform(&site.operator)
        .await?;
    let stack = site.branch.stack().perform(&site.operator).await?;
    let mut transaction = stack.transaction();
    for chain in 0..CHAINS {
        for at in 0..DEPTH {
            let node = |at| format!("node:{chain:0>40}-{at:0>40}");
            let link = link(node(at), node(at + 1))?;
            transaction = match split && at % 2 == 1 {
                true => transaction.assert(link.at(durable.clone())),
                false => transaction.assert(link),
            };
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
        .context("the links are pushed")?;

    let asked: Proposition = serde_json::from_value(read("graph/reach", "from", "to", asked))?;
    let query = PremiseQuery::new(vec![Premise::Assert(asked)], ["from", "to"])?;
    site.unshaped = true;
    simulation::lockstep(true);
    simulation::reset_tally();
    let (client, operator) = site.mount("recursion-layer").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    let mut phases = Vec::new();
    let rows: Result<Vec<PremiseRow>> = measured("read", &mut phases, async {
        Ok(stack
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
    let rows = rows?;
    Ok((rows.len(), phase.context("the read is measured")?))
}

/// The rows, the round trips and the requests of [`read_cold`], on tokio's
/// paused clock as the soak binary runs.
fn cost(
    hop: Option<&str>,
    own: Option<&str>,
    asked: Option<&str>,
    split: bool,
) -> Result<(usize, u64, u64)> {
    let (rows, phase) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?
        .block_on(read_cold(hop, own, asked, split))?;
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((rows, trips, phase.traffic.requests))
}

/// A recursion whose premises read the primary takes no more than one whose
/// premises read every layer, and one that says so of its own relation no
/// more than one that does not. `split` finds the 600 pairs one link apart.
/// Among the requests is the leaf that holds the rules' bodies, which lie
/// together and apart from the facts.
///
/// The requests are counted for the whole process, so it takes its turn with
/// the other tests that count them.
#[test]
fn it_reads_a_recursion_for_the_cost_of_the_layers_it_names() -> Result<()> {
    const PRIMARY: Option<&str> = Some("memory:");
    let _counting = crate::COUNTING.blocking_lock();
    for (split, hop, own, asked, rows, most) in [
        (false, None, None, None, 7800, (7, 12)),
        (false, None, None, PRIMARY, 7800, (7, 12)),
        (false, PRIMARY, None, None, 7800, (8, 13)),
        (false, PRIMARY, PRIMARY, PRIMARY, 7800, (8, 13)),
        (true, None, None, None, 7800, (7, 13)),
        (true, None, None, PRIMARY, 7800, (7, 13)),
        (true, PRIMARY, None, None, 600, (8, 10)),
        (true, PRIMARY, PRIMARY, PRIMARY, 600, (8, 9)),
    ] {
        let read = format!("split {split}, hop {hop:?}, own {own:?}, asked {asked:?}");
        let (found, trips, requests) = cost(hop, own, asked, split)?;
        assert_eq!(found, rows, "{read}");
        assert!(
            trips <= most.0 && requests <= most.1,
            "{trips} trips and {requests} requests: {read}"
        );
    }
    Ok(())
}
