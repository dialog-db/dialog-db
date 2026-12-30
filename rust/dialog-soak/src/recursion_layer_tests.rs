//! What reading a relation a cycle of rules derives costs a cold replica,
//! by the layer each premise of the rules reads (#1261), and what reads
//! joined over two layers do.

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

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// The links of every chain, each with whether it is kept in a durable layer:
/// every other one where they are `split`.
fn chains(split: bool) -> Result<Vec<(AttributeStatement, bool)>> {
    let node = |chain, at| format!("node:{chain:0>40}-{at:0>40}");
    let links = (0..CHAINS).flat_map(|chain| (0..DEPTH).map(move |at| (chain, at)));
    links
        .map(|(chain, at)| {
            let next = Value::Entity(node(chain, at + 1).parse()?);
            let link = fact("graph/next", &node(chain, at), next)?;
            Ok((link, split && at % 2 == 1))
        })
        .collect()
}

/// What selecting `names` of `reads` costs a fresh client, over `rules` and
/// `facts`, those marked in a durable layer.
async fn read_cold(
    rules: Vec<DeductiveRule>,
    facts: Vec<(AttributeStatement, bool)>,
    reads: Vec<Json>,
    names: &[&str],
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
    for (fact, apart) in facts {
        transaction = match apart {
            true => transaction.assert(fact.at(durable.clone())),
            false => transaction.assert(fact),
        };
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
        .context("the facts are pushed")?;

    let premises = reads.into_iter().map(|read| {
        let read: Proposition = serde_json::from_value(read)?;
        Ok(Premise::Assert(read))
    });
    let query = PremiseQuery::new(premises.collect::<Result<_>>()?, names.iter().copied())?;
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
    rules: Vec<DeductiveRule>,
    facts: Vec<(AttributeStatement, bool)>,
    reads: Vec<Json>,
    names: &[&str],
) -> Result<(usize, u64, u64)> {
    let (rows, phase) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?
        .block_on(read_cold(rules, facts, reads, names))?;
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((rows, trips, phase.traffic.requests))
}

/// A recursion whose premises read the primary takes no more than one whose
/// premises read every layer, and one that says so of its own relation no
/// more than one that does not. `split` finds the 600 pairs one link apart.
///
/// The requests are counted for the whole process, so it takes its turn with
/// the other tests that count them.
#[test]
fn it_reads_a_recursion_for_the_cost_of_the_layers_it_names() -> Result<()> {
    const PRIMARY: Option<&str> = Some("memory:");
    let _counting = crate::COUNTING.blocking_lock();
    for (split, hop, own, asked, rows, most) in [
        (false, None, None, None, 7800, (8, 12)),
        (false, None, None, PRIMARY, 7800, (8, 12)),
        (false, PRIMARY, None, None, 7800, (8, 12)),
        (false, PRIMARY, PRIMARY, PRIMARY, 7800, (8, 12)),
        (true, None, None, None, 7800, (9, 13)),
        (true, None, None, PRIMARY, 7800, (9, 13)),
        (true, PRIMARY, None, None, 600, (8, 9)),
        (true, PRIMARY, PRIMARY, PRIMARY, 600, (8, 8)),
    ] {
        let read = format!("split {split}, hop {hop:?}, own {own:?}, asked {asked:?}");
        let reach = vec![self::read("graph/reach", "from", "to", asked)];
        let (found, trips, requests) =
            cost(rules(hop, own)?, chains(split)?, reach, &["from", "to"])?;
        assert_eq!(found, rows, "{read}");
        assert!(
            trips <= most.0 && requests <= most.1,
            "{trips} trips and {requests} requests: {read}"
        );
    }
    Ok(())
}

/// Reads joined on a thing of the primary, the last of them in a durable layer,
/// wait no longer than they did when each lookup in the primary walked that
/// layer too: it brings what the last one reads there.
#[test]
fn it_reads_a_thing_in_two_layers_for_the_trips_of_one_walk() -> Result<()> {
    const PRIMARY: Option<&str> = Some("memory:");
    const THINGS: usize = 3000;
    let _counting = crate::COUNTING.blocking_lock();
    let node = |at: usize| format!("node:{:0>40}", (at * 7919) % 100_003);
    let mut facts = Vec::new();
    for at in 0..THINGS {
        let next = Value::Entity(node((at * 31 + 7) % THINGS).parse()?);
        facts.push((fact("graph/next", &node(at), next)?, at % 5 == 0));
        let text = Value::String(format!("{at:0>200}"));
        facts.push((fact("graph/text", &node(at), text)?, at % 10 == 1));
    }
    let reads = vec![
        read("graph/next", "x", "y", PRIMARY),
        read("graph/next", "y", "z", PRIMARY),
        read("graph/text", "x", "t", Some("memory:far")),
    ];
    let (found, trips, _) = cost(Vec::new(), facts, reads, &["x", "y", "z", "t"])?;
    assert_eq!(found, 300);
    assert!(trips <= 7, "{trips} trips");
    Ok(())
}
