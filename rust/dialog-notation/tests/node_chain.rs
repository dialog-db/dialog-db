//! What a rule a peer wrote costs a replica that answers node commands: a
//! rule that answers a node's fetch with its fetch sends no request more
//! (#2209).
//!
//! Native only: the requests are counted by the simulated remote's ledger.
//! That such a chain ends, on every platform, is held by the `chain_tests` of
//! `dialog-repository`.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Result, ensure};
use dialog_corpus::{Entity, Relation, Value};
use dialog_query::{AttributeStatement, InductiveRule};
use dialog_remote_fs::simulation;
use dialog_repository::holdings::{self, FETCH, FETCHED, PROBE, PROBED};
use serde_json::json;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;

/// The rule that invokes `(?this the ?is)` for each `(?this heard ?is)`.
fn invokes(the: &str, heard: &str) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "is": { "the": the, "as": "Entity", "in": "channel:" } } },
        "when": [{
            "assert": { "with": { "is": { "the": heard, "as": "Entity" } } },
            "where": { "this": var("this"), "is": var("is") }
        }]
    }))?)
}

/// A replica pulls rules that begin with a fetch, or a probe, of a node nobody
/// holds, and answer each with the next. One command there ends in as many
/// steps as there are questions, and sends the requests of one fetch.
#[tokio::test(start_paused = true)]
async fn it_sends_the_requests_of_one_fetch() -> Result<()> {
    let mut sent = Vec::new();
    let mut together = 0;
    let chains: [&[(&str, &str)]; 4] = [
        &[],
        &[(FETCH, FETCHED)],
        &[(PROBE, FETCHED), (FETCH, PROBED)],
        &[(PROBE, PROBED)],
    ];
    for chain in chains {
        let origin = Origin::counting().await?;
        let writer = &origin.writer;
        let begins = match chain {
            [(PROBE, PROBED)] => PROBE,
            _ => FETCH,
        };
        let author = origin.branch.stack().perform(writer).await?;
        let mut stored = author.assert(invokes(begins, "xyz.look/into")?);
        for (the, heard) in chain {
            stored = stored.assert(invokes(the, heard)?);
        }
        stored.perform(writer).await?;

        let (reader, branch) = origin.replica().await?;
        let stack = branch.stack().perform(&reader).await?;
        holdings::provide(&stack, reader.clone())?;
        // What the rules themselves cost to read is read before.
        let look = |of: &str, is: Entity| -> Result<AttributeStatement> {
            Ok(AttributeStatement {
                the: "xyz.look/into".parse::<Relation>()?.into(),
                of: of.parse()?,
                is: Value::Entity(is),
                cardinality: None,
            })
        };
        stack
            .invoke(look("cmd:0", "user:x".parse()?)?)
            .perform(&reader)
            .await?;

        let before = simulation::get_ledger().requests();
        let node = Entity::from_node(&[7u8; 32])?;
        let report = stack.invoke(look("cmd:1", node)?).perform(&reader).await?;
        let mut effect = report.effect().perform(&reader).await?;
        let mut steps = 1;
        while effect.remaining() {
            ensure!(steps < 8, "{chain:?} does not end");
            effect = effect.effect().perform(&reader).await?;
            steps += 1;
        }
        sent.push(simulation::get_ledger().requests() - before);

        // Three commands that ask in one step for a node nobody holds either.
        if chain.is_empty() {
            let before = simulation::get_ledger().requests();
            let node = Entity::from_node(&[8u8; 32])?;
            let report = stack
                .invoke(look("cmd:2", node.clone())?)
                .invoke(look("cmd:3", node.clone())?)
                .invoke(look("cmd:4", node)?)
                .perform(&reader)
                .await?;
            let effect = report.effect().perform(&reader).await?;
            assert_eq!(effect.answered().len(), 3, "each is answered");
            together = simulation::get_ledger().requests() - before;
        }
    }
    let [fetch, again, turns, probe] = sent.as_slice() else {
        unreachable!("one count a chain")
    };
    assert!(*fetch > 0, "a fetch asks the remote");
    assert_eq!(together, *fetch, "three that ask in one step");
    assert_eq!(again, fetch, "a fetch answered with a fetch");
    assert_eq!(turns, fetch, "a fetch and a probe that answer each other");
    assert_eq!(*probe, 0, "a probe asks nobody");
    Ok(())
}
