//! The round trips of a commit that retracts a rule while an effect waits,
//! with the read #1790 adds and without it.

use super::*;
use crate::helpers::{Counting, Order};
use crate::repository::branch::transaction::{WITHDREW_EARLY, WITHDREW_OFF, WITHDREW_RAN};
use dialog_query::DeductiveRule;
use std::sync::atomic::Ordering;

fn rule(at: usize) -> Result<DeductiveRule> {
    let concept = |the: String| serde_json::json!({ "with": { "v": { "the": the, "as": "boolean:" } } });
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": concept(format!("doc/r{at}")),
        "when": [{
            "assert": concept(format!("doc/base{at}")),
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))?)
}

async fn trips(facts: usize, rules: usize, off: bool, early: bool, at: u64) -> Result<(Vec<usize>, u64)> {
    let seed = Seed::new(1_790_100 + at);
    let _entropy = seed.entropy();
    let (a, b) = pair(apart(&seed, volatile_peers(&seed, 2).await).await?);
    let mut changes = Changes::new();
    for id in 0..facts {
        for the in ["aa/filler", "doc/filler", "zz/filler"] {
            let is = Value::String(format!("{id} {}", "x".repeat(300)));
            changes.associate(the.parse()?, format!("{}:{id}", &the[..2]).parse()?, is, Cardinality::One);
        }
    }
    for at in 0..rules {
        rule(at)?.assert(&mut changes);
    }
    LayerDeclaration::new(notes(), LayerType::Branch).assert(&mut changes);
    a.commit(changes).await?;
    a.stack.repoint(&a.operator).await?;
    let mut noted_in_layer = Changes::new();
    seen_note()?.assert(&mut noted_in_layer);
    a.commit(noted_in_layer.into_layer(notes())).await?;
    a.sync(Download::MinimalRanges).await?;
    b.stack.primary().pull(Download::MinimalRanges).perform(&b.operator).await?;
    // The mark is set where every layer reads, and what comes after it waits.
    b.write("b1").await?;
    a.write("a1").await?;
    a.write("a2").await?;
    a.sync(Download::MinimalRanges).await?;
    b.stack.primary().pull(Download::MinimalRanges).perform(&b.operator).await?;

    let failing = Failing::new(b.operator.clone());
    let at = a.stack.pointed(&notes()).expect("the layer");
    let blocks = reachable_blocks(&a.operator, a.stack.primary().of(), [Blake3Hash::from(*at.tree.hash())]).await?;
    for block in blocks {
        failing.fault(block, Fault::Away);
    }
    let env = Counting::new(failing.clone());
    let branch = b.repository.branch("main").open().perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    let mut changes = Changes::new();
    rule(rules / 2)?.retract(&mut changes);
    WITHDREW_OFF.store(off, Ordering::SeqCst);
    WITHDREW_EARLY.store(early, Ordering::SeqCst);
    let ran = WITHDREW_RAN.load(Ordering::SeqCst);
    let work = stack.transaction().assert(changes).commit().publish().perform(&env);
    let (done, rounds) = env.rounds(Order::Together, work).await;
    WITHDREW_OFF.store(false, Ordering::SeqCst);
    WITHDREW_EARLY.store(false, Ordering::SeqCst);
    assert!(WITHDREW_RAN.load(Ordering::SeqCst) > ran, "a rule waits as this one is taken back");
    done?;
    assert!(failing.failed() > 0, "the layer was tried, and an effect waits");
    Ok((rounds, failing.failed()))
}

#[tokio::test]
async fn zz_trips_of_a_retraction_while_an_effect_waits() -> Result<()> {
    for facts in [10, 300, 2000] {
        for rules in [1, 40] {
            for at in 0..6 {
                let with = trips(facts, rules, false, false, at).await?;
                let without = trips(facts, rules, true, false, at).await?;
                let early = trips(facts, rules, false, true, at).await?;
                println!("facts {facts} rules {rules} seed {at}: without {without:?} with {with:?} early {early:?}");
            }
        }
    }
    Ok(())
}
