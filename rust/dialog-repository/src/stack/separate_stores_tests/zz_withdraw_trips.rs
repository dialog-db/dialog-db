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
    a.commit(changes).await?;
    let (in_layer, written) = many("a");
    a.commit(in_layer).await?;
    let mut effect = Changes::new();
    seen_note()?.assert(&mut effect);
    arrive(a.stack.primary(), &a.operator, effect).await?;
    a.stack.repoint(&a.operator).await?;
    a.sync(Download::MinimalRanges).await?;
    b.pull().await?;
    // The mark is set where every layer reads, and what comes after it waits.
    b.write("b1").await?;
    a.write("a1").await?;
    a.write("a2").await?;
    a.sync(Download::MinimalRanges).await?;
    b.pull().await?;

    // The counting answers a node read by itself, so what is away stands around it.
    let counting = Counting::new(b.operator.clone());
    let env = Failing::new(counting.clone());
    let failing = env.clone();
    let own = b.stack.pointed(&notes()).expect("the layer of b");
    failing.fault(Blake3Hash::from(*own.tree.hash()), Fault::Away);
    let at = a.stack.pointed(&notes()).expect("the layer");
    let blocks = reachable_blocks(&a.operator, a.stack.primary().of(), [Blake3Hash::from(*at.tree.hash())]).await?;
    for block in blocks {
        failing.fault(block, Fault::Away);
    }
    // What is held in memory would answer for a layer that is away.
    crate::HeldCaches::of(&b.operator).clear();
    let branch = b.repository.branch("main").open().perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    // The effect is asked for while its layer is away, so it waits.
    stack.transaction().assert(ping(&written[1])).commit().publish().perform(&env).await?;
    assert!(failing.failed() > 0, "the layer was tried");
    crate::HeldCaches::of(&b.operator).clear();
    let mut changes = Changes::new();
    rule(rules / 2)?.retract(&mut changes);
    WITHDREW_OFF.store(off, Ordering::SeqCst);
    WITHDREW_EARLY.store(early, Ordering::SeqCst);
    let ran = WITHDREW_RAN.load(Ordering::SeqCst);
    let before = counting.count("hydrate::Hydrate");
    let work = stack.transaction().assert(changes).commit().publish().perform(&env);
    let (done, rounds) = counting.rounds(Order::Together, work).await;
    WITHDREW_OFF.store(false, Ordering::SeqCst);
    WITHDREW_EARLY.store(false, Ordering::SeqCst);
    done?;
    assert!(WITHDREW_RAN.load(Ordering::SeqCst) > ran, "a rule waits as this one is taken back");
    Ok((rounds, counting.count("hydrate::Hydrate") - before))
}

#[tokio::test]
async fn zz_trips_of_a_retraction_while_an_effect_waits() -> Result<()> {
    for facts in [300] {
        for rules in [40, 400, 1500] {
            for at in 0..4 {
                let with = trips(facts, rules, false, false, at).await?;
                let without = trips(facts, rules, true, false, at).await?;
                let early = trips(facts, rules, false, true, at).await?;
                println!("facts {facts} rules {rules} seed {at}: without {without:?} with {with:?} early {early:?}");
            }
        }
    }
    Ok(())
}
