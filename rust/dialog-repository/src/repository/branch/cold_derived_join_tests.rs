//! A join that looks a relation up which a rule derives, on a replica that
//! holds none of the tree: the read asks ahead for its next rows, as a scan
//! does, and does not wait for each leaf in turn.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Premise, Proposition};
use serde_json::{Value as Json, json};

use super::cold_listing_tests::Upstream;
use crate::helpers::Order;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The entities upstream holds, few and five times as many.
const HELD: [usize; 2] = [1_000, 5_000];

/// The rules the read finds: of `made/a`, `made/b` and `made/both`.
const RULES: usize = 3;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The premise `(?x the ?is)`.
fn reads(the: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var("x"), "is": var(is) }
    })
}

/// The rule that derives `(?x the ?a)` where `when` holds.
fn derives(the: &str, when: &[Json]) -> Result<DeduceDescriptor> {
    Ok(serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var("x"),
            "is": var("a")
        }],
        "when": when
    }))?)
}

/// An upstream of `held` entities, each of one `card/a` and one `card/b`,
/// over the primary and `layers`. A rule derives `made/a` of `card/a` and
/// another `made/both` of what holds `made/a` and `made/b`.
async fn upstream(held: usize, layers: &[Entity]) -> Result<Upstream> {
    let mut written: Vec<Vec<Instruction>> = vec![Vec::new(); layers.len() + 1];
    for at in 0..held {
        let commit = at % written.len();
        for (the, is) in [("card/a", at), ("card/b", at % 7)] {
            written[commit].push(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: format!("id:{at:05}").parse()?,
                    is: Value::UnsignedInt(is as u128),
                },
                Cardinality::Many,
            ));
        }
    }
    let mut commits: Vec<Changes> = written.into_iter().map(Changes::from_iter).collect();
    for (the, when) in [
        ("made/a", vec![reads("card/a", "a")]),
        ("made/b", vec![reads("card/b", "a")]),
        (
            "made/both",
            vec![reads("made/a", "a"), reads("made/b", "b")],
        ),
    ] {
        derives(the, &when)?.compile()?.assert(&mut commits[0]);
    }
    Upstream::new(commits, layers).await
}

/// The rows a read of `made/both` answers, and the blocks of each round trip
/// it takes a new replica of `upstream`, fetching ahead or not.
async fn cold(upstream: &Upstream, layered: bool, ahead: bool) -> Result<(usize, Vec<usize>)> {
    let (branch, env) = upstream.replica(ahead).await?;
    let read: Proposition = serde_json::from_value(reads("made/both", "a"))?;
    let query = PremiseQuery::new(vec![Premise::Assert(read)], ["x", "a"])?;
    let (rows, rounds) = if layered {
        let stack = branch.stack().perform(&env).await?;
        let session = stack.query();
        let rows = session.select(query).perform(&env).try_vec();
        env.rounds(Order::Together, rows).await
    } else {
        let session = branch.query();
        let rows = session.select(query).perform(&env).try_vec();
        env.rounds(Order::Together, rows).await
    };
    Ok((rows?.len(), rounds))
}

/// Asserts that over `layers` the read takes no more round trips than
/// `limits`, one for each of [`HELD`], and fetches the blocks a read that
/// asks for nothing ahead does, and no more than one for each rule beside
/// them, however many the rows: where the body of a rule is read, the block
/// the rule lies in by entity is asked for on a guess and not waited for.
/// Without the look ahead the trips are those of that read, and grow with
/// every leaf the rows reach.
async fn assert_asks_ahead(layers: &[&str], limits: [usize; 2]) -> Result<()> {
    let layers: Vec<Entity> = layers
        .iter()
        .map(|layer| layer.parse())
        .collect::<Result<_, _>>()?;
    let layered = !layers.is_empty();
    for (held, limit) in HELD.into_iter().zip(limits) {
        let upstream = upstream(held, &layers).await?;
        let (rows, ahead) = cold(&upstream, layered, true).await?;
        let (same, demanded) = cold(&upstream, layered, false).await?;
        assert_eq!((rows, same), (held, held));
        assert!(
            ahead.len() <= limit,
            "{held} entities took {} round trips, {ahead:?}, and {} on demand",
            ahead.len(),
            demanded.len()
        );
        let blocks = ahead.iter().sum::<usize>();
        let needed = demanded.iter().sum::<usize>();
        assert!(
            (needed..=needed + RULES).contains(&blocks),
            "{held} entities took {blocks} blocks, {ahead:?}, and {needed} on demand"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_asks_ahead_for_the_rows_of_a_derived_relation() -> Result<()> {
    assert_asks_ahead(&[], [7, 19]).await
}

/// The same over three layers, the primary and two durable ones.
#[dialog_common::test]
async fn it_asks_ahead_for_the_rows_of_a_derived_relation_of_a_stack() -> Result<()> {
    assert_asks_ahead(&["memory:one", "memory:two"], [5, 23]).await
}
