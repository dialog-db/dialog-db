//! A join that looks a relation up which a rule derives, on a replica that
//! holds none of the tree: the read asks ahead for its next rows, as a scan
//! does, and does not wait for each leaf in turn.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Value};
use dialog_query::constraint::LessThan;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Constraint, Premise, Proposition, Term};
use serde_json::{Value as Json, json};

use super::cold_listing_tests::Upstream;
use crate::helpers::Order;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The entities upstream holds, few and five times as many.
const HELD: [usize; 2] = [1_000, 5_000];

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
    let (branch, env) = upstream.replica().await?;
    let env = if ahead { env } else { env.on_demand() };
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
/// asks for nothing ahead does. Without the look ahead the trips are those of
/// that read, and grow with every leaf the rows reach.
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
        assert_eq!(
            ahead.iter().sum::<usize>(),
            demanded.iter().sum::<usize>(),
            "{held} entities"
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

/// The premise `(?of the ?is)` read in the primary layer alone.
fn in_primary(the: &str, of: &str, is: &str) -> Json {
    let mut read = reads(the, is);
    read["where"]["of"] = var(of);
    read["where"]["in"] = json!({ "entity:": "memory:" });
    read
}

/// A read of one layer asks ahead in that layer alone. The entities it goes
/// to hold hundreds of facts in the other layers, which it never reads, of a
/// relation a rule derives and of one that is only stored.
#[dialog_common::test]
async fn it_asks_ahead_in_the_layer_it_reads_alone() -> Result<()> {
    const HELD: usize = 2_000;
    let layers: Vec<Entity> = vec!["memory:one".parse()?, "memory:two".parse()?];
    let entity = |at: usize| format!("id:{at:05}").parse::<Entity>();
    let fact = |the: &str, at: usize, is: Value| -> Result<Instruction> {
        let (the, of) = (the.parse()?, entity(at)?);
        Ok(Instruction::Assert(Fact { the, of, is }, Cardinality::Many))
    };
    let mut written = vec![Vec::new(); 3];
    for at in 0..HELD {
        let to = Value::Entity(entity(at * 7_919 % HELD)?);
        written[0].push(fact("card/to", at, to)?);
        for the in ["card/a", "card/b"] {
            written[0].push(fact(the, at, Value::UnsignedInt(at as u128 % 7))?);
        }
        if at % 40 == 0 {
            for other in &mut written[1..] {
                for more in 0..100 {
                    for the in ["made/a", "card/b"] {
                        other.push(fact(the, at, Value::UnsignedInt(1_000 + more))?);
                    }
                }
            }
        }
    }
    let mut commits: Vec<Changes> = written.into_iter().map(Changes::from_iter).collect();
    derives("made/a", &[reads("card/a", "a")])?
        .compile()?
        .assert(&mut commits[0]);
    let upstream = Upstream::new(commits, &layers).await?;

    for the in ["made/a", "card/b"] {
        let mut blocks = Vec::new();
        for ahead in [true, false] {
            let (branch, env) = upstream.replica().await?;
            let env = if ahead { env } else { env.on_demand() };
            let premises = [in_primary("card/to", "x", "y"), in_primary(the, "y", "a")]
                .into_iter()
                .map(|read| Ok(Premise::Assert(serde_json::from_value(read)?)))
                .collect::<Result<Vec<_>>>()?;
            let query = PremiseQuery::new(premises, ["x", "a"])?;
            let stack = branch.stack().perform(&env).await?;
            let session = stack.query();
            let rows = session.select(query).perform(&env).try_vec();
            let (rows, rounds) = env.rounds(Order::Together, rows).await;
            assert_eq!(rows?.len(), HELD, "{the}");
            assert!(!ahead || rounds.len() <= 6, "{the}: {rounds:?}");
            blocks.push(rounds.iter().sum::<usize>());
        }
        assert_eq!(blocks[0], blocks[1], "{the}: blocks ahead and on demand");
    }
    Ok(())
}

/// One read, counted over and over by `Counting::rounds`: a tool, which
/// prints what it counts and asserts nothing of it. Each count should be the
/// same.
#[dialog_common::test]
async fn it_counts_one_read_over_and_over() -> Result<()> {
    const HELD: usize = 2_000;
    let entity = |at: usize| format!("p:{}", 1_000_000 + at).parse::<Entity>();
    let mut written = Vec::new();
    for at in 0..HELD {
        for (the, is) in [
            ("card/k", Value::UnsignedInt(at as u128)),
            ("card/a", Value::UnsignedInt(at as u128 % 7)),
            ("card/b", Value::UnsignedInt(at as u128 % 7)),
            ("card/far", Value::Entity(entity(at * 7_919 % HELD)?)),
            ("card/next", Value::Entity(entity(at + 1)?)),
        ] {
            let (the, of) = (the.parse()?, entity(at)?);
            written.push(Instruction::Assert(Fact { the, of, is }, Cardinality::Many));
        }
    }
    let mut commits = vec![Changes::from_iter(written)];
    derives("made/a", &[reads("card/a", "a")])?
        .compile()?
        .assert(&mut commits[0]);
    let upstream = Upstream::new(commits, &[]).await?;
    for below in [30u128, 200] {
        for cardinality in ["one", "many"] {
            for ahead in [true, false] {
                let mut seen = std::collections::BTreeMap::<String, usize>::new();
                for turn in 0..20 {
                    let (branch, env) = upstream.replica().await?;
                    let env = if ahead { env } else { env.on_demand() };
                    let late = turn % 2 == 0;
                    let env = if late { env.late() } else { env };
                    let mut range = reads("card/k", "k");
                    range["assert"]["cardinality"] = json!(cardinality);
                    let limit = Term::Constant(Value::UnsignedInt(below));
                    let less = Constraint::LessThan(LessThan::new(Term::var("k"), limit));
                    let premises = vec![
                        Premise::Assert(serde_json::from_value(range)?),
                        Premise::Assert(Proposition::Constraint(less)),
                        Premise::Assert(serde_json::from_value(reads("made/a", "a"))?),
                    ];
                    let query = PremiseQuery::new(premises, ["x", "a"])?;
                    let session = branch.query();
                    let rows = session.select(query).perform(&env).try_vec();
                    let (rows, rounds) = env.rounds(Order::Together, rows).await;
                    assert_eq!(rows?.len() as u128, below);
                    let as_said = format!("late={late} {} {rounds:?}", rounds.len());
                    *seen.entry(as_said).or_default() += 1;
                }
                eprintln!("COUNTED {below} {cardinality} ahead={ahead} {seen:?}");
            }
        }
    }
    Ok(())
}
