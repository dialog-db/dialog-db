//! What a negated fact costs a replica that holds none of the tree. A fact
//! of several relations under `unless` leaves out what holds every one of
//! them, and none waits for another: it takes no more round trips than a
//! negation of each relation does.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{Negation, Premise, Proposition};
use serde_json::{Map, Value as Json, json};

use super::cold_listing_tests::Upstream;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The entities upstream holds: more than twice what a read of one relation
/// may take beside the look-ups of the fewest asked, so that both ways of
/// asking end first in some of the cases.
const CARDS: usize = 5_000;

/// How many entities are asked for: below 16 a negation looks each up, from
/// there on it reads the relation at once where that is not much larger.
const ASKED: [usize; 4] = [10, 16, 40, 100];

/// What `card/a` and `card/c` hold of the entity `at`.
fn held(at: usize) -> (u8, u8) {
    let c = match at {
        at if at.is_multiple_of(500) => 9,
        at if at.is_multiple_of(3) => 3,
        _ => 4,
    };
    (5 + (at % 2) as u8, c)
}

/// Whether `at` is one of the handful that `aside/few` holds of, the first
/// of the entities asked among them.
fn is_few(at: usize) -> bool {
    at.is_multiple_of(CARDS / 4)
}

/// Whether `at` is one of `asked` entities, which lie apart and are of both
/// values of `card/a`.
fn is_asked(at: usize, asked: usize) -> bool {
    let step = CARDS / asked - 1;
    at.is_multiple_of(step) && at / step < asked
}

/// The premise reading `fields` of one entity: the attribute premise of one
/// relation, a concept of several.
fn read(fields: &[(&str, Json)]) -> Result<Proposition> {
    let this = json!({ "?": { "name": "this" } });
    let read = match fields {
        [(the, is)] => json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": this, "is": is }
        }),
        _ => {
            let mut with = Map::new();
            let mut terms = Map::from_iter([("this".to_string(), this)]);
            for (the, is) in fields {
                with.insert(
                    the.to_string(),
                    json!({ "the": the, "cardinality": "many" }),
                );
                terms.insert(the.to_string(), is.clone());
            }
            json!({ "assert": { "with": with }, "where": terms })
        }
    };
    Ok(serde_json::from_value(read)?)
}

/// An upstream of the cards: one commit, or a commit of the primary and one
/// of each of two durable layers.
async fn upstream(layers: &[Entity]) -> Result<Upstream> {
    let mut written: Vec<Vec<Instruction>> = vec![Vec::new(); layers.len() + 1];
    for at in 0..CARDS {
        let (a, c) = held(at);
        let mut facts = vec![("card/a".to_string(), a), ("card/c".to_string(), c)];
        if is_few(at) {
            facts.push(("aside/few".to_string(), 1));
        }
        for asked in ASKED {
            if is_asked(at, asked) {
                facts.push((format!("card/go{asked}"), 1));
            }
        }
        let commit = at % written.len();
        for (the, is) in facts {
            written[commit].push(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: format!("id:{at}").parse()?,
                    is: Value::UnsignedInt(is.into()),
                },
                Cardinality::Many,
            ));
        }
    }
    Upstream::new(
        written.into_iter().map(Changes::from_iter).collect(),
        layers,
    )
    .await
}

/// How many of `asked` entities pass `unless`, and the round trips that
/// takes a new replica of `upstream`, fetching `ahead` or not.
async fn cold(
    upstream: &Upstream,
    layered: bool,
    asked: usize,
    ahead: bool,
    unless: &[Proposition],
) -> Result<(usize, u64)> {
    let (branch, env) = upstream.replica().await?;
    let env = env.in_rounds();
    let env = if ahead { env } else { env.on_demand() };
    let go = format!("card/go{asked}");
    let mut premises = vec![Premise::Assert(read(&[(&go, json!(1))])?)];
    premises.extend(unless.iter().cloned().map(Negation).map(Premise::Unless));
    let query = PremiseQuery::new(premises, ["this"])?;
    let rows = if layered {
        let stack = branch.stack().perform(&env).await?;
        env.reset();
        stack
            .query()
            .select(query)
            .perform(&env)
            .try_vec()
            .await?
            .len()
    } else {
        env.reset();
        branch
            .query()
            .select(query)
            .perform(&env)
            .try_vec()
            .await?
            .len()
    };
    Ok((rows, env.round_trips()))
}

/// What the two relations of the fact are asked for.
#[derive(Clone, Copy, Debug)]
enum Asked {
    /// A value many entities hold, of each.
    Given,
    /// Any value of the second.
    Any,
    /// A value of the second few entities hold.
    Rare,
    /// A relation that holds of a handful, before one that holds of all.
    Few,
}

/// One negated fact, read on demand, takes no more round trips than a negation
/// of each of its relations, nor than the read of a concept of both took before
/// (`concept`, for each of [`ASKED`], on demand and ahead, as [`Asked`]
/// lists them), and leaves out exactly what holds both.
async fn no_dearer(layers: &[&str], concept: [[[u64; 4]; 2]; 4]) -> Result<()> {
    let layers: Vec<Entity> = layers
        .iter()
        .map(|layer| layer.parse())
        .collect::<Result<_, _>>()?;
    let upstream = upstream(&layers).await?;
    let layered = !layers.is_empty();
    let mut dearer = Vec::new();
    for (asked, concept) in ASKED.into_iter().zip(concept) {
        for (ahead, concept) in [false, true].into_iter().zip(concept) {
            let kinds = [Asked::Given, Asked::Any, Asked::Rare, Asked::Few];
            for (kind, before) in kinds.into_iter().zip(concept) {
                let any = || json!({ "?": {} });
                let (a, c) = match kind {
                    Asked::Given => (("card/a", json!(5)), ("card/c", json!(3))),
                    Asked::Any => (("card/a", json!(5)), ("card/c", any())),
                    Asked::Rare => (("card/a", json!(5)), ("card/c", json!(9))),
                    Asked::Few => (("aside/few", json!(1)), ("card/c", any())),
                };
                let matches = |at: usize| match (held(at), kind) {
                    ((a, c), Asked::Given) => (a == 5, c == 3),
                    ((a, _), Asked::Any) => (a == 5, true),
                    ((a, c), Asked::Rare) => (a == 5, c == 9),
                    (_, Asked::Few) => (is_few(at), true),
                };
                let candidates = || (0..CARDS).filter(|at| is_asked(*at, asked));
                let both = candidates().filter(|at| matches(*at) != (true, true));
                let either = candidates().filter(|at| matches(*at) == (false, false));

                let together = [read(&[a.clone(), c.clone()])?];
                let apart = [read(&[a])?, read(&[c])?];
                let (one, trips) = cold(&upstream, layered, asked, ahead, &together).await?;
                let (two, most) = cold(&upstream, layered, asked, ahead, &apart).await?;
                let case = format!("{asked} asked, ahead: {ahead}, {kind:?}");
                assert_eq!((one, two), (both.count(), either.count()), "{case}");
                assert!(most > 0, "{case}: the read is cold");
                // Read ahead, all of it is a handful of trips, and what is
                // begun for nothing may count as one more, or two where one
                // relation's answer begins look-ups in the others.
                let more = match (ahead, kind) {
                    (false, _) => 0,
                    (true, Asked::Few) => 2,
                    (true, _) => 1,
                };
                if trips > most.min(before) + more {
                    dearer.push(format!("{case}: {trips} against {most} and {before}"));
                }
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_reads_one_negated_fact_in_no_more_trips_than_its_relations() -> Result<()> {
    let before = [
        [[12, 12, 12, 12], [3, 3, 3, 3]],
        [[19, 19, 31, 8], [6, 6, 8, 5]],
        [[29, 29, 32, 9], [7, 7, 9, 6]],
        [[6, 32, 31, 8], [5, 6, 8, 5]],
    ];
    no_dearer(&[], before).await
}

/// The same over three layers, the primary and two durable ones.
#[dialog_common::test]
async fn it_reads_one_negated_fact_of_a_stack_in_no_more_trips_than_its_relations() -> Result<()> {
    let before = [
        [[11, 11, 11, 11], [4, 4, 4, 4]],
        [[20, 20, 35, 7], [7, 8, 7, 6]],
        [[30, 30, 36, 8], [8, 9, 8, 7]],
        [[6, 33, 35, 7], [4, 8, 7, 6]],
    ];
    no_dearer(&["memory:one", "memory:two"], before).await
}
