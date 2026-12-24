//! What a negated fact costs a replica that holds none of the tree. A fact
//! of several relations under `unless` leaves out what holds every one of
//! them, and none waits for another: it takes no more round trips than a
//! negation of each relation does.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{Negation, Premise, Proposition};
use serde_json::{Map, Value as Json, json};

use super::cold_listing_tests::replica;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The entities upstream holds, each with a value of `card/a` and `card/c`.
const CARDS: usize = 2_000;

/// What the negated relations of `at` hold: `5` or `6`, and `3` or `4`.
fn held(at: usize) -> (u8, u8) {
    (5 + (at % 2) as u8, 3 + u8::from(!at.is_multiple_of(3)))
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

/// How many of `asked` entities pass `unless`, and the round trips that
/// takes over a replica of `commits` commits, fetching `ahead` or not.
async fn cold(
    asked: usize,
    commits: usize,
    ahead: bool,
    unless: &[Proposition],
) -> Result<(usize, u64)> {
    let step = CARDS / asked;
    let mut written: Vec<Vec<Instruction>> = vec![Vec::new(); commits];
    for at in 0..CARDS {
        let (a, c) = held(at);
        let mut facts = vec![("card/a", a), ("card/c", c)];
        if at.is_multiple_of(step) && at / step < asked {
            facts.push(("card/go", 1));
        }
        for (the, is) in facts {
            written[at % commits].push(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: format!("id:{at}").parse()?,
                    is: Value::UnsignedInt(is.into()),
                },
                Cardinality::Many,
            ));
        }
    }
    let written = written.into_iter().map(Changes::from_iter).collect();
    let (branch, env) = replica(written).await?;
    let env = env.in_rounds();
    let env = if ahead { env } else { env.on_demand() };
    let mut premises = vec![Premise::Assert(read(&[("card/go", json!(1))])?)];
    premises.extend(unless.iter().cloned().map(Negation).map(Premise::Unless));
    env.reset();
    let rows = branch
        .query()
        .select(PremiseQuery::new(premises, ["this"])?)
        .perform(&env)
        .try_vec()
        .await?;
    Ok((rows.len(), env.round_trips()))
}

/// Below and from 16 candidates, which a negation reads one by one and all
/// at once; of a value and of any value; fetching ahead and not.
#[dialog_common::test]
async fn it_reads_one_negated_fact_in_no_more_trips_than_its_relations() -> Result<()> {
    let mut over = Vec::new();
    for asked in [10, 16, 40] {
        for (commits, ahead) in [(1, false), (1, true), (3, false), (3, true)] {
            for any in [false, true] {
                let a = ("card/a", json!(5));
                let c = ("card/c", if any { json!({ "?": {} }) } else { json!(3) });
                let matches = |at: &usize| (held(*at).0 == 5, any || held(*at).1 == 3);
                let candidates = || (0..asked).map(|at| at * (CARDS / asked));
                let both = candidates().filter(|at| matches(at) != (true, true));
                let either = candidates().filter(|at| matches(at) == (false, false));

                let together = [read(&[a.clone(), c.clone()])?];
                let apart = [read(&[a])?, read(&[c])?];
                let (one, trips) = cold(asked, commits, ahead, &together).await?;
                let (two, most) = cold(asked, commits, ahead, &apart).await?;
                let case = format!("{asked} asked, {commits} commits, ahead: {ahead}, any: {any}");
                assert_eq!((one, two), (both.count(), either.count()), "{case}");
                assert!(most > 0, "{case}: the read is cold");
                if trips > most {
                    over.push(format!("{case}: {trips} against {most}"));
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
