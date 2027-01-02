//! What a replica that holds none of the tree waits for as it answers a
//! recursion. The rules of a round read what the round before found, so none
//! waits for another, and a round takes as many trips as the rule of it that
//! takes the most.

use super::cold_lookup_tests::{Env, entity, fact, replica_of};
use crate::Branch;
use crate::helpers::Order;
use anyhow::Result;
use dialog_corpus::{Changes, Statement as _, Value};
use dialog_peer::helpers::Seed;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use serde_json::{Value as Json, json};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many things upstream holds.
const THINGS: usize = 1500;

/// The relations that lead from one thing to another.
const LINKS: [&str; 3] = ["way/a", "way/b", "way/c"];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn field(the: &str) -> Json {
    let kind = if the == "way/kind" {
        "text:"
    } else {
        "entity:"
    };
    json!({ "the": the, "as": kind, "cardinality": "many" })
}

fn read(the: &str, of: &str, is: Json) -> Json {
    json!({
        "assert": { "with": { "is": field(the) } },
        "where": { "this": var(of), "is": is }
    })
}

/// A rule writing `the` of `?this` as `?to` where `when` holds.
fn rule(the: &str, when: Vec<Json>) -> Json {
    json!({
        "deduce": [{ "attribute": field(the), "of": var("this"), "is": var("to") }],
        "when": when
    })
}

/// What `from` holds leads on by `link`, into `the`.
fn step(the: &str, from: &str, link: &str) -> Json {
    let when = vec![read(from, "this", var("on")), read(link, "on", var("to"))];
    rule(the, when)
}

/// Where each thing leads by each link: one of the first few, which lie
/// apart, now and then, so that the ways meet.
fn led(at: usize, by: usize) -> usize {
    (at * [7, 11, 13][by] + 3 * by + 1) % THINGS
}

/// A replica that holds nothing of an upstream that holds the links and
/// `rules`, its keys those of the seed `keys`.
async fn cold(rules: &[Json], keys: u64) -> Result<(Env, Branch)> {
    replica_of(&Seed::new(keys), async |upstream, operator| {
        let mut facts = vec![fact("way/start", &entity(0), to(THINGS - 1)?)?];
        for at in 0..THINGS {
            for (by, link) in LINKS.into_iter().enumerate() {
                facts.push(fact(link, &entity(at), to(led(at, by))?)?);
            }
            facts.push(fact("way/up", &entity(at), to(at / 2)?)?);
            let kind = Value::String(format!("kind {}", at % 5));
            facts.push(fact("way/kind", &entity(at), kind)?);
        }
        let mut changes: Changes = facts.into_iter().collect();
        for rule in rules {
            serde_json::from_value::<DeduceDescriptor>(rule.clone())?
                .compile()?
                .assert(&mut changes);
        }
        upstream
            .transaction()
            .integrate(changes)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok(())
    })
    .await
}

fn to(at: usize) -> Result<Value> {
    Ok(Value::Entity(entity(at).parse()?))
}

/// How many rows `way/to` comes to on `replica`, and the blocks each trip for
/// them brings.
async fn read_whole((env, branch): &(Env, Branch), order: Order) -> Result<(usize, Vec<usize>)> {
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "to": field("way/to") } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "to"] {
        terms.insert(name.to_string(), Term::var(name));
    }
    let query = ConceptQuery { predicate, terms };
    let reading = async { branch.query().select(query).perform(env).try_vec().await };
    let (rows, trips) = env.rounds(order, reading).await;
    Ok((rows?.len(), trips))
}

/// `way/to` from the start up a chain that halves, by `way/up`.
fn chain() -> Vec<Json> {
    vec![
        rule("way/to", vec![read("way/start", "this", var("to"))]),
        step("way/to", "way/to", "way/up"),
    ]
}

/// What `from` holds leads on by `link` to a thing of a kind, into `the`.
fn to_kind(the: &str, from: &str, link: &str, kind: usize) -> Json {
    let when = vec![
        read(from, "this", var("on")),
        read(link, "on", var("to")),
        read("way/kind", "to", json!(format!("kind {kind}"))),
    ];
    rule(the, when)
}

/// Rules that find nothing keep no replica waiting: what they ask for is
/// fetched beside what the one that leads on asks for. Read one after another
/// they took two trips more (#2065).
#[dialog_common::test]
async fn it_waits_for_no_rule_that_finds_nothing() -> Result<()> {
    let mut many = chain();
    for at in 0..12 {
        many.push(to_kind("way/to", "way/to", LINKS[at % 3], 20 + at));
    }
    for order in Order::ALL {
        let alone = read_whole(&cold(&chain(), 1).await?, order).await?;
        assert_eq!(alone, (12, vec![1, 2, 1, 1, 1, 1, 1, 1, 1, 1]), "{order:?}");
        let (rows, trips) = read_whole(&cold(&many, 1).await?, order).await?;
        let counted = (rows, trips.len(), trips.iter().sum::<usize>());
        assert_eq!(counted, (12, 10, 13), "{order:?}: {trips:?}");
    }
    Ok(())
}

/// Two relations that feed one another take the same trips on every replica,
/// for the same blocks. Read one after another their rules took two more
/// (#2065).
#[dialog_common::test]
async fn it_reads_two_relations_that_feed_one_another_in_as_many_trips_each_time() -> Result<()> {
    let mut rules = chain();
    rules.push(rule("way/by", vec![read("way/start", "this", var("to"))]));
    for (at, link) in LINKS.into_iter().enumerate() {
        rules.push(to_kind("way/by", "way/to", link, 1 + at));
        rules.push(to_kind("way/to", "way/by", link, 1 + at));
    }
    for keys in 1..5 {
        let replica = cold(&rules, keys).await?;
        let (rows, trips) = read_whole(&replica, Order::Together).await?;
        let counted = (rows, trips.len(), trips.iter().sum::<usize>());
        assert_eq!(counted, (809, 22, 27), "{keys}: {trips:?}");
    }
    Ok(())
}
