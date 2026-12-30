//! A rule that asks a relation other rules give for each of many values: it
//! finds what the relation holds under each, as the facts change, and a
//! replica that holds none of them fetches none for the lookups themselves.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Parameters, Term};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use super::cold_lookup_tests::{REPLICA, replica_of};
use crate::helpers::{Order, arrive, test_repo};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn many(the: &str, kind: Option<&str>) -> Json {
    let mut attribute = json!({ "the": the, "cardinality": "many" });
    if let Some(kind) = kind {
        attribute["as"] = kind.into();
    }
    attribute
}

fn read(the: &str, kind: Option<&str>, of: Json, is: Json) -> Json {
    json!({
        "assert": { "with": { "v": many(the, kind) } },
        "where": { "this": of, "v": is }
    })
}

fn rule(the: &str, kind: Option<&str>, when: Vec<Json>) -> Json {
    json!({
        "deduce": [{ "attribute": many(the, kind), "of": var("a"), "is": var("z") }],
        "when": when
    })
}

const ENTITY: Option<&str> = Some("entity:");

/// `f/big` as `kinds` of rules give it: a copy of what is stored under
/// another name, of two others, or passed along `f/step` too.
fn given(kinds: usize) -> Vec<Json> {
    let copy = |the: &str| rule("f/big", ENTITY, vec![read(the, ENTITY, var("a"), var("z"))]);
    let step = vec![
        read("f/step", ENTITY, var("a"), var("b")),
        read("f/big", ENTITY, var("b"), var("z")),
    ];
    match kinds {
        0 => vec![copy("f/raw")],
        1 => vec![copy("f/raw"), copy("f/other")],
        _ => vec![copy("f/raw"), rule("f/big", ENTITY, step)],
    }
}

/// `f/hit(?a, ?z)`: `?a` asks for a value that `?z` holds in `f/big`.
fn hit() -> Json {
    rule(
        "f/hit",
        ENTITY,
        vec![
            read("f/ask", ENTITY, var("a"), var("n")),
            read("f/big", ENTITY, var("z"), var("n")),
        ],
    )
}

/// `f/free(?a, ?z)`: `?a` asks for a value that nothing holds in `f/big`.
fn free() -> Json {
    let mut rule = rule(
        "f/free",
        ENTITY,
        vec![read("f/ask", ENTITY, var("a"), var("z"))],
    );
    rule["unless"] = json!([read("f/big", ENTITY, json!({ "?": {} }), var("z"))]);
    rule
}

fn every(the: &str, kind: Option<&str>) -> Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({ "with": { "v": many(the, kind) } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("v".into(), Term::var("v"));
    Ok(ConceptQuery { predicate, terms })
}

thread_local! { static ZZSCHEME: std::cell::RefCell<String> = std::cell::RefCell::new("f".into()); }

fn thing(at: usize) -> Entity {
    let scheme = ZZSCHEME.with(|held| held.borrow().clone());
    format!("{scheme}:{at}").parse().expect("an entity")
}

fn installed(rules: impl IntoIterator<Item = Json>) -> Result<Changes> {
    let mut changes = Changes::new();
    for rule in rules {
        serde_json::from_value::<DeduceDescriptor>(rule)?
            .compile()?
            .assert(&mut changes);
    }
    Ok(changes)
}

type Pairs = BTreeSet<(usize, usize)>;

/// The pairs `rows` hold, by the numbers their things are called by.
fn pairs(rows: &[ConceptConclusion]) -> Pairs {
    let called = |entity: &Entity| -> usize {
        let entity = entity.to_string();
        let number = entity.strip_prefix("f:").expect("a thing");
        number.parse().expect("its number")
    };
    let pair = |row: &ConceptConclusion| match row.source().value_of("v") {
        Some(Value::Entity(is)) => (called(row.entity()), called(is)),
        other => panic!("{other:?} is no thing"),
    };
    rows.iter().map(pair).collect()
}

/// What `f/big` holds, worked out by hand from the facts of the relations.
fn big(kinds: usize, stored: &Pairs, raw: &Pairs, other: &Pairs, step: &Pairs) -> Pairs {
    let mut big: Pairs = stored.union(raw).copied().collect();
    match kinds {
        0 => {}
        1 => big.extend(other),
        _ => loop {
            let onward = step.iter().flat_map(|(of, to)| {
                let held = big.iter().filter(move |(holder, _)| holder == to);
                held.map(move |(_, is)| (*of, *is)).collect::<Vec<_>>()
            });
            let onward: Pairs = onward.collect();
            let before = big.len();
            big.extend(onward);
            if big.len() == before {
                break;
            }
        },
    }
    big
}

/// Facts come and go, and after every change a query asked anew and a live
/// one both answer what the facts say, for a rule that asks by value and one
/// that asks whether nothing holds it.
#[dialog_common::test]
async fn it_finds_what_a_relation_holds_as_facts_come_and_go() -> Result<()> {
    const RELATIONS: [&str; 5] = ["f/ask", "f/big", "f/raw", "f/other", "f/step"];
    for kinds in 0..3 {
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let main = repo.branch("main").open().perform(&session).await?;
        let rules = given(kinds).into_iter().chain([hit(), free()]);
        arrive(&main, &session, installed(rules)?).await?;
        main.refresh(&session).await?;
        let queries = [every("f/hit", ENTITY)?, every("f/free", ENTITY)?];
        let mut live = queries.clone().map(|query| main.subscribe(query));

        let mut held: [Pairs; 5] = Default::default();
        let mut dice = 0x9E37_79B9_7F4A_7C15_u64 ^ kinds as u64;
        let mut below = |bound: usize| {
            dice ^= dice << 13;
            dice ^= dice >> 7;
            dice ^= dice << 17;
            (dice >> 11) as usize % bound
        };
        let mut found = 0;
        for step in 0..60 {
            let mut changes = Changes::new();
            for _ in 0..1 + below(3) {
                let (at, of, is) = (below(RELATIONS.len()), below(6), below(6));
                let the = RELATIONS[at].parse()?;
                let value = Value::Entity(thing(is));
                if held[at].remove(&(of, is)) {
                    changes.dissociate(the, thing(of), value);
                } else if held[at].len() < 8 {
                    held[at].insert((of, is));
                    changes.associate(the, thing(of), value, Cardinality::Many);
                }
            }
            main.transaction()
                .assert(changes)
                .commit()
                .publish()
                .perform(&session)
                .await?;
            let [ask, stored, raw, other, steps] = &held;
            let big = big(kinds, stored, raw, other, steps);
            let hits: Pairs = ask
                .iter()
                .flat_map(|(asker, value)| {
                    let holding = big.iter().filter(move |(_, is)| is == value);
                    holding.map(move |(of, _)| (*asker, *of))
                })
                .collect();
            let free: Pairs = ask
                .iter()
                .filter(|(_, value)| big.iter().all(|(_, is)| is != value))
                .copied()
                .collect();
            found += hits.len();
            for ((query, live), expected) in queries.iter().zip(&mut live).zip([hits, free]) {
                let source = main.query();
                let select = source.select(query.clone());
                let anew = select.perform(&session).try_vec().await?;
                live.poll(&session).await?;
                assert_eq!(pairs(&anew), expected, "rules {kinds}, step {step}");
                assert_eq!(anew.len(), expected.len(), "each once");
                assert_eq!(pairs(live.results()), expected, "live, {kinds}, {step}");
            }
        }
        assert!(found > 0, "rules {kinds}: nothing was ever found");
    }
    Ok(())
}

/// A relation concluded at two types: a rule asking by a text finds the texts,
/// one asking by a number the numbers, each only its own.
#[dialog_common::test]
async fn it_finds_the_values_of_the_type_it_asks_with() -> Result<()> {
    let copy = |from: &str, kind: &str| {
        let when = vec![read(from, Some(kind), var("a"), var("z"))];
        rule("f/big", Some(kind), when)
    };
    let asking = |the: &str, by: &str, kind: &str| {
        let when = vec![
            read(by, Some(kind), var("a"), var("n")),
            read("f/big", Some(kind), var("z"), var("n")),
        ];
        rule(the, ENTITY, when)
    };
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    let rules = [
        copy("f/text", "text:"),
        copy("f/number", "natural:"),
        asking("f/texts", "f/asktext", "text:"),
        asking("f/numbers", "f/asknumber", "natural:"),
    ];
    arrive(&main, &session, installed(rules)?).await?;
    let text = |at: usize| Value::String(at.to_string());
    let number = |at: usize| Value::UnsignedInt(at as u128);
    let mut changes = Changes::new();
    for at in 0..20 {
        for (the, of, is) in [
            ("f/text", at, text(at)),
            ("f/number", at, number(at)),
            // Stored beside, of the other type of the same thing.
            ("f/big", 100 + at, text(at)),
            ("f/big", 100 + at, number(at + 1000)),
            ("f/asktext", 200 + at, text(at)),
            ("f/asknumber", 200 + at, number(at)),
        ] {
            changes.associate(the.parse()?, thing(of), is, Cardinality::Many);
        }
    }
    arrive(&main, &session, changes).await?;
    main.refresh(&session).await?;
    for (the, beside) in [("f/texts", true), ("f/numbers", false)] {
        let source = main.query();
        let select = source.select(every(the, ENTITY)?);
        let rows = select.perform(&session).try_vec().await?;
        let mut expected = Pairs::new();
        for at in 0..20 {
            expected.insert((200 + at, at));
            if beside {
                expected.insert((200 + at, 100 + at));
            }
        }
        assert_eq!(pairs(&rows), expected, "{the}");
    }
    Ok(())
}

/// How many things hold a value in `f/raw`, and as many in `f/big` where some
/// of it is stored.
const HELD: usize = 1500;

/// The round trips of `f/hit` on a replica that holds none of its facts, with
/// `asking` lookups, in the order `order` answers blocks in.
async fn trips(kinds: usize, stored: bool, asking: usize, order: Order) -> Result<usize> {
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut changes = installed(given(kinds).into_iter().chain([hit()]))?;
        for at in 0..HELD {
            let value = || Value::Entity(thing(10_000 + at));
            let mut facts = vec![("f/raw", at), ("f/other", HELD + at)];
            if stored {
                facts.push(("f/big", 2 * HELD + at));
            }
            if at < asking {
                facts.push(("f/ask", 3 * HELD + at));
            }
            for (the, of) in facts {
                changes.associate(the.parse()?, thing(of), value(), Cardinality::Many);
            }
        }
        arrive(upstream, operator, changes).await?;
        Ok(())
    })
    .await?;
    let source = branch.query();
    let read = source.select(every("f/hit", ENTITY)?).perform(&env);
    let (rows, rounds) = env.rounds(order, read.try_collect::<Vec<_>>()).await;
    let each = 1 + usize::from(kinds == 1) + usize::from(stored);
    assert_eq!(rows?.len(), asking * each);
    Ok(rounds.len())
}

/// The round trips of `f/hit` on a replica that holds none of its facts, with
/// `asking` lookups, in the order `order` answers blocks in.
async fn zz_count(
    held: usize,
    kinds: usize,
    stored: bool,
    asking: usize,
    order: Order,
) -> Result<usize> {
    let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, operator| {
        let mut changes = installed(given(kinds).into_iter().chain([hit()]))?;
        for at in 0..held {
            let value = || Value::Entity(thing(10_000 + at));
            let mut facts = vec![("f/raw", at), ("f/other", held + at)];
            if stored {
                facts.push(("f/big", 2 * held + at));
            }
            if at < asking {
                facts.push(("f/ask", 3 * held + at));
            }
            for (the, of) in facts {
                changes.associate(the.parse()?, thing(of), value(), Cardinality::Many);
            }
        }
        arrive(upstream, operator, changes).await?;
        Ok(())
    })
    .await?;
    let source = branch.query();
    let read = source.select(every("f/hit", ENTITY)?).perform(&env);
    let (rows, rounds) = env.rounds(order, read.try_collect::<Vec<_>>()).await;
    let each = 1 + usize::from(kinds == 1) + usize::from(stored);
    assert_eq!(rows?.len(), asking * each);
    Ok(rounds.len())
}

#[dialog_common::test]
async fn zz_one() -> Result<()> {
    println!(
        "ZZB total {}",
        zz_count(1400, 0, false, 1, Order::Together).await?
    );
    println!(
        "ZZB total {}",
        zz_count(1413, 0, false, 1, Order::Together).await?
    );
    Ok(())
}

#[dialog_common::test]
async fn zz_trips_by_value() -> Result<()> {
    for (kinds, stored) in [(0, false), (0, true), (1, false), (1, true), (2, false)] {
        for asking in [1, 400] {
            let mut counts = std::collections::BTreeMap::new();
            let mut total = 0;
            for salt in 0..16 {
                let trips =
                    zz_count(1400 + 13 * salt, kinds, stored, asking, Order::Together).await?;
                *counts.entry(trips).or_insert(0) += 1;
                total += trips;
            }
            println!(
                "ZZVALUE rules {kinds} stored {stored} asking {asking} {counts:?} total {total}"
            );
        }
    }
    Ok(())
}

/// Lookups by value cost no round trip of their own: a read takes those of its
/// premises, each read whole, whether the relation is all derived or some of
/// it is stored, and in whatever order the blocks are answered. More lookups
/// take more of them by what is stored to ask with alone.
#[dialog_common::test]
async fn it_fetches_what_its_premises_hold_and_no_more() -> Result<()> {
    let mut other = Vec::new();
    for (kinds, stored, one, many) in [
        (0, false, 6, 6),
        (0, true, 6, 6),
        (1, false, 7, 9),
        (1, true, 7, 8),
        (2, false, 10, 14),
    ] {
        for (asking, expected) in [(1, one), (400, many)] {
            for order in Order::ALL {
                let trips = trips(kinds, stored, asking, order).await?;
                let place = format!("rules {kinds}, stored {stored}, asking {asking}, {order:?}");
                if trips != expected {
                    other.push(format!("{place}: {trips} trips and not {expected}"));
                }
            }
        }
    }
    assert!(other.is_empty(), "{other:#?}");
    Ok(())
}

#[dialog_common::test]
async fn zz_layout() -> Result<()> {
    for (kinds, stored, asking) in [
        (0, false, 1),
        (0, true, 1),
        (0, false, 400),
        (0, true, 400),
        (1, false, 1),
        (1, true, 400),
    ] {
        let mut all = 0;
        for scheme in ["b", "f", "m", "s", "z"] {
            ZZSCHEME.with(|held| *held.borrow_mut() = scheme.to_string());
            let mut counts = std::collections::BTreeMap::new();
            let mut total = 0;
            for salt in 0..24 {
                let trips =
                    zz_count(1400 + 37 * salt, kinds, stored, asking, Order::Together).await?;
                *counts.entry(trips).or_insert(0) += 1;
                total += trips;
            }
            all += total;
            println!(
                "ZZL rules {kinds} stored {stored} asking {asking} {scheme} {counts:?} total {total}"
            );
        }
        println!("ZZL rules {kinds} stored {stored} asking {asking} ALL {all}");
    }
    Ok(())
}
