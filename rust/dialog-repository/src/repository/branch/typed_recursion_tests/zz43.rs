use super::remote::Shared;
use super::*;
use crate::helpers::Counting;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeQuery, Cardinality, DeductiveRule, Proposition, Relation, Term};
use serde_json::{Value as Json, json};

fn v(name: &str) -> Json {
    json!({ "?": { "name": name } })
}
fn rel(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("relation"))
}
fn read(the: &str, c: Cardinality, ask: &str) -> AttributeQuery {
    let q = AttributeQuery::new(
        Term::from(rel(the)),
        Term::<Entity>::var("this"),
        Term::var("value"),
        if ask.contains("cause") {
            Term::var("cause")
        } else {
            Term::blank()
        },
        Some(c),
    );
    if ask.contains("deduced") {
        q.with_deduced(Term::var("deduced"))
    } else if ask.contains("true") {
        q.with_deduced(Term::from(true))
    } else if ask.contains("false") {
        q.with_deduced(Term::from(false))
    } else {
        q
    }
}
fn select(ask: &str) -> Vec<&'static str> {
    let mut s = vec!["this", "value"];
    if ask.contains("cause") {
        s.push("cause");
    }
    if ask.contains("deduced") {
        s.push("deduced");
    }
    s
}
fn raw(when: Vec<Json>, unless: Vec<Json>, to: &str, card: &str) -> Result<DeductiveRule> {
    let mut d = json!({ "when": when, "deduce": [{ "attribute": { "the": to, "cardinality": card }, "of": v("this"), "is": v("value") }] });
    if !unless.is_empty() {
        d["unless"] = json!(unless);
    }
    let d: DeduceDescriptor = serde_json::from_value(d)?;
    Ok(d.compile()?)
}
fn prem(the: &str, of: &str, is: &str) -> Json {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": v(of), "is": v(is) } })
}
fn fact(the: &str, of: &str, is: Value) -> Changes {
    let mut c = Changes::new();
    c.associate(
        the.parse().expect("r"),
        of.parse().expect("e"),
        is,
        dialog_corpus::Cardinality::Many,
    );
    c
}

macro_rules! shown {
    ($branch:expr, $env:expr, $q:expr, $ask:expr) => {
        async {
            let ask: &str = $ask;
            let rows = $branch
                .query()
                .select(PremiseQuery::new(vec![$q.into()], select(ask))?)
                .perform($env)
                .try_vec()
                .await?;
            let mut out: Vec<String> = rows
                .iter()
                .map(|r| {
                    select(ask)
                        .iter()
                        .map(|n| format!("{:?}", r.get(*n)))
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect();
            out.sort();
            Ok::<Vec<String>, anyhow::Error>(out)
        }
    };
}

/// Trips and blocks of a cold read: plain and asking, on a ring and on a chain.
#[dialog_common::test]
async fn zz43_trips() -> Result<()> {
    for (apart, facts) in [(20usize, 12usize), (400, 12), (20, 1500)] {
        for names in [1usize, 2, 20] {
            for ring in [false, true] {
                let (owner, owner_profile) = test_session_with_peer().await;
                let shared = Shared::new(&owner, &owner_profile).await?;
                let mut rules = vec![raw(
                    vec![prem("x/n", "this", "value")],
                    vec![],
                    "c/r0",
                    "many",
                )?];
                for at in 1..names {
                    rules.push(raw(
                        vec![prem(&format!("c/r{}", at - 1), "this", "value")],
                        vec![],
                        &format!("c/r{at}"),
                        "many",
                    )?);
                }
                if ring {
                    rules.push(raw(
                        vec![prem(&format!("c/r{}", names - 1), "this", "value")],
                        vec![],
                        if names == 1 { "c/r0" } else { "c/r0" },
                        "many",
                    )?);
                }
                for at in 0..apart {
                    rules.push(raw(
                        vec![prem(&format!("held.b{at}/from"), "this", "value")],
                        vec![],
                        &format!("held.a{at}/to"),
                        "many",
                    )?);
                }
                install(&shared.main, &owner, &rules.iter().collect::<Vec<_>>()).await?;
                let mut all = Changes::new();
                for at in 0..facts {
                    all.associate(
                        "x/n".parse()?,
                        format!("id:e{at}").parse()?,
                        Value::SignedInt(at as i128),
                        dialog_corpus::Cardinality::Many,
                    );
                    all.associate(
                        "c/r0".parse()?,
                        format!("id:s{at}").parse()?,
                        Value::SignedInt(at as i128),
                        dialog_corpus::Cardinality::Many,
                    );
                }
                shared
                    .main
                    .transaction()
                    .assert(all)
                    .commit()
                    .publish()
                    .perform(&owner)
                    .await?;
                shared.main.push().perform(&owner).await?;
                for ask in ["plain", "true", "false", "deduced", "deduced cause"] {
                    let (operator, profile) = test_session_with_peer().await;
                    let branch = shared.replica(&owner, &operator, &profile).await?;
                    branch
                        .pull(Download::MinimalRanges)
                        .perform(&operator)
                        .await?;
                    let env = Counting::new(operator.clone()).in_rounds().on_demand();
                    let start = std::time::Instant::now();
                    let rows = shown!(
                        &branch,
                        &env,
                        read(&format!("c/r{}", names / 2), Cardinality::Many, ask),
                        ask
                    )
                    .await?;
                    println!(
                        "ZT apart {apart} facts {facts} rules {names} {} | {ask} | rows {} trips {} blocks {} ms {}",
                        if ring { "ring" } else { "chain" },
                        rows.len(),
                        env.round_trips(),
                        env.fetched_blocks().0,
                        start.elapsed().as_millis()
                    );
                }
            }
        }
    }
    Ok(())
}

/// The five writes of #1885's open point: with and without a rule that only
/// closes a cycle, plain beside asking.
#[dialog_common::test]
async fn zz43_age() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let orders = [
        ["y/a1", "y/b2", "y/c1", "y/g0", "y/f0"],
        ["y/a1", "y/c1", "y/b2", "y/f0", "y/g0"],
        ["y/g0", "y/a1", "y/f0", "y/b2", "y/c1"],
        ["y/b2", "y/f0", "y/c1", "y/g0", "y/a1"],
        ["y/f0", "y/c1", "y/b2", "y/a1", "y/g0"],
    ];
    for (n, order) in orders.iter().enumerate() {
        for cycle in [false, true] {
            let branch = repo
                .branch(format!("age{n}{cycle}").as_str())
                .open()
                .perform(&operator)
                .await?;
            let mut rules = vec![
                raw(
                    vec![prem("y/a", "this", "value"), prem("y/f", "this", "h")],
                    vec![],
                    "y/v",
                    "one",
                )?,
                raw(
                    vec![prem("y/c", "this", "value"), prem("y/g", "this", "h")],
                    vec![],
                    "y/v",
                    "one",
                )?,
                raw(
                    vec![prem("y/b", "this", "value"), prem("y/f", "this", "h")],
                    vec![],
                    "y/v",
                    "one",
                )?,
            ];
            if cycle {
                rules.push(raw(
                    vec![prem("y/up", "this", "x"), prem("y/v", "x", "value")],
                    vec![],
                    "y/v",
                    "one",
                )?);
            }
            install(&branch, &operator, &rules.iter().collect::<Vec<_>>()).await?;
            for write in order {
                let (the, is) = write.split_at(3);
                branch
                    .transaction()
                    .assert(fact(the, "id:e", Value::SignedInt(is.parse()?)))
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
            }
            for ask in ["plain", "true", "deduced", "cause"] {
                println!(
                    "ZA {n} cycle {cycle} {ask}: one {:?} | many {:?}",
                    shown!(&branch, &operator, read("y/v", Cardinality::One, ask), ask).await?,
                    shown!(&branch, &operator, read("y/v", Cardinality::Many, ask), ask).await?
                );
            }
        }
    }
    Ok(())
}

/// Cycles above cycles, a fold and an absence into one, a pick that asks: each
/// against the same drawn out.
#[dialog_common::test]
async fn zz43_shapes() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let asking = |the: &str, ask: &str| {
        serde_json::to_value(Proposition::from(read(the, Cardinality::Many, ask)))
    };
    let fold = |to: &str| -> Result<DeductiveRule> {
        let d: dialog_query::rule::DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "value": { "the": to, "as": "integer:", "cardinality": "many" } } },
            "when": [{ "assert": { "with": { "n": { "the": "x/n", "as": "integer:", "cardinality": "many" } } }, "where": { "this": v("this"), "n": v("n") } }],
            "reduce": { "value": { "apply": "sum", "of": v("n") } } }))?;
        Ok(d.compile()?)
    };
    for ring in [true, false] {
        let branch = repo
            .branch(format!("shapes{ring}").as_str())
            .open()
            .perform(&operator)
            .await?;
        let copy =
            |to: &str, from: &str| raw(vec![prem(from, "this", "value")], vec![], to, "many");
        // Drawn out: `a` from the base and from `b`, which reads `a0`, the base alone.
        let back = if ring { "p/a" } else { "p/a0" };
        let up = if ring { "q/a" } else { "q/a0" };
        let mut rules = vec![
            copy("p/a", "x/n")?,
            copy(back, "x/n")?,
            copy("p/b", back)?,
            copy("p/a", "p/b")?,
            raw(
                vec![prem("x/m", "this", "value")],
                vec![prem("x/n", "this", "value")],
                "p/a",
                "many",
            )?,
            raw(
                vec![prem("x/m", "this", "value")],
                vec![prem("x/n", "this", "value")],
                back,
                "many",
            )?,
        ];
        for to in ["p/a", back] {
            match fold(to) {
                Ok(rule) => rules.push(rule),
                Err(error) => println!("ZS no fold: {error:#}"),
            }
        }
        for ask in ["true", "false", "cause"] {
            for to in ["q/a", up] {
                rules.push(raw(
                    vec![asking("p/a", ask)?, prem(&format!("s/{ask}"), "this", "w")],
                    vec![],
                    to,
                    "many",
                )?);
            }
        }
        rules.push(copy("q/b", up)?);
        rules.push(copy("q/a", "q/b")?);
        for rule in &rules {
            install(&branch, &operator, &[rule]).await?;
        }
        let mut said = vec![];
        for (the, of, is) in [
            ("x/n", "id:a", 1),
            ("x/n", "id:a", 2),
            ("x/m", "id:a", 2),
            ("x/m", "id:b", 5),
            ("s/true", "id:a", 0),
            ("s/false", "id:b", 0),
            ("s/cause", "id:b", 0),
        ] {
            branch
                .transaction()
                .assert(fact(the, of, Value::SignedInt(is)))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        let mut both = fact("p/a", "id:b", Value::SignedInt(9));
        both.associate(
            "p/a0".parse()?,
            "id:b".parse()?,
            Value::SignedInt(9),
            dialog_corpus::Cardinality::Many,
        );
        branch
            .transaction()
            .assert(both)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        for the in ["p/a", "p/b", "q/a", "q/b"] {
            for ask in ["plain", "true", "false", "deduced", "deduced cause"] {
                for c in [Cardinality::Many, Cardinality::One] {
                    said.push(format!(
                        "{the} {ask} {c:?}: {:?}",
                        shown!(&branch, &operator, read(the, c, ask), ask)
                            .await
                            .map_err(|e| format!("{e:#}"))
                    ));
                }
            }
        }
        std::fs::write(format!("/tmp/shapes-{ring}.txt"), said.join("\n"))?;
    }
    Ok(())
}

/// Under one, a plain read and one that asks, over random writes: the same value?
#[dialog_common::test]
async fn zz43_one() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let mut d = 0x9e37_79b9_7f4a_7c15u64;
    let mut roll = |n: usize| {
        d ^= d << 13;
        d ^= d >> 7;
        d ^= d << 17;
        (d >> 11) as usize % n
    };
    let (mut ringwrong, mut chainwrong, mut across) = (0, 0, 0);
    for program in 0..150 {
        let mut writes: Vec<(String, i128)> = (0..3)
            .flat_map(|at| {
                [
                    (format!("y/s{at}"), 1),
                    (format!("y/s{at}"), 2),
                    (format!("y/g{at}"), 0),
                ]
            })
            .collect();
        for at in (1..writes.len()).rev() {
            writes.swap(at, roll(at + 1));
        }
        writes.truncate(4 + roll(5));
        let mut plains = vec![];
        for cycle in [false, true] {
            let branch = repo
                .branch(format!("one{program}{cycle}").as_str())
                .open()
                .perform(&operator)
                .await?;
            let mut rules = vec![];
            for at in 0..3 {
                rules.push(raw(
                    vec![
                        prem(&format!("y/s{at}"), "this", "value"),
                        prem(&format!("y/g{at}"), "this", "h"),
                    ],
                    vec![],
                    "y/v",
                    "one",
                )?);
            }
            if cycle {
                rules.push(raw(
                    vec![prem("y/up", "this", "x"), prem("y/v", "x", "value")],
                    vec![],
                    "y/v",
                    "one",
                )?);
            }
            install(&branch, &operator, &rules.iter().collect::<Vec<_>>()).await?;
            for (the, is) in &writes {
                branch
                    .transaction()
                    .assert(fact(the, "id:e", Value::SignedInt(*is)))
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
            }
            let plain = shown!(
                &branch,
                &operator,
                read("y/v", Cardinality::One, "plain"),
                "plain"
            )
            .await?;
            let asked = shown!(
                &branch,
                &operator,
                read("y/v", Cardinality::One, "true"),
                "true"
            )
            .await?;
            if plain != asked {
                if cycle {
                    ringwrong += 1
                } else {
                    chainwrong += 1
                };
                if ringwrong < 4 {
                    println!(
                        "ZO {program} cycle {cycle} {writes:?} plain {plain:?} asked {asked:?}"
                    );
                }
            }
            plains.push(plain);
        }
        if plains[0] != plains[1] {
            across += 1;
        }
    }
    println!(
        "ZO of 150: plain against asked differ on a cycle {ringwrong}, off it {chainwrong}; plain on against plain off {across}"
    );
    Ok(())
}

/// A rule that derives nothing changes no answer: numbers of several types,
/// heads in several layers, values stored beside derived, every way of asking.
#[dialog_common::test]
async fn zz40_inert() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    for (mode, types, layers, stored) in [
        ("plain", false, false, false),
        ("stored", false, false, true),
        ("types", true, false, true),
        ("layers", false, true, true),
        ("all", true, true, true),
    ] {
        let mut d = 0x51ed_270b_9f4a_7c15u64;
        let mut roll = |n: usize| {
            d ^= d << 13;
            d ^= d >> 7;
            d ^= d << 17;
            (d >> 11) as usize % n
        };
        let (mut reads, mut wrong, mut programs, mut errors, mut value) = (0, 0, 0, 0, 0);
        let bare = |rows: &Result<Vec<String>, String>| {
            let mut b: Vec<String> = rows
                .iter()
                .flatten()
                .map(|r| {
                    r.replace("UnsignedInt", "N")
                        .replace("SignedInt", "N")
                        .replace("Float", "N")
                        .replace(".0)", ")")
                })
                .collect();
            b.sort();
            b
        };
        for program in 0..260 {
            let mut writes: Vec<(String, usize, usize)> = (0..3)
                .flat_map(|at| {
                    [
                        (format!("y/s{at}"), 1, 0),
                        (format!("y/s{at}"), 2, 0),
                        (format!("y/g{at}"), 0, 0),
                    ]
                })
                .collect();
            if stored {
                writes.push(("y/v".into(), 1, 0));
                writes.push(("y/v".into(), 2, 0));
            }
            for write in &mut writes {
                if types {
                    write.2 = roll(3);
                }
            }
            for at in (1..writes.len()).rev() {
                writes.swap(at, roll(at + 1));
            }
            writes.truncate(4 + roll(7));
            let card = if roll(4) == 0 { "many" } else { "one" };
            let kinds: Vec<_> = (0..3)
                .map(|_| {
                    (
                        if types {
                            [None, Some("integer:"), Some("natural:"), Some("float:")][roll(4)]
                        } else {
                            None
                        },
                        if layers { roll(3) } else { 0 },
                        roll(4) > 0,
                    )
                })
                .collect();
            let head = if types {
                [None, None, Some("integer:"), Some("float:")][roll(4)]
            } else {
                None
            };
            let make = |at: usize| -> Result<DeductiveRule> {
                let (kind, layer, guard) = &kinds[at];
                let mut when = vec![prem(&format!("y/s{at}"), "this", "value")];
                if let Some(kind) = kind {
                    when.push(json!({ "assert": { "with": { "v": { "the": format!("y/s{at}"), "as": kind, "cardinality": "many" } } }, "where": { "this": v("this"), "v": v("value") } }));
                }
                if *guard {
                    when.push(prem(&format!("y/g{at}"), "this", "h"));
                }
                let mut attribute = json!({ "the": "y/v", "cardinality": card });
                if let Some(head) = head {
                    attribute["as"] = json!(head);
                }
                if *layer == 1 {
                    attribute["in"] = json!("session:");
                }
                if *layer == 2 {
                    attribute["in"] = v("l");
                    when[0]["where"]["in"] = v("l");
                }
                let d: DeduceDescriptor = serde_json::from_value(
                    json!({ "when": when, "deduce": [{ "attribute": attribute, "of": v("this"), "is": v("value") }] }),
                )?;
                Ok(d.compile()?)
            };
            let made: Vec<_> = (0..3).filter_map(|at| make(at).ok()).collect();
            if made.len() < 2 {
                continue;
            }
            let mut answers = vec![];
            for cycle in [false, true] {
                let branch = repo
                    .branch(format!("inert{mode}{program}{cycle}").as_str())
                    .open()
                    .perform(&operator)
                    .await?;
                let mut ok = true;
                for rule in &made {
                    ok &= install(&branch, &operator, &[rule]).await.is_ok();
                }
                if cycle {
                    let mut attribute = json!({ "the": "y/v", "cardinality": card });
                    if let Some(head) = head {
                        attribute["as"] = json!(head);
                    }
                    let inert: DeduceDescriptor = serde_json::from_value(
                        json!({ "when": [prem("y/up", "this", "x"), prem("y/v", "x", "value")], "deduce": [{ "attribute": attribute, "of": v("this"), "is": v("value") }] }),
                    )?;
                    ok &= install(&branch, &operator, &[&inert.compile()?])
                        .await
                        .is_ok();
                }
                if !ok {
                    break;
                }
                for (the, is, kind) in &writes {
                    let value = match kind {
                        0 => Value::UnsignedInt(*is as u128),
                        1 => Value::SignedInt(*is as i128),
                        _ => Value::Float(*is as f64),
                    };
                    branch
                        .transaction()
                        .assert(fact(the, "id:e", value))
                        .commit()
                        .publish()
                        .perform(&operator)
                        .await?;
                }
                let mut said = vec![];
                for ask in ["plain", "true", "false", "deduced"] {
                    for c in [Cardinality::One, Cardinality::Many] {
                        for layer in 0..4 {
                            let q = read("y/v", c, ask);
                            let q = match layer {
                                0 => q,
                                1 => q.with_layer(Term::var("layer")),
                                2 => q.with_layer(Term::from("memory:".parse::<Entity>()?)),
                                _ => q.with_layer(Term::from("session:".parse::<Entity>()?)),
                            };
                            said.push((
                                format!("{ask} {c:?} layer {layer}"),
                                shown!(&branch, &operator, q, ask)
                                    .await
                                    .map_err(|e| format!("{e:#}")),
                            ));
                        }
                    }
                }
                answers.push(said);
            }
            if answers.len() < 2 {
                continue;
            }
            programs += 1;
            let mut told = false;
            for ((what, off), (_, on)) in answers[0].iter().zip(&answers[1]) {
                reads += 1;
                println!("ZR|{mode}|{program}|{what}|{off:?}|{on:?}");
                if off.is_err() || on.is_err() {
                    errors += 1;
                    if errors < 3 {
                        println!("ZI {mode} {program} {what} ERR {off:?} {on:?}");
                    }
                } else if off != on {
                    wrong += 1;
                    if bare(off) != bare(on) {
                        value += 1;
                        println!("ZI VALUE {mode} {program} {what} {off:?} {on:?}");
                    }
                    if !told && wrong < 40 {
                        told = true;
                        println!(
                            "ZI {mode} {program} {what} head {card} {head:?} rules {kinds:?} writes {writes:?}\n    off {off:?}\n    on  {on:?}"
                        );
                    }
                }
            }
        }
        println!(
            "ZI TOTAL {mode}: programs {programs} reads {reads} differ {wrong} in the number itself {value} errors {errors}"
        );
    }
    Ok(())
}
