//! Probes for the review of #1786, and for #2026.
//!
//! #2026, a replica that refuses every commit after a pull (lines `ZZS`; the
//! same with a peer's facts written in, lines `ZZQ`):
//!
//! `RUST_MIN_STACK=33554432 cargo test -p dialog-repository --lib -- zz::zz_quiet --nocapture`

use std::sync::atomic::Ordering;

use dialog_query::InductiveRule;
use serde_json::{Value as Json, json};

use super::remote::Shared;
use super::*;
use crate::helpers::Counting;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `to` of an entity from its `from`, asking `ask` of the fact read.
fn asks(to: Json, from: &str, from_as: Option<&str>, ask: &str) -> Json {
    let mut read = json!({
        "assert": { "the": { "symbol:": from }, "cardinality": "many" },
        "where": { "of": var("this"), "is": var("v") }
    });
    let mut when = vec![];
    let mut not = vec![];
    if let Some(as_) = from_as {
        when.push(json!({
            "assert": { "with": { "v": { "the": from, "as": as_, "cardinality": "many" } } },
            "where": { "this": var("this"), "v": var("v") }
        }));
    }
    match ask {
        "cause" => {
            read["where"]["cause"] = var("c");
            when.push(json!({
                "assert": { "the": { "symbol:": "x/n" }, "cardinality": "many" },
                "where": { "of": var("this"), "is": var("n"), "cause": var("c") }
            }));
        }
        "deduced" => read["where"]["deduced"] = json!(true),
        "stored" => read["where"]["deduced"] = json!(false),
        "whether" => read["where"]["deduced"] = var("d"),
        "pick" => read["assert"]["pick"] = json!({ "aggregate": "max", "listed": [] }),
        "unless" => {
            not.push(read.clone());
            read["assert"]["the"] = json!({ "symbol:": "x/n" });
        }
        "unless-deduced" => {
            let mut test = read.clone();
            test["where"]["deduced"] = json!(true);
            not.push(test);
            read["assert"]["the"] = json!({ "symbol:": "x/n" });
        }
        _ => {}
    }
    when.push(read);
    let mut rule = json!({
        "deduce": [{ "attribute": to, "of": var("this"), "is": var("v") }],
        "when": when
    });
    if !not.is_empty() {
        rule["unless"] = json!(not);
    }
    rule
}

fn head(the: &str, as_: Option<&str>, many: bool) -> Json {
    let mut head = field(the, as_);
    head["cardinality"] = json!(if many { "many" } else { "one" });
    head
}

fn rule(to: &str, from: &str, ask: &str) -> Result<DeductiveRule> {
    Order::Written.rule(asks(head(to, None, true), from, None, ask))
}

/// A seeded branch that also holds a number and a text of each name.
async fn full<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
) -> Result<Branch> {
    let branch = seeded(repo, operator, name).await?;
    let mut facts = Changes::new();
    for (at, the) in NAMES.iter().chain(&["p/d", "x/n"]).enumerate() {
        for is in [
            Value::SignedInt(at as i128 + 1),
            Value::String(format!("t{at}")),
        ] {
            facts.associate(
                the.parse()?,
                "id:alice".parse()?,
                is,
                dialog_corpus::Cardinality::Many,
            );
        }
    }
    branch
        .transaction()
        .assert(facts)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(branch)
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % sides
    }
}

const NAMES: [&str; 3] = ["p/a", "p/b", "p/c"];

fn code(error: &str) -> String {
    error
        .chars()
        .take(160)
        .collect::<String>()
        .replace('\n', " ")
}

async fn state<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> String {
    let mut said = Vec::new();
    for the in NAMES {
        for as_ in [None, Some("integer:"), Some("text:")] {
            match read(branch, operator, the, as_).await {
                Ok(rows) => said.push(format!("{}", rows.len())),
                Err(error) => said.push(format!("FAIL[{}]", code(&format!("{error:#}")))),
            }
        }
    }
    let aside = match set_aside(branch, operator).await {
        Ok((aside, _)) => aside.len().to_string(),
        Err(error) => format!("FAIL[{}]", code(&format!("{error:#}"))),
    };
    format!("reads {} aside {aside}", said.join(","))
}

/// Random programs, saved rule by rule, each read after each save.
#[dialog_common::test]
async fn zz_random() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let types = [None, None, None, Some("integer:"), Some("text:")];
    let every = [
        "",
        "",
        "",
        "",
        "cause",
        "deduced",
        "deduced",
        "stored",
        "whether",
        "pick",
        "unless",
        "unless-deduced",
    ];
    let mut dice = Dice(0x9e37_79b9_7f4a_7c15);
    for at in 0..900 {
        let mut rules: Vec<(String, DeductiveRule)> = Vec::new();
        for _ in 0..(3 + dice.roll(3)) {
            let to = NAMES[dice.roll(3)];
            let from = ["p/a", "p/b", "p/c", "p/a", "p/b", "p/c", "x/n", "x/s"][dice.roll(8)];
            let (to_as, from_as) = (types[dice.roll(5)], types[dice.roll(5)]);
            let many = dice.roll(4) > 0;
            let ask = every[dice.roll(every.len())];
            let told = format!(
                "{to}:{to_as:?}{}<-{from}:{from_as:?} {ask}",
                if many { "*" } else { "" }
            );
            match Order::Written.rule(asks(head(to, to_as, many), from, from_as, ask)) {
                Ok(rule) => rules.push((told, rule)),
                Err(_) => continue,
            }
        }
        let branch = full(&repo, &operator, &format!("random-{at}")).await?;
        for (step, (told, rule)) in rules.iter().enumerate() {
            let verdict = match install(&branch, &operator, &[rule]).await {
                Ok(()) => "saved".to_string(),
                Err(CommitError::InvalidRule { reason, .. }) => {
                    format!("refused {}", reason.code())
                }
                Err(other) => format!("OTHER {}", code(&format!("{other:#}"))),
            };
            println!(
                "ZZR {at} {step} | {told} | {verdict} | {}",
                state(&branch, &operator).await
            );
        }
        // The same rules, as a peer's.
        let branch = full(&repo, &operator, &format!("peer-{at}")).await?;
        for (_, rule) in &rules {
            plant(&branch, &operator, &[rule]).await?;
        }
        println!("ZZP {at} | {}", state(&branch, &operator).await);
    }
    Ok(())
}

/// Two rules that each ask of a cycle, one of them on the cycle the other
/// asks of.
#[dialog_common::test]
async fn zz_two_ask() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let base = [
        rule("p/a", "x/n", "")?,
        rule("p/b", "p/a", "")?,
        rule("p/a", "p/b", "")?,
        rule("p/c", "x/n", "")?,
        rule("p/c", "p/d", "")?,
    ];
    // Of the cycle of `p/c` and `p/d`, asking of that of `p/a` and `p/b`.
    let member = Order::Written.rule({
        let mut one = asks(head("p/d", None, true), "p/c", None, "");
        one["when"].as_array_mut().expect("premises").push(json!({
            "assert": { "the": { "symbol:": "p/a" }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var("w"), "deduced": true }
        }));
        one
    })?;
    let outside = rule("z/o", "p/c", "deduced")?;
    let name = |id: &Entity| {
        if *id == member.this() {
            "member"
        } else if *id == outside.this() {
            "outside"
        } else {
            "other"
        }
    };
    for (told, order) in [
        ("member first", [&member, &outside]),
        ("outside first", [&outside, &member]),
    ] {
        let branch = full(&repo, &operator, &told.replace(' ', "-")).await?;
        install(&branch, &operator, &base.iter().collect::<Vec<_>>()).await?;
        for rule in order {
            plant(&branch, &operator, &[rule]).await?;
        }
        let aside = set_aside(&branch, &operator).await;
        let aside = aside.map(|(aside, _)| aside.iter().map(name).collect::<Vec<_>>());
        println!(
            "ZZT {told}: aside {aside:?}, z/o {:?}, p/d {:?}",
            read(&branch, &operator, "z/o", None).await,
            read(&branch, &operator, "p/d", None).await
        );
    }
    // The member is there, a peer's, and set aside: the cycle is gone.
    let branch = full(&repo, &operator, "saved").await?;
    install(&branch, &operator, &base.iter().collect::<Vec<_>>()).await?;
    plant(&branch, &operator, &[&member]).await?;
    let saved = install(&branch, &operator, &[&outside]).await;
    println!(
        "ZZT saved over a member set aside: {saved:?}, z/o {:?}",
        read(&branch, &operator, "z/o", None).await
    );
    Ok(())
}

/// An effect that asks of a cycle, and a rule laid over a query.
#[dialog_common::test]
async fn zz_effect() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let ring = [
        rule("p/a", "x/n", "")?,
        rule("p/b", "p/a", "")?,
        rule("p/a", "p/b", "")?,
    ];
    let open = [rule("p/a", "x/n", "")?, rule("p/b", "p/a", "")?];
    for (told, rules) in [("ring", &ring[..]), ("open", &open[..])] {
        for ask in ["", "deduced", "cause", "pick", "whether"] {
            for late in [false, true] {
                let mut effect = asks(head("log/seen", None, true), "p/a", None, ask);
                effect["deduce"].take();
                effect.as_object_mut().expect("a rule").remove("deduce");
                effect["assert!"] =
                    json!({ "with": { "v": { "the": "log/seen", "cardinality": "many" } } });
                let effect: Result<InductiveRule, _> = serde_json::from_value(effect);
                let effect = match effect {
                    Ok(effect) => effect,
                    Err(error) => {
                        println!("ZZE {told} {ask}: no rule: {error}");
                        continue;
                    }
                };
                let branch = full(&repo, &operator, &format!("effect-{told}-{ask}-{late}")).await?;
                let rules: Vec<_> = rules.iter().collect();
                if !late {
                    install(&branch, &operator, &rules).await?;
                }
                let saved = branch
                    .transaction()
                    .assert(effect)
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await
                    .map(|_| ());
                let then = if late {
                    Some(install(&branch, &operator, &rules).await)
                } else {
                    None
                };
                let mut fact = Changes::new();
                fact.associate(
                    "x/n".parse()?,
                    "id:new".parse()?,
                    Value::SignedInt(9),
                    dialog_corpus::Cardinality::One,
                );
                fact.associate(
                    "x/ok".parse()?,
                    "id:new".parse()?,
                    Value::Boolean(true),
                    dialog_corpus::Cardinality::One,
                );
                let report = crate::Report::default();
                let fired = branch
                    .transaction()
                    .reporting(&report)
                    .assert(fact)
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await
                    .map(|_| ());
                println!(
                    "ZZE {told} asks `{ask}` late {late}: saved {saved:?} {then:?}, fact {fired:?}, log {:?}, report {}",
                    read(&branch, &operator, "log/seen", None).await,
                    code(&format!("{:?}", report.entries()))
                );
            }
        }
    }
    let branch = seeded(&repo, &operator, "laid").await?;
    install(&branch, &operator, &ring.iter().collect::<Vec<_>>()).await?;
    for ask in ["", "deduced", "cause", "pick"] {
        let laid = rule("z/o", "p/a", ask)?;
        let layer = branch.query().with(&laid);
        let found = layer
            .select(query("z/o", None, None)?)
            .perform(&operator)
            .try_vec()
            .await;
        println!("ZZL laid `{ask}`: {:?}", found.map(|rows| rows.len()));
    }
    Ok(())
}

fn number(to: &str, from: &str) -> Result<DeductiveRule> {
    rule(to, from, "")
}

/// The round trips of the commit of one rule on a replica that holds nothing
/// but the ranges a pull brings, beside a ring of `names`.
#[dialog_common::test]
async fn zz_trips() -> Result<()> {
    for apart in [20usize, 600, 20, 600, 20, 600, 20, 600, 20, 600, 20, 600] {
        for names in [2usize, 20] {
            for asker in [false, true] {
                let (owner, owner_profile) = test_session_with_peer().await;
                let shared = Shared::new(&owner, &owner_profile).await?;
                shared
                    .main
                    .rule_cache()
                    .uncompared
                    .store(true, Ordering::Relaxed);
                let mut rules = vec![number("c/r0", "x/n")?];
                for at in 1..names {
                    rules.push(number(&format!("c/r{at}"), &format!("c/r{}", at - 1))?);
                }
                for at in 0..apart {
                    rules.push(number(
                        &format!("held.a{at}/to"),
                        &format!("held.b{at}/from"),
                    )?);
                }
                // A ring that is there.
                rules.push(number("d/r0", "x/n")?);
                for at in 0..names {
                    rules.push(number(
                        &format!("d/r{}", (at + 1) % names),
                        &format!("d/r{at}"),
                    )?);
                }
                if asker {
                    rules.push(rule("z/o", "c/r1", "deduced")?);
                }
                install(&shared.main, &owner, &rules.iter().collect::<Vec<_>>()).await?;
                shared.main.push().perform(&owner).await?;
                let last = format!("c/r{}", names - 1);
                for (told, written) in [
                    ("fact", None),
                    ("apart", Some(number("own/a", "own/b")?)),
                    ("end of the chain", Some(number("own/a", &last)?)),
                    ("closes the ring", Some(number("c/r0", &last)?)),
                    ("into a ring", Some(number("d/r0", "own/b")?)),
                    ("reads a ring", Some(number("own/a", "d/r0")?)),
                    ("asks a ring", Some(rule("own/a", "d/r0", "deduced")?)),
                ] {
                    let (operator, profile) = test_session_with_peer().await;
                    let branch = shared.replica(&owner, &operator, &profile).await?;
                    branch
                        .pull(Download::MinimalRanges)
                        .perform(&operator)
                        .await?;
                    branch
                        .rule_cache()
                        .uncompared
                        .store(true, Ordering::Relaxed);
                    let env = Counting::new(operator.clone()).in_rounds().on_demand();
                    let transaction = branch.transaction();
                    let transaction = match written {
                        None => transaction
                            .assert(the!("own/a").of("id:own".parse::<Entity>()?).is(1i64)),
                        Some(rule) => transaction.assert(rule),
                    };
                    let done = transaction.commit().publish().perform(&env).await;
                    let done = match done {
                        Ok(_) => "saved".into(),
                        Err(CommitError::InvalidRule { reason, .. }) => reason.code().to_string(),
                        Err(error) => code(&format!("{error:#}")),
                    };
                    println!(
                        "ZZC apart {apart} names {names} asker {asker} | {told} | {done} | trips {} blocks {}",
                        env.round_trips(),
                        env.fetched_blocks().0
                    );
                }
            }
        }
    }
    Ok(())
}

/// An effect that asks of a cycle where nothing is there yet to fire on, saved
/// or a peer's, and the commits after it.
#[dialog_common::test]
async fn zz_quiet_effect() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let ring = [
        rule("p/a", "q/n", "")?,
        rule("p/b", "p/a", "")?,
        rule("p/a", "p/b", "")?,
    ];
    for ask in ["", "deduced", "cause"] {
        for planted in [false, true] {
            for late in [false, true] {
                let mut effect = asks(head("log/seen", None, true), "p/a", None, ask);
                effect.as_object_mut().expect("a rule").remove("deduce");
                effect["assert!"] =
                    json!({ "with": { "v": { "the": "log/seen", "cardinality": "many" } } });
                let effect: InductiveRule = serde_json::from_value(effect)?;
                let branch =
                    seeded(&repo, &operator, &format!("quiet-{ask}-{planted}-{late}")).await?;
                let mut said = Vec::new();
                for turn in 0..2 {
                    if (turn == 0) == late {
                        let rules: Vec<_> = ring.iter().collect();
                        if planted {
                            said.push(format!(
                                "ring {:?}",
                                plant(&branch, &operator, &rules)
                                    .await
                                    .map_err(|e| code(&format!("{e:#}")))
                            ));
                        } else {
                            said.push(format!(
                                "ring {:?}",
                                install(&branch, &operator, &rules)
                                    .await
                                    .map_err(|e| code(&format!("{e:#}")))
                            ));
                        }
                    } else if planted {
                        let mut facts = Changes::new();
                        effect.clone().assert(&mut facts);
                        said.push(format!(
                            "effect {:?}",
                            arrive(&branch, &operator, facts)
                                .await
                                .map(|_| ())
                                .map_err(|e| code(&format!("{e:#}")))
                        ));
                    } else {
                        let saved = branch
                            .transaction()
                            .assert(effect.clone())
                            .commit()
                            .publish()
                            .perform(&operator)
                            .await;
                        said.push(format!(
                            "effect {:?}",
                            saved.map(|_| ()).map_err(|e| code(&format!("{e:#}")))
                        ));
                    }
                }
                for (the, of) in [
                    ("x/n", "id:apart"),
                    ("q/n", "id:bob"),
                    ("x/n", "id:apart2"),
                    ("p/a", "id:stored"),
                ] {
                    let mut fact = Changes::new();
                    fact.associate(
                        the.parse()?,
                        of.parse()?,
                        Value::SignedInt(9),
                        dialog_corpus::Cardinality::One,
                    );
                    let done = branch
                        .transaction()
                        .assert(fact)
                        .commit()
                        .publish()
                        .perform(&operator)
                        .await;
                    said.push(format!(
                        "{the} {:?}",
                        done.map(|_| ()).map_err(|e| code(&format!("{e:#}")))
                    ));
                }
                said.push(format!(
                    "p/a {:?} log {:?}",
                    read(&branch, &operator, "p/a", None).await,
                    read(&branch, &operator, "log/seen", None).await
                ));
                println!(
                    "ZZQ `{ask}` planted {planted} late {late}: {}",
                    said.join(" ; ")
                );
            }
        }
    }
    Ok(())
}

/// One replica saves an effect that asks of a relation, another the rules that
/// put it on a cycle. Each is accepted; then one pulls the other.
#[dialog_common::test]
async fn zz_quiet_synced() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let ring = [
        rule("p/a", "q/n", "")?,
        rule("p/b", "p/a", "")?,
        rule("p/a", "p/b", "")?,
    ];
    for ask in ["", "deduced", "cause"] {
        for stored in [false, true] {
            for pulls in ["effect", "ring"] {
                let mut effect = asks(head("log/seen", None, true), "p/a", None, ask);
                effect.as_object_mut().expect("a rule").remove("deduce");
                effect["assert!"] =
                    json!({ "with": { "v": { "the": "log/seen", "cardinality": "many" } } });
                let effect: InductiveRule = serde_json::from_value(effect)?;
                let of = |it: &str| format!("synced-{ask}-{stored}-{pulls}-{it}");
                let fact = |the: &str, of: &str| -> Result<Changes> {
                    let mut fact = Changes::new();
                    fact.associate(
                        the.parse()?,
                        of.parse()?,
                        Value::SignedInt(9),
                        dialog_corpus::Cardinality::One,
                    );
                    Ok(fact)
                };
                let one = seeded(&repo, &operator, &of("one")).await?;
                if stored {
                    one.transaction()
                        .assert(fact("q/n", "id:alice")?)
                        .commit()
                        .publish()
                        .perform(&operator)
                        .await?;
                }
                let name = of("other");
                let other = repo.branch(name.as_str()).open().perform(&operator).await?;
                pull(&other, &one, &operator).await?;
                one.transaction()
                    .assert(effect)
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
                install(&other, &operator, &ring.iter().collect::<Vec<_>>()).await?;
                let (here, there) = if pulls == "effect" {
                    (&one, &other)
                } else {
                    (&other, &one)
                };
                let pulled = pull(here, there, &operator).await;
                let mut said = vec![format!(
                    "pull {:?}",
                    pulled.map(|_| ()).map_err(|e| code(&format!("{e:#}")))
                )];
                for (the, of) in [("x/n", "id:apart"), ("q/n", "id:bob"), ("x/n", "id:apart2")] {
                    let done = here
                        .transaction()
                        .assert(fact(the, of)?)
                        .commit()
                        .publish()
                        .perform(&operator)
                        .await;
                    said.push(format!(
                        "{the} {:?}",
                        done.map(|_| ()).map_err(|e| code(&format!("{e:#}")))
                    ));
                }
                said.push(format!(
                    "p/a {:?}",
                    read(here, &operator, "p/a", None).await
                ));
                said.push(format!(
                    "log {:?}",
                    read(here, &operator, "log/seen", None).await
                ));
                println!(
                    "ZZS `{ask}` stored {stored}, the one with the {pulls} pulls: {}",
                    said.join(" ; ")
                );
            }
        }
    }
    Ok(())
}

/// Rules around a cycle, and rules outside it that ask whether its facts were
/// deduced and what caused them: each answer beside the one worked out by hand
/// from the plain reads.
#[dialog_common::test]
async fn zz_answered() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let (mut right, mut wrong) = (0, 0);
    let mut seed = 7u64;
    let mut next = |below: usize| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) as usize % below
    };
    for program in 0..150 {
        let branch = full(&repo, &operator, &format!("answered-{program}")).await?;
        let mut stored = Vec::new();
        for name in NAMES {
            stored.push(read(&branch, &operator, name, None).await?);
        }
        let mut edges = vec![(1usize, Some(0usize)), (0, Some(1))];
        for _ in 0..next(5) {
            let from = next(NAMES.len() + 1);
            edges.push((next(NAMES.len()), (from < NAMES.len()).then_some(from)));
        }
        edges.sort();
        edges.dedup();
        for (to, from) in &edges {
            install(
                &branch,
                &operator,
                &[&rule(
                    NAMES[*to],
                    from.map_or("x/n", |from| NAMES[from]),
                    "",
                )?],
            )
            .await?;
        }
        for (at, name) in NAMES.iter().enumerate() {
            install(
                &branch,
                &operator,
                &[
                    &rule(&format!("out.t/n{at}"), name, "deduced")?,
                    &rule(&format!("out.f/n{at}"), name, "stored")?,
                    &rule(&format!("out.c/n{at}"), name, "cause")?,
                ],
            )
            .await?;
        }
        let given = read(&branch, &operator, "x/n", None).await?;
        for (at, name) in NAMES.iter().enumerate() {
            let mut deduced = Vec::new();
            for (_, from) in edges.iter().filter(|(to, _)| *to == at) {
                deduced.extend(match from {
                    Some(from) => read(&branch, &operator, NAMES[*from], None).await?,
                    None => given.clone(),
                });
            }
            deduced.sort();
            deduced.dedup();
            for (kind, expected) in [("t", &deduced), ("f", &stored[at])] {
                let got = read(&branch, &operator, &format!("out.{kind}/n{at}"), None).await;
                match &got {
                    Ok(got) if got == expected => right += 1,
                    _ => {
                        wrong += 1;
                        println!(
                            "ZZA wrong {program} {edges:?} {kind} {name}: {got:?} for {expected:?}"
                        );
                    }
                }
            }
            if program < 6 {
                println!(
                    "ZZA cause {edges:?} {name}: {:?}",
                    read(&branch, &operator, &format!("out.c/n{at}"), None)
                        .await
                        .map_err(|e| code(&format!("{e:#}")))
                );
            }
        }
        if set_aside(&branch, &operator).await?.0.is_empty() {
            right += 1
        } else {
            println!("ZZA aside {program}")
        }
    }
    println!("ZZA right {right} wrong {wrong}");
    Ok(())
}

/// What a path reaches over a line of links: the time and the round trips of
/// the plain read, and of the one that asks.
#[dialog_common::test]
async fn zz_answered_cost() -> Result<()> {
    let path = |from: &str| -> Result<DeductiveRule> {
        let mut when = vec![json!({
            "assert": { "the": { "symbol:": "l/next" }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var(if from.is_empty() { "v" } else { "y" }) }
        })];
        if !from.is_empty() {
            when.push(json!({
                "assert": { "the": { "symbol:": from }, "cardinality": "many" },
                "where": { "of": var("y"), "is": var("v") }
            }));
        }
        Order::Written.rule(json!({
            "deduce": [{ "attribute": head("l/path", None, true), "of": var("this"), "is": var("v") }],
            "when": when
        }))
    };
    for links in [10usize, 40, 100] {
        let (owner, owner_profile) = test_session_with_peer().await;
        let shared = Shared::new(&owner, &owner_profile).await?;
        install(
            &shared.main,
            &owner,
            &[
                &path("")?,
                &path("l/path")?,
                &rule("z/plain", "l/path", "")?,
                &rule("z/asks", "l/path", "deduced")?,
            ],
        )
        .await?;
        let mut facts = Changes::new();
        for at in 0..links {
            facts.associate(
                "x/ok".parse()?,
                format!("id:n{at:04}").parse()?,
                Value::Boolean(true),
                dialog_corpus::Cardinality::One,
            );
            facts.associate(
                "l/next".parse()?,
                format!("id:n{at:04}").parse()?,
                Value::Entity(format!("id:n{:04}", at + 1).parse()?),
                dialog_corpus::Cardinality::Many,
            );
        }
        shared
            .main
            .transaction()
            .assert(facts)
            .commit()
            .publish()
            .perform(&owner)
            .await?;
        shared.main.push().perform(&owner).await?;
        for of in [None, Some("id:n0002".parse::<Entity>()?)] {
            for the in ["z/plain", "z/asks", "z/plain", "z/asks"] {
                let (operator, profile) = test_session_with_peer().await;
                let branch = shared.replica(&owner, &operator, &profile).await?;
                branch
                    .pull(Download::MinimalRanges)
                    .perform(&operator)
                    .await?;
                let env = Counting::new(operator.clone()).in_rounds().on_demand();
                let cold = branch
                    .select(query(the, None, of.as_ref())?)
                    .perform(&env)
                    .try_vec()
                    .await?
                    .len();
                let from = std::time::Instant::now();
                let warm = branch
                    .select(query(the, None, of.as_ref())?)
                    .perform(&operator)
                    .try_vec()
                    .await?
                    .len();
                println!(
                    "ZZB links {links} bound {} {the}: rows {cold} {warm} trips {} blocks {} warm {:?}",
                    of.is_some(),
                    env.round_trips(),
                    env.fetched_blocks().0,
                    from.elapsed()
                );
            }
        }
    }
    Ok(())
}
