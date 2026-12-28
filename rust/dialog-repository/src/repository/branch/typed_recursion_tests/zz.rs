//! Probes for the review of #1786.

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
        for is in [Value::SignedInt(at as i128 + 1), Value::String(format!("t{at}"))] {
            facts.associate(the.parse()?, "id:alice".parse()?, is, dialog_corpus::Cardinality::Many);
        }
    }
    branch.transaction().assert(facts).commit().publish().perform(operator).await?;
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
    error.chars().take(160).collect::<String>().replace('\n', " ")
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
        "", "", "", "", "cause", "deduced", "deduced", "stored", "whether", "pick", "unless",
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
            let told = format!("{to}:{to_as:?}{}<-{from}:{from_as:?} {ask}", if many { "*" } else { "" });
            match Order::Written.rule(asks(head(to, to_as, many), from, from_as, ask)) {
                Ok(rule) => rules.push((told, rule)),
                Err(_) => continue,
            }
        }
        let branch = full(&repo, &operator, &format!("random-{at}")).await?;
        for (step, (told, rule)) in rules.iter().enumerate() {
            let verdict = match install(&branch, &operator, &[rule]).await {
                Ok(()) => "saved".to_string(),
                Err(CommitError::InvalidRule { reason, .. }) => format!("refused {}", reason.code()),
                Err(other) => format!("OTHER {}", code(&format!("{other:#}"))),
            };
            println!("ZZR {at} {step} | {told} | {verdict} | {}", state(&branch, &operator).await);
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
        if *id == member.this() { "member" } else if *id == outside.this() { "outside" } else { "other" }
    };
    for (told, order) in [("member first", [&member, &outside]), ("outside first", [&outside, &member])] {
        let branch = full(&repo, &operator, &told.replace(' ', "-")).await?;
        install(&branch, &operator, &base.iter().collect::<Vec<_>>()).await?;
        for rule in order {
            plant(&branch, &operator, &[rule]).await?;
        }
        let aside = set_aside(&branch, &operator).await;
        let aside = aside.map(|(aside, _)| aside.iter().map(name).collect::<Vec<_>>());
        println!("ZZT {told}: aside {aside:?}, z/o {:?}, p/d {:?}",
            read(&branch, &operator, "z/o", None).await, read(&branch, &operator, "p/d", None).await);
    }
    // The member is there, a peer's, and set aside: the cycle is gone.
    let branch = full(&repo, &operator, "saved").await?;
    install(&branch, &operator, &base.iter().collect::<Vec<_>>()).await?;
    plant(&branch, &operator, &[&member]).await?;
    let saved = install(&branch, &operator, &[&outside]).await;
    println!("ZZT saved over a member set aside: {saved:?}, z/o {:?}", read(&branch, &operator, "z/o", None).await);
    Ok(())
}

/// An effect that asks of a cycle, and a rule laid over a query.
#[dialog_common::test]
async fn zz_effect() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let ring = [rule("p/a", "x/n", "")?, rule("p/b", "p/a", "")?, rule("p/a", "p/b", "")?];
    let open = [rule("p/a", "x/n", "")?, rule("p/b", "p/a", "")?];
    for (told, rules) in [("ring", &ring[..]), ("open", &open[..])] {
        for ask in ["", "deduced", "cause", "pick", "whether"] {
            for late in [false, true] {
                let mut effect = asks(head("log/seen", None, true), "p/a", None, ask);
                effect["deduce"].take();
                effect.as_object_mut().expect("a rule").remove("deduce");
                effect["assert!"] = json!({ "with": { "v": { "the": "log/seen", "cardinality": "many" } } });
                let effect: Result<InductiveRule, _> = serde_json::from_value(effect);
                let effect = match effect {
                    Ok(effect) => effect,
                    Err(error) => { println!("ZZE {told} {ask}: no rule: {error}"); continue; }
                };
                let branch = full(&repo, &operator, &format!("effect-{told}-{ask}-{late}")).await?;
                let rules: Vec<_> = rules.iter().collect();
                if !late { install(&branch, &operator, &rules).await?; }
                let saved = branch.transaction().assert(effect).commit().publish().perform(&operator).await.map(|_| ());
                let then = if late { Some(install(&branch, &operator, &rules).await) } else { None };
                let mut fact = Changes::new();
                fact.associate("x/n".parse()?, "id:new".parse()?, Value::SignedInt(9), dialog_corpus::Cardinality::One);
                fact.associate("x/ok".parse()?, "id:new".parse()?, Value::Boolean(true), dialog_corpus::Cardinality::One);
                let report = crate::Report::default();
                let fired = branch.transaction().reporting(&report).assert(fact).commit().publish().perform(&operator).await.map(|_| ());
                println!("ZZE {told} asks `{ask}` late {late}: saved {saved:?} {then:?}, fact {fired:?}, log {:?}, report {}",
                    read(&branch, &operator, "log/seen", None).await, code(&format!("{:?}", report.entries())));
            }
        }
    }
    let branch = seeded(&repo, &operator, "laid").await?;
    install(&branch, &operator, &ring.iter().collect::<Vec<_>>()).await?;
    for ask in ["", "deduced", "cause", "pick"] {
        let laid = rule("z/o", "p/a", ask)?;
        let layer = branch.query().with(&laid);
        let found = layer.select(query("z/o", None, None)?).perform(&operator).try_vec().await;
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
                shared.main.rule_cache().uncompared.store(true, Ordering::Relaxed);
                let mut rules = vec![number("c/r0", "x/n")?];
                for at in 1..names {
                    rules.push(number(&format!("c/r{at}"), &format!("c/r{}", at - 1))?);
                }
                for at in 0..apart {
                    rules.push(number(&format!("held.a{at}/to"), &format!("held.b{at}/from"))?);
                }
                // A ring that is there.
                rules.push(number("d/r0", "x/n")?);
                for at in 0..names {
                    rules.push(number(&format!("d/r{}", (at + 1) % names), &format!("d/r{at}"))?);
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
                    branch.pull(Download::MinimalRanges).perform(&operator).await?;
                    branch.rule_cache().uncompared.store(true, Ordering::Relaxed);
                    let env = Counting::new(operator.clone()).on_demand();
                    let transaction = branch.transaction();
                    let transaction = match written {
                        None => transaction.assert(the!("own/a").of("id:own".parse::<Entity>()?).is(1i64)),
                        Some(rule) => transaction.assert(rule),
                    };
                    let work = async { transaction.commit().publish().perform(&env).await };
                    let (done, rounds) = env.rounds(crate::helpers::Order::Together, work).await;
                    let done = match done {
                        Ok(_) => "saved".into(),
                        Err(CommitError::InvalidRule { reason, .. }) => reason.code().to_string(),
                        Err(error) => code(&format!("{error:#}")),
                    };
                    println!("ZZC apart {apart} names {names} asker {asker} | {told} | {done} | trips {} blocks {}",
                        rounds.len(), env.fetched_blocks().0);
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
    let ring = [rule("p/a", "q/n", "")?, rule("p/b", "p/a", "")?, rule("p/a", "p/b", "")?];
    for ask in ["", "deduced", "cause"] {
        for planted in [false, true] {
            for late in [false, true] {
                let mut effect = asks(head("log/seen", None, true), "p/a", None, ask);
                effect.as_object_mut().expect("a rule").remove("deduce");
                effect["assert!"] = json!({ "with": { "v": { "the": "log/seen", "cardinality": "many" } } });
                let effect: InductiveRule = serde_json::from_value(effect)?;
                let branch = seeded(&repo, &operator, &format!("quiet-{ask}-{planted}-{late}")).await?;
                let mut said = Vec::new();
                for turn in 0..2 {
                    if (turn == 0) == late {
                        let rules: Vec<_> = ring.iter().collect();
                        if planted {
                            said.push(format!("ring {:?}", plant(&branch, &operator, &rules).await.map_err(|e| code(&format!("{e:#}")))));
                        } else {
                            said.push(format!("ring {:?}", install(&branch, &operator, &rules).await.map_err(|e| code(&format!("{e:#}")))));
                        }
                    } else if planted {
                        let mut facts = Changes::new();
                        effect.clone().assert(&mut facts);
                        said.push(format!("effect {:?}", arrive(&branch, &operator, facts).await.map(|_| ()).map_err(|e| code(&format!("{e:#}")))));
                    } else {
                        let saved = branch.transaction().assert(effect.clone()).commit().publish().perform(&operator).await;
                        said.push(format!("effect {:?}", saved.map(|_| ()).map_err(|e| code(&format!("{e:#}")))));
                    }
                }
                for (the, of) in [("x/n", "id:apart"), ("q/n", "id:new"), ("x/n", "id:apart2"), ("p/a", "id:stored")] {
                    let mut fact = Changes::new();
                    fact.associate(the.parse()?, of.parse()?, Value::SignedInt(9), dialog_corpus::Cardinality::One);
                    let done = branch.transaction().assert(fact).commit().publish().perform(&operator).await;
                    said.push(format!("{the} {:?}", done.map(|_| ()).map_err(|e| code(&format!("{e:#}")))));
                }
                println!("ZZQ `{ask}` planted {planted} late {late}: {}", said.join(" ; "));
            }
        }
    }
    Ok(())
}

/// A cycle read from two places, one of which asks it what its rows do not
/// keep: what stays answers as on a branch that never had what went.
#[dialog_common::test]
async fn zz_two_places() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let start = rule("p/a", "x/n", "")?;
    let on = rule("p/b", "p/a", "")?;
    let closes = rule("p/a", "p/b", "")?;
    // The cycle read for one value, given by another premise, at both names.
    let looks_up = Order::Written.rule({
        let mut one = asks(head("z/two", None, true), "x/n", None, "");
        for the in ["p/a", "p/b"] {
            one["when"].as_array_mut().expect("premises").push(json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                "where": { "of": var("this"), "is": var("v") }
            }));
        }
        one
    })?;
    let mut wrong = 0;
    let mut checks = 0;
    for ask in ["cause", "deduced", "stored", "whether", "pick"] {
        let within = rule("p/b", "p/a", ask)?;
        let outside = rule("z/one", "p/a", ask)?;
        let around = [&looks_up, &outside];
        let programs: [(&str, Vec<&DeductiveRule>, &DeductiveRule); 2] = [
            ("asks last", vec![&start, &on, &closes], &within),
            ("closes last", vec![&start, &on, &within], &closes),
        ];
        for (told, held, last) in programs {
            for readers_first in [true, false] {
                for by_peer in [false, true] {
                    let name = format!("{ask}-{told}-{readers_first}-{by_peer}").replace(' ', "-");
                    let with = full(&repo, &operator, &format!("with-{name}")).await?;
                    let without = full(&repo, &operator, &format!("without-{name}")).await?;
                    for branch in [&with, &without] {
                        for rule in &held {
                            install(branch, &operator, &[*rule]).await?;
                        }
                        if readers_first {
                            install(branch, &operator, &around).await?;
                        }
                    }
                    let verdict = if by_peer {
                        plant(&with, &operator, &[last]).await?;
                        "peer".to_string()
                    } else {
                        match install(&with, &operator, &[last]).await {
                            Ok(()) => "SAVED".into(),
                            Err(CommitError::InvalidRule { reason, .. }) => format!("refused {}", reason.code()),
                            Err(other) => format!("OTHER {other:#}"),
                        }
                    };
                    if !readers_first {
                        install(&with, &operator, &around).await?;
                        install(&without, &operator, &around).await?;
                    }
                    let mut said = Vec::new();
                    for the in ["p/a", "p/b", "z/one", "z/two"] {
                        for as_ in [None, Some("integer:")] {
                            let a = read(&with, &operator, the, as_).await.map_err(|e| format!("{e:#}"));
                            let b = read(&without, &operator, the, as_).await.map_err(|e| format!("{e:#}"));
                            checks += 1;
                            if a != b || a.is_err() {
                                wrong += 1;
                                said.push(format!("{the}: {a:?} for {b:?}"));
                            } else {
                                said.push(format!("{the}={}", a.map(|rows| rows.len()).unwrap_or(0)));
                            }
                        }
                    }
                    let (aside, _) = set_aside(&with, &operator).await?;
                    println!("ZZ places {name} | {verdict} | aside {} | {}", aside.len(), said.join(", "));
                }
            }
        }
    }
    println!("ZZ places wrong {wrong} of {checks}");
    Ok(())
}
