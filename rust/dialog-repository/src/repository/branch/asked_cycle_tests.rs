//! A read from outside a cycle of rules asks whether a fact of it was deduced
//! and what caused it: it answers as it does of the same rules drawn out into
//! a chain with no cycle, and a replica that pulls the two halves from two
//! others goes on committing.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Proposition,
    Relation, Term,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Download};

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    format!("id:{name}").parse().expect("an entity")
}

fn claim(the: &str, of: &str, is: &str) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: entity(of),
        is: Value::String(is.into()),
        cardinality: Some(Cardinality::Many),
    }
}

/// `to(this) = value` for each `from(this) = value`, `to` under `cardinality`.
fn copies(to: &str, from: &str, cardinality: &str) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "value": { "the": from, "as": "text:", "cardinality": "many" } } },
            "where": { "this": variable("this"), "value": variable("value") }
        }],
        "deduce": [{
            "attribute": { "the": to, "as": "text:", "cardinality": cardinality },
            "of": variable("this"),
            "is": variable("value")
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The rules of a ring: `ring/a` holds what `ring/source` does, and what it
/// holds comes back to it by `ring/b`.
fn ring() -> Result<Vec<DeductiveRule>> {
    Ok(vec![
        copies("ring/a", "ring/source", "many")?,
        copies("ring/b", "ring/a", "many")?,
        copies("ring/a", "ring/b", "many")?,
    ])
}

/// The variables `query` binds, of those [`asks`] names.
fn bound(query: &AttributeQuery) -> Vec<&'static str> {
    let names = [
        ("this", query.of().name()),
        ("value", query.is().name()),
        ("deduced", query.deduced().name()),
        ("cause", query.cause().name()),
    ];
    let bound = names.into_iter().filter(|(_, named)| named.is_some());
    bound.map(|(name, _)| name).collect()
}

/// A read of `the`, of `of` where given, asking `deduced` and the cause.
fn asks(
    the: &str,
    of: Option<&str>,
    cardinality: Cardinality,
    deduced: Term<bool>,
    cause: bool,
) -> AttributeQuery {
    AttributeQuery::new(
        Term::from(relation(the)),
        match of {
            Some(of) => Term::from(entity(of)),
            None => Term::<Entity>::var("this"),
        },
        Term::var("value"),
        match cause {
            true => Term::var("cause"),
            false => Term::blank(),
        },
        Some(cardinality),
    )
    .with_deduced(deduced)
}

fn spelled(rows: Vec<PremiseRow>, select: &[&str]) -> Vec<String> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            let of = |name: &&str| match row.get(name) {
                Some(Value::String(text)) => text.clone(),
                Some(Value::Entity(entity)) => entity.to_string(),
                Some(other) => format!("{other:?}"),
                None => "-".to_string(),
            };
            select.iter().map(of).collect::<Vec<_>>().join(" ")
        })
        .collect();
    spelled.sort();
    spelled
}

async fn rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    read: AttributeQuery,
) -> Result<Vec<String>> {
    let select = bound(&read);
    let query = PremiseQuery::new(vec![read.into()], select.iter().copied())?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(spelled(rows, &select))
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: Vec<AttributeStatement>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for claim in claims {
        transaction = transaction.assert(claim);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
) -> Result<()> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// Every way of asking is answered of `ring/a` as of `chain/a`, which the same
/// rules derive without a cycle: once round is as far as a value goes.
async fn alike_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    for head in ["many", "one"] {
        let branch = repository.branch(head).open().perform(session).await?;
        install(
            &branch,
            session,
            &[
                copies("ring/a", "ring/source", head)?,
                copies("ring/b", "ring/a", "many")?,
                copies("ring/a", "ring/b", head)?,
                copies("chain/first", "ring/source", "many")?,
                copies("chain/b", "chain/first", "many")?,
                copies("chain/a", "ring/source", head)?,
                copies("chain/a", "chain/b", head)?,
            ],
        )
        .await?;
        let stored = |of: &str, is: &str| {
            let places = ["ring/a", "chain/a", "chain/first"];
            places.map(|the| claim(the, of, is)).to_vec()
        };
        commit(&branch, session, vec![claim("ring/source", "a", "one")]).await?;
        let both = vec![
            claim("ring/source", "a", "two"),
            claim("ring/source", "b", "three"),
        ];
        commit(&branch, session, both).await?;
        commit(&branch, session, stored("a", "one")).await?;
        commit(&branch, session, stored("c", "four")).await?;

        for cardinality in [Cardinality::Many, Cardinality::One] {
            for of in [None, Some("a"), Some("c")] {
                for deduced in [Term::from(true), Term::from(false), Term::var("deduced")] {
                    for cause in [false, true] {
                        let read = |the| asks(the, of, cardinality, deduced.clone(), cause);
                        let found = rows(&branch, session, read("ring/a")).await?;
                        assert_eq!(
                            found,
                            rows(&branch, session, read("chain/a")).await?,
                            "{head} {cardinality:?} {of:?} {deduced:?} {cause}"
                        );
                        assert!(!found.is_empty(), "{head} {of:?} {deduced:?}");
                    }
                }
            }
        }
        let read = |deduced: bool| {
            let deduced = Term::from(deduced);
            asks("ring/a", None, Cardinality::Many, deduced, false)
        };
        assert_eq!(
            rows(&branch, session, read(true)).await?,
            ["id:a one", "id:a two", "id:b three", "id:c four"]
        );
        assert_eq!(
            rows(&branch, session, read(false)).await?,
            ["id:a one", "id:c four"]
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_of_a_cycle_as_of_a_chain_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    alike_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_of_a_cycle_as_of_a_chain_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    alike_scenario(&session, &peer).await
}

/// `ring/seen(this) = value` for each `ring/a(this) = value` that was deduced,
/// or, where `cause`, that `ring/source` holds by the same cause.
fn effect(cause: bool) -> Result<InductiveRule> {
    let mut when = vec![serde_json::to_value(Proposition::from(asks(
        "ring/a",
        None,
        Cardinality::Many,
        if cause {
            Term::blank()
        } else {
            Term::from(true)
        },
        cause,
    )))?];
    if cause {
        when.push(serde_json::to_value(Proposition::from(
            AttributeQuery::new(
                Term::from(relation("ring/source")),
                Term::<Entity>::var("this"),
                Term::var("value"),
                Term::var("cause"),
                Some(Cardinality::Many),
            ),
        ))?);
    }
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": when,
        "induce": { "assert": [{
            "attribute": { "the": "ring/seen", "as": "text:", "cardinality": "many" },
            "of": variable("this"),
            "is": variable("value")
        }] }
    }))?;
    Ok(descriptor.compile()?)
}

/// One replica saves an effect that asks of `ring/a`, another the ring. Each is
/// accepted, and whichever pulls the other goes on: a commit of an unrelated
/// fact lands, and the effect fires on what the ring derives after. So does one
/// that saves both itself.
async fn effect_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let plain = |the: &str| asks(the, None, Cardinality::Many, Term::blank(), false);
    for cause in [false, true] {
        for way in ["effect pulls", "ring pulls", "effect first", "ring first"] {
            let named = |it: &str| format!("{}-{cause}-{it}", way.replace(' ', "-"));
            let (one, other) = (named("one"), named("other"));
            let one = repository
                .branch(one.as_str())
                .open()
                .perform(session)
                .await?;
            commit(&one, session, vec![claim("ring/source", "old", "old")]).await?;
            let other = match way {
                "effect pulls" | "ring pulls" => {
                    let other = repository.branch(other.as_str());
                    let other = other.open().perform(session).await?;
                    let pulled = other.pull(Download::MinimalRanges).from(&one);
                    pulled.perform(session).await?;
                    other
                }
                _ => one.clone(),
            };
            if way == "ring first" {
                install(&other, session, &ring()?).await?;
            }
            let saved = one.transaction().assert(&effect(cause)?).commit().publish();
            saved.perform(session).await?;
            if way != "ring first" {
                install(&other, session, &ring()?).await?;
            }
            let (here, there) = match way {
                "ring pulls" => (&other, &one),
                _ => (&one, &other),
            };
            if way.ends_with("pulls") {
                let pulled = here.pull(Download::MinimalRanges).from(there);
                pulled.perform(session).await?;
            }

            commit(here, session, vec![claim("ring/apart", "new", "apart")]).await?;
            assert_eq!(
                rows(here, session, plain("ring/apart")).await?,
                ["id:new apart"],
                "{way} {cause}"
            );
            commit(here, session, vec![claim("ring/source", "new", "new")]).await?;
            let seen = rows(here, session, plain("ring/seen")).await?;
            assert!(
                seen.contains(&"id:new new".to_string()),
                "{way} {cause}: {seen:?}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_commits_beside_an_effect_that_asks_of_a_cycle_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    effect_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_commits_beside_an_effect_that_asks_of_a_cycle_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    effect_scenario(&session, &peer).await
}

/// A subscription that asks follows a fact as it comes to be deduced, stored
/// beside it, and no longer deduced: each poll says what a new query would.
#[dialog_common::test]
async fn it_follows_whether_a_fact_of_a_cycle_was_deduced() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    for asked in [Term::from(true), Term::from(false), Term::var("deduced")] {
        let name = format!("{asked:?}").replace(|it: char| !it.is_ascii_alphanumeric(), "-");
        let branch = repository
            .branch(name.as_str())
            .open()
            .perform(&session)
            .await?;
        install(&branch, &session, &ring()?).await?;
        let read = || asks("ring/a", None, Cardinality::Many, asked.clone(), false);
        let select = bound(&read());
        let mut subscription = branch.subscribe(PremiseQuery::new(
            vec![read().into()],
            select.iter().copied(),
        )?);
        let mut held: Vec<String> = Vec::new();
        for turn in 0..6 {
            let source = claim("ring/source", "a", "one");
            let stored = claim("ring/a", "a", "one");
            let transaction = branch.transaction();
            let transaction = match turn {
                0 => transaction.assert(claim("ring/apart", "a", "apart")),
                1 => transaction.assert(source),
                2 => transaction.assert(stored),
                3 => transaction.retract(source),
                4 => transaction.assert(claim("ring/source", "b", "two")),
                _ => transaction.retract(stored),
            };
            transaction.commit().publish().perform(&session).await?;
            if let Some(change) = subscription.poll(&session).await? {
                let gone = spelled(change.retracted, &select);
                held.retain(|row| !gone.contains(row));
                held.extend(spelled(change.asserted, &select));
                held.sort();
            }
            assert_eq!(
                held,
                rows(&branch, &session, read()).await?,
                "{asked:?} after {turn}"
            );
        }
    }
    Ok(())
}

#[derive(Clone, Debug)]
struct Made {
    to: usize,
    from: Option<usize>,
    guard: Option<usize>,
    hop: bool,
    layer: u8,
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
const REL: [&str; 3] = ["a", "b", "c"];
const TOP: usize = 9;

fn name(ring: bool, level: usize, at: usize) -> String {
    if ring {
        format!("ring/{}", REL[at])
    } else {
        format!("l{level}/{}", REL[at])
    }
}

fn made(rule: &Made, ring: bool, level: usize, cards: &[bool; 3]) -> Result<DeductiveRule> {
    let field = |the: &str, as_: &str| json!({ "assert": { "with": { "value": { "the": the, "as": as_, "cardinality": "many" } } } });
    let mut when = vec![];
    let body = match rule.from {
        None => "ring/source".to_string(),
        Some(at) => name(ring, level.wrapping_sub(1), at),
    };
    let holder = if rule.hop { "over" } else { "this" };
    let mut read = json!({ "assert": { "the": { "symbol:": body }, "cardinality": "many" }, "where": { "of": variable(holder), "is": variable("value") } });
    if rule.layer == 2 {
        read["where"]["in"] = variable("where");
    }
    when.push(read);
    if rule.hop {
        let mut up = field("ring/up", "entity:");
        up["where"] = json!({ "this": variable("this"), "value": variable("over") });
        when.push(up);
    }
    if let Some(at) = rule.guard {
        when.push(json!({ "assert": { "the": { "symbol:": format!("guard/g{at}") }, "cardinality": "many" }, "where": { "of": variable("this"), "is": variable("held") } }));
    }
    let mut attribute = json!({ "the": name(ring, level, rule.to), "as": "text:", "cardinality": if cards[rule.to] { "many" } else { "one" } });
    if rule.layer == 1 {
        attribute["in"] = json!("session:");
    }
    if rule.layer == 2 {
        attribute["in"] = variable("where");
    }
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": when,
        "deduce": [{ "attribute": attribute, "of": variable("this"), "is": variable("value") }]
    }))?;
    Ok(descriptor.compile()?)
}

fn every(the: &str) -> Vec<(String, AttributeQuery)> {
    let mut all = vec![];
    for cardinality in [Cardinality::Many, Cardinality::One] {
        for of in [None, Some("a"), Some("c")] {
            for deduced in [
                Term::blank(),
                Term::from(true),
                Term::from(false),
                Term::var("deduced"),
            ] {
                for cause in [false, true] {
                    for layer in 0..4 {
                        let read = asks(the, of, cardinality, deduced.clone(), cause);
                        let read = match layer {
                            0 => read,
                            1 => read.with_layer(Term::var("layer")),
                            2 => read.with_layer(Term::from(
                                "memory:".parse::<Entity>().expect("layer"),
                            )),
                            _ => read.with_layer(Term::from(
                                "session:".parse::<Entity>().expect("layer"),
                            )),
                        };
                        all.push((
                            format!(
                                "{cardinality:?} {of:?} ded={deduced:?} cause={cause} layer={layer}"
                            ),
                            read,
                        ));
                    }
                }
            }
        }
    }
    all
}

async fn zz_rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    read: AttributeQuery,
) -> Result<Vec<String>> {
    let mut select = bound(&read);
    if read.layer().name().is_some() {
        select.push("layer");
    }
    let query = PremiseQuery::new(vec![read.into()], select.iter().copied())?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(spelled(rows, &select))
}

async fn zz_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    programs: usize,
    seed: u64,
    guards: bool,
    layers: bool,
) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let mut dice = Dice(seed);
    let (mut reads, mut wrong, mut errors, mut failed, mut apart, mut asked_of_cycle, mut fired) =
        (0, 0, 0, 0, 0, 0, 0);
    for program in 0..programs {
        let cards = [dice.roll(3) > 0, dice.roll(3) > 0, dice.roll(3) > 0];
        // A ring through two or three of them, and rules beside it.
        let round = 2 + dice.roll(2);
        let mut rules: Vec<Made> = vec![];
        let extra = |dice: &mut Dice| (guards && dice.roll(3) == 0).then(|| dice.roll(2));
        let lay = |dice: &mut Dice| {
            if layers {
                [0, 0, 1, 2][dice.roll(4)]
            } else {
                0
            }
        };
        for at in 0..round {
            rules.push(Made {
                to: (at + 1) % round,
                from: Some(at),
                guard: extra(&mut dice),
                hop: dice.roll(3) == 0,
                layer: lay(&mut dice),
            });
        }
        rules.push(Made {
            to: dice.roll(3),
            from: None,
            guard: extra(&mut dice),
            hop: false,
            layer: lay(&mut dice),
        });
        for _ in 0..dice.roll(3) {
            rules.push(Made {
                to: dice.roll(3),
                from: Some(dice.roll(3)),
                guard: extra(&mut dice),
                hop: dice.roll(2) == 0,
                layer: lay(&mut dice),
            });
        }
        let many = 2 + dice.roll(2);
        let mut branches = vec![];
        for at in 0..many {
            branches.push(
                repository
                    .branch(format!("p{seed}-{program}-{at}").as_str())
                    .open()
                    .perform(session)
                    .await?,
            );
        }
        let main = &branches[0];
        let mut drawn = vec![];
        for level in 0..=TOP {
            for rule in &rules {
                if level > 0 || rule.from.is_none() {
                    drawn.push(made(rule, false, level, &cards)?);
                }
            }
        }
        install(main, session, &drawn).await?;
        // Facts, each stored on every level as on the ring.
        for step in 0..(4 + dice.roll(4)) {
            let of = ["a", "b", "c"][dice.roll(3)];
            let is = ["one", "two"][dice.roll(2)];
            match if step == 0 { 0 } else { dice.roll(5) } {
                0 | 1 => commit(main, session, vec![claim("ring/source", of, is)]).await?,
                2 => {
                    let up = AttributeStatement {
                        the: relation("ring/up"),
                        of: entity(of),
                        is: Value::Entity(entity(["a", "b", "c"][dice.roll(3)])),
                        cardinality: Some(Cardinality::Many),
                    };
                    commit(main, session, vec![up]).await?
                }
                3 => {
                    commit(
                        main,
                        session,
                        vec![claim(&format!("guard/g{}", dice.roll(2)), of, "held")],
                    )
                    .await?
                }
                _ => {
                    let at = dice.roll(3);
                    let mut claims = vec![claim(&name(true, 0, at), of, is)];
                    for level in 0..=TOP {
                        claims.push(claim(&name(false, level, at), of, is));
                    }
                    commit(main, session, claims).await?
                }
            }
        }
        for other in &branches[1..] {
            other
                .pull(Download::MinimalRanges)
                .from(main)
                .perform(session)
                .await?;
        }
        // Each saves its share of the ring, and one of them the effect.
        for rule in &rules {
            let on = &branches[dice.roll(many)];
            install(on, session, &[made(rule, true, 0, &cards)?]).await?;
        }
        let cause = dice.roll(2) == 0;
        let on = &branches[dice.roll(many)];
        on.transaction()
            .assert(&effect(cause)?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let mut unrelated = 0;
        for _ in 0..(many * 2 + dice.roll(3)) {
            let (to, from) = (dice.roll(many), dice.roll(many));
            if to == from {
                continue;
            }
            branches[to]
                .pull(Download::MinimalRanges)
                .from(&branches[from])
                .perform(session)
                .await?;
            unrelated += 1;
            if let Err(error) = commit(
                &branches[to],
                session,
                vec![claim("ring/apart", &format!("n{unrelated}"), "apart")],
            )
            .await
            {
                failed += 1;
                println!("ZZ COMMIT {program}: {error:#}");
            }
        }
        for _ in 0..3 {
            for to in 0..many {
                for from in 0..many {
                    if to != from {
                        branches[to]
                            .pull(Download::MinimalRanges)
                            .from(&branches[from])
                            .perform(session)
                            .await?;
                    }
                }
            }
        }
        let trees: Vec<_> = branches
            .iter()
            .map(|b| b.revision().map(|r| r.tree))
            .collect();
        if trees.iter().any(|tree| *tree != trees[0]) {
            apart += 1;
            println!("ZZ APART {program}");
        }
        for (at, branch) in branches.iter().enumerate() {
            for relation in 0..3 {
                for ((told, ring), (_, chain)) in every(&name(true, 0, relation))
                    .into_iter()
                    .zip(every(&name(false, TOP, relation)))
                {
                    reads += 1;
                    let ring = zz_rows(branch, session, ring).await;
                    let chain = zz_rows(branch, session, chain).await;
                    match (ring, chain) {
                        (Ok(ring), Ok(chain)) if ring == chain => {
                            asked_of_cycle += usize::from(!ring.is_empty())
                        }
                        (Ok(ring), Ok(chain)) => {
                            wrong += 1;
                            if wrong <= 14 {
                                println!(
                                    "ZZ DIFF {program}.{at} {} {told}\n ring  {ring:?}\n chain {chain:?}\n {rules:?} {cards:?}",
                                    REL[relation]
                                );
                            }
                        }
                        (ring, chain) => {
                            errors += 1;
                            if errors < 6 {
                                println!("ZZ ERR {program} {told} {ring:?} {chain:?}");
                            }
                        }
                    }
                }
            }
        }
        for branch in &branches {
            match commit(branch, session, vec![claim("ring/source", "z", "new")]).await {
                Ok(()) => {
                    fired += rows(
                        branch,
                        session,
                        asks("ring/seen", None, Cardinality::Many, Term::blank(), false),
                    )
                    .await?
                    .iter()
                    .filter(|r| r.contains("id:z"))
                    .count()
                }
                Err(error) => {
                    failed += 1;
                    println!("ZZ LAST {program}: {error:#}");
                }
            }
        }
    }
    println!(
        "ZZ seed {seed} guards {guards} layers {layers}: programs {programs} reads {reads} nonempty alike {asked_of_cycle} wrong {wrong} errors {errors} commits failed {failed} trees apart {apart} effect rows {fired}"
    );
    Ok(())
}

#[dialog_common::test]
async fn zz_plain() -> Result<()> {
    let (s, p) = test_session_with_peer().await;
    zz_scenario(&s, &p, 40, 77, false, false).await
}
#[dialog_common::test]
async fn zz_guards() -> Result<()> {
    let (s, p) = test_session_with_peer().await;
    zz_scenario(&s, &p, 40, 78, true, false).await
}
#[dialog_common::test]
async fn zz_layers() -> Result<()> {
    let (s, p) = test_session_with_peer().await;
    zz_scenario(&s, &p, 40, 79, false, true).await
}
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn zz_files() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (s, p) = filesystem_session_with_peer(root.path()).await?;
    zz_scenario(&s, &p, 12, 80, true, false).await
}

/// A rule of the cycle asks it, in every way and by a pull: it fails or is
/// answered, and does not hang; what else is there goes on.
#[dialog_common::test]
async fn zz_within() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    for (at, asked) in [Term::from(true), Term::from(false), Term::var("d")]
        .into_iter()
        .enumerate()
    {
        for cause in [false, true] {
            for pulled in [false, true] {
                let one = repository
                    .branch(format!("w{at}{cause}{pulled}").as_str())
                    .open()
                    .perform(&session)
                    .await?;
                commit(&one, &session, vec![claim("ring/source", "a", "one")]).await?;
                let other = repository
                    .branch(format!("v{at}{cause}{pulled}").as_str())
                    .open()
                    .perform(&session)
                    .await?;
                other
                    .pull(Download::MinimalRanges)
                    .from(&one)
                    .perform(&session)
                    .await?;
                let descriptor: DeduceDescriptor = serde_json::from_value(json!({
                    "when": [serde_json::to_value(Proposition::from(asks("ring/a", None, Cardinality::Many, asked.clone(), cause)))?],
                    "deduce": [{ "attribute": { "the": "ring/b", "as": "text:", "cardinality": "many" }, "of": variable("this"), "is": variable("value") }]
                }))?;
                let member = descriptor.compile()?;
                install(
                    &one,
                    &session,
                    &[
                        copies("ring/a", "ring/source", "many")?,
                        copies("ring/a", "ring/b", "many")?,
                    ],
                )
                .await?;
                let to = if pulled { &other } else { &one };
                let saved = install(to, &session, &[member])
                    .await
                    .map_err(|e| format!("{e:#}"));
                if pulled {
                    other
                        .pull(Download::MinimalRanges)
                        .from(&one)
                        .perform(&session)
                        .await?;
                }
                let apart = commit(to, &session, vec![claim("ring/apart", "a", "x")])
                    .await
                    .map_err(|e| format!("{e:#}"));
                let mut said = vec![];
                for the in ["ring/a", "ring/b", "ring/apart"] {
                    for deduced in [Term::blank(), Term::from(true)] {
                        said.push(format!(
                            "{the}: {:?}",
                            rows(
                                to,
                                &session,
                                asks(the, None, Cardinality::Many, deduced, false)
                            )
                            .await
                            .map_err(|e| format!("{e:#}"))
                        ));
                    }
                }
                println!(
                    "ZZW {asked:?} cause={cause} pulled={pulled} saved {saved:?} apart {apart:?}\n   {}",
                    said.join("\n   ")
                );
            }
        }
    }
    Ok(())
}
