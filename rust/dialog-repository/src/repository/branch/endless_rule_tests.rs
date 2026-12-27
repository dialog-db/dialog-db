//! A rule a peer wrote that never settles does not stop the reads of its
//! relation (#1375).
//!
//! The rule is left out and reported under `dialog.rule/quarantined` and
//! `dialog.rule/error`, and the relation answers its stored facts and what
//! the other rules derive, live and asked anew. Which rule is left out
//! follows from the rules and the facts alone, whatever order they arrived
//! in. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::repository::branch::Branch;
use crate::{Download, LayerDeclaration, LayerType, Stack};
use anyhow::{Context as _, Result};
use dialog_common::time::{Duration, Instant, sleep};
use dialog_corpus::{
    Cardinality, Changes, Composite, Entity, Relation as CorpusRelation, Statement as _,
    Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::concept::query::growth::{Limits, SetLimits};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeQuery, Claim, ConceptConclusion, ConceptQuery, DeductiveRule, Parameters, Term,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

type Rows = BTreeSet<(String, u128)>;

/// A twenty-fifth of what a release allows: what is left out, and when, is the
/// same but for the numbers, and is found sooner.
const SMALL: Limits = Limits {
    made: Limits::RELEASED.made / 25,
    of_one: Limits::RELEASED.of_one / 25,
    joined: Limits::RELEASED.joined / 25,
    weight: Limits::RELEASED.weight / 25,
    weight_of_one: Limits::RELEASED.weight_of_one,
};

/// Sets [`SMALL`] for the rest of a test.
fn small() -> SetLimits {
    SMALL.set()
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": var(is) }
    })
}

/// `?is` is one more than `?of`.
fn more(of: &str, is: &str) -> Json {
    json!({
        "assert": "math/sum",
        "where": { "of": var(of), "with": { "natural:": 1 }, "is": var(is) }
    })
}

/// A rule writing `n/count` of `?a` as `?n` where `when` holds.
fn counts(when: Vec<Json>) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/count", "cardinality": "many" },
            "of": var("a"),
            "is": var("n")
        }],
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// What the replica had: a count is what it starts at.
fn starting() -> Result<DeductiveRule> {
    counts(vec![read("n/start", "a", "n")])
}

/// One more for every count, without end.
fn endless() -> Result<DeductiveRule> {
    counts(vec![read("n/count", "a", "m"), more("m", "n")])
}

/// One more for every link followed: without end only round a cycle.
fn stepping() -> Result<DeductiveRule> {
    counts(vec![
        read("n/count", "b", "m"),
        read("n/next", "b", "a"),
        more("m", "n"),
    ])
}

/// One more for every count, without end but for what is paused.
fn unpaused() -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/count", "cardinality": "many" },
            "of": var("a"),
            "is": var("n")
        }],
        "when": [read("n/count", "a", "m"), more("m", "n")],
        "unless": [{
            "assert": { "the": { "symbol:": "n/paused" }, "cardinality": "many" },
            "where": { "of": var("a"), "is": { "natural:": 1 } }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// How many counts each thing has.
fn folding() -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/many", "cardinality": "one" },
            "of": var("a"),
            "is": var("n"),
            "fold": { "apply": "count" }
        }],
        "when": [read("n/count", "a", "n")]
    }))?;
    Ok(rule.compile()?)
}

/// One more than the greatest count of each thing.
fn above() -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/above", "cardinality": "many" },
            "of": var("a"),
            "is": var("n")
        }],
        "when": [
            {
                "assert": { "with": { "x": {
                    "the": "n/count", "as": "natural:", "cardinality": "many", "pick": "max"
                } } },
                "where": { "this": var("a"), "x": var("m") }
            },
            more("m", "n")
        ]
    }))?;
    Ok(rule.compile()?)
}

fn installing(rule: &DeductiveRule) -> Changes {
    let mut changes = Changes::new();
    rule.clone().assert(&mut changes);
    changes
}

fn number(changes: &mut Changes, the: &str, of: &str, is: u128) -> Result<()> {
    changes.associate(
        the.parse()?,
        of.parse()?,
        Value::UnsignedInt(is),
        Cardinality::Many,
    );
    Ok(())
}

fn asking(the: &str, kind: Option<&str>) -> Result<ConceptQuery> {
    let mut field = json!({ "the": the, "cardinality": "many" });
    if let Some(kind) = kind {
        field["as"] = json!(kind);
    }
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "x": field } }))?,
        terms,
    })
}

/// The one count of each thing that `pick` elects.
fn electing(pick: &str) -> Result<ConceptQuery> {
    let mut query = asking("n/count", None)?;
    query.predicate = serde_json::from_value(json!({ "with": { "x": {
        "the": "n/count", "as": "natural:", "cardinality": "many", "pick": pick
    } } }))?;
    Ok(query)
}

fn rows(rows: &[ConceptConclusion]) -> Rows {
    rows.iter()
        .map(|row| match row.source().value_of("x") {
            Some(Value::UnsignedInt(number)) => (row.entity().to_string(), *number),
            other => panic!("no number: {other:?}"),
        })
        .collect()
}

fn expected(rows: &[(&str, u128)]) -> Rows {
    rows.iter().map(|(of, is)| (of.to_string(), *is)).collect()
}

async fn counted<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Rows> {
    answered(branch, session, asking("n/count", None)?).await
}

async fn answered<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: ConceptQuery,
) -> Result<Rows> {
    let found = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows(&found))
}

/// The rules `branch` answers under `relation`, sorted.
async fn reported<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    relation: &str,
    kind: &str,
) -> Result<Vec<Entity>> {
    let found = branch
        .query()
        .select(asking(relation, Some(kind))?)
        .perform(session)
        .try_vec()
        .await?;
    let mut rules: Vec<Entity> = found.iter().map(|row| row.entity().clone()).collect();
    rules.sort();
    Ok(rules)
}

/// The rule reported as left out of `branch`, with why, is `rules`.
async fn assert_left_out<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[Entity],
) -> Result<()> {
    for (relation, kind) in [
        ("dialog.rule/quarantined", "entity:"),
        ("dialog.rule/error", "text:"),
    ] {
        assert_eq!(
            reported(branch, session, relation, kind).await?,
            rules,
            "{relation}"
        );
    }
    Ok(())
}

/// An endless rule arrives by a pull: the relation answers its stored fact
/// and what the first rule derives, live and asked anew, a commit lands and
/// is read, and the peer's rule alone is reported.
async fn pulled_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let other = repo.branch("other").open().perform(session).await?;
    let mut held = installing(&starting()?);
    number(&mut held, "n/start", "a:1", 1)?;
    number(&mut held, "n/count", "a:2", 7)?;
    main.transaction()
        .assert(held)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let before = expected(&[("a:1", 1), ("a:2", 7)]);
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let first = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&first.asserted), before);

    arrive(&other, session, installing(&endless()?)).await?;
    main.pull(Download::MinimalRanges)
        .from(&other)
        .perform(session)
        .await?;

    assert_eq!(counted(&main, session).await?, before);
    if let Some(next) = subscription.poll(session).await? {
        assert!(next.asserted.is_empty() && next.retracted.is_empty());
    }
    assert_left_out(&main, session, &[endless()?.this()]).await?;

    let mut more = Changes::new();
    number(&mut more, "n/start", "a:3", 3)?;
    main.transaction()
        .assert(more)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&next.asserted), expected(&[("a:3", 3)]));
    assert_eq!(
        counted(&main, session).await?,
        expected(&[("a:1", 1), ("a:2", 7), ("a:3", 3)])
    );
    Ok(())
}

/// Two replicas holding the same rules and facts leave out the same rule
/// and answer alike, whatever order the rules arrived in, and whether or
/// not they read in between.
async fn order_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let source = repo.branch("source").open().perform(session).await?;
    let mut facts = Changes::new();
    number(&mut facts, "n/start", "a:1", 1)?;
    arrive(&source, session, facts).await?;
    let late = repo.branch("late").open().perform(session).await?;
    let each = repo.branch("each").open().perform(session).await?;
    for rule in [starting()?, endless()?, stepping()?] {
        arrive(&source, session, installing(&rule)).await?;
        each.pull(Download::MinimalRanges)
            .from(&source)
            .perform(session)
            .await?;
        counted(&each, session).await?;
    }
    late.pull(Download::MinimalRanges)
        .from(&source)
        .perform(session)
        .await?;
    for branch in [&late, &each] {
        assert_eq!(counted(branch, session).await?, expected(&[("a:1", 1)]));
        assert_left_out(branch, session, &[endless()?.this()]).await?;
    }
    Ok(())
}

/// A rule left out over a cycle of facts answers again once a link of the
/// cycle is retracted, on the replica that left it out as on one that never
/// read in between.
async fn settled_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    stepping()?.assert(&mut held);
    number(&mut held, "n/start", "a:1", 0)?;
    let link = |changes: &mut Changes, from: &str, to: &str| -> Result<()> {
        changes.associate(
            "n/next".parse()?,
            from.parse()?,
            Value::Entity(to.parse()?),
            Cardinality::Many,
        );
        Ok(())
    };
    link(&mut held, "a:1", "a:2")?;
    link(&mut held, "a:2", "a:1")?;
    arrive(&main, session, held).await?;
    main.refresh(session).await?;
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let first = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&first.asserted), expected(&[("a:1", 0)]));
    assert_eq!(counted(&main, session).await?, expected(&[("a:1", 0)]));
    assert_left_out(&main, session, &[stepping()?.this()]).await?;

    let mut closing = Changes::new();
    link(&mut closing, "a:2", "a:1")?;
    main.transaction()
        .retract(closing)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&next.asserted), expected(&[("a:2", 1)]));
    let after = expected(&[("a:1", 0), ("a:2", 1)]);
    assert_eq!(counted(&main, session).await?, after);
    assert_left_out(&main, session, &[]).await?;

    let fresh = repo.branch("fresh").open().perform(session).await?;
    fresh
        .pull(Download::MinimalRanges)
        .from(&main)
        .perform(session)
        .await?;
    assert_eq!(counted(&fresh, session).await?, after);
    Ok(())
}

/// The rule that gives an endless one its first value is not at fault,
/// though it was installed later and the recursion ended before it.
async fn late_start_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut facts = installing(&endless()?);
    number(&mut facts, "n/start", "a:1", 1)?;
    arrive(&main, session, facts).await?;
    main.refresh(session).await?;
    assert_eq!(counted(&main, session).await?, Rows::new());
    assert_left_out(&main, session, &[]).await?;
    main.transaction()
        .assert(installing(&starting()?))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(counted(&main, session).await?, expected(&[("a:1", 1)]));
    assert_left_out(&main, session, &[endless()?.this()]).await
}

/// A subscription holds at every step what a query asked anew answers, as
/// links that close and open cycles come and go, and what that is does not
/// depend on the order the links came in.
async fn live_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    stepping()?.assert(&mut held);
    number(&mut held, "n/start", "a:0", 0)?;
    arrive(&main, session, held).await?;
    main.refresh(session).await?;
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let first = subscription.poll(session).await?.expect("an answer");
    let mut live = rows(&first.asserted);
    let mut links: BTreeSet<(u32, u32)> = BTreeSet::new();
    let (mut seed, mut left_out) = (7u32, 0);
    for step in 0..20 {
        seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        // The last two close cycles, small ones: running one to its limit
        // costs by the things on it.
        let ways = [(0u32, 1u32), (1, 2), (2, 3), (0, 2), (1, 3), (3, 3), (2, 1)];
        let link = ways[(seed >> 16) as usize % ways.len()];
        let mut change = Changes::new();
        change.associate(
            "n/next".parse()?,
            format!("a:{}", link.0).parse()?,
            Value::Entity(format!("a:{}", link.1).parse()?),
            Cardinality::Many,
        );
        let transaction = main.transaction();
        let transaction = if links.remove(&link) {
            transaction.retract(change)
        } else {
            links.insert(link);
            transaction.assert(change)
        };
        transaction.commit().publish().perform(session).await?;
        if let Some(next) = subscription.poll(session).await? {
            for row in rows(&next.retracted) {
                assert!(live.remove(&row), "step {step}: {row:?}");
            }
            live.extend(rows(&next.asserted));
        }
        // How far each is along the links, unless a cycle can be reached.
        let mut reached = BTreeSet::from([(0u32, 0u128)]);
        let mut round = reached.clone();
        for far in 1..=4 {
            round = links
                .iter()
                .filter(|(from, _)| round.contains(&(*from, far - 1)))
                .map(|(_, to)| (*to, far))
                .collect();
            reached.extend(&round);
        }
        if !round.is_empty() {
            left_out += 1;
            reached = BTreeSet::from([(0, 0)]);
        }
        let reached: Rows = reached
            .into_iter()
            .map(|(at, far)| (format!("a:{at}"), far))
            .collect();
        assert_eq!(counted(&main, session).await?, reached, "step {step}");
        assert_eq!(live, reached, "step {step}");
    }
    assert!((3..=17).contains(&left_out), "both happen: {left_out}");
    Ok(())
}

/// One more for every count up to the bound.
fn bounded() -> Result<DeductiveRule> {
    counts(vec![
        read("n/count", "a", "m"),
        read("n/bound", "a", "most"),
        json!({ "assert": "<", "where": { "of": var("m"), "with": var("most") } }),
        more("m", "n"),
    ])
}

/// A count about one thing answers up to the limit, and over it the rule is
/// left out and said to be: at every step the same live as asked anew and
/// however the read is bound, as higher bounds are added beside the lower
/// ones and taken away again.
async fn bounded_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    bounded()?.assert(&mut held);
    number(&mut held, "n/start", "a:1", 0)?;
    arrive(&main, session, held).await?;
    main.refresh(session).await?;
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let first = subscription.poll(session).await?.expect("an answer");
    let mut live = rows(&first.asserted);
    let limit = SMALL.of_one as u128;
    let mut bounds = BTreeSet::new();
    for (bound, added) in [
        (20, true),
        (limit, true),
        (limit + 1, true),
        (limit + 2, true),
        (limit + 1, false),
        (limit + 2, false),
        (limit, false),
    ] {
        let mut facts = Changes::new();
        number(&mut facts, "n/bound", "a:1", bound)?;
        let transaction = main.transaction();
        let transaction = if added {
            bounds.insert(bound);
            transaction.assert(facts)
        } else {
            bounds.remove(&bound);
            transaction.retract(facts)
        };
        transaction.commit().publish().perform(session).await?;
        if let Some(next) = subscription.poll(session).await? {
            for row in rows(&next.retracted) {
                assert!(live.remove(&row), "{bound}: {row:?}");
            }
            live.extend(rows(&next.asserted));
        }
        let highest = *bounds.last().expect("the lowest stays");
        let over = highest > limit;
        let last = if over { 0 } else { highest };
        let answer: Rows = (0..=last).map(|count| ("a:1".to_string(), count)).collect();
        assert!(live == answer, "live {bounds:?}: {}", live.len());
        assert!(counted(&main, session).await? == answer, "{bounds:?}");
        let mut one = asking("n/count", None)?;
        one.terms
            .insert("this".into(), Term::constant("a:1".parse::<Entity>()?));
        one.terms.insert("x".into(), Term::constant(5u128));
        let found = main.query().select(one).perform(session).try_vec().await?;
        assert_eq!(found.len(), usize::from(5 <= last), "{bounds:?}");
        let left_out = if over {
            vec![bounded()?.this()]
        } else {
            vec![]
        };
        assert_left_out(&main, session, &left_out).await?;
    }
    Ok(())
}

/// The same rules and facts leave out the same rule and answer alike, live
/// and asked anew, whichever order they are pulled in: the recursion, the
/// greatest and the least of it, a fold over it, and a rule that reads the
/// greatest.
async fn arrival_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let mut facts = Changes::new();
    number(&mut facts, "n/start", "a:1", 0)?;
    number(&mut facts, "n/count", "a:2", 7)?;
    number(&mut facts, "n/bound", "a:1", 3)?;
    let mut folds = installing(&folding()?);
    above()?.assert(&mut folds);
    let mut parts = Vec::new();
    for (name, part) in [
        ("start", installing(&starting()?)),
        ("bounded", installing(&bounded()?)),
        ("endless", installing(&endless()?)),
        ("facts", facts),
        ("folds", folds),
    ] {
        let branch = repo.branch(name).open().perform(session).await?;
        arrive(&branch, session, part).await?;
        parts.push(branch);
    }
    let answer = expected(&[("a:1", 0), ("a:1", 1), ("a:1", 2), ("a:1", 3), ("a:2", 7)]);
    let asked = [
        ("count", asking("n/count", None)?, answer),
        (
            "greatest",
            electing("max")?,
            expected(&[("a:1", 3), ("a:2", 7)]),
        ),
        (
            "least",
            electing("min")?,
            expected(&[("a:1", 0), ("a:2", 7)]),
        ),
        (
            "many",
            asking("n/many", None)?,
            expected(&[("a:1", 4), ("a:2", 1)]),
        ),
        (
            "above",
            asking("n/above", None)?,
            expected(&[("a:1", 4), ("a:2", 8)]),
        ),
    ];
    for order in [[0, 1, 2, 3, 4], [4, 3, 2, 0, 1]] {
        let name = format!("{order:?}").replace([' ', ',', '[', ']'], "");
        let branch = repo
            .branch(format!("order-{name}"))
            .open()
            .perform(session)
            .await?;
        let mut live = Vec::new();
        for (_, query, _) in &asked {
            live.push((branch.subscribe(query.clone()), Rows::new()));
        }
        for part in order {
            branch
                .pull(Download::MinimalRanges)
                .from(&parts[part])
                .perform(session)
                .await?;
            for ((the, query, _), (subscription, held)) in asked.iter().zip(&mut live) {
                if let Some(next) = subscription.poll(session).await? {
                    for row in rows(&next.retracted) {
                        assert!(held.remove(&row), "{order:?} {the}: {row:?}");
                    }
                    held.extend(rows(&next.asserted));
                }
                if part == order[4] {
                    let anew = answered(&branch, session, query.clone()).await?;
                    assert_eq!(*held, anew, "{order:?} {the}");
                }
            }
        }
        for ((the, _, answer), (_, held)) in asked.iter().zip(&live) {
            assert_eq!(held, answer, "{order:?} {the}");
        }
        assert_left_out(&branch, session, &[endless()?.this()]).await?;
    }
    Ok(())
}

/// However many rules have no end, and wherever among them it was installed,
/// a rule that has one answers. Live and asked anew alike.
async fn several_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let endless = |by: u32| {
        let step = json!({
            "assert": "math/sum",
            "where": { "of": var("m"), "with": { "natural:": by }, "is": var("n") }
        });
        counts(vec![read("n/count", "a", "m"), step])
    };
    let others = [endless(1)?, endless(2)?, endless(3)?, endless(4)?];
    let mut left_out: Vec<Entity> = others.iter().map(DeductiveRule::this).collect();
    left_out.sort();
    for at in [0, 2, 4] {
        let main = repo.branch(format!("main{at}")).open();
        let main = main.perform(session).await?;
        let mut facts = installing(&starting()?);
        for thing in 0..4 {
            number(&mut facts, "n/start", &format!("b:{thing}"), 0)?;
        }
        number(&mut facts, "n/bound", "b:0", 3)?;
        arrive(&main, session, facts).await?;
        let mut rules = others.to_vec();
        rules.insert(at, bounded()?);
        for rule in &rules {
            arrive(&main, session, installing(rule)).await?;
        }
        main.refresh(session).await?;
        let mut subscription = main.subscribe(asking("n/count", None)?);
        let first = subscription.poll(session).await?.expect("an answer");
        let mut answer: Rows = (0..4)
            .map(|thing| (format!("b:{thing}"), 0))
            .chain((1..=3).map(|count| ("b:0".to_string(), count)))
            .collect();
        assert_eq!(rows(&first.asserted), answer, "installed at {at}");
        assert_left_out(&main, session, &left_out).await?;

        let mut facts = Changes::new();
        number(&mut facts, "n/start", "c:2", 5)?;
        let commit = main.transaction().assert(facts);
        commit.commit().publish().perform(session).await?;
        let next = subscription.poll(session).await?.expect("an answer");
        assert!(next.retracted.is_empty());
        assert_eq!(rows(&next.asserted), expected(&[("c:2", 5)]));
        answer.insert(("c:2".to_string(), 5));
        assert_eq!(counted(&main, session).await?, answer);
        assert_left_out(&main, session, &left_out).await?;
    }
    Ok(())
}

/// One endless rule does not cost a sound one installed after it its
/// judgement, however many things it counts for.
async fn after_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut facts = installing(&starting()?);
    for thing in 0..200 {
        number(&mut facts, "n/start", &format!("b:{thing}"), 0)?;
    }
    number(&mut facts, "n/bound", "b:0", 1)?;
    arrive(&main, session, facts).await?;
    for rule in [endless()?, stepping()?, bounded()?] {
        arrive(&main, session, installing(&rule)).await?;
    }
    main.refresh(session).await?;
    let mut answer: Rows = (0..200).map(|thing| (format!("b:{thing}"), 0)).collect();
    answer.insert(("b:0".to_string(), 1));
    assert_eq!(counted(&main, session).await?, answer);
    assert_left_out(&main, session, &[endless()?.this()]).await
}

/// [`bounded`], joining every two counts of a thing.
fn joining() -> Result<DeductiveRule> {
    counts(vec![
        read("n/count", "a", "o"),
        read("n/count", "a", "m"),
        read("n/bound", "a", "most"),
        json!({ "assert": "<", "where": { "of": var("m"), "with": var("most") } }),
        more("m", "n"),
    ])
}

/// A rule that joins every two counts of a thing answers up to its own limit,
/// the same live as asked anew as the bound goes over it and back. Without a
/// bound it is left out.
async fn joining_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let most = (1u128..)
        .find(|most| (most + 2) * (most + 2) > SMALL.joined as u128 + 1)
        .expect("a limit");
    let bound = |facts: &mut Changes, is| number(facts, "n/bound", "a:1", is);
    let joining = joining()?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    joining.clone().assert(&mut held);
    number(&mut held, "n/start", "a:1", 0)?;
    bound(&mut held, most)?;
    arrive(&main, session, held).await?;
    main.refresh(session).await?;
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let mut live = Rows::new();
    for over in [false, true, false] {
        if over || !live.is_empty() {
            let mut facts = Changes::new();
            bound(&mut facts, most + 1)?;
            let transaction = main.transaction();
            let transaction = match over {
                true => transaction.assert(facts),
                false => transaction.retract(facts),
            };
            transaction.commit().publish().perform(session).await?;
        }
        let next = subscription.poll(session).await?.expect("an answer");
        for row in rows(&next.retracted) {
            assert!(live.remove(&row), "{row:?}");
        }
        live.extend(rows(&next.asserted));
        let last = if over { 0 } else { most };
        let answer: Rows = (0..=last).map(|count| ("a:1".to_string(), count)).collect();
        assert!(live == answer, "live, over {over}: {}", live.len());
        assert!(counted(&main, session).await? == answer, "over {over}");
        let left_out = if over { vec![joining.this()] } else { vec![] };
        assert_left_out(&main, session, &left_out).await?;
    }

    let endless = counts(vec![
        read("n/count", "a", "o"),
        read("n/count", "a", "m"),
        more("m", "n"),
    ])?;
    let other = repo.branch("other").open().perform(session).await?;
    let mut held = installing(&starting()?);
    endless.clone().assert(&mut held);
    for thing in 0..10 {
        number(&mut held, "n/start", &format!("b:{thing}"), 0)?;
    }
    arrive(&other, session, held).await?;
    other.refresh(session).await?;
    let answer: Rows = (0..10).map(|thing| (format!("b:{thing}"), 0)).collect();
    assert_eq!(counted(&other, session).await?, answer);
    assert_left_out(&other, session, &[endless.this()]).await
}

/// A rule kept beside one left out is judged again once added facts take it
/// over a limit itself, live as asked anew.
async fn kept_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    number(&mut held, "n/start", "a:1", 0)?;
    number(&mut held, "n/bound", "a:1", 2)?;
    arrive(&main, session, held).await?;
    for rule in [endless()?, bounded()?] {
        arrive(&main, session, installing(&rule)).await?;
    }
    main.refresh(session).await?;
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let first = subscription.poll(session).await?.expect("an answer");
    let mut live = rows(&first.asserted);
    assert_eq!(live, expected(&[("a:1", 0), ("a:1", 1), ("a:1", 2)]));
    assert_left_out(&main, session, &[endless()?.this()]).await?;
    let mut facts = Changes::new();
    number(&mut facts, "n/bound", "a:1", SMALL.of_one as u128 + 1)?;
    main.transaction()
        .assert(facts)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?.expect("an answer");
    for row in rows(&next.retracted) {
        assert!(live.remove(&row), "{row:?}");
    }
    live.extend(rows(&next.asserted));
    assert_eq!(live, expected(&[("a:1", 0)]));
    let mut both = vec![endless()?.this(), bounded()?.this()];
    both.sort();
    assert_left_out(&main, session, &both).await?;
    assert_eq!(counted(&main, session).await?, live);
    assert_left_out(&main, session, &both).await
}

/// At the edge of each limit and one past it, a replica that kept a
/// subscription as the facts arrived and one that took them in another order
/// and reads anew answer alike and leave out the same rule.
async fn edge_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    limits: Limits,
    which: &str,
) -> Result<()> {
    let joined = (1u128..)
        .find(|most| (most + 2) * (most + 2) > limits.joined as u128 + 1)
        .expect("a limit");
    let of_one = limits.of_one as u128;
    let things = 100;
    for (limit, rule, things, most) in [
        ("one", bounded()?, 1, of_one),
        // The first count each thing is given is not one made.
        ("all", bounded()?, things, limits.made as u128 / things + 1),
        ("joined", joining()?, 1, joined),
    ] {
        if limit != which {
            continue;
        }
        let repo = test_repo(session, peer).await;
        let mut starts = Changes::new();
        let mut bounds = Changes::new();
        for thing in 0..things {
            number(&mut starts, "n/start", &format!("b:{thing}"), 0)?;
            number(&mut bounds, "n/bound", &format!("b:{thing}"), most)?;
        }
        let mut past = Changes::new();
        number(&mut past, "n/bound", "b:0", most + 1)?;
        let mut parts = Vec::new();
        for (name, part) in [
            ("starting", installing(&starting()?)),
            ("rule", installing(&rule)),
            ("starts", starts),
            ("bounds", bounds),
            ("past", past),
        ] {
            let branch = repo.branch(name).open().perform(session).await?;
            arrive(&branch, session, part).await?;
            parts.push(branch);
        }
        let pull = async |branch: &Branch, part: usize| -> Result<()> {
            branch
                .pull(Download::MinimalRanges)
                .from(&parts[part])
                .perform(session)
                .await?;
            Ok(())
        };
        let kept = repo.branch("kept").open().perform(session).await?;
        let anew = repo.branch("anew").open().perform(session).await?;
        for part in [3, 1, 2, 0] {
            pull(&anew, part).await?;
        }
        let mut subscription = kept.subscribe(asking("n/count", None)?);
        let mut live = Rows::new();
        for part in [0, 1, 2, 3, 4] {
            pull(&kept, part).await?;
            if let Some(next) = subscription.poll(session).await? {
                for row in rows(&next.retracted) {
                    assert!(live.remove(&row), "{limit}: {row:?}");
                }
                live.extend(rows(&next.asserted));
            }
            if part < 3 {
                continue;
            }
            let over = part == 4;
            if over {
                pull(&anew, part).await?;
            }
            let last = if over { 0 } else { most };
            let answer: Rows = (0..things)
                .flat_map(|thing| (0..=last).map(move |count| (format!("b:{thing}"), count)))
                .collect();
            assert!(live == answer, "{limit}, over {over}: {}", live.len());
            assert!(
                counted(&anew, session).await? == answer,
                "{limit}, over {over}"
            );
            let left_out = if over { vec![rule.this()] } else { vec![] };
            assert_left_out(&kept, session, &left_out).await?;
            assert_left_out(&anew, session, &left_out).await?;
        }
    }
    Ok(())
}

/// A rule left out stays so as facts are added, and answers again where one
/// of them stops it, though nothing is retracted.
async fn paused_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    unpaused()?.assert(&mut held);
    bounded()?.assert(&mut held);
    number(&mut held, "n/start", "a:1", 0)?;
    arrive(&main, session, held).await?;
    main.refresh(session).await?;
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let first = subscription.poll(session).await?.expect("an answer");
    let mut live = rows(&first.asserted);
    assert_eq!(live, expected(&[("a:1", 0)]));
    let two = [("a:1", 0), ("a:1", 1), ("a:1", 2)];
    for (the, of, is, left_out, answer) in [
        ("n/bound", "a:1", 2, true, two.to_vec()),
        ("n/paused", "a:1", 1, false, two.to_vec()),
        (
            "n/start",
            "a:2",
            5,
            true,
            [&two[..], &[("a:2", 5)]].concat(),
        ),
        (
            "n/paused",
            "a:2",
            1,
            false,
            [&two[..], &[("a:2", 5)]].concat(),
        ),
    ] {
        let mut facts = Changes::new();
        number(&mut facts, the, of, is)?;
        main.transaction()
            .assert(facts)
            .commit()
            .publish()
            .perform(session)
            .await?;
        if let Some(next) = subscription.poll(session).await? {
            assert!(next.retracted.is_empty());
            live.extend(rows(&next.asserted));
        }
        assert_eq!(live, expected(&answer), "{the} {of}");
        let rules = match left_out {
            true => vec![unpaused()?.this()],
            false => vec![],
        };
        // Told by the live read, before one asked anew judges again.
        assert_left_out(&main, session, &rules).await?;
        assert_eq!(counted(&main, session).await?, live, "{the} {of}");
        assert_left_out(&main, session, &rules).await?;
    }
    Ok(())
}

/// Much sound work passes: a count of the weeks of a year for a thousand
/// things.
async fn weeks_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    bounded()?.assert(&mut held);
    for thing in 0..1_000 {
        number(&mut held, "n/start", &format!("b:{thing}"), 0)?;
        number(&mut held, "n/bound", &format!("b:{thing}"), 52)?;
    }
    arrive(&main, session, held).await?;
    main.refresh(session).await?;
    assert_eq!(counted(&main, session).await?.len(), 53_000);
    assert_left_out(&main, session, &[]).await
}

/// A rule writing `s/holds` of `?t` as what `is` makes of the `?n` it holds.
fn wrapping(is: Json, when: Vec<Json>) -> Result<DeductiveRule> {
    let mut premises = vec![read("s/holds", "t", "n")];
    premises.extend(when);
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "s/holds", "cardinality": "many" },
            "of": var("t"),
            "is": is
        }],
        "when": premises
    }))?;
    Ok(rule.compile()?)
}

/// A map of each key to the variable beside it.
fn map(entries: &[(&str, &str)]) -> Json {
    let entries: Vec<Json> = entries
        .iter()
        .map(|(key, name)| json!([{ "text:": key }, var(name)]))
        .collect();
    json!({ "match": { "map": entries } })
}

/// `?n` with itself after it, as text.
fn twice() -> Json {
    joined("n")
}

/// `?n` with the variable `after` after it, as text.
fn joined(after: &str) -> Json {
    json!({
        "assert": "text/concatenate",
        "where": { "first": var("n"), "second": var(after), "is": var("m") }
    })
}

/// What `branch` answers for `s/holds`.
async fn holding<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<Value>> {
    let found = branch
        .query()
        .select(asking("s/holds", None)?)
        .perform(session)
        .try_vec()
        .await?;
    let held = found.iter().filter_map(|row| row.source().value_of("x"));
    Ok(held.cloned().collect())
}

/// A rule whose value holds the one before it ends no read, whether it grows
/// by one, by twice or by a thousand times: a peer's is left out and
/// reported, live and asked anew, and what is stored answers.
/// Of the rules below, those `only` names, or each where it names none.
async fn wrapped_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    only: &[&str],
) -> Result<()> {
    let wide: Vec<String> = (0..1000).map(|at| format!("k{at}")).collect();
    let wide: Vec<(&str, &str)> = wide.iter().map(|key| (key.as_str(), "n")).collect();
    let rules = [
        ("one", wrapping(map(&[("left", "n")]), vec![])?),
        (
            "two",
            wrapping(map(&[("left", "n"), ("right", "n")]), vec![])?,
        ),
        ("a thousand", wrapping(map(&wide), vec![])?),
        (
            "a list",
            wrapping(json!({ "match": { "list": [var("n"), var("n")] } }), vec![])?,
        ),
        ("a text", wrapping(var("m"), vec![twice()])?),
        (
            "every two texts",
            wrapping(var("m"), vec![read("s/holds", "t", "k"), joined("k")])?,
        ),
        (
            "every two",
            wrapping(
                map(&[("left", "n"), ("right", "k")]),
                vec![read("s/holds", "t", "k")],
            )?,
        ),
        (
            "for each fact",
            wrapping(
                map(&[("left", "n"), ("right", "n"), ("with", "w")]),
                vec![read("s/with", "t", "w")],
            )?,
        ),
    ];
    let held = vec![Value::String("a".into())];
    for (name, rule) in rules {
        if !only.is_empty() && !only.contains(&name) {
            continue;
        }
        let repo = test_repo(session, peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let other = repo.branch("other").open().perform(session).await?;
        let mut facts = Changes::new();
        facts.associate(
            "s/holds".parse()?,
            "t:1".parse()?,
            held[0].clone(),
            Cardinality::Many,
        );
        for with in 0..300 {
            number(&mut facts, "s/with", "t:1", with)?;
        }
        arrive(&main, session, facts).await?;
        main.refresh(session).await?;
        let mut subscription = main.subscribe(asking("s/holds", None)?);
        let first = subscription.poll(session).await?.expect("an answer");
        assert_eq!(first.asserted.len(), 1, "{name}");

        arrive(&other, session, installing(&rule)).await?;
        main.pull(Download::MinimalRanges)
            .from(&other)
            .perform(session)
            .await?;
        assert_eq!(holding(&main, session).await?, held, "{name}");
        if let Some(next) = subscription.poll(session).await? {
            assert!(
                next.asserted.is_empty() && next.retracted.is_empty(),
                "{name}"
            );
        }
        assert_left_out(&main, session, &[rule.this()]).await?;
        let mut more = Changes::new();
        number(&mut more, "s/holds", "t:2", 2)?;
        let commit = main.transaction().assert(more);
        commit.commit().publish().perform(session).await?;
        let next = subscription.poll(session).await?.expect("an answer");
        assert_eq!(next.asserted.len(), 1, "{name}");
        assert_eq!(holding(&main, session).await?.len(), 2, "{name}");
        assert_left_out(&main, session, &[rule.this()]).await?;
    }
    Ok(())
}

/// The fields of a concept of several: the count holds one value or many.
fn whole(count: &str) -> Json {
    json!({ "with": {
        "mark": { "the": "w/mark", "cardinality": "many" },
        "name": { "the": "w/name", "cardinality": "one" },
        "count": { "the": "w/count", "cardinality": count }
    } })
}

/// A rule concluding the concept of `count` whole, from what it holds of
/// `from` with a count one lower.
fn whole_from(count: &str, from: &str, when: Vec<Json>) -> Result<DeductiveRule> {
    let mut premises = vec![
        json!({
            "assert": whole(count),
            "where": {
                "this": var(from), "mark": var("mark"), "name": var("name"), "count": var("m")
            }
        }),
        more("m", "count"),
    ];
    premises.extend(when);
    let rule = json!({ "deduce": whole(count), "when": premises });
    Ok(serde_json::from_value(rule)?)
}

/// A rule that concludes a concept of several fields whole from itself, one
/// higher each time, is left out and reported, whether the count holds one
/// value or many. One that ends, along links, answers what each thing holds.
///
/// Each field is read as its own relation: a read of the concept leaves out
/// the rows a stored rule concludes of it from itself (#1635).
async fn whole_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for count in ["one", "many"] {
        let repo = test_repo(session, peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let other = repo.branch("other").open().perform(session).await?;
        let mut facts = Changes::new();
        for mark in 1..=3 {
            number(&mut facts, "w/mark", "t:0", mark)?;
        }
        number(&mut facts, "w/name", "t:0", 9)?;
        number(&mut facts, "w/count", "t:0", 0)?;
        for at in 1..=50 {
            facts.associate(
                "w/next".parse()?,
                format!("t:{at}").parse()?,
                Value::Entity(format!("t:{}", at - 1).parse()?),
                Cardinality::Many,
            );
        }
        let along = whole_from(count, "from", vec![read("w/next", "this", "from")])?;
        along.assert(&mut facts);
        arrive(&main, session, facts).await?;
        main.refresh(session).await?;

        let mut reads = Vec::new();
        for the in ["w/count", "w/mark", "w/name"] {
            let mut query = asking(the, None)?;
            if the == "w/count" {
                let field = json!({ "the": the, "cardinality": count });
                query.predicate = serde_json::from_value(json!({ "with": { "x": field } }))?;
            }
            let expected: Rows = (0..=50u128)
                .flat_map(|at| match the {
                    "w/count" => vec![(at, at)],
                    "w/mark" => vec![(at, 1), (at, 2), (at, 3)],
                    _ => vec![(at, 9)],
                })
                .map(|(at, is)| (format!("t:{at}"), is))
                .collect();
            let mut subscription = main.subscribe(query.clone());
            let first = subscription.poll(session).await?.expect("an answer");
            assert_eq!(rows(&first.asserted), expected, "{the}, {count}");
            reads.push((the, query, expected, subscription));
        }
        assert_left_out(&main, session, &[]).await?;

        let endless = whole_from(count, "this", vec![])?;
        arrive(&other, session, installing(&endless)).await?;
        main.pull(Download::MinimalRanges)
            .from(&other)
            .perform(session)
            .await?;
        for (the, query, expected, mut subscription) in reads {
            assert_eq!(
                answered(&main, session, query).await?,
                expected,
                "{the}, {count}"
            );
            if let Some(next) = subscription.poll(session).await? {
                assert!(
                    next.asserted.is_empty() && next.retracted.is_empty(),
                    "{the}, {count}"
                );
            }
        }
        assert_left_out(&main, session, &[endless.this()]).await?;
    }
    Ok(())
}

/// Rules that read no relation of their own, each doubling what the one before
/// it concludes, end no read either: a value is made up to the limit of one
/// and no further, and every other relation answers.
async fn chained_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for text in [false, true] {
        let repo = test_repo(session, peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut facts = Changes::new();
        for the in ["c/v0", "s/holds"] {
            facts.associate(
                the.parse()?,
                "t:1".parse()?,
                Value::String("a".into()),
                Cardinality::Many,
            );
        }
        for at in 1..=40 {
            let mut when = vec![read(&format!("c/v{}", at - 1), "t", "n")];
            let is = match text {
                true => var("m"),
                false => map(&[("left", "n"), ("right", "n")]),
            };
            when.extend(text.then(twice));
            let rule: DeduceDescriptor = serde_json::from_value(json!({
                "deduce": [{
                    "attribute": { "the": format!("c/v{at}"), "cardinality": "many" },
                    "of": var("t"),
                    "is": is
                }],
                "when": when
            }))?;
            rule.compile()?.assert(&mut facts);
        }
        arrive(&main, session, facts).await?;
        main.refresh(session).await?;
        for (at, rows) in [(1, 1), (10, 1), (40, 0)] {
            let found = main
                .query()
                .select(asking(&format!("c/v{at}"), None)?)
                .perform(session)
                .try_vec()
                .await?;
            assert_eq!(found.len(), rows, "text: {text}, after {at}");
        }
        assert_eq!(holding(&main, session).await?.len(), 1);
    }
    Ok(())
}

/// A rule that gathers the way it came into a list makes a value on a cycle,
/// and ends where the links end: it answers.
async fn way_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let gathering: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "s/holds", "cardinality": "many" },
            "of": var("a"),
            "is": { "match": { "list": [var("b")], "...": var("n") } }
        }],
        "when": [read("s/next", "a", "b"), read("s/holds", "b", "n")]
    }))?;
    let gathering = gathering.compile()?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut facts = installing(&gathering);
    facts.associate(
        "s/holds".parse()?,
        "t:0".parse()?,
        Value::Composite(Composite::list(vec![])?),
        Cardinality::Many,
    );
    const LONG: usize = 400;
    for at in 1..=LONG {
        facts.associate(
            "s/next".parse()?,
            format!("t:{at}").parse()?,
            Value::Entity(format!("t:{}", at - 1).parse()?),
            Cardinality::Many,
        );
    }
    arrive(&main, session, facts).await?;
    main.refresh(session).await?;
    let mut long: Vec<usize> = holding(&main, session)
        .await?
        .iter()
        .map(|value| match value {
            Value::Composite(way) => way.len(),
            other => panic!("no list: {other:?}"),
        })
        .collect();
    long.sort();
    assert_eq!(long, (0..=LONG).collect::<Vec<_>>());
    assert_left_out(&main, session, &[]).await
}

#[dialog_common::test]
async fn it_leaves_out_a_pulled_rule_whose_values_hold_each_other_on_a_volatile_branch()
-> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    Box::pin(wrapped_scenario(&session, &peer, &[])).await
}

/// The filesystem provider is native only: the volatile test above covers the
/// web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_out_a_pulled_rule_whose_values_hold_each_other_on_a_filesystem_branch()
-> Result<()> {
    let _small = small();
    let directory = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(directory.path()).await?;
    Box::pin(wrapped_scenario(&session, &peer, &[])).await
}

/// The same within the limits of a release, for a value of each kind that is
/// weighed.
#[dialog_common::test]
async fn it_leaves_out_a_rule_whose_values_hold_each_other_within_the_limits_of_a_release()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(wrapped_scenario(&session, &peer, &["two", "a text"])).await
}

#[dialog_common::test]
async fn it_leaves_out_a_rule_that_counts_in_a_whole_concept() -> Result<()> {
    let _limits = small();
    let (session, peer) = test_session_with_peer().await;
    Box::pin(whole_scenario(&session, &peer)).await
}

/// A rule beside one that makes values joins what the recursion holds with a
/// relation of text. An entity held there is no text: it matches nothing, and
/// the read answers.
#[dialog_common::test]
async fn it_joins_no_entity_with_a_relation_of_text() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let other = repo.branch("other").open().perform(session).await?;

    let count = |name: &str| map(&[("n", name)]);
    let grows = wrapping(
        count("m"),
        vec![
            json!({ "assert": "==", "where": { "this": var("n"), "is": count("k") } }),
            json!({ "assert": "<", "where": { "of": var("k"), "with": { "natural:": 3 } } }),
            more("k", "m"),
        ],
    )?;
    let joins: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "s/holds", "cardinality": "many" },
            "of": var("y"),
            "is": { "natural:": 1 }
        }],
        "when": [
            read("s/holds", "x", "w"),
            {
                "assert": { "the": { "symbol:": "s/text" }, "cardinality": "many" },
                "where": {
                    "of": var("y"),
                    "is": { "?": { "name": "w", "type": { "type": { "text": {} } } } }
                }
            }
        ]
    }))?;
    let counted = |n: u128| -> Result<Value> {
        let entry = (Value::String("n".into()), Value::UnsignedInt(n));
        Ok(Value::Composite(Composite::map([entry])?))
    };
    let named = Value::Entity("t:9".parse()?);
    let mut facts = Changes::new();
    for (the, of, is) in [
        ("s/holds", "t:1", counted(1)?),
        ("s/holds", "t:1", named.clone()),
        ("s/text", "t:2", Value::String("a".into())),
    ] {
        facts.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    }
    arrive(&main, session, facts).await?;
    main.refresh(session).await?;
    arrive(&other, session, installing(&grows)).await?;
    arrive(&other, session, installing(&joins.compile()?)).await?;
    main.pull(Download::MinimalRanges)
        .from(&other)
        .perform(session)
        .await?;

    let held = holding(&main, session).await?;
    let expected = [named, counted(1)?, counted(2)?, counted(3)?];
    assert_eq!(held.len(), expected.len(), "{held:?}");
    for value in &expected {
        assert!(held.contains(value), "{value:?} of {held:?}");
    }
    assert_left_out(&main, session, &[]).await
}

/// What a rule that makes values joins of what is stored is limited as what it
/// makes is: a peer's rule that would hold every two of many texts, or of very
/// many numbers, is left out and reported. One that has nothing to join them
/// for holds none of them.
#[dialog_common::test]
async fn it_limits_what_a_rule_joins_of_what_is_stored() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    for texts in [true, false] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let other = repo.branch("other").open().perform(session).await?;
        let pairs = |most: u128| {
            let below = |of: &str, with: Json| json!({ "assert": "<", "where": { "of": var(of), "with": with } });
            wrapping(
                var("m"),
                vec![
                    read("s/stored", "t", "a"),
                    read("s/stored", "t", "b"),
                    below("n", json!({ "natural:": most })),
                    below("a", var("b")),
                    more("n", "m"),
                ],
            )
        };
        let mut facts = Changes::new();
        number(&mut facts, "s/holds", "t:1", 1)?;
        let many = if texts { 20 } else { 250 };
        for at in 0..many {
            let is = match texts {
                true => Value::String(format!("{at:02}{}", "a".repeat(10_000))),
                false => Value::UnsignedInt(at),
            };
            facts.associate("s/stored".parse()?, "t:1".parse()?, is, Cardinality::Many);
        }
        arrive(&main, session, facts).await?;
        main.refresh(session).await?;
        let mut left_out = Vec::new();
        for most in [1, 3] {
            let rule = pairs(most)?;
            if most == 3 {
                left_out.push(rule.this());
            }
            arrive(&other, session, installing(&rule)).await?;
            main.pull(Download::MinimalRanges)
                .from(&other)
                .perform(session)
                .await?;
            assert_eq!(
                holding(&main, session).await?,
                [Value::UnsignedInt(1)],
                "texts: {texts}, {most}"
            );
            assert_left_out(&main, session, &left_out).await?;
        }
    }
    Ok(())
}

/// A rule that counts, and goes from one thing two ways to where they meet,
/// follows one way after the other whatever its relations are called. Taken by
/// their names, the first step of each way came first for some, every pair was
/// held, and once those were too many the rule was joined again from its start:
/// so it read more rows under those names. The same where the rule reads a
/// count of what is met too, which a premise of it needs, and where a way goes
/// from what is named to what names it.
#[dialog_common::test]
async fn it_follows_two_ways_one_after_the_other_whatever_they_are_called() -> Result<()> {
    const EACH: usize = 20;
    // A step may hold a sixteenth of what may be joined: each thing of both
    // ways, and not every pair.
    let _limits = Limits {
        joined: 16 * 8 * EACH,
        ..Limits::RELEASED
    }
    .set();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let letters = ["a", "b", "y", "z"];
    for (beside, back) in [(false, false), (true, false), (false, true)] {
        let mut found = BTreeSet::new();
        let mut namings = 0;
        for at in 0..letters.len().pow(4) {
            let called = [64, 16, 4, 1].map(|place| letters[at / place % letters.len()]);
            if called.iter().collect::<BTreeSet<_>>().len() < called.len() {
                continue;
            }
            namings += 1;
            let [one, two, after_one, after_two] = called.map(|name| format!("s/{name}"));
            let repo = test_repo(session, &peer).await;
            let main = repo.branch("main").open().perform(session).await?;
            let mut facts = Changes::new();
            number(&mut facts, "n/start", "t:1", 0)?;
            number(&mut facts, "n/start", "c:0", 0)?;
            let mut names = |the: &str, of: String, is: String| -> Result<()> {
                let is = Value::Entity(is.parse()?);
                facts.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
                Ok(())
            };
            for at in 0..EACH {
                names(&one, "t:1".into(), format!("a:{at}"))?;
                names(&two, "t:1".into(), format!("b:{at}"))?;
                let met = if at == 0 { 0 } else { EACH + at };
                for (after, by, to) in [
                    (&after_one, format!("a:{at}"), format!("c:{at}")),
                    (&after_two, format!("b:{at}"), format!("c:{met}")),
                ] {
                    match back {
                        true => names(after, to, by)?,
                        false => names(after, by, to)?,
                    }
                }
            }
            let below = |count: &str, most: u128| {
                json!({ "assert": "<", "where": {
                    "of": var(count), "with": { "natural:": most }
                } })
            };
            let mut when = vec![
                read("n/count", "a", "m"),
                below("m", 3),
                more("m", "n"),
                read(&one, "a", "p"),
                read(&two, "a", "q"),
            ];
            when.extend(match back {
                true => [read(&after_one, "c", "p"), read(&after_two, "c", "q")],
                false => [read(&after_one, "p", "c"), read(&after_two, "q", "c")],
            });
            if beside {
                when.extend([read("n/count", "c", "k"), below("k", 1)]);
            }
            starting()?.assert(&mut facts);
            counts(when)?.assert(&mut facts);
            arrive(&main, session, facts).await?;
            main.refresh(session).await?;

            let mut counting = main.subscribe(asking("n/count", None)?).counting();
            counting.poll(session).await?;
            let answered = rows(counting.results());
            assert_eq!(
                answered,
                expected(&[("c:0", 0), ("t:1", 0), ("t:1", 1), ("t:1", 2), ("t:1", 3)]),
                "{called:?}, {beside}, {back}"
            );
            found.insert((counting.rows_read(), called));
        }
        assert_eq!(namings, 24);
        let read: BTreeSet<_> = found.iter().map(|(read, _)| *read).collect();
        assert_eq!(read.len(), 1, "{beside}, {back}: {found:?}");
        let read = read
            .first()
            .copied()
            .flatten()
            .context("rows are counted")?;
        assert!(
            read < 4 * EACH,
            "{beside}, {back}: each way once, not {read}"
        );
    }
    Ok(())
}

/// Two reads of many things about one thing are many pairs, and a rule that
/// needs none of them, or few, is not refused for them. Which pairs are held
/// on the way is up to how the rule is joined, which who wrote it cannot see.
#[dialog_common::test]
async fn it_answers_a_rule_that_reads_two_relations_of_many_things() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    for matched in [false, true] {
        let repo = test_repo(session, &peer).await;
        let main = repo.branch("main").open().perform(session).await?;
        let mut facts = Changes::new();
        number(&mut facts, "s/holds", "t:1", 1)?;
        let mut names = |the: &str, of: &str, is: String| -> Result<()> {
            let is = Value::Entity(is.parse()?);
            facts.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
            Ok(())
        };
        for at in 0..60 {
            names("s/a", "t:1", format!("a:{at}"))?;
            names("s/b", "t:1", format!("b:{at}"))?;
        }
        // One pair of them names the same thing. Without these two reads
        // every pair is held on the way.
        for at in 0..60 {
            names("s/z", &format!("a:{at}"), format!("c:{at}"))?;
            names("s/y", &format!("b:{at}"), format!("c:{}", at + 59))?;
        }
        let mut when = vec![
            read("s/a", "t", "p"),
            read("s/b", "t", "q"),
            json!({ "assert": "<", "where": { "of": var("n"), "with": { "natural:": 3 } } }),
            more("n", "m"),
        ];
        if matched {
            when.push(read("s/z", "p", "c"));
            when.push(read("s/y", "q", "c"));
        }
        wrapping(var("m"), when)?.assert(&mut facts);
        arrive(&main, session, facts).await?;
        main.refresh(session).await?;
        let counted = [1, 2, 3].map(Value::UnsignedInt);
        assert_eq!(holding(&main, session).await?, counted, "{matched}");
        assert_left_out(&main, session, &[]).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_makes_no_value_too_large_of_rules_that_double_one_another() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(chained_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_answers_a_rule_that_gathers_its_way_into_a_list() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(way_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_answers_beside_a_pulled_endless_rule_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    pulled_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_answers_beside_a_pulled_endless_rule_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_beside_a_pulled_endless_rule_on_a_filesystem_branch() -> Result<()> {
    let _small = small();
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    pulled_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_leaves_out_the_same_rule_whenever_the_rules_arrived() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    order_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_answers_a_rule_again_once_it_settles() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    settled_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_does_not_blame_the_rule_an_endless_one_starts_from() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    late_start_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_holds_live_what_is_answered_anew() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    live_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_leaves_out_a_long_count_about_one_thing_and_says_so() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    bounded_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_judges_alike_whichever_order_all_arrived_in() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    arrival_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_answers_a_rule_that_ends_among_several_that_do_not() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    several_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_judges_a_rule_installed_after_an_endless_one() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    after_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_counts_the_weeks_for_a_thousand_things() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    weeks_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_limits_what_a_rule_joining_its_own_relation_joins() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    joining_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_answers_a_rule_again_once_an_added_fact_stops_it() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    paused_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_judges_a_kept_rule_again_once_added_facts_take_it_over() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    kept_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_judges_alike_live_and_anew_at_the_edge_of_what_is_made_of_one_thing() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    edge_scenario(&session, &peer, SMALL, "one").await
}

#[dialog_common::test]
async fn it_judges_alike_live_and_anew_at_the_edge_of_what_is_made_in_all() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    edge_scenario(&session, &peer, SMALL, "all").await
}

#[dialog_common::test]
async fn it_judges_alike_live_and_anew_at_the_edge_of_what_is_joined() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    edge_scenario(&session, &peer, SMALL, "joined").await
}

/// The limits of a release, which the other tests put smaller ones in place
/// of: a count about one thing up to them, and one past.
#[dialog_common::test]
async fn it_counts_one_thing_to_the_limit_of_a_release() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    edge_scenario(&session, &peer, Limits::RELEASED, "one").await
}

/// Which rules a recursion does not end with is found once for the same facts:
/// a query asked again is told, and a commit, a retraction, a pull and a rule
/// each have it found anew.
#[dialog_common::test]
async fn it_judges_once_until_what_is_read_changes() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let other = repo.branch("other").open().perform(session).await?;
    let mut held = installing(&starting()?);
    number(&mut held, "n/start", "a:1", 0)?;
    number(&mut held, "n/bound", "a:1", 2)?;
    arrive(&main, session, held).await?;
    arrive(&main, session, installing(&endless()?)).await?;
    let left_out = [endless()?.this()];
    let mut judged = main.rule_cache().times_judged();
    let mut again = async |answer: Rows, left_out: &[Entity], anew: bool| -> Result<()> {
        assert_eq!(counted(&main, session).await?, answer);
        let now = main.rule_cache().times_judged();
        assert_eq!(now - judged, usize::from(anew));
        judged = now;
        // Told what was found, and the same is reported.
        assert_eq!(counted(&main, session).await?, answer);
        assert_eq!(main.rule_cache().times_judged(), judged);
        assert_left_out(&main, session, left_out).await
    };
    again(expected(&[("a:1", 0)]), &left_out, true).await?;

    let mut fact = Changes::new();
    number(&mut fact, "n/start", "a:2", 5)?;
    let commit = main.transaction().assert(fact);
    commit.commit().publish().perform(session).await?;
    again(expected(&[("a:1", 0), ("a:2", 5)]), &left_out, true).await?;

    let mut fact = Changes::new();
    number(&mut fact, "n/start", "a:2", 5)?;
    let commit = main.transaction().retract(fact);
    commit.commit().publish().perform(session).await?;
    again(expected(&[("a:1", 0)]), &left_out, true).await?;

    let mut fact = Changes::new();
    number(&mut fact, "n/start", "a:3", 7)?;
    arrive(&other, session, fact).await?;
    let pull = main.pull(Download::MinimalRanges).from(&other);
    pull.perform(session).await?;
    again(expected(&[("a:1", 0), ("a:3", 7)]), &left_out, true).await?;

    arrive(&main, session, installing(&bounded()?)).await?;
    let answer = expected(&[("a:1", 0), ("a:1", 1), ("a:1", 2), ("a:3", 7)]);
    again(answer, &left_out, true).await
}

/// Finding which rules have no end takes long, and holds up nothing: what
/// runs beside it on the same thread goes on, and dropping the read, or the
/// poll of a subscription, stops it with nothing kept.
#[dialog_common::test]
async fn it_lets_others_run_while_it_judges_and_stops_when_dropped() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    number(&mut held, "n/start", "a:1", 1)?;
    number(&mut held, "n/start", "a:2", 1)?;
    arrive(&main, session, held).await?;
    arrive(&main, session, installing(&endless()?)).await?;
    let answer = expected(&[("a:1", 1), ("a:2", 1)]);
    let plain = || answered(&main, session, asking("n/start", None).expect("a query"));
    plain().await?;

    // Reads answered beside `slow`, until it ends or `most` are.
    async fn beside(
        slow: impl Future<Output = Result<()>>,
        most: usize,
        plain: impl AsyncFn() -> Result<Rows>,
    ) -> Result<usize> {
        let mut slow = pin!(slow);
        let mut answered = 0;
        while answered < most {
            let ended = poll_fn(|context| Poll::Ready(slow.as_mut().poll(context))).await;
            if let Poll::Ready(ended) = ended {
                ended?;
                break;
            }
            plain().await?;
            answered += 1;
            // A pause in a browser is a timer: give it the time to end.
            sleep(Duration::from_millis(1)).await;
        }
        Ok(answered)
    }

    let mut subscription = main.subscribe(asking("n/count", None)?);
    for _ in 0..2 {
        let read = async { counted(&main, session).await.map(drop) };
        assert_eq!(beside(read, 3, plain).await?, 3);
        let poll = async { Ok(subscription.poll(session).await.map(drop)?) };
        assert_eq!(beside(poll, 3, plain).await?, 3);
        assert_eq!(main.rule_cache().times_judged(), 0);
    }
    let read = async {
        assert_eq!(counted(&main, session).await?, answer);
        Ok(())
    };
    // Two things counted to 25,000 are some 50,000 matches.
    assert!(beside(read, usize::MAX, plain).await? >= 5);
    assert_eq!(main.rule_cache().times_judged(), 1);
    let first = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&first.asserted), answer);
    assert_left_out(&main, session, &[endless()?.this()]).await
}

/// What was found stands while nothing it rests on changes, in a commit, a
/// pull or the session's overlay; a rule that rests on another relation
/// through one between is asked anew when that changes.
#[dialog_common::test]
async fn it_judges_no_more_for_a_change_the_recursion_does_not_read() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let other = repo.branch("other").open().perform(session).await?;
    // `n/start` is itself derived, of `n/given`.
    let given: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/start", "cardinality": "many" },
            "of": var("a"),
            "is": var("n")
        }],
        "when": [read("n/given", "a", "n")]
    }))?;
    let mut held = installing(&starting()?);
    given.compile()?.assert(&mut held);
    number(&mut held, "n/given", "a:1", 0)?;
    arrive(&main, session, held).await?;
    arrive(&main, session, installing(&endless()?)).await?;
    let mut answer = expected(&[("a:1", 0)]);
    let times = || main.rule_cache().times_judged();
    assert_eq!(counted(&main, session).await?, answer);
    assert_eq!(times(), 1);

    let one = |the: &str, of: &str, is: u128| -> Result<Changes> {
        let mut fact = Changes::new();
        number(&mut fact, the, of, is)?;
        Ok(fact)
    };
    for typed in 0..3 {
        let commit = main.transaction().assert(one("n/typed", "a:1", typed)?);
        commit.commit().publish().perform(session).await?;
        assert_eq!(counted(&main, session).await?, answer);
        main.overlay().assert(one("n/typed", "a:2", typed)?)?;
        assert_eq!(counted(&main, session).await?, answer);
        assert_eq!(times(), 1, "after {typed}");
        assert_left_out(&main, session, &[endless()?.this()]).await?;
    }
    arrive(&other, session, one("n/typed", "a:3", 1)?).await?;
    let pull = main.pull(Download::MinimalRanges).from(&other);
    pull.perform(session).await?;
    assert_eq!(counted(&main, session).await?, answer);
    assert_eq!(times(), 1, "after a pull");
    // A pulled rule that reads nothing more is judged beside the others.
    let further = json!({
        "assert": "math/sum",
        "where": { "of": var("m"), "with": { "natural:": 2 }, "is": var("n") }
    });
    let further = counts(vec![read("n/count", "a", "m"), further])?;
    arrive(&other, session, installing(&further)).await?;
    let pull = main.pull(Download::MinimalRanges).from(&other);
    pull.perform(session).await?;
    assert_eq!(counted(&main, session).await?, answer);
    assert_eq!(times(), 2, "after a pulled rule");
    let mut both = [endless()?.this(), further.this()];
    both.sort();
    assert_left_out(&main, session, &both).await?;

    // What it does read: beneath, and in the overlay.
    let commit = main.transaction().assert(one("n/given", "a:2", 4)?);
    commit.commit().publish().perform(session).await?;
    answer.insert(("a:2".to_string(), 4));
    assert_eq!(counted(&main, session).await?, answer);
    assert_eq!(times(), 3);
    main.overlay().assert(one("n/given", "a:3", 5)?)?;
    answer.insert(("a:3".to_string(), 5));
    assert_eq!(counted(&main, session).await?, answer);
    assert_eq!(times(), 4);
    // Laid over one query alone: that query's own, and nobody else's.
    let laid = main.query().with(one("n/given", "a:4", 6)?);
    let laid = laid.select(asking("n/count", None)?).perform(session);
    let mut more = answer.clone();
    more.insert(("a:4".to_string(), 6));
    assert_eq!(rows(&laid.try_vec().await?), more);
    assert_eq!(counted(&main, session).await?, answer);
    Ok(())
}

/// Of several subscriptions over one recursion one finds which rules have no
/// end. One that was told wakes as one that found out does: when a change of
/// what only the rule left out reads lets it end.
#[dialog_common::test]
async fn it_judges_once_for_several_subscriptions() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    stepping()?.assert(&mut held);
    number(&mut held, "n/start", "a:1", 0)?;
    let link = |changes: &mut Changes, from: &str, to: &str| -> Result<()> {
        let to = Value::Entity(to.parse()?);
        changes.associate("n/next".parse()?, from.parse()?, to, Cardinality::Many);
        Ok(())
    };
    link(&mut held, "a:1", "a:2")?;
    link(&mut held, "a:2", "a:1")?;
    arrive(&main, session, held).await?;

    let mut live = Vec::new();
    for _ in 0..3 {
        let mut subscription = main.subscribe(asking("n/count", None)?);
        let first = subscription.poll(session).await?.expect("an answer");
        assert_eq!(rows(&first.asserted), expected(&[("a:1", 0)]));
        live.push(subscription);
    }
    assert_eq!(main.rule_cache().times_judged(), 1);

    let mut opened = Changes::new();
    link(&mut opened, "a:2", "a:1")?;
    let commit = main.transaction().retract(opened);
    commit.commit().publish().perform(session).await?;
    for subscription in &mut live {
        let next = subscription.poll(session).await?.expect("it wakes");
        assert_eq!(rows(&next.asserted), expected(&[("a:2", 1)]));
        assert!(next.retracted.is_empty());
    }
    let anew = counted(&main, session).await?;
    assert_eq!(anew, expected(&[("a:1", 0), ("a:2", 1)]));
    Ok(())
}

/// Each poll judges over the state it reads: subscriptions that read one
/// share what is found, and one that reads another, by a write into the
/// session, judges anew. A write the recursion reads nothing of changes no
/// verdict, whichever of the two it is written into.
#[dialog_common::test]
async fn it_judges_anew_for_a_poll_of_another_session_state() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    stepping()?.assert(&mut held);
    number(&mut held, "n/start", "a:1", 0)?;
    let link = |from: &str, to: &str| -> Result<Changes> {
        let mut changes = Changes::new();
        let to = Value::Entity(to.parse()?);
        changes.associate("n/next".parse()?, from.parse()?, to, Cardinality::Many);
        Ok(changes)
    };
    arrive(&main, session, held).await?;
    arrive(&main, session, link("a:1", "a:2")?).await?;
    let times = || main.rule_cache().times_judged();

    let ends = expected(&[("a:1", 0), ("a:2", 1)]);
    let mut live = [
        main.subscribe(asking("n/count", None)?),
        main.subscribe(asking("n/count", None)?),
    ];
    for subscription in &mut live {
        let first = subscription.poll(session).await?.expect("an answer");
        assert_eq!(rows(&first.asserted), ends);
    }
    let judged = times();

    // The link that closes the cycle is in the session alone.
    main.overlay().assert(link("a:2", "a:1")?)?;
    for subscription in &mut live {
        let next = subscription
            .poll(session)
            .await?
            .expect("the session moved");
        assert_eq!(rows(&next.retracted), expected(&[("a:2", 1)]));
        assert!(next.asserted.is_empty());
    }
    assert_eq!(times(), judged + 1, "once for the two that read it");
    assert_eq!(counted(&main, session).await?, expected(&[("a:1", 0)]));
    assert_eq!(times(), judged + 1, "and for a read of the same state");

    // Beside the cycle, a write of what the recursion does not read, into
    // the session and beneath: a query that starts then is told.
    let mut other = Changes::new();
    number(&mut other, "n/other", "a:1", 1)?;
    main.overlay().assert(other)?;
    let mut other = Changes::new();
    number(&mut other, "n/other", "a:2", 1)?;
    arrive(&main, session, other).await?;
    let mut late = main.subscribe(asking("n/count", None)?);
    let first = late.poll(session).await?.expect("an answer");
    assert_eq!(rows(&first.asserted), expected(&[("a:1", 0)]));
    assert_eq!(times(), judged + 1);

    // Without the link every poll finds the end again.
    main.overlay().retract(link("a:2", "a:1")?)?;
    for subscription in live.iter_mut().chain([&mut late]) {
        let next = subscription
            .poll(session)
            .await?
            .expect("the session moved");
        assert_eq!(rows(&next.asserted), expected(&[("a:2", 1)]));
        assert!(next.retracted.is_empty());
    }
    assert_eq!(counted(&main, session).await?, ends);
    Ok(())
}

/// Two rules, each of which ends without the other: which one is left out
/// follows from the commits that installed them, and not from which arrived
/// first or was read first.
#[dialog_common::test]
async fn it_leaves_out_the_same_of_two_rules_on_replicas_that_pull_in_another_order() -> Result<()>
{
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let to_and_fro = |to: &str, from: &str| -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": to, "cardinality": "many" },
                "of": var("a"),
                "is": var("n")
            }],
            "when": [read(from, "a", "m"), more("m", "n")]
        }))?;
        Ok(rule.compile()?)
    };
    let rules = [
        to_and_fro("n/count", "n/side")?,
        to_and_fro("n/side", "n/count")?,
    ];
    // Each installed on a branch that never saw the other.
    let mut parts = Vec::new();
    for (at, rule) in rules.iter().enumerate() {
        let branch = repo.branch(format!("part{at}")).open();
        let branch = branch.perform(session).await?;
        let mut held = installing(rule);
        number(&mut held, "n/count", "a:1", 0)?;
        arrive(&branch, session, held).await?;
        parts.push(branch);
    }
    let mut found = Vec::new();
    for (name, order) in [("ahead", [0, 1]), ("back", [1, 0])] {
        let branch = repo.branch(name).open().perform(session).await?;
        for part in order {
            let pull = branch.pull(Download::MinimalRanges).from(&parts[part]);
            pull.perform(session).await?;
            counted(&branch, session).await?;
        }
        let left_out = reported(&branch, session, "dialog.rule/quarantined", "entity:").await?;
        assert_eq!(left_out.len(), 1, "{name}");
        found.push((left_out, counted(&branch, session).await?));
    }
    assert_eq!(found[0], found[1]);
    Ok(())
}

/// Two rules that have no end together, the first of which needs `ready`
/// derived, and the rule that derives it.
fn waiting_pair(ready: &str) -> Result<[DeductiveRule; 3]> {
    let rule = |to: &str, when: Vec<Json>| -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": to, "cardinality": "many" },
                "of": var("a"),
                "is": var("n")
            }],
            "when": when
        }))?;
        Ok(rule.compile()?)
    };
    let when = vec![
        read(ready, "a", "r"),
        read("n/side", "a", "m"),
        more("m", "n"),
    ];
    let waiting = rule("n/count", when)?.needing(vec![ready.to_string()])?;
    let back = rule("n/side", vec![read("n/count", "a", "m"), more("m", "n")])?;
    let deriving = rule(ready, vec![read("n/start", "a", "n")])?;
    Ok([waiting, back, deriving])
}

/// A rule that waits for a relation counts from when that is derived: it is
/// left out, though it was installed first, as the other answered before. It
/// is reported by the identity it is stored under.
#[dialog_common::test]
async fn it_judges_a_rule_that_waited_from_when_its_need_is_derived() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let [waiting, back, deriving] = waiting_pair("n/ready")?;
    let mut held = installing(&waiting);
    number(&mut held, "n/start", "a:1", 0)?;
    number(&mut held, "n/count", "a:1", 0)?;
    arrive(&main, session, held).await?;
    arrive(&main, session, installing(&back)).await?;
    counted(&main, session).await?;
    let left_out = reported(&main, session, "dialog.rule/quarantined", "entity:").await?;
    assert!(left_out.is_empty(), "nothing makes values without end yet");
    arrive(&main, session, installing(&deriving)).await?;
    assert_eq!(counted(&main, session).await?, expected(&[("a:1", 0)]));
    let left_out = reported(&main, session, "dialog.rule/quarantined", "entity:").await?;
    assert_eq!(left_out, [waiting.this()]);
    let faulty = reported(&main, session, "dialog.rule/error", "text:").await?;
    assert_eq!(faulty, [waiting.this()]);
    Ok(())
}

/// Of rules installed by one commit, the one stored under the greater
/// identity is judged last, whatever the identity it is evaluated under.
#[dialog_common::test]
async fn it_judges_the_rules_of_one_commit_by_the_identity_stored() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let mut lasts = BTreeSet::new();
    for at in 0..6 {
        let branch = repo.branch(format!("one{at}")).open();
        let branch = branch.perform(session).await?;
        let [waiting, back, deriving] = waiting_pair(&format!("n/ready{at}"))?;
        let mut held = installing(&waiting);
        back.clone().assert(&mut held);
        deriving.assert(&mut held);
        number(&mut held, "n/start", "a:1", 0)?;
        number(&mut held, "n/count", "a:1", 0)?;
        arrive(&branch, session, held).await?;
        counted(&branch, session).await?;
        let left_out = reported(&branch, session, "dialog.rule/quarantined", "entity:").await?;
        assert_eq!(left_out, [waiting.this().max(back.this())]);
        lasts.insert(waiting.this() > back.this());
    }
    assert_eq!(lasts.len(), 2, "each of the two was the greater once");
    Ok(())
}

/// Judging holds the thread for a moment at a time, to the last step: no more
/// than a tenth of it at once, where one that walks or frees all it made
/// without a pause holds a quarter. Reads beside it answer meanwhile.
#[dialog_common::test]
async fn it_never_holds_the_thread_for_long_while_it_judges() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    for thing in 0..400 {
        number(&mut held, "n/start", &format!("a:{thing}"), 0)?;
    }
    number(&mut held, "n/other", "a:1", 0)?;
    arrive(&main, session, held).await?;
    arrive(&main, session, installing(&endless()?)).await?;
    let other = || answered(&main, session, asking("n/other", None).expect("a query"));
    other().await?;

    // The best of a few, as the machine may hold up any of them.
    let mut least = f64::INFINITY;
    for run in 1..=3u128 {
        let mut more = Changes::new();
        number(&mut more, "n/start", "a:1", run)?;
        let commit = main.transaction().assert(more);
        commit.commit().publish().perform(session).await?;

        let (mut worked, mut longest) = (Duration::ZERO, Duration::ZERO);
        let mut waits = Vec::new();
        let mut judging = pin!(counted(&main, session));
        loop {
            let judged = poll_fn(|context| {
                let begun = Instant::now();
                let judged = judging.as_mut().poll(context);
                let took = begun.elapsed();
                worked += took;
                longest = longest.max(took);
                Poll::Ready(judged)
            })
            .await;
            if let Poll::Ready(rows) = judged {
                assert_eq!(rows?.len(), 400 + run as usize);
                break;
            }
            let begun = Instant::now();
            other().await?;
            waits.push(begun.elapsed());
            sleep(Duration::from_millis(1)).await;
        }
        waits.sort();
        let said = format!(
            "HELD {longest:?} of {worked:?}, {} reads beside it, the longest {:?}",
            waits.len(),
            waits.last()
        );
        #[cfg(not(target_arch = "wasm32"))]
        println!("{said}");
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_test::console_log!("{said}");
        assert!(waits.len() >= 5);
        least = least.min(longest.as_secs_f64() / worked.as_secs_f64());
    }
    assert!(least < 0.1, "held for {least} of the whole");
    assert_eq!(main.rule_cache().times_judged(), 3);
    Ok(())
}

/// Edits made one after another are judged once, at the last, and a poll
/// dropped for a later edit is not judged to its end. To the limits of a
/// release, as judging has to take longer than the edits.
#[dialog_common::test]
async fn it_judges_only_the_last_of_several_edits() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&starting()?);
    number(&mut held, "n/start", "a:1", 0)?;
    number(&mut held, "n/start", "a:2", 0)?;
    arrive(&main, session, held).await?;
    arrive(&main, session, installing(&endless()?)).await?;
    let mut live = main.subscribe(asking("n/count", None)?);
    live.poll(session).await?.expect("an answer");
    let times = || main.rule_cache().times_judged();
    assert_eq!(times(), 1);

    let edit = async |to: u128| -> Result<()> {
        let (mut old, mut new) = (Changes::new(), Changes::new());
        number(&mut old, "n/start", "a:1", to - 1)?;
        number(&mut new, "n/start", "a:1", to)?;
        let commit = main.transaction().retract(old).assert(new);
        commit.commit().publish().perform(session).await?;
        Ok(())
    };
    for to in 1..=4 {
        edit(to).await?;
    }
    let next = live.poll(session).await?.expect("the last edit");
    assert_eq!(rows(&next.asserted), expected(&[("a:1", 4)]));
    assert_eq!(rows(&next.retracted), expected(&[("a:1", 0)]));
    assert_eq!(times(), 2);

    for to in 5..=7 {
        edit(to).await?;
        let mut poll = pin!(live.poll(session));
        for _ in 0..3 {
            let ended = poll_fn(|context| Poll::Ready(poll.as_mut().poll(context))).await;
            assert!(ended.is_pending(), "judging takes longer");
            sleep(Duration::from_millis(1)).await;
        }
    }
    assert_eq!(times(), 2);
    let next = live.poll(session).await?.expect("the last edit");
    assert_eq!(rows(&next.asserted), expected(&[("a:1", 7)]));
    assert_eq!(rows(&next.retracted), expected(&[("a:1", 4)]));
    assert_eq!(times(), 3);
    assert_eq!(
        counted(&main, session).await?,
        expected(&[("a:1", 7), ("a:2", 0)])
    );
    assert_eq!(times(), 3);
    Ok(())
}

/// What is stored about a thing is looked up once for all the values a rule
/// makes of it, and every one of them is joined with all of it: several facts,
/// one replaced by another, and none, beside a rule without end that looks up
/// the same, and one that names no relation.
#[dialog_common::test]
async fn it_joins_every_value_made_with_all_that_is_stored_of_a_thing() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let session = &session;
    let repo = test_repo(session, &peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let one = |the: &str, is: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": var("a"), "is": var(is) }
        })
    };
    let step = json!({
        "assert": "math/sum",
        "where": { "of": var("m"), "with": var("by"), "is": var("n") }
    });
    let below = json!({ "assert": "<", "where": { "of": var("m"), "with": var("most") } });
    let bounded = counts(vec![
        read("n/count", "a", "m"),
        read("n/by", "a", "by"),
        one("n/most", "most"),
        below,
        step.clone(),
    ])?;
    let endless = counts(vec![
        read("n/count", "a", "m"),
        read("n/by", "a", "by"),
        step,
    ])?;
    let any = json!({
        "assert": { "the": var("r"), "cardinality": "many" },
        "where": { "of": var("a"), "is": var("v") }
    });
    let unnamed = counts(vec![read("n/count", "a", "m"), any, more("m", "n")])?;

    let mut held = installing(&starting()?);
    bounded.assert(&mut held);
    let steps: [(&str, &[u128]); 4] =
        [("a:1", &[2, 3]), ("a:2", &[]), ("a:3", &[5]), ("a:4", &[1])];
    for (thing, by) in steps {
        number(&mut held, "n/start", thing, 0)?;
        for by in by {
            number(&mut held, "n/by", thing, *by)?;
        }
    }
    arrive(&main, session, held).await?;
    // Of two values written one after the other the later is the one.
    for most in [40, 7] {
        let mut facts = Changes::new();
        for thing in ["a:1", "a:2", "a:3"] {
            facts.associate(
                "n/most".parse()?,
                thing.parse()?,
                Value::UnsignedInt(most),
                Cardinality::One,
            );
        }
        arrive(&main, session, facts).await?;
    }
    let mut answer = Rows::new();
    for (thing, by) in steps {
        let most = if thing == "a:4" { 0 } else { 7 };
        let mut ahead = vec![0];
        while let Some(count) = ahead.pop() {
            if answer.insert((thing.to_string(), count)) && count < most {
                ahead.extend(by.iter().map(|by| count + by));
            }
        }
    }
    let mut subscription = main.subscribe(asking("n/count", None)?);
    let mut left_out = Vec::new();
    for rule in [None, Some(endless), Some(unnamed)] {
        if let Some(rule) = rule {
            arrive(&main, session, installing(&rule)).await?;
            left_out.push(rule.this());
            left_out.sort();
        }
        assert_eq!(counted(&main, session).await?, answer);
        assert_left_out(&main, session, &left_out).await?;
    }
    main.refresh(session).await?;
    let live = subscription.poll(session).await?.expect("an answer");
    assert_eq!(rows(&live.asserted), answer);

    // A step more is followed from every count there is.
    let mut facts = Changes::new();
    number(&mut facts, "n/by", "a:3", 1)?;
    main.transaction()
        .assert(facts)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?.expect("an answer");
    let mut live = rows(&live.asserted);
    live.extend(rows(&next.asserted));
    assert!(next.retracted.is_empty());
    assert_eq!(live, counted(&main, session).await?);
    let of_three = live.iter().filter(|(thing, _)| thing == "a:3");
    let of_three: Vec<u128> = of_three.map(|(_, count)| *count).collect();
    assert_eq!(of_three, (0..=11).collect::<Vec<_>>());
    Ok(())
}

/// Each count of the layer `layer`, and one more.
fn endless_in(layer: &str) -> Result<DeductiveRule> {
    let mut counts_there = read("n/count", "a", "m");
    counts_there["where"]["in"] = json!({ "entity:": layer });
    counts(vec![counts_there, more("m", "n")])
}

async fn laid<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    relation: &str,
) -> Result<BTreeSet<(String, String)>> {
    let query = AttributeQuery::new(
        Term::from(Relation::from(relation.parse::<CorpusRelation>()?)),
        Term::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(Cardinality::Many),
    );
    let found: Vec<Claim> = stack
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(found
        .into_iter()
        .map(|claim| (claim.of.to_string(), format!("{:?}", claim.is)))
        .collect())
}

/// What a rule derives lies in `memory:`, so a rule that counts what it reads
/// in `memory:` by that name has no end, and is left out and reported as one
/// that names no layer is. One that counts what a named layer holds reads the
/// stored facts there, none of its own, and answers.
async fn layered_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let notes: Entity = "memory:notes".parse()?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&endless_in("memory:")?);
    held.merge(installing(&endless_in("memory:notes")?));
    LayerDeclaration::new(notes.clone(), LayerType::Branch).assert(&mut held);
    number(&mut held, "n/count", "a:1", 1)?;
    main.transaction()
        .assert(held)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let stack = main.stack().perform(session).await?;
    let count = |of: &str, is: u128| (of.to_string(), format!("{:?}", Value::UnsignedInt(is)));
    let write = |of: &str, is: u128| -> Result<Changes> {
        let mut changes = Changes::new();
        AttributeStatement {
            the: Relation::from("n/count".parse::<CorpusRelation>()?),
            of: of.parse()?,
            is: Value::UnsignedInt(is),
            cardinality: Some(Cardinality::Many),
        }
        .at(notes.clone())
        .assert(&mut changes);
        Ok(changes)
    };
    stack.assert(write("a:2", 7)?).perform(session).await?;
    let mut expected = BTreeSet::from([count("a:1", 1), count("a:2", 7), count("a:2", 8)]);
    assert_eq!(laid(&stack, session, "n/count").await?, expected);

    let mut live = stack.subscription(asking("n/count", None)?);
    let first = live.poll(session).await?.expect("an answer");
    let mut rows_held = rows(&first.asserted);
    stack.assert(write("a:3", 3)?).perform(session).await?;
    expected.extend([count("a:3", 3), count("a:3", 4)]);
    assert_eq!(laid(&stack, session, "n/count").await?, expected);
    if let Some(next) = live.poll(session).await? {
        rows_held.extend(rows(&next.asserted));
        assert!(next.retracted.is_empty());
    }
    let live: BTreeSet<_> = rows_held.iter().map(|(of, is)| count(of, *is)).collect();
    assert_eq!(live, expected, "live as asked anew");

    let left_out: BTreeSet<String> = laid(&stack, session, "dialog.rule/quarantined")
        .await?
        .into_iter()
        .map(|(rule, _)| rule)
        .collect();
    assert_eq!(
        left_out,
        BTreeSet::from([endless_in("memory:")?.this().to_string()]),
        "the rule that reads its own counts, alone"
    );
    Ok(())
}

/// An endless rule that reads its counts across every layer meets a row stored
/// in a named layer beside those it derives of the same thing. It is left out,
/// and both stored counts answer.
async fn across_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let notes: Entity = "memory:notes".parse()?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let mut held = installing(&endless()?);
    LayerDeclaration::new(notes.clone(), LayerType::Branch).assert(&mut held);
    number(&mut held, "n/count", "a:1", 1)?;
    main.transaction()
        .assert(held)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let stack = main.stack().perform(session).await?;
    let mut noted = Changes::new();
    AttributeStatement {
        the: Relation::from("n/count".parse::<CorpusRelation>()?),
        of: "a:1".parse()?,
        is: Value::UnsignedInt(5),
        cardinality: Some(Cardinality::Many),
    }
    .at(notes)
    .assert(&mut noted);
    stack.assert(noted).perform(session).await?;
    let count = |is: u128| ("a:1".to_string(), format!("{:?}", Value::UnsignedInt(is)));
    assert_eq!(
        laid(&stack, session, "n/count").await?,
        BTreeSet::from([count(1), count(5)])
    );
    let left_out = laid(&stack, session, "dialog.rule/quarantined").await?;
    let left_out: Vec<String> = left_out.into_iter().map(|(rule, _)| rule).collect();
    assert_eq!(left_out, [endless()?.this().to_string()]);
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_out_an_endless_rule_beside_a_count_stored_in_a_named_layer() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    across_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_leaves_out_an_endless_rule_that_names_the_layer_it_concludes_in() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    layered_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_leaves_out_an_endless_rule_that_names_the_layer_it_concludes_in` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_out_an_endless_rule_that_names_its_layer_on_the_filesystem() -> Result<()> {
    let _small = small();
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    layered_scenario(&session, &peer).await
}

/// A query of every count in `layer`, or in every layer.
fn asked_in(layer: Option<&str>) -> Result<ConceptQuery> {
    let mut query = asking("n/count", None)?;
    let mut field = json!({ "the": "n/count", "cardinality": "many" });
    if let Some(layer) = layer {
        field["in"] = json!(layer);
    }
    query.predicate = serde_json::from_value(json!({ "with": { "x": field } }))?;
    Ok(query)
}

/// A rule that counts up to `n/bound`, and reads the counts `reads` times in
/// `memory:`.
fn bounded_in_memory(reads: usize) -> Result<DeductiveRule> {
    let mut when: Vec<Json> = ["m", "k"][..reads]
        .iter()
        .map(|name| {
            let mut read = read("n/count", "a", name);
            read["where"]["in"] = json!({ "entity:": "memory:" });
            read
        })
        .collect();
    when.push(read("n/bound", "a", "most"));
    when.push(json!({ "assert": "<", "where": { "of": var("m"), "with": var("most") } }));
    when.push(more("m", "n"));
    counts(when)
}

/// The counts of `a:1` in `memory:notes`, asserted or taken back.
fn noted(counts: impl Iterator<Item = u128>, held: bool) -> Result<Changes> {
    let mut changes = Changes::new();
    for count in counts {
        let (layer, the, of) = ("memory:notes".parse()?, "n/count".parse()?, "a:1".parse()?);
        let is = Value::UnsignedInt(count);
        match held {
            true => changes.associate_in(layer, the, of, is, Cardinality::Many),
            false => changes.dissociate_in(layer, the, of, is),
        }
    }
    Ok(changes)
}

/// The counts of `a:1` a stack answers in `layer`.
async fn asked<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    layer: Option<&str>,
) -> Result<Rows> {
    let found = stack
        .query()
        .select(asked_in(layer)?)
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows(&found))
}

/// The counts of `a:1` in `memory:notes` that no premise of a rule reads
/// decide nothing of it, though a read of every layer finds them: neither do
/// they make a rule that ends join too many, nor do they stand for counts
/// that one past the limit made itself. Each way of asking judges alike,
/// whichever is first, and live as anew.
#[dialog_common::test]
async fn it_judges_a_rule_alike_whichever_layers_are_asked() -> Result<()> {
    let _small = small();
    let (session, peer) = test_session_with_peer().await;
    let from = SMALL.of_one as u128;
    // The reads of the rule, its bound, what is noted, and how far it counts.
    for (reads, most, notes, to) in [
        (2, 5, 100_000..100_300, 5),
        (1, from + 40, 2..102, 1),
        (1, 5, 100_000..100_000 + 2 * from, 5),
    ] {
        let count = |is: u128| ("a:1".to_string(), is);
        let of_rule: Rows = (1..=to).map(count).collect();
        let mut all = of_rule.clone();
        all.extend(notes.clone().map(count));
        let left_out = usize::from(to < most);
        for first in [None, Some("memory:")] {
            let said = format!("{reads} reads to {most}, {notes:?} noted, first in {first:?}");
            let repo = test_repo(&session, &peer).await;
            let main = repo.branch("main").open().perform(&session).await?;
            let mut held = installing(&bounded_in_memory(reads)?);
            LayerDeclaration::new("memory:notes".parse()?, LayerType::Branch).assert(&mut held);
            number(&mut held, "n/count", "a:1", 1)?;
            number(&mut held, "n/bound", "a:1", most)?;
            let transaction = main.transaction().assert(held);
            transaction.commit().publish().perform(&session).await?;
            main.refresh(&session).await?;
            let stack = main.stack().perform(&session).await?;

            // Live, before the notes and as they come and go.
            let mut live = stack.subscription(asked_in(first)?);
            let mut seen = Rows::new();
            for noting in [None, Some(true), Some(false), Some(true)] {
                if let Some(noting) = noting {
                    let notes = noted(notes.clone(), noting)?;
                    stack.assert(notes).perform(&session).await?;
                }
                if let Some(next) = live.poll(&session).await? {
                    for row in rows(&next.retracted) {
                        seen.remove(&row);
                    }
                    seen.extend(rows(&next.asserted));
                }
                let whole = match noting {
                    Some(true) => &all,
                    _ => &of_rule,
                };
                let second = match first {
                    None => Some("memory:"),
                    Some(_) => None,
                };
                for layer in [first, second] {
                    let expected = match layer {
                        None => whole,
                        Some(_) => &of_rule,
                    };
                    let found = asked(&stack, &session, layer).await?;
                    assert_eq!(found, *expected, "{said}: asked in {layer:?}, {noting:?}");
                    if layer == first {
                        assert_eq!(seen, found, "{said}: live, {noting:?}");
                    }
                }
                let out = laid(&stack, &session, "dialog.rule/quarantined").await?;
                assert_eq!(out.len(), left_out, "{said}: {noting:?}, {out:?}");
            }
        }
    }
    Ok(())
}
