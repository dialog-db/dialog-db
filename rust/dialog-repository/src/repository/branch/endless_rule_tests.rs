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

use crate::Download;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::repository::branch::Branch;
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptConclusion, ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

type Rows = BTreeSet<(String, u128)>;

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
    let found = branch
        .query()
        .select(asking("n/count", None)?)
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows(&found))
}

/// The rules `branch` answers under `relation`.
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
    Ok(found.iter().map(|row| row.entity().clone()).collect())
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
    for step in 0..40 {
        seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        let link = ((seed >> 16) % 4, (seed >> 20) % 4);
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
    assert!((5..=35).contains(&left_out), "both happen: {left_out}");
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
/// left out and said to be: the same live, as the bound goes over the limit
/// and back, as asked anew, and however the read is bound.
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
    let mut before = None;
    for bound in [400, 900, 1_000, 1_001, 1_500, 990, 1_100, 20] {
        let mut transaction = main.transaction();
        if let Some(before) = before.replace(bound) {
            let mut gone = Changes::new();
            number(&mut gone, "n/bound", "a:1", before)?;
            transaction = transaction.retract(gone);
        }
        let mut facts = Changes::new();
        number(&mut facts, "n/bound", "a:1", bound)?;
        transaction
            .assert(facts)
            .commit()
            .publish()
            .perform(session)
            .await?;
        if let Some(next) = subscription.poll(session).await? {
            for row in rows(&next.retracted) {
                assert!(live.remove(&row), "{bound}: {row:?}");
            }
            live.extend(rows(&next.asserted));
        }
        let over = bound > 1_000;
        let last = if over { 0 } else { bound };
        let answer: Rows = (0..=last).map(|count| ("a:1".to_string(), count)).collect();
        assert!(counted(&main, session).await? == answer, "{bound}");
        assert!(live == answer, "live {bound}: {}", live.len());
        let mut one = asking("n/count", None)?;
        one.terms
            .insert("this".into(), Term::constant("a:1".parse::<Entity>()?));
        for asked in [0u128, 5] {
            let mut one = one.clone();
            one.terms.insert("x".into(), Term::constant(asked));
            let found = main.query().select(one).perform(session).try_vec().await?;
            assert_eq!(found.len(), usize::from(asked <= last), "{bound} {asked}");
        }
        let left_out = if over {
            vec![bounded()?.this()]
        } else {
            vec![]
        };
        assert_left_out(&main, session, &left_out).await?;
    }
    Ok(())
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
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    pulled_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_leaves_out_the_same_rule_whenever_the_rules_arrived() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    order_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_answers_a_rule_again_once_it_settles() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    settled_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_does_not_blame_the_rule_an_endless_one_starts_from() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    late_start_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_holds_live_what_is_answered_anew() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    live_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_leaves_out_a_long_count_about_one_thing_and_says_so() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    bounded_scenario(&session, &peer).await
}
