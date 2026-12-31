//! A rule of many premises runs as one of a few does (#1277).
//!
//! Nothing bounds how many premises a rule has, and a peer writes a rule
//! without the check a local author meets. Reading one, subscribing to it,
//! or firing it in a commit takes a stack that does not grow with the
//! premises: overflowing it would end the process, and no error is raised
//! that a replica could set the rule aside over.
//!
//! In each case the rules and the facts arrive as a peer's do. Run on the
//! volatile and the filesystem providers, natively on a thread with a stack
//! of 1 MiB, half of Rust's default for one, which is what a browser gives.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::Entry;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{
    ConceptConclusion, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;
use std::iter;
#[cfg(not(target_arch = "wasm32"))]
use std::thread;
#[cfg(not(target_arch = "wasm32"))]
use tokio::runtime::Builder;

/// How many premises a rule has. Read each inside the next, 400 took more
/// than 1 MiB of stack in an optimised build.
const MANY: usize = 1000;
/// The same, of the premises whose planning grows with the square of them.
const SEVERAL: usize = 200;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn text(text: &str) -> Json {
    json!({ "text:": text })
}

/// A read of what `?x` holds under `the`.
fn read(the: &str, cardinality: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": var("x"), "is": is }
    })
}

fn optional(the: &str, is: Json) -> Json {
    let mut read = read(the, "one", is);
    read["assert"]["optional"] = json!(true);
    read
}

/// The premises of a rule, under `when` and under `unless`.
type Body = (Vec<Json>, Vec<Json>);

/// Premises of each kind, [`MANY`] or [`SEVERAL`], each of which holds for `thing:1`, which
/// holds "yes" under `p/a`, and fails for `thing:2`, which holds "t0".
fn bodies() -> Vec<(&'static str, Body)> {
    let each = |count: usize, premise: &dyn Fn(usize) -> Json| -> Vec<Json> {
        (0..count).map(premise).collect()
    };
    let no = |index: usize| text(&format!("t{index}"));
    let sum = |index: usize| {
        json!({
            "assert": "math/sum",
            "where": {
                "of": var(&format!("n{index}")),
                "with": { "natural:": 1 },
                "is": var(&format!("n{}", index + 1))
            }
        })
    };
    let mut sums = vec![read("p/n", "many", var("n0"))];
    sums.extend(each(SEVERAL, &sum));
    sums.push(json!({
        "assert": "==",
        "where": { "this": var(&format!("n{SEVERAL}")), "is": { "natural:": SEVERAL } }
    }));
    vec![
        (
            "negated reads",
            (vec![], each(MANY, &|index| read("p/a", "many", no(index)))),
        ),
        (
            "negated reads of a derived relation",
            (vec![], each(MANY, &|index| read("dv/a", "many", no(index)))),
        ),
        (
            "negated equalities",
            (
                vec![],
                each(
                    MANY,
                    &|index| json!({ "assert": "==", "where": { "this": var("a"), "is": no(index) } }),
                ),
            ),
        ),
        (
            "reads of one relation",
            (each(SEVERAL, &|_| read("p/a", "many", text("yes"))), vec![]),
        ),
        (
            "reads, each binding a value",
            (
                each(SEVERAL, &|index| {
                    read("p/yes", "many", var(&format!("y{index}")))
                }),
                vec![],
            ),
        ),
        (
            "reads of a derived relation",
            (
                each(SEVERAL, &|_| read("dv/a", "many", text("yes"))),
                vec![],
            ),
        ),
        (
            "optional reads",
            (
                iter::once(read("p/a", "many", text("yes")))
                    .chain(each(SEVERAL, &|index| {
                        optional("p/none", var(&format!("y{index}")))
                    }))
                    .collect(),
                vec![],
            ),
        ),
        ("formulas, each reading the one before", (sums, vec![])),
    ]
}

/// The rule writing `log/x` of each `?x` that holds something under `p/a`
/// and that `body` holds for.
fn deduction((when, unless): &Body) -> Result<DeductiveRule> {
    let mut all = vec![read("p/a", "many", var("a"))];
    all.extend(when.iter().cloned());
    let mut rule = json!({ "deduce": [head("log/x")], "when": all });
    if !unless.is_empty() {
        rule["unless"] = json!(unless);
    }
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

/// The same rule, writing `log/i` as facts land.
fn induction((when, unless): &Body) -> Result<InductiveRule> {
    let mut all = vec![read("p/a", "many", var("a"))];
    all.extend(when.iter().cloned());
    let mut rule = json!({ "induce": { "assert": [head("log/i")] }, "when": all });
    if !unless.is_empty() {
        rule["unless"] = json!(unless);
    }
    Ok(serde_json::from_value::<InduceDescriptor>(rule)?.compile()?)
}

fn head(the: &str) -> Json {
    json!({
        "attribute": { "the": the, "cardinality": "many" },
        "of": var("x"),
        "is": var("a")
    })
}

/// `thing`, which holds "yes" where every body holds for it, and "t0"
/// otherwise.
fn thing(facts: &mut Changes, thing: &str, holds: bool) -> Result<()> {
    let mut fact = |the: &str, is: Value| -> Result<()> {
        facts.associate(the.parse()?, thing.parse()?, is, Cardinality::Many);
        Ok(())
    };
    fact(
        "p/a",
        Value::String(if holds { "yes" } else { "t0" }.into()),
    )?;
    if holds {
        fact("p/yes", Value::String("yes".into()))?;
    }
    fact("p/n", Value::UnsignedInt(if holds { 0 } else { 1 }))
}

fn asking(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "x": { "the": the, "cardinality": "many" } } }),
        )?,
        terms,
    })
}

fn things(rows: &[ConceptConclusion]) -> BTreeSet<String> {
    rows.iter().map(|row| row.entity().to_string()).collect()
}

fn named(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(ToString::to_string).collect()
}

/// A peer's rule of `body` answers a select and a subscription, and its
/// induction a commit.
async fn many_premises<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    body: &Body,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut arrived = Changes::new();
    deduction(body)?.assert(&mut arrived);
    induction(body)?.assert(&mut arrived);
    let derived = json!({
        "deduce": [{
            "attribute": { "the": "dv/a", "cardinality": "many" },
            "of": var("x"),
            "is": var("a")
        }],
        "when": [read("p/a", "many", var("a"))]
    });
    serde_json::from_value::<DeduceDescriptor>(derived)?
        .compile()?
        .assert(&mut arrived);
    thing(&mut arrived, "thing:1", true)?;
    thing(&mut arrived, "thing:2", false)?;
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;

    let rows = branch
        .query()
        .select(asking("log/x")?)
        .perform(session)
        .try_vec()
        .await?;
    assert_eq!(things(&rows), named(&["thing:1"]));

    let mut subscription = branch.subscribe(asking("log/x")?);
    let first = subscription.poll(session).await?.expect("a first answer");
    assert_eq!(things(&first.asserted), named(&["thing:1"]));

    let mut facts = Changes::new();
    thing(&mut facts, "thing:3", true)?;
    thing(&mut facts, "thing:4", false)?;
    branch
        .transaction()
        .assert(facts)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let next = subscription.poll(session).await?.expect("a next answer");
    assert_eq!(things(&next.asserted), named(&["thing:3"]));
    let rows = branch
        .query()
        .select(asking("log/i")?)
        .perform(session)
        .try_vec()
        .await?;
    // The branch committed nothing before: what it held then counts as what its
    // rules ran over, and the rule writes for what the commit brings.
    assert_eq!(things(&rows), named(&["thing:3"]));
    Ok(())
}

async fn premises_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (name, body) in bodies() {
        many_premises(session, peer, &body)
            .await
            .map_err(|error| error.context(name))?;
    }
    Ok(())
}

/// A peer's rules derive each of a chain of relations from the next, each
/// with premises enough to be cut into segments: the reads nested past what
/// their stack has room for wait for rows of segments polled above them.
async fn chain_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    const LENGTH: usize = 40;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut arrived = Changes::new();
    for at in 0..LENGTH {
        let next = match at + 1 {
            LENGTH => "p/a".to_string(),
            next => format!("chain/r{next}"),
        };
        let unless: Vec<Json> = (0..30)
            .map(|index| read("p/a", "many", text(&format!("t{index}"))))
            .collect();
        serde_json::from_value::<DeduceDescriptor>(json!({
            "deduce": [head(&format!("chain/r{at}"))],
            "when": [read(&next, "many", var("a"))],
            "unless": unless
        }))?
        .compile()?
        .assert(&mut arrived);
    }
    thing(&mut arrived, "thing:1", true)?;
    thing(&mut arrived, "thing:2", false)?;
    arrive(&branch, session, arrived).await?;
    branch.refresh(session).await?;
    let rows = branch
        .query()
        .select(asking("chain/r0")?)
        .perform(session)
        .try_vec()
        .await?;
    assert_eq!(things(&rows), named(&["thing:1"]));
    Ok(())
}

/// How the rules of a chain of negated facts are written.
#[derive(Clone, Copy, Debug)]
enum Chain {
    /// One rule for each relation, the last read of what nothing holds.
    Plain,
    /// A second rule beside each, which reads what nothing holds.
    Alternatives,
    /// The last rule reads the first relation again.
    Closed,
}

/// The rules of `length` relations, `nots/r0` to the last, each holding
/// where a fact of two relations, one of them the next of the chain, does
/// not: each step is a negation that asks both of its relations at once, and
/// the next of the chain once more about the fewer that the other holds of.
fn negated_chain(chain: Chain, length: usize) -> Result<Vec<DeductiveRule>> {
    let mut rules = Vec::new();
    for at in 0..length {
        let next = match (at + 1 == length, chain) {
            (false, _) => format!("nots/r{}", at + 1),
            (true, Chain::Closed) => "nots/r0".to_string(),
            (true, _) => "p/none".to_string(),
        };
        let mut rule = json!({
            "deduce": [head(&format!("nots/r{at}"))],
            "when": [read("p/a", "many", var("a"))],
            "unless": [{
                "assert": { "with": {
                    "next": { "the": next, "cardinality": "many" },
                    "held": { "the": "p/yes", "cardinality": "many" }
                } },
                "where": { "this": var("x"), "next": var("a"), "held": var("a") }
            }]
        });
        rules.push(serde_json::from_value::<DeduceDescriptor>(rule.clone())?.compile()?);
        if matches!(chain, Chain::Alternatives) {
            rule["when"] = json!([read("p/none", "many", var("a"))]);
            rule.as_object_mut().expect("a rule").remove("unless");
            rules.push(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?);
        }
    }
    Ok(rules)
}

/// A peer's chain of negated facts is read, however its rules are written.
/// How much it reads is pinned where every read is seen, cached or not:
/// `it_reads_a_chain_of_negated_facts_in_step_with_its_length`, of
/// `dialog-query`.
async fn negated_chain_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const LENGTH: usize = 40;
    for chain in [Chain::Plain, Chain::Alternatives, Chain::Closed] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut arrived = Changes::new();
        for rule in negated_chain(chain, LENGTH)? {
            rule.assert(&mut arrived);
        }
        // Enough of them that each relation is read whole.
        for index in 0..24 {
            thing(&mut arrived, &format!("thing:{index}"), index < 20)?;
        }
        arrive(&branch, session, arrived).await?;
        branch.refresh(session).await?;
        let mut held = Vec::new();
        for the in ["nots/r0", "nots/r1"] {
            let (rows, report) = branch
                .query()
                .select(asking(the)?)
                .perform(session)
                .try_report()
                .await?;
            held.push(things(&rows).len());
            let skipped = report
                .entries()
                .iter()
                .filter(|entry| matches!(entry, Entry::RuleSkipped { .. }))
                .count();
            let expected = usize::from(matches!(chain, Chain::Closed));
            assert_eq!(skipped, expected, "{chain:?}: {:?}", report.entries());
        }
        // Every other relation holds of each thing, and the ones between of
        // what lacks the other relation. Which are which, in a chain that
        // closes, goes by the rule set aside for it.
        match chain {
            Chain::Closed => assert!(held == [4, 24] || held == [24, 4], "{held:?}"),
            _ => assert_eq!(held, [4, 24], "{chain:?}"),
        }
    }
    Ok(())
}

/// Runs `scenario` on a thread with a stack of 1 MiB.
#[cfg(not(target_arch = "wasm32"))]
// bare-send-ok: native-only fn feeding thread::spawn, which requires real Send
fn on_a_small_stack<F>(scenario: impl FnOnce() -> F + Send + 'static) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    thread::Builder::new()
        .stack_size(1 << 20)
        .spawn(move || {
            Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(scenario())
        })?
        .join()
        .expect("the scenario does not panic")
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_runs_a_rule_of_many_premises_on_a_volatile_branch() -> Result<()> {
    on_a_small_stack(|| async {
        let (session, peer) = test_session_with_peer().await;
        premises_scenario(&session, &peer).await
    })
}

/// The scenario of `it_runs_a_rule_of_many_premises_on_a_volatile_branch`
/// in a browser, on the stack it gives.
#[cfg(target_arch = "wasm32")]
#[dialog_common::test]
async fn it_runs_a_rule_of_many_premises_in_a_browser() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    premises_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_runs_a_rule_of_many_premises_in_a_browser` pins the same scenario
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_runs_a_rule_of_many_premises_on_a_filesystem_branch() -> Result<()> {
    on_a_small_stack(|| async {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        premises_scenario(&session, &peer).await
    })
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_reads_a_chain_of_long_rules_on_a_volatile_branch() -> Result<()> {
    on_a_small_stack(|| async {
        let (session, peer) = test_session_with_peer().await;
        chain_scenario(&session, &peer).await
    })
}

/// The scenario of `it_reads_a_chain_of_long_rules_on_a_volatile_branch` in
/// a browser, on the stack it gives.
#[cfg(target_arch = "wasm32")]
#[dialog_common::test]
async fn it_reads_a_chain_of_long_rules_in_a_browser() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    chain_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_reads_a_chain_of_long_rules_in_a_browser` pins the same scenario
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_reads_a_chain_of_long_rules_on_a_filesystem_branch() -> Result<()> {
    on_a_small_stack(|| async {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        chain_scenario(&session, &peer).await
    })
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_reads_a_chain_of_negated_facts_on_a_volatile_branch() -> Result<()> {
    on_a_small_stack(|| async {
        let (session, peer) = test_session_with_peer().await;
        negated_chain_scenario(&session, &peer).await
    })
}

/// The scenario of `it_reads_a_chain_of_negated_facts_on_a_volatile_branch`
/// in a browser, on the stack it gives.
#[cfg(target_arch = "wasm32")]
#[dialog_common::test]
async fn it_reads_a_chain_of_negated_facts_in_a_browser() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    negated_chain_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_reads_a_chain_of_negated_facts_in_a_browser` pins the same scenario
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_reads_a_chain_of_negated_facts_on_a_filesystem_branch() -> Result<()> {
    on_a_small_stack(|| async {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        negated_chain_scenario(&session, &peer).await
    })
}
