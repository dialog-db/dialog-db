//! REVIEW PROBE rvI cost (not for commit): copied to
//! rust/dialog-repository/tests/rvi_cost.rs at 042b7cb2b and at
//! b5be239e5 alike. No cycle anywhere: what a read and a commit cost.
#![cfg(all(feature = "helpers", not(target_arch = "wasm32")))]

use anyhow::Result;
use dialog_capability::{Command, Provider, Resume};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term,
};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Clone)]
struct Counting<Env> {
    inner: Env,
    effects: Arc<AtomicU64>,
}

impl<C, Env> Provider<C> for Counting<Env>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    Env: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        self.effects.fetch_add(1, Ordering::Relaxed);
        self.inner.execute(input)
    }
}

impl<Env: Holds> Holds for Counting<Env> {
    fn held(&self, key: &str) -> Option<Held> {
        self.inner.held(key)
    }
    fn hold(&self, key: String, handle: Held) {
        self.inner.hold(key, handle)
    }
    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.inner.held_or(key, make)
    }
}

fn rule(descriptor: serde_json::Value) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

fn link(to: &str, from: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("cost/{to}"), "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "v": { "the": format!("cost/{from}"), "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))
}

fn seeing() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "cost/seen", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "poke": { "the": "cost/poke", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "poke": true }
            },
            {
                "assert": { "with": { "p": { "the": "cost/d5", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "seen" } } }
            }
        ]
    }))?)
}

fn read_of(the: &str, name: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        name: { "the": the, "as": "boolean:" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert(name.to_string(), Term::<Any>::var(name));
    Ok(ConceptQuery { predicate, terms })
}

fn summary(what: &str, mut times: Vec<Duration>, effects: u64) {
    times.sort();
    let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize];
    println!(
        "PROBE cost {what}: n={} min={:?} p10={:?} median={:?} p90={:?} max={:?}; effects per op {:.1}",
        times.len(),
        times[0],
        at(0.1),
        at(0.5),
        at(0.9),
        times[times.len() - 1],
        effects as f64 / times.len() as f64
    );
}

#[tokio::test]
async fn rvi_cost() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let env = Counting {
        inner: session,
        effects: Arc::new(AtomicU64::new(0)),
    };
    let repo = test_repo(&env.inner, &peer).await;
    let branch = repo.branch("cost").open().perform(&env).await?;
    let mut changes = Changes::new();
    for at in 0..200 {
        changes.associate(
            "cost/base".parse()?,
            format!("doc:{at}").parse()?,
            Value::Boolean(true),
            Cardinality::One,
        );
        changes.associate(
            "plain/x".parse()?,
            format!("doc:{at}").parse()?,
            Value::Boolean(true),
            Cardinality::One,
        );
    }
    let mut transaction = branch.transaction().assert(link("d0", "base")?);
    for at in 1..40 {
        transaction = transaction.assert(link(&format!("d{at}"), &format!("d{}", at - 1))?);
    }
    transaction
        .assert(changes)
        .commit()
        .publish()
        .perform(&env)
        .await?;
    branch
        .transaction()
        .assert(seeing()?)
        .commit()
        .publish()
        .perform(&env)
        .await?;

    let rounds: usize = std::env::var("RVI_COST_ROUNDS")
        .ok()
        .and_then(|rounds| rounds.parse().ok())
        .unwrap_or(5);
    for round in 0..rounds {
        for (what, the, name, count, rows_expected) in [
            ("plain read of 200 rows", "plain/x", "x", 300usize, 200usize),
            ("derived read, chain of 40, 200 rows", "cost/d39", "d39", 60, 200),
            ("derived read, chain of 6, 200 rows", "cost/d5", "d5", 150, 200),
        ] {
            // Warm once.
            let rows = branch
                .query()
                .select(read_of(the, name)?)
                .perform(&env)
                .try_report()
                .await?
                .0;
            assert_eq!(rows.len(), rows_expected);
            env.effects.store(0, Ordering::Relaxed);
            let mut times = Vec::new();
            for _ in 0..count {
                let began = Instant::now();
                let rows = branch
                    .query()
                    .select(read_of(the, name)?)
                    .perform(&env)
                    .try_report()
                    .await?
                    .0;
                times.push(began.elapsed());
                assert_eq!(rows.len(), rows_expected);
            }
            summary(
                &format!("round {round} {what}"),
                times,
                env.effects.load(Ordering::Relaxed),
            );
        }
        env.effects.store(0, Ordering::Relaxed);
        let mut times = Vec::new();
        for at in 0..60 {
            let mut changes = Changes::new();
            changes.associate(
                "plain/y".parse()?,
                format!("doc:{}", round * 1000 + at).parse()?,
                Value::Boolean(true),
                Cardinality::One,
            );
            let began = Instant::now();
            branch
                .transaction()
                .assert(changes)
                .commit()
                .publish()
                .perform(&env)
                .await?;
            times.push(began.elapsed());
        }
        summary(
            &format!("round {round} commit of one plain fact"),
            times,
            env.effects.load(Ordering::Relaxed),
        );
        env.effects.store(0, Ordering::Relaxed);
        let mut times = Vec::new();
        for at in 0..60 {
            let mut changes = Changes::new();
            changes.associate(
                "cost/poke".parse()?,
                format!("doc:{}", (round * 60 + at) % 200).parse()?,
                Value::Boolean(true),
                Cardinality::One,
            );
            let began = Instant::now();
            branch
                .transaction()
                .assert(changes)
                .commit()
                .publish()
                .perform(&env)
                .await?;
            times.push(began.elapsed());
        }
        summary(
            &format!("round {round} commit firing an inductive rule over a derived read"),
            times,
            env.effects.load(Ordering::Relaxed),
        );
    }
    Ok(())
}
