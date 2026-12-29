//! Bodies beside a rule's own are judged once, however many there are.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::*;
use crate::repository::branch::rule_field_identity_tests::in_two_bodies;
use crate::rules::error::{Hydrated, RuleError, judge, judge_laid, judged, stored};
use crate::rules::{Judged, RuleCache, own_body};

/// More than the refusals a rule cache remembers.
const MANY: usize = 100;

/// `many` bodies of other rules that are read before `own`, so that each is
/// judged to find it.
fn before(own: &Value, many: usize) -> Result<Vec<Value>> {
    let own = own.to_bytes();
    let mut bodies = Vec::new();
    for n in 0..40 * many {
        let body = deducing(&format!("a{n}/name"), &format!("a{n}.of/name"))?.stored();
        if body.to_bytes() < own {
            bodies.push(body);
        }
        if bodies.len() == many {
            return Ok(bodies);
        }
    }
    anyhow::bail!("{} bodies are read before the rule's own", bodies.len())
}

/// Stores `beside` under `rule`, as a peer's data arrives.
async fn arrive_all<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
    beside: Vec<Value>,
) -> Result<()> {
    let mut changes = Changes::new();
    for body in beside {
        changes.associate(source_attr(), rule.clone(), body, Cardinality::Many);
    }
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn judges_many_once<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let rule = deducing("greeting/name", "person/name")?;
    let effect = inducing("seen/name", "person/name")?;
    branch
        .transaction()
        .assert(rule.clone())
        .assert(effect.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    let of_rule = before(&rule.stored(), MANY)?;
    let of_effect = before(&effect.stored(), MANY)?;
    arrive_all(&branch, session, &rule.this(), of_rule).await?;
    arrive_all(&branch, session, &effect.this(), of_effect).await?;

    judged::take();
    person(&branch, session, "Ada").await?;
    assert_eq!(read(&branch, session, "greeting/name").await?, ["Ada"]);
    assert_eq!(read(&branch, session, "seen/name").await?, ["Ada"]);
    assert_eq!(judged::take(), 2 * MANY, "each is judged, once");

    assert_eq!(read(&branch, session, "greeting/name").await?, ["Ada"]);
    assert_eq!(judged::take(), 0, "a repeated select judges none again");
    person(&branch, session, "Bea").await?;
    assert_eq!(judged::take(), 0, "nor does a commit the effect watches");
    assert_eq!(read(&branch, session, "seen/name").await?, ["Ada", "Bea"]);
    assert_eq!(
        read(&branch, session, "greeting/name").await?,
        ["Ada", "Bea"]
    );
    assert_eq!(judged::take(), 0, "nor a select over the new head");

    // Saving the effect again asks whether it was in force already.
    let again = branch.transaction().assert(effect.clone());
    again.commit().publish().perform(session).await?;
    let judged = judged::take();
    assert!(
        judged <= 1,
        "its own body at most, as it is saved: {judged}"
    );
    Ok(())
}

/// A repeated select of what a rule concludes, and a commit an effect
/// watches, judge no body again that stands beside the rule's or the
/// effect's own, where more stand there than a cache keeps refusals.
#[dialog_common::test]
async fn it_judges_many_bodies_once() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    judges_many_once(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// the web run of `it_judges_many_bodies_once` pins the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_judges_many_bodies_once_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    judges_many_once(&session, &peer).await
}

/// The rule a body is, by its entity and its body, or why it is none.
fn said(judged: Option<Judged>) -> Option<Result<(Entity, Value), RuleError>> {
    judged.map(|judged| {
        judged.map(|rule| match rule {
            Hydrated::Deductive(rule) => (rule.this(), rule.stored()),
            Hydrated::Inductive(rule) => (rule.this(), rule.stored()),
            Hydrated::Syntax(rule) => (rule.entity().clone(), rule.value().clone()),
        })
    })
}

/// What a cache says of an entity's bodies, the first time and from what it
/// remembers, is what judging each says, in whatever order they come: with
/// the rule's own body among them, once or as two releases wrote it, and
/// without.
#[dialog_common::test]
fn it_remembers_what_judging_each_says() -> Result<()> {
    let (rule, [earlier, own]) = in_two_bodies()?;
    assert_ne!(earlier, own);
    let others = [
        another(Other::Garbage, 0)?,
        another(Other::Garbage, 31)?,
        another(Other::Rule, 3)?,
        another(Other::Newer, 1)?,
        own,
        earlier,
    ];
    let cache = RuleCache::default();
    for held in [true, false] {
        for picked in 0..1usize << others.len() {
            let mut bodies: Vec<Value> = (others.iter().enumerate())
                .filter(|(at, _)| picked & (1 << at) != 0)
                .map(|(_, body)| body.clone())
                .collect();
            let expected = own_body(bodies.clone(), |body| match held {
                true => stored(judge(&rule, body)),
                false => judge_laid(&rule, body),
            });
            for _ in 0..2 {
                let found = cache.own(&rule, bodies.clone(), held);
                assert_eq!(said(found), said(expected.clone()), "{picked:b}");
                bodies.reverse();
            }
        }
    }
    Ok(())
}
