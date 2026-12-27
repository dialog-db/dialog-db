//! A derived value stands as the newest fact the body of its rule read,
//! and of two that stand as one newer fact beside them the one drawn from
//! the newer is elected (`notes/attribute-heads.md`). Here the facts read
//! beside the values are the same for both, so the values' own facts decide.
//!
//! Each concept premise runs in a scope of its own and names its value as
//! every other does. What a scope hands out must not be read as the
//! standing of a variable another premise bound. The oracle is the order
//! the values were written in.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery, DeductiveRule, Relation,
};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

/// The orders the two values are written in: a tie falls to the value, so
/// one of them reads right by luck.
const ORDERS: [[&str; 2]; 2] = [["k1", "k2"], ["k2", "k1"]];

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of the derived `x/v` that keeps its newest value.
#[derive(Debug, Clone, Copy)]
enum Form {
    /// At the head's own cardinality, one.
    One,
    /// The last of a head under many, beside an optional field nothing is
    /// stored under.
    LastBesideOptional,
}

impl Form {
    const ALL: [Form; 2] = [Form::One, Form::LastBesideOptional];

    /// The cardinality of the head it reads.
    fn head(self) -> &'static str {
        match self {
            Form::One => "one",
            Form::LastBesideOptional => "many",
        }
    }

    fn read(self, this: Json) -> Result<ConceptQuery> {
        Ok(serde_json::from_value(match self {
            Form::One => json!({
                "assert": { "with": { "p": { "the": "x/v", "as": "text:" } } },
                "where": { "this": this, "p": var("p") }
            }),
            Form::LastBesideOptional => json!({
                "assert": { "with": {
                    "p": { "the": "x/v", "as": "text:", "cardinality": "many", "pick": "last" },
                    "q": { "the": "x/o", "as": "text:", "cardinality": "many", "optional": true }
                } },
                "where": { "this": this, "p": var("p"), "q": var("q") }
            }),
        })?)
    }
}

/// The rule concluding `to`, under `cardinality`, from `from`, whose value
/// it names `name`, beside a premise over the unrelated `beside`, listed
/// before the other when `first`.
fn rule(
    [from, to, beside]: [&str; 3],
    cardinality: &str,
    name: &str,
    first: bool,
) -> Result<DeductiveRule> {
    let premise = |the: &str, kind: &str, name: &str| {
        json!({
            "assert": { "with": { "s": { "the": the, "as": kind, "cardinality": "many" } } },
            "where": { "this": var("this"), "s": var(name) }
        })
    };
    let mut when = vec![
        premise(beside, "natural:", "z"),
        premise(from, "text:", name),
    ];
    if !first {
        when.reverse();
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { name: { "the": to, "as": "text:", "cardinality": cardinality } } },
        "when": when
    }))?;
    Ok(descriptor.compile()?)
}

/// Commit `the` of `entity` as `is`, beside what it holds.
async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: &Entity,
    (the, is): &(String, Value),
) -> Result<()> {
    let fact = AttributeStatement {
        the: Relation::from(CorpusRelation::try_from(the.clone())?),
        of: entity.clone(),
        is: is.clone(),
        cardinality: Some(Cardinality::Many),
    };
    let transaction = branch.transaction().assert(fact);
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// The values of `s/t1` in the order given, the unrelated `s/n1` to
/// `s/n<count>` written before the one at `at`, or last.
fn facts(values: [&str; 2], at: usize, count: usize) -> Vec<(String, Value)> {
    let mut facts: Vec<(String, Value)> = values
        .iter()
        .map(|value| ("s/t1".to_string(), Value::String(value.to_string())))
        .collect();
    let unrelated = (1..=count).map(|n| (format!("s/n{n}"), Value::from(1u128)));
    facts.splice(at..at, unrelated);
    facts
}

fn values(rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    Ok(rows
        .iter()
        .map(|row| row.get::<String>("p"))
        .collect::<Result<_, _>>()?)
}

/// Both forms, with the entity given and left free, the rule laid over the
/// read and installed, and either premise listed first.
async fn reads_the_newest<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for form in Form::ALL {
        for [older, newer] in ORDERS {
            for (at, first) in (0..3).flat_map(|at| [(at, false), (at, true)]) {
                let repo = test_repo(session, peer).await;
                let branch = repo.branch("main").open().perform(session).await?;
                let entity = Entity::new()?;
                for fact in facts([older, newer], at, 1) {
                    write(&branch, session, &entity, &fact).await?;
                }
                let rule = rule(["s/t1", "x/v", "s/n1"], form.head(), "p", first)?;
                for installed in [false, true] {
                    if installed {
                        let transaction = branch.transaction().assert(rule.clone());
                        transaction.commit().publish().perform(session).await?;
                    }
                    for this in [var("this"), json!(Value::Entity(entity.clone()))] {
                        let layer = match installed {
                            true => branch.query(),
                            false => branch.query().with(rule.clone()),
                        };
                        let query = form.read(this.clone())?;
                        let rows = layer.select(query).perform(session).try_vec().await?;
                        assert_eq!(
                            values(&rows)?,
                            [newer],
                            "{form:?}, {older} then {newer}, unrelated at {at}, listed first \
                             {first}, installed {installed}, this {this}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_newest_derived_value_beside_an_unrelated_premise() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reads_the_newest(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_newest_derived_value_beside_an_unrelated_premise_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reads_the_newest(&session, &peer).await
}

/// A value two and three rules pass on, each naming it otherwise and
/// reading an unrelated fact beside it, is elected by the fact it began as
/// where the facts beside it are the same.
async fn passes_a_standing_on<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let hops = [
        ("s/t1", "x/a", "u"),
        ("x/a", "x/b", "s"),
        ("x/b", "x/v", "is"),
    ];
    for depth in [2, 3] {
        for [older, newer] in ORDERS {
            for at in 0..3 {
                let repo = test_repo(session, peer).await;
                let branch = repo.branch("main").open().perform(session).await?;
                let entity = Entity::new()?;
                for fact in facts([older, newer], at, depth) {
                    write(&branch, session, &entity, &fact).await?;
                }
                for between in ["many", "one"] {
                    let mut layer = branch.query();
                    for (n, (from, to, name)) in hops.into_iter().take(depth).enumerate() {
                        let last = n + 1 == depth;
                        let (to, cardinality) = if last { ("x/v", "one") } else { (to, between) };
                        let beside = format!("s/n{}", n + 1);
                        layer = layer.with(rule([from, to, &beside], cardinality, name, false)?);
                    }
                    let query = Form::One.read(var("this"))?;
                    let rows = layer.select(query).perform(session).try_vec().await?;
                    assert_eq!(
                        values(&rows)?,
                        [newer],
                        "{depth} rules, {older} then {newer}, unrelated at {at}, {between} between"
                    );
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_passes_the_standing_of_a_value_through_scopes() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    passes_a_standing_on(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_passes_the_standing_of_a_value_through_scopes_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    passes_a_standing_on(&session, &peer).await
}

/// A subscription to either form answers what a fresh read does after
/// every write, and the newest value after the last.
async fn keeps_the_newest<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for form in Form::ALL {
        for [older, newer] in ORDERS {
            for at in 0..3 {
                let repo = test_repo(session, peer).await;
                let branch = repo.branch("main").open().perform(session).await?;
                let entity = Entity::new()?;
                let rule = rule(["s/t1", "x/v", "s/n1"], form.head(), "p", false)?;
                let transaction = branch.transaction().assert(rule);
                transaction.commit().publish().perform(session).await?;

                let mut subscription = branch.subscribe(form.read(var("this"))?);
                subscription.poll(session).await?;
                let context = format!("{form:?}, {older} then {newer}, unrelated at {at}");
                for fact in facts([older, newer], at, 1) {
                    write(&branch, session, &entity, &fact).await?;
                    subscription.poll(session).await?;
                    let query = form.read(var("this"))?;
                    let fresh = branch
                        .query()
                        .select(query)
                        .perform(session)
                        .try_vec()
                        .await?;
                    assert_eq!(
                        values(subscription.results())?,
                        values(&fresh)?,
                        "{context}, after {fact:?}"
                    );
                }
                assert_eq!(values(subscription.results())?, [newer], "{context}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_newest_derived_value_in_a_subscription() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    keeps_the_newest(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_newest_derived_value_in_a_subscription_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    keeps_the_newest(&session, &peer).await
}
