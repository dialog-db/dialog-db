//! `Branch::upgrade_rules` moves rules and fires none of them for being
//! moved (#1676). A rule an earlier release stored fired there over what
//! was stored then; fired again by its move, it would write its own value
//! over one a person wrote since, withdraw what a person put back, or
//! count twice. What the rule has not met, a fact that arrived since this
//! replica last ran its rules, still fires it, once.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Selector, Value, selector::Constrained,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::InductiveRule;
use dialog_query::rule::canonical::Label;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;

/// The entity an earlier release stored a rule under: not its identity
/// here, so the rule is inert until the upgrade moves it.
const BEFORE: &str = "rule:11111111111111111111111111111111";

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, kind: &str, field: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { field: { "the": the, "as": kind } } },
        "where": { "this": var("this"), field: var(is) }
    })
}

/// Labels whoever has a name with it.
fn labels() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/name", "text:", "name", "label")]
    }))?)
}

/// Withdraws the nick of whoever has a name.
fn forgets() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "nick": { "the": "user/nick", "as": "text:" } } },
        "when": [
            read("user/name", "text:", "name", "name"),
            read("user/nick", "text:", "nick", "nick")
        ]
    }))?)
}

/// Adds one to the visits of whoever has a name, once for each name
/// written.
fn counts() -> Result<InductiveRule> {
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "visits": { "the": "user/visits", "as": "natural:" } } },
        "when": [
            read("user/name", "text:", "name", "name"),
            read("user/visits", "natural:", "visits", "before"),
            {
                "assert": "math/sum",
                "where": { "of": var("before"), "with": { "natural:": 1 }, "is": var("visits") }
            }
        ]
    }))?;
    Ok(rule.labeled(Label {
        name: Some("app/visits".into()),
        trigger: Some("user/name".into()),
    })?)
}

/// `facts`, as another replica wrote them: no rule fires for them until a
/// commit here.
async fn arrived<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: &[(&str, &str, Value)],
) -> Result<()> {
    let changes = facts
        .iter()
        .map(|(the, of, is)| {
            Ok(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: of.parse()?,
                    is: is.clone(),
                },
                Cardinality::One,
            ))
        })
        .collect::<Result<Changes>>()?;
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Stores `rule` as an earlier release did, beside `facts`.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &InductiveRule,
    facts: &[(&str, &str, Value)],
) -> Result<()> {
    let source = source_attr().to_string();
    let mut all = vec![(source.as_str(), BEFORE, Value::Bytes(rule.encode()))];
    all.extend(facts.iter().cloned());
    arrived(branch, session, &all).await
}

/// Writes one fact no rule reads, as any commit here would.
async fn commits<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    note: &str,
) -> Result<()> {
    branch
        .transaction()
        .assert(
            dialog_query::the!("plain/note")
                .of("id:note".parse::<Entity>()?)
                .is(note.to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn values<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
) -> Result<Vec<Value>> {
    let selector: Selector<Constrained> = Selector::new().of(of.parse()?).the(the.parse()?);
    let facts: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

async fn upgrades<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &InductiveRule,
) -> Result<()> {
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(BEFORE.parse()?, rule.this())],
        "{upgraded:?}"
    );
    branch.refresh(session).await?;
    Ok(())
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

fn natural(is: u128) -> Value {
    Value::UnsignedInt(is)
}

/// What a person wrote after the rule fired stands: a label edited, a
/// nick put back, a count that already counted the name.
async fn moved_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, is) in [
        (labels()?, "out/label", text("Edited")),
        (forgets()?, "user/nick", text("back")),
        (counts()?, "user/visits", natural(1)),
    ] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let facts = [
            ("user/name", "id:ann", text("Ann")),
            (the, "id:ann", is.clone()),
        ];
        stored(&branch, session, &rule, &facts).await?;
        // The replica has run its rules over all of it.
        commits(&branch, session, "before").await?;

        upgrades(&branch, session, &rule).await?;
        assert_eq!(
            values(&branch, session, the, "id:ann").await?,
            vec![is.clone()],
            "{the}: the upgrade leaves it"
        );
        commits(&branch, session, "after").await?;
        assert_eq!(
            values(&branch, session, the, "id:ann").await?,
            vec![is],
            "{the}: and so does the commit after it"
        );
    }
    Ok(())
}

/// A name that arrived since this replica last ran its rules is met by
/// the moved rule, once; the name it had met is not met again.
async fn arrived_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (rule, the, held, fired) in [
        (labels()?, "out/label", text("Edited"), vec![text("Bob")]),
        (forgets()?, "user/nick", text("back"), vec![]),
        (counts()?, "user/visits", natural(1), vec![natural(2)]),
    ] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let facts = [
            ("user/name", "id:ann", text("Ann")),
            (the, "id:ann", held.clone()),
        ];
        stored(&branch, session, &rule, &facts).await?;
        commits(&branch, session, "before").await?;
        let late = [
            ("user/name", "id:bob", text("Bob")),
            (the, "id:bob", held.clone()),
        ];
        arrived(&branch, session, &late).await?;

        upgrades(&branch, session, &rule).await?;
        for after in ["the upgrade", "the commit after it"] {
            assert_eq!(
                values(&branch, session, the, "id:bob").await?,
                fired,
                "{the}: the name that arrived fired the rule once, after {after}"
            );
            assert_eq!(
                values(&branch, session, the, "id:ann").await?,
                vec![held.clone()],
                "{the}: the name it had met did not, after {after}"
            );
            commits(&branch, session, after).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_fires_no_rule_for_moving_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    moved_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_for_moving_it_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_for_moving_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    moved_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fires_a_moved_rule_for_what_arrived_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    arrived_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_moved_rule_for_what_arrived_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_moved_rule_for_what_arrived_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    arrived_scenario(&session, &peer).await
}
