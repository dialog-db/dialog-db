//! A rule that writes one value under a name and may find several for one
//! entity is refused where a text says it. One that is stored already, moved
//! from 0.5 or pulled from a peer, is kept and fires as it says, and
//! `dialog.rule/warning` tells of it. No other answer changes.
//!
//! Run on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Selector, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{Cardinality, InductiveRule, Parameters, Term};
use futures_util::TryStreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, Download, Subscription};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// [`met`] as 0.5.0 stores it, in the format and the names of its variables
/// that the bodies captured in `upgrade_keyed_tests` have.
const MET_BEFORE: &str = "a26472756c65a2647768656e82a2657768657265a2622330a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a362617367656e746974793a637468656a646f632f667269656e64647069636b64616c6c3aa2657768657265a2622330a1613fa1646e616d65627e316474686973a1613fa1646e616d65627e3066617373657274a16477697468a1622330a262617365746578743a6374686568646f632f6e616d656761737365727421a16477697468a1627e31a262617365746578743a6374686567646f632f6d657466666f726d617403";

/// The entity it stood under, not its identity here.
const BEFORE: &str = "rule:11111111111111111111111111111111";

/// Whoever has a friend met the friend's name: `doc/met`, one value, from
/// each of the friends.
fn met() -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let friend = json!({ "the": "doc/friend", "as": "entity:", "cardinality": "many" });
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "name": { "the": "doc/met", "as": "text:" } } },
        "when": [
            {
                "assert": { "with": { "friend": friend } },
                "where": { "this": var("this"), "friend": var("friend") }
            },
            {
                "assert": { "with": { "name": { "the": "doc/name", "as": "text:" } } },
                "where": { "this": var("friend"), "name": var("name") }
            }
        ]
    }))?)
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

fn entity(is: &str) -> Result<Value> {
    Ok(Value::Entity(is.parse()?))
}

/// The values stored of `the` of `of`, sorted.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
) -> Result<Vec<Value>> {
    let facts = Selector::new().of(of.parse()?).the(the.parse()?);
    let facts = branch.claims().select(facts).to_owned().perform(session);
    let facts: Vec<_> = facts.await?.try_collect().await?;
    let mut held: Vec<Value> = facts.into_iter().map(|fact| fact.is).collect();
    held.sort_by_key(|is| format!("{is:?}"));
    Ok(held)
}

/// What is said of each rule: a read of `the`, one text of an entity.
fn told_by(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let predicate = json!({ "with": { "text": { "the": the, "as": "text:" } } });
    Ok(ConceptQuery {
        predicate: serde_json::from_value(predicate)?,
        terms,
    })
}

async fn told<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(Entity, String)>> {
    let query = branch.query();
    let rows = query.select(told_by(the)?).perform(session);
    (rows.try_vec().await?.iter())
        .map(|row| Ok((row.entity().clone(), row.get::<String>("text")?)))
        .collect()
}

/// Ann gets two friends at once, whose names the rule writes at once.
async fn befriends<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<()> {
    let mut changes = Changes::new();
    for (the, of, is, held) in [
        ("doc/name", "id:bob", text("Bob"), Cardinality::One),
        ("doc/name", "id:cat", text("Cat"), Cardinality::One),
        ("doc/friend", "id:ann", entity("id:bob")?, Cardinality::Many),
        ("doc/friend", "id:ann", entity("id:cat")?, Cardinality::Many),
    ] {
        changes.associate(the.parse()?, of.parse()?, is, held);
    }
    let commit = branch.transaction().assert(changes).commit().publish();
    commit.perform(session).await?;
    Ok(())
}

/// Says that `branch` holds [`met`], which fires and is told of, once.
async fn runs<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    warnings: &mut Subscription<ConceptQuery>,
) -> Result<()> {
    let rule = met()?;
    befriends(branch, session).await?;
    assert_eq!(
        stored(branch, session, "doc/met", "id:ann").await?,
        [text("Bob"), text("Cat")],
        "it writes each, as it says"
    );
    assert_eq!(
        stored(branch, session, "doc/name", "id:bob").await?,
        [text("Bob")],
        "what stands beside is as it was"
    );
    let why = "several-written: doc/met is written as one value, and this rule may find several \
               for one entity, so those beyond the last stay stored";
    let expected = [(rule.this(), why.to_string())];
    assert_eq!(
        told(branch, session, "dialog.rule/warning").await?,
        expected
    );
    warnings.poll(session).await?;
    let followed: Vec<Entity> = (warnings.results().iter())
        .map(|row| row.entity().clone())
        .collect();
    assert_eq!(followed, [rule.this()], "a subscription follows");
    for set_aside in [
        "dialog.rule/invalid",
        "dialog.rule/error",
        "dialog.rule/quarantined",
    ] {
        assert_eq!(told(branch, session, set_aside).await?, [], "{set_aside}");
    }
    Ok(())
}

async fn moved_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let body = (0..MET_BEFORE.len())
        .step_by(2)
        .map(|at| Ok(u8::from_str_radix(&MET_BEFORE[at..at + 2], 16)?))
        .collect::<Result<Vec<u8>>>()?;
    let mut changes = Changes::new();
    changes.associate(
        source_attr(),
        BEFORE.parse()?,
        Value::Bytes(body),
        Cardinality::Many,
    );
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    let mut warnings = branch.subscribe(told_by("dialog.rule/warning")?);
    let moved = branch.migrate().perform(session).await?.rules;
    branch.refresh(session).await?;
    assert_eq!(
        moved.reinstalled,
        [(BEFORE.parse::<Entity>()?, met()?.this())],
        "it is moved, and not left"
    );
    runs(&branch, session, &mut warnings).await
}

async fn pulled_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&met()?).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    let mut warnings = local.subscribe(told_by("dialog.rule/warning")?);
    warnings.poll(session).await?;
    assert!(warnings.results().is_empty(), "nothing to tell of yet");
    let pull = local.pull(Download::MinimalRanges).from(&remote);
    pull.perform(session).await?;
    let local = repo.branch("main").open().perform(session).await?;
    runs(&local, session, &mut warnings).await
}

#[dialog_common::test]
async fn it_moves_a_rule_from_0_5_that_writes_several_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    moved_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_a_rule_from_0_5_that_writes_several_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    moved_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_runs_a_peers_rule_that_writes_several_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    pulled_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_runs_a_peers_rule_that_writes_several_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    pulled_scenario(&session, &peer).await
}
