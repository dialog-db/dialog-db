//! A rule that names no layer but reads two fields of one attribute in
//! one premise moves to a new entity. The release before this one gave
//! such a rule an identity that depended on how its fields were named;
//! this one reads them by what they bind. A replica on that release
//! holds the rule under the entity it gave it, where this release does
//! not look, until `Branch::upgrade_rules` stores it under its own.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Selector, Value};
use dialog_corpus::{Statement as _, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, Relation};
use futures_util::TryStreamExt as _;

use crate::Repository;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;

/// The entity `main` at `11a13275` stored the rule under.
const ENTITY_BEFORE: &str = "rule:8o28babUbUxfXrtPyusJ93JF35SXbJvtEaBAcWj18eBC";

/// The entity this release stores it under.
const ENTITY: &str = "rule:5uba3rKQvxednDzW9aipRmU6HMy4SY9fPZjujgsfBYCj";

/// The body `main` at `11a13275` stored.
const BODY_BEFORE: &str = "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3066617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3166617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a3622330a1613fa1646e616d65627e31622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a262617367656e746974793a6374686563702f6366646564756365a16477697468a1627e32a262617367656e746974793a63746865656c6f672f7866666f726d617404";

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

/// `this` names two things by `p/c`, each of which names `x` by `p/k`.
fn rule() -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let field = |the: &str| serde_json::json!({ "the": the, "as": "entity:" });
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": [
            {
                "assert": { "with": { "a": field("p/c"), "b": field("p/c") } },
                "where": { "this": var("this"), "a": var("y"), "b": var("z") }
            },
            {
                "assert": { "with": { "k": field("p/k") } },
                "where": { "this": var("y"), "k": var("x") }
            },
            {
                "assert": { "with": { "k": field("p/k") } },
                "where": { "this": var("z"), "k": var("x") }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The bodies stored under `rule`, from the branch loaded afresh.
async fn sources<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Value>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let selector: Selector<Constrained> = Selector::new().of(rule.clone()).the(source_attr());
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

/// The rule as the release before stored it lands on a branch: under
/// the entity that release gave it, which is not its identity here, so
/// nothing is stored under its identity. `upgrade_rules` moves it there,
/// in this release's body, and leaves nothing under the entity it moved
/// from; a second upgrade finds nothing.
async fn moved_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = rule()?;
    let before: Entity = ENTITY_BEFORE.parse()?;
    assert_eq!(rule.this(), ENTITY.parse::<Entity>()?, "its identity here");
    assert_ne!(rule.this(), before, "not the one it had");
    let body = unhex(BODY_BEFORE);
    assert_eq!(
        DeductiveRule::decode(&body)
            .map_err(anyhow::Error::msg)?
            .this(),
        rule.this(),
        "the earlier body is the same rule"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(source_attr()),
        of: before.clone(),
        is: Value::Bytes(body.clone()),
        cause: None,
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        sources(&repo, session, &before).await?,
        vec![Value::Bytes(body)]
    );
    assert!(
        sources(&repo, session, &rule.this()).await?.is_empty(),
        "nothing under its identity before the upgrade"
    );

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(before.clone(), rule.this())],
        "{upgraded:?}"
    );
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![Value::Bytes(rule.encode())],
        "under its identity, in this release's body"
    );
    assert!(
        sources(&repo, session, &before).await?.is_empty(),
        "nothing left under the entity it moved from"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_moves_a_rule_reading_two_fields_of_one_attribute_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    moved_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_moves_a_rule_reading_two_fields_of_one_attribute_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_a_rule_reading_two_fields_of_one_attribute_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    moved_scenario(&session, &peer).await
}
