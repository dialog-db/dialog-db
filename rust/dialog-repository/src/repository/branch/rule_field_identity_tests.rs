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
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_corpus::{Statement as _, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, Parameters, Relation, Term};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, Repository};

/// The entity `main` at `11a13275` stored the rule under.
const ENTITY_BEFORE: &str = "rule:8o28babUbUxfXrtPyusJ93JF35SXbJvtEaBAcWj18eBC";

/// The entity this release stores it under: its head hashed as the set
/// of writes it makes. (Spelled with its head as a concept, as #974
/// spelled it, it was `rule:5uba3rKQvxednDzW9aipRmU6HMy4SY9fPZjujgsfBYCj`.)
const ENTITY: &str = "rule:2HGEEs1nBSq5zRPdB4f4gpNVn9ibKuN57aaoHiKepz3T";

/// The body `main` at `11a13275` stored.
const BODY_BEFORE: &str = "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3066617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a2622330a1613fa1646e616d65627e326474686973a1613fa1646e616d65627e3166617373657274a16477697468a1622330a262617367656e746974793a6374686563702f6ba2657768657265a3622330a1613fa1646e616d65627e31622331a1613fa1646e616d65627e306474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a262617367656e746974793a6374686563702f63622331a262617367656e746974793a6374686563702f6366646564756365a16477697468a1627e32a262617367656e746974793a63746865656c6f672f7866666f726d617404";

/// Sorts before the rule's identity.
const FIRST: &str = "rule:11111111111111111111111111111111";

/// Sorts after it.
const LAST: &str = "rule:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

fn relation(the: &str) -> Result<Relation> {
    Ok(Relation::from(the.parse::<CorpusRelation>()?))
}

/// `this` names two things by `p/c`, each of which names `x` by `p/k`.
fn rule() -> Result<DeductiveRule> {
    rule_reading(None)
}

/// The rule, its field `a` read in `layer`, or in any layer with none.
fn rule_reading(layer: Option<&str>) -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let field = |the: &str| serde_json::json!({ "the": the, "as": "entity:" });
    let mut a = field("p/c");
    if let Some(layer) = layer {
        a["in"] = layer.into();
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "x": { "the": "log/x", "as": "entity:" } } },
        "when": [
            {
                "assert": { "with": { "a": a, "b": field("p/c") } },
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

/// Every `dialog.rule/*` fact `branch` holds of `rule`, as its relation
/// and value, in one order.
async fn rule_facts<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<(String, Value)>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().of(rule.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    let mut facts: Vec<(String, Value)> = facts
        .into_iter()
        .filter(|fact| fact.the.as_str().starts_with("dialog.rule/"))
        .map(|fact| (fact.the.as_str().to_string(), fact.is))
        .collect();
    facts.sort_by_key(|fact| format!("{fact:?}"));
    Ok(facts)
}

/// The `dialog.rule/*` facts installing `rule` writes, read from a
/// branch of `repo` of its own.
async fn installed<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(String, Value)>> {
    let name = format!("installed-{}", rule.this().to_string().replace(':', "-"));
    let scratch = repo.branch(name.as_str()).open().perform(session).await?;
    scratch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    rule_facts(&scratch, session, &rule.this()).await
}

/// Lands on `branch`, under `entity`, every fact installing `rule`
/// writes, as a release that gave the rule `entity` stored it.
async fn stored_under<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
    entity: &Entity,
) -> Result<()> {
    let mut changes = Changes::new();
    for (the, is) in installed(repo, session, rule).await? {
        AttributeStatement {
            the: relation(&the)?,
            of: entity.clone(),
            is,
            cause: None,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Commits a thing that names one thing by `p/c`, which names `x` by
/// `p/k`, and answers the thing and `x`.
async fn seed<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<(Entity, Entity)> {
    let (this, between, x) = (Entity::new()?, Entity::new()?, Entity::new()?);
    let claim = |the: &str, of: &Entity, is: &Entity| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: relation(the)?,
            of: of.clone(),
            is: Value::Entity(is.clone()),
            cause: None,
            cardinality: Some(Cardinality::Many),
        })
    };
    branch
        .transaction()
        .assert(claim("p/c", &this, &between)?)
        .assert(claim("p/k", &between, &x)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok((this, x))
}

/// What `x` the rule's conclusion holds for each thing, from the branch
/// loaded afresh.
async fn derived<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(Entity, Value)>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("x")?.clone())))
        .collect();
    rows.sort_by_key(|row| format!("{row:?}"));
    Ok(rows)
}

/// The rule as the release before stored it lands on a branch: under
/// the entity that release gave it, which is not its identity here, so
/// nothing is stored under its identity. `upgrade_rules` moves it there,
/// in this release's body, with every index installing it writes, and
/// leaves nothing under the entity it moved from; the rule fires, and a
/// second upgrade finds nothing.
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
    let loaded = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&loaded, session, &rule.this()).await?,
        installed(&repo, session, &rule).await?,
        "its body and every index under its identity"
    );
    assert!(
        rule_facts(&loaded, session, &before).await?.is_empty(),
        "no rule fact left under the entity it moved from"
    );
    let (this, x) = seed(&branch, session).await?;
    assert_eq!(
        derived(&repo, session, &rule).await?,
        vec![(this, Value::Entity(x))],
        "it fires"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// An entity that holds only bodies that move away is the identity of
/// another body stored elsewhere: the rule that reads `a` in `control:`
/// is stored, with its indexes, under the identity of the rule that
/// reads it in any layer, which is stored under `elsewhere`. The
/// upgrade withdraws the first rule's facts from that entity and
/// installs the second there; the two conclude alike, so some of their
/// indexes are the same facts, and the upgrade leaves them there
/// whichever entity it reaches first. The rule fires, each rule's facts
/// are under its own identity and nothing under `elsewhere`, and a
/// second upgrade finds nothing.
async fn crossed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    elsewhere: &str,
) -> Result<()> {
    let any = rule()?;
    let control = rule_reading(Some("control:"))?;
    let elsewhere: Entity = elsewhere.parse()?;
    assert_ne!(control.this(), any.this(), "two rules");
    assert_eq!(
        control.conclusion().this(),
        any.conclusion().this(),
        "that conclude alike"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    stored_under(&repo, &branch, session, &control, &any.this()).await?;
    stored_under(&repo, &branch, session, &any, &elsewhere).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    let mut reinstalled = upgraded.reinstalled.clone();
    reinstalled.sort_by_key(|pair| format!("{pair:?}"));
    let mut expected = vec![
        (any.this(), control.this()),
        (elsewhere.clone(), any.this()),
    ];
    expected.sort_by_key(|pair| format!("{pair:?}"));
    assert_eq!(reinstalled, expected, "{upgraded:?}");

    let loaded = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&loaded, session, &any.this()).await?,
        installed(&repo, session, &any).await?,
        "the rule of any layer, with every index, under its identity"
    );
    assert_eq!(
        rule_facts(&loaded, session, &control.this()).await?,
        installed(&repo, session, &control).await?,
        "the control reader, with every index, under its identity"
    );
    assert!(
        rule_facts(&loaded, session, &elsewhere).await?.is_empty(),
        "nothing left where the rule of any layer was"
    );
    let (this, x) = seed(&branch, session).await?;
    assert_eq!(
        derived(&repo, session, &any).await?,
        vec![(this, Value::Entity(x))],
        "it fires"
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

#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_first_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    crossed_scenario(&session, &peer, FIRST).await
}

#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_last_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    crossed_scenario(&session, &peer, LAST).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_first_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_first_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    crossed_scenario(&session, &peer, FIRST).await
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_last_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_indexes_of_a_rule_moved_onto_an_entity_reached_last_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    crossed_scenario(&session, &peer, LAST).await
}
