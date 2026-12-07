//! A rule's head is a set of writes: an inductive rule asserts some facts
//! and retracts others from one match, each about the entity it names.
//!
//! The toggle written with an explicit retraction and an assertion is one
//! stored rule; a command flips the item once and leaves one claim. A
//! match that retracts and asserts one fact leaves it standing. A rule
//! writing about two entities from one match writes both, in one commit.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::statement::{induces_attr, on_entity};
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, ConceptDescriptor, DeductiveRule, InductiveRule, Parameters,
    Relation, Term,
};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::rules::source_attr;

const DONE: &str = "demo.grocery/done";
const TOGGLE: &str = "demo.grocery.toggle/item";

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A command premise: the command's `field` names `variable`, read in
/// `control:`, where a dispatched claim lands.
fn command_premise(fields: &[(&str, &str, &str)]) -> Json {
    let mut with = serde_json::Map::new();
    let mut bindings = serde_json::Map::new();
    bindings.insert("this".into(), json!({ "?": {} }));
    for (field, the, bound) in fields {
        with.insert(
            (*field).into(),
            json!({ "the": the, "as": "entity:", "in": "control:" }),
        );
        bindings.insert((*field).into(), variable(bound));
    }
    json!({ "assert": { "with": with }, "where": bindings })
}

/// A write of `the` about `of`, holding `is`.
fn write(the: &str, kind: &str, cardinality: &str, of: Json, is: Json) -> Json {
    json!({
        "attribute": { "the": the, "as": kind, "cardinality": cardinality },
        "of": of,
        "is": is
    })
}

/// The rule `induce` spells: its `when` and `unless` beside its
/// `assert` and `retract`, which are stored apart from them, under
/// `induce`.
fn induce(mut induce: Json) -> Result<InductiveRule> {
    let mut body = serde_json::Map::new();
    for key in ["when", "unless"] {
        if let Some(premises) = induce.as_object_mut().and_then(|head| head.remove(key)) {
            body.insert(key.into(), premises);
        }
    }
    body.insert("induce".into(), induce);
    let descriptor: InduceDescriptor = serde_json::from_value(Json::Object(body))?;
    Ok(descriptor.compile()?)
}

/// The toggle with an explicit retraction: a command naming an item
/// retracts the `done` the item holds and asserts it negated. `done` is
/// written under cardinality many, so nothing but the retraction removes
/// the claim the command flips.
fn toggle() -> Result<InductiveRule> {
    induce(json!({
        "when": [
            command_premise(&[("item", TOGGLE, "item")]),
            {
                "assert": { "with": { "done": { "the": DONE, "as": "boolean:" } } },
                "where": { "this": variable("item"), "done": variable("done") }
            },
            {
                "assert": "boolean/not",
                "where": { "value": variable("done"), "is": variable("flipped") }
            }
        ],
        "retract": [write(DONE, "boolean:", "many", variable("item"), variable("done"))],
        "assert": [write(DONE, "boolean:", "many", variable("item"), variable("flipped"))]
    }))
}

/// A claim of `the` about `of`.
fn claim(the: &str, of: &Entity, is: Value, cardinality: Cardinality) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: of.clone(),
        is,
        cause: None,
        cardinality: Some(cardinality),
    }
}

/// A command whose `field`s name the entities given, under a command
/// entity of its own.
fn command(fields: &[(&str, &Entity)]) -> Result<Vec<AttributeStatement>> {
    let this = Entity::new()?;
    Ok(fields
        .iter()
        .map(|(the, entity)| {
            claim(
                the,
                &this,
                Value::Entity((*entity).clone()),
                Cardinality::One,
            )
        })
        .collect())
}

/// The claims of `the` about `of` the branch holds.
async fn claims_of<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &Entity,
) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(the.parse()?).of(of.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// The claims of `the` about `of`, as `rule_facts` filters a rule's.
async fn rule_facts<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Fact>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().of(rule.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts
        .into_iter()
        .filter(|fact| fact.the.as_str().starts_with("dialog.rule/"))
        .collect())
}

/// Commits `rule` on `branch`.
async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &InductiveRule,
) -> Result<()> {
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// Dispatches `claims`, a command, in a commit of its own.
async fn dispatch<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: Vec<AttributeStatement>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for claim in claims {
        transaction = transaction.dispatch(claim);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// The toggle is one rule: one identity, one body, an `induces` entry for
/// the one relation it writes. Each command flips the item once and
/// leaves it one claim, which only the toggle's retraction can do under
/// cardinality many.
async fn toggle_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = toggle()?;
    assert_eq!(rule.polarity(), None, "it asserts and retracts");
    assert_eq!(rule.writes().len(), 2);
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    install(&branch, session, &rule).await?;

    let facts = rule_facts(&branch, session, &rule.this()).await?;
    let sources: Vec<&Fact> = facts
        .iter()
        .filter(|fact| fact.the == source_attr())
        .collect();
    assert_eq!(sources.len(), 1, "one body: {facts:?}");
    assert_eq!(sources[0].is, Value::Bytes(rule.encode()));
    let induces: Vec<&Value> = facts
        .iter()
        .filter(|fact| fact.the == induces_attr())
        .map(|fact| &fact.is)
        .collect();
    let done = on_entity(&DONE.parse()?).expect("an on: entity");
    assert_eq!(induces, vec![&Value::Entity(done)]);

    let item = Entity::new()?;
    branch
        .transaction()
        .assert(claim(DONE, &item, Value::Boolean(false), Cardinality::Many))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut held = Vec::new();
    for _ in 0..3 {
        dispatch(&branch, session, command(&[(TOGGLE, &item)])?).await?;
        held.push(claims_of(&branch, session, DONE, &item).await?);
    }
    assert_eq!(
        held,
        [
            vec![Value::Boolean(true)],
            vec![Value::Boolean(false)],
            vec![Value::Boolean(true)]
        ],
        "each command flips the item once, and leaves one claim"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_stores_a_toggle_that_retracts_and_asserts_as_one_rule_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    toggle_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_stores_a_toggle_that_retracts_and_asserts_as_one_rule_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_a_toggle_that_retracts_and_asserts_as_one_rule_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    toggle_scenario(&session, &peer).await
}

const TOUCH: &str = "probe.touch/target";
const FLAG: &str = "probe/flag";

/// A rule that, on a command naming an entity, retracts its flag `true`
/// and asserts it `true`, in one match.
fn retract_and_assert() -> Result<InductiveRule> {
    induce(json!({
        "when": [command_premise(&[("target", TOUCH, "target")])],
        "retract": [write(FLAG, "boolean:", "many", variable("target"), json!(true))],
        "assert": [write(FLAG, "boolean:", "many", variable("target"), json!(true))]
    }))
}

/// A match that retracts and asserts one fact writes the retraction
/// first, so the assertion stands: an entity holding the fact keeps it,
/// one claim, and an entity holding none gets it.
async fn retract_and_assert_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = retract_and_assert()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    install(&branch, session, &rule).await?;
    let held = Entity::new()?;
    let bare = Entity::new()?;
    branch
        .transaction()
        .assert(claim(FLAG, &held, Value::Boolean(true), Cardinality::Many))
        .commit()
        .publish()
        .perform(session)
        .await?;
    dispatch(&branch, session, command(&[(TOUCH, &held)])?).await?;
    dispatch(&branch, session, command(&[(TOUCH, &bare)])?).await?;
    assert_eq!(
        claims_of(&branch, session, FLAG, &held).await?,
        vec![Value::Boolean(true)],
        "the fact held stands"
    );
    assert_eq!(
        claims_of(&branch, session, FLAG, &bare).await?,
        vec![Value::Boolean(true)],
        "the fact not held is asserted"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_fact_one_match_retracts_and_asserts_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    retract_and_assert_scenario(&session, &peer).await
}

/// Native only: see
/// `it_keeps_a_fact_one_match_retracts_and_asserts_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_fact_one_match_retracts_and_asserts_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    retract_and_assert_scenario(&session, &peer).await
}

const LINK_FROM: &str = "probe.link/from";
const LINK_TO: &str = "probe.link/to";
const PEER: &str = "probe/peer";

/// A rule that, on a command naming two entities, writes each the other
/// as its peer: two writes about two entities from one match.
fn linker() -> Result<InductiveRule> {
    induce(json!({
        "when": [command_premise(&[("from", LINK_FROM, "a"), ("to", LINK_TO, "b")])],
        "assert": [
            write(PEER, "entity:", "many", variable("a"), variable("b")),
            write(PEER, "entity:", "many", variable("b"), variable("a"))
        ]
    }))
}

/// The linker is one rule, and one command writes both entities.
async fn linker_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = linker()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    install(&branch, session, &rule).await?;
    let sources = rule_facts(&branch, session, &rule.this())
        .await?
        .into_iter()
        .filter(|fact| fact.the == source_attr())
        .count();
    assert_eq!(sources, 1, "one stored rule");
    let a = Entity::new()?;
    let b = Entity::new()?;
    dispatch(
        &branch,
        session,
        command(&[(LINK_FROM, &a), (LINK_TO, &b)])?,
    )
    .await?;
    assert_eq!(
        claims_of(&branch, session, PEER, &a).await?,
        vec![Value::Entity(b.clone())]
    );
    assert_eq!(
        claims_of(&branch, session, PEER, &b).await?,
        vec![Value::Entity(a.clone())]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_writes_two_entities_from_one_match_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    linker_scenario(&session, &peer).await
}

/// Native only: see
/// `it_writes_two_entities_from_one_match_on_a_volatile_branch` for the
/// web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_two_entities_from_one_match_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    linker_scenario(&session, &peer).await
}

const MANAGER: &str = "probe.org/manager";
const REPORTS_TO: &str = "probe.org/reports-to";
const MANAGES: &str = "probe.org/manages";

/// `reports-to(employee) = manager` and `manages(manager) = employee`,
/// both deduced from `manager`: one body, two writes about two entities.
fn reporting() -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "manager": { "the": MANAGER, "as": "entity:" } } },
            "where": { "this": variable("employee"), "manager": variable("manager") }
        }],
        "deduce": [
            write(REPORTS_TO, "entity:", "one", variable("employee"), variable("manager")),
            write(MANAGES, "entity:", "many", variable("manager"), variable("employee"))
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The rows a read of `the` derives: each entity with its value.
async fn derived<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    cardinality: &str,
) -> Result<Vec<(Entity, Value)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "value": { "the": the, "as": "entity:", "cardinality": cardinality }
    } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = branch
        .query()
        .select(ConceptQuery { terms, predicate })
        .perform(session)
        .try_vec()
        .await?;
    let mut derived: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| {
            Some((
                row.entity().clone(),
                row.source().value_of("value")?.clone(),
            ))
        })
        .collect();
    derived.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(derived)
}

/// The deduction of two entities is one stored rule, and a branch
/// derives both of its writes: each employee's manager, and each
/// manager's reports.
async fn reporting_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = reporting()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let [ada, grace, linus] = [Entity::new()?, Entity::new()?, Entity::new()?];
    branch
        .transaction()
        .assert(&rule)
        .assert(claim(
            MANAGER,
            &ada,
            Value::Entity(grace.clone()),
            Cardinality::One,
        ))
        .assert(claim(
            MANAGER,
            &linus,
            Value::Entity(grace.clone()),
            Cardinality::One,
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let sources = rule_facts(&branch, session, &rule.this())
        .await?
        .into_iter()
        .filter(|fact| fact.the == source_attr())
        .count();
    assert_eq!(sources, 1, "one stored rule");
    let mut reports = vec![
        (ada.clone(), Value::Entity(grace.clone())),
        (linus.clone(), Value::Entity(grace.clone())),
    ];
    reports.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(derived(&branch, session, REPORTS_TO, "one").await?, reports);
    let mut manages = vec![
        (grace.clone(), Value::Entity(ada.clone())),
        (grace.clone(), Value::Entity(linus.clone())),
    ];
    manages.sort_by(|a, b| a.0.cmp(&b.0));
    let mut found = derived(&branch, session, MANAGES, "many").await?;
    found.sort_by_key(|(entity, value)| (entity.clone(), value.identity_key()));
    manages.sort_by_key(|(entity, value)| (entity.clone(), value.identity_key()));
    assert_eq!(found, manages, "the write about the manager");
    Ok(())
}

#[dialog_common::test]
async fn it_derives_both_entities_of_a_deduction_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reporting_scenario(&session, &peer).await
}

/// Native only: see
/// `it_derives_both_entities_of_a_deduction_on_a_volatile_branch` for the
/// web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_derives_both_entities_of_a_deduction_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reporting_scenario(&session, &peer).await
}

const LABEL: &str = "probe.cell/label";
const ITEM: &str = "probe.cell.command/item";
const PEER_ITEM: &str = "probe.cell.command/peer";

/// A rule asserting `alpha` and `beta` as the label of the entities the
/// command's `item` and `peer` name: `of` gives the variable of each.
fn labeller(of: [&str; 2]) -> Result<InductiveRule> {
    induce(json!({
        "when": [command_premise(&[("item", ITEM, "item"), ("peer", PEER_ITEM, "peer")])],
        "assert": [
            write(LABEL, "text:", "one", variable(of[0]), json!("alpha")),
            write(LABEL, "text:", "one", variable(of[1]), json!("beta"))
        ]
    }))
}

/// Two assertions of one head into one cardinality-one cell with two
/// values are refused when the rule compiles, so there is no rule to
/// install: the branch holds no rule fact and a command writes no label.
/// The same writes about two entity variables, which may bind two
/// entities, are accepted, installed and fire, each into its own cell.
async fn one_cell_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let refused = labeller(["item", "item"]);
    assert!(
        matches!(
            refused
                .as_ref()
                .map_err(|error| error.downcast_ref::<dialog_query::TypeError>()),
            Err(Some(dialog_query::TypeError::ConflictingWrites { .. }))
        ),
        "two values for one cell: {:?}",
        refused.as_ref().map(|_| ())
    );
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let [item, other] = [Entity::new()?, Entity::new()?];
    dispatch(
        &branch,
        session,
        command(&[(ITEM, &item), (PEER_ITEM, &item)])?,
    )
    .await?;
    assert_eq!(claims_of(&branch, session, LABEL, &item).await?, vec![]);
    let rules: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(source_attr()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    assert!(rules.is_empty(), "no rule installed: {rules:?}");

    let accepted = labeller(["item", "peer"])?;
    install(&branch, session, &accepted).await?;
    dispatch(
        &branch,
        session,
        command(&[(ITEM, &item), (PEER_ITEM, &other)])?,
    )
    .await?;
    assert_eq!(
        claims_of(&branch, session, LABEL, &item).await?,
        vec![Value::String("alpha".into())]
    );
    assert_eq!(
        claims_of(&branch, session, LABEL, &other).await?,
        vec![Value::String("beta".into())]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_two_values_for_one_cell_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    one_cell_scenario(&session, &peer).await
}

/// Native only: see
/// `it_refuses_two_values_for_one_cell_on_a_volatile_branch` for the web
/// run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_two_values_for_one_cell_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    one_cell_scenario(&session, &peer).await
}
