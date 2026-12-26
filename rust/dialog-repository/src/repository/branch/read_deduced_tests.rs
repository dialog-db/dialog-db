//! One read for written and deduced facts: an attribute premise and a
//! concept premise over a relation a rule deduces into give the same
//! rows; a deduced row has a layer, the one its write spells or else the
//! topmost layer among the facts it cites, and a read narrowed to a layer
//! keeps to it for deduced rows as for written ones; a read may ask
//! whether a fact was deduced. Each scenario runs on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Fact, Relation as CorpusRelation, Selector, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::source::Unplaced;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, ConceptDescriptor, ConceptQuery,
    DeductiveRule, InductiveRule, Parameters, Premise, Proposition, Relation, Term,
};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Entry, Stack, session_layer};

/// The relation a rule deduces into.
const DEDUCED: &str = "probe.read/deduced";
/// The relation its body reads.
const SOURCE: &str = "probe.read/source";
/// The relation an inductive rule writes what it read.
const SEEN: &str = "probe.read/seen";

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    format!("id:{name}").parse().expect("an entity")
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn claim(the: &str, of: &Entity, is: &str, cardinality: Cardinality) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: of.clone(),
        is: text(is),
        cardinality: Some(cardinality),
    }
}

/// `DEDUCED(this) = value` for each `SOURCE(this) = value`, under
/// `cardinality`, its write landing in `layer` when it names one.
fn deduction(cardinality: &str, layer: Option<&str>) -> Result<DeductiveRule> {
    let mut attribute = json!({ "the": DEDUCED, "as": "text:", "cardinality": cardinality });
    if let Some(layer) = layer {
        attribute["in"] = json!(layer);
    }
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "value": { "the": SOURCE, "as": "text:" } } },
            "where": { "this": variable("this"), "value": variable("value") }
        }],
        "deduce": [{ "attribute": attribute, "of": variable("this"), "is": variable("value") }]
    }))?;
    Ok(descriptor.compile()?)
}

/// An attribute premise over `DEDUCED`, binding `this` and `value`, its
/// layer `in` and whether it was deduced as given.
fn attribute_read(cardinality: Cardinality, layer: Term<Entity>, deduced: Term<bool>) -> Premise {
    AttributeQuery::new(
        Term::from(relation(DEDUCED)),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(cardinality),
    )
    .with_layer(layer)
    .with_deduced(deduced)
    .into()
}

/// A concept premise over `DEDUCED`, binding `this` and `value`, and the
/// layer as `layer` names it.
fn concept_read(cardinality: &str, layer: Option<Json>) -> Result<Premise> {
    let mut field = json!({ "the": DEDUCED, "as": "text:", "cardinality": cardinality });
    let variable_layer = matches!(&layer, Some(Json::Object(_)));
    if let Some(layer) = layer {
        field["in"] = layer;
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "value": field } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    if variable_layer {
        terms.insert("where".into(), Term::var("where"));
    }
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate,
        terms,
    })))
}

/// The rows `premise` answers, each the values of `select` it binds,
/// spelled and sorted.
fn spelled(rows: Vec<PremiseRow>, select: &[&str]) -> Vec<String> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            select
                .iter()
                .map(|name| match row.get(name) {
                    Some(Value::String(text)) => text.clone(),
                    Some(Value::Entity(entity)) => entity.to_string(),
                    Some(Value::Boolean(flag)) => flag.to_string(),
                    Some(other) => format!("{other:?}"),
                    None => "-".to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    spelled.sort();
    spelled
}

async fn branch_rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    premise: Premise,
    select: &[&str],
) -> Result<Vec<String>> {
    let query = PremiseQuery::new(vec![premise], select.iter().copied())?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(spelled(rows, select))
}

async fn stack_rows<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    premise: Premise,
    select: &[&str],
) -> Result<Vec<String>> {
    let query = PremiseQuery::new(vec![premise], select.iter().copied())?;
    let rows = stack
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(spelled(rows, select))
}

/// The claims of `the` a top-level attribute query answers, as
/// `entity value`.
async fn claims<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    cardinality: Cardinality,
) -> Result<Vec<String>> {
    let query = AttributeQuery::new(
        Term::from(relation(the)),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(cardinality),
    );
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|claim| format!("{} {:?}", claim.of(), claim.is()))
        .collect();
    spelled.sort();
    Ok(spelled)
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    statements: Vec<AttributeStatement>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for statement in statements {
        transaction = transaction.assert(statement);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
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

/// Criterion 1: a rule deduces `DEDUCED`; `a` holds it by deduction and
/// `b` by a write. An attribute premise, a concept premise and a query
/// of the attribute answer the same rows, under one and under many.
async fn one_read_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (cardinality, spelled_cardinality) in
        [(Cardinality::Many, "many"), (Cardinality::One, "one")]
    {
        let repository = test_repo(session, peer).await;
        let branch = repository.branch("main").open().perform(session).await?;
        install(&branch, session, &deduction(spelled_cardinality, None)?).await?;
        commit(
            &branch,
            session,
            vec![
                claim(SOURCE, &entity("a"), "deduced", Cardinality::One),
                claim(DEDUCED, &entity("b"), "written", cardinality),
            ],
        )
        .await?;
        let expected = vec!["id:a deduced".to_string(), "id:b written".to_string()];
        let select = ["this", "value"];
        assert_eq!(
            branch_rows(
                &branch,
                session,
                attribute_read(cardinality, Term::blank(), Term::blank()),
                &select
            )
            .await?,
            expected,
            "{spelled_cardinality}: an attribute premise"
        );
        assert_eq!(
            branch_rows(
                &branch,
                session,
                concept_read(spelled_cardinality, None)?,
                &select
            )
            .await?,
            expected,
            "{spelled_cardinality}: a concept premise"
        );
        assert_eq!(
            claims(&branch, session, DEDUCED, cardinality).await?,
            vec![
                "id:a String(\"deduced\")".to_string(),
                "id:b String(\"written\")".to_string()
            ],
            "{spelled_cardinality}: a query of the attribute"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_written_and_deduced_facts_alike_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    one_read_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_written_and_deduced_facts_alike_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    one_read_scenario(&session, &peer).await
}

/// Criteria 2 and 3: `a`'s source is written in the primary and `b`'s in
/// the session layer. A deduced row's layer is the layer of the fact it
/// cites, bound by `in: ?where` through an attribute premise and a
/// concept premise alike; a read narrowed to a layer keeps the deduced
/// rows of that layer; the branch, which holds no session layer, reads
/// `a`'s alone. A rule whose write names the session layer is no rule (a
/// deduced fact is in no layer, the maintainer's decision of
/// 2026-12-14): its commit is refused, `RuleError::Placed`, and nothing
/// is written.
async fn layer_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let memory = "memory:";
    let session_layer_name = session_layer().to_string();
    {
        let repository = test_repo(session, peer).await;
        let branch = repository.branch("main").open().perform(session).await?;
        let before = branch.revision();
        let refused = branch
            .transaction()
            .assert(&deduction("many", Some(session_layer_name.as_str()))?)
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(
            matches!(
                &refused,
                Err(crate::CommitError::InvalidRule {
                    reason: crate::RuleError::Placed { layer },
                    ..
                }) if *layer == session_layer_name
            ),
            "a deduction into the session layer is refused: {refused:?}"
        );
        assert_eq!(branch.revision(), before, "nothing is written");
    }
    {
        // A rule whose write names no layer.
        let spelled: Option<&str> = None;
        let repository = test_repo(session, peer).await;
        let branch = repository.branch("main").open().perform(session).await?;
        install(&branch, session, &deduction("many", spelled)?).await?;
        commit(
            &branch,
            session,
            vec![claim(SOURCE, &entity("a"), "from memory", Cardinality::One)],
        )
        .await?;
        let stack = branch.stack().perform(session).await?;
        stack
            .transaction()
            .assert(
                claim(SOURCE, &entity("b"), "from session", Cardinality::One).at(session_layer()),
            )
            .commit()
            .publish()
            .perform(session)
            .await?;

        let (a_layer, b_layer) = match spelled {
            None => (memory.to_string(), session_layer_name.clone()),
            Some(layer) => (layer.to_string(), layer.to_string()),
        };
        let bound = vec![
            format!("id:a from memory {a_layer}"),
            format!("id:b from session {b_layer}"),
        ];
        let select = ["this", "value", "where"];
        assert_eq!(
            stack_rows(
                &stack,
                session,
                attribute_read(Cardinality::Many, Term::var("where"), Term::blank()),
                &select
            )
            .await?,
            bound,
            "{spelled:?}: an attribute premise binds each deduced row's layer"
        );
        assert_eq!(
            stack_rows(
                &stack,
                session,
                concept_read("many", Some(variable("where")))?,
                &select
            )
            .await?,
            bound,
            "{spelled:?}: a concept premise binds each deduced row's layer"
        );

        let select = ["this", "value"];
        let both = vec![
            "id:a from memory".to_string(),
            "id:b from session".to_string(),
        ];
        assert_eq!(
            stack_rows(
                &stack,
                session,
                attribute_read(Cardinality::Many, Term::blank(), Term::blank()),
                &select
            )
            .await?,
            both,
            "{spelled:?}: unrestricted, both"
        );
        let narrowed = |layer: &str| -> Vec<String> {
            both.iter()
                .zip([&a_layer, &b_layer])
                .filter(|(_, at)| at.as_str() == layer)
                .map(|(row, _)| row.clone())
                .collect()
        };
        for layer in [memory.to_string(), session_layer_name.clone()] {
            let at: Entity = layer.parse()?;
            assert_eq!(
                stack_rows(
                    &stack,
                    session,
                    attribute_read(Cardinality::Many, Term::from(at.clone()), Term::blank()),
                    &select
                )
                .await?,
                narrowed(&layer),
                "{spelled:?}: an attribute premise narrowed to {layer}"
            );
            assert_eq!(
                stack_rows(
                    &stack,
                    session,
                    concept_read("many", Some(json!(layer.clone())))?,
                    &select
                )
                .await?,
                narrowed(&layer),
                "{spelled:?}: a concept premise narrowed to {layer}"
            );
        }
        assert_eq!(
            branch_rows(
                &branch,
                session,
                attribute_read(Cardinality::Many, Term::blank(), Term::blank()),
                &select
            )
            .await?,
            vec!["id:a from memory".to_string()],
            "{spelled:?}: the branch holds no session layer"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_gives_a_deduced_row_a_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    layer_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_gives_a_deduced_row_a_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    layer_scenario(&session, &peer).await
}

/// Criterion 4: `a` holds `written` by a write and `deduced` by the rule,
/// under many. `deduced: false` reads the written value, `true` the
/// deduced one, left out both, and a variable says which each row is.
async fn deduced_field_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    install(&branch, session, &deduction("many", None)?).await?;
    commit(
        &branch,
        session,
        vec![
            claim(SOURCE, &entity("a"), "deduced", Cardinality::One),
            claim(DEDUCED, &entity("a"), "written", Cardinality::Many),
        ],
    )
    .await?;
    let read = |deduced: Term<bool>| attribute_read(Cardinality::Many, Term::blank(), deduced);
    let value = ["value"];
    assert_eq!(
        branch_rows(&branch, session, read(Term::from(false)), &value).await?,
        vec!["written".to_string()]
    );
    assert_eq!(
        branch_rows(&branch, session, read(Term::from(true)), &value).await?,
        vec!["deduced".to_string()]
    );
    assert_eq!(
        branch_rows(&branch, session, read(Term::blank()), &value).await?,
        vec!["deduced".to_string(), "written".to_string()]
    );
    assert_eq!(
        branch_rows(
            &branch,
            session,
            read(Term::var("made")),
            &["value", "made"]
        )
        .await?,
        vec!["deduced true".to_string(), "written false".to_string()]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_whether_a_fact_was_deduced_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    deduced_field_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_whether_a_fact_was_deduced_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    deduced_field_scenario(&session, &peer).await
}

/// Criterion 6: the what-if. A retraction in the session layer of the
/// written source removes what is deduced from it for a read through the
/// stack, by an attribute premise and a concept premise alike; the
/// branch reads as it did.
async fn what_if_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    install(&branch, session, &deduction("one", None)?).await?;
    commit(
        &branch,
        session,
        vec![claim(SOURCE, &entity("a"), "held", Cardinality::One)],
    )
    .await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .transaction()
        .retract(claim(SOURCE, &entity("a"), "held", Cardinality::One).at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let select = ["this", "value"];
    let attribute = || attribute_read(Cardinality::One, Term::blank(), Term::blank());
    assert_eq!(
        stack_rows(&stack, session, attribute(), &select).await?,
        Vec::<String>::new()
    );
    assert_eq!(
        stack_rows(&stack, session, concept_read("one", None)?, &select).await?,
        Vec::<String>::new()
    );
    assert_eq!(
        branch_rows(&branch, session, attribute(), &select).await?,
        vec!["id:a held".to_string()]
    );
    assert_eq!(
        branch_rows(&branch, session, concept_read("one", None)?, &select).await?,
        vec!["id:a held".to_string()]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_what_if_through_a_session_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    what_if_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_what_if_through_a_session_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    what_if_scenario(&session, &peer).await
}

/// `SEEN(this) = value` for each `DEDUCED(this) = value` the rule reads
/// through an attribute premise.
fn seer() -> Result<InductiveRule> {
    let read = serde_json::to_value(Proposition::from(AttributeQuery::new(
        Term::from(relation(DEDUCED)),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(Cardinality::Many),
    )))?;
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [read],
        "induce": { "assert": [{
            "attribute": { "the": SEEN, "as": "text:", "cardinality": "many" },
            "of": variable("this"),
            "is": variable("value")
        }] }
    }))?;
    Ok(descriptor.compile()?)
}

/// The values of `the` the branch holds written, as `entity value`.
async fn written<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(the.parse()?))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    let mut spelled: Vec<String> = facts
        .iter()
        .map(|fact| format!("{} {:?}", fact.of, fact.is))
        .collect();
    spelled.sort();
    Ok(spelled)
}

/// Criterion 7: an inductive rule reading `DEDUCED` through an attribute
/// premise fires on a write of it, and on it coming to hold by deduction.
async fn trigger_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    install(&branch, session, &deduction("many", None)?).await?;
    branch
        .transaction()
        .assert(&seer()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    commit(
        &branch,
        session,
        vec![claim(DEDUCED, &entity("a"), "written", Cardinality::Many)],
    )
    .await?;
    assert_eq!(
        written(&branch, session, SEEN).await?,
        vec!["id:a String(\"written\")".to_string()],
        "it fires on a write"
    );
    commit(
        &branch,
        session,
        vec![claim(SOURCE, &entity("b"), "deduced", Cardinality::One)],
    )
    .await?;
    assert_eq!(
        written(&branch, session, SEEN).await?,
        vec![
            "id:a String(\"written\")".to_string(),
            "id:b String(\"deduced\")".to_string()
        ],
        "it fires on a fact coming to hold by deduction"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_fires_an_attribute_reader_on_a_written_and_a_deduced_fact_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    trigger_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_an_attribute_reader_on_a_written_and_a_deduced_fact_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    trigger_scenario(&session, &peer).await
}

/// Criterion 8 of a relation on a cycle of rules, whose rows do not say
/// whether they were deduced: a retraction in the session layer or in a
/// durable one is accepted, of what the rules derive, of what the layer
/// holds and of what nothing holds, and hides nothing written after it.
async fn cycle_tombstone_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use crate::{LayerDeclaration, LayerType};

    let durable: Entity = "memory:aside".parse()?;
    for layer in [session_layer(), durable.clone()] {
        let repository = test_repo(session, peer).await;
        let branch = repository.branch("main").open().perform(session).await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(durable.clone(), LayerType::Branch))
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
        for (the, from) in [(DEDUCED, SOURCE), (SOURCE, DEDUCED)] {
            let when = vec![json!({
                "assert": { "with": { "value": { "the": from, "as": "text:" } } },
                "where": { "this": variable("this"), "value": variable("value") }
            })];
            install(&branch, session, &deduce_from(the, when, vec![])?).await?;
        }
        let said = |the: &str, of: &str, is: &str| claim(the, &entity(of), is, Cardinality::Many);
        commit(&branch, session, vec![said(SOURCE, "a", "same")]).await?;

        let stack = branch.stack().perform(session).await?;
        let select = ["this", "value"];
        let read = || attribute_read(Cardinality::Many, Term::blank(), Term::blank());
        stack
            .transaction()
            .assert(said(DEDUCED, "b", "held").at(layer.clone()))
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            stack_rows(&stack, session, read(), &select).await?,
            vec!["id:a same".to_string(), "id:b held".to_string()]
        );
        for (of, is) in [("a", "same"), ("a", "nowhere"), ("b", "held")] {
            stack
                .transaction()
                .retract(said(DEDUCED, of, is).at(layer.clone()))
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
        assert_eq!(
            stack_rows(&stack, session, read(), &select).await?,
            vec!["id:a same".to_string()],
            "in {layer}: the deduction stands, and what the layer held is gone"
        );
        stack
            .transaction()
            .assert(said(DEDUCED, "a", "same"))
            .retract(said(SOURCE, "a", "same"))
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert_eq!(
            stack_rows(&stack, session, read(), &select).await?,
            vec!["id:a same".to_string()],
            "in {layer}: the retraction of the deduction hides no written fact"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_from_a_layer_what_a_cycle_of_rules_derives_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    cycle_tombstone_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_from_a_layer_what_a_cycle_of_rules_derives_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    cycle_tombstone_scenario(&session, &peer).await
}

/// Criterion 8: retracting, in the session layer, a fact that holds only
/// by deduction does nothing to the deduction, and the retraction must
/// not hide a fact of the same value written after it.
async fn tombstone_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    install(&branch, session, &deduction("one", None)?).await?;
    commit(
        &branch,
        session,
        vec![claim(SOURCE, &entity("a"), "same", Cardinality::One)],
    )
    .await?;
    let stack = branch.stack().perform(session).await?;
    stack
        .transaction()
        .retract(claim(DEDUCED, &entity("a"), "same", Cardinality::One).at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let select = ["this", "value", "made"];
    let read = || attribute_read(Cardinality::One, Term::blank(), Term::var("made"));
    assert_eq!(
        stack_rows(&stack, session, read(), &select).await?,
        vec!["id:a same true".to_string()],
        "retracting a deduction does nothing to it"
    );
    // A fact of the same value, written in the primary after the
    // retraction, and the source withdrawn: what is left is written.
    stack
        .transaction()
        .assert(claim(DEDUCED, &entity("a"), "same", Cardinality::One))
        .retract(claim(SOURCE, &entity("a"), "same", Cardinality::One))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        written(&branch, session, DEDUCED).await?,
        vec!["id:a String(\"same\")".to_string()],
        "the primary holds the written fact"
    );
    assert_eq!(
        stack_rows(&stack, session, read(), &select).await?,
        vec!["id:a same false".to_string()],
        "the retraction of the deduction hides no written fact"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_hides_no_written_fact_behind_a_retracted_deduction_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    tombstone_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_hides_no_written_fact_behind_a_retracted_deduction_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    tombstone_scenario(&session, &peer).await
}

/// A relation derived on a cycle of rules is read by its fixpoint, whose
/// rows keep no layer or deduction: an attribute read of it that asks
/// whether a fact was deduced is refused, and one that asks nothing
/// reads it as a concept premise does. Pinned as it stands. Volatile
/// only: it reads no storage path; the refusal is the evaluator's.
#[dialog_common::test]
async fn it_refuses_to_ask_whether_a_fact_on_a_cycle_was_deduced() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch = repository.branch("main").open().perform(&session).await?;
    install(&branch, &session, &deduction("many", None)?).await?;
    let back: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "value": { "the": DEDUCED, "as": "text:", "cardinality": "many" } } },
            "where": { "this": variable("this"), "value": variable("value") }
        }],
        "deduce": [{
            "attribute": { "the": SOURCE, "as": "text:", "cardinality": "many" },
            "of": variable("this"),
            "is": variable("value")
        }]
    }))?;
    install(&branch, &session, &back.compile()?).await?;
    commit(
        &branch,
        &session,
        vec![claim(SOURCE, &entity("a"), "loop", Cardinality::Many)],
    )
    .await?;
    let asked = branch_rows(
        &branch,
        &session,
        attribute_read(Cardinality::Many, Term::blank(), Term::from(true)),
        &["value"],
    )
    .await;
    assert!(
        matches!(&asked, Err(error) if error.to_string().contains("cycle of rules")),
        "{asked:?}"
    );
    assert_eq!(
        branch_rows(
            &branch,
            &session,
            attribute_read(Cardinality::Many, Term::blank(), Term::blank()),
            &["value"]
        )
        .await?,
        vec!["loop".to_string()]
    );
    Ok(())
}

/// What a plain attribute premise over `DEDUCED` reads on `branch`.
async fn plain_read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<String>> {
    branch_rows(
        branch,
        session,
        attribute_read(Cardinality::Many, Term::blank(), Term::blank()),
        &["this", "value"],
    )
    .await
}

/// `b` written under `DEDUCED`, `a` under `SOURCE`.
fn written_facts() -> Vec<AttributeStatement> {
    vec![
        claim(SOURCE, &entity("a"), "deduced", Cardinality::One),
        claim(DEDUCED, &entity("b"), "written", Cardinality::Many),
    ]
}

fn written_only() -> Vec<String> {
    vec!["id:b written".to_string()]
}

fn written_and_deduced() -> Vec<String> {
    vec!["id:a deduced".to_string(), "id:b written".to_string()]
}

/// The relations rules derive are kept beside the rule set, and change
/// with it: a read of `DEDUCED` before any rule derives it reads the
/// written facts alone; once a rule deriving it is installed the same
/// read sees the deduced facts too, and once the rule is retracted they
/// are gone again. Each read follows the one before on the same branch,
/// so a set kept from an earlier read that outlived its rules would
/// answer it wrongly.
async fn install_and_retract_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    commit(&branch, session, written_facts()).await?;
    assert_eq!(
        plain_read(&branch, session).await?,
        written_only(),
        "no rule derives the relation: the written facts"
    );

    let rule = deduction("many", None)?;
    install(&branch, session, &rule).await?;
    assert_eq!(
        plain_read(&branch, session).await?,
        written_and_deduced(),
        "a rule installed after the read derives into it"
    );

    branch
        .transaction()
        .retract(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        plain_read(&branch, session).await?,
        written_only(),
        "the rule retracted, the deduced facts are gone"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_what_a_rule_installed_after_a_read_derives_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    install_and_retract_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_what_a_rule_installed_after_a_read_derives_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_what_a_rule_installed_after_a_read_derives_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    install_and_retract_scenario(&session, &peer).await
}

/// A rule an earlier release stored under an entity that is not its
/// identity, without the `derives` index, is inert, so a read of the
/// relation it concludes reads the written facts alone; `upgrade_rules`
/// reinstalls it under its identity, which writes the index, and the
/// same read on the same branch then sees what the rule deduces.
async fn upgrade_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    use crate::helpers::arrive;
    use crate::rules::derives_attr;
    use dialog_corpus::Changes;

    let rule = deduction("many", None)?;
    // What a current install writes, the `derives` index left out, under
    // an entity that is not the rule's identity.
    let scratch = test_repo(session, peer).await;
    let scratch = scratch.branch("main").open().perform(session).await?;
    install(&scratch, session, &rule).await?;
    let facts: Vec<Fact> = scratch
        .claims()
        .select(Selector::new().of(rule.this()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    let earlier = Entity::new()?;
    let mut changes = Changes::new();
    let mut kept = 0;
    for fact in facts {
        if !fact.the.as_str().starts_with("dialog.rule/") || fact.the == derives_attr() {
            continue;
        }
        kept += 1;
        AttributeStatement {
            the: Relation::from(fact.the),
            of: earlier.clone(),
            is: fact.is,
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
    }
    assert!(kept > 0, "fixture: the rule's other facts are kept");

    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    commit(&branch, session, written_facts()).await?;
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        plain_read(&branch, session).await?,
        written_only(),
        "a rule with no `derives` index derives nothing"
    );

    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.reinstalled,
        vec![(earlier, rule.this())],
        "the upgrade reinstalls the rule under its identity"
    );
    assert_eq!(
        plain_read(&branch, session).await?,
        written_and_deduced(),
        "upgraded, the rule derives into the relation"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_what_an_upgraded_rule_derives_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgrade_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_what_an_upgraded_rule_derives_on_a_volatile_branch` pins
/// the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_what_an_upgraded_rule_derives_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgrade_scenario(&session, &peer).await
}

/// A rule pulled from another branch derives into a relation a read on
/// the pulling branch already answered from written facts alone: after
/// the pull, a merge of the two lines, the same read sees the deduced
/// facts too.
async fn pull_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let holding = repository.branch("holding").open().perform(session).await?;
    let pulling = repository.branch("pulling").open().perform(session).await?;
    pulling.set_upstream(&holding).perform(session).await?;

    commit(
        &pulling,
        session,
        vec![claim(DEDUCED, &entity("b"), "written", Cardinality::Many)],
    )
    .await?;
    assert_eq!(
        plain_read(&pulling, session).await?,
        written_only(),
        "nothing derives the relation on the pulling branch"
    );

    install(&holding, session, &deduction("many", None)?).await?;
    commit(
        &holding,
        session,
        vec![claim(SOURCE, &entity("a"), "deduced", Cardinality::One)],
    )
    .await?;
    pulling
        .pull(crate::Download::MinimalRanges)
        .perform(session)
        .await?;
    assert_eq!(
        plain_read(&pulling, session).await?,
        written_and_deduced(),
        "the pulled rule derives into the relation"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_what_a_pulled_rule_derives_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    pull_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_what_a_pulled_rule_derives_on_a_volatile_branch` pins the
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_what_a_pulled_rule_derives_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    pull_scenario(&session, &peer).await
}

/// The claims a query of `DEDUCED` answers with `of` and `is` as given,
/// as `entity value`.
async fn claims_reading<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: Term<Entity>,
    is: Term<Any>,
) -> Result<Vec<String>> {
    let query = AttributeQuery::new(
        Term::from(relation(DEDUCED)),
        of,
        is,
        Term::blank(),
        Some(Cardinality::Many),
    );
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|claim| format!("{} {:?}", claim.of(), claim.is()))
        .collect();
    spelled.sort();
    Ok(spelled)
}

/// A blank is a hole, not a variable: a query of a relation a rule
/// derives answers with a blank entity, a blank value or both what it
/// answers with them named, first while the relation is derived alone
/// and then while it is both written and derived.
async fn blank_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    install(&branch, session, &deduction("many", None)?).await?;
    commit(
        &branch,
        session,
        vec![claim(SOURCE, &entity("a"), "deduced", Cardinality::One)],
    )
    .await?;
    let deduced = "id:a String(\"deduced\")".to_string();
    let written = "id:b String(\"written\")".to_string();
    for (stage, expected) in [
        ("derived alone", vec![deduced.clone()]),
        (
            "written and derived",
            vec![deduced.clone(), written.clone()],
        ),
    ] {
        if stage == "written and derived" {
            commit(
                &branch,
                session,
                vec![claim(DEDUCED, &entity("b"), "written", Cardinality::Many)],
            )
            .await?;
        }
        assert_eq!(
            claims_reading(&branch, session, Term::var("this"), Term::var("value")).await?,
            expected,
            "{stage}: named"
        );
        assert_eq!(
            claims_reading(&branch, session, Term::blank(), Term::var("value")).await?,
            expected,
            "{stage}: a blank entity"
        );
        assert_eq!(
            claims_reading(&branch, session, Term::var("this"), Term::blank()).await?,
            expected,
            "{stage}: a blank value"
        );
        assert_eq!(
            claims_reading(&branch, session, Term::blank(), Term::blank()).await?,
            expected,
            "{stage}: both blank"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_derived_relation_with_blanks_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    blank_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_a_derived_relation_with_blanks_on_a_volatile_branch` pins
/// the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_derived_relation_with_blanks_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    blank_scenario(&session, &peer).await
}

/// A field read of `the` as a concept premise, binding `this` to `this`
/// and its value to `value`.
fn field_read(the: &str, this: &str, value: &str) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": "text:" } } },
        "where": { "this": variable(this), "value": variable(value) }
    })
}

/// A deduction of `the` about `this`, holding `value`, from `when` and
/// `unless`.
fn deduce_from(the: &str, when: Vec<Json>, unless: Vec<Json>) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": when,
        "unless": unless,
        "deduce": [{
            "attribute": { "the": the, "as": "text:", "cardinality": "many" },
            "of": variable("this"),
            "is": variable("value")
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// An attribute premise over `the`, binding `this`, `value` and its
/// layer as `layer` says.
fn read_of(the: &str, layer: Term<Entity>) -> Premise {
    AttributeQuery::new(
        Term::from(relation(the)),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(Cardinality::Many),
    )
    .with_layer(layer)
    .into()
}

/// The entities a read of `the` through `stack` answers, each with the
/// layer it binds, as `entity layer`.
async fn layered<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    stack_rows(
        stack,
        session,
        read_of(the, Term::var("where")),
        &["this", "where"],
    )
    .await
}

/// A read of a deduction naming a layer, by a constant or a variable,
/// evaluates the deduction within that layer (taken by agents
/// 2026-12-19, to confirm): each premise naming no layer reads in it, as
/// SPARQL's `GRAPH ?g { … }` matches a group within one graph. A
/// deduction whose facts are split across layers answers in no layer for
/// such a read, whichever layers they are, and two layers with no order
/// between them raise nothing. A premise under `unless` is tested within
/// the layer too; a premise that is itself deduced is evaluated within
/// it; a formula reads no layer.
///
/// A read naming no layer elects across every layer as before: the
/// deduction lies in the topmost layer it cites, so a split deduction
/// answers through the stack, and the branch, which holds the primary
/// alone, reads only what cites the primary alone. A deduction whose
/// premises each name their own layer is not evaluated within the read's
/// layer: read `:in` a variable, one citing two layers with no order lies
/// in neither, so the read leaves it out, answers the others and reports
/// it ([`Entry::Unplaced`], #1139).
async fn cited_layers_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    const JOINED: &str = "probe.layers/joined";
    const PLACED: &str = "probe.layers/placed";
    const LEFT: &str = "probe.layers/left";
    const RIGHT: &str = "probe.layers/right";
    const GUARDED: &str = "probe.layers/guarded";
    const BLOCK: &str = "probe.layers/block";
    const MID: &str = "probe.layers/mid";
    const CHAINED: &str = "probe.layers/chained";
    const MEASURED: &str = "probe.layers/measured";
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    let state: Entity = "session:state".parse()?;
    let memory: Entity = "memory:".parse()?;
    let session_name = session_layer();
    let joined = deduce_from(
        JOINED,
        vec![
            field_read(LEFT, "this", "value"),
            field_read(RIGHT, "this", "other"),
        ],
        vec![],
    )?;
    let placed_read = |the: &str, value: &str, layer: &str| {
        json!({
            "assert": { "with": {
                "value": { "the": the, "as": "text:", "in": { "?": { "name": "in" } } }
            } },
            "where": { "this": variable("this"), "value": variable(value), "in": variable(layer) }
        })
    };
    let placed = deduce_from(
        PLACED,
        vec![
            placed_read(LEFT, "value", "left"),
            placed_read(RIGHT, "other", "right"),
        ],
        vec![],
    )?;
    let guarded = deduce_from(
        GUARDED,
        vec![field_read(LEFT, "this", "value")],
        vec![json!({
            "assert": { "with": { "value": { "the": BLOCK, "as": "text:" } } },
            "where": { "this": variable("this"), "value": "stop" }
        })],
    )?;
    let mid = deduce_from(MID, vec![field_read(RIGHT, "this", "value")], vec![])?;
    let chained = deduce_from(
        CHAINED,
        vec![
            serde_json::to_value(Proposition::from(AttributeQuery::new(
                Term::from(relation(MID)),
                Term::<Entity>::var("this"),
                Term::var("value"),
                Term::blank(),
                Some(Cardinality::Many),
            )))?,
            field_read(LEFT, "this", "other"),
        ],
        vec![],
    )?;
    let measured = deduce_from(
        MEASURED,
        vec![
            field_read(RIGHT, "this", "value"),
            json!({ "assert": "text/length", "where": { "of": variable("value"), "is": variable("n") } }),
        ],
        vec![],
    )?;
    branch
        .transaction()
        .assert(&joined)
        .assert(&placed)
        .assert(&guarded)
        .assert(&mid)
        .assert(&chained)
        .assert(&measured)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let stack = branch.stack().perform(session).await?;
    let write = async |the: &str, of: &str, layer: Option<&Entity>| -> Result<()> {
        let statement = claim(the, &entity(of), of, Cardinality::One);
        let transaction = match layer {
            Some(layer) => stack.transaction().assert(statement.at(layer.clone())),
            None => stack.transaction().assert(statement),
        };
        transaction.commit().publish().perform(session).await?;
        Ok(())
    };
    // a: the value's fact in the primary, the other in `session:`, newer.
    write(LEFT, "a", None).await?;
    write(RIGHT, "a", Some(&session_name)).await?;
    // b: the value's fact in `session:`, the other in the primary.
    write(LEFT, "b", Some(&session_name)).await?;
    write(RIGHT, "b", None).await?;
    // c: the `session:` fact older, the primary's newer.
    write(RIGHT, "c", Some(&session_name)).await?;
    write(LEFT, "c", None).await?;
    // d: the primary and `session:state`.
    write(LEFT, "d", None).await?;
    write(RIGHT, "d", Some(&state)).await?;
    // e: both in the primary, and a fact of `session:` the negation does
    // not match.
    write(LEFT, "e", None).await?;
    write(RIGHT, "e", None).await?;
    // g: both in `session:`.
    write(LEFT, "g", Some(&session_name)).await?;
    write(RIGHT, "g", Some(&session_name)).await?;
    // h: the value's fact in the primary, and a block in `session:` alone.
    write(LEFT, "h", None).await?;
    stack
        .transaction()
        .assert(claim(BLOCK, &entity("e"), "go", Cardinality::One).at(session_name.clone()))
        .assert(claim(BLOCK, &entity("h"), "stop", Cardinality::One).at(session_name.clone()))
        .commit()
        .publish()
        .perform(session)
        .await?;

    let at = |of: &str, layer: &Entity| format!("id:{of} {layer}");
    let ids = |of: &[&str]| -> Vec<String> { of.iter().map(|of| format!("id:{of}")).collect() };
    assert_eq!(
        layered(&stack, session, JOINED).await?,
        vec![at("e", &memory), at("g", &session_name)],
        "a deduction read in a layer is evaluated within it: one split across layers answers in none"
    );
    let narrowed = async |the: &str, layer: &Entity| -> Result<Vec<String>> {
        stack_rows(
            &stack,
            session,
            read_of(the, Term::from(layer.clone())),
            &["this"],
        )
        .await
    };
    assert_eq!(narrowed(JOINED, &memory).await?, ids(&["e"]));
    assert_eq!(narrowed(JOINED, &session_name).await?, ids(&["g"]));
    assert_eq!(narrowed(JOINED, &state).await?, Vec::<String>::new());
    assert_eq!(
        stack_rows(&stack, session, read_of(JOINED, Term::blank()), &["this"]).await?,
        ids(&["a", "b", "c", "d", "e", "g"]),
        "a read naming no layer elects across every layer: a split deduction answers"
    );
    assert_eq!(
        branch_rows(&branch, session, read_of(JOINED, Term::blank()), &["this"]).await?,
        ids(&["e"]),
        "the branch reads only what cites the primary alone"
    );
    let guarded_rows = layered(&stack, session, GUARDED).await?;
    assert!(
        guarded_rows.contains(&at("e", &memory)) && guarded_rows.contains(&at("h", &memory)),
        "a premise under `unless` is tested within the layer read: {guarded_rows:?}"
    );
    assert!(
        !guarded_rows.contains(&at("h", &session_name)),
        "{guarded_rows:?}"
    );
    let guarded_bare =
        stack_rows(&stack, session, read_of(GUARDED, Term::blank()), &["this"]).await?;
    assert!(
        guarded_bare.contains(&"id:e".to_string()) && !guarded_bare.contains(&"id:h".to_string()),
        "read naming no layer, a premise under `unless` tests every layer: {guarded_bare:?}"
    );
    assert_eq!(
        layered(&stack, session, CHAINED).await?,
        vec![at("e", &memory), at("g", &session_name)],
        "a deduced premise is evaluated within the layer too"
    );
    let measured_rows = layered(&stack, session, MEASURED).await?;
    assert!(
        measured_rows.contains(&at("a", &session_name))
            && measured_rows.contains(&at("e", &memory)),
        "a formula reads no layer: {measured_rows:?}"
    );

    // f: `session:` and `session:state`, which have no order.
    write(LEFT, "f", Some(&session_name)).await?;
    write(RIGHT, "f", Some(&state)).await?;
    assert_eq!(
        layered(&stack, session, JOINED).await?,
        vec![at("e", &memory), at("g", &session_name)],
        "split across two layers with no order, it answers in none and raises nothing"
    );
    let plain = stack_rows(&stack, session, read_of(JOINED, Term::blank()), &["this"]).await?;
    assert!(plain.contains(&"id:f".to_string()), "{plain:?}");
    let query = PremiseQuery::new(vec![read_of(PLACED, Term::var("where"))], ["this", "where"])?;
    let (rows, report) = stack
        .query()
        .select(query)
        .perform(session)
        .try_report()
        .await?;
    assert_eq!(
        spelled(rows, &["this", "where"]),
        vec![
            at("a", &session_name),
            at("b", &session_name),
            at("c", &session_name),
            at("d", &state),
            at("e", &memory),
            at("g", &session_name),
        ],
        "every deduction of premises naming their own layers but the ones citing two above the \
         primary"
    );
    assert_eq!(
        report.entries(),
        vec![Entry::Unplaced(Unplaced {
            rule: Some(placed.this()),
            relation: PLACED.to_string(),
            layers: vec![session_name.clone(), state.clone()],
        })],
        "which the read reports, once"
    );
    let (_, report) = stack
        .query()
        .select(PremiseQuery::new(
            vec![read_of(PLACED, Term::blank())],
            ["this"],
        )?)
        .perform(session)
        .try_report()
        .await?;
    assert!(
        report.is_empty(),
        "a read naming no layer leaves none out: {report:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_evaluates_a_deduction_read_in_a_layer_within_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    cited_layers_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_evaluates_a_deduction_read_in_a_layer_within_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    cited_layers_scenario(&session, &peer).await
}

/// A subscription over an attribute premise of a relation a rule
/// derives sees a deduced row appear when its premise is asserted and
/// disappear when it is retracted, beside a written row it reports
/// once.
async fn subscription_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    install(&branch, session, &deduction("many", None)?).await?;
    commit(
        &branch,
        session,
        vec![claim(DEDUCED, &entity("w"), "written", Cardinality::Many)],
    )
    .await?;
    let select = ["this", "value"];
    let query = PremiseQuery::new(
        vec![attribute_read(
            Cardinality::Many,
            Term::blank(),
            Term::blank(),
        )],
        select,
    )?;
    let mut subscription = branch.subscribe(query);
    let first = subscription.poll(session).await?.expect("the first poll");
    assert_eq!(
        spelled(first.asserted, &select),
        vec!["id:w written".to_string()]
    );

    commit(
        &branch,
        session,
        vec![claim(SOURCE, &entity("a"), "deduced", Cardinality::One)],
    )
    .await?;
    let appeared = subscription
        .poll(session)
        .await?
        .expect("the deduction appears");
    assert_eq!(
        (
            spelled(appeared.asserted, &select),
            spelled(appeared.retracted, &select)
        ),
        (vec!["id:a deduced".to_string()], vec![])
    );

    branch
        .transaction()
        .retract(claim(SOURCE, &entity("a"), "deduced", Cardinality::One))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let gone = subscription
        .poll(session)
        .await?
        .expect("the deduction disappears");
    assert_eq!(
        (
            spelled(gone.asserted, &select),
            spelled(gone.retracted, &select)
        ),
        (vec![], vec!["id:a deduced".to_string()])
    );
    Ok(())
}

#[dialog_common::test]
async fn it_subscribes_to_a_deduced_row_appearing_and_disappearing_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    subscription_scenario(&session, &peer).await
}

/// Native only, as `it_reads_written_and_deduced_facts_alike_on_a_filesystem_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_subscribes_to_a_deduced_row_appearing_and_disappearing_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    subscription_scenario(&session, &peer).await
}
