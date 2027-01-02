//! What a rule deduces is in the primary where its head names no layer, for
//! a rule as it arrives from a peer, already written and pulled. A read of
//! its concept naming no layer or `memory:` finds what it deduces; one
//! naming another layer finds the facts stored under the relation there;
//! and one binding the layer of each fact finds both, what is deduced in
//! `memory:`.
//! Which layers the rule's own premises read is what they say: a premise
//! naming none, as every rule an earlier release stored, reads every
//! layer, and one written `in: memory:` reads the primary, whatever layer
//! the concept is read in. The identity of a rule an earlier release stored
//! is unchanged, the one pinned here.
//!
//! Each runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{
    AttributeStatement, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters,
    Premise, Proposition, Relation, Term,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Stack, session_layer};

use super::rule_layer_tests::rule_facts;

/// The relation the concept's body reads, one value a subject.
const TITLE: &str = "probe.layer/title";
/// The other relation [`tagged`] reads.
const TAG: &str = "probe.layer/tag";
/// The relation [`drafted`] reads.
const DRAFT: &str = "probe.layer/draft";
/// The relation the concept's rule concludes, one value a subject.
const SHOWN: &str = "probe.layer/shown";

/// The identity [`concept_rule`] has where an earlier release stored it.
const IDENTITY: &str = "rule:FjrRAjnAbhuy5T1TwAENPHLHFezfNhB2U99DYiyvypTH";

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A concept of [`SHOWN`] from [`TITLE`], its body naming no layer: the
/// rule as a concept is stored, and as an older release stored it.
fn concept_rule() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "shown": { "the": SHOWN, "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": TITLE, "as": "text:" } } },
            "where": { "this": variable("this"), "title": variable("shown") }
        }]
    }))?)
}

/// A concept of [`SHOWN`] from [`TITLE`], its premise reading the primary.
fn memory_rule() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "shown": { "the": SHOWN, "as": "text:" } } },
        "when": [{
            "assert": { "the": { "symbol:": TITLE }, "cardinality": "one" },
            "where": { "of": variable("this"), "is": variable("shown"), "in": "memory:" }
        }]
    }))?)
}

/// A concept of [`SHOWN`] from [`TITLE`] beside [`TAG`], each premise
/// reading every layer, which a blank `in` says as none does.
fn tagged() -> Result<DeductiveRule> {
    let member = |the: &str, value: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": variable("this"), "is": variable(value), "in": { "?": {} } }
        })
    };
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "shown": { "the": SHOWN, "as": "text:" } } },
        "when": [member(TITLE, "shown"), member(TAG, "tag")]
    }))?)
}

/// A read of the concept, binding `this` and `shown`, in the layer
/// `layer` names: a constant, `{"?": …}` for the variable `where`, or
/// none.
fn concept_read(layer: Option<Json>) -> Result<Premise> {
    let mut field = json!({ "the": SHOWN, "as": "text:" });
    let variable_layer = matches!(&layer, Some(Json::Object(_)));
    if let Some(layer) = layer {
        field["in"] = layer;
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "shown": field } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("shown".into(), Term::var("shown"));
    if variable_layer {
        terms.insert("where".into(), Term::var("where"));
    }
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate,
        terms,
    })))
}

/// What `premise` answers on `stack`, each row the values of `select`,
/// spelled and sorted.
async fn answered<S: PeerSpace>(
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
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            select
                .iter()
                .map(|name| match row.get(name) {
                    Some(Value::String(text)) => text.clone(),
                    Some(Value::Entity(entity)) => entity.to_string(),
                    Some(other) => format!("{other:?}"),
                    None => "-".to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    spelled.sort();
    Ok(spelled)
}

/// `the` of `of` is `is`.
fn fact(the: &str, of: &str, is: &str) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is: Value::String(is.into()),
        cardinality: Some(Cardinality::One),
    })
}

/// `TITLE` of `id:a`.
fn title(value: &str) -> Result<AttributeStatement> {
    fact(TITLE, "id:a", value)
}

/// A stack over a branch that pulled `rules` from a peer, already
/// written, with a title in the primary and one in the session.
async fn peered<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: &[&DeductiveRule],
) -> Result<Stack> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch("peered").open().perform(session).await?;
    local
        .transaction()
        .assert(title("memory")?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    for rule in rules {
        rule.assert(&mut changes);
    }
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch("peered").open().perform(session).await?;
    for rule in rules {
        assert!(
            !rule_facts(&local, session, &rule.this()).await?.is_empty(),
            "the peer's rule is held under its identity"
        );
    }
    let stack = local.stack().perform(session).await?;
    stack
        .transaction()
        .assert(title("session")?.at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(stack)
}

/// The rows a read of the concept answers in each way a read can name its
/// layer.
async fn assert_read<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    finds_deduced: &[&str],
    stored: &[(&str, &str)],
) -> Result<()> {
    for layer in [None, Some(json!("memory:"))] {
        let read = concept_read(layer.clone())?;
        assert_eq!(
            answered(stack, session, read, &["this", "shown"]).await?,
            finds_deduced,
            "read in {layer:?}: what is deduced"
        );
    }
    let read = concept_read(Some(variable("where")))?;
    let mut placed: Vec<String> = finds_deduced
        .iter()
        .map(|row| format!("{row} memory:"))
        .chain(stored.iter().map(|(row, layer)| format!("{row} {layer}")))
        .collect();
    placed.sort();
    assert_eq!(
        answered(stack, session, read, &["this", "shown", "where"]).await?,
        placed,
        "the layer bound: each fact with its own"
    );
    let session_name = session_layer().to_string();
    let read = concept_read(Some(json!(&session_name)))?;
    let held: Vec<&str> = stored
        .iter()
        .filter(|(_, layer)| *layer == session_name)
        .map(|(row, _)| *row)
        .collect();
    assert_eq!(
        answered(stack, session, read, &["this", "shown"]).await?,
        held,
        "read in the session: the facts stored there"
    );
    Ok(())
}

/// A peer's concept rule naming no layer, over the two titles, before and
/// after facts of the relation it concludes are stored.
async fn peer_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = concept_rule()?;
    assert_eq!(
        rule.earlier_identity().to_string(),
        IDENTITY,
        "the identity an earlier release stored it under"
    );
    let stack = peered(session, peer, &[&rule]).await?;
    // The premise names no layer: the title elected across every one.
    assert_read(&stack, session, &["id:a session"], &[]).await?;

    let session_name = session_layer().to_string();
    stack
        .transaction()
        .assert(fact(SHOWN, "id:b", "stored")?)
        .assert(fact(SHOWN, "id:c", "stored")?.at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let read = concept_read(Some(json!("memory:")))?;
    assert_eq!(
        answered(&stack, session, read, &["this", "shown"]).await?,
        ["id:a session", "id:b stored"],
        "what is deduced beside what the primary stores"
    );
    let read = concept_read(Some(variable("where")))?;
    assert_eq!(
        answered(&stack, session, read, &["this", "shown", "where"]).await?,
        [
            "id:a session memory:".to_string(),
            "id:b stored memory:".to_string(),
            format!("id:c stored {session_name}")
        ],
        "each fact with its layer"
    );
    let read = concept_read(Some(json!(session_name)))?;
    assert_eq!(
        answered(&stack, session, read, &["this", "shown"]).await?,
        ["id:c stored"],
        "the fact the session stores"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_peers_concept_in_the_primary_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    peer_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_reads_a_peers_concept_in_the_primary_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_peers_concept_in_the_primary_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_scenario(&session, &peer).await
}

/// A peer's rule whose premise reads the primary, over the two titles: the
/// primary's, however the concept is read.
async fn memory_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let stack = peered(session, peer, &[&memory_rule()?]).await?;
    assert_read(&stack, session, &["id:a memory"], &[]).await
}

#[dialog_common::test]
async fn it_reads_the_primary_for_a_peers_premise_naming_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    memory_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_reads_the_primary_for_a_peers_premise_naming_it_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_primary_for_a_peers_premise_naming_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    memory_scenario(&session, &peer).await
}

/// A peer's rule whose premises each read every layer, over an entity whose
/// title is in one session layer and whose tag is in another, which have no
/// order: what it deduces is in the primary, its head naming no layer, so
/// a read finds it as any other and nothing is reported.
async fn split_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let stack = peered(session, peer, &[&tagged()?]).await?;
    let layers: [Entity; 2] = ["session:a".parse()?, "session:b".parse()?];
    stack
        .transaction()
        .assert(fact(TITLE, "id:c", "whole")?)
        .assert(fact(TAG, "id:c", "t")?)
        .assert(fact(TITLE, "id:b", "split")?.at(layers[0].clone()))
        .assert(fact(TAG, "id:b", "t")?.at(layers[1].clone()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_read(&stack, session, &["id:b split", "id:c whole"], &[]).await?;
    for layer in [None, Some(json!("memory:")), Some(variable("where"))] {
        let query = PremiseQuery::new(vec![concept_read(layer.clone())?], ["this"])?;
        let (_, report) = stack
            .query()
            .select(query)
            .perform(session)
            .try_report()
            .await?;
        assert!(report.is_empty(), "read in {layer:?}: {report:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_peers_deduction_from_two_layers_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    split_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_answers_a_peers_deduction_from_two_layers_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_peers_deduction_from_two_layers_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    split_scenario(&session, &peer).await
}

/// A rule deriving a [`TITLE`] from a [`DRAFT`] in every layer.
fn drafted() -> Result<DeductiveRule> {
    let title = json!({ "the": TITLE, "as": "text:", "cardinality": "many" });
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "title": title } },
        "when": [{
            "assert": { "the": { "symbol:": DRAFT }, "cardinality": "one" },
            "where": { "of": variable("this"), "is": variable("title"), "in": { "?": {} } }
        }]
    }))?)
}

/// A concept of [`SHOWN`] from one that picks, by `pick`, the greatest or
/// the least [`TITLE`] of an entity that has a [`TAG`], each read in every
/// layer. Beside [`drafted`] the engine folds the rows it picks among.
fn picked(pick: &str) -> Result<DeductiveRule> {
    let every = json!({ "?": {} });
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "shown": { "the": SHOWN, "as": "text:" } } },
        "when": [{
            "assert": { "with": {
                "title": { "the": TITLE, "as": "text:", "cardinality": "many", "pick": pick, "in": every },
                "tag": { "the": TAG, "as": "text:", "in": every }
            } },
            "where": { "this": variable("this"), "title": variable("shown") }
        }]
    }))?)
}

/// A peer's rule reading a concept that picks by `max` or `min`, among
/// titles stored and deduced: the one it picks is found whichever layers
/// the facts it was deduced from are in.
async fn pick_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for (pick, greatest) in [("max", "z"), ("min", "a")] {
        let stack = peered(session, peer, &[&picked(pick)?, &drafted()?]).await?;
        let layers: [Entity; 2] = ["session:a".parse()?, "session:b".parse()?];
        stack
            .transaction()
            .assert(fact(TITLE, "id:c", "m")?)
            .assert(fact(TAG, "id:c", "t")?)
            .assert(fact(DRAFT, "id:c", greatest)?.at(layers[0].clone()))
            .assert(fact(DRAFT, "id:b", "split")?.at(layers[0].clone()))
            .assert(fact(TAG, "id:b", "t")?.at(layers[1].clone()))
            .commit()
            .publish()
            .perform(session)
            .await?;
        let expected = format!("id:c {greatest}");
        assert_read(&stack, session, &["id:b split", &expected], &[]).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_picks_among_a_peers_deductions_from_any_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    pick_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_picks_among_a_peers_deductions_from_any_layer_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_picks_among_a_peers_deductions_from_any_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    pick_scenario(&session, &peer).await
}

/// A rule deriving a [`TITLE`] from a [`DRAFT`], each in the draft's layer.
fn drafted_in_place() -> Result<DeductiveRule> {
    let title =
        json!({ "the": TITLE, "as": "text:", "cardinality": "many", "in": variable("place") });
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "title": title } },
        "when": [{
            "assert": { "the": { "symbol:": DRAFT }, "cardinality": "one" },
            "where": { "of": variable("this"), "is": variable("title"), "in": variable("place") }
        }]
    }))?)
}

/// A read of a concept that picks the greatest [`TITLE`] of an entity that
/// has a [`TAG`], and binds the layer the title is in.
fn picked_in_place() -> Result<Premise> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "title": {
            "the": TITLE, "as": "text:", "cardinality": "many", "pick": "max",
            "in": variable("where")
        },
        "tag": { "the": TAG, "as": "text:" }
    } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "title", "tag", "where"] {
        terms.insert(name.into(), Term::var(name));
    }
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate,
        terms,
    })))
}

/// A concept of several fields that picks one and binds the layer it is in
/// answers for titles a rule deduced as for the same titles stored.
async fn picked_layer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let mut answers = Vec::new();
    for (rule, relation) in [(concept_rule()?, TITLE), (drafted_in_place()?, DRAFT)] {
        let stack = peered(session, peer, &[&rule]).await?;
        stack
            .transaction()
            .assert(fact(TAG, "id:c", "t")?)
            .assert(fact(relation, "id:c", "m")?)
            .assert(fact(relation, "id:c", "z")?.at("session:a".parse::<Entity>()?))
            .commit()
            .publish()
            .perform(session)
            .await?;
        let read = answered(
            &stack,
            session,
            picked_in_place()?,
            &["this", "title", "where"],
        );
        answers.push(read.await?);
    }
    assert_eq!(answers[0], ["id:c m memory:", "id:c z session:a"], "stored");
    assert_eq!(answers[1], answers[0], "deduced");
    Ok(())
}

#[dialog_common::test]
async fn it_picks_in_each_layer_of_a_peers_deductions_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    picked_layer_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_picks_in_each_layer_of_a_peers_deductions_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_picks_in_each_layer_of_a_peers_deductions_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    picked_layer_scenario(&session, &peer).await
}
