//! A read of a concept `:in` a layer evaluates the concept within that
//! layer (taken by agents 2026-12-19, to confirm), for a rule as it was
//! stored before: a peer's concept rule, whose body names no layer,
//! arriving already written and pulled, answers a row a layer read `in:
//! ?where`, the primary's value read `in: memory:` though the session
//! holds one too, and one value elected across every layer read with no
//! layer, as before. Its identity is unchanged: the rule is held under
//! the identity it had before this change, the one pinned here.
//!
//! A peer's rule whose body reads every layer, `"in": {"?": {}}` in what
//! is stored, is another rule, and keeps reading every one in whatever
//! layer the concept is read (#1139).
//!
//! Each runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::source::Unplaced;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters,
    Premise, Proposition, Relation, Term,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Entry, Stack, session_layer};

use super::rule_layer_tests::rule_facts;

/// The relation the concept's body reads, one value a subject.
const TITLE: &str = "probe.layer/title";
/// The other relation [`every_layer_pair`] reads.
const TAG: &str = "probe.layer/tag";
/// The relation [`drafted`] reads.
const DRAFT: &str = "probe.layer/draft";
/// The relation the concept's rule concludes, one value a subject.
const SHOWN: &str = "probe.layer/shown";

/// The identity [`concept_rule`] had before this change: a read `:in` a
/// layer rewrites no stored rule, so it has it still.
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

/// [`concept_rule`] with its body reading the title in every layer, the
/// `in` a member written `:in _` stores.
fn every_layer_rule() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "shown": { "the": SHOWN, "as": "text:" } } },
        "when": [{
            "assert": { "the": { "symbol:": TITLE }, "cardinality": "one" },
            "where": { "of": variable("this"), "is": variable("shown"), "in": { "?": {} } }
        }]
    }))?)
}

/// A concept of [`SHOWN`] from [`TITLE`] beside [`TAG`], each member
/// reading every layer.
fn every_layer_pair() -> Result<DeductiveRule> {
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

/// `TITLE` of `id:a`.
fn title(value: &str) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(TITLE.parse::<CorpusRelation>()?),
        of: "id:a".parse()?,
        is: Value::String(value.into()),
        cardinality: Some(Cardinality::One),
    })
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

/// A peer's concept rule naming no layer, over the two titles.
async fn peer_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = concept_rule()?;
    assert_eq!(
        rule.this().to_string(),
        IDENTITY,
        "the rule's identity is the one it had before"
    );
    let stack = peered(session, peer, &[&rule]).await?;
    let session_name = session_layer().to_string();

    assert_eq!(
        answered(
            &stack,
            session,
            concept_read(Some(variable("where")))?,
            &["this", "shown", "where"]
        )
        .await?,
        [
            "id:a memory memory:".to_string(),
            format!("id:a session {session_name}")
        ],
        "a row a layer, each with its layer"
    );
    assert_eq!(
        answered(
            &stack,
            session,
            concept_read(Some(json!("memory:")))?,
            &["this", "shown"]
        )
        .await?,
        ["id:a memory"],
        "the primary's value, though the session holds one"
    );
    assert_eq!(
        answered(
            &stack,
            session,
            concept_read(Some(json!(session_name)))?,
            &["this", "shown"]
        )
        .await?,
        ["id:a session"],
        "the session's value"
    );
    assert_eq!(
        answered(&stack, session, concept_read(None)?, &["this", "shown"]).await?,
        ["id:a session"],
        "no layer named: one value elected across every layer, as before"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_peers_concept_in_each_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    peer_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_a_peers_concept_in_each_layer_on_a_volatile_branch` pins
/// the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_peers_concept_in_each_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_scenario(&session, &peer).await
}

/// A peer's rule reading every layer, over the two titles: the session's
/// title, elected across them, whichever layer the concept is read in,
/// where [`concept_rule`]'s answers what that layer holds.
async fn every_layer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = every_layer_rule()?;
    assert_ne!(rule.this().to_string(), IDENTITY, "another rule");
    let stack = peered(session, peer, &[&rule]).await?;
    for layer in [
        None,
        Some("memory:".to_string()),
        Some(session_layer().to_string()),
    ] {
        assert_eq!(
            answered(
                &stack,
                session,
                concept_read(layer.clone().map(Json::from))?,
                &["this", "shown"]
            )
            .await?,
            ["id:a session"],
            "read in {layer:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_peers_rule_of_every_layer_across_them_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    every_layer_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_a_peers_rule_of_every_layer_across_them_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_peers_rule_of_every_layer_across_them_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    every_layer_scenario(&session, &peer).await
}

/// A peer's rule whose members each read every layer, over an entity whose
/// title is in one session layer and whose tag is in another, which have
/// no order: that deduction lies in no one layer. A read binding the layer
/// leaves it out and says so, naming the rule and the two layers, and
/// answers `id:c`, whose facts are both in the primary; one naming no
/// layer, or one layer, answers both and reports nothing (#1139). The read
/// failed whole before, for `id:c` too, once such facts lay beside it.
async fn unplaced_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = every_layer_pair()?;
    let stack = peered(session, peer, &[&rule]).await?;
    let of = |the: &str, of: &str, is: &str| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: Relation::from(the.parse::<CorpusRelation>()?),
            of: of.parse()?,
            is: Value::String(is.into()),
            cardinality: Some(Cardinality::One),
        })
    };
    let layers: [Entity; 2] = ["session:a".parse()?, "session:b".parse()?];
    stack
        .transaction()
        .assert(of(TITLE, "id:c", "whole")?)
        .assert(of(TAG, "id:c", "t")?)
        .assert(of(TITLE, "id:b", "split")?.at(layers[0].clone()))
        .assert(of(TAG, "id:b", "t")?.at(layers[1].clone()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let read = async |layer: Option<Json>, select: &[&str]| -> Result<(Vec<String>, Vec<Entry>)> {
        let premise = concept_read(layer.clone())?;
        let query = PremiseQuery::new(vec![premise.clone()], select.iter().copied())?;
        let (_, report) = stack
            .query()
            .select(query)
            .perform(session)
            .try_report()
            .await?;
        Ok((
            answered(&stack, session, premise, select).await?,
            report.entries(),
        ))
    };
    let (rows, left_out) = read(Some(variable("where")), &["this", "shown", "where"]).await?;
    assert_eq!(rows, ["id:c whole memory:"]);
    assert_eq!(
        left_out,
        [Entry::Unplaced(Unplaced {
            rule: Some(rule.this()),
            relation: SHOWN.to_string(),
            layers: layers.to_vec(),
        })]
    );
    for layer in [None, Some(json!("memory:")), Some(json!("session:"))] {
        let (rows, left_out) = read(layer.clone(), &["this", "shown"]).await?;
        assert_eq!(rows, ["id:b split", "id:c whole"], "read in {layer:?}");
        assert_eq!(left_out, [], "read in {layer:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_out_a_peers_deduction_in_no_one_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    unplaced_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_leaves_out_a_peers_deduction_in_no_one_layer_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_out_a_peers_deduction_in_no_one_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    unplaced_scenario(&session, &peer).await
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
fn every_layer_pick(pick: &str) -> Result<DeductiveRule> {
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

/// A peer's rule reading a concept that picks by `max` or `min`: its row
/// lies where the row picked does, so a title in one session layer beside
/// a tag in another lies in none, and a read binding the layer leaves it
/// out and reports it.
async fn unplaced_pick_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    pick: &str,
) -> Result<()> {
    let rule = every_layer_pick(pick)?;
    let stack = peered(session, peer, &[&rule, &drafted()?]).await?;
    let of = |the: &str, of: &str, is: &str| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: Relation::from(the.parse::<CorpusRelation>()?),
            of: of.parse()?,
            is: Value::String(is.into()),
            cardinality: Some(Cardinality::One),
        })
    };
    let layers: [Entity; 2] = ["session:a".parse()?, "session:b".parse()?];
    stack
        .transaction()
        .assert(of(TITLE, "id:c", "whole")?)
        .assert(of(TAG, "id:c", "t")?)
        .assert(of(DRAFT, "id:d", "layered")?.at(layers[0].clone()))
        .assert(of(TAG, "id:d", "t")?)
        .assert(of(DRAFT, "id:b", "split")?.at(layers[0].clone()))
        .assert(of(TAG, "id:b", "t")?.at(layers[1].clone()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let premise = concept_read(Some(variable("where")))?;
    let select = ["this", "shown", "where"];
    let (_, report) = stack
        .query()
        .select(PremiseQuery::new(vec![premise.clone()], select)?)
        .perform(session)
        .try_report()
        .await?;
    assert_eq!(
        answered(&stack, session, premise, &select).await?,
        ["id:c whole memory:", "id:d layered session:a"],
        "{pick}"
    );
    assert_eq!(
        report.entries(),
        [Entry::Unplaced(Unplaced {
            rule: Some(rule.this()),
            relation: SHOWN.to_string(),
            layers: layers.to_vec(),
        })],
        "{pick}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_places_a_peers_pick_where_the_row_picked_lies_on_a_volatile_branch() -> Result<()> {
    for pick in ["max", "min"] {
        let (session, peer) = test_session_with_peer().await;
        unplaced_pick_scenario(&session, &peer, pick).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_places_a_peers_pick_where_the_row_picked_lies_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_places_a_peers_pick_where_the_row_picked_lies_on_a_filesystem_branch() -> Result<()> {
    for pick in ["max", "min"] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        unplaced_pick_scenario(&session, &peer, pick).await?;
    }
    Ok(())
}
