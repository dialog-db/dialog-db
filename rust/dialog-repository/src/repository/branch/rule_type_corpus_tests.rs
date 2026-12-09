//! Rules `main` stored with their types as bit masks, upgraded here.
//!
//! `transaction/fixtures/main-625cb31-types.json` holds, for a sample of
//! rules typed every way `main` at `625cb31` types a value (a `type`
//! constraint, a typed premise, a `type` constraint under `unless`, over
//! single types, sets, sized views, intervals, prefixes, name shapes and
//! conformance), the comparisons and equalities it reads untyped, and a
//! `boolean/not`: the body `main` stored, the entity it stored it under,
//! and the rows the rule derived on `main` from a fixed set of values.
//! Each rule is landed here as `main` stored it, with its indexes, beside
//! those values, and `Branch::upgrade_rules` runs. A rule this release
//! reads moves under its identity, or stays where it was, and derives on
//! this release the rows it derived on `main`; a rule this release refuses
//! is listed under `undecodable`, left where it was, and derives nothing.
//! A second upgrade writes nothing. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{AttributeStatement, Cardinality, Parameters, Relation, Term};
use serde_json::Value as Json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;

use super::rule_layer_tests::{rule_facts, sources};

/// The fixture: the sample of `main`'s rules and what each came to.
const FIXTURE: &str = include_str!("transaction/fixtures/main-625cb31-types.json");

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect()
}

/// The values `main` derived the fixture's rows from, each of its own
/// thing under `demo.t/value`.
fn values() -> Vec<Value> {
    vec![
        Value::SignedInt(7),
        Value::SignedInt(-1),
        Value::SignedInt(-7),
        Value::SignedInt(0),
        Value::SignedInt(5),
        Value::UnsignedInt(0),
        Value::UnsignedInt(5),
        Value::UnsignedInt(7),
        Value::UnsignedInt(u64::MAX as u128),
        Value::Float(7.5),
        Value::Float(5.0),
        Value::Float(-7.5),
        Value::Float(0.0),
        Value::String("a".into()),
        Value::String("abc".into()),
        Value::String("b".into()),
        Value::String("c".into()),
        Value::Symbol("todo.list/a".parse().expect("a symbol")),
        Value::Symbol("todo.list/c".parse().expect("a symbol")),
        Value::Boolean(true),
        Value::Boolean(false),
        Value::Bytes(vec![1, 2]),
    ]
}

/// What each of the fixture's rules concludes: `demo.t/kept`.
async fn kept<S: PeerSpace>(
    repo: &crate::Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
) -> Result<Vec<String>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({
                "with": { "value": { "the": "demo.t/kept" } }
            }))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.source()
                .value_of("value")
                .map(|value| format!("{value:?}"))
        })
        .collect();
    rows.sort();
    Ok(rows)
}

/// Each rule of the fixture, landed as `main` stored it beside the
/// values, upgraded, and checked against what it is pinned to come to.
async fn main_corpus_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let fixture: Json = serde_json::from_str(FIXTURE)?;
    let conclusion: Entity = fixture["conclusion"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("the conclusion"))?
        .parse()?;
    let rules = fixture["rules"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("the rules"))?;
    for record in rules {
        let label = record["label"].as_str().unwrap_or_default();
        let class = record["class"].as_str().unwrap_or_default();
        let entity: Entity = record["entity"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("{label}: the entity"))?
            .parse()?;
        let body = unhex(record["body"].as_str().unwrap_or_default());
        let rows: Vec<String> = serde_json::from_value(record["rows"].clone())?;

        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        let mut changes = Changes::new();
        for (the, is) in [
            ("dialog.rule/conclusion", Value::Entity(conclusion.clone())),
            (
                "dialog.rule/derives",
                Value::Entity("on:demo.t/kept".parse()?),
            ),
            (
                "dialog.rule/reads",
                Value::Entity("on:demo.t/value".parse()?),
            ),
            ("dialog.rule/source", Value::Bytes(body.clone())),
        ] {
            AttributeStatement {
                the: Relation::from(the.parse::<CorpusRelation>()?),
                of: entity.clone(),
                is,
                cause: None,
                cardinality: Some(Cardinality::Many),
            }
            .assert(&mut changes);
        }
        for value in values() {
            AttributeStatement {
                the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
                of: Entity::new()?,
                is: value,
                cause: None,
                cardinality: Some(Cardinality::Many),
            }
            .assert(&mut changes);
        }
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
        let landed = rule_facts(&branch, session, &entity).await?;

        let upgraded = branch.upgrade_rules().perform(session).await?;
        let branch = repo.branch("main").load().perform(session).await?;
        match class {
            "moved" => {
                let [(from, to)] = upgraded.reinstalled.as_slice() else {
                    panic!("{label}: moved once: {upgraded:?}");
                };
                assert_eq!(*from, entity, "{label}: from where main stored it");
                assert_ne!(*to, entity, "{label}: to its identity here");
                assert!(upgraded.undecodable.is_empty(), "{label}: {upgraded:?}");
                assert_eq!(
                    rule_facts(&branch, session, &entity).await?,
                    Vec::new(),
                    "{label}: nothing left where main stored it"
                );
                assert_eq!(
                    sources(&repo, session, to).await?.len(),
                    1,
                    "{label}: one body under its identity"
                );
                assert_eq!(kept(&repo, session).await?, rows, "{label}: main's rows");
            }
            "kept" => {
                assert_eq!(
                    upgraded,
                    crate::RulesUpgraded::default(),
                    "{label}: under its identity, in this release's body"
                );
                assert_eq!(
                    sources(&repo, session, &entity).await?,
                    vec![Value::Bytes(body.clone())],
                    "{label}: main's body where main stored it"
                );
                assert_eq!(kept(&repo, session).await?, rows, "{label}: main's rows");
            }
            "undecodable" => {
                assert_eq!(
                    upgraded,
                    crate::RulesUpgraded {
                        undecodable: vec![entity.clone()],
                        ..crate::RulesUpgraded::default()
                    },
                    "{label}: listed, nothing written"
                );
                assert_eq!(
                    rule_facts(&branch, session, &entity).await?,
                    landed,
                    "{label}: the body and its indexes left as they were"
                );
                assert!(
                    landed.iter().any(|fact| fact.the == source_attr()),
                    "{label}: with its body"
                );
                assert_eq!(
                    kept(&repo, session).await?,
                    Vec::<String>::new(),
                    "{label}: derives nothing; main derived {rows:?}"
                );
            }
            other => panic!("{label}: no class {other:?}"),
        }
        let before = branch.revision();
        let again = branch.upgrade_rules().perform(session).await?;
        assert!(
            again.reinstalled.is_empty() && again.rewritten.is_empty(),
            "{label}: a second upgrade finds nothing: {again:?}"
        );
        let branch = repo.branch("main").load().perform(session).await?;
        assert_eq!(branch.revision(), before, "{label}: and writes nothing");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_upgrades_rules_main_typed_with_bit_masks_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    main_corpus_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_upgrades_rules_main_typed_with_bit_masks_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_rules_main_typed_with_bit_masks_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    main_corpus_scenario(&session, &peer).await
}
