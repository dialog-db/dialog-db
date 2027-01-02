//! A rule reading a keyed collection and the rule concluding entries of
//! it, kept in different layers of a stack: one in the primary's tree,
//! the other in the stack's own layer, `session:`. The stack's query
//! reads the concluded entries through the reading rule whichever layer
//! holds which, and the primary read on its own answers what the rules
//! it holds answer alone. Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::attribute::{Cardinality, Relation as QueryRelation};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptConclusion, ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

use crate::QueryLayer;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::session_layer;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn rule(descriptor: Json) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

/// Each to-do on a list is the list's entry under the to-do's title.
fn concluding() -> Result<DeductiveRule> {
    rule(json!({
        "deduce": [{
            "attribute": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
            "of": var("list"),
            "key": var("title"),
            "is": var("todo")
        }],
        "when": [
            { "assert": { "the": { "symbol:": "app/title" }, "cardinality": "many" },
              "where": { "of": var("todo"), "is": var("title") } },
            { "assert": { "the": { "symbol:": "app/on" }, "cardinality": "many" },
              "where": { "of": var("todo"), "is": var("list") } }
        ]
    }))
}

/// `app/key` of each entry of a list is the key it stands under.
fn reading() -> Result<DeductiveRule> {
    rule(json!({
        "deduce": [{ "attribute": { "the": "app/key", "cardinality": "many" }, "of": var("item"), "is": var("k") }],
        "when": [{
            "assert": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
            "where": { "of": var("list"), "is": var("item"), "key": var("k") }
        }]
    }))
}

fn statement(the: &str, of: &Entity, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: QueryRelation::from(the.parse::<dialog_corpus::Relation>()?),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// The keys `query` reads of `app/key`, as `entity key` text, sorted.
async fn keys<S: PeerSpace>(query: QueryLayer<'_>, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("key".into(), Term::var("key"));
    let rows: Vec<ConceptConclusion> = query
        .select(ConceptQuery {
            predicate: serde_json::from_value(
                json!({ "with": { "key": { "the": "app/key", "cardinality": "many" } } }),
            )?,
            terms,
        })
        .perform(env)
        .try_vec()
        .await?;
    let mut keys: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let key = row.source().value_of("key")?;
            Some(format!("{} {key:?}", row.entity()))
        })
        .collect();
    keys.sort();
    Ok(keys)
}

/// The concluding rule in the primary and the reading one in `session:`
/// when `reader_in_layer`, the other way round otherwise. The stack reads
/// the written entry and the concluded ones; the primary on its own
/// reads what the rule it holds answers alone: nothing where it holds the
/// concluding rule, the written entry where it holds the reading one.
async fn layered_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    reader_in_layer: bool,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let list: Entity = "list:todos".parse()?;
    let written: Entity = "todo:a".parse()?;
    let concluded: Entity = "todo:b".parse()?;
    branch
        .transaction()
        .assert(statement(
            "app.list/a",
            &list,
            Value::Entity(written.clone()),
        )?)
        .assert(statement(
            "app/title",
            &concluded,
            Value::String("b".into()),
        )?)
        .assert(statement(
            "app/on",
            &concluded,
            Value::Entity(list.clone()),
        )?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let (primary, layered) = if reader_in_layer {
        (concluding()?, reading()?)
    } else {
        (reading()?, concluding()?)
    };
    branch
        .transaction()
        .assert(&primary)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let stack = branch.stack().perform(operator).await?;
    stack
        .transaction()
        .assert(layered.at(session_layer()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;

    assert_eq!(
        keys(stack.query(), operator).await?,
        [
            format!("{written} String(\"a\")"),
            format!("{concluded} String(\"b\")"),
        ],
        "the stack reads the written entry and the concluded one"
    );
    let alone = if reader_in_layer {
        vec![]
    } else {
        vec![format!("{written} String(\"a\")")]
    };
    assert_eq!(
        keys(branch.query(), operator).await?,
        alone,
        "the primary on its own reads what the rule it holds answers"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_entries_a_rule_in_another_layer_concludes_on_a_volatile_branch() -> Result<()> {
    for reader_in_layer in [true, false] {
        let (operator, peer) = test_session_with_peer().await;
        layered_scenario(&operator, &peer, reader_in_layer).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_reads_entries_a_rule_in_another_layer_concludes_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_entries_a_rule_in_another_layer_concludes_on_a_filesystem_branch() -> Result<()> {
    for reader_in_layer in [true, false] {
        let root = tempfile::tempdir()?;
        let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
        layered_scenario(&operator, &peer, reader_in_layer).await?;
    }
    Ok(())
}
