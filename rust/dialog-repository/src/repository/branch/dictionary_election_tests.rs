//! A derived entry of a keyed collection is elected as a stored one is.
//!
//! A dictionary, `The::Collection` keyed by name, holds one relation per
//! key: `xyz.display/tui` and `xyz.display/gui` are two cells of one
//! entity. Under cardinality one a stored entry is elected per cell, so
//! two keys of one entity are two entries. A derived entry must read the
//! same: two deductive rules concluding two keys of one entity leave two
//! entries, not the one an election over the whole entity would keep.
//!
//! The oracle is the same two entries asserted as facts of another
//! entity, read through the same concept. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptConclusion, ConceptQuery, DeductiveRule, Relation, the};
use futures_util::TryStreamExt as _;

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

/// The dictionary `xyz.display`, keyed by name, one text per key.
fn dictionary() -> serde_json::Value {
    serde_json::json!({
        "with": {
            "entry": { "the": { "domain": "xyz.display", "keyed": "dictionary" }, "as": "text:" }
        }
    })
}

/// A rule concluding the entry `key` of `?this`'s display from the
/// attribute `from` of the same entity.
fn concluding(key: &str, from: &str) -> Result<DeductiveRule> {
    let field = from.rsplit('/').next().unwrap_or(from);
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": dictionary(),
        "when": [
            {
                "assert": { "with": { field: { "the": from, "as": "text:" } } },
                "where": { field: { "?": { "name": "entry" } }, "this": { "?": { "name": "this" } } }
            },
            { "assert": "==", "where": { "this": { "?": { "name": "entry/key" } }, "is": key } }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The two rules: `tui` is the entity's name, `gui` its note.
fn rules() -> Result<Vec<DeductiveRule>> {
    Ok(vec![
        concluding("tui", "xyz.thing/name")?,
        concluding("gui", "xyz.thing/note")?,
    ])
}

/// The display of `entity` read at `key`: a key constant, or every key
/// when `None`, as `(key, value)` sorted.
async fn entries<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: &Entity,
    key: Option<&str>,
) -> Result<Vec<(String, String)>> {
    read(branch, session, entity, key, rules()?).await
}

/// The display of `entity` at `key`, as [`entries`] reads it, with
/// `rules` laid over the read.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: &Entity,
    key: Option<&str>,
    rules: Vec<DeductiveRule>,
) -> Result<Vec<(String, String)>> {
    let the_key = match key {
        Some(key) => serde_json::json!(key),
        None => serde_json::json!({ "?": { "name": "k" } }),
    };
    let query: ConceptQuery = serde_json::from_value(serde_json::json!({
        "assert": dictionary(),
        "where": {
            "this": Value::Entity(entity.clone()),
            "entry": { "the": the_key, "is": { "?": { "name": "v" } } }
        }
    }))?;
    let mut layer = branch.query();
    for rule in rules {
        layer = layer.with(rule);
    }
    let rows: Vec<ConceptConclusion> = layer.select(query).perform(session).try_vec().await?;
    let mut entries: Vec<(String, String)> = rows
        .iter()
        .map(|row| {
            let key = row
                .get::<String>("entry/key")
                .unwrap_or_else(|_| key.unwrap_or_default().to_string());
            let value = row.get::<String>("entry").unwrap_or_default();
            (key, value)
        })
        .collect();
    entries.sort();
    Ok(entries)
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let derived = Entity::new()?;
    let stored = Entity::new()?;
    let tui = Relation::from(CorpusRelation::try_from("xyz.display/tui".to_string())?);
    let gui = Relation::from(CorpusRelation::try_from("xyz.display/gui".to_string())?);
    branch
        .transaction()
        .assert(
            the!("xyz.thing/name")
                .of(derived.clone())
                .is("A".to_string()),
        )
        .assert(
            the!("xyz.thing/note")
                .of(derived.clone())
                .is("note A".to_string()),
        )
        .assert(tui.of(stored.clone()).is("A".to_string()))
        .assert(gui.of(stored.clone()).is("note A".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;

    let both = vec![
        ("gui".to_string(), "note A".to_string()),
        ("tui".to_string(), "A".to_string()),
    ];
    // The oracle: stored entries, one per cell, read with no rule.
    assert_eq!(
        read(&branch, session, &stored, None, Vec::new()).await?,
        both
    );
    // A rule concluding into the dictionary leaves the stored entries
    // of another entity as they were.
    assert_eq!(
        entries(&branch, session, &stored, None).await?,
        both,
        "stored entries read with a rule laid over the dictionary"
    );
    assert_eq!(
        entries(&branch, session, &stored, Some("tui")).await?,
        vec![("tui".to_string(), "A".to_string())]
    );
    // Derived entries read as the stored ones do.
    assert_eq!(
        entries(&branch, session, &derived, None).await?,
        both,
        "two rules concluding two keys of one entity leave both entries"
    );
    assert_eq!(
        entries(&branch, session, &derived, Some("tui")).await?,
        vec![("tui".to_string(), "A".to_string())],
        "a key constant reads that key's entry"
    );
    assert_eq!(
        entries(&branch, session, &derived, Some("gui")).await?,
        vec![("gui".to_string(), "note A".to_string())],
        "a key constant reads that key's entry"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_elects_derived_dictionary_entries_per_key_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// the web run of
/// `it_elects_derived_dictionary_entries_per_key_on_a_volatile_branch`
/// pins the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_derived_dictionary_entries_per_key_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
