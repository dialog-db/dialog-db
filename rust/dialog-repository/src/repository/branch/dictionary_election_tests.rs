//! A dictionary's entries are elected per key, whatever derives them.
//!
//! A dictionary, `The::Collection` keyed by name, holds one relation per
//! key: `xyz.display/tui` and `xyz.display/gui` are two cells of one
//! entity. Under cardinality one a stored entry is elected per cell, so
//! two keys of one entity are two entries. The same must hold once a rule
//! concludes into the dictionary, by every path a read can take:
//!
//! - rules installed beside stored entries (the relation's election);
//! - one rule and nothing stored (the plan's election);
//! - a rule that reads the dictionary it concludes (a recursive
//!   component's election at its exit).
//!
//! A stored entry and a derived one at the same key compete as two
//! stored claims of that cell do: the newer stands. Under cardinality
//! many nothing is elected and every (key, value) stays.
//!
//! The oracle is the same entries asserted as facts, read through the
//! same concept. Run on the volatile and the filesystem providers.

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

/// The dictionary `xyz.display`, keyed by name, one text per entry,
/// under `cardinality`.
fn dictionary(cardinality: &str) -> serde_json::Value {
    serde_json::json!({
        "with": {
            "entry": {
                "the": { "domain": "xyz.display", "keyed": "dictionary" },
                "as": "text:",
                "cardinality": cardinality
            }
        }
    })
}

/// A rule concluding the entry `key` of `?this`'s display, under
/// `cardinality`, from the text attribute `from` of the same entity.
fn concluding(cardinality: &str, key: &str, from: &str) -> Result<DeductiveRule> {
    let field = from.rsplit('/').next().unwrap_or(from);
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": dictionary(cardinality),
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

/// A rule concluding one entry of `?this`'s display for each of its
/// modes, `xyz.thing/mode` (many), each holding its name.
fn by_mode() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": dictionary("one"),
        "when": [
            {
                "assert": { "with": { "name": { "the": "xyz.thing/name", "as": "text:" } } },
                "where": { "name": { "?": { "name": "entry" } }, "this": { "?": { "name": "this" } } }
            },
            {
                "assert": { "with": { "mode": { "the": "xyz.thing/mode", "as": "text:", "cardinality": "many" } } },
                "where": { "mode": { "?": { "name": "entry/key" } }, "this": { "?": { "name": "this" } } }
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// A rule copying `?this`'s `tui` entry to its `gui` entry: it reads the
/// dictionary it concludes.
fn copying() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": dictionary("one"),
        "when": [
            {
                "assert": dictionary("one"),
                "where": {
                    "this": { "?": { "name": "this" } },
                    "entry": { "the": "tui", "is": { "?": { "name": "entry" } } }
                }
            },
            { "assert": "==", "where": { "this": { "?": { "name": "entry/key" } }, "is": "gui" } }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// The display of `entity` under `cardinality`, read at `key` (every key
/// when `None`) with `rules` laid over the read, as `(key, value)`
/// sorted.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    cardinality: &str,
    entity: &Entity,
    key: Option<&str>,
    rules: Vec<DeductiveRule>,
) -> Result<Vec<(String, String)>> {
    let the_key = match key {
        Some(key) => serde_json::json!(key),
        None => serde_json::json!({ "?": { "name": "k" } }),
    };
    let query: ConceptQuery = serde_json::from_value(serde_json::json!({
        "assert": dictionary(cardinality),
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
            (key, row.get::<String>("entry").unwrap_or_default())
        })
        .collect();
    entries.sort();
    Ok(entries)
}

/// `(key, value)` pairs, sorted.
fn pairs(entries: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = entries
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    pairs.sort();
    pairs
}

/// The relation `xyz.display/<key>`.
fn cell(key: &str) -> Result<Relation> {
    Ok(Relation::from(CorpusRelation::try_from(format!(
        "xyz.display/{key}"
    ))?))
}

/// Rules installed beside stored entries: two rules concluding two keys
/// of one entity leave both, as the same two stored do, and a rule laid
/// over the dictionary leaves another entity's stored entries as they
/// are.
async fn beside_stored<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let derived = Entity::new()?;
    let stored = Entity::new()?;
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
        .assert(cell("tui")?.of(stored.clone()).is("A".to_string()))
        .assert(cell("gui")?.of(stored.clone()).is("note A".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let rules = || -> Result<Vec<DeductiveRule>> {
        Ok(vec![
            concluding("one", "tui", "xyz.thing/name")?,
            concluding("one", "gui", "xyz.thing/note")?,
        ])
    };
    let both = pairs(&[("gui", "note A"), ("tui", "A")]);
    assert_eq!(
        read(&branch, session, "one", &stored, None, Vec::new()).await?,
        both,
        "the oracle: stored entries, one per cell, read with no rule"
    );
    assert_eq!(
        read(&branch, session, "one", &stored, None, rules()?).await?,
        both,
        "stored entries read with a rule laid over the dictionary"
    );
    assert_eq!(
        read(&branch, session, "one", &derived, None, rules()?).await?,
        both,
        "two rules concluding two keys of one entity leave both entries"
    );
    assert_eq!(
        read(&branch, session, "one", &derived, Some("tui"), rules()?).await?,
        pairs(&[("tui", "A")]),
        "a key constant reads that key's entry"
    );
    assert_eq!(
        read(&branch, session, "one", &derived, Some("gui"), rules()?).await?,
        pairs(&[("gui", "note A")]),
        "a key constant reads that key's entry"
    );
    Ok(())
}

/// One rule and nothing stored under the dictionary: one entity's two
/// modes are two keys, and both entries stand.
async fn one_rule_alone<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let thing = Entity::new()?;
    branch
        .transaction()
        .assert(the!("xyz.thing/name").of(thing.clone()).is("A".to_string()))
        .assert(
            the!("xyz.thing/mode")
                .of(thing.clone())
                .is("tui".to_string()),
        )
        .assert(
            the!("xyz.thing/mode")
                .of(thing.clone())
                .is("gui".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        read(&branch, session, "one", &thing, None, vec![by_mode()?]).await?,
        pairs(&[("gui", "A"), ("tui", "A")])
    );
    Ok(())
}

/// A rule reading the dictionary it concludes: the `tui` entry copied to
/// `gui` leaves both.
async fn recursive<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let thing = Entity::new()?;
    branch
        .transaction()
        .assert(the!("xyz.thing/name").of(thing.clone()).is("A".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let rules = vec![concluding("one", "tui", "xyz.thing/name")?, copying()?];
    assert_eq!(
        read(&branch, session, "one", &thing, None, rules).await?,
        pairs(&[("gui", "A"), ("tui", "A")])
    );
    Ok(())
}

/// A stored entry and a derived one of one entity: at one key the newer
/// stands, as the newer of two stored claims of the cell does; at two
/// keys both stand.
async fn stored_and_derived<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mixed = Entity::new()?;
    let oracle = Entity::new()?;
    // The stored entries first, the facts the rule derives from after,
    // so the derived entry is the newer.
    branch
        .transaction()
        .assert(cell("tui")?.of(mixed.clone()).is("S".to_string()))
        .assert(cell("gui")?.of(mixed.clone()).is("G".to_string()))
        .assert(cell("tui")?.of(oracle.clone()).is("S".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch
        .transaction()
        .assert(the!("xyz.thing/name").of(mixed.clone()).is("A".to_string()))
        .assert(cell("tui")?.of(oracle.clone()).is("A".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        read(&branch, session, "one", &oracle, Some("tui"), Vec::new()).await?,
        pairs(&[("tui", "A")]),
        "the oracle: of two stored claims of one cell, the newer stands"
    );
    let rules = vec![concluding("one", "tui", "xyz.thing/name")?];
    assert_eq!(
        read(&branch, session, "one", &mixed, None, rules).await?,
        pairs(&[("gui", "G"), ("tui", "A")]),
        "the newer derived entry stands at its key; the stored one at the other key too"
    );
    Ok(())
}

/// Under cardinality many nothing is elected: two rules at one key and a
/// rule at another leave every (key, value), as the same stored do.
async fn many<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let derived = Entity::new()?;
    let stored = Entity::new()?;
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
        .assert(cell("tui")?.of(stored.clone()).is("A".to_string()))
        .assert(cell("tui")?.of(stored.clone()).is("note A".to_string()))
        .assert(cell("gui")?.of(stored.clone()).is("note A".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let every = pairs(&[("gui", "note A"), ("tui", "A"), ("tui", "note A")]);
    assert_eq!(
        read(&branch, session, "many", &stored, None, Vec::new()).await?,
        every,
        "the oracle"
    );
    let rules = vec![
        concluding("many", "tui", "xyz.thing/name")?,
        concluding("many", "tui", "xyz.thing/note")?,
        concluding("many", "gui", "xyz.thing/note")?,
    ];
    assert_eq!(
        read(&branch, session, "many", &derived, None, rules).await?,
        every
    );
    Ok(())
}

macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (session, peer) = test_session_with_peer().await;
            $scenario(&session, &peer).await
        }

        /// Native only: the filesystem provider is the native one. In the
        /// browser the volatile run of the same scenario pins it.
        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            $scenario(&session, &peer).await
        }
    };
}

on_both!(
    beside_stored,
    it_elects_dictionary_entries_per_key_beside_stored_ones_on_a_volatile_branch,
    it_elects_dictionary_entries_per_key_beside_stored_ones_on_a_filesystem_branch
);
on_both!(
    one_rule_alone,
    it_elects_one_rules_dictionary_entries_per_key_on_a_volatile_branch,
    it_elects_one_rules_dictionary_entries_per_key_on_a_filesystem_branch
);
on_both!(
    recursive,
    it_elects_a_recursive_rules_dictionary_entries_per_key_on_a_volatile_branch,
    it_elects_a_recursive_rules_dictionary_entries_per_key_on_a_filesystem_branch
);
on_both!(
    stored_and_derived,
    it_elects_a_stored_and_a_derived_entry_per_key_on_a_volatile_branch,
    it_elects_a_stored_and_a_derived_entry_per_key_on_a_filesystem_branch
);
on_both!(
    many,
    it_keeps_every_dictionary_entry_under_cardinality_many_on_a_volatile_branch,
    it_keeps_every_dictionary_entry_under_cardinality_many_on_a_filesystem_branch
);
